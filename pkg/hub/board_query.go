package hub

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- GET /api/board query parameters (issue #710) ----------
//
// repo / state / limit / offset are optional, additive query parameters
// processed strictly AFTER the fail-closed repo-scope authz filtering in
// handleBoard (visibleSessionMetas, visibleBoardCards, visibleRepoStringMap,
// visibleBoardTags, visibleBoardDeployments), so a filtered or paginated
// response can never leak cards the user cannot read. All parameters are
// lenient: invalid values degrade to "unset" rather than erroring, matching
// the route's existing param handling.

// boardQueryPageCap bounds the per-page limit clients may request, in the
// spirit of boardTagsExposureCap: a board with 800+ historical sessions must
// not be able to pull the full history through a "paginated" request.
const boardQueryPageCap = 200

// boardQuery is the parsed (and normalized) query-parameter set for
// GET /api/board.
type boardQuery struct {
	// repo is the requested owner/repo filter, "" when unset/invalid.
	repo string
	// state is "open", "closed", or "all" (unset/invalid normalize to "all").
	state string
	// limit/offset paginate the filtered card slice. hasLimit reports whether
	// a usable limit was supplied; offset is clamped to >= 0.
	limit    int
	offset   int
	hasLimit bool
	// includeArchived reports whether archived-only cards stay in the
	// response. It is true unless include_archived=false was passed
	// explicitly (issue #714); any other value leaves the default unchanged.
	includeArchived bool
}

// parseBoardQuery extracts and normalizes the board query parameters.
func parseBoardQuery(r *http.Request) boardQuery {
	q := boardQuery{state: "all", includeArchived: true}
	// repo: an invalid value (not an owner/repo slug) is ignored, same as
	// unset — the route never errors on query params.
	if repo := strings.TrimSpace(r.URL.Query().Get("repo")); repo != "" && validBoardRepo(repo) {
		q.repo = repo
	}
	switch state := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("state"))); state {
	case "open", "closed":
		q.state = state
	}
	// limit: unset/invalid/negative degrade to "full remaining slice";
	// anything above the cap is clamped to it.
	if n, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("limit"))); err == nil && n > 0 {
		q.limit, q.hasLimit = n, true
		if q.limit > boardQueryPageCap {
			q.limit = boardQueryPageCap
		}
	}
	// offset: unset/invalid/negative degrade to 0; an out-of-range offset
	// yields an empty page via paginateBoardCards, not an error.
	if n, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("offset"))); err == nil && n > 0 {
		q.offset = n
	}
	// include_archived: only an explicit "false" (case-insensitive) opts
	// into hiding archived-only cards; unset or any other value keeps the
	// default full-board behavior (issue #714).
	if v := strings.TrimSpace(r.URL.Query().Get("include_archived")); strings.EqualFold(v, "false") {
		q.includeArchived = false
	}
	return q
}

// filterSessionMetasByRepo keeps only metas whose Repo matches the requested
// repo filter (case-insensitive, like the repo-scope authz comparisons).
func filterSessionMetasByRepo(metas []sessions.Metadata, repo string) []sessions.Metadata {
	out := make([]sessions.Metadata, 0, len(metas))
	for _, m := range metas {
		if strings.EqualFold(strings.TrimSpace(m.Repo), repo) {
			out = append(out, m)
		}
	}
	return out
}

// filterBoardCardsByRepo keeps only cards anchored to the requested repo.
func filterBoardCardsByRepo(cards []BoardCard, repo string) []BoardCard {
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		if strings.EqualFold(strings.TrimSpace(c.Repo), repo) {
			out = append(out, c)
		}
	}
	return out
}

// filterRepoKeyedMap narrows a repo-keyed payload map (tags, deployments) to
// the requested repo. A nil map stays nil (the JSON key stays omitted).
func filterRepoKeyedMap[V any](m map[string][]V, repo string) map[string][]V {
	if m == nil {
		return nil
	}
	out := make(map[string][]V, 1)
	for k, v := range m {
		if strings.EqualFold(strings.TrimSpace(k), repo) {
			out[k] = v
		}
	}
	return out
}

// filterRepoStringMap narrows a repo-keyed string map (latest_tags) to the
// requested repo. A nil map stays nil.
func filterRepoStringMap(m map[string]string, repo string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, 1)
	for k, v := range m {
		if strings.EqualFold(strings.TrimSpace(k), repo) {
			out[k] = v
		}
	}
	return out
}

// maxRepoRateLimits returns the max deadline in m, narrowed to the requested
// repo when repo is non-empty (case-insensitive, like filterRepoStringMap).
// A nil/empty map or no match yields the zero time, so the board payload's
// rate_limited_until field stays omitted when no visible repo is rate limited
// (issue #722).
func maxRepoRateLimits(m map[string]time.Time, repo string) time.Time {
	var max time.Time
	now := time.Now()
	for k, until := range m {
		if !until.After(now) {
			continue
		}
		if repo != "" && !strings.EqualFold(strings.TrimSpace(k), repo) {
			continue
		}
		if until.After(max) {
			max = until
		}
	}
	return max
}

// boardCardIssueNumber resolves the card's issue number the way the UI does
// (card.issue.number when the issue object is present, else card.issue_number).
func boardCardIssueNumber(card BoardCard) int {
	if card.Issue != nil {
		return card.Issue.Number
	}
	return card.IssueNumber
}

// boardCardPRNumber resolves the card's PR number the way the UI does:
// pr.number when the PR object carries one, else the card's pr_number.
func boardCardPRNumber(card BoardCard) int {
	if card.PR != nil && card.PR.Number != 0 {
		return card.PR.Number
	}
	return card.PRNumber
}

// boardCardOpenActive mirrors the UI's cardOpenActive (ui/static/board.js):
// the card is "open" when any non-archived session is active/needs-attention,
// or its issue is open, or its PR exists and is open/unmerged. A PR (or
// issue) without a GitHub object counts as open unless the card is otherwise
// closed (every live session closed) — boardPROpen/boardIssueOpen semantics.
// It mirrors the open/closed predicate only, NOT the UI's default-view
// hiding of cards whose sessions are all archived: such cards are not hidden
// here, they fall into whichever bucket their issue/PR/session status
// dictates and count toward total_cards, preserving the exact open+closed
// partition and stable paginated totals. Clients that need UI parity must
// hide archived-only cards client-side or pass include_archived=false.
func boardCardOpenActive(card BoardCard) bool {
	active := false
	closedCard := true
	for _, s := range card.Sessions {
		if s.Archived {
			continue
		}
		switch s.Status {
		case sessions.StatusActive, sessions.StatusNeedsAttention:
			active = true
		}
		if s.Status != sessions.StatusClosed {
			closedCard = false
		}
	}
	if active {
		return true
	}
	if n := boardCardIssueNumber(card); n > 0 {
		if card.Issue != nil {
			if card.Issue.State != "closed" {
				return true
			}
		} else if !closedCard {
			return true
		}
	}
	if n := boardCardPRNumber(card); n > 0 {
		if card.PR != nil {
			if !card.PR.Merged && card.PR.State != "closed" {
				return true
			}
		} else if !closedCard {
			return true
		}
	}
	return false
}

// boardCardMatchesState applies the coarse open/closed bucket to a card.
// "all" (and any unrecognized state) keeps every card.
func boardCardMatchesState(card BoardCard, state string) bool {
	switch state {
	case "open":
		return boardCardOpenActive(card)
	case "closed":
		return !boardCardOpenActive(card)
	default:
		return true
	}
}

// filterBoardCardsByState keeps the cards matching the requested state
// bucket ("open"/"closed"); "all" returns the input unchanged. Unlike the
// UI's default views, cards whose sessions are all archived are NOT hidden
// here — they land in whichever bucket their issue/PR/session status
// dictates and count toward total_cards, keeping open+closed an exact
// partition with stable paginated totals (see boardCardOpenActive).
func filterBoardCardsByState(cards []BoardCard, state string) []BoardCard {
	if state != "open" && state != "closed" {
		return cards
	}
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		if boardCardMatchesState(c, state) {
			out = append(out, c)
		}
	}
	return out
}

// boardCardHasLiveSession reports whether the card has at least one
// non-archived (live) session, mirroring the UI's cardHasLiveSession
// (ui/static/board.js).
func boardCardHasLiveSession(card BoardCard) bool {
	for _, s := range card.Sessions {
		if !s.Archived {
			return true
		}
	}
	return false
}

// filterBoardCardsHideArchivedOnly drops the archived-only cards — those
// with at least one session and no live (non-archived) session — the same
// predicate the UI's cardMatchesState pre-filter applies in every default
// view (issue #714). Applied server-side only for include_archived=false;
// the default response keeps these cards so open+closed stays an exact
// partition with stable totals.
func filterBoardCardsHideArchivedOnly(cards []BoardCard) []BoardCard {
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		if len(c.Sessions) > 0 && !boardCardHasLiveSession(c) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// visibleBoardRepos returns the sorted, deduplicated list of repos carried
// by the given cards, skipping repo-less cards (issue #750). The input must
// be the authorized card set BEFORE the state/pagination narrowing in
// handleBoard, so the exposed repos list cannot leak a repo the viewer
// cannot read.
func visibleBoardRepos(cards []BoardCard) []string {
	seen := make(map[string]bool, len(cards))
	out := make([]string, 0, len(cards))
	for _, c := range cards {
		repo := strings.TrimSpace(c.Repo)
		if repo == "" || seen[repo] {
			continue
		}
		seen[repo] = true
		out = append(out, repo)
	}
	slices.Sort(out)
	return out
}

// visibleSessionRepos returns the sorted, deduplicated home-repo list of the
// given authz-filtered session metas, skipping repo-less sessions (issue
// #750). handleBoard uses it alongside visibleBoardRepos because the repo=
// query filter narrows the metas BEFORE card construction, so
// visibleBoardRepos(cards) alone would only ever see the narrowed set.
func visibleSessionRepos(metas []sessions.Metadata) []string {
	seen := make(map[string]bool, len(metas))
	out := make([]string, 0, len(metas))
	for _, m := range metas {
		repo := strings.TrimSpace(m.Repo)
		if repo == "" || seen[repo] {
			continue
		}
		seen[repo] = true
		out = append(out, repo)
	}
	slices.Sort(out)
	return out
}

// mergeBoardRepos returns the sorted union of two sorted, deduplicated repo
// lists (issue #750).
func mergeBoardRepos(a, b []string) []string {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make([]string, 0, len(a)+len(b))
	out = append(out, a...)
	out = append(out, b...)
	slices.Sort(out)
	return slices.Compact(out)
}

// paginateBoardCards slices the filtered card list by limit/offset and
// computes the pagination metadata. An out-of-range offset yields an empty
// page (not an error).
func paginateBoardCards(cards []BoardCard, q boardQuery) (page []BoardCard, total int, hasMore bool) {
	total = len(cards)
	if !q.hasLimit && q.offset == 0 {
		// No pagination requested: unchanged full slice.
		return cards, total, false
	}
	if q.offset >= total {
		return []BoardCard{}, total, false
	}
	end := total
	if q.hasLimit && q.offset+q.limit < end {
		end = q.offset + q.limit
	}
	page = cards[q.offset:end]
	return page, total, q.offset+len(page) < total
}
