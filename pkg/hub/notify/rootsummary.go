package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// Root-summary live status emojis (issue #574): solve_started flips a
// bullet to "solving" and a needs-attention session to "failed". Only a
// merged solve PR flips it to "done" — green means fully complete
// (issue #581): a closed solve session or an opened PR is still in flight
// (unreviewed, unapproved, or abandoned), so the bullet keeps its solving
// emoji until the merge.
const (
	emojiSolving = "\U0001F504" // 🔄
	emojiFailed  = "\u274C"     // ❌
	emojiDone    = "\u2705"     // ✅

	// maxRootSummaries bounds the tracked planner sessions (same pattern as
	// maxDedupKeys/maxThreadKeys); the oldest session is evicted on overflow.
	maxRootSummaries = 4096
	// maxRootBullets bounds the issue bullets of one planner session; the
	// oldest bullet is dropped on overflow.
	maxRootBullets = 100
	// rootBodyBudget caps the total rendered body length: 100 max-width
	// bullets are ~30KB of mrkdwn, far past the 3000-char Slack limit the
	// alert path enforces (invalid_blocks). Once the body reaches the
	// budget the remaining bullets are elided into an "… and N more" line
	// so a busy planner cannot push a chat.update Slack will reject.
	rootBodyBudget = 3000
	// rootBulletTitleCap caps the mrkdwn-escaped bullet title, mirroring
	// the issue_created alert line (oneLine(slackEscape(title), 256)).
	rootBulletTitleCap = 256
)

// rootSummaryEventTypes are the event types the startup rehydrate (issue
// #597) replays from the persisted event log to rebuild the tracker.
var rootSummaryEventTypes = []string{
	"planner_session_started",
	"issue_created",
	"solve_started",
	"session_updated",
	"pr_merged",
}

// rootReplayEventLimit caps the startup replay (issue #597): at most this
// many most-recent events per root-summary event type are fetched (the
// newest window, via EventFilter.Newest — a forward page would read every
// retained row of the type to find it). The scale mirrors the tracker's
// eviction caps (maxRootSummaries sessions / maxRootBullets bullets), so the
// replay covers any state the tracker can still hold; a still-valid thread
// mapping (DefaultThreadTTL < events.DefaultRetentionTTL) implies its seeding
// events are inside the window.
const rootReplayEventLimit = maxRootSummaries + maxRootBullets

// rootRehydrateTimeout bounds the startup rehydrate phase (the replay horizon
// capture and the per-type Lists) and the rebuilt-root push loop (issue #597
// review): the rehydrate reads are indexed and O(limit), so the deadline only
// bites on a broken event store or unreachable Slack — neither of which may
// stall hub startup. Roots missed under the deadline self-heal on the next
// event (updateRoot re-renders a body whose push failed); the push loop runs
// on the notifier goroutine, never on the hub-startup critical path.
const rootRehydrateTimeout = 15 * time.Second

// rootBullet is one issue line in a planner session's root summary: the
// ordered list entry for a planned issue plus the state the notifier last
// observed for it.
type rootBullet struct {
	owner  string // planner session key this bullet belongs to
	repo   string
	number int
	title  string
	url    string // issue html_url (only rendered when it matches issueURLPattern)
	emoji  string // "" = no state observed yet (plain bullet)

	solveSessionID string // solve session recorded by solve_started (session_updated matches it)
}

// plannerRoot is the tracked state of one planner session's /plan root.
type plannerRoot struct {
	name     string // planner session name (session_updated), when observed
	repo     string
	bullets  []*rootBullet // insertion-ordered
	rendered string        // last body successfully pushed via chat.update
}

// rootSummary tracks the per-planner-session issue bullets that make the
// /plan root message a live summary (issue #574): issue_created appends a
// bullet, solve_started flips it to the solving emoji, a needs-attention
// session_updated to the failed emoji, and only pr_merged to done
// (issue #581); the Notifier re-renders + chat.update's the root only when
// the rendered body changed.
//
// The state itself is in-memory only, but it is rehydrated from the
// persisted event log at notifier startup (issue #597): Start replays the
// most recent root-summary events in ascending ID order, so a rollout does
// not strand the /plan root — the pre-restart bullets and their state
// emojis are rebuilt and pushed once. The event log's retention window is
// longer than the thread mapping's TTL, so a still-mapped root always has
// its seeding events available; the in-memory ThreadStore default and a
// replica change remain the documented lossy paths.
//
// All methods are safe for concurrent use; in production only the
// notifier goroutine calls them.
type rootSummary struct {
	mu       sync.Mutex
	order    []string                // planner session keys, insertion order (eviction)
	sessions map[string]*plannerRoot // planner session id -> root
	byIssue  map[string]*rootBullet  // "repo#N" -> bullet (later events find it)
	bySolve  map[string]*rootBullet  // solve session id -> bullet (session_updated match)

	// canonical maps a session id to the last canonical (thread:) bucket key
	// it resolved to (issue #893 review): a stale-thread re-root re-Puts the
	// session mapping with a fresh ts, and the accumulated bucket under the
	// old (ch, ts) must migrate to the new key instead of being orphaned.
	// This is a best-effort drift aid only: the authoritative migration of
	// the thread rows happens at the source in notify.go's stale-thread
	// recovery (deliver), because ThreadStore is the persisted source of
	// truth and survives hub restarts — an in-memory redirect chain could
	// not. A dropped canonical entry (eviction cap) only forfeits one bucket
	// fold; the next event re-resolves from the store's live row.
	canonical  map[string]string
	canonOrder []string // session ids, insertion order (eviction, canonical cap)
}

func newRootSummary() *rootSummary {
	return &rootSummary{
		sessions:  map[string]*plannerRoot{},
		byIssue:   map[string]*rootBullet{},
		bySolve:   map[string]*rootBullet{},
		canonical: map[string]string{},
	}
}

func issueIndexKey(repo string, number int) string {
	return repo + "#" + strconv.Itoa(number)
}

// threadRootKeyPrefix marks a root-summary bucket keyed by its canonical
// Slack root (ch, ts) instead of a session id (issue #893): every session
// key mapped to one Slack root — a planner session and the forks that
// inherit its ThreadStore mapping (issue #780) — shares a single bucket so
// a fork's issue_created cannot chat.update over — and erase — the
// parent's header and bullets. Hub-generated session ids never carry
// this prefix (they are slugs/uuids), but session ids reach the tracker
// from client-supplied event payloads, so the boundary is enforced,
// not assumed: canonicalRootKey rejects any id carrying this prefix
// (issue #894 review) rather than letting it masquerade as a canonical
// (ch, ts) bucket key.
const threadRootKeyPrefix = "thread:"

// threadRootKey builds the canonical root-summary key for a Slack root.
// ts is required: threadRootKey with an empty ts would produce the same
// shape splitThreadRootKey rejects, so the two must stay in lockstep.
func threadRootKey(ch, ts string) string { return threadRootKeyPrefix + ch + "|" + ts }

// splitThreadRootKey parses a canonical root-summary key back into its
// (ch, ts); ok=false for a plain session-id key.
func splitThreadRootKey(key string) (ch, ts string, ok bool) {
	rest, found := strings.CutPrefix(key, threadRootKeyPrefix)
	if !found {
		return "", "", false
	}
	if ch, ts, found = strings.Cut(rest, "|"); !found || ch == "" || ts == "" {
		return "", "", false
	}
	return ch, ts, true
}

// keysWithBullets returns the tracked planner session keys with at least
// one bullet, in insertion order: the startup rehydrate pushes each of
// their roots once (issue #597). A no-op when the tracker is empty (a fresh
// install, or a log whose events are all older than the replay window).
func (s *rootSummary) keysWithBullets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for _, key := range s.order {
		if p := s.sessions[key]; p != nil && len(p.bullets) > 0 {
			keys = append(keys, key)
		}
	}
	return keys
}

// noteIssueCreated appends (or, on a repeat for the same repo#N, refreshes
// in place) the bullet for an issue_created event and returns the planner
// session key to update, or "" when the event carries no session/issue.
func (s *rootSummary) noteIssueCreated(sessionID, repo string, number int, htmlURL, title string) string {
	if sessionID == "" || number <= 0 {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.sessions[sessionID]
	if p == nil {
		p = &plannerRoot{}
		s.sessions[sessionID] = p
		s.order = append(s.order, sessionID)
		for len(s.order) > maxRootSummaries {
			s.evictOldest()
		}
	}
	if p.repo == "" {
		p.repo = repo
	}
	key := issueIndexKey(repo, number)
	b, ok := s.byIssue[key]
	if !ok {
		b = &rootBullet{owner: sessionID, repo: repo, number: number}
		s.byIssue[key] = b
		p.bullets = append(p.bullets, b)
		for len(p.bullets) > maxRootBullets {
			s.trimOldestBullet(p)
		}
	}
	b.title = title
	if htmlURL != "" {
		b.url = htmlURL
	}
	return sessionID
}

// trimOldestBullet drops the oldest bullet of p and removes its index
// entries. Caller holds s.mu.
func (s *rootSummary) trimOldestBullet(p *plannerRoot) {
	old := p.bullets[0]
	p.bullets = p.bullets[1:]
	delete(s.byIssue, issueIndexKey(old.repo, old.number))
	if old.solveSessionID != "" {
		delete(s.bySolve, old.solveSessionID)
	}
}

// mergeKey folds the bucket seeded under fromKey into the bucket at toKey
// (issue #893): when a session's state turns out to share a Slack root
// with already-seeded state — a fork inheriting the parent's thread
// mapping, or a seed recorded before the mapping existed migrated by a
// later canonicalization — the two buckets become one: the target keeps
// its seeded name/repo (an unseeded entry never overwrites a non-empty
// one), bullets concatenate in insertion order deduplicated by repo#N,
// and the byIssue/bySolve owner pointers follow the target. A
// content-changing fold clears rendered so the merged body re-renders and
// re-pushes; a rename (no target bucket yet) moves the bucket in place,
// preserving its eviction position.
func (s *rootSummary) mergeKey(fromKey, toKey string) {
	if fromKey == "" || toKey == "" || fromKey == toKey {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	from := s.sessions[fromKey]
	if from == nil {
		return
	}
	to := s.sessions[toKey]
	if to == nil {
		// Rename in place: keep the eviction position, re-point owners.
		delete(s.sessions, fromKey)
		for i, k := range s.order {
			if k == fromKey {
				s.order[i] = toKey
				break
			}
		}
		for _, b := range from.bullets {
			b.owner = toKey
		}
		// The rename moved the bucket to a DIFFERENT key, and any body
		// previously pushed via chat.update landed on the old key's root
		// (the dead (ch, ts) for a stale-thread re-root migration). Reset
		// rendered so the re-keyed root always re-renders: without the
		// reset, a migrating event that changes no content (a no-op repeat)
		// would compare equal and push nothing, leaving the freshly
		// re-rooted root without a summary body until some later
		// content-changing event (review on #893). One redundant identical
		// chat.update for the same-root raw->canonical rename is harmless.
		from.rendered = ""
		s.sessions[toKey] = from
		return
	}
	folded := false
	if to.name == "" && from.name != "" {
		to.name = from.name
		folded = true
	}
	if to.repo == "" && from.repo != "" {
		to.repo = from.repo
		folded = true
	}
	for _, b := range from.bullets {
		key := issueIndexKey(b.repo, b.number)
		if cur, ok := s.byIssue[key]; ok && cur != b {
			// A different bullet already owns repo#N: drop the duplicate's
			// solve-index entry rather than appending a second bullet.
			if b.solveSessionID != "" {
				delete(s.bySolve, b.solveSessionID)
			}
			continue
		}
		s.byIssue[key] = b
		if b.solveSessionID != "" {
			s.bySolve[b.solveSessionID] = b
		}
		b.owner = toKey
		to.bullets = append(to.bullets, b)
		folded = true
	}
	delete(s.sessions, fromKey)
	kept := s.order[:0]
	for _, k := range s.order {
		if k != fromKey {
			kept = append(kept, k)
		}
	}
	s.order = kept
	for len(to.bullets) > maxRootBullets {
		s.trimOldestBullet(to)
	}
	if folded {
		to.rendered = "" // merged content must re-render before the next push
	}
}

// noteSessionStarted seeds (or refreshes) the tracked planner root for a
// planner_session_started event (issue #586): the session name and repo
// land in the header so bullets appended later render under the same
// header the root was posted with ("*Issue Planning* …" for Slack /plan
// roots, "Planning …" otherwise, issue #664), and UI-rooted planner
// sessions flip issue bullets/solve state like /plan roots. The name and
// repo are client-supplied and unvalidated upstream (handleCreateSession
// bounds them only by the request body cap), so they are flattened and
// capped here — header() renders both and rootBodyBudget truncates only
// bullets, so an uncapped seed could push every chat.update past Slack's
// payload limits (the live summary would silently stop updating for that
// session). The seed caps mirror the header's value handling: 200 runes
// for a generic name and 256 for the repo — except a Slack /plan stored
// name ("Slack /plan: <prompt>", which slackbot.runPlan builds with up to
// SlackPlanPromptCap prompt runes), which must seed intact so the refresh
// re-renders the exact header slackbot posted (issue #664). Returns the
// planner session key ("" when the id is empty).
func (s *rootSummary) noteSessionStarted(sessionID, name, repo string) string {
	if sessionID == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.sessions[sessionID]
	if p == nil {
		p = &plannerRoot{}
		s.sessions[sessionID] = p
		s.order = append(s.order, sessionID)
		for len(s.order) > maxRootSummaries {
			s.evictOldest()
		}
	}
	if p.name == "" {
		nameCap := 200
		if isSlackPlanName(name) {
			// Seed the Slack /plan stored name intact: slackbot.runPlan
			// stores prefix + up to SlackPlanPromptCap prompt runes, and
			// header() must re-derive that exact prompt so the chat.update
			// refresh matches the initial post (issue #664).
			nameCap = len(slackPlanNamePrefix) + len(": ") + SlackPlanPromptCap
		}
		p.name = oneLine(name, nameCap)
	}
	if p.repo == "" {
		p.repo = oneLine(repo, 256)
	}
	return sessionID
}

// noteSolveStarted flips the repo#N bullet to the solving emoji and records
// the solve session id (session_updated matches on it); returns the planner
// session key to update, or "" when the issue has no tracked bullet.
func (s *rootSummary) noteSolveStarted(repo string, number int, solveSessionID string) string {
	if number <= 0 {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.byIssue[issueIndexKey(repo, number)]
	if b == nil {
		return ""
	}
	b.emoji = emojiSolving
	if solveSessionID != "" {
		b.solveSessionID = solveSessionID
		s.bySolve[solveSessionID] = b
	}
	return b.owner
}

// noteSessionUpdated applies a terminal session status to the summary: a
// needs-attention session flips the matched bullet to ❌. A closed solve
// session deliberately does NOT flip to ✅ (issue #581): a finished agent
// run may still be unreviewed, unapproved, or never merged — only a merged
// solve PR (notePREvent) marks the bullet done — so the bullet keeps its
// current emoji (e.g. 🔄). The match is the recorded solveSessionID first
// (solve_started), falling back to the session's linked issue number. The
// planner session's name is recorded for the header when seen, even
// without a bullet flip. The name fill looks the bucket up under nameKey
// — the canonical (thread:) key when the event's session has a live
// thread mapping, since a canonicalized planner event migrates the bucket
// off the raw session id (issue #893 review); nameKey == "" falls back to
// sessionID, except for an id carrying threadRootKeyPrefix — which
// canonicalRootKey now rejects and whose raw form must never key a bucket
// (issue #894 review). The bySolve/byIssue matches below stay on the raw
// solve session id, which never keys a bucket. Returns the planner session
// key to update, or "" when nothing matched.
func (s *rootSummary) noteSessionUpdated(sessionID, nameKey, name, status, repo string, issueNumber int) string {
	var emoji string
	switch status {
	case "needs-attention":
		emoji = emojiFailed
	case "closed":
		// A closed solve session only means the run finished; leave the
		// bullet's emoji untouched until its PR merges (issue #581).
	default:
		return ""
	}
	// Do not fall back to a raw thread:<ch>|<ts> sessionID: canonicalRootKey
	// rejects that shape (issue #894 review) precisely so it cannot reach
	// s.sessions under a canonical-namespace key.
	if nameKey == "" && !strings.HasPrefix(sessionID, threadRootKeyPrefix) {
		nameKey = sessionID
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if nameKey != "" && name != "" {
		if p := s.sessions[nameKey]; p != nil && p.name == "" {
			p.name = name
		}
	}
	var b *rootBullet
	if sessionID != "" {
		b = s.bySolve[sessionID]
	}
	if b == nil && issueNumber > 0 && repo != "" {
		b = s.byIssue[issueIndexKey(repo, issueNumber)]
	}
	if b == nil {
		return ""
	}
	if emoji != "" {
		b.emoji = emoji
	}
	return b.owner
}

// notePREvent flips the repo#N bullet to ✅ when a merged PR (pr_merged)
// stitches to the issue with a bot/issue-<N> head — the only signal the
// work is fully complete (issue #581; a pr_opened must not flip it, since
// the change is still unreviewed/unmerged); returns the planner session
// key to update, or "" on no match.
func (s *rootSummary) notePREvent(repo string, number int) string {
	if number <= 0 {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.byIssue[issueIndexKey(repo, number)]
	if b == nil {
		return ""
	}
	b.emoji = emojiDone
	return b.owner
}

// render returns the current summary body for the planner session key and
// whether it differs from the last successfully rendered body (chat.update
// fires only on a change). A session with no bullets has nothing to render.
func (s *rootSummary) render(key string) (text string, changed bool) {
	if key == "" {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.sessions[key]
	if p == nil || len(p.bullets) == 0 {
		return "", false
	}
	text = p.text()
	return text, text != p.rendered
}

// markRendered records the body as the last successfully pushed one.
func (s *rootSummary) markRendered(key, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.sessions[key]; p != nil {
		p.rendered = text
	}
}

// recordCanonical notes that sessionID's current canonical bucket key is
// key, returning the previously recorded key and whether the session
// drifted to a different one (issue #893 review): a stale-thread re-root
// re-Puts the session mapping with a fresh ts, and the caller must fold the
// bucket accumulated under the old (ch, ts) key into the new one rather
// than orphaning it. Bounded like the sessions map (oldest entry dropped on
// overflow; a dropped entry only forfeits one fold — the next event
// re-resolves the live row from the store).
func (s *rootSummary) recordCanonical(sessionID, key string) (prev string, drifted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev = s.canonical[sessionID]
	drifted = prev != "" && prev != key
	if _, seen := s.canonical[sessionID]; !seen {
		s.canonOrder = append(s.canonOrder, sessionID)
		for len(s.canonOrder) > maxRootSummaries {
			drop := s.canonOrder[0]
			s.canonOrder = s.canonOrder[1:]
			delete(s.canonical, drop)
		}
	}
	s.canonical[sessionID] = key
	return prev, drifted
}

// canonicalSessions returns the session ids whose last recorded canonical
// key is key (issue #894 review): the re-root source's root-summary
// migration re-homes the registrations still pointing at the dead key, and
// updateRoot's errStaleThread guard uses it to find sessions that can
// resolve the dead canonical key to a live root. Returns nil for an empty
// key; the scan is bounded like the rest of the tracker and only runs on
// the (rare) re-root / stale-canonical paths.
func (s *rootSummary) canonicalSessions(key string) []string {
	if key == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var sids []string
	for sid, k := range s.canonical {
		if k == key {
			sids = append(sids, sid)
		}
	}
	return sids
}

// evictOldest drops the oldest tracked planner session and its bullet
// index entries. Caller holds s.mu.
func (s *rootSummary) evictOldest() {
	if len(s.order) == 0 {
		return
	}
	key := s.order[0]
	s.order = s.order[1:]
	p := s.sessions[key]
	delete(s.sessions, key)
	if p == nil {
		return
	}
	for _, b := range p.bullets {
		delete(s.byIssue, issueIndexKey(b.repo, b.number))
		if b.solveSessionID != "" {
			delete(s.bySolve, b.solveSessionID)
		}
	}
}

// text renders the root body: the header line (planner session name and
// repo when known) followed by the ordered issue bullets. mrkdwn, dynamic
// values escaped and capped.
func (p *plannerRoot) text() string {
	header := p.header()
	lines := []string{header}
	size := len(header) + 1 // header + its newline
	elided := 0
	for _, b := range p.bullets {
		line := b.line()
		if size+len(line)+1 > rootBodyBudget {
			elided = len(p.bullets) - len(lines) + 1
			break
		}
		lines = append(lines, line)
		size += len(line) + 1
	}
	if elided > 0 {
		lines = append(lines, fmt.Sprintf("\u2026 and %d more issue(s) \u2014 see the thread", elided))
	}
	return strings.Join(lines, "\n")
}

func (p *plannerRoot) header() string {
	name := strings.TrimSpace(p.name)
	repo := strings.TrimSpace(p.repo)
	if isSlackPlanName(name) {
		// Issue #664: a Slack /plan root renders the stored session-name
		// token as the bold "*Issue Planning*" title with the prompt and
		// repo following unbolded; the stored name is untouched (the
		// origin guards and the hub UI key on "Slack /plan: <prompt>").
		// isSlackPlanName requires the ": " delimiter so a UI-created name
		// like "Slack /planetarium" does not render through this branch
		// with the prefix runes stripped.
		prompt := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(name, slackPlanNamePrefix), ":"))
		return SlackPlanRootHeader(prompt, repo)
	}
	switch {
	case name != "" && strings.HasPrefix(name, auditSessionNamePrefix):
		// Audit session (issue #665): the chat.update root refresh
		// renders the same shared AuditRootText header the initial
		// root post used — keyed on the recorded session name's
		// "Pre-release audit" prefix.
		return AuditRootText(name, repo)
	case name != "":
		h := "*" + slackEscape(oneLine(name, 200)) + "*"
		if repo != "" {
			h += " \u2014 " + slackEscape(repo)
		}
		return h
	case repo != "":
		return "*Planning " + slackEscape(repo) + "*"
	default:
		return "*Planning*"
	}
}

// line renders one bullet: "• <issueURL|#N> — <title>" with an optional
// state-emoji prefix. The number is the link; the URL reaches the mrkdwn
// unescaped only when it matches the strict issue pattern (mirroring the
// issue_created alert line), else it is constructed from the validated
// repo slug; the title is escaped and capped.
func (b *rootBullet) line() string {
	ref := fmt.Sprintf("#%d", b.number)
	switch {
	case issueURLPattern.MatchString(b.url):
		ref = fmt.Sprintf("<%s|#%d>", b.url, b.number)
	case validRepoSlug(b.repo):
		ref = fmt.Sprintf("<https://github.com/%s/issues/%d|#%d>", b.repo, b.number, b.number)
	}
	line := ref
	if t := oneLine(slackEscape(strings.TrimSpace(b.title)), rootBulletTitleCap); t != "" {
		line += " \u2014 " + t
	}
	if b.emoji != "" {
		line = b.emoji + " " + line
	}
	return "\u2022 " + line
}

// maintainRootSummary keeps the /plan root message a live summary
// (issue #574): it mutates the rootSummary tracker from every event the
// notifier sees (after the leader gate, independent of the alert filter
// allowlist and dedup) and pushes the changed body to the session's /plan
// root via chat.update. Best-effort: it runs on the notifier goroutine, is
// inert without a bot token (webhook-only deployments cannot chat.update —
// gated before any per-event work or logging), and its failures never drop
// or delay the alert path.
func (n *Notifier) maintainRootSummary(ctx context.Context, ev events.Event) {
	if n.botToken == "" {
		return // feature inert without the Web API transport; log nothing
	}
	n.updateRoot(ctx, n.applyRootEvent(ctx, ev))
}

// canonicalRootKey resolves a session id to its canonical root-summary key
// (issue #893): when the session has a live thread mapping, every session
// key mapped to that Slack root (a planner session and its forks, issue
// #780) shares one bucket keyed by the root itself — a partial bucket
// already seeded under the raw session id is folded in first. A stale-
// thread re-root (issue #893 review) re-Puts the session mapping with a
// fresh ts, so the previous canonical key is remembered per session and
// its bucket migrated into the new one (mergeKey) — otherwise the
// accumulated state would be stranded under the dead ts and the re-rooted
// root would restart empty. Un-migrated fork siblings are a non-case:
// deliver's stale-thread recovery migrates every live row off the dead
// (ch, ts) in the ThreadStore itself (the persisted source of truth, so
// the migration survives hub restarts), so every sibling here resolves to
// the live root. The raw id is the fallback when the session is unmapped or
// the lookup errors (transient store failure degrades to per-session
// buckets, which the updateRoot guard still reconciles before pushing).
func (n *Notifier) canonicalRootKey(ctx context.Context, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	// Fail closed on the canonical key shape (issue #894 review): a
	// client-supplied session_id shaped like thread:<ch>|<ts> must not
	// pass through as a bucket key. Without this guard, such an id would
	// miss the ThreadStore, land in the canonical bucket namespace
	// unchanged, and updateRoot's splitThreadRootKey branch would push
	// chat.update to the (ch, ts) it carries without ever consulting the
	// store. Dropping the event (returning "") is the safe degradation:
	// real session ids never carry the prefix.
	if strings.HasPrefix(sessionID, threadRootKeyPrefix) {
		return ""
	}
	if ch, ts, _, ok, err := n.threads.Lookup(ctx, sessionID); err == nil && ok && ts != "" {
		if key := threadRootKey(ch, ts); key != sessionID {
			n.foldCanonicalBucket(sessionID, key)
			return key
		}
	}
	return sessionID
}

// foldCanonicalBucket is the shared fold path for canonicalization (issues
// #893/#894): it migrates a session's bucket state onto its canonical
// (ch, ts) key — the raw per-session bucket (if any) folds in first, and a
// previously recorded canonical key whose mapping since re-rooted (the
// stale-thread re-Put with a fresh ts) migrates instead of orphaning its
// accumulated bullets. Both canonicalRootKey (the event path) and
// updateRoot's raw-key guard must go through this single helper: a fold
// that skipped recordCanonical would leave the session's canonical key
// unrecorded, so the next re-root would see prev == "", miss the drift, and
// strand the folded bucket under the dead ts.
func (n *Notifier) foldCanonicalBucket(sessionID, canonical string) {
	n.summaries.mergeKey(sessionID, canonical)
	if prev, drifted := n.summaries.recordCanonical(sessionID, canonical); drifted {
		// The mapping's (ch, ts) flipped since this session's last
		// canonical key (external re-root): migrate the bucket accumulated
		// under the old key instead of orphaning it.
		n.summaries.mergeKey(prev, canonical)
	}
}

// applyRootEvent parses one event and applies it to the rootSummary
// tracker, returning the planner session key whose root should be pushed
// ("" = nothing to push). It is the single mutation path shared by the live
// handler (maintainRootSummary) and the startup rehydrate (issue #597), so
// both flip bullets from identical payload parsing. Planner-session keys
// are canonicalized through canonicalRootKey (issue #893) so a fork
// lineage sharing one Slack root merges into a single bucket.
func (n *Notifier) applyRootEvent(ctx context.Context, ev events.Event) string {
	switch ev.Type {
	case "planner_session_started":
		// Issue #586: seed the tracker for a planner session so its later
		// issue bullets render under the same header the root was posted
		// with ("*Issue Planning* …" for Slack /plan roots, issue #664). No bullets exist yet, so updateRoot is a no-op
		// push guard; the seed matters for the first issue_created.
		var p struct {
			SessionID   string `json:"session_id"`
			SessionName string `json:"session_name"`
			Repo        string `json:"repo"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return ""
		}
		return n.summaries.noteSessionStarted(
			n.canonicalRootKey(ctx, firstNonEmpty(p.SessionID, ev.SessionID)), p.SessionName,
			firstNonEmpty(p.Repo, ev.Repo),
		)
	case "issue_created":
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			HTMLURL     string `json:"html_url"`
			Title       string `json:"title"`
			SessionID   string `json:"session_id"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return ""
		}
		return n.summaries.noteIssueCreated(
			n.canonicalRootKey(ctx, firstNonEmpty(p.SessionID, ev.SessionID)),
			firstNonEmpty(p.Repo, ev.Repo),
			p.IssueNumber, p.HTMLURL, p.Title,
		)
	case "solve_started":
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			SessionID   string `json:"session_id"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return ""
		}
		return n.summaries.noteSolveStarted(
			firstNonEmpty(p.Repo, ev.Repo), p.IssueNumber,
			firstNonEmpty(p.SessionID, ev.SessionID),
		)
	case "session_updated":
		var p struct {
			Session struct {
				SessionID   string `json:"session_id"`
				SessionName string `json:"session_name"`
				Status      string `json:"status"`
				Repo        string `json:"repo"`
				IssueNumber int    `json:"issue_number"`
			} `json:"session"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return ""
		}
		sid := firstNonEmpty(p.Session.SessionID, ev.SessionID)
		// The name-fill lookup must target the canonical (thread:) key:
		// once a canonicalized planner event migrated the bucket there,
		// the raw session id no longer keys it (issue #893 review), and
		// the fill would silently miss. bySolve/byIssue matching inside
		// noteSessionUpdated stays on the raw session id.
		nameKey := n.canonicalRootKey(ctx, sid)
		return n.summaries.noteSessionUpdated(
			sid, nameKey,
			p.Session.SessionName, p.Session.Status,
			firstNonEmpty(p.Session.Repo, ev.Repo), p.Session.IssueNumber,
		)
	case "pr_merged":
		var p struct {
			Repo string `json:"repo"`
			Head string `json:"head"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return ""
		}
		// The head branch stitches to the issue number the same way
		// pr_opened's linkedIssue is derived (issue #553); only the merge
		// flips the bullet to ✅ — a pr_opened leaves it in flight
		// (unreviewed/unapproved/unmerged) per issue #581.
		number := 0
		if m := prHeadIssueRegex.FindStringSubmatch(strings.TrimSpace(p.Head)); m != nil {
			if num, err := strconv.Atoi(m[1]); err == nil {
				number = num
			}
		}
		if number <= 0 {
			return ""
		}
		return n.summaries.notePREvent(firstNonEmpty(p.Repo, ev.Repo), number)
	}
	return ""
}

// rehydrateRootSummaries rebuilds the tracker from the persisted event log
// at startup (issue #597): the most recent events of each root-summary type
// (rootReplayEventLimit each, newest-first List) are merged in global
// ascending event-ID order — interleaving matters (a post-merge
// session_updated must not stomp the ✅, a pr_merged must arrive after its
// issue_created / solve_started) — and fed through applyRootEvent, the same
// mutation the live path uses. Returns the max replayed cursor for the
// subsequent Subscribe: eventLog.Subscribe(ctx, cursor) replays buffered
// events after the cursor then streams live, so no event between the List
// and the Subscribe is lost or double-applied (the note* upserts are
// idempotent per repo#N regardless); the caller anchors the alert path at
// the live tail (its replay horizon) so the replay only maintains the
// tracker. Returns an error when any List fails; the caller logs it once and
// falls back to the pre-#597 live-only behavior.
func (n *Notifier) rehydrateRootSummaries(ctx context.Context) (string, error) {
	var evs []events.Event
	for _, typ := range rootSummaryEventTypes {
		typeEvents, err := n.listRecentRootEvents(ctx, typ)
		if err != nil {
			return "", err
		}
		evs = append(evs, typeEvents...)
	}
	// Cursors are opaque but lexicographically orderable (EventLog
	// contract), so a plain string sort is the global event-ID order.
	sort.Slice(evs, func(i, j int) bool { return evs[i].ID < evs[j].ID })
	cursor := ""
	for _, ev := range evs {
		n.applyRootEvent(ctx, ev)
		if ev.ID > cursor {
			cursor = ev.ID
		}
	}
	return cursor, nil
}

// listRecentRootEvents returns the most recent events of one type in
// ascending ID order, at most rootReplayEventLimit of them. The newest-first
// selection (EventFilter.Newest) is a single tail read per type — O(limit)
// on every boot; paging forward through the ascending log to find the newest
// window would read every retained row of the type (the full retention
// window) before the listener binds (issue #597 review).
func (n *Notifier) listRecentRootEvents(ctx context.Context, typ string) ([]events.Event, error) {
	return n.eventLog.List(ctx, events.EventFilter{Type: typ, Newest: true, Limit: rootReplayEventLimit})
}

// rootUpdateBody assembles the chat.update request body for one root
// summary push (link unfurling disabled, issue #540), shared by the initial
// push and updateRoot's bounded stale-canonical retry (issue #894 review)
// so both attempts send the identical shape.
func rootUpdateBody(ch, ts, text string) map[string]any {
	return map[string]any{
		"channel":      ch,
		"ts":           ts,
		"text":         text,
		"unfurl_links": false,
	}
}

// rehomeDeadCanonical is updateRoot's bounded stale-canonical-key recovery
// (issue #894 review, belt-and-suspenders): deliver's stale-thread recovery
// migrates the root-summary bucket at the re-root source, so a canonical
// (thread:) key can only die here when a writer OUTSIDE deliver re-Put the
// session's thread row (tests, an external tool, another hub replica).
// When a session recorded against the dead key now resolves in ThreadStore
// to a different live root, the dead bucket is folded onto that session's
// live canonical key (foldCanonicalBucket re-records the registration, so
// later folds follow the live row) and the first such candidate key is
// returned for a single retry. Returns "" when no recorded session resolves
// elsewhere — the root is truly gone and the caller falls back to marking
// the body rendered. At most one candidate per call: no fold loop.
func (n *Notifier) rehomeDeadCanonical(ctx context.Context, key string) (newKey, ch, ts string) {
	if _, _, ok := splitThreadRootKey(key); !ok {
		return "", "", ""
	}
	for _, sid := range n.summaries.canonicalSessions(key) {
		liveCh, liveTS, _, liveOK, err := n.threads.Lookup(ctx, sid)
		if err != nil || !liveOK || liveTS == "" {
			continue
		}
		if candidate := threadRootKey(liveCh, liveTS); candidate != key {
			n.foldCanonicalBucket(sid, candidate)
			if newKey == "" {
				newKey, ch, ts = candidate, liveCh, liveTS
			}
		}
	}
	return newKey, ch, ts
}

// updateRoot pushes the current summary body of one planner session to its
// /plan root via chat.update (issue #574): it skips silently when the body
// did not change (chat.update is not a per-event broadcast), when the
// session has no thread mapping (no /plan root exists), and when Slack
// rejects the stored ts as stale (the root is gone; after one bounded
// rehome-and-retry for an externally re-homed canonical key, the body is
// still recorded as rendered so a vanished root stops re-attempting a
// doomed update on every later event).
func (n *Notifier) updateRoot(ctx context.Context, key string) {
	text, changed := n.summaries.render(key)
	if !changed {
		return
	}
	var ch, ts string
	if c, t, ok := splitThreadRootKey(key); ok {
		// Canonical shared-root key (issue #893): the (ch, ts) rides in
		// the key itself — no ThreadStore lookup.
		ch, ts = c, t
	} else if c, t, _, ok, err := n.threads.Lookup(ctx, key); err != nil {
		n.logRootErr("root summary thread lookup", err)
		return
	} else if !ok || t == "" {
		return // no /plan root for this session
	} else {
		ch, ts = c, t
		if canonical := threadRootKey(c, t); canonical != key {
			// Guard (issue #893): this session shares its Slack root with
			// fork siblings — fold any partial per-session bucket into
			// the canonical one so a fork can never chat.update over the
			// shared root's header and prior bullets (e.g. after a
			// transient lookup error skipped canonicalization upstream).
			// A stale-thread re-root cannot strand a canonical key here:
			// deliver's recovery migrates every live row off the dead
			// (ch, ts) in the ThreadStore, so this Lookup-derived key is
			// always the live root. The fold shares canonicalRootKey's
			// helper so the guard also RECORDS the canonical key
			// (issue #894 review): without the registration a later
			// re-root would see prev == "" and orphan the folded bucket
			// under the dead ts.
			n.foldCanonicalBucket(key, canonical)
			key = canonical
			if text, changed = n.summaries.render(key); !changed {
				return
			}
		}
	}
	// Disable link unfurling (issue #540), like post.
	body, err := json.Marshal(rootUpdateBody(ch, ts, text))
	if err != nil {
		n.logRootErr("root summary marshal", err)
		return
	}
	if err := n.chatUpdate(ctx, body); err != nil {
		if errors.Is(err, errStaleThread) {
			// Belt-and-suspenders (issue #894 review): the re-root source
			// (deliver) migrates the bucket itself, so this canonical key
			// can only die here when a writer OUTSIDE deliver re-Put the
			// session's thread row. When a session recorded against the
			// dead key now resolves to a different live root, fold the
			// bucket onto it and retry the push exactly once (bounded —
			// no loop); otherwise the body is recorded as rendered so a
			// vanished root stops re-attempting a doomed chat.update on
			// every later event (a new bullet still changes the body and
			// retries once).
			if retryKey, retryCh, retryTS := n.rehomeDeadCanonical(ctx, key); retryKey != "" {
				if newText, changed := n.summaries.render(retryKey); changed {
					key, ch, ts, text = retryKey, retryCh, retryTS, newText
					if body, err = json.Marshal(rootUpdateBody(ch, ts, text)); err == nil {
						err = n.chatUpdate(ctx, body)
					}
				}
			}
			if err == nil || errors.Is(err, errStaleThread) {
				n.summaries.markRendered(key, text)
				return
			}
			n.logRootErr("chat.update", err)
			return
		}
		n.logRootErr("chat.update", err)
		return
	}
	n.summaries.markRendered(key, text)
}

// chatUpdate performs one bounded chat.update attempt against the Slack
// Web API (the same Bearer-token transport and endpoint base as post's
// chat.postMessage; issue #574). Non-2xx or an ok:false reply is a failure;
// a body naming a stale-thread error code (isStaleThreadError — e.g. the
// deleted-root chat_not_found family) maps to errStaleThread. Like post, it
// never surfaces the bot token in errors or logs.
func (n *Notifier) chatUpdate(ctx context.Context, body []byte) error {
	rctx, cancel := context.WithTimeout(ctx, DefaultDeliverTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, n.apiBase+"/chat.update", bytes.NewReader(body))
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			return uerr.Err
		}
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+n.botToken)
	resp, err := n.client.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			// url.Error embeds the full request URL; unwrap so logs never
			// carry request internals (mirrors post).
			return uerr.Err
		}
		return err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxLoggedBodyBytes))
	_ = resp.Body.Close()
	var parsed struct {
		OK    *bool  `json:"ok"`
		Error string `json:"error"`
	}
	_ = json.Unmarshal(raw, &parsed) // best effort: tolerate non-JSON bodies
	if isStaleThreadError(parsed.Error) {
		return errStaleThread
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("slack api returned status %d", resp.StatusCode)
	}
	if parsed.OK != nil && !*parsed.OK {
		return fmt.Errorf("slack api rejected chat.update: %s", parsed.Error)
	}
	return nil
}

// logRootErr logs the first root-summary failure only (one-shot pattern,
// mirrors logThreadErr): a failing chat.update degrades the live summary
// but must never spam the log or affect alert delivery.
func (n *Notifier) logRootErr(what string, err error) {
	if !n.rootErrLogged {
		n.rootErrLogged = true
		log.Printf("notify: %s failed (root summary skipped): %v", what, err)
	}
}
