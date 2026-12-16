package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

var agentrunnerFooterRegex = regexp.MustCompile(`<!--\s*agentrunner-session:\s*([A-Za-z0-9_-]+)\s*-->`)

// PullReview represents the subset of GitHub's PR review REST response needed
// for conditional wake-up evaluation.
type PullReview struct {
	ID       int64  `json:"id"`
	State    string `json:"state"`
	Body     string `json:"body"`
	CommitID string `json:"commit_id"`
	HTMLURL  string `json:"html_url"`
	User     struct {
		Login string `json:"login"`
	} `json:"user"`
	SubmittedAt string `json:"submitted_at"`
}

// ReviewFetcher abstracts conditional GitHub PR review polling (If-None-Match).
type ReviewFetcher interface {
	// ListReviews fetches reviews for owner/repo PR #pr. When etag matches, it
	// returns (nil, etag, true, nil) representing HTTP 304 Not Modified (0 rate-limit cost).
	ListReviews(ctx context.Context, repo string, pr int, etag string) (reviews []PullReview, newETag string, notModified bool, err error)
}

// PRFinder is the optional extension used by WakeWatcher to discover open PRs
// for a branch. It is intentionally never required for review polling itself.
type PRFinder interface {
	// FindOpenPR returns the number of the open pull request whose head branch
	// matches branch in owner/repo, or 0 (with nil error) when none exists.
	FindOpenPR(ctx context.Context, repo, branch string) (int, error)
}

// GitHubReviewFetcher polls GitHub's REST API using conditional ETags.
type GitHubReviewFetcher struct {
	BaseURL       string
	Token         string
	TokenProvider TokenProvider
	HTTPClient    *http.Client
}

func (g *GitHubReviewFetcher) baseURL() string {
	base := strings.TrimRight(g.BaseURL, "/")
	if base == "" {
		base = "https://api.github.com"
	}
	return base
}

func (g *GitHubReviewFetcher) newRequest(ctx context.Context, rawURL string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "k8s-agents-session-hub")
	tok := g.Token
	if g.TokenProvider != nil {
		minted, terr := g.TokenProvider.Token(ctx)
		if terr != nil {
			return nil, fmt.Errorf("github auth token: %w", terr)
		}
		tok = minted
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return req, nil
}

func (g *GitHubReviewFetcher) httpClient() *http.Client {
	if g.HTTPClient != nil {
		return g.HTTPClient
	}
	return &http.Client{Timeout: 15 * time.Second}
}

func (g *GitHubReviewFetcher) ListReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/pulls/%d/reviews?per_page=100", g.baseURL(), repo, pr)
	req, err := g.newRequest(ctx, u)
	if err != nil {
		return nil, etag, false, err
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := g.httpClient().Do(req)
	if err != nil {
		return nil, etag, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotModified {
		return nil, etag, true, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return nil, etag, false, fmt.Errorf("github reviews %s#%d: HTTP %d: %s", repo, pr, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var reviews []PullReview
	if err := json.NewDecoder(resp.Body).Decode(&reviews); err != nil {
		return nil, etag, false, err
	}
	nextETag := resp.Header.Get("ETag")
	if nextETag == "" {
		nextETag = etag
	}
	return reviews, nextETag, false, nil
}

// FindOpenPR returns the number of the open pull request whose head branch
// matches branch in owner/repo via gh's pulls endpoint. It returns (0, nil)
// when no open PR exists. Errors surface transport/HTTP failures to the caller,
// which decides whether to link.
func (g *GitHubReviewFetcher) FindOpenPR(ctx context.Context, repo, branch string) (int, error) {
	parts := strings.Split(strings.TrimSpace(repo), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, fmt.Errorf("invalid repo %q", repo)
	}
	q := url.Values{}
	q.Set("head", parts[0]+":"+branch)
	q.Set("state", "open")
	q.Set("per_page", "1")
	u := fmt.Sprintf("%s/repos/%s/pulls?%s", g.baseURL(), repo, q.Encode())
	req, err := g.newRequest(ctx, u)
	if err != nil {
		return 0, err
	}
	resp, err := g.httpClient().Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return 0, fmt.Errorf("github open PR lookup %s [%s]: HTTP %d: %s", repo, branch, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var pulls []struct {
		Number int `json:"number"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pulls); err != nil {
		return 0, err
	}
	if len(pulls) == 0 {
		return 0, nil
	}
	return pulls[0].Number, nil
}

// ParseAgentrunnerSessionID extracts the archived ARC v2 review session UUID
// from the inert HTML comment footer posted by agentrunner/pkg/review/poster.go.
func ParseAgentrunnerSessionID(body string) string {
	m := agentrunnerFooterRegex.FindStringSubmatch(body)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

// ShouldWakeForReview returns true when rev is a newer, actionable PR review
// (skipping PENDING, DISMISSED, already-processed IDs, and clean APPROVE reviews
// with no actionable body).
func ShouldWakeForReview(rev PullReview, headSHA string, lastReviewID int64) bool {
	if rev.ID <= lastReviewID {
		return false
	}
	state := strings.ToUpper(strings.TrimSpace(rev.State))
	switch state {
	case "PENDING", "DISMISSED", "":
		return false
	case "APPROVED":
		// Skip clean approvals with no substantive comments.
		clean := strings.TrimSpace(agentrunnerFooterRegex.ReplaceAllString(rev.Body, ""))
		if clean == "" || strings.EqualFold(clean, "lgtm") {
			return false
		}
	}
	if headSHA != "" && rev.CommitID != "" && !strings.HasPrefix(rev.CommitID, headSHA) && !strings.HasPrefix(headSHA, rev.CommitID) {
		return false
	}
	return true
}

// BuildWakeupPrompt constructs the structured wake-up prompt injected into the
// interactive session when a PR review lands, enforcing critical evaluation and
// the configured WakePolicy ("evaluate-and-stage" vs "auto-push").
func BuildWakeupPrompt(meta *sessions.Metadata, rev PullReview) string {
	policy := effectiveWakePolicy(meta)
	reviewer := rev.User.Login
	if reviewer == "" {
		reviewer = "reviewer"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "A new GitHub PR review (%s) from @%s landed on %s#%d (review ID %d).\n\n", rev.State, reviewer, meta.Repo, meta.PRNumber, rev.ID)
	fmt.Fprintf(&b, "Instructions:\n")
	fmt.Fprintf(&b, "1. Fetch the full PR conversation, reviews, and inline diff comments (e.g. `gh pr view %d --comments` and `gh api repos/%s/pulls/%d/comments`).\n", meta.PRNumber, meta.Repo, meta.PRNumber)
	fmt.Fprintf(&b, "2. Critically evaluate every comment and suggested change against the codebase and test suite. Do NOT blindly apply incorrect or out-of-scope reviewer suggestions; note any disputed findings clearly.\n")
	fmt.Fprintf(&b, "3. Run the repo's verification checks (e.g. `just check`).\n")
	if policy == sessions.WakePolicyAutoPush {
		fmt.Fprintf(&b, "4. Policy is `auto-push`: commit and push accepted fixes to the PR branch, reply concisely to review threads, and summarize accepted vs. disputed findings.\n")
	} else {
		fmt.Fprintf(&b, "4. Policy is `evaluate-and-stage`: apply valid fixes locally and verify tests, but do NOT push commits to GitHub. Write a concise summary of accepted fixes vs. disputed findings for human sign-off.\n")
	}
	return b.String()
}

func effectiveWakePolicy(meta *sessions.Metadata) sessions.WakePolicy {
	if meta == nil || meta.WakePolicy == "" {
		return sessions.WakePolicyEvaluateAndStage
	}
	return meta.WakePolicy
}

func effectiveMaxWakeups(meta *sessions.Metadata) int {
	if meta == nil || meta.MaxWakeupsPerHumanTurn <= 0 {
		return sessions.DefaultMaxWakeupsPerHumanTurn
	}
	return meta.MaxWakeupsPerHumanTurn
}

// WakeupTickLock is an optional cross-replica per-tick claim used by
// WakeWatcher so only one hub replica sweeps per tick (the others skip the
// tick, avoiding N-fold GitHub polling). A nil lock on the watcher is a
// no-op that always claims, preserving single-replica behavior.
type WakeupTickLock interface {
	// TryClaim attempts a non-blocking claim of the sweep tick. When claimed
	// is true the caller holds the claim until the returned release function
	// is invoked (the claim must not outlive the sweep); claimed=false means
	// a peer replica holds the claim and the caller should skip its tick.
	// A non-nil error reports a claim failure; callers decide the fallback
	// (WakeWatcher fails open: the TriggerWakeup idempotency guard carries
	// correctness, and a lost tick only delays a wake by one interval).
	TryClaim(ctx context.Context) (release func(), claimed bool, err error)
}

// WakeWatcher polls GitHub PR reviews using conditional ETags and wakes linked
// interactive sessions subject to wake_policy and maxWakeupsPerHumanTurn.
type WakeWatcher struct {
	hub      *Server
	fetcher  ReviewFetcher
	interval time.Duration
	tickLock WakeupTickLock // optional cross-replica per-tick claim; nil = always claim

	mu    sync.Mutex
	etags map[string]string // "repo#pr" -> ETag
}

func NewWakeWatcher(hub *Server, fetcher ReviewFetcher, interval time.Duration) *WakeWatcher {
	return &WakeWatcher{
		hub:      hub,
		fetcher:  fetcher,
		interval: interval,
		etags:    map[string]string{},
	}
}

// Start launches the periodic PR watcher loop and returns a stop function.
func (w *WakeWatcher) Start(ctx context.Context) func() {
	if w == nil || w.fetcher == nil || w.interval <= 0 {
		return func() {}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(w.interval)
		defer t.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-t.C:
				w.PollOnce(wctx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// skippedAutoLinkBranch reports whether branch is a default/detached marker
// whose auto-linked PR is never useful.
func skippedAutoLinkBranch(branch string) bool {
	switch branch {
	case "main", "master", "HEAD":
		return true
	}
	return false
}

// maybeLinkOpenPR auto-link outcomes (see the method below).
const (
	linkActionNone = iota
	linkActionRefresh
	linkActionUnlinked
	linkActionLinked
)

// maybeLinkOpenPR auto-discovers an open PR whose head branch matches
// meta.Branch and links it to the session. It is best-effort: failures are
// logged and the session is left as-is so the next tick can retry.
//
// Explicitly user-linked PRs are authoritative and are never touched.
// An explicitly user-unlinked session (PRExplicitlyUnlinked) is likewise
// never auto-linked until the user explicitly links a PR again.
// Auto-linked PRs (PRAutoLinked) are re-evaluated on every tick: when the
// live branch has no open PR they are unlinked, and when it does, the link is
// moved to the matching PR, so a session is never stuck on a stale branch/PR.
func (w *WakeWatcher) maybeLinkOpenPR(ctx context.Context, meta *sessions.Metadata) {
	if meta == nil {
		return
	}
	finder, ok := w.fetcher.(PRFinder)
	if !ok {
		return
	}
	if meta.Status == sessions.StatusClosed || meta.SessionKind.IsAutomated() || meta.SessionKind == sessions.KindAnalyst {
		return
	}
	if meta.Repo == "" || meta.Branch == "" || skippedAutoLinkBranch(meta.Branch) {
		return
	}
	// Auto-link is only allowed for sessions that are unlinked or auto-linked.
	// A manual link wins.
	if meta.PRNumber != 0 && !meta.PRAutoLinked {
		return
	}
	// An explicit user unlink is authoritative too: never re-link it.
	if meta.PRExplicitlyUnlinked {
		return
	}
	if effectiveWakePolicy(meta) == sessions.WakePolicyOff {
		return
	}
	pr, err := finder.FindOpenPR(ctx, meta.Repo, meta.Branch)
	if err != nil {
		log.Printf("wakeup: find open PR for %s#%s: %v", meta.Repo, meta.Branch, err)
		return
	}
	s := w.hub
	// Auto-link outcomes: none = the lookup result is dropped, refresh = the
	// session moved under the lookup and meta was refreshed from the fresh
	// record without a save, unlinked/linked = the record was mutated and
	// saved (the caller refreshes meta, sets Running, and broadcasts).
	var action int
	updated, err := s.state.Update(ctx, meta.SessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil // session deleted out from under the lookup
		}
		cur := *existing
		// A concurrent manual Link PR wins; the auto-link path is dropped.
		if cur.PRNumber != 0 && !cur.PRAutoLinked {
			return nil, nil
		}
		// A concurrent explicit unlink is authoritative too: the user just
		// removed the link while the lookup was in flight; do not re-link it.
		if cur.PRNumber == 0 && (meta.PRNumber != 0 || cur.PRExplicitlyUnlinked) {
			*meta = cur
			action = linkActionRefresh
			return nil, nil
		}
		// The branch/repo may have changed during the lookup; the result is
		// stale. Drop this link and let the next tick re-resolve live state.
		if cur.Branch != meta.Branch || cur.Repo != meta.Repo {
			*meta = cur
			action = linkActionRefresh
			return nil, nil
		}
		// Re-check lifecycle state inside the lock: the outer guards ran
		// against the stale index copy before the network call.
		if cur.Status == sessions.StatusClosed || cur.SessionKind.IsAutomated() || cur.SessionKind == sessions.KindAnalyst {
			return nil, nil
		}
		if effectiveWakePolicy(&cur) == sessions.WakePolicyOff {
			return nil, nil
		}
		if pr <= 0 {
			// No open PR for the live branch: unlink a stale auto-linked PR so
			// the session is not stuck showing the old branch/PR.
			if cur.PRNumber == 0 {
				return nil, nil
			}
			cur.PRNumber = 0
			cur.PRAutoLinked = false
			cur.LastProcessedReviewID = 0
			cur.WakeupsSinceHumanTurn = 0
			cur.LastReviewSessionID = ""
			cur.WakeSummary = ""
			cur.LastWakeAt = ""
			// Clear a needs-attention badge the stale PR left behind, mirroring
			// the explicit settings unlink path.
			if cur.Status == sessions.StatusNeedsAttention {
				if s.spawner != nil && s.spawner.Running(cur.SessionID) {
					cur.Status = sessions.StatusActive
				} else {
					cur.Status = sessions.StatusPaused
				}
			}
			cur.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			action = linkActionUnlinked
			return &cur, nil
		}
		if cur.PRNumber == pr && cur.PRAutoLinked {
			return nil, nil // already linked to this PR; nothing to do
		}
		cur.PRNumber = pr
		cur.PRAutoLinked = true
		cur.LastProcessedReviewID = 0
		cur.WakeupsSinceHumanTurn = 0
		cur.LastReviewSessionID = ""
		cur.WakeSummary = ""
		cur.LastWakeAt = ""
		// Clear a needs-attention badge the stale PR left behind, mirroring the
		// explicit settings relink path.
		if cur.Status == sessions.StatusNeedsAttention {
			if s.spawner != nil && s.spawner.Running(cur.SessionID) {
				cur.Status = sessions.StatusActive
			} else {
				cur.Status = sessions.StatusPaused
			}
		}
		cur.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		action = linkActionLinked
		return &cur, nil
	})
	if err != nil {
		switch action {
		case linkActionUnlinked:
			log.Printf("wakeup: persist unlinked PR for %s: %v", meta.Repo, err)
		case linkActionLinked:
			log.Printf("wakeup: persist linked PR %s#%d: %v", meta.Repo, pr, err)
		}
		// Load/refresh paths leave the session as-is so the next tick retries.
		return
	}
	if action == linkActionUnlinked || action == linkActionLinked {
		*meta = *updated
		meta.Running = s.spawner != nil && s.spawner.Running(meta.SessionID)
		s.broadcastSessionUpdate(meta)
	}
}

// SetTickLock installs the optional cross-replica per-tick claim (see
// WakeupTickLock). Nil keeps the watcher on its single-replica no-op default.
func (w *WakeWatcher) SetTickLock(l WakeupTickLock) {
	w.tickLock = l
}

// PollOnce performs one conditional-ETag sweep across all eligible interactive sessions.
func (w *WakeWatcher) PollOnce(ctx context.Context) {
	if w.tickLock != nil {
		release, claimed, err := w.tickLock.TryClaim(ctx)
		switch {
		case err != nil:
			// Fail open: proceed with the sweep. Correctness of overlapping
			// sweeps is carried by the TriggerWakeup idempotency guard; a lost
			// tick would only delay a wake by one interval.
			log.Printf("wakeup: tick claim error (proceeding with sweep): %v", err)
		case !claimed:
			// A peer replica is sweeping this tick: skip (no GitHub polling).
			log.Printf("wakeup: tick claim held by a peer replica; skipping sweep")
			return
		default:
			if release != nil {
				defer release()
			}
		}
	}
	metas := w.hub.listSessionMetas(ctx)
	if metas == nil {
		log.Printf("wakeup poll: metadata index unavailable, skipping sweep")
		return
	}
	for i := range metas {
		meta := metas[i]
		w.maybeLinkOpenPR(ctx, &meta)
		sessCtx, sessCancel := context.WithTimeout(ctx, 2*time.Minute)
		err := w.checkSession(sessCtx, &meta)
		sessCancel()
		if err != nil {
			log.Printf("wakeup check session %s error: %v", meta.SessionID, err)
		}
	}
}

func (w *WakeWatcher) checkSession(ctx context.Context, meta *sessions.Metadata) error {
	if meta.Status == sessions.StatusClosed || meta.SessionKind.IsAutomated() {
		return nil
	}
	if meta.Repo == "" || meta.PRNumber <= 0 {
		return nil
	}
	if effectiveWakePolicy(meta) == sessions.WakePolicyOff {
		return nil
	}
	if meta.WakeupsSinceHumanTurn >= effectiveMaxWakeups(meta) {
		return nil
	}

	prKey := fmt.Sprintf("%s#%d#%s#%s", meta.Repo, meta.PRNumber, meta.SessionID, meta.HeadSHA)
	w.mu.Lock()
	etag := w.etags[prKey]
	w.mu.Unlock()

	reviews, nextETag, notModified, err := w.fetcher.ListReviews(ctx, meta.Repo, meta.PRNumber, etag)
	if err != nil {
		return err
	}
	storeETag := func() {
		if nextETag != "" {
			w.mu.Lock()
			w.etags[prKey] = nextETag
			w.mu.Unlock()
		}
	}
	if notModified || len(reviews) == 0 {
		storeETag()
		return nil
	}

	// Pick the latest actionable review newer than LastProcessedReviewID.
	var latest *PullReview
	for i := range reviews {
		rev := reviews[i]
		if !ShouldWakeForReview(rev, meta.HeadSHA, meta.LastProcessedReviewID) {
			continue
		}
		if latest == nil || rev.ID > latest.ID {
			cp := rev
			latest = &cp
		}
	}
	if latest == nil {
		storeETag()
		return nil
	}

	// Only advance the cached ETag after TriggerWakeup succeeds so a transient
	// rejoin or prompt-injection failure is retried on the next poll tick.
	if err := w.hub.TriggerWakeup(ctx, meta, *latest); err != nil {
		return err
	}
	storeETag()
	return nil
}

// TriggerWakeup rehydrates (if paused) and injects a wake-up prompt into an
// interactive session, updating anti-ping-pong counters and needs-attention metadata.
func (s *Server) TriggerWakeup(ctx context.Context, meta *sessions.Metadata, rev PullReview) error {
	if meta.Status == sessions.StatusClosed || meta.SessionKind.IsAutomated() {
		return fmt.Errorf("cannot wake closed or automated session %s", meta.SessionID)
	}
	if meta.WakeupsSinceHumanTurn >= effectiveMaxWakeups(meta) {
		return fmt.Errorf("wakeup cap reached (%d/%d) for session %s", meta.WakeupsSinceHumanTurn, effectiveMaxWakeups(meta), meta.SessionID)
	}
	if s.spawner == nil {
		// Defense in depth for the role-split deploy (issue #520): a
		// spawner-less hub (web/ingestor roles) has no daemon endpoints to
		// wake. main.go already refuses to start the WakeWatcher without a
		// spawner; this guard turns any other wake path (e.g. a manual or
		// future caller) into a clean error instead of a nil-interface panic.
		return fmt.Errorf("no spawner configured: cannot wake session %s", meta.SessionID)
	}

	endpoint, running := s.spawner.Endpoint(meta.SessionID)
	if !running {
		rejoined, err := s.rejoinSession(ctx, meta)
		if err != nil {
			return fmt.Errorf("rejoin for wakeup: %w", err)
		}
		meta = rejoined
		endpoint, running = s.spawner.Endpoint(meta.SessionID)
		if !running {
			return fmt.Errorf("session %s not running after rejoin", meta.SessionID)
		}
	}

	prompt := BuildWakeupPrompt(meta, rev)
	now := time.Now().UTC().Format(time.RFC3339)

	// Commit wake-up bookkeeping before injecting the prompt so a store error
	// never causes duplicate prompt injection on the next poll tick.
	var prevWakeups int
	var prevReviewID int64
	var prevStatus sessions.Status
	var prevSummary string
	var prevRevSess string
	var prevWakeAt string
	out, uerr := s.state.Update(ctx, meta.SessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing != nil {
			meta = existing
		}
		if meta.Status == sessions.StatusClosed || meta.SessionKind.IsAutomated() || effectiveWakePolicy(meta) == sessions.WakePolicyOff {
			return nil, fmt.Errorf("session %s no longer eligible for wake-up (status=%s policy=%s)", meta.SessionID, meta.Status, effectiveWakePolicy(meta))
		}
		if meta.WakeupsSinceHumanTurn >= effectiveMaxWakeups(meta) {
			return nil, fmt.Errorf("wakeup cap reached (%d/%d) for session %s", meta.WakeupsSinceHumanTurn, effectiveMaxWakeups(meta), meta.SessionID)
		}
		// Cross-replica idempotency backstop: the row was re-loaded from the
		// store under the per-session lock, so this review may already have
		// been processed by a peer replica (or an earlier tick) since the
		// in-process ETag/ShouldWakeForReview checks ran. A nil fn result is a
		// no-op in every SessionStateStore implementation; the caller below
		// detects it and skips the prompt injection.
		if rev.ID <= meta.LastProcessedReviewID {
			return nil, nil
		}
		prevWakeups = meta.WakeupsSinceHumanTurn
		prevReviewID = meta.LastProcessedReviewID
		prevStatus = meta.Status
		prevSummary = meta.WakeSummary
		prevRevSess = meta.LastReviewSessionID
		prevWakeAt = meta.LastWakeAt

		meta.WakeupsSinceHumanTurn++
		meta.LastProcessedReviewID = rev.ID
		if reviewSessID := ParseAgentrunnerSessionID(rev.Body); reviewSessID != "" {
			meta.LastReviewSessionID = reviewSessID
		}
		meta.LastWakeAt = now
		meta.WakeSummary = fmt.Sprintf("Woken by %s review from @%s on %s#%d", rev.State, rev.User.Login, meta.Repo, meta.PRNumber)
		if effectiveWakePolicy(meta) == sessions.WakePolicyEvaluateAndStage {
			meta.Status = sessions.StatusNeedsAttention
		} else {
			meta.Status = sessions.StatusActive
		}
		meta.UpdatedAt = now
		return meta, nil
	})
	if uerr != nil {
		return uerr
	}
	if out == nil {
		// The idempotency guard above fired: this review is already processed.
		// Report success (nil) so the caller caches the ETag and stops polling,
		// without injecting a second wake-up prompt.
		return nil
	}

	cmdPayload := map[string]any{
		"type":              "prompt",
		"message":           prompt,
		"streamingBehavior": "followUp",
	}
	if err := s.postDaemonJSON(ctx, meta.SessionID, endpoint+"/api/cmd", cmdPayload); err != nil {
		// Roll back wake-up bookkeeping so the next poll tick can retry cleanly.
		_, _ = s.state.Update(ctx, meta.SessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, nil
			}
			existing.WakeupsSinceHumanTurn = prevWakeups
			existing.LastProcessedReviewID = prevReviewID
			existing.Status = prevStatus
			existing.WakeSummary = prevSummary
			existing.LastReviewSessionID = prevRevSess
			existing.LastWakeAt = prevWakeAt
			return existing, nil
		})
		return fmt.Errorf("inject wakeup prompt: %w", err)
	}

	meta.Running = true
	s.broadcastSessionUpdate(meta)
	return nil
}

func (s *Server) postDaemonJSON(ctx context.Context, sessionID, endpoint string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok, ok := s.tokens.daemonToken(sessionID); ok && tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("daemon %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
