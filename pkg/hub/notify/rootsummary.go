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
	"strconv"
	"strings"
	"sync"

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
// In-memory only (no persistence): a hub restart or replica change loses
// the bullet list — the same per-replica limitation memoryThreadStore
// documents (ThreadStore's default) — and only the replica running the
// event updates its view. The next issue_created re-seeds the session.
//
// All methods are safe for concurrent use; in production only the
// notifier goroutine calls them.
type rootSummary struct {
	mu       sync.Mutex
	order    []string                // planner session keys, insertion order (eviction)
	sessions map[string]*plannerRoot // planner session id -> root
	byIssue  map[string]*rootBullet  // "repo#N" -> bullet (later events find it)
	bySolve  map[string]*rootBullet  // solve session id -> bullet (session_updated match)
}

func newRootSummary() *rootSummary {
	return &rootSummary{
		sessions: map[string]*plannerRoot{},
		byIssue:  map[string]*rootBullet{},
		bySolve:  map[string]*rootBullet{},
	}
}

func issueIndexKey(repo string, number int) string {
	return repo + "#" + strconv.Itoa(number)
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
			old := p.bullets[0]
			p.bullets = p.bullets[1:]
			delete(s.byIssue, issueIndexKey(old.repo, old.number))
			if old.solveSessionID != "" {
				delete(s.bySolve, old.solveSessionID)
			}
		}
	}
	b.title = title
	if htmlURL != "" {
		b.url = htmlURL
	}
	return sessionID
}

// noteSessionStarted seeds (or refreshes) the tracked planner root for a
// planner_session_started event (issue #586): the session name and repo
// land in the header so bullets appended later render under the same
// "Planning …" header a /plan root gets, and UI-rooted planner sessions
// flip issue bullets/solve state like /plan roots. The name and repo are
// client-supplied and unvalidated upstream (handleCreateSession bounds them
// only by the request body cap), so they are flattened and capped here —
// header() renders both and rootBodyBudget truncates only bullets, so an
// uncapped seed could push every chat.update past Slack's payload limits
// (the live summary would silently stop updating for that session). The
// caps mirror the header's name handling (200 runes) and the repo cap used
// on the planner_session_started post path (256 runes). Returns the planner
// session key ("" when the id is empty).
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
		p.name = oneLine(name, 200)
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
// without a bullet flip. Returns the planner session key to update, or ""
// when nothing matched.
func (s *rootSummary) noteSessionUpdated(sessionID, name, status, repo string, issueNumber int) string {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if sessionID != "" && name != "" {
		if p := s.sessions[sessionID]; p != nil && p.name == "" {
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
	switch {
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
	switch ev.Type {
	case "planner_session_started":
		// Issue #586: seed the tracker for a planner session so its later
		// issue bullets render under the same "Planning …" header the root
		// was posted with. No bullets exist yet, so updateRoot is a no-op
		// push guard; the seed matters for the first issue_created.
		var p struct {
			SessionID   string `json:"session_id"`
			SessionName string `json:"session_name"`
			Repo        string `json:"repo"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return
		}
		key := n.summaries.noteSessionStarted(
			firstNonEmpty(p.SessionID, ev.SessionID), p.SessionName,
			firstNonEmpty(p.Repo, ev.Repo),
		)
		n.updateRoot(ctx, key)
	case "issue_created":
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			HTMLURL     string `json:"html_url"`
			Title       string `json:"title"`
			SessionID   string `json:"session_id"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return
		}
		key := n.summaries.noteIssueCreated(
			firstNonEmpty(p.SessionID, ev.SessionID),
			firstNonEmpty(p.Repo, ev.Repo),
			p.IssueNumber, p.HTMLURL, p.Title,
		)
		n.updateRoot(ctx, key)
	case "solve_started":
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			SessionID   string `json:"session_id"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return
		}
		key := n.summaries.noteSolveStarted(
			firstNonEmpty(p.Repo, ev.Repo), p.IssueNumber,
			firstNonEmpty(p.SessionID, ev.SessionID),
		)
		n.updateRoot(ctx, key)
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
			return
		}
		key := n.summaries.noteSessionUpdated(
			firstNonEmpty(p.Session.SessionID, ev.SessionID),
			p.Session.SessionName, p.Session.Status,
			firstNonEmpty(p.Session.Repo, ev.Repo), p.Session.IssueNumber,
		)
		n.updateRoot(ctx, key)
	case "pr_merged":
		var p struct {
			Repo string `json:"repo"`
			Head string `json:"head"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return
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
			return
		}
		key := n.summaries.notePREvent(firstNonEmpty(p.Repo, ev.Repo), number)
		n.updateRoot(ctx, key)
	}
}

// updateRoot pushes the current summary body of one planner session to its
// /plan root via chat.update (issue #574): it skips silently when the body
// did not change (chat.update is not a per-event broadcast), when the
// session has no thread mapping (no /plan root exists), and when Slack
// rejects the stored ts as stale (the root is gone; the body is still
// recorded as rendered so a vanished root stops re-attempting a doomed
// update on every later event).
func (n *Notifier) updateRoot(ctx context.Context, key string) {
	text, changed := n.summaries.render(key)
	if !changed {
		return
	}
	ch, ts, ok, err := n.threads.Lookup(ctx, key)
	if err != nil {
		n.logRootErr("root summary thread lookup", err)
		return
	}
	if !ok || ts == "" {
		return // no /plan root for this session
	}
	// Disable link unfurling (issue #540), like post.
	body, err := json.Marshal(map[string]any{
		"channel":      ch,
		"ts":           ts,
		"text":         text,
		"unfurl_links": false,
	})
	if err != nil {
		n.logRootErr("root summary marshal", err)
		return
	}
	if err := n.chatUpdate(ctx, body); err != nil {
		if errors.Is(err, errStaleThread) {
			// The root is gone; record the body as rendered so a vanished
			// root stops re-attempting a doomed chat.update on every later
			// event (a new bullet still changes the body and retries once).
			n.summaries.markRendered(key, text)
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
