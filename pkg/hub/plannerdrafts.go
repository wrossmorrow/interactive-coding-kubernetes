package hub

// Planner issue-draft submission (issue #594): a Go port of the UI's draft
// chain parser (extractMarkedDrafts / resolveDraftDependencies in
// ui/static/board.js) plus SubmitPlannerDrafts, the single submission path
// the Slack !submit command drives. A planner session drafts issues as
// <!-- BEGIN issue-draft --> … <!-- END issue-draft --> blocks (often a
// multi-issue chain whose bodies carry "Depends on: <title>" lines); this
// file reads the latest assistant message of a planner transcript, creates
// the drafted issues in dependency order (rewriting "Depends on: <title>"
// lines to the real "Depends on #N" numbers of earlier drafts in the same
// batch), links each issue back to the session, publishes issue_created, and
// dispatches "/solve" comments or the queued-solve label per mode.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Planner draft submission modes: the follow-up each created issue gets
// after creation (mirroring POST /api/board/issues' solve / queue_solve
// flags).
const (
	// PlannerDraftModeSolve posts the "/solve" comment on each created
	// issue, dispatching an immediate solve.
	PlannerDraftModeSolve = "solve"
	// PlannerDraftModeQueue applies the "queued-solve" label (best-effort,
	// same as the UI) so the queued-solve workflow dispatches /solve once
	// each issue's open dependencies close.
	PlannerDraftModeQueue = "queue"
)

// validPlannerDraftMode reports whether mode is a supported submission mode.
func validPlannerDraftMode(mode string) bool {
	switch mode {
	case "", PlannerDraftModeSolve, PlannerDraftModeQueue:
		return true
	}
	return false
}

// IssueDraft is one planner-drafted issue parsed from a marked issue-draft
// block (board.js's { title, body }).
type IssueDraft struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

// PlannerDraftSubmission records one issue SubmitPlannerDrafts created (or
// reused from the session's submission ledger). Solve/Queued report which
// follow-up actually succeeded on that issue; a queued-solve label failure
// is logged and flagged with QueueLabelFailed rather than aborting the
// submission (matching the web flow), and a retried !submit queue re-attempts
// the label so the failure stays recoverable.
type PlannerDraftSubmission struct {
	Title       string `json:"title"`
	IssueNumber int    `json:"issue_number"`
	HTMLURL     string `json:"html_url"`
	Solve       bool   `json:"solve,omitempty"`
	Queued      bool   `json:"queued,omitempty"`
	// QueueLabelFailed marks a queue-mode issue whose "queued-solve" label
	// POST failed (e.g. a 422 for a missing label): the issue exists but is
	// NOT on the queued-solve queue, so callers surface it instead of the
	// bare "✓ #N" line (issue #594 review).
	QueueLabelFailed bool `json:"queue_label_failed,omitempty"`
	// Reused marks an issue an earlier submission of this session already
	// created (the ledger in sessions.Metadata.SubmittedDrafts): a retry after
	// a partial failure reports it without re-creating or re-dispatching it.
	Reused bool `json:"reused,omitempty"`
	// BlockedBy marks a solve-mode dispatch the hub refused because the
	// task's internal dependency tasks are not done (issue #732): /solve was
	// NOT posted (re-dispatch) — or the freshly created issue was queued
	// instead (first dispatch) — and BlockedBy lists the blockers ("<id> (\"<title>\", <status>)").
	BlockedBy string `json:"blocked_by,omitempty"`
}

// Marker comments wrapping a planner draft block (board.js
// ISSUE_DRAFT_BEGIN / ISSUE_DRAFT_END).
const (
	issueDraftBeginMarker = "<!-- BEGIN issue-draft -->"
	issueDraftEndMarker   = "<!-- END issue-draft -->"
)

// Draft-block title patterns (board.js extractIssueDraft): the planner
// writes "Title: <title>" (case-insensitive, any indent) or a leading
// "# Heading"; the body starts at "## Problem" when present.
var (
	draftTitleRegex   = regexp.MustCompile(`(?mi)^\s*Title\s*:\s*(.+?)\s*$`)
	draftHeadingRegex = regexp.MustCompile(`(?m)^#\s+(.+?)\s*$`)
	draftProblemRegex = regexp.MustCompile(`(?m)^##\s+Problem\s*$`)
)

// draftDepLineRegex matches a "Depends on:" / "Blocked by:" dependency line
// (board.js DEP_LINE_RE, case-insensitive): group 1 is the label prefix
// (including any list-bullet prefix and trailing space), group 2 the raw
// target title (possibly empty or already carrying #N).
var draftDepLineRegex = regexp.MustCompile(`(?i)^([ \t]*(?:[-*][ \t]+)?(?:depends[ \t]+on|blocked[ \t]+by)[ \t]*:?[ \t]*)(.*)$`)

// draftFenceLineRegex toggles fenced-code tracking line-by-line in
// dependency rewriting (board.js parseDependencyLines).
var draftFenceLineRegex = regexp.MustCompile(`^[ \t]*(` + "`" + `{3,}|~{3,})`)

// extractIssueDraftFromBlock parses one marked issue-draft block's raw text
// into an IssueDraft (board.js extractIssueDraft). Draft-level metadata
// between the title line and "## Problem" (e.g. "Depends on: <title>") is
// kept in the body so dependency resolution still sees it.
func extractIssueDraftFromBlock(raw string) IssueDraft {
	return extractIssueDraft(raw, strings.TrimSpace(raw))
}

// extractIssueDraft parses one issue draft out of raw, locating the title
// line and the "## Problem" heading with the regexes on locator but slicing
// the title/body from raw. Passing raw = original message and locator =
// maskFencedRegions-masked text (masking preserves byte offsets, so indices
// into locator address the same bytes in raw) keeps the unmarked fallback
// fence-immune: an earlier fenced code block containing a "Title:"/
// "## Problem" example must not win over the real draft outside the fence
// (issue #644 review). Marked blocks call it with locator = the trimmed
// block text.
func extractIssueDraft(raw, locator string) IssueDraft {
	titleMatch := draftTitleRegex.FindStringSubmatchIndex(locator)
	headingMatch := draftHeadingRegex.FindStringSubmatchIndex(locator)
	title := ""
	if titleMatch != nil {
		title = strings.TrimSpace(raw[titleMatch[2]:titleMatch[3]])
	} else if headingMatch != nil {
		title = strings.TrimSpace(raw[headingMatch[2]:headingMatch[3]])
	}
	titleLocate := titleMatch
	if titleLocate == nil {
		titleLocate = headingMatch
	}
	problemLocate := draftProblemRegex.FindStringSubmatchIndex(locator)
	if problemLocate != nil {
		head := ""
		if titleLocate != nil {
			if after := titleLocate[1]; after < problemLocate[0] {
				head = strings.TrimSpace(raw[after:problemLocate[0]])
			}
		}
		problemBody := strings.TrimSpace(raw[problemLocate[0]:])
		if head != "" {
			return IssueDraft{Title: title, Body: head + "\n" + problemBody}
		}
		return IssueDraft{Title: title, Body: problemBody}
	}
	body := raw
	if titleLocate != nil {
		body = strings.TrimSpace(raw[:titleLocate[0]] + "\n" + raw[titleLocate[1]:])
	}
	return IssueDraft{Title: title, Body: body}
}

// maskFencedRegions blanks every byte of a fenced code block (including the
// fence lines) with spaces, preserving the text length so an index into the
// masked text addresses the same byte offset in the original message. Marker
// scanning uses it to stay fence-immune (markers inside fenced code blocks
// are ignored) without deleting the fenced content itself when draft bodies
// are sliced out of the original text (issue #594 review).
func maskFencedRegions(text string) string {
	if !strings.Contains(text, "`") && !strings.Contains(text, "~") {
		return text
	}
	lines := strings.Split(text, "\n")
	inFence := false
	for i, line := range lines {
		if draftFenceLineRegex.MatchString(line) {
			inFence = !inFence
			lines[i] = strings.Repeat(" ", len(line))
		} else if inFence {
			lines[i] = strings.Repeat(" ", len(line))
		}
	}
	return strings.Join(lines, "\n")
}

// extractMarkedDrafts scans one message's text for marked issue-draft blocks
// (board.js extractMarkedDrafts). Blocks with no usable content are skipped;
// an unterminated block ends the scan (blocks after it are not considered).
// Marked blocks inside fenced code blocks are ignored, but block bodies are
// sliced from the ORIGINAL message text so fenced commands/snippets within a
// draft survive into the submitted issue (issue #594 review: slicing from
// fence-stripped text silently deleted every fenced code block inside a
// draft).
func extractMarkedDrafts(text string) []IssueDraft {
	masked := maskFencedRegions(text)
	var drafts []IssueDraft
	idx := 0
	for {
		begin := strings.Index(masked[idx:], issueDraftBeginMarker)
		if begin < 0 {
			break
		}
		begin += idx + len(issueDraftBeginMarker)
		end := strings.Index(masked[begin:], issueDraftEndMarker)
		if end < 0 {
			break // unterminated block: ignored, and stops the scan
		}
		if block := strings.TrimSpace(text[begin : begin+end]); block != "" {
			drafts = append(drafts, extractIssueDraftFromBlock(block))
		}
		idx = begin + end + len(issueDraftEndMarker)
	}
	return drafts
}

// extractPlannerDrafts returns the issue drafts of a planner transcript
// (board.js extractIssueDrafts semantics), keeping marked blocks
// authoritative (issue #640):
//
//  1. the LATEST assistant message carrying at least one marked issue-draft
//     block wins — marked drafts always take precedence, even when a later
//     assistant message looks structured;
//  2. otherwise, the latest non-empty assistant message is accepted as a
//     single unmarked IssueDraft only when it looks structured — a title
//     line ("Title: …" or a leading "# Heading") AND a "## Problem" heading,
//     both located on maskFencedRegions-masked text so titles/"## Problem"
//     inside fenced code blocks do not count. The body is sliced from the
//     ORIGINAL message text (extractIssueDraft, whose indices come from the
//     masked locator) so an earlier fenced example cannot hijack the draft
//     and fenced content inside the draft itself survives, the same rule
//     extractMarkedDrafts follows.
//
// Plain Q&A / open-question turns (no title + no "## Problem" section) yield
// nil, so !submit on a chatty planner session never creates junk issues.
func extractPlannerDrafts(msgs []map[string]any) []IssueDraft {
	for i := len(msgs) - 1; i >= 0; i-- {
		role, _ := msgs[i]["role"].(string)
		if role != "assistant" {
			continue
		}
		txt := extractMessageText(msgs[i])
		if strings.TrimSpace(txt) == "" {
			continue
		}
		if drafts := extractMarkedDrafts(txt); len(drafts) > 0 {
			return drafts
		}
	}
	// Unmarked single-draft fallback (board.js extractIssueDraft): the latest
	// non-empty assistant message, gated on the structured draft shape.
	for i := len(msgs) - 1; i >= 0; i-- {
		role, _ := msgs[i]["role"].(string)
		if role != "assistant" {
			continue
		}
		txt := extractMessageText(msgs[i])
		if strings.TrimSpace(txt) == "" {
			continue
		}
		masked := maskFencedRegions(txt)
		titled := draftTitleRegex.MatchString(masked) || draftHeadingRegex.MatchString(masked)
		if titled && draftProblemRegex.MatchString(masked) {
			// Locate title/"## Problem" on the masked text but slice the
			// draft from the original message (issue #644 review): re-running
			// the regexes on txt would let a fenced example earlier in the
			// message win over the real draft that passed the gate.
			return []IssueDraft{extractIssueDraft(txt, masked)}
		}
		break // only the latest non-empty assistant message is considered
	}
	return nil
}

// draftDepTarget is one dependency line found in a draft body.
type draftDepTarget struct {
	line   int
	prefix string
	target string
}

// parseDependencyLines scans a draft body for "Depends on:" / "Blocked by:"
// lines (board.js parseDependencyLines; lines inside fenced code blocks are
// skipped) and returns one entry per match in document order.
func parseDependencyLines(body string) []draftDepTarget {
	if body == "" {
		return nil
	}
	var out []draftDepTarget
	inFence := false
	for i, line := range strings.Split(body, "\n") {
		if draftFenceLineRegex.MatchString(line) {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		if m := draftDepLineRegex.FindStringSubmatch(line); m != nil {
			out = append(out, draftDepTarget{line: i, prefix: m[1], target: strings.TrimSpace(m[2])})
		}
	}
	return out
}

// resolveDraftDependencies rewrites "Depends on: <title>" lines in a draft
// body to "Depends on #<n>" using resolvedByTitle (lowercased exact title →
// issue number, from earlier drafts of the same submission batch). Lines
// that already carry a #N reference, lines whose title is not in the map,
// and lines inside fenced code blocks are left untouched. Pure: applying it
// twice is a no-op the second time (board.js resolveDraftDependencies).
func resolveDraftDependencies(body string, resolvedByTitle map[string]int) string {
	if body == "" || len(resolvedByTitle) == 0 {
		return body
	}
	deps := parseDependencyLines(body)
	if len(deps) == 0 {
		return body
	}
	lines := strings.Split(body, "\n")
	for _, dep := range deps {
		if dep.target == "" || strings.Contains(dep.target, "#") {
			continue
		}
		n, ok := resolvedByTitle[strings.ToLower(dep.target)]
		if !ok {
			continue
		}
		prefix := strings.TrimRight(dep.prefix, " \t")
		prefix = strings.TrimSuffix(prefix, ":")
		lines[dep.line] = prefix + " #" + strconv.Itoa(n)
	}
	return strings.Join(lines, "\n")
}

// submitMuRoot guards submitMus, the session-keyed submission mutexes.
var (
	submitMuRoot sync.Mutex
	submitMus    = map[string]*sync.Mutex{}
)

// submitSessionMutex returns the mutex serializing submissions for one
// session (issue #594 review): two concurrent !submit calls for the same
// session must not both pass the submitted-ledger read with an empty ledger
// and duplicate every created issue plus double-dispatch /solve. The map is
// keyed by session id and only ever grows with distinct submitting sessions.
func submitSessionMutex(sessionID string) *sync.Mutex {
	submitMuRoot.Lock()
	defer submitMuRoot.Unlock()
	mu, ok := submitMus[sessionID]
	if !ok {
		mu = &sync.Mutex{}
		submitMus[sessionID] = mu
	}
	return mu
}

// SubmitPlannerDrafts creates the drafted issues of a planner session as
// GitHub issues, in draft (dependency) order, and reports each one. It is
// the Go twin of the UI's draft-chain submission (issue #594):
//
//   - reads the planner transcript with sessions.ReadTranscript (the same
//     read handleGetTranscript serves) and extracts the marked drafts of the
//     latest assistant message carrying them;
//   - creates each draft in order on the session's home repo, resolving
//     intra-batch "Depends on: <title>" lines to the real "Depends on #N"
//     numbers of the drafts already created;
//   - records each issue on the session via linkIssueToSession (IssueRefs +
//     legacy IssueNumbers) and publishes issue_created (the Slack thread
//     alert);
//   - mode ""/solve/queue selects the follow-up: plain create, a "/solve"
//     comment (dispatch), or the best-effort "queued-solve" label — the same
//     semantics as POST /api/board/issues' solve / queue_solve flags.
//
// On a GitHub failure the issues created so far are returned with the
// error (a partial batch leaves those issues linked and recorded in the
// session's submission ledger, so retrying skips them instead of creating
// duplicates). Token-redaction of error messages is handled by githubPost.
func (s *Server) SubmitPlannerDrafts(ctx context.Context, sessionID, mode string) ([]PlannerDraftSubmission, error) {
	return s.submitPlannerDrafts(ctx, sessionID, mode, nil, nil)
}

// SubmitPlannerDraftsSelected is SubmitPlannerDrafts restricted to the
// drafts at the given 0-based positions of the session's latest draft chain
// (issue #595: the natural-language submit-intent router routes "create #1
// and #2"-style requests through the same deterministic primitive). indices
// must be unique and in range or the call fails before creating anything;
// the selected drafts are submitted in ascending index (draft) order, so
// unsorted indices still resolve intra-chain "Depends on: <title>" lines
// correctly. A draft depending on a non-selected title keeps its literal
// "Depends on: <title>" line (unresolvable within the selected subset). This is the
// slackbot.DraftSubsetSubmitter seam.
func (s *Server) SubmitPlannerDraftsSelected(ctx context.Context, sessionID, mode string, indices []int) ([]PlannerDraftSubmission, error) {
	return s.submitPlannerDrafts(ctx, sessionID, mode, indices, nil)
}

// SubmitPlannerDraftsSelectedVerified is SubmitPlannerDraftsSelected with
// per-draft title fingerprints verified INSIDE the submission pipeline
// (issue #656 review): fingerprints maps each selected 0-based index to the
// expected draftseam.TitleFingerprint of its title, and after the pipeline's
// own post-flush transcript re-read — still under submitSessionMutex, before
// any GitHub call — every selected draft's current title fingerprint must
// match. A caller that fingerprint-verified a draft against a pre-read
// snapshot (e.g. the Slack reaction handler) can therefore close its
// verify-then-submit TOCTOU: if the planner re-drafted between the pre-read
// and the post-flush read, the submission fails closed instead of creating
// whatever draft now occupies the requested ordinal. indices must be non-nil
// and fingerprints non-nil with an entry for every selected index (a missing
// or empty entry is a mismatch, not a pass).
func (s *Server) SubmitPlannerDraftsSelectedVerified(ctx context.Context, sessionID, mode string, indices []int, fingerprints map[int]string) ([]PlannerDraftSubmission, error) {
	if len(indices) == 0 {
		return nil, errors.New("SubmitPlannerDraftsSelectedVerified requires at least one selected index")
	}
	if fingerprints == nil {
		return nil, errors.New("SubmitPlannerDraftsSelectedVerified requires the expected title fingerprints")
	}
	return s.submitPlannerDrafts(ctx, sessionID, mode, indices, fingerprints)
}

// PlannerDrafts returns the issue drafts of a planner session's latest
// assistant message (marked blocks, or the unmarked single-draft fallback —
// see extractPlannerDrafts; issue #595's draft registry): the read-only
// listing the Slack intent router consults to decide whether a thread's
// freeform message can even be a submit request, and to bound the
// classifier's index space. Same best-effort pre-read daemon flush as
// SubmitPlannerDrafts. This is the slackbot.PlannerDraftReader seam.
func (s *Server) PlannerDrafts(ctx context.Context, sessionID string) ([]IssueDraft, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	// Require the session to exist: an unknown id is an error, not an empty
	// listing (same check SubmitPlannerDrafts does up front).
	if _, err := s.state.Get(ctx, sessionID); err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, fmt.Errorf("session %s not found", sessionID)
		}
		return nil, fmt.Errorf("read session metadata: %w", err)
	}
	s.flushPlannerSession(ctx, sessionID)
	msgs, err := sessions.ReadTranscript(ctx, s.store, sessionID)
	if err != nil {
		return nil, fmt.Errorf("read transcript: %w", err)
	}
	return extractPlannerDrafts(msgs), nil
}

// submitPlannerDrafts is the shared submission pipeline (see
// SubmitPlannerDrafts / SubmitPlannerDraftsSelected). indices == nil
// submits the whole chain; otherwise only the addressed positions do
// (validated up front, before any GitHub call). When the session has
// TaskStore tasks (issue #698) the task-backed pipeline wins instead — the
// draft indices then address positions of the session's task list.
func (s *Server) submitPlannerDrafts(ctx context.Context, sessionID, mode string, indices []int, expectedFingerprints map[int]string) ([]PlannerDraftSubmission, error) {
	if !validPlannerDraftMode(mode) {
		return nil, fmt.Errorf("invalid submit mode %q: want one of \"\" (create only), %q, %q", mode, PlannerDraftModeSolve, PlannerDraftModeQueue)
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("session id is required")
	}
	// Serialize concurrent submissions for the same session (issue #594
	// review): the submitted-ledger read below and the ledger writes in the
	// create loop are only idempotent when one submission runs to completion
	// before the next starts. Slack's envelope dedup does not help — two
	// allowlisted users in the same plan thread send distinct envelopes.
	// Submissions are rare and bounded by the GitHub API calls themselves,
	// so holding the lock across the whole check-then-create sequence is the
	// simple, correct serialization.
	mu := submitSessionMutex(sessionID)
	mu.Lock()
	defer mu.Unlock()
	meta, err := s.state.Get(ctx, sessionID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, fmt.Errorf("session %s not found", sessionID)
		}
		return nil, fmt.Errorf("read session metadata: %w", err)
	}
	repo := strings.TrimSpace(meta.Repo)
	if !validBoardRepo(repo) {
		return nil, fmt.Errorf("session %s has no valid repo; cannot submit its drafts", sessionID)
	}
	if s.githubAppTokenProvider == nil {
		return nil, errors.New("hub has no GitHub App token provider configured; cannot submit drafts")
	}
	// Task-backed submission (issue #698): when the session has TaskStore
	// tasks, they win over the transcript draft path for this submission —
	// the two sources are never mixed. The legacy draft indices map onto
	// the task list's positions (created_at order), and the verified seam's
	// title fingerprints are checked against the task titles inside the
	// task pipeline. A zero-task session keeps the transcript path below,
	// unchanged.
	if s.tasks != nil {
		tasks, terr := s.tasks.ListTasks(ctx, sessionID)
		if terr != nil {
			return nil, fmt.Errorf("list session tasks: %w", terr)
		}
		if len(tasks) > 0 {
			selected, sortedIdx, serr := taskSelectionForSubmit(tasks, indices)
			if serr != nil {
				return nil, serr
			}
			// Verified-seam fingerprints (issue #656 review): keyed by the
			// caller's original draft indices, now checked against the task
			// titles occupying those positions of the task list — a mismatch
			// fails closed before any GitHub call, like the transcript path.
			if expectedFingerprints != nil {
				for _, idx := range sortedIdx {
					want := expectedFingerprints[idx]
					if want == "" || want != draftseam.TitleFingerprint(strings.TrimSpace(tasks[idx].Title)) {
						return nil, fmt.Errorf("draft %d of session %s was re-drafted after this draft message was posted (title no longer matches); nothing was submitted — re-react on the newest draft message", idx, sessionID)
					}
				}
			}
			// Abandoned drafts are never submitted (the abandon_draft tool's
			// do-not-submit invariant) — filter them out of the selection.
			// Index/fingerprint verification above stays against the full
			// task list, so abandoning a task never shifts the caller's
			// draft indices.
			selected = slices.DeleteFunc(slices.Clone(selected), func(t state.Task) bool {
				return !taskSubmittable(t)
			})
			return s.submitTaskDrafts(ctx, sessionID, mode, meta, selected)
		}
	}
	// Flush the live daemon first (issue #594 review): daemons only upload on
	// their ~30s interval, so a !submit typed right after the planner printed
	// its chain would otherwise read a store that lags the running session and
	// report "no drafts found". The web flow does the same best-effort flush
	// (loadLatestAssistantText in ui/static/board.js) before reading.
	s.flushPlannerSession(ctx, sessionID)
	msgs, err := sessions.ReadTranscript(ctx, s.store, sessionID)
	if err != nil {
		return nil, fmt.Errorf("read transcript: %w", err)
	}
	drafts := extractPlannerDrafts(msgs)
	if len(drafts) == 0 {
		return nil, errors.New("no issue-draft drafts found in the planner's latest transcript message " +
			"(no <!-- BEGIN issue-draft --> marked blocks and no unmarked single draft with a " +
			"Title/# Heading line and a ## Problem section; the session may not have flushed its " +
			"transcript yet; retry once the planner has finished drafting)")
	}
	if indices != nil {
		// Subset validation up front: out-of-range or duplicated indices fail
		// before any issue is created (issue #595). Submit in ascending draft
		// order so intra-chain "Depends on: <title>" resolution (which scans
		// the batch in order) rewrites to real issue numbers even when the
		// caller (e.g. the LLM submit-intent router) listed indices unsorted.
		indices = slices.Clone(indices)
		slices.Sort(indices)
		seen := map[int]bool{}
		selected := make([]IssueDraft, 0, len(indices))
		for _, idx := range indices {
			if idx < 0 || idx >= len(drafts) || seen[idx] {
				return nil, fmt.Errorf("draft index %d out of range or duplicated (session has %d drafts)", idx, len(drafts))
			}
			seen[idx] = true
			selected = append(selected, drafts[idx])
		}
		// Fingerprint verification (issue #656 review), applied only when the
		// caller supplied expected fingerprints (SubmitPlannerDraftsSelectedVerified):
		// the read above is the
		// snapshot this submission actually uses, so verify the caller's
		// expected title fingerprints against it here — under the session
		// mutex and before any GitHub call — instead of trusting a pre-read
		// the caller took before the flush. A mismatch (or a missing/empty
		// entry) means the planner re-drafted between the caller's check and
		// this read; fail closed.
		if expectedFingerprints != nil {
			for i, idx := range indices {
				want := expectedFingerprints[idx]
				if want == "" || want != draftseam.TitleFingerprint(selected[i].Title) {
					return nil, fmt.Errorf("draft %d of session %s was re-drafted after this draft message was posted (title no longer matches); nothing was submitted — re-react on the newest draft message", idx, sessionID)
				}
			}
		}
		drafts = selected
	}
	// Validate every title before creating anything: a half-titled batch
	// would leave the chain partially created on a GitHub 422 anyway.
	for _, d := range drafts {
		if strings.TrimSpace(d.Title) == "" {
			return nil, errors.New("an issue draft has no Title line; fix the planner transcript and retry")
		}
	}
	tok, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("mint GitHub App token: %w", err)
	}
	// Intra-batch dependency resolution: lowercased draft title → created
	// issue number, so a later draft's "Depends on: <earlier title>" line
	// rewrites to the real issue number (board.js resolvedDraftIssues). It is
	// seeded from the session's submission ledger so a retried chain still
	// resolves dependencies onto the issues an earlier attempt created.
	resolved := map[string]int{}
	ledger := map[string]sessions.SubmittedDraft{}
	for _, sub := range meta.SubmittedDrafts {
		if t := strings.ToLower(strings.TrimSpace(sub.Title)); t != "" && sub.IssueNumber > 0 {
			resolved[t] = sub.IssueNumber
			ledger[t] = sub
		}
	}
	var subs []PlannerDraftSubmission
	for _, d := range drafts {
		title := strings.TrimSpace(d.Title)
		key := strings.ToLower(title)
		if prior, ok := ledger[key]; ok && prior.IssueNumber > 0 {
			// Idempotent retry (issue #594 review): this draft's issue already
			// exists from an earlier submission of the same session. Report it
			// without re-creating the issue or re-posting /solve (a second
			// comment would double-dispatch the solve automation) — unless the
			// ledger shows the /solve comment never landed, in which case the
			// comment is re-attempted so a failed dispatch is recoverable
			// (issue #594 review). Symmetrically, a queue-mode retry
			// re-attempts a queued-solve label that an earlier attempt failed
			// to apply (issue #594 review), so the issue can still land on the
			// queued-solve queue after e.g. the label is created on the repo.
			sub := PlannerDraftSubmission{
				Title:       prior.Title,
				IssueNumber: prior.IssueNumber,
				HTMLURL:     prior.HTMLURL,
				Reused:      true,
				Solve:       prior.SolveDispatched,
				Queued:      prior.QueuedDispatched,
			}
			// Heal a missing issue↔session link on an idempotent retry (issue
			// #598 review): linkIssueToSession is fail-open (logs and swallows
			// store errors), so a transient metadata-store write failure
			// between the create-path link and recordSubmittedDraft leaves an
			// issue in the ledger without any IssueRefs/IssueNumbers link —
			// invisible on the board and unhealed by later retries. Re-link
			// only when the session is actually missing it (checked against
			// the meta read above) so a normal already-linked retry pays no
			// redundant metadata Save / SSE broadcast, and do it BEFORE the
			// dispatch re-attempts below so a failing re-dispatch still heals
			// the link before returning its error.
			if !sessionIssueLinked(meta, repo, prior.IssueNumber) {
				s.linkIssueToSession(ctx, sessionID, prior.IssueNumber, repo)
			}
			if mode == PlannerDraftModeSolve && !prior.SolveDispatched {
				if err := s.postSolveComment(ctx, tok, repo, prior.IssueNumber); err != nil {
					return append(subs, sub), fmt.Errorf("issue #%d exists but re-dispatching its /solve comment failed: %w", prior.IssueNumber, err)
				}
				sub.Solve = true
				prior.SolveDispatched = true
				ledger[key] = prior
				s.recordSubmittedDraft(ctx, sessionID, prior.Title, prior.IssueNumber, prior.HTMLURL, true, prior.QueuedDispatched)
			}
			if mode == PlannerDraftModeQueue && !prior.QueuedDispatched {
				if err := s.applyQueuedSolveLabel(ctx, tok, repo, prior.IssueNumber); err != nil {
					return append(subs, sub), fmt.Errorf("issue #%d exists but re-applying its queued-solve label failed: %w", prior.IssueNumber, err)
				}
				sub.Queued = true
				prior.QueuedDispatched = true
				ledger[key] = prior
				s.recordSubmittedDraft(ctx, sessionID, prior.Title, prior.IssueNumber, prior.HTMLURL, prior.SolveDispatched, true)
			}
			subs = append(subs, sub)
			continue
		}
		body := resolveDraftDependencies(d.Body, resolved)
		var created struct {
			Number  int    `json:"number"`
			HTMLURL string `json:"html_url"`
		}
		if err := s.githubPost(ctx, tok, s.githubPath(repo, "issues"), map[string]any{
			"title": title,
			"body":  body,
		}, &created); err != nil {
			return subs, fmt.Errorf("create issue %q: %w", title, err)
		}
		resolved[key] = created.Number
		// Best-effort, fail-open: an unknown session or store hiccup must
		// not fail the submission (linkIssueToSession logs internally).
		s.linkIssueToSession(ctx, sessionID, created.Number, repo)
		// Lazy Task row (issue #768): the zero-task transcript fallback
		// creates issues outside the task pipeline, so mint the lifecycle row
		// (status matches the submit mode) — best-effort and fail-open. The
		// row is deliberately left UNLINKED (no PlannerSessionID), matching
		// the archive seam's unlinked mint: stamping the session here would
		// make ListTasks(sessionID) non-empty and flip every later submit of
		// this session onto the task-backed path, stranding any drafts whose
		// GitHub create failed in this batch — the transcript path is the
		// only place a retry can still see them — and hiding drafts authored
		// after this fallback submission from !submit entirely.
		if s.tasks != nil {
			s.ensureTaskForPair(ctx, repo, created.Number, autoTaskSpec{
				Title:  title,
				Body:   body,
				URL:    created.HTMLURL,
				Status: autoTaskStatusForMode(mode),
				// Attribution (issue #873): the session Author is the resolved
				// creator on both paths — proxy-headers principal for browser
				// sessions, LookupBySlack/static-map login for Slack /plan
				// sessions — so the minted row carries it.
				CreatedBy: meta.Author,
			})
		}
		// Record the created issue in the submission ledger BEFORE the mode
		// follow-up, so a failure here (or in the follow-up) still makes a
		// retry idempotent for this draft.
		s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, false, false)
		// Update the local ledger so a second draft with the SAME title later
		// in this batch is reported as reused instead of being created and
		// then dropped from the persisted ledger (which keys by title and
		// would otherwise resolve that title's dependencies onto a stale
		// issue number — issue #594 review).
		ledger[key] = sessions.SubmittedDraft{Title: title, IssueNumber: created.Number, HTMLURL: created.HTMLURL}
		sub := PlannerDraftSubmission{Title: title, IssueNumber: created.Number, HTMLURL: created.HTMLURL}
		switch mode {
		case PlannerDraftModeSolve:
			if err := s.postSolveComment(ctx, tok, repo, created.Number); err != nil {
				return append(subs, sub), fmt.Errorf("issue #%d created but /solve comment failed: %w", created.Number, err)
			}
			sub.Solve = true
			if e, ok := ledger[key]; ok {
				e.SolveDispatched = true
				ledger[key] = e
			}
			s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, true, false)
		case PlannerDraftModeQueue:
			// Best-effort (mirrors POST /api/board/issues): a label failure
			// (notably a 422 for a missing label) leaves the issue created and
			// linked but is flagged with QueueLabelFailed so the Slack summary
			// tells the user, and the ledger records the label as undelivered so
			// a retried !submit queue re-attempts it (issue #594 review).
			if err := s.applyQueuedSolveLabel(ctx, tok, repo, created.Number); err != nil {
				log.Printf("planner drafts: add queued-solve label to %s issue #%d: %v", repo, created.Number, err)
				sub.QueueLabelFailed = true
			} else {
				sub.Queued = true
				if e, ok := ledger[key]; ok {
					e.QueuedDispatched = true
					ledger[key] = e
				}
				s.recordSubmittedDraft(ctx, sessionID, title, created.Number, created.HTMLURL, false, true)
			}
		}
		s.publishIssueCreated(repo, created.Number, sub.HTMLURL, title, sessionID, sub.Solve, sub.Queued)
		subs = append(subs, sub)
	}
	return subs, nil
}

// sessionIssueLinked reports whether issueNumber is already linked to the
// session for repo: either as a repo-qualified IssueRefs entry or through
// the legacy repo-less IssueNumbers list (which assumes the session's home
// repo — the same target repo this submission validated).
func sessionIssueLinked(meta *sessions.Metadata, repo string, issueNumber int) bool {
	if slices.Contains(meta.IssueNumbers, issueNumber) {
		return true
	}
	repo = strings.TrimSpace(repo)
	for _, r := range meta.IssueRefs {
		if r.Number == issueNumber && strings.EqualFold(strings.TrimSpace(r.Repo), repo) {
			return true
		}
	}
	return false
}

// postSolveComment posts the "/solve" dispatch comment on an issue (the
// mode solve follow-up). The response payload is discarded.
func (s *Server) postSolveComment(ctx context.Context, tok, repo string, issueNumber int) error {
	var comment struct {
		HTMLURL string `json:"html_url"`
	}
	return s.githubPost(ctx, tok, s.githubPath(repo, "issues", strconv.Itoa(issueNumber), "comments"), map[string]any{
		"body": "/solve",
	}, &comment)
}

// applyQueuedSolveLabel applies the "queued-solve" label on an issue (the
// mode queue follow-up), so the queued-solve workflow dispatches /solve once
// its open dependencies close. Callers decide how a failure surfaces: the
// create path flags it (QueueLabelFailed), the retry path fails the
// submission.
func (s *Server) applyQueuedSolveLabel(ctx context.Context, tok, repo string, issueNumber int) error {
	return s.githubPost(ctx, tok, s.githubPath(repo, "issues", strconv.Itoa(issueNumber), "labels"), map[string]any{
		"labels": []string{"queued-solve"},
	}, nil)
}

// plannerFlushTimeout bounds the best-effort pre-read daemon flush: a hung
// uploader must not stall the submission (the stale-store read that follows
// is the fallback, and its error tells the user to retry).
const plannerFlushTimeout = 20 * time.Second

// flushPlannerSession asks a running session's daemon to flush its transcript
// to the store before SubmitPlannerDrafts reads it (issue #594 review). It is
// strictly best-effort and mirrors the web flow's POST /s/{id}/api/flush
// (loadLatestAssistantText in ui/static/board.js): daemons upload on a ~30s
// interval by default, so without this a planner session asked to !submit its
// freshly printed draft chain would read a lagging store. No endpoint (a
// paused/closed session, a spawner-less replica, or a daemon without an
// uploader) simply means "read whatever the store has".
func (s *Server) flushPlannerSession(ctx context.Context, sessionID string) {
	if s.spawner == nil {
		return
	}
	endpoint, ok := s.spawner.Endpoint(sessionID)
	if !ok || endpoint == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, plannerFlushTimeout)
	defer cancel()
	if err := s.postDaemonJSON(ctx, sessionID, strings.TrimRight(endpoint, "/")+"/api/flush", map[string]any{}); err != nil {
		log.Printf("planner drafts: best-effort flush of session %s failed: %v", sessionID, err)
	}
}

// recordSubmittedDraft appends one created issue to the session's submission
// ledger (sessions.Metadata.SubmittedDrafts) so a retry of the same submission
// skips it instead of duplicating the issue (issue #594 review).
// solveDispatched/queuedDispatched additionally record (and, for an
// already-recorded title, upgrade) whether the issue's /solve comment and
// queued-solve label landed, so a retried !submit re-attempts a failed
// dispatch/label instead of masking it as "already submitted". Best-effort:
// an unknown session or a store hiccup is logged and never fails the
// submission (the issue exists either way).
func (s *Server) recordSubmittedDraft(ctx context.Context, sessionID, title string, issueNumber int, htmlURL string, solveDispatched, queuedDispatched bool) {
	title = strings.TrimSpace(title)
	if title == "" || issueNumber <= 0 {
		return
	}
	if _, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil
		}
		// The state layer's Get hands back a shallow copy whose
		// SubmittedDrafts slice may share its backing array with the
		// store's in-memory index (also visible to concurrent Get/List
		// readers such as board JSON serialization). Clone before mutating
		// or appending so a dispatch-flag upgrade never races those readers
		// and never leaks into the index if the subsequent Save fails.
		drafts := slices.Clone(existing.SubmittedDrafts)
		key := strings.ToLower(title)
		for i, prior := range drafts {
			if strings.ToLower(strings.TrimSpace(prior.Title)) == key {
				if solveDispatched && !prior.SolveDispatched {
					drafts[i].SolveDispatched = true
				}
				if queuedDispatched && !prior.QueuedDispatched {
					drafts[i].QueuedDispatched = true
				}
				existing.SubmittedDrafts = drafts
				return existing, nil // already recorded: no duplicate ledger entry
			}
		}
		existing.SubmittedDrafts = append(drafts, sessions.SubmittedDraft{
			Title: title, IssueNumber: issueNumber, HTMLURL: htmlURL,
			SolveDispatched: solveDispatched, QueuedDispatched: queuedDispatched,
		})
		return existing, nil
	}); err != nil {
		log.Printf("planner drafts: record submitted draft %q (#%d) on session %s: %v", title, issueNumber, sessionID, err)
	}
}
