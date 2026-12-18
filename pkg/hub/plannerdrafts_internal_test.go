package hub

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── draft-chain parser (port of ui/static/board.js) ──

func TestExtractMarkedDraftsParsesBlocks(t *testing.T) {
	t.Parallel()
	text := "Sure, here is the chain:\n" +
		"<!-- BEGIN issue-draft -->\n" +
		"Title: First issue\n" +
		"Depends on: Second issue\n" +
		"## Problem\n" +
		"Problem one body.\n" +
		"<!-- END issue-draft -->\n" +
		"and\n" +
		"<!-- BEGIN issue-draft -->\n" +
		"# Second issue\n" +
		"## Problem\n" +
		"Problem two body.\n" +
		"<!-- END issue-draft -->\n"
	drafts := extractMarkedDrafts(text)
	if len(drafts) != 2 {
		t.Fatalf("drafts = %d, want 2: %+v", len(drafts), drafts)
	}
	if drafts[0].Title != "First issue" {
		t.Fatalf("draft[0].Title = %q", drafts[0].Title)
	}
	// Draft-level metadata between the Title line and ## Problem survives
	// (issue #375 semantics) so dependency resolution sees it.
	if !strings.Contains(drafts[0].Body, "Depends on: Second issue") || !strings.Contains(drafts[0].Body, "## Problem") {
		t.Fatalf("draft[0].Body lost head metadata: %q", drafts[0].Body)
	}
	if drafts[1].Title != "Second issue" {
		t.Fatalf("draft[1].Title = %q", drafts[1].Title)
	}
	if drafts[1].Body != "## Problem\nProblem two body." {
		t.Fatalf("draft[1].Body = %q", drafts[1].Body)
	}
}

func TestExtractMarkedDraftsEdgeCases(t *testing.T) {
	t.Parallel()
	// Marked blocks inside fenced code blocks are ignored.
	fenced := "```markdown\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Fake\n<!-- END issue-draft -->\n```\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Real\n<!-- END issue-draft -->\n"
	if drafts := extractMarkedDrafts(fenced); len(drafts) != 1 || drafts[0].Title != "Real" {
		t.Fatalf("fenced = %+v, want only the Real draft", drafts)
	}
	// An unterminated block is ignored (board.js: the scan stops).
	unterminated := "<!-- BEGIN issue-draft -->\nTitle: One\nmore prose"
	if drafts := extractMarkedDrafts(unterminated); len(drafts) != 0 {
		t.Fatalf("unterminated = %+v, want none", drafts)
	}
	// Blocks without usable content are skipped.
	empty := "<!-- BEGIN issue-draft -->\n   \n<!-- END issue-draft -->"
	if drafts := extractMarkedDrafts(empty); len(drafts) != 0 {
		t.Fatalf("empty block = %+v, want none", drafts)
	}
}

// TestExtractMarkedDraftsKeepsFencedContentInsideDrafts: fenced code blocks
// INSIDE a marked draft must survive into the submitted issue body — !submit
// creates issues unattended, so dropping a planner's ```go repro snippet
// from the body would corrupt the issue (issue #594 review).
func TestExtractMarkedDraftsKeepsFencedContentInsideDrafts(t *testing.T) {
	t.Parallel()
	text := "<!-- BEGIN issue-draft -->\n" +
		"Title: Repro\n" +
		"## Problem\n" +
		"Run it:\n" +
		"```go\n" +
		"fmt.Println(\"hello\")\n" +
		"```\n" +
		"Done.\n" +
		"<!-- END issue-draft -->\n"
	drafts := extractMarkedDrafts(text)
	if len(drafts) != 1 {
		t.Fatalf("drafts = %+v, want the one draft", drafts)
	}
	if !strings.Contains(drafts[0].Body, "```go") || !strings.Contains(drafts[0].Body, `fmt.Println("hello")`) || !strings.Contains(drafts[0].Body, "Done.") {
		t.Fatalf("draft body lost its fenced block: %q", drafts[0].Body)
	}
}

func TestExtractPlannerDraftsTakesLatestMarkedAssistantMessage(t *testing.T) {
	t.Parallel()
	msgs := []map[string]any{
		{"role": "user", "content": "plan it"},
		{"role": "assistant", "content": "<!-- BEGIN issue-draft -->\nTitle: Stale\n<!-- END issue-draft -->"},
		{"role": "user", "content": "revise"},
		{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "no drafts here"}}},
		{"role": "assistant", "content": "<!-- BEGIN issue-draft -->\nTitle: Fresh\n<!-- END issue-draft -->"},
	}
	drafts := extractPlannerDrafts(msgs)
	if len(drafts) != 1 || drafts[0].Title != "Fresh" {
		t.Fatalf("drafts = %+v, want the Fresh draft", drafts)
	}
	// No marked blocks and no structured unmarked draft: nil (plain Q&A
	// turns must not create junk issues).
	if got := extractPlannerDrafts([]map[string]any{{"role": "assistant", "content": "plain text"}}); got != nil {
		t.Fatalf("fallback drafts = %+v, want nil", got)
	}
}

func TestResolveDraftDependenciesRewritesBatchTitles(t *testing.T) {
	t.Parallel()
	resolved := map[string]int{"first issue": 12}
	body := "- Depends on: First Issue\nBlocked by: first issue\nDepends on: #9\nDepends on: Unknown\n" +
		"```\nDepends on: first issue\n```\n"
	got := resolveDraftDependencies(body, resolved)
	want := "- Depends on #12\nBlocked by #12\nDepends on: #9\nDepends on: Unknown\n" +
		"```\nDepends on: first issue\n```\n"
	if got != want {
		t.Fatalf("resolved body:\n%q\nwant:\n%q", got, want)
	}
	// Idempotent: a second pass is a no-op.
	if again := resolveDraftDependencies(got, resolved); again != got {
		t.Fatalf("second pass changed the body: %q", again)
	}
}

// ── SubmitPlannerDrafts ──

// draftFakeGH is a fake GitHub API for the draft submission tests: it
// records issue creations (title/body in order) plus comments and label
// posts per issue number. It is safe for concurrent use (the concurrency
// test submits two !submit calls at once).
type draftFakeGH struct {
	t        *testing.T
	mu       sync.Mutex
	issues   []struct{ Title, Body string }
	comments map[int][]string
	labels   map[int][]string
	labelErr int // when non-zero, the label POSTs fail with this status
	// commentErrs, when > 0, fails the first that many /solve comment
	// POSTs with a 500 (the failed-dispatch retry test, issue #594 review).
	commentErrs int
	// failTitles rejects issue creations whose title is listed (the partial-
	// batch retry test, issue #594).
	failTitles map[string]bool
}

func (g *draftFakeGH) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.t.Helper()
		g.mu.Lock()
		defer g.mu.Unlock()
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		// repos/<owner>/<repo>/issues[...] (the repo is owner/name).
		repoPrefix := 3
		rest := parts[repoPrefix:]
		switch {
		case r.Method == http.MethodPost && len(rest) == 1 && rest[0] == "issues":
			var payload struct{ Title, Body string }
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &payload)
			g.issues = append(g.issues, struct{ Title, Body string }{payload.Title, payload.Body})
			if g.failTitles[payload.Title] {
				g.issues = g.issues[:len(g.issues)-1]
				w.WriteHeader(http.StatusUnprocessableEntity)
				fmt.Fprint(w, `{"message":"Validation Failed"}`)
				return
			}
			n := len(g.issues)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"number":%d,"html_url":"https://github.com/o/r/issues/%d"}`, n, n)
		case r.Method == http.MethodPost && len(rest) == 3 && rest[0] == "issues" && rest[2] == "comments":
			n := parseTestIssueNum(g.t, rest[1])
			if g.commentErrs > 0 {
				g.commentErrs--
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprint(w, `{"message":"Server Error"}`)
				return
			}
			var payload struct{ Body string }
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &payload)
			g.comments[n] = append(g.comments[n], payload.Body)
			fmt.Fprintf(w, `{"html_url":"https://github.com/o/r/issues/%d#comment"}`, n)
		case r.Method == http.MethodPost && len(rest) == 3 && rest[0] == "issues" && rest[2] == "labels":
			n := parseTestIssueNum(g.t, rest[1])
			if g.labelErr != 0 {
				w.WriteHeader(g.labelErr)
				fmt.Fprint(w, `{"message":"Validation Failed"}`)
				return
			}
			g.labels[n] = append(g.labels[n], "queued-solve")
			w.WriteHeader(http.StatusOK)
		default:
			g.t.Fatalf("unexpected github request: %s %s", r.Method, r.URL.Path)
		}
	})
}

func parseTestIssueNum(t *testing.T, s string) int {
	t.Helper()
	n := 0
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil || n <= 0 {
		t.Fatalf("bad issue number segment %q", s)
	}
	return n
}

type draftFakeTokens struct{}

func (draftFakeTokens) Token(context.Context) (string, error) { return "test-token", nil }

// seedPlannerDraftSession seeds a planner session with metadata and a
// transcript part carrying the given assistant message text.
func seedPlannerDraftSession(t *testing.T, store sessions.Store, id, text string) {
	t.Helper()
	meta := sessions.Metadata{
		SessionID:   id,
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/r",
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	seedTranscriptText(t, store, id, text)
}

func seedTranscriptText(t *testing.T, store sessions.Store, id, text string) {
	t.Helper()
	quoted, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	rec := fmt.Sprintf(`{"role":"assistant","content":[{"type":"text","text":%s}]}`, quoted)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write([]byte(rec + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	key := sessions.PartsPrefix(id) + "part-000000000000.jsonl.gz"
	if err := store.Put(context.Background(), key, gz.Bytes(), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
}

func newDraftSubmitServer(t *testing.T, gh http.Handler) (*Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store:                  store,
		GitHubAPIBaseURL:       "http://unused.invalid", // replaced by ghSrv in tests that need it
		GitHubAppTokenProvider: draftFakeTokens{},
	})
	if gh != nil {
		ghSrv := httptest.NewServer(gh)
		t.Cleanup(ghSrv.Close)
		srv.githubAPIBaseURL = strings.TrimRight(ghSrv.URL, "/")
	}
	return srv, store
}

func draftChainText() string {
	return "Here is the chain:\n" +
		"<!-- BEGIN issue-draft -->\n" +
		"Title: Child issue\n" +
		"Depends on: Parent issue\n" +
		"## Problem\n" +
		"Child body.\n" +
		"<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\n" +
		"Title: Parent issue\n" +
		"## Problem\n" +
		"Parent body.\n" +
		"<!-- END issue-draft -->\n"
}

func TestSubmitPlannerDraftsCreatesChainInOrderWithSolve(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	// The child draft comes first in the transcript: its dependency on
	// "Parent issue" cannot resolve yet (the parent is not created first in
	// this chain), so it stays a title reference. The second draft has no
	// dependencies.
	seedPlannerDraftSession(t, store, "sess-drafts", draftChainText())

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-drafts", PlannerDraftModeSolve)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 {
		t.Fatalf("subs = %+v, want 2", subs)
	}
	// Dependency rewrite: the child (draft order first) references the
	// parent title before the parent exists — the UI has the same behavior
	// for out-of-order chains, so the title stays. But when the dependency
	// comes first (reverse chain), the rewrite applies. Verify creations:
	if gh.issues[0].Title != "Child issue" || gh.issues[1].Title != "Parent issue" {
		t.Fatalf("creation order = %+v", gh.issues)
	}
	// Every issue got its /solve comment.
	for n := 1; n <= 2; n++ {
		if len(gh.comments[n]) != 1 || gh.comments[n][0] != "/solve" {
			t.Fatalf("issue #%d comments = %v, want [/solve]", n, gh.comments[n])
		}
	}
	for _, sub := range subs {
		if !sub.Solve || sub.IssueNumber <= 0 || !strings.Contains(sub.HTMLURL, "github.com/o/r/issues/") {
			t.Fatalf("sub = %+v", sub)
		}
	}
	// Each submission linked back to the session (IssueRefs + legacy
	// IssueNumbers).
	meta, err := store.Get(context.Background(), sessions.MetadataKey("sess-drafts"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(meta, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.IssueRefs) != 2 || len(m.IssueNumbers) != 2 {
		t.Fatalf("links = refs %v numbers %v", m.IssueRefs, m.IssueNumbers)
	}
}

func TestSubmitPlannerDraftsRewritesEarlierDependency(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	// Parent first (correct dependency order): the child's
	// "Depends on: Parent issue" must rewrite to the parent's real number.
	text := "<!-- BEGIN issue-draft -->\nTitle: Parent issue\n## Problem\nP.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Child issue\nDepends on: Parent issue\n## Problem\nC.\n<!-- END issue-draft -->\n"
	seedPlannerDraftSession(t, store, "sess-order", text)

	if _, err := srv.SubmitPlannerDrafts(context.Background(), "sess-order", ""); err != nil {
		t.Fatal(err)
	}
	if gh.issues[1].Body == "" || !strings.Contains(gh.issues[1].Body, "Depends on #1") {
		t.Fatalf("child body missing rewritten dependency: %q", gh.issues[1].Body)
	}
	if strings.Contains(gh.issues[1].Body, "Depends on: Parent issue") {
		t.Fatalf("child body kept the title reference: %q", gh.issues[1].Body)
	}
}

func TestSubmitPlannerDraftsQueueModeAndLabelFailure(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-q", "<!-- BEGIN issue-draft -->\nTitle: Q\n<!-- END issue-draft -->\n")

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-q", PlannerDraftModeQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || !subs[0].Queued || subs[0].Solve {
		t.Fatalf("subs = %+v, want one queued", subs)
	}
	if len(gh.labels[1]) != 1 || gh.labels[1][0] != "queued-solve" {
		t.Fatalf("labels = %v", gh.labels)
	}
	if len(gh.comments) != 0 {
		t.Fatalf("queue mode posted comments: %v", gh.comments)
	}

	// A failing label application is best-effort: the issue stays created,
	// Queued is off, QueueLabelFailed is flagged (so the Slack summary tells
	// the user) and no error surfaces (web-flow parity).
	ghFail := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}, labelErr: http.StatusUnprocessableEntity}
	srvFail, storeFail := newDraftSubmitServer(t, ghFail.handler())
	seedPlannerDraftSession(t, storeFail, "sess-q2", "<!-- BEGIN issue-draft -->\nTitle: Q2\n<!-- END issue-draft -->\n")
	subs, err = srvFail.SubmitPlannerDrafts(context.Background(), "sess-q2", PlannerDraftModeQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Queued || subs[0].IssueNumber != 1 || !subs[0].QueueLabelFailed {
		t.Fatalf("label-failure subs = %+v, want one created, not queued, flagged QueueLabelFailed, no error", subs)
	}
	if ledger := readDraftLedger(t, storeFail, "sess-q2"); len(ledger) != 1 || ledger[0].QueuedDispatched {
		t.Fatalf("ledger = %+v, want one entry with the label unrecorded", ledger)
	}
}

func TestSubmitPlannerDraftsErrorPaths(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	ctx := context.Background()

	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-x", "bogus"); err == nil {
		t.Fatal("invalid mode accepted")
	}
	if _, err := srv.SubmitPlannerDrafts(ctx, "  ", ""); err == nil {
		t.Fatal("empty session accepted")
	}
	if _, err := srv.SubmitPlannerDrafts(ctx, "missing", ""); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("missing session err = %v", err)
	}
	// Session without a valid repo.
	seedPlannerDraftSession(t, store, "sess-norepo", draftChainText())
	meta, _ := store.Get(ctx, sessions.MetadataKey("sess-norepo"))
	var m sessions.Metadata
	_ = json.Unmarshal(meta, &m)
	m.Repo = ""
	b, _ := json.Marshal(m)
	_ = store.Put(ctx, sessions.MetadataKey("sess-norepo"), b, sessions.JSONContentType)
	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-norepo", ""); err == nil {
		t.Fatal("repo-less session accepted")
	}
	// Session without drafts.
	seedPlannerDraftSession(t, store, "sess-plain", "just prose, no markers")
	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-plain", ""); err == nil || !strings.Contains(err.Error(), "issue-draft") {
		t.Fatalf("no-drafts err = %v", err)
	}
	// Draft without a Title line rejects the whole batch before any
	// creation.
	seedPlannerDraftSession(t, store, "sess-untitled", "<!-- BEGIN issue-draft -->\n## Problem\nbody only\n<!-- END issue-draft -->\n")
	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-untitled", ""); err == nil || !strings.Contains(err.Error(), "Title") {
		t.Fatalf("untitled err = %v", err)
	}
	if len(gh.issues) != 0 {
		t.Fatalf("error paths created issues: %+v", gh.issues)
	}
}

// ── flush-before-read and idempotent retries (issue #594 review) ──

// draftFlushSpawner reports a fixed daemon endpoint for every session so
// SubmitPlannerDrafts' best-effort pre-read flush can be observed.
type draftFlushSpawner struct{ endpoint string }

func (f draftFlushSpawner) Spawn(context.Context, SpawnSpec) (string, error) { return f.endpoint, nil }
func (f draftFlushSpawner) Endpoint(string) (string, bool)                   { return f.endpoint, f.endpoint != "" }
func (f draftFlushSpawner) Running(string) bool                              { return f.endpoint != "" }
func (f draftFlushSpawner) WaitExit(context.Context, string)                 {}
func (f draftFlushSpawner) Stop(context.Context, string) error               { return nil }
func (f draftFlushSpawner) CloseAll() error                                  { return nil }

// TestSubmitPlannerDraftsFlushesLiveDaemonBeforeReading: a running session
// gets a best-effort POST /api/flush before its transcript is read, so a
// !submit typed right after the planner printed its chain sees the drafts.
func TestSubmitPlannerDraftsFlushesLiveDaemonBeforeReading(t *testing.T) {
	t.Parallel()
	var flushed atomic.Int64
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/flush" || r.Method != http.MethodPost {
			t.Errorf("unexpected daemon request: %s %s", r.Method, r.URL.Path)
		}
		flushed.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(daemon.Close)
	srv, store := newDraftSubmitServer(t, gh.handler())
	srv.spawner = draftFlushSpawner{endpoint: daemon.URL}
	seedPlannerDraftSession(t, store, "sess-flush", "<!-- BEGIN issue-draft -->\nTitle: Flushed\n<!-- END issue-draft -->\n")

	if _, err := srv.SubmitPlannerDrafts(context.Background(), "sess-flush", ""); err != nil {
		t.Fatal(err)
	}
	if got := flushed.Load(); got != 1 {
		t.Fatalf("daemon flush posts = %d, want 1", got)
	}
	if len(gh.issues) != 1 || gh.issues[0].Title != "Flushed" {
		t.Fatalf("issues = %+v, want the flushed draft created", gh.issues)
	}

	// No endpoint (paused/closed session) skips the flush entirely.
	srvNoSpawner, storeNoSpawner := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, storeNoSpawner, "sess-nospawn", "<!-- BEGIN issue-draft -->\nTitle: NoSpawner\n<!-- END issue-draft -->\n")
	if _, err := srvNoSpawner.SubmitPlannerDrafts(context.Background(), "sess-nospawn", ""); err != nil {
		t.Fatal(err)
	}
}

// TestSubmitPlannerDraftsNoDraftsErrorMentionsRetry: the no-drafts error tells
// the user the transcript may not be flushed yet, so an active planner's first
// !submit does not look broken.
func TestSubmitPlannerDraftsNoDraftsErrorMentionsRetry(t *testing.T) {
	t.Parallel()
	srv, store := newDraftSubmitServer(t, nil)
	seedPlannerDraftSession(t, store, "sess-lag", "just prose, no markers")
	_, err := srv.SubmitPlannerDrafts(context.Background(), "sess-lag", "")
	if err == nil || !strings.Contains(err.Error(), "retry") {
		t.Fatalf("no-drafts err = %v, want a retry hint", err)
	}
}

// TestSubmitPlannerDraftsRetrySkipsAlreadyCreatedIssues: a partial failure
// records the created issues in the session's submission ledger, so retrying
// after the failure creates only the remaining drafts (no duplicates) and
// still resolves dependencies onto the earlier issues.
func TestSubmitPlannerDraftsRetrySkipsAlreadyCreatedIssues(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}, failTitles: map[string]bool{"Child issue": true}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	text := "<!-- BEGIN issue-draft -->\nTitle: Parent issue\n## Problem\nP.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Child issue\nDepends on: Parent issue\n## Problem\nC.\n<!-- END issue-draft -->\n"
	seedPlannerDraftSession(t, store, "sess-retry", text)

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-retry", "")
	if err == nil {
		t.Fatal("expected the Child issue create to fail")
	}
	if len(subs) != 1 || subs[0].Title != "Parent issue" {
		t.Fatalf("partial subs = %+v, want the parent only", subs)
	}
	// Retry with the failure cleared: the parent must not be re-created.
	delete(gh.failTitles, "Child issue")
	subs, err = srv.SubmitPlannerDrafts(context.Background(), "sess-retry", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 2 || gh.issues[0].Title != "Parent issue" || gh.issues[1].Title != "Child issue" {
		t.Fatalf("issues after retry = %+v, want parent then child (no duplicate parent)", gh.issues)
	}
	if !strings.Contains(gh.issues[1].Body, "Depends on #1") {
		t.Fatalf("retried child body lost the ledger-resolved dependency: %q", gh.issues[1].Body)
	}
	if len(subs) != 2 || !subs[0].Reused || subs[0].IssueNumber != 1 || subs[1].Reused {
		t.Fatalf("retry subs = %+v, want a reused parent and a created child", subs)
	}

	// A third, fully-succeeded run creates nothing: every draft is reused.
	before := len(gh.issues)
	subs, err = srv.SubmitPlannerDrafts(context.Background(), "sess-retry", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != before {
		t.Fatalf("repeat submission created issues: %+v", gh.issues[before:])
	}
	if len(subs) != 2 || !subs[0].Reused || !subs[1].Reused {
		t.Fatalf("repeat subs = %+v, want both reused", subs)
	}
	meta, err := store.Get(context.Background(), sessions.MetadataKey("sess-retry"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(meta, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.SubmittedDrafts) != 2 || m.SubmittedDrafts[0].IssueNumber != 1 || m.SubmittedDrafts[1].IssueNumber != 2 {
		t.Fatalf("ledger = %+v, want two entries numbered 1 and 2", m.SubmittedDrafts)
	}
}

// ── issue #594 review fixes: dispatch retry, same-title batches, concurrency ──

// readDraftLedger returns the session's persisted submission ledger.
func readDraftLedger(t *testing.T, store sessions.Store, id string) []sessions.SubmittedDraft {
	t.Helper()
	meta, err := store.Get(context.Background(), sessions.MetadataKey(id))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(meta, &m); err != nil {
		t.Fatal(err)
	}
	return m.SubmittedDrafts
}

// TestSubmitPlannerDraftsRetriesFailedQueueLabel: a created issue whose
// queued-solve label POST failed is recorded in the ledger without a
// successful dispatch, so retrying !submit queue re-attempts the label
// (symmetric to TestSubmitPlannerDraftsRetriesFailedSolveDispatch, issue
// #594 review) instead of reporting "already submitted" and silently
// dropping the issue off the queued-solve queue.
func TestSubmitPlannerDraftsRetriesFailedQueueLabel(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}, labelErr: http.StatusUnprocessableEntity}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-queue-retry", "<!-- BEGIN issue-draft -->\nTitle: Queueable\n<!-- END issue-draft -->\n")
	ctx := context.Background()

	// First submit: the label fails (422) but the issue stays created and the
	// submission succeeds with the failure flagged.
	subs, err := srv.SubmitPlannerDrafts(ctx, "sess-queue-retry", PlannerDraftModeQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Queued || !subs[0].QueueLabelFailed {
		t.Fatalf("first submit subs = %+v, want one created, not queued, flagged", subs)
	}
	if ledger := readDraftLedger(t, store, "sess-queue-retry"); len(ledger) != 1 || ledger[0].QueuedDispatched {
		t.Fatalf("ledger = %+v, want one entry with the label unrecorded", ledger)
	}

	// Retry: no re-create, the label is re-attempted and now lands.
	gh.labelErr = 0
	subs, err = srv.SubmitPlannerDrafts(ctx, "sess-queue-retry", PlannerDraftModeQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 1 {
		t.Fatalf("retry created issues: %+v, want none new", gh.issues)
	}
	if len(subs) != 1 || !subs[0].Reused || !subs[0].Queued || subs[0].IssueNumber != 1 {
		t.Fatalf("retry subs = %+v, want one reused+queued entry", subs)
	}
	if len(gh.labels[1]) != 1 || gh.labels[1][0] != "queued-solve" {
		t.Fatalf("labels = %v, want the retried queued-solve label", gh.labels[1])
	}
	if ledger := readDraftLedger(t, store, "sess-queue-retry"); len(ledger) != 1 || !ledger[0].QueuedDispatched {
		t.Fatalf("ledger = %+v, want the label recorded", ledger)
	}

	// A further retry reports it without re-applying the label.
	subs, err = srv.SubmitPlannerDrafts(ctx, "sess-queue-retry", PlannerDraftModeQueue)
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.labels[1]) != 1 {
		t.Fatalf("labels = %v, want no second label application", gh.labels[1])
	}
	if len(subs) != 1 || !subs[0].Reused || !subs[0].Queued {
		t.Fatalf("final subs = %+v, want the reused+queued entry", subs)
	}
}

// TestSubmitPlannerDraftsRetriesFailedSolveDispatch: a created issue whose
// /solve comment POST failed is recorded in the ledger without a successful
// dispatch, so retrying !submit solve re-attempts the comment (instead of
// reporting "already submitted" and leaving the issue unsolved) and never
// re-creates the issue or double-dispatches afterwards.
func TestSubmitPlannerDraftsRetriesFailedSolveDispatch(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}, commentErrs: 1}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-solve-retry", "<!-- BEGIN issue-draft -->\nTitle: Solvable\n<!-- END issue-draft -->\n")
	ctx := context.Background()

	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-solve-retry", PlannerDraftModeSolve); err == nil || !strings.Contains(err.Error(), "/solve comment failed") {
		t.Fatalf("first submit err = %v, want the /solve failure", err)
	}
	if ledger := readDraftLedger(t, store, "sess-solve-retry"); len(ledger) != 1 || ledger[0].SolveDispatched {
		t.Fatalf("ledger = %+v, want one entry with the dispatch unrecorded", ledger)
	}

	// Retry: no re-create, the comment is re-attempted and now lands.
	subs, err := srv.SubmitPlannerDrafts(ctx, "sess-solve-retry", PlannerDraftModeSolve)
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 1 {
		t.Fatalf("retry created issues: %+v, want none new", gh.issues)
	}
	if len(subs) != 1 || !subs[0].Reused || !subs[0].Solve || subs[0].IssueNumber != 1 {
		t.Fatalf("retry subs = %+v, want one reused+solve entry", subs)
	}
	if len(gh.comments[1]) != 1 || gh.comments[1][0] != "/solve" {
		t.Fatalf("comments = %v, want the retried /solve", gh.comments[1])
	}
	if ledger := readDraftLedger(t, store, "sess-solve-retry"); len(ledger) != 1 || !ledger[0].SolveDispatched {
		t.Fatalf("ledger = %+v, want the dispatch recorded", ledger)
	}

	// A further retry reports it without re-posting anything.
	subs, err = srv.SubmitPlannerDrafts(ctx, "sess-solve-retry", PlannerDraftModeSolve)
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.comments[1]) != 1 {
		t.Fatalf("comments = %v, want no second /solve dispatch", gh.comments[1])
	}
	if len(subs) != 1 || !subs[0].Reused || !subs[0].Solve {
		t.Fatalf("final subs = %+v, want the reused+solve entry", subs)
	}
}

// TestSubmitPlannerDraftsSameTitleInBatchRecordsFirst: two drafts sharing a
// title in one batch must not create two issues — the persisted ledger keys
// by title, so the second same-title draft is reported as reused (like the
// web modal's duplicate guard) and later "Depends on: <title>" lines resolve
// onto the real (single) issue instead of a stale number.
func TestSubmitPlannerDraftsSameTitleInBatchRecordsFirst(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	text := "<!-- BEGIN issue-draft -->\nTitle: Dup\n## Problem\nfirst.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: dup\n## Problem\nsecond.\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Follower\nDepends on: Dup\n## Problem\nthird.\n<!-- END issue-draft -->\n"
	seedPlannerDraftSession(t, store, "sess-dup", text)

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-dup", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 2 || gh.issues[0].Title != "Dup" || gh.issues[1].Title != "Follower" {
		t.Fatalf("issues = %+v, want Dup then Follower only", gh.issues)
	}
	if len(subs) != 3 {
		t.Fatalf("subs = %+v, want 3 entries", subs)
	}
	if subs[0].Reused || !subs[1].Reused || subs[1].IssueNumber != 1 {
		t.Fatalf("subs = %+v, want [Dup created, dup reused #1, Follower created]", subs)
	}
	if !strings.Contains(gh.issues[1].Body, "Depends on #1") {
		t.Fatalf("follower body lost the resolved dependency: %q", gh.issues[1].Body)
	}
	if ledger := readDraftLedger(t, store, "sess-dup"); len(ledger) != 2 || ledger[0].IssueNumber != 1 || ledger[1].IssueNumber != 2 {
		t.Fatalf("ledger = %+v, want Dup #1 and Follower #2", ledger)
	}
}

// TestSubmitPlannerDraftsConcurrentSubmitsCreateOnce: two concurrent !submit
// calls for the same session serialize on the session-keyed mutex, so the
// second sees the first's ledger and reuses instead of duplicating every
// issue and double-dispatching /solve (issue #594 review).
func TestSubmitPlannerDraftsConcurrentSubmitsCreateOnce(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-race", "<!-- BEGIN issue-draft -->\nTitle: Once\n<!-- END issue-draft -->\n")
	const n = 2
	var wg sync.WaitGroup
	errOut := make([]error, n)
	reused := make([]bool, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-race", PlannerDraftModeSolve)
			errOut[i] = err
			if err == nil && len(subs) == 1 {
				reused[i] = subs[0].Reused
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errOut {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(gh.issues) != 1 {
		t.Fatalf("issues created = %d, want 1 (concurrent !submit must serialize)", len(gh.issues))
	}
	if len(gh.comments[1]) != 1 {
		t.Fatalf("comments = %v, want exactly one /solve dispatch", gh.comments[1])
	}
	if reused[0] == reused[1] {
		t.Fatalf("reused flags = %v, want exactly one created and one reused", reused)
	}
}

// ── issue #598 review fix: retry heals a missing issue↔session link ──

// seedDraftWithUnlinkedLedgerEntry seeds a planner session whose
// submission ledger records one issue but whose metadata carries NO
// IssueRefs/IssueNumbers link for it — the state a transient store failure
// between linkIssueToSession (fail-open) and recordSubmittedDraft leaves
// behind (issue #598 review).
func seedDraftWithUnlinkedLedgerEntry(t *testing.T, store sessions.Store, id, title string, issueNumber int) {
	t.Helper()
	seedPlannerDraftSession(t, store, id,
		"<!-- BEGIN issue-draft -->\nTitle: "+title+"\n## Problem\nBody.\n<!-- END issue-draft -->\n")
	ctx := context.Background()
	meta, err := store.Get(ctx, sessions.MetadataKey(id))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(meta, &m); err != nil {
		t.Fatal(err)
	}
	m.SubmittedDrafts = []sessions.SubmittedDraft{{
		Title: title, IssueNumber: issueNumber, HTMLURL: "https://github.com/o/r/issues/" + strconv.Itoa(issueNumber),
	}}
	b, _ := json.Marshal(m)
	if err := store.Put(ctx, sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// TestSubmitPlannerDraftsRetryHealsMissingIssueLink: a ledger entry whose
// create-path linkIssueToSession write was swallowed (fail-open) leaves the
// issue invisible on the board; retrying !submit must re-link it before
// reporting the reused submission, and a further retry must stay idempotent
// (no duplicate refs, no re-dispatch).
func TestSubmitPlannerDraftsRetryHealsMissingIssueLink(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	ctx := context.Background()
	seedDraftWithUnlinkedLedgerEntry(t, store, "sess-unlinked", "Existing issue", 7)

	subs, err := srv.SubmitPlannerDrafts(ctx, "sess-unlinked", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 0 {
		t.Fatalf("retry created issues: %+v, want none", gh.issues)
	}
	if len(subs) != 1 || !subs[0].Reused || subs[0].IssueNumber != 7 {
		t.Fatalf("subs = %+v, want one reused entry for #7", subs)
	}

	healed := readDraftMetadata(t, store, "sess-unlinked")
	if !sessionIssueLinked(healed, "o/r", 7) {
		t.Fatalf("session not healed: refs=%v numbers=%v", healed.IssueRefs, healed.IssueNumbers)
	}
	if len(healed.IssueRefs) != 1 {
		t.Fatalf("healed refs = %v, want exactly one", healed.IssueRefs)
	}

	// A further retry stays idempotent: no duplicate refs, no new issues.
	if _, err := srv.SubmitPlannerDrafts(ctx, "sess-unlinked", ""); err != nil {
		t.Fatal(err)
	}
	again := readDraftMetadata(t, store, "sess-unlinked")
	if len(again.IssueRefs) != 1 || len(again.IssueNumbers) != 1 {
		t.Fatalf("second retry links = refs %v numbers %v, want no duplicates", again.IssueRefs, again.IssueNumbers)
	}
	if len(gh.issues) != 0 {
		t.Fatalf("second retry created issues: %+v", gh.issues)
	}
}

// TestSubmitPlannerDraftsHealsLinkBeforeDispatchError: the missing-link
// heal runs BEFORE the dispatch re-attempts, so a failing /solve
// re-dispatch error path still leaves the session linked (issue #598
// review: "do this before returning on solve/queue re-dispatch errors too").
func TestSubmitPlannerDraftsHealsLinkBeforeDispatchError(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}, commentErrs: 1}
	srv, store := newDraftSubmitServer(t, gh.handler())
	ctx := context.Background()
	seedDraftWithUnlinkedLedgerEntry(t, store, "sess-dispatch-err", "Failing dispatch", 12)

	_, err := srv.SubmitPlannerDrafts(ctx, "sess-dispatch-err", PlannerDraftModeSolve)
	if err == nil || !strings.Contains(err.Error(), "re-dispatching") {
		t.Fatalf("submit err = %v, want the /solve re-dispatch failure", err)
	}
	m := readDraftMetadata(t, store, "sess-dispatch-err")
	if !sessionIssueLinked(m, "o/r", 12) {
		t.Fatalf("error path did not heal the link: refs=%v numbers=%v", m.IssueRefs, m.IssueNumbers)
	}
}

// readDraftMetadata returns the session's raw metadata.
func readDraftMetadata(t *testing.T, store sessions.Store, id string) *sessions.Metadata {
	t.Helper()
	meta, err := store.Get(context.Background(), sessions.MetadataKey(id))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(meta, &m); err != nil {
		t.Fatal(err)
	}
	return &m
}

// ── issue #598 review fix: recordSubmittedDraft must not mutate the
// state layer's in-memory index backing array in place ──

func cloneSeededDraftLedger() []sessions.SubmittedDraft {
	return []sessions.SubmittedDraft{
		{Title: "Draft A", IssueNumber: 100, HTMLURL: "https://github.com/o/r/issues/100"},
		{Title: "Draft B", IssueNumber: 101, HTMLURL: "https://github.com/o/r/issues/101"},
	}
}

// TestRecordSubmittedDraftNeverMutatesIndexedSlice exercises
// recordSubmittedDraft (upgrade + append paths) concurrently with state
// Get/List readers. Under -race, an in-place mutation of the indexed
// SubmittedDrafts backing array would be flagged; the isolation check also
// verifies deterministically that a reader view captured before the upgrades
// is never mutated.
func TestRecordSubmittedDraftNeverMutatesIndexedSlice(t *testing.T) {
	t.Parallel()
	srv, store := newDraftSubmitServer(t, nil)
	ctx := context.Background()
	const id = "sess-drafts-clone"

	meta := sessions.Metadata{
		SessionID:       id,
		SessionKind:     sessions.KindPlanner,
		Status:          sessions.StatusActive,
		Repo:            "o/r",
		SubmittedDrafts: cloneSeededDraftLedger(),
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(ctx, sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	// A pre-upgrade reader view (shallow copy sharing the index's slice
	// backing array): it must stay untouched after the upgrades run.
	view, err := srv.state.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	before := view.SubmittedDrafts

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := srv.state.Get(ctx, id); err != nil {
					t.Errorf("state.Get: %v", err)
					return
				}
				if _, err := srv.state.List(ctx); err != nil {
					t.Errorf("state.List: %v", err)
					return
				}
			}
		}()
	}
	var writers sync.WaitGroup
	for i := 0; i < 2; i++ {
		writers.Add(1)
		go func(w int) {
			defer writers.Done()
			for j := 0; j < 40; j++ {
				// Upgrade path: flip Solve/QueuedDispatched on "Draft A".
				srv.recordSubmittedDraft(ctx, id, "draft a", 100, "https://github.com/o/r/issues/100", true, true)
				// Append path: add a distinct new ledger entry.
				srv.recordSubmittedDraft(ctx, id, fmt.Sprintf("extra w%d n%d", w, j), 200+i*100+j, "", false, false)
			}
		}(i)
	}
	writers.Wait()
	close(stop)
	readers.Wait()

	if before[0].SolveDispatched || before[0].QueuedDispatched || before[1].SolveDispatched {
		t.Fatalf("pre-upgrade reader view mutated in place: %+v", before)
	}
	// The persisted ledger reflects the upgrade and every appended entry.
	ledger := readDraftLedger(t, store, id)
	if len(ledger) != 2+80 {
		t.Fatalf("ledger has %d entries, want 82", len(ledger))
	}
	if !ledger[0].SolveDispatched || !ledger[0].QueuedDispatched {
		t.Fatalf("ledger[0] = %+v, want both dispatch flags set", ledger[0])
	}
}

// failingSaveState is a SessionStateStore stub whose Save always fails: it
// verifies a failed recordSubmittedDraft save does not leak flag mutations
// into the metadata slice its Get hands out (which shares the backing array
// with the "index", exactly like BlobStateStore.Get's shallow copy).
type failingSaveState struct {
	mu   sync.Mutex
	meta sessions.Metadata
}

func (f *failingSaveState) Get(context.Context, string) (*sessions.Metadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := f.meta
	return &cp, nil
}

func (f *failingSaveState) List(context.Context) ([]sessions.Metadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []sessions.Metadata{f.meta}, nil
}

func (f *failingSaveState) Save(context.Context, *sessions.Metadata) error {
	return errors.New("save failed")
}

func (f *failingSaveState) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	existing, err := f.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	out, err := fn(existing)
	if err != nil || out == nil {
		return nil, err
	}
	if err := f.Save(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

func (f *failingSaveState) Close() error { return nil }

func TestRecordSubmittedDraftFailedSaveDoesNotLeakFlags(t *testing.T) {
	t.Parallel()
	srv, _ := newDraftSubmitServer(t, nil)
	st := &failingSaveState{meta: sessions.Metadata{
		SessionID:       "sess-drafts-fail",
		SessionKind:     sessions.KindPlanner,
		Status:          sessions.StatusActive,
		Repo:            "o/r",
		SubmittedDrafts: cloneSeededDraftLedger(),
	}}
	srv.state = st

	srv.recordSubmittedDraft(context.Background(), st.meta.SessionID, "Draft A", 100, "https://github.com/o/r/issues/100", true, true)

	view, err := st.Get(context.Background(), st.meta.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if view.SubmittedDrafts[0].SolveDispatched || view.SubmittedDrafts[0].QueuedDispatched {
		t.Fatalf("failed save leaked dispatch flags into indexed metadata: %+v", view.SubmittedDrafts[0])
	}
}

// ── unmarked single-draft fallback (issue #640) ──

// TestExtractPlannerDraftsUnmarkedSingleDraft: a latest assistant message
// with no marked blocks is accepted as a single draft when it looks
// structured — a Title/heading line AND a "## Problem" section.
func TestExtractPlannerDraftsUnmarkedSingleDraft(t *testing.T) {
	t.Parallel()
	byTitle := []map[string]any{
		{"role": "user", "content": "draft it"},
		{"role": "assistant", "content": "Sure, here is the draft:\n\n" +
			"Title: Unmarked draft\nDepends on: Nothing yet\n## Problem\nBody text.\n\n## Requested Changes\nDo it.\n"},
	}
	drafts := extractPlannerDrafts(byTitle)
	if len(drafts) != 1 {
		t.Fatalf("drafts = %+v, want the one unmarked draft", drafts)
	}
	if drafts[0].Title != "Unmarked draft" {
		t.Fatalf("title = %q, want %q", drafts[0].Title, "Unmarked draft")
	}
	if !strings.Contains(drafts[0].Body, "Depends on: Nothing yet") || !strings.Contains(drafts[0].Body, "## Requested Changes") {
		t.Fatalf("body lost structure or metadata: %q", drafts[0].Body)
	}

	// The leading-# Heading variant is accepted too.
	byHeading := []map[string]any{
		{"role": "assistant", "content": "# Heading draft\n## Problem\nProblem body.\n"},
	}
	drafts = extractPlannerDrafts(byHeading)
	if len(drafts) != 1 || drafts[0].Title != "Heading draft" || drafts[0].Body != "## Problem\nProblem body." {
		t.Fatalf("heading draft = %+v, want {Heading draft, ## Problem body}", drafts)
	}
}

// TestExtractPlannerDraftsUnmarkedFencedExampleIgnored: a fenced code block
// earlier in the message containing a "Title:"/"## Problem" example must not
// hijack the unmarked fallback — the real draft outside the fence wins
// (issue #644 review: the gate checked fence-masked text but the extraction
// re-matched the raw message, so the fenced example's indices won).
func TestExtractPlannerDraftsUnmarkedFencedExampleIgnored(t *testing.T) {
	t.Parallel()
	text := "Here is the format we use:\n```\nTitle: ExampleCo draft\n## Problem\nfake body\n```\n" +
		"And here is your draft:\nTitle: Real draft\n## Problem\nReal body.\n"
	drafts := extractPlannerDrafts([]map[string]any{{"role": "assistant", "content": text}})
	if len(drafts) != 1 {
		t.Fatalf("drafts = %+v, want the one real draft", drafts)
	}
	if drafts[0].Title != "Real draft" {
		t.Fatalf("title = %q, want %q", drafts[0].Title, "Real draft")
	}
	if strings.Contains(drafts[0].Body, "ExampleCo") || strings.Contains(drafts[0].Body, "fake body") {
		t.Fatalf("body spliced in the fenced example: %q", drafts[0].Body)
	}
	if drafts[0].Body != "## Problem\nReal body." {
		t.Fatalf("body = %q, want %q", drafts[0].Body, "## Problem\nReal body.")
	}
}

// TestExtractPlannerDraftsUnmarkedFallbackRejectsUnstructured: plain Q&A /
// open-question turns (no title + no "## Problem", or either only inside a
// fenced code block) must yield no drafts, or !submit on a chatty planner
// session would create junk issues (issue #640).
func TestExtractPlannerDraftsUnmarkedFallbackRejectsUnstructured(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		text string
	}{
		{"qa turn", "The flag defaults to false; here is why that is safe..."},
		{"title only, no problem", "Title: Looks like a draft but is not\nActually just prose."},
		{"heading only, no problem", "# Looks like a draft but is not\nActually just prose."},
		{"problem inside fence", "Here is the shape:\n```markdown\n## Problem\nfake\n```\nWhat would you like me to draft?"},
		{"title inside fence", "Run:\n```\nTitle: Fake title\n```\nand it errors."},
		{"problem outside, title inside fence", "```\nTitle: Fake\n```\n## Problem\nA title only inside a fence must not count."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := extractPlannerDrafts([]map[string]any{{"role": "assistant", "content": tc.text}}); got != nil {
				t.Fatalf("drafts = %+v, want nil", got)
			}
		})
	}
}

// TestExtractPlannerDraftsMarkedPrecedence: marked blocks always win — a
// message with marked blocks plus extra prose returns the marked drafts
// (never the fallback), and an earlier marked message beats a later
// unmarked structured one.
func TestExtractPlannerDraftsMarkedPrecedence(t *testing.T) {
	t.Parallel()
	// Marked blocks + structured-looking prose in the same message.
	mixed := "Sure! Note this title-looking line is just commentary.\n" +
		"Title: Not this one\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Marked draft\n## Problem\nReal body.\n<!-- END issue-draft -->\n" +
		"## Problem\nAnd a stray problem section outside the markers.\n"
	drafts := extractPlannerDrafts([]map[string]any{{"role": "assistant", "content": mixed}})
	if len(drafts) != 1 || drafts[0].Title != "Marked draft" {
		t.Fatalf("drafts = %+v, want only the marked draft", drafts)
	}

	// An earlier marked message wins over a later unmarked structured one.
	earlierMarked := []map[string]any{
		{"role": "assistant", "content": "<!-- BEGIN issue-draft -->\nTitle: Marked earlier\n## Problem\nOlder but marked.\n<!-- END issue-draft -->\n"},
		{"role": "user", "content": "now just answer plainly"},
		{"role": "assistant", "content": "Title: Unmarked later\n## Problem\nStructured but unmarked.\n"},
	}
	drafts = extractPlannerDrafts(earlierMarked)
	if len(drafts) != 1 || drafts[0].Title != "Marked earlier" {
		t.Fatalf("drafts = %+v, want the earlier marked draft", drafts)
	}
}

// TestSubmitPlannerDraftsUnmarkedSingleDraft: the end-to-end submission
// path accepts an unmarked single structured draft and creates exactly one
// issue (issue #640), while a plain Q&A turn still fails with the no-drafts
// error.
func TestSubmitPlannerDraftsUnmarkedSingleDraft(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-unmarked",
		"Here is the draft:\n\nTitle: Bare draft\n## Problem\nBody text.\n\n## Verification\n`just check`\n")

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-unmarked", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Title != "Bare draft" || subs[0].IssueNumber != 1 {
		t.Fatalf("subs = %+v, want the one created draft", subs)
	}
	gh.mu.Lock()
	defer gh.mu.Unlock()
	if len(gh.issues) != 1 || gh.issues[0].Title != "Bare draft" {
		t.Fatalf("issues = %+v, want exactly the Bare draft", gh.issues)
	}
	if !strings.Contains(gh.issues[0].Body, "## Problem") || !strings.Contains(gh.issues[0].Body, "## Verification") {
		t.Fatalf("issue body lost its structure: %q", gh.issues[0].Body)
	}
}

// ── Subset submission + draft registry (issue #595) ──

func threeDraftChainText() string {
	return "Chain:\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Alpha\n## Problem\na\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Bravo\nDepends on: Alpha\n## Problem\nb\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Charlie\n## Problem\nc\n<!-- END issue-draft -->\n"
}

// TestPlannerDraftsRegistry: the read-only listing (#595's draft registry)
// returns the latest assistant message's marked drafts, and errors on an
// unknown session.
func TestPlannerDraftsRegistry(t *testing.T) {
	t.Parallel()
	srv, store := newDraftSubmitServer(t, nil)
	seedPlannerDraftSession(t, store, "sess-reg", threeDraftChainText())
	drafts, err := srv.PlannerDrafts(context.Background(), "sess-reg")
	if err != nil {
		t.Fatal(err)
	}
	if len(drafts) != 3 || drafts[0].Title != "Alpha" || drafts[1].Title != "Bravo" || drafts[2].Title != "Charlie" {
		t.Fatalf("drafts = %+v, want Alpha/Bravo/Charlie", drafts)
	}
	if _, err := srv.PlannerDrafts(context.Background(), "sess-missing"); err == nil {
		t.Fatal("PlannerDrafts on an unknown session must fail")
	}
	if _, err := srv.PlannerDrafts(context.Background(), "  "); err == nil {
		t.Fatal("PlannerDrafts with a blank session id must fail")
	}
}

// TestSubmitPlannerDraftsSelectedVerified: the fingerprint-verified submit
// path (issue #656 review) accepts only submissions whose expected title
// fingerprints match the drafts extracted from the pipeline's own post-flush
// read; a drifted, missing, or empty fingerprint fails closed before any
// GitHub call, while matching fingerprints submit normally.
func TestSubmitPlannerDraftsSelectedVerified(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-fp", threeDraftChainText())
	ctx := context.Background()

	alphaFP := draftseam.TitleFingerprint("Alpha")
	bravoFP := draftseam.TitleFingerprint("Bravo")

	// Mismatched fingerprint (planner re-drafted inside the window): refused,
	// nothing created.
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", []int{0}, map[int]string{0: draftseam.TitleFingerprint("Some other draft")}); err == nil {
		t.Fatal("mismatched fingerprint must be refused")
	} else if !strings.Contains(err.Error(), "re-drafted") {
		t.Fatalf("mismatch error = %v, want a re-drafted refusal", err)
	}
	// Missing entry for a selected index: refused (fail closed, not a pass).
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", []int{1}, map[int]string{0: alphaFP}); err == nil {
		t.Fatal("missing fingerprint entry must be refused")
	}
	// Empty fingerprint: refused.
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", []int{1}, map[int]string{1: ""}); err == nil {
		t.Fatal("empty fingerprint must be refused")
	}
	// Nil arguments: refused before touching the store.
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", nil, map[int]string{0: alphaFP}); err == nil {
		t.Fatal("nil indices must be refused")
	}
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", []int{0}, nil); err == nil {
		t.Fatal("nil fingerprints must be refused")
	}

	gh.mu.Lock()
	if len(gh.issues) != 0 {
		gh.mu.Unlock()
		t.Fatalf("refused submissions created issues: %+v", gh.issues)
	}
	gh.mu.Unlock()

	// Matching fingerprints submit normally — Bravo (1) alone, depending on
	// the unselected Alpha keeps its literal "Depends on: Alpha" line.
	subs, err := srv.SubmitPlannerDraftsSelectedVerified(ctx, "sess-fp", "", []int{1}, map[int]string{1: bravoFP})
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Title != "Bravo" {
		t.Fatalf("subs = %+v, want Bravo", subs)
	}
	gh.mu.Lock()
	defer gh.mu.Unlock()
	if len(gh.issues) != 1 || gh.issues[0].Title != "Bravo" {
		t.Fatalf("creations = %+v, want Bravo only", gh.issues)
	}
}

// TestSubmitPlannerDraftsSelectedSubset: submitting selected indices
// creates exactly those drafts (dependency rewriting still applies within
// the subset), while out-of-range or duplicated indices fail before any
// issue is created.
func TestSubmitPlannerDraftsSelectedSubset(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-subset", threeDraftChainText())

	// Invalid indices fail up front, creating nothing.
	for _, bad := range [][]int{{0, 3}, {-1, 0}, {1, 1}} {
		if _, err := srv.SubmitPlannerDraftsSelected(context.Background(), "sess-subset", "", bad); err == nil {
			t.Fatalf("indices %v must be rejected", bad)
		}
	}
	gh.mu.Lock()
	if len(gh.issues) != 0 {
		gh.mu.Unlock()
		t.Fatalf("invalid indices created issues: %+v", gh.issues)
	}
	gh.mu.Unlock()

	// Select Alpha (0) and Charlie (2): Bravo (1) stays unsubmitted.
	subs, err := srv.SubmitPlannerDraftsSelected(context.Background(), "sess-subset", "", []int{0, 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 || subs[0].Title != "Alpha" || subs[1].Title != "Charlie" {
		t.Fatalf("subs = %+v, want Alpha+Charlie", subs)
	}
	gh.mu.Lock()
	defer gh.mu.Unlock()
	if len(gh.issues) != 2 || gh.issues[0].Title != "Alpha" || gh.issues[1].Title != "Charlie" {
		t.Fatalf("creations = %+v, want Alpha+Charlie only", gh.issues)
	}
}

// TestSubmitPlannerDraftsSelectedSortsIndices: out-of-order indices are
// canonicalized to ascending draft order, so intra-chain "Depends on:
// <title>" resolution (which scans the batch in order) still rewrites to
// real issue numbers when the caller lists indices unsorted (issue #595
// review). The caller's slice is left untouched.
func TestSubmitPlannerDraftsSelectedSortsIndices(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-unsorted", threeDraftChainText())

	requested := []int{1, 0} // Bravo before Alpha: must still submit Alpha first
	subs, err := srv.SubmitPlannerDraftsSelected(context.Background(), "sess-unsorted", "", requested)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 || subs[0].Title != "Alpha" || subs[1].Title != "Bravo" {
		t.Fatalf("subs = %+v, want Alpha+Bravo in draft order", subs)
	}
	if requested[0] != 1 || requested[1] != 0 {
		t.Fatalf("caller's index slice was mutated: %v", requested)
	}
	gh.mu.Lock()
	defer gh.mu.Unlock()
	if len(gh.issues) != 2 || gh.issues[0].Title != "Alpha" || gh.issues[1].Title != "Bravo" {
		t.Fatalf("creations = %+v, want Alpha before Bravo", gh.issues)
	}
	if !strings.Contains(gh.issues[1].Body, "Depends on #1") {
		t.Fatalf("Bravo's intra-chain dependency was not rewritten: %q", gh.issues[1].Body)
	}
}
