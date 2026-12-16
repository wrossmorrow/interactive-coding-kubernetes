package hub_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

type fakeReviewFetcher struct {
	mu      sync.Mutex
	calls   int
	etags   []string
	reviews []hub.PullReview
	etag    string
}

func (f *fakeReviewFetcher) ListReviews(_ context.Context, _ string, _ int, etag string) ([]hub.PullReview, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.etags = append(f.etags, etag)
	if etag != "" && etag == f.etag {
		return nil, f.etag, true, nil
	}
	return f.reviews, f.etag, false, nil
}

type fakeSpawner struct {
	mu       sync.Mutex
	endpoint string
	running  map[string]bool
	spawns   int
	lastSpec hub.SpawnSpec
}

func (f *fakeSpawner) Spawn(_ context.Context, spec hub.SpawnSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spawns++
	f.lastSpec = spec
	f.running[spec.SessionID] = true
	return f.endpoint, nil
}

func (f *fakeSpawner) Endpoint(id string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.running[id] {
		return f.endpoint, true
	}
	return "", false
}

func (f *fakeSpawner) Running(id string) bool {
	_, ok := f.Endpoint(id)
	return ok
}

func (f *fakeSpawner) WaitExit(_ context.Context, _ string) {}
func (f *fakeSpawner) Stop(_ context.Context, id string) error {
	f.mu.Lock()
	delete(f.running, id)
	f.mu.Unlock()
	return nil
}
func (f *fakeSpawner) CloseAll() error { return nil }

// waitSpawned polls until the spawner has recorded a SpawnSpec for id and
// returns it. Session create is request-detached (issue #348), so the
// recorded spec is briefly unavailable when POST /api/sessions returns.
func (f *fakeSpawner) waitSpawned(t *testing.T, id string) hub.SpawnSpec {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.mu.Lock()
		spec := f.lastSpec
		f.mu.Unlock()
		if spec.SessionID == id {
			return spec
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for spawn of session %s (last spec: %q)", id, spec.SessionID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestParseAgentrunnerFooterAndReviewFiltering(t *testing.T) {
	t.Parallel()
	body := "Please fix the race condition.\n\n<!-- agentrunner-session: 019dbbc7-aaaa-bbbb-cccc-111122223333 -->"
	if got := hub.ParseAgentrunnerSessionID(body); got != "019dbbc7-aaaa-bbbb-cccc-111122223333" {
		t.Fatalf("ParseAgentrunnerSessionID = %q", got)
	}

	// Clean APPROVE with only the footer must NOT wake.
	cleanApprove := hub.PullReview{ID: 10, State: "APPROVED", Body: "<!-- agentrunner-session: abc -->", CommitID: "sha1"}
	if hub.ShouldWakeForReview(cleanApprove, "sha1", 0) {
		t.Fatal("clean APPROVE should not trigger wake-up")
	}

	// REQUEST_CHANGES on matching SHA must wake.
	reqChanges := hub.PullReview{ID: 11, State: "CHANGES_REQUESTED", Body: body, CommitID: "sha1"}
	if !hub.ShouldWakeForReview(reqChanges, "sha1", 10) {
		t.Fatal("CHANGES_REQUESTED should trigger wake-up")
	}
	// Duplicate ID must not wake again.
	if hub.ShouldWakeForReview(reqChanges, "sha1", 11) {
		t.Fatal("already-processed review ID must not wake again")
	}
}

func TestWakeWatcherETagRejoinAndAntiPingPongCap(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Mock daemon recording injected wake-up prompts.
	var injected []string
	var injMu sync.Mutex
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var cmd map[string]any
		_ = json.NewDecoder(r.Body).Decode(&cmd)
		if msg, ok := cmd["message"].(string); ok {
			injMu.Lock()
			injected = append(injected, msg)
			injMu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer daemon.Close()

	spawner := &fakeSpawner{endpoint: daemon.URL, running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
	})

	// Seed a paused interactive session linked to PR #42.
	meta := sessions.Metadata{
		SessionID:              "sess-wake-1",
		SessionName:            "fix-bug",
		SessionKind:            sessions.KindInteractive,
		Status:                 sessions.StatusPaused,
		Repo:                   "wrossmorrow/k8s-agents",
		PRNumber:               42,
		HeadSHA:                "abc123",
		WakePolicy:             sessions.WakePolicyEvaluateAndStage,
		MaxWakeupsPerHumanTurn: 1,
	}
	mb, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), mb, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	fetcher := &fakeReviewFetcher{
		etag: `"etag-1"`,
		reviews: []hub.PullReview{
			{
				ID:       101,
				State:    "CHANGES_REQUESTED",
				Body:     "Check error handling.\n<!-- agentrunner-session: ar-rev-99 -->",
				CommitID: "abc123",
			},
		},
	}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	// Poll 1: wakes paused session, injects evaluate-and-stage prompt, sets needs-attention + review link.
	watcher.PollOnce(context.Background())

	if spawner.spawns != 1 {
		t.Fatalf("spawns = %d, want 1", spawner.spawns)
	}
	injMu.Lock()
	gotCount := len(injected)
	gotPrompt := ""
	if gotCount > 0 {
		gotPrompt = injected[0]
	}
	injMu.Unlock()
	if gotCount != 1 || !strings.Contains(gotPrompt, "evaluate-and-stage") {
		t.Fatalf("unexpected injected prompts: %v", injected)
	}

	rawMeta, err := store.Get(context.Background(), sessions.MetadataKey(meta.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(rawMeta, &updated)
	if updated.Status != sessions.StatusNeedsAttention || updated.WakeupsSinceHumanTurn != 1 || updated.LastReviewSessionID != "ar-rev-99" {
		t.Fatalf("unexpected updated metadata: %+v", updated)
	}

	// Poll 2 with another review ID: blocked by maxWakeupsPerHumanTurn (1/1) anti-ping-pong cap.
	fetcher.etag = `"etag-2"`
	fetcher.reviews = append(fetcher.reviews, hub.PullReview{
		ID:       102,
		State:    "CHANGES_REQUESTED",
		Body:     "Second review",
		CommitID: "abc123",
	})
	watcher.PollOnce(context.Background())

	injMu.Lock()
	if len(injected) != 1 {
		t.Fatalf("anti-ping-pong cap failed: injected %d prompts, want 1", len(injected))
	}
	injMu.Unlock()
}

func TestGitHubAppTokenProviderMintsAndCachesToken(t *testing.T) {
	t.Parallel()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(priv),
	})

	var calls int
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/app/installations/999/access_tokens" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			t.Fatalf("missing JWT bearer header")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "ghs_minted_123",
			"expires_at": time.Now().Add(1 * time.Hour).UTC().Format(time.RFC3339),
		})
	}))
	defer gh.Close()

	tp, err := hub.NewGitHubAppTokenProvider("12345", "999", pemBytes, gh.URL)
	if err != nil {
		t.Fatal(err)
	}
	tok1, err := tp.Token(context.Background())
	if err != nil || tok1 != "ghs_minted_123" {
		t.Fatalf("tok1 = (%q, %v)", tok1, err)
	}
	tok2, err := tp.Token(context.Background())
	if err != nil || tok2 != "ghs_minted_123" {
		t.Fatalf("tok2 = (%q, %v)", tok2, err)
	}
	if calls != 1 {
		t.Fatalf("expected cached token (1 HTTP call), got %d calls", calls)
	}
}

func TestDaemonMetadataFlushPreservesHubWakeupFields(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{"sess-merge-1": true}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		TokenLookup: func(id string) (string, bool) {
			if id == "sess-merge-1" {
				return "tok-merge", true
			}
			return "", false
		},
	})

	// Seed hub metadata after a PR wake-up (needs-attention + counter=1 + review link).
	hubMeta := sessions.Metadata{
		SessionID:              "sess-merge-1",
		SessionKind:            sessions.KindInteractive,
		Status:                 sessions.StatusNeedsAttention,
		Repo:                   "wrossmorrow/k8s-agents",
		PRNumber:               42,
		PRExplicitlyUnlinked:   true,
		WakePolicy:             sessions.WakePolicyEvaluateAndStage,
		MaxWakeupsPerHumanTurn: 1,
		WakeupsSinceHumanTurn:  1,
		LastProcessedReviewID:  555,
		LastReviewSessionID:    "ar-rev-555",
		WakeSummary:            "Woken by CHANGES_REQUESTED",
	}
	hb, _ := json.Marshal(hubMeta)
	if err := store.Put(context.Background(), sessions.MetadataKey("sess-merge-1"), hb, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	// Simulate pi-sessiond periodic flush sending stale status="active", stale PRNumber=99, and zeroed wake fields.
	daemonFlush := sessions.Metadata{
		SessionID:  "sess-merge-1",
		Status:     sessions.StatusActive,
		PRNumber:   99,
		LastOffset: 2048,
		PartCount:  3,
	}
	db, _ := json.Marshal(daemonFlush)
	req := httptest.NewRequest(http.MethodPut, "/internal/sessions/sess-merge-1/objects/metadata.json", strings.NewReader(string(db)))
	req.Header.Set("Authorization", "Bearer tok-merge")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("daemon metadata PUT status = %d: %s", w.Code, w.Body.String())
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey("sess-merge-1"))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	_ = json.Unmarshal(gotBytes, &got)
	if got.PRExplicitlyUnlinked != true {
		t.Fatalf("PRExplicitlyUnlinked = false, want true preserved across daemon flush")
	}
	if got.Status != sessions.StatusNeedsAttention || got.WakeupsSinceHumanTurn != 1 || got.LastProcessedReviewID != 555 || got.LastReviewSessionID != "ar-rev-555" || got.PRNumber != 42 {
		t.Fatalf("hub wake-up fields were clobbered by daemon flush: %+v", got)
	}
	if got.LastOffset != 2048 || got.PartCount != 3 {
		t.Fatalf("daemon upload progress fields were lost: %+v", got)
	}

	// Cross-session session_id mismatch in PUT body must be rejected with 400.
	crossReq := httptest.NewRequest(http.MethodPut, "/internal/sessions/sess-merge-1/objects/metadata.json", strings.NewReader(`{"session_id":"other-session","status":"active"}`))
	crossReq.Header.Set("Authorization", "Bearer tok-merge")
	crossReq.Header.Set("Content-Type", "application/json")
	crossW := httptest.NewRecorder()
	srv.Routes().ServeHTTP(crossW, crossReq)
	if crossW.Code != http.StatusBadRequest {
		t.Fatalf("cross-session metadata PUT status = %d, want 400", crossW.Code)
	}

	// Relinking PR (42 -> 43) must reset per-PR wake-up bookkeeping and clear needs-attention.
	relinkReq := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-merge-1/settings", strings.NewReader(`{"pr_number":43}`))
	relinkReq.Host = "localhost"
	relinkReq.Header.Set("Content-Type", "application/json")
	relinkW := httptest.NewRecorder()
	srv.Routes().ServeHTTP(relinkW, relinkReq)
	if relinkW.Code != http.StatusOK {
		t.Fatalf("relink PR status = %d: %s", relinkW.Code, relinkW.Body.String())
	}
	var relinked sessions.Metadata
	_ = json.Unmarshal(relinkW.Body.Bytes(), &relinked)
	if relinked.PRNumber != 43 || relinked.LastProcessedReviewID != 0 || relinked.WakeupsSinceHumanTurn != 0 || relinked.WakeSummary != "" || relinked.Status != sessions.StatusActive {
		t.Fatalf("relink PR did not reset wake-up bookkeeping: %+v", relinked)
	}

	// Negative max_wakeups_per_human_turn or 0 must return 400.
	badReq := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-merge-1/settings", strings.NewReader(`{"max_wakeups_per_human_turn":0}`))
	badReq.Host = "localhost"
	badReq.Header.Set("Content-Type", "application/json")
	badW := httptest.NewRecorder()
	srv.Routes().ServeHTTP(badW, badReq)
	if badW.Code != http.StatusBadRequest {
		t.Fatalf("zero max_wakeups_per_human_turn status = %d, want 400", badW.Code)
	}
}

// --- Auto-link / FindOpenPR additions for #22 ---

func TestFindOpenPRAgainstHTTPServer(t *testing.T) {
	t.Parallel()
	var gotPath, gotHead, gotState, gotPerPage, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		q := r.URL.Query()
		gotHead = q.Get("head")
		gotState = q.Get("state")
		gotPerPage = q.Get("per_page")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 42, "title": "Fix the bug"}})
	}))
	defer srv.Close()

	f := &hub.GitHubReviewFetcher{BaseURL: srv.URL, Token: "test-token"}
	n, err := f.FindOpenPR(context.Background(), "owner/repo", "feat/open")
	if err != nil {
		t.Fatal(err)
	}
	if n != 42 {
		t.Fatalf("FindOpenPR = %d, want 42", n)
	}
	if gotPath != "/repos/owner/repo/pulls" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotHead != "owner:feat/open" || gotState != "open" || gotPerPage != "1" {
		t.Fatalf("query head/state/per_page = %q/%q/%q", gotHead, gotState, gotPerPage)
	}
	if gotAuth != "Bearer test-token" {
		t.Fatalf("auth = %q", gotAuth)
	}
}

func TestFindOpenPREmptyListReturnsZero(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	f := &hub.GitHubReviewFetcher{BaseURL: srv.URL}
	n, err := f.FindOpenPR(context.Background(), "owner/repo", "feat/none")
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("FindOpenPR = %d, want 0", n)
	}
}

func TestFindOpenPRHTTPError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"message":"forbidden"}`))
	}))
	defer srv.Close()

	f := &hub.GitHubReviewFetcher{BaseURL: srv.URL}
	if _, err := f.FindOpenPR(context.Background(), "owner/repo", "feat/x"); err == nil {
		t.Fatal("expected error for HTTP 403")
	}
	if _, err := f.FindOpenPR(context.Background(), "bad-repo", "feat/x"); err == nil {
		t.Fatal("expected error for malformed repo")
	}
}

// autoLinkFetcher couples a no-op ListReviews with an OpenPR lookup so tests
// can exercise WakeWatcher.PollOnce end to end.
type autoLinkFetcher struct {
	findCalls  int
	listCalls  int
	openPR     int
	openPRErr  error
	lastRepo   string
	lastBranch string
}

func (f *autoLinkFetcher) ListReviews(_ context.Context, _ string, _ int, _ string) ([]hub.PullReview, string, bool, error) {
	f.listCalls++
	return nil, "", false, nil
}

func (f *autoLinkFetcher) FindOpenPR(_ context.Context, repo, branch string) (int, error) {
	f.findCalls++
	f.lastRepo = repo
	f.lastBranch = branch
	if f.openPRErr != nil {
		return 0, f.openPRErr
	}
	return f.openPR, nil
}

func seedSessionMeta(t *testing.T, store sessions.Store, meta sessions.Metadata) {
	t.Helper()
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// waitForHubEvents subscribes to the hub's SSE stream and returns a channel
// carrying raw "data:" payloads. Callers must treat the first payload as
// "hub ready".
func waitForHubEvents(t *testing.T, srv *hub.Server) <-chan string {
	t.Helper()
	ts := httptest.NewServer(srv.Routes())
	ch := make(chan string, 8)
	var mu sync.Mutex
	var resp *http.Response
	ready := make(chan struct{})
	var readyOnce sync.Once
	go func() {
		defer close(ch)
		req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/hub/events", nil)
		if err != nil {
			return
		}
		rsp, err := http.DefaultClient.Do(req)
		if err != nil {
			return
		}
		mu.Lock()
		resp = rsp
		mu.Unlock()
		defer rsp.Body.Close()
		buf := make([]byte, 4096)
		pending := ""
		for {
			n, err := rsp.Body.Read(buf)
			if n > 0 {
				readyOnce.Do(func() { close(ready) })
				pending += string(buf[:n])
				for {
					idx := strings.Index(pending, "\n\n")
					if idx < 0 {
						break
					}
					ev := pending[:idx]
					pending = pending[idx+2:]
					// Frames may carry an "id:" line before "data:"; extract
					// the data line from whichever frame lines arrived.
					for _, l := range strings.Split(ev, "\n") {
						if strings.HasPrefix(l, "data: ") {
							select {
							case ch <- strings.TrimPrefix(l, "data: "):
							default:
							}
						}
					}
				}
			}
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		mu.Lock()
		r := resp
		resp = nil
		mu.Unlock()
		if r != nil {
			_ = r.Body.Close()
		}
		ts.Close()
	})
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hub events subscription")
	}
	time.Sleep(50 * time.Millisecond)
	return ch
}

func waitForBroadcast(t *testing.T, ch <-chan string, substr string) string {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events stream closed while waiting for %q", substr)
			}
			if strings.Contains(ev, substr) {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out waiting for broadcast containing %q", substr)
		}
	}
}

func TestWakeWatcherAutoLinksOpenPRAndBroadcasts(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	meta := sessions.Metadata{
		SessionID:   "sess-auto-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "feat/auto-link",
		PRNumber:    0,
		HeadSHA:     "abc123",
	}
	seedSessionMeta(t, store, meta)

	fetcher := &autoLinkFetcher{openPR: 42}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	evCh := waitForHubEvents(t, srv)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 1 {
		t.Fatalf("FindOpenPR calls = %d, want 1", fetcher.findCalls)
	}
	if fetcher.lastRepo != "wrossmorrow/k8s-agents" || fetcher.lastBranch != "feat/auto-link" {
		t.Fatalf("FindOpenPR args = %q/%q", fetcher.lastRepo, fetcher.lastBranch)
	}

	// Persisted PRNumber on the hub copy.
	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(meta.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(gotBytes, &updated)
	if updated.PRNumber != 42 {
		t.Fatalf("persisted PRNumber = %d, want 42", updated.PRNumber)
	}

	// SSE session_updated broadcast includes the linked PR number and review
	// polling proceeds on the same tick.
	ev := waitForBroadcast(t, evCh, `"pr_number":42`)
	if !strings.Contains(ev, "session_updated") {
		t.Fatalf("broadcast event = %s, want session_updated with pr_number 42", ev)
	}
	if fetcher.listCalls < 1 {
		t.Fatal("expected review polling to proceed on the same tick")
	}
}

func TestWakeWatcherAutoLinkSkips(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*sessions.Metadata)
	}{
		{"closed session", func(m *sessions.Metadata) { m.Status = sessions.StatusClosed }},
		{"automated session", func(m *sessions.Metadata) { m.SessionKind = sessions.KindReview }},
		{"analyst session", func(m *sessions.Metadata) { m.SessionKind = sessions.KindAnalyst }},
		{"empty repo", func(m *sessions.Metadata) { m.Repo = "" }},
		{"empty branch", func(m *sessions.Metadata) { m.Branch = "" }},
		{"main branch", func(m *sessions.Metadata) { m.Branch = "main" }},
		{"master branch", func(m *sessions.Metadata) { m.Branch = "master" }},
		{"HEAD branch", func(m *sessions.Metadata) { m.Branch = "HEAD" }},
		{"already linked", func(m *sessions.Metadata) { m.PRNumber = 7 }},
		{"wake policy off", func(m *sessions.Metadata) { m.WakePolicy = sessions.WakePolicyOff }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := hub.NewServer(hub.Config{Store: store})

			meta := sessions.Metadata{
				SessionID:   "sess-skip-" + strings.NewReplacer(" ", "-", "_", "-", "/", "-").Replace(tc.name),
				SessionKind: sessions.KindInteractive,
				Status:      sessions.StatusPaused,
				Repo:        "wrossmorrow/k8s-agents",
				Branch:      "feat/skip-me",
				HeadSHA:     "abc123",
			}
			tc.mutate(&meta)
			seedSessionMeta(t, store, meta)

			fetcher := &autoLinkFetcher{openPR: 42}
			watcher := hub.NewWakeWatcher(srv, fetcher, 0)
			watcher.PollOnce(context.Background())

			if fetcher.findCalls != 0 {
				t.Fatalf("FindOpenPR calls = %d, want 0 (%s)", fetcher.findCalls, tc.name)
			}
			gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(meta.SessionID))
			if err != nil {
				t.Fatal(err)
			}
			var updated sessions.Metadata
			_ = json.Unmarshal(gotBytes, &updated)
			if updated.PRNumber != meta.PRNumber {
				t.Fatalf("PRNumber = %d, want unchanged %d", updated.PRNumber, meta.PRNumber)
			}
		})
	}
}

// blockingAutoLinkFetcher blocks inside FindOpenPR on a channel so tests can
// interleave a concurrent manual Link PR with the watcher's auto-link path.
type blockingAutoLinkFetcher struct {
	started   chan struct{}
	release   chan struct{}
	listCalls int
}

func (f *blockingAutoLinkFetcher) ListReviews(_ context.Context, _ string, _ int, _ string) ([]hub.PullReview, string, bool, error) {
	f.listCalls++
	return nil, "", false, nil
}

func (f *blockingAutoLinkFetcher) FindOpenPR(_ context.Context, _, _ string) (int, error) {
	close(f.started)
	<-f.release
	return 42, nil
}

func TestWakeWatcherAutoLinkConcurrentManualLinkWins(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	meta := sessions.Metadata{
		SessionID:   "sess-race-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "feat/race",
		PRNumber:    0,
	}
	seedSessionMeta(t, store, meta)

	fetcher := &blockingAutoLinkFetcher{started: make(chan struct{}), release: make(chan struct{})}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	done := make(chan struct{})
	go func() {
		defer close(done)
		watcher.PollOnce(context.Background())
	}()

	// Wait until the watcher is parked inside FindOpenPR, then perform a
	// manual Link PR via the settings endpoint before releasing the fetch.
	select {
	case <-fetcher.started:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher never called FindOpenPR")
	}
	req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-race-1/settings", strings.NewReader(`{"pr_number": 99}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("manual settings link status = %d: %s", w.Code, w.Body.String())
	}
	close(fetcher.release)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("PollOnce did not finish")
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(meta.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(gotBytes, &updated)
	if updated.PRNumber != 99 {
		t.Fatalf("PRNumber = %d, want manual link 99 to win", updated.PRNumber)
	}
}

// --- Review-fix additions: FindOpenPR query escaping + auto-link re-evaluation ---

func TestFindOpenPREscapesBranchQueryParams(t *testing.T) {
	t.Parallel()
	var gotHead, gotState, gotPerPage string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		gotHead = q.Get("head")
		gotState = q.Get("state")
		gotPerPage = q.Get("per_page")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]map[string]any{{"number": 7}})
	}))
	defer srv.Close()

	f := &hub.GitHubReviewFetcher{BaseURL: srv.URL}
	// git refnames allow '&', '#' and '%'; the query must not truncate the head value.
	for _, branch := range []string{"feat/a&b", "feat/a#b", "feat/a%b", "feat/a&b#c%d"} {
		if _, err := f.FindOpenPR(context.Background(), "owner/repo", branch); err != nil {
			t.Fatalf("FindOpenPR(%q): %v", branch, err)
		}
		want := "owner:" + branch
		if gotHead != want {
			t.Fatalf("head = %q, want %q", gotHead, want)
		}
		if gotState != "open" || gotPerPage != "1" {
			t.Fatalf("state/per_page = %q/%q, want open/1", gotState, gotPerPage)
		}
	}
}

func TestWakeWatcherAutoLinkRelinksOrClearsStaleAutoLinkedPR(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		openPR     int
		wantPR     int
		wantMarker bool
	}{
		{"stale auto-link: new open PR -> re-link", 43, 43, true},
		{"stale auto-link: no open PR -> unlink", 0, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := hub.NewServer(hub.Config{Store: store})

			seed := sessions.Metadata{
				SessionID:    "sess-relink-1",
				SessionKind:  sessions.KindInteractive,
				Status:       sessions.StatusPaused,
				Repo:         "wrossmorrow/k8s-agents",
				Branch:       "feat/new",
				PRNumber:     42,
				PRAutoLinked: true,
				HeadSHA:      "abc123",
				UpdatedAt:    "2024-01-01T00:00:00Z",
			}
			seedSessionMeta(t, store, seed)

			fetcher := &autoLinkFetcher{openPR: tc.openPR}
			watcher := hub.NewWakeWatcher(srv, fetcher, 0)
			watcher.PollOnce(context.Background())

			if fetcher.findCalls != 1 {
				t.Fatalf("FindOpenPR calls = %d, want 1", fetcher.findCalls)
			}
			gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
			if err != nil {
				t.Fatal(err)
			}
			var updated sessions.Metadata
			_ = json.Unmarshal(gotBytes, &updated)
			if updated.PRNumber != tc.wantPR {
				t.Fatalf("PRNumber = %d, want %d", updated.PRNumber, tc.wantPR)
			}
			if updated.PRAutoLinked != tc.wantMarker {
				t.Fatalf("PRAutoLinked = %t, want %t", updated.PRAutoLinked, tc.wantMarker)
			}
			if updated.Branch != "feat/new" {
				t.Fatalf("Branch = %q, want feat/new", updated.Branch)
			}
		})
	}
}

func TestWakeWatcherAutoLinkNoopWhenSamePR(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:    "sess-noop-1",
		SessionKind:  sessions.KindInteractive,
		Status:       sessions.StatusPaused,
		Repo:         "wrossmorrow/k8s-agents",
		Branch:       "feat/open",
		PRNumber:     42,
		PRAutoLinked: true,
		UpdatedAt:    "2024-01-01T00:00:00Z",
	}
	seedSessionMeta(t, store, seed)

	fetcher := &autoLinkFetcher{openPR: 42}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 1 {
		t.Fatalf("FindOpenPR calls = %d, want 1", fetcher.findCalls)
	}
	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(gotBytes, &updated)
	if updated.PRNumber != 42 || !updated.PRAutoLinked {
		t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want 42/true", updated.PRNumber, updated.PRAutoLinked)
	}
	if updated.UpdatedAt != "2024-01-01T00:00:00Z" {
		t.Fatalf("UpdatedAt = %q, want unchanged (no pointless write)", updated.UpdatedAt)
	}
}

func TestWakeWatcherAutoLinkSkipsManualLinkOnChangedBranch(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:   "sess-manual-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "feat/new",
		PRNumber:    42,
		HeadSHA:     "abc123",
	}
	seedSessionMeta(t, store, seed)

	fetcher := &autoLinkFetcher{openPR: 43}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 0 {
		t.Fatalf("FindOpenPR calls = %d, want 0 (manual link wins)", fetcher.findCalls)
	}
	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(gotBytes, &updated)
	if updated.PRNumber != 42 || updated.PRAutoLinked {
		t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want 42/false (manual link untouched)", updated.PRNumber, updated.PRAutoLinked)
	}
}

func TestSettingsManualLinkClearsAutoLinkedMarker(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:    "sess-clear-1",
		SessionKind:  sessions.KindInteractive,
		Status:       sessions.StatusActive,
		Repo:         "wrossmorrow/k8s-agents",
		Branch:       "feat/old",
		PRNumber:     42,
		PRAutoLinked: true,
	}
	seedSessionMeta(t, store, seed)

	postSettings := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-clear-1/settings", strings.NewReader(body))
		req.Host = "localhost"
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.Routes().ServeHTTP(w, req)
		return w
	}

	// Explicitly re-setting the same PR number clears the auto-link marker.
	w := postSettings(`{"pr_number":42}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if got.PRNumber != 42 || got.PRAutoLinked {
		t.Fatalf("after same-number link: PRNumber/PRAutoLinked = %d/%t, want 42/false", got.PRNumber, got.PRAutoLinked)
	}

	// Explicit relink clears the marker and re-links.
	w = postSettings(`{"pr_number":43}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var relinked sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &relinked)
	if relinked.PRNumber != 43 || relinked.PRAutoLinked {
		t.Fatalf("after relink: PRNumber/PRAutoLinked = %d/%t, want 43/false", relinked.PRNumber, relinked.PRAutoLinked)
	}

	// Explicit unlink clears the marker.
	w = postSettings(`{"pr_number":0}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var unlinked sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &unlinked)
	if unlinked.PRNumber != 0 || unlinked.PRAutoLinked {
		t.Fatalf("after unlink: PRNumber/PRAutoLinked = %d/%t, want 0/false", unlinked.PRNumber, unlinked.PRAutoLinked)
	}
}

// --- Review-fix additions: auto-link bookkeeping reset + lifecycle re-check ---

func readStoredMetadata(t *testing.T, store sessions.Store, sessionID string) sessions.Metadata {
	t.Helper()
	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(sessionID))
	if err != nil {
		t.Fatal(err)
	}
	var updated sessions.Metadata
	_ = json.Unmarshal(gotBytes, &updated)
	return updated
}

func seedAutoLinkedWithBookkeeping(t *testing.T, store sessions.Store, sessionID string) {
	t.Helper()
	seed := sessions.Metadata{
		SessionID:             sessionID,
		SessionKind:           sessions.KindInteractive,
		Status:                sessions.StatusPaused,
		Repo:                  "wrossmorrow/k8s-agents",
		Branch:                "feat/new",
		PRNumber:              42,
		PRAutoLinked:          true,
		HeadSHA:               "abc123",
		WakeupsSinceHumanTurn: 1,
		LastProcessedReviewID: 12345,
		LastReviewSessionID:   "review-sess-42",
		WakeSummary:           "Woken by CHANGES_REQUESTED review from @reviewer on wrossmorrow/k8s-agents#42",
		LastWakeAt:            "2026-11-29T18:00:00Z",
		UpdatedAt:             "2024-01-01T00:00:00Z",
	}
	b, _ := json.Marshal(seed)
	if err := store.Put(context.Background(), sessions.MetadataKey(sessionID), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func requireBookkeepingReset(t *testing.T, updated sessions.Metadata) {
	t.Helper()
	if updated.WakeupsSinceHumanTurn != 0 {
		t.Fatalf("WakeupsSinceHumanTurn = %d, want reset to 0", updated.WakeupsSinceHumanTurn)
	}
	if updated.LastProcessedReviewID != 0 {
		t.Fatalf("LastProcessedReviewID = %d, want reset to 0", updated.LastProcessedReviewID)
	}
	if updated.LastReviewSessionID != "" {
		t.Fatalf("LastReviewSessionID = %q, want reset to empty", updated.LastReviewSessionID)
	}
	if updated.WakeSummary != "" {
		t.Fatalf("WakeSummary = %q, want reset to empty", updated.WakeSummary)
	}
	if updated.LastWakeAt != "" {
		t.Fatalf("LastWakeAt = %q, want reset to empty", updated.LastWakeAt)
	}
}

func TestWakeWatcherAutoLinkRelinkResetsWakeBookkeeping(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seedAutoLinkedWithBookkeeping(t, store, "sess-reset-relink-1")

	fetcher := &autoLinkFetcher{openPR: 43}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 1 {
		t.Fatalf("FindOpenPR calls = %d, want 1", fetcher.findCalls)
	}
	updated := readStoredMetadata(t, store, "sess-reset-relink-1")
	if updated.PRNumber != 43 || !updated.PRAutoLinked {
		t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want 43/true", updated.PRNumber, updated.PRAutoLinked)
	}
	requireBookkeepingReset(t, updated)
}

func TestWakeWatcherAutoLinkUnlinkResetsWakeBookkeeping(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seedAutoLinkedWithBookkeeping(t, store, "sess-reset-unlink-1")

	fetcher := &autoLinkFetcher{openPR: 0}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 1 {
		t.Fatalf("FindOpenPR calls = %d, want 1", fetcher.findCalls)
	}
	updated := readStoredMetadata(t, store, "sess-reset-unlink-1")
	if updated.PRNumber != 0 || updated.PRAutoLinked {
		t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want 0/false", updated.PRNumber, updated.PRAutoLinked)
	}
	requireBookkeepingReset(t, updated)
}

func TestWakeWatcherAutoLinkDropsLifecycleFlipDuringFetch(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(t *testing.T, srv *hub.Server, id string)
	}{
		{"session closed during fetch", func(t *testing.T, srv *hub.Server, id string) {
			t.Helper()
			req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/close", strings.NewReader(`{}`))
			req.Host = "localhost"
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			srv.Routes().ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("close status = %d: %s", w.Code, w.Body.String())
			}
		}},
		{"wake policy turned off during fetch", func(t *testing.T, srv *hub.Server, id string) {
			t.Helper()
			req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/settings", strings.NewReader(`{"wake_policy":"off"}`))
			req.Host = "localhost"
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			srv.Routes().ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})

			seed := sessions.Metadata{
				SessionID:   "sess-race-lock-" + strings.NewReplacer(" ", "-", "_", "-", "/", "-").Replace(tc.name),
				SessionKind: sessions.KindInteractive,
				Status:      sessions.StatusPaused,
				Repo:        "wrossmorrow/k8s-agents",
				Branch:      "feat/race-lock",
				HeadSHA:     "abc123",
			}
			seedSessionMeta(t, store, seed)

			fetcher := &blockingAutoLinkFetcher{started: make(chan struct{}), release: make(chan struct{})}
			watcher := hub.NewWakeWatcher(srv, fetcher, 0)

			done := make(chan struct{})
			go func() {
				defer close(done)
				watcher.PollOnce(context.Background())
			}()

			// Wait until the watcher is parked inside FindOpenPR, then mutate
			// the stored lifecycle state before the watcher locks.
			select {
			case <-fetcher.started:
			case <-time.After(5 * time.Second):
				t.Fatal("watcher never called FindOpenPR")
			}
			tc.mutate(t, srv, seed.SessionID)
			close(fetcher.release)

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("PollOnce did not finish")
			}

			updated := readStoredMetadata(t, store, seed.SessionID)
			if updated.PRNumber != 0 {
				t.Fatalf("PRNumber = %d, want 0 (never auto-linked across a lifecycle flip)", updated.PRNumber)
			}
			if updated.PRAutoLinked {
				t.Fatalf("PRAutoLinked = true, want false")
			}
			if tc.name == "session closed during fetch" && updated.Status != sessions.StatusClosed {
				t.Fatalf("Status = %q, want closed", updated.Status)
			}
			if tc.name == "wake policy turned off during fetch" && updated.WakePolicy != sessions.WakePolicyOff {
				t.Fatalf("WakePolicy = %q, want off", updated.WakePolicy)
			}
		})
	}
}

// --- Review-fix additions: stale-state drops, sticky explicit unlink marker,
// needs-attention clearing on auto-link transitions ---

func seedAutoLinkedWithNeedsAttention(t *testing.T, store sessions.Store, sessionID string) sessions.Metadata {
	t.Helper()
	seed := sessions.Metadata{
		SessionID:             sessionID,
		SessionKind:           sessions.KindInteractive,
		Status:                sessions.StatusNeedsAttention,
		Repo:                  "wrossmorrow/k8s-agents",
		Branch:                "feat/attention",
		PRNumber:              42,
		PRAutoLinked:          true,
		WakeupsSinceHumanTurn: 1,
		LastProcessedReviewID: 12345,
		LastReviewSessionID:   "review-sess-42",
		WakeSummary:           "Woken by CHANGES_REQUESTED review from @reviewer on wrossmorrow/k8s-agents#42",
		LastWakeAt:            "2026-11-29T18:00:00Z",
		UpdatedAt:             "2024-01-01T00:00:00Z",
	}
	b, _ := json.Marshal(seed)
	if err := store.Put(context.Background(), sessions.MetadataKey(sessionID), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	return seed
}

func testSettingsURL(id string) string {
	return "/api/sessions/" + id + "/settings"
}

func postSettings(t *testing.T, srv *hub.Server, url, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	return w
}

func TestWakeWatcherAutoLinkDropsOnConcurrentExplicitUnlink(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:    "sess-race-unlink",
		SessionKind:  sessions.KindInteractive,
		Status:       sessions.StatusPaused,
		Repo:         "wrossmorrow/k8s-agents",
		Branch:       "feat/race-unlink",
		PRNumber:     42,
		PRAutoLinked: true,
	}
	seedSessionMeta(t, store, seed)

	fetcher := &blockingAutoLinkFetcher{started: make(chan struct{}), release: make(chan struct{})}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	done := make(chan struct{})
	go func() {
		defer close(done)
		watcher.PollOnce(context.Background())
	}()

	// Wait until the watcher is parked inside FindOpenPR, then run the
	// settings endpoint with pr_number:0 before releasing the fetch.
	select {
	case <-fetcher.started:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher never called FindOpenPR")
	}
	w := postSettings(t, srv, testSettingsURL("sess-race-unlink"), `{"pr_number":0}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings unlink status = %d: %s", w.Code, w.Body.String())
	}
	close(fetcher.release)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("PollOnce did not finish")
	}

	updated := readStoredMetadata(t, store, "sess-race-unlink")
	if updated.PRNumber != 0 {
		t.Fatalf("PRNumber = %d, want 0 (explicit unlink must win)", updated.PRNumber)
	}
	if updated.PRAutoLinked {
		t.Fatalf("PRAutoLinked = true, want false")
	}
	if !updated.PRExplicitlyUnlinked {
		t.Fatalf("PRExplicitlyUnlinked = false, want true")
	}
}

func TestWakeWatcherAutoLinkDropsOnBranchChangeDuringFetch(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:    "sess-race-branch",
		SessionKind:  sessions.KindInteractive,
		Status:       sessions.StatusPaused,
		Repo:         "wrossmorrow/k8s-agents",
		Branch:       "feat/old",
		PRNumber:     42,
		PRAutoLinked: true,
	}
	seedSessionMeta(t, store, seed)

	fetcher := &blockingAutoLinkFetcher{started: make(chan struct{}), release: make(chan struct{})}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	done := make(chan struct{})
	go func() {
		defer close(done)
		watcher.PollOnce(context.Background())
	}()

	// Wait until the watcher is parked inside FindOpenPR, then move the
	// branch to a new value before releasing the fetch.
	select {
	case <-fetcher.started:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher never called FindOpenPR")
	}
	w := postSettings(t, srv, testSettingsURL("sess-race-branch"), `{"branch":"feat/new"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings branch change status = %d: %s", w.Code, w.Body.String())
	}
	close(fetcher.release)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("PollOnce did not finish")
	}

	updated := readStoredMetadata(t, store, "sess-race-branch")
	if updated.Branch != "feat/new" {
		t.Fatalf("Branch = %q, want feat/new", updated.Branch)
	}
	// The stale auto-link must never be re-persisted onto the new branch.
	if updated.PRNumber != 42 || !updated.PRAutoLinked {
		t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want unchanged 42/true (stale link dropped)", updated.PRNumber, updated.PRAutoLinked)
	}
}

func TestSettingsExplicitUnlinkSetsStickyMarkerAndSkipsAutoLink(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:   "sess-sticky-unlink",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "feat/sticky",
	}
	seedSessionMeta(t, store, seed)

	w := postSettings(t, srv, testSettingsURL("sess-sticky-unlink"), `{"pr_number":0}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if !got.PRExplicitlyUnlinked {
		t.Fatalf("PRExplicitlyUnlinked = false in response, want true")
	}

	// A subsequent tick must not auto-link the branch's open PR.
	fetcher := &autoLinkFetcher{openPR: 42}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	if fetcher.findCalls != 0 {
		t.Fatalf("FindOpenPR calls = %d, want 0 (explicitly unlinked)", fetcher.findCalls)
	}
	updated := readStoredMetadata(t, store, "sess-sticky-unlink")
	if updated.PRNumber != 0 {
		t.Fatalf("PRNumber = %d, want 0 (sticky explicit unlink)", updated.PRNumber)
	}
	if !updated.PRExplicitlyUnlinked {
		t.Fatalf("PRExplicitlyUnlinked = false, want true")
	}
}

func TestSettingsExplicitLinkClearsStickyMarker(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seed := sessions.Metadata{
		SessionID:            "sess-clear-marker",
		SessionKind:          sessions.KindInteractive,
		Status:               sessions.StatusPaused,
		Repo:                 "wrossmorrow/k8s-agents",
		Branch:               "feat/clear-marker",
		PRExplicitlyUnlinked: true,
	}
	seedSessionMeta(t, store, seed)

	w := postSettings(t, srv, testSettingsURL("sess-clear-marker"), `{"pr_number":17}`)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if got.PRNumber != 17 {
		t.Fatalf("PRNumber = %d, want 17", got.PRNumber)
	}
	if got.PRAutoLinked {
		t.Fatalf("PRAutoLinked = true, want false (manual link)")
	}
	if got.PRExplicitlyUnlinked {
		t.Fatalf("PRExplicitlyUnlinked = true, want false (explicit link clears the marker)")
	}
	updated := readStoredMetadata(t, store, "sess-clear-marker")
	if updated.PRExplicitlyUnlinked {
		t.Fatalf("persisted PRExplicitlyUnlinked = true, want false")
	}
}

func TestWakeWatcherAutoLinkRelinkClearsNeedsAttention(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		spawner hub.Spawner
		want    sessions.Status
	}{
		{"running session -> active", &fakeSpawner{running: map[string]bool{"sess-attention-run": true}}, sessions.StatusActive},
		{"paused session -> paused", nil, sessions.StatusPaused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: tc.spawner})

			seedAutoLinkedWithNeedsAttention(t, store, "sess-attention-run")

			fetcher := &autoLinkFetcher{openPR: 43}
			watcher := hub.NewWakeWatcher(srv, fetcher, 0)
			watcher.PollOnce(context.Background())

			updated := readStoredMetadata(t, store, "sess-attention-run")
			if updated.PRNumber != 43 || !updated.PRAutoLinked {
				t.Fatalf("PRNumber/PRAutoLinked = %d/%t, want 43/true", updated.PRNumber, updated.PRAutoLinked)
			}
			if updated.Status != tc.want {
				t.Fatalf("Status = %q, want %q (needs-attention must be cleared by the auto-relink)", updated.Status, tc.want)
			}
			requireBookkeepingReset(t, updated)
		})
	}
}

func TestWakeWatcherAutoLinkUnlinkClearsNeedsAttention(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})

	seedAutoLinkedWithNeedsAttention(t, store, "sess-attention-unlink")

	fetcher := &autoLinkFetcher{openPR: 0}
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	watcher.PollOnce(context.Background())

	updated := readStoredMetadata(t, store, "sess-attention-unlink")
	if updated.PRNumber != 0 {
		t.Fatalf("PRNumber = %d, want 0 (stale auto-link dropped)", updated.PRNumber)
	}
	if updated.Status != sessions.StatusPaused {
		t.Fatalf("Status = %q, want paused (needs-attention must be cleared by the auto-unlink)", updated.Status)
	}
	requireBookkeepingReset(t, updated)
}

// --- Multi-replica dedupe additions for #200 ---

// TestTriggerWakeupIdempotentForProcessedReview pins the cross-replica
// idempotency backstop: a TriggerWakeup whose review ID is already at or
// below the stored LastProcessedReviewID (processed by a peer replica or an
// earlier tick) is a no-op — no second prompt POST, no counter increment —
// while a newer review still wakes normally.
func TestTriggerWakeupIdempotentForProcessedReview(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var injected []string
	var injMu sync.Mutex
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var cmd map[string]any
		_ = json.NewDecoder(r.Body).Decode(&cmd)
		if msg, ok := cmd["message"].(string); ok {
			injMu.Lock()
			injected = append(injected, msg)
			injMu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer daemon.Close()

	spawner := &fakeSpawner{endpoint: daemon.URL, running: map[string]bool{"sess-dedupe-1": true}}
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
	})

	seed := sessions.Metadata{
		SessionID:              "sess-dedupe-1",
		SessionKind:            sessions.KindInteractive,
		Status:                 sessions.StatusNeedsAttention,
		Repo:                   "wrossmorrow/k8s-agents",
		PRNumber:               42,
		HeadSHA:                "abc123",
		WakePolicy:             sessions.WakePolicyEvaluateAndStage,
		MaxWakeupsPerHumanTurn: 3,
		WakeupsSinceHumanTurn:  1,
		LastProcessedReviewID:  101,
	}
	seedSessionMeta(t, store, seed)

	mkReview := func(id int64) hub.PullReview {
		return hub.PullReview{
			ID:       id,
			State:    "CHANGES_REQUESTED",
			Body:     "Fix the error handling.",
			CommitID: "abc123",
		}
	}

	// Peer replica (or earlier tick) already handled review 101: no-op, no
	// prompt injection, no counter movement.
	if err := srv.TriggerWakeup(context.Background(), &seed, mkReview(101)); err != nil {
		t.Fatalf("TriggerWakeup(already-processed review): %v", err)
	}
	injMu.Lock()
	if len(injected) != 0 {
		injMu.Unlock()
		t.Fatalf("duplicate wake-up injected: %v", injected)
	}
	injMu.Unlock()
	updated := readStoredMetadata(t, store, seed.SessionID)
	if updated.WakeupsSinceHumanTurn != 1 || updated.LastProcessedReviewID != 101 {
		t.Fatalf("no-op wake-up mutated bookkeeping: %+v", updated)
	}
	// A review older than the stored ID (defensive) is a no-op too.
	if err := srv.TriggerWakeup(context.Background(), &seed, mkReview(100)); err != nil {
		t.Fatalf("TriggerWakeup(older review): %v", err)
	}

	// A genuinely newer review still wakes exactly once.
	if err := srv.TriggerWakeup(context.Background(), &seed, mkReview(102)); err != nil {
		t.Fatalf("TriggerWakeup(new review): %v", err)
	}
	injMu.Lock()
	gotCount := len(injected)
	injMu.Unlock()
	if gotCount != 1 {
		t.Fatalf("injected %d prompts, want 1", gotCount)
	}
	updated = readStoredMetadata(t, store, seed.SessionID)
	if updated.WakeupsSinceHumanTurn != 2 || updated.LastProcessedReviewID != 102 {
		t.Fatalf("new review did not advance bookkeeping: %+v", updated)
	}
}

// stubWakeupTickLock is a test double for hub.WakeupTickLock.
type stubWakeupTickLock struct {
	claimed   bool
	err       error
	released  int
	claimRuns int
}

func (l *stubWakeupTickLock) TryClaim(_ context.Context) (func(), bool, error) {
	l.claimRuns++
	if l.err != nil {
		return nil, false, l.err
	}
	if !l.claimed {
		return nil, false, nil
	}
	return func() { l.released++ }, true, nil
}

func newDedupeTestServer(t *testing.T) (*hub.Server, sessions.Store, *fakeReviewFetcher) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "sess-tick-claim",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		PRNumber:    42,
		HeadSHA:     "abc123",
	})
	fetcher := &fakeReviewFetcher{etag: `"etag-1"`}
	return srv, store, fetcher
}

// TestWakeWatcherTickClaimSkipsSweepWhenPeerHoldsClaim pins that a watcher
// with a claim-denying lock skips the sweep entirely (zero ListReviews calls,
// so zero GitHub rate-limit cost for that tick).
func TestWakeWatcherTickClaimSkipsSweepWhenPeerHoldsClaim(t *testing.T) {
	t.Parallel()
	srv, _, fetcher := newDedupeTestServer(t)
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)
	lock := &stubWakeupTickLock{claimed: false}
	watcher.SetTickLock(lock)

	watcher.PollOnce(context.Background())

	if lock.claimRuns != 1 {
		t.Fatalf("TryClaim calls = %d, want 1", lock.claimRuns)
	}
	if fetcher.calls != 0 {
		t.Fatalf("fetcher calls = %d, want 0 (sweep must be skipped)", fetcher.calls)
	}
}

// TestWakeWatcherTickClaimFailOpenOnClaimError pins that a claim error does
// not wedge the watcher: the sweep proceeds (fail-open), and a granted claim
// is released after the sweep completes.
func TestWakeWatcherTickClaimFailOpenOnClaimError(t *testing.T) {
	t.Parallel()
	srv, _, fetcher := newDedupeTestServer(t)
	watcher := hub.NewWakeWatcher(srv, fetcher, 0)

	errLock := &stubWakeupTickLock{err: errors.New("postgres unavailable")}
	watcher.SetTickLock(errLock)
	watcher.PollOnce(context.Background())
	if fetcher.calls != 1 {
		t.Fatalf("fetcher calls after claim error = %d, want 1 (fail-open sweep)", fetcher.calls)
	}

	okLock := &stubWakeupTickLock{claimed: true}
	watcher.SetTickLock(okLock)
	watcher.PollOnce(context.Background())
	if fetcher.calls != 2 {
		t.Fatalf("fetcher calls with granted claim = %d, want 2", fetcher.calls)
	}
	if okLock.released != 1 {
		t.Fatalf("claim releases = %d, want 1 (held across the sweep, then released)", okLock.released)
	}
}

// TestTriggerWakeupNoSpawnerErrors is the regression for the PR #522 review
// finding: a spawner-less hub (the --role=web / --role=ingestor split) has no
// daemon endpoints to wake. TriggerWakeup must return a clean error instead
// of nil-dereferencing s.spawner.Endpoint (which panicked and took down the
// single ingestor); main.go additionally refuses to start the WakeWatcher
// without a spawner, and this guard is the defense in depth.
func TestTriggerWakeupNoSpawnerErrors(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store}) // no Spawner: spawner-less hub

	seed := sessions.Metadata{
		SessionID:              "sess-no-spawner",
		SessionKind:            sessions.KindInteractive,
		Status:                 sessions.StatusNeedsAttention,
		Repo:                   "wrossmorrow/k8s-agents",
		PRNumber:               42,
		HeadSHA:                "abc123",
		WakePolicy:             sessions.WakePolicyEvaluateAndStage,
		MaxWakeupsPerHumanTurn: 3,
	}
	seedSessionMeta(t, store, seed)

	err = srv.TriggerWakeup(context.Background(), &seed, hub.PullReview{
		ID:       1,
		State:    "CHANGES_REQUESTED",
		CommitID: "abc123",
	})
	if err == nil {
		t.Fatal("TriggerWakeup with no spawner: want error, got nil")
	}
	if !strings.Contains(err.Error(), "no spawner") {
		t.Fatalf("TriggerWakeup error = %v, want a no-spawner error", err)
	}
}
