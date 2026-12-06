package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const cancelPath = "/repos/owner/name/actions/runs/12345/cancel"

var cancelHeaders = map[string]string{
	"X-Forwarded-User":         "alice",
	"X-Forwarded-Access-Token": "ghp_test_token",
}

// seedCancelSession seeds an active automated (write-branch) session with a
// repo and numeric run_id so POST /api/sessions/{id}/cancel can act on it.
func seedCancelSession(t *testing.T, store *sessions.DirStore, id, kind, repo, runID string, status sessions.Status) {
	t.Helper()
	if kind == "" {
		kind = string(sessions.KindWriteBranch)
	}
	if status == "" {
		status = sessions.StatusActive
	}
	seed := sessions.Metadata{
		SessionID:   id,
		SessionKind: sessions.Kind(kind),
		Status:      sessions.Status(status),
		Repo:        repo,
		RunID:       runID,
		UpdatedAt:   "2025-01-03T00:00:00Z",
	}
	raw, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(id), raw, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func loadCancelMeta(t *testing.T, store *sessions.DirStore, id string) sessions.Metadata {
	t.Helper()
	raw, err := store.Get(context.Background(), sessions.MetadataKey(id))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

func TestCancelSessionAcceptedKeepsSessionActive(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + cancelPath: http.StatusAccepted}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-1", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-1/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "cancelling" || out["run_id"] != "12345" || out["repo"] != "owner/name" {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}

	// The session must stay active (the runner's if: always() final archive
	// upload must still be accepted) with no _closed object written.
	meta := loadCancelMeta(t, store, "ci-run-1")
	if meta.Status != sessions.StatusActive {
		t.Fatalf("stored status = %q, want active", meta.Status)
	}
	if meta.EndReason != "" || meta.EndedAt != "" {
		t.Fatalf("expected no end fields, got end_reason=%q ended_at=%q", meta.EndReason, meta.EndedAt)
	}
	if _, err := store.Get(context.Background(), sessions.ClosedKey("ci-run-1")); err == nil {
		t.Fatal("expected no _closed object after a 202 cancel")
	}

	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != cancelPath {
		t.Fatalf("upstream request = %+v", reqs)
	}
	if reqs[0].Auth != "Bearer ghp_test_token" {
		t.Fatalf("upstream auth = %q", reqs[0].Auth)
	}
}

func TestCancelSessionStaleRunFinalizes(t *testing.T) {
	t.Parallel()
	// 409 from GitHub: the run already completed/cancelled upstream and the
	// final archive upload will never arrive. The hub must finalize the
	// zombie session locally.
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + cancelPath: http.StatusConflict}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-2", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-2/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["finalized_stale"] != true {
		t.Fatalf("expected finalized_stale=true, got %s", rec.Body.String())
	}
	if out["status"] != string(sessions.StatusClosed) {
		t.Fatalf("expected closed metadata in response, got %s", rec.Body.String())
	}

	meta := loadCancelMeta(t, store, "ci-run-2")
	if meta.Status != sessions.StatusClosed || meta.EndReason != "cancelled" || meta.EndedAt == "" {
		t.Fatalf("stored metadata not finalized: %+v", meta)
	}
	rawClosed, err := store.Get(context.Background(), sessions.ClosedKey("ci-run-2"))
	if err != nil {
		t.Fatalf("expected a _closed object, got: %v", err)
	}
	var rep sessions.ClosedReport
	if err := json.Unmarshal(rawClosed, &rep); err != nil {
		t.Fatal(err)
	}
	if rep.Status != "ok" {
		t.Fatalf("unexpected closed report: %s", rawClosed)
	}
}

func TestCancelSessionAuthRequirements(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	// Missing access token in proxy-headers mode: fail closed with 403.
	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-3", "", "owner/name", "12345", "")
	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-3/cancel", nil, map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing token status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	// Non-proxy-headers auth mode: 403 even with a token-shaped header.
	srv = newBoardActionsServer(t, hub.AuthConfig{}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-3", "", "owner/name", "12345", "")
	rec = boardPost(t, srv.Routes(), "/api/sessions/ci-run-3/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("none-mode status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream requests without a user token, got %+v", gh.recorded())
	}
}

func TestCancelSessionUpstream401Passthrough(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + cancelPath: http.StatusUnauthorized}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-4", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-4/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestCancelSessionTokenRedactionOnError(t *testing.T) {
	t.Parallel()
	// An upstream error body echoing the access token must be redacted.
	gh := &fakeGitHub{
		PathStatus: map[string]int{"POST " + cancelPath: http.StatusUnauthorized},
		Body:       map[string]any{"message": "ghp_secret_token_value is not valid"},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-5", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-5/cancel", nil, map[string]string{
		"X-Forwarded-User":         "alice",
		"X-Forwarded-Access-Token": "ghp_secret_token_value",
	})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (body=%s)", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "ghp_secret_token_value") {
		t.Fatalf("upstream error echoed the access token: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[redacted]") {
		t.Fatalf("expected a redacted message, got %s", rec.Body.String())
	}
	// The failed cancel must not have finalized the session.
	meta := loadCancelMeta(t, store, "ci-run-5")
	if meta.Status != sessions.StatusActive {
		t.Fatalf("stored status = %q, want active", meta.Status)
	}
}

func TestCancelSessionNonAutomatedRejected(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "int-run-1", string(sessions.KindInteractive), "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/int-run-1/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "close") {
		t.Fatalf("expected the error to point at /close, got %s", rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream calls for non-automated sessions, got %+v", gh.recorded())
	}
}

func TestCancelSessionValidation(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "bad-1", "", "owner/name", "", "")                                // empty run_id
	seedCancelSession(t, store, "bad-2", "", "owner/name", "abc", "")                             // non-numeric run_id
	seedCancelSession(t, store, "bad-3", "", "../etc", "12345", "")                               // bad repo
	seedCancelSession(t, store, "bad-4", "", "", "12345", "")                                     // missing repo
	seedCancelSession(t, store, "bad-5", string(sessions.KindPlanner), "owner/name", "12345", "") // planner is not automated

	for _, id := range []string{"bad-1", "bad-2", "bad-3", "bad-4", "bad-5"} {
		rec := boardPost(t, srv.Routes(), "/api/sessions/"+id+"/cancel", nil, cancelHeaders)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("POST /api/sessions/%s/cancel status = %d, want 400 (body=%s)", id, rec.Code, rec.Body.String())
		}
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream calls on validation failures, got %+v", gh.recorded())
	}
}

func TestCancelSessionUnknownID(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv := newBoardActionsServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	rec := boardPost(t, srv.Routes(), "/api/sessions/does-not-exist/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream calls for an unknown session, got %+v", gh.recorded())
	}
}

// concurrentFinalizeState wraps a SessionStateStore and, the first time the
// cancel handler finalizes for id, commits a concurrent terminal outcome
// (the archive handler's commit landing between the handler's outer status
// check and its finalize Update) before delegating the real Update.
type concurrentFinalizeState struct {
	inner state.SessionStateStore
	id    string
	done  bool
}

var _ state.SessionStateStore = (*concurrentFinalizeState)(nil)

func (c *concurrentFinalizeState) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	if id == c.id && !c.done {
		c.done = true
		if _, err := c.inner.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, nil
			}
			existing.Status = sessions.StatusClosed
			existing.UpdatedAt = "2025-01-04T00:00:00Z"
			existing.EndedAt = "2025-01-04T00:00:00Z"
			existing.EndReason = "completed"
			return existing, nil
		}); err != nil {
			return nil, err
		}
	}
	return c.inner.Update(ctx, id, fn)
}

func (c *concurrentFinalizeState) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	return c.inner.Get(ctx, id)
}

func (c *concurrentFinalizeState) List(ctx context.Context) ([]sessions.Metadata, error) {
	return c.inner.List(ctx)
}

func (c *concurrentFinalizeState) Save(ctx context.Context, meta *sessions.Metadata) error {
	return c.inner.Save(ctx, meta)
}

func (c *concurrentFinalizeState) Close() error {
	return c.inner.Close()
}

func TestCancelSessionConcurrentFinalizeNotClobbered(t *testing.T) {
	t.Parallel()
	// GitHub answers 409, but a concurrent finalize (the archive handler's
	// commit) lands between the handler's outer status check and its
	// finalize Update. The cancel finalize must leave the committed
	// terminal metadata untouched and report the idempotent closed no-op
	// response.
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + cancelPath: http.StatusConflict}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		Spawner:          &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:             hub.AuthConfig{Mode: "proxy-headers"},
		GitHubAPIBaseURL: ghServer.URL,
		StateStore:       &concurrentFinalizeState{inner: state.NewBlobStateStore(store), id: "ci-run-7"},
	})
	seedCancelSession(t, store, "ci-run-7", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-7/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "closed" || out["cancelled"] != false {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}

	meta := loadCancelMeta(t, store, "ci-run-7")
	if meta.Status != sessions.StatusClosed || meta.EndReason != "completed" || meta.EndedAt != "2025-01-04T00:00:00Z" {
		t.Fatalf("concurrent archive outcome was clobbered: %+v", meta)
	}
}

func TestCancelSessionAlreadyClosedIdempotent(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, store := newBoardActionsServerWithStore(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL)
	seedCancelSession(t, store, "ci-run-6", "", "owner/name", "12345", sessions.StatusClosed)

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-6/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "closed" || out["cancelled"] != false {
		t.Fatalf("unexpected response: %s", rec.Body.String())
	}
	if len(gh.recorded()) != 0 {
		t.Fatalf("expected no upstream calls for an already closed session, got %+v", gh.recorded())
	}
	// The stored metadata must be untouched.
	meta := loadCancelMeta(t, store, "ci-run-6")
	if meta.EndReason != "" || meta.EndedAt != "" {
		t.Fatalf("expected no state mutation, got %+v", meta)
	}
}
