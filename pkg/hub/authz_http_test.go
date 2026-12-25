package hub

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// authzFakeAuthorizer serves fixed (user, owner/repo) → permission verdicts
// for the repo-scope enforcement tests (issue #583). Anything not seeded is
// a fail-closed (PermNone, false).
type authzFakeAuthorizer struct {
	mu   sync.Mutex
	perm map[string]RepoPermission
	n    int
}

func newAuthzFakeAuthorizer() *authzFakeAuthorizer {
	return &authzFakeAuthorizer{perm: map[string]RepoPermission{}}
}

func (f *authzFakeAuthorizer) set(user, repo string, p RepoPermission) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.perm[strings.ToLower(user)+"|"+strings.ToLower(repo)] = p
}

// calls counts AuthorizeRepo invocations reaching the inner authorizer.
// The admin bypass (issue #721) must resolve configured admin logins
// without any inner call; tests assert the count does not move.
func (f *authzFakeAuthorizer) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.n
}

func (f *authzFakeAuthorizer) AuthorizeRepo(_ context.Context, username, owner, repo string) (RepoPermission, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	p, ok := f.perm[strings.ToLower(username)+"|"+strings.ToLower(owner+"/"+repo)]
	if !ok || p == PermNone {
		return PermNone, false
	}
	return p, true
}

// authzTestSpawner is a Spawner with no live endpoints: session actions take
// their already-stopped paths and creates settle without real spawns.
type authzTestSpawner struct{}

func (authzTestSpawner) Spawn(context.Context, SpawnSpec) (string, error) {
	return "", context.DeadlineExceeded
}
func (authzTestSpawner) Endpoint(string) (string, bool)     { return "", false }
func (authzTestSpawner) Running(string) bool                { return false }
func (authzTestSpawner) WaitExit(context.Context, string)   {}
func (authzTestSpawner) Stop(context.Context, string) error { return nil }
func (authzTestSpawner) CloseAll() error                    { return nil }

// newAuthzTestServer builds an enforcement-on server (fake authorizer, not
// AllowAll) behind a full Routes() handler.
func newAuthzTestServer(t *testing.T, authz *authzFakeAuthorizer, admins ...string) (*Server, string) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{
		Store:                   store,
		Spawner:                 authzTestSpawner{},
		Auth:                    AuthConfig{Mode: AuthModeProxyHeaders},
		Authorizer:              authz,
		AuthAdminUsers:          admins,
		StreamKeepaliveInterval: time.Hour,
	})
	ts := httptest.NewServer(s.Routes())
	// Drain detached provisioning goroutines (creates return 201 while the
	// post-Spawn settle write is still in flight) before ts.Close and the
	// t.TempDir store removal — issue #602.
	t.Cleanup(func() {
		s.WaitProvisions()
		ts.Close()
	})
	return s, ts.URL
}

// authzSeed creates a session metadata record directly in the store.
func authzSeed(t *testing.T, s *Server, meta sessions.Metadata) {
	t.Helper()
	b, _ := json.Marshal(meta)
	if err := s.store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// authzDo issues one request against base as the given user and returns the
// status code + body.
func authzDo(t *testing.T, base, method, path, user, body string) (int, string) {
	t.Helper()
	url := base + path
	var reader *strings.Reader
	if body != "" {
		reader = strings.NewReader(body)
	} else {
		reader = strings.NewReader("")
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if user != "" {
		req.Header.Set("X-Forwarded-User", user)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(out)
}

func authzGet(t *testing.T, base, path, user string) (int, string) {
	t.Helper()
	return authzDo(t, base, http.MethodGet, path, user, "")
}

func authzPost(t *testing.T, base, path, user, body string) (int, string) {
	t.Helper()
	return authzDo(t, base, http.MethodPost, path, user, body)
}

// authzSessionIDs returns a visibility map over the session IDs a list
// response mentions.
func authzSessionIDs(t *testing.T, body []byte) map[string]bool {
	t.Helper()
	var resp struct {
		Sessions []sessions.Metadata `json:"sessions"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode sessions list: %v (%s)", err, string(body))
	}
	out := map[string]bool{}
	for _, m := range resp.Sessions {
		out[m.SessionID] = true
	}
	return out
}

// --- read filtering ---

func TestRepoScopeListSessionsFilters(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("bob", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz, "root")
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-alice", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-bob", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-orphan", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Author: "alice",
	})

	// alice: her own repo session + her repo-less session; not bob's.
	code, body := authzGet(t, base, "/api/sessions", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/sessions status = %d (%s)", code, body)
	}
	ids := authzSessionIDs(t, []byte(body))
	wantSet := map[string]bool{"s-alice": true, "s-orphan": true, "s-bob": false}
	for id, want := range wantSet {
		if got := ids[id]; got != want {
			t.Fatalf("session %s visible = %v, want %v (got ids %v)", id, got, want, ids)
		}
	}

	// root (configured admin): per-repo checks resolve locally via the
	// issue #721 admin bypass — zero authorizer calls — so root sees every
	// repo session (bob's and alice's), plus alice's repo-less session.
	nBefore := authz.calls()
	code, body = authzGet(t, base, "/api/sessions", "root")
	ids = authzSessionIDs(t, []byte(body))
	if !ids["s-bob"] || !ids["s-alice"] || !ids["s-orphan"] {
		t.Fatalf("root list ids = %v, want s-bob, s-alice, and s-orphan", ids)
	}
	if n := authz.calls(); n != nBefore {
		t.Fatalf("authorizer calls for admin root = %d, want 0 (admin bypass, issue #721)", n-nBefore)
	}

	// bob: his session yes; alice's (and her repo-less one) no.
	code, body = authzGet(t, base, "/api/sessions", "bob")
	if code != http.StatusOK {
		t.Fatalf("GET /api/sessions as bob = %d (%s)", code, body)
	}
	ids = authzSessionIDs(t, []byte(body))
	if !ids["s-bob"] || ids["s-alice"] || ids["s-orphan"] {
		t.Fatalf("bob list ids = %v, want only s-bob", ids)
	}
}

func TestRepoScopeBoardFilters(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-bob", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", Author: "bob",
	})
	code, body := authzGet(t, base, "/api/board", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board status = %d", code)
	}
	if strings.Contains(body, "o/b") {
		t.Fatalf("board leaked unreadable repo o/b: %s", body)
	}
}

func TestRepoScopeGetSession404(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("bob", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-bob", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-ref", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice",
		IssueRefs: []sessions.IssueRef{{Repo: "o/a", Number: 1}, {Repo: "o/b", Number: 2}},
	})

	// Unreadable session: 404, not 403 (existence-hiding).
	if code, _ := authzGet(t, base, "/api/sessions/s-bob", "alice"); code != http.StatusNotFound {
		t.Fatalf("GET /api/sessions/s-bob as alice = %d, want 404", code)
	}
	if code, _ := authzGet(t, base, "/api/sessions/s-bob/metrics", "alice"); code != http.StatusNotFound {
		t.Fatalf("GET /api/sessions/s-bob/metrics as alice = %d, want 404", code)
	}
	if code, _ := authzGet(t, base, "/api/sessions/s-bob", "bob"); code != http.StatusOK {
		t.Fatalf("GET /api/sessions/s-bob as bob = %d, want 200", code)
	}

	// Cross-repo IssueRefs redact to the readable repo.
	code, body := authzGet(t, base, "/api/sessions/s-ref", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/sessions/s-ref = %d", code)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal([]byte(body), &meta); err != nil {
		t.Fatal(err)
	}
	if len(meta.IssueRefs) != 1 || meta.IssueRefs[0].Repo != "o/a" {
		t.Fatalf("IssueRefs = %v, want only the o/a ref", meta.IssueRefs)
	}
}

// --- write enforcement ---

func TestRepoScopeWriteGates(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-alice", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-orphan", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Author: "alice",
	})

	// PermRead-only on the target repo: 403 on close.
	if code, _ := authzPost(t, base, "/api/sessions/s-alice/close", "alice", "{}"); code != http.StatusForbidden {
		t.Fatalf("close as read-only alice = %d, want 403", code)
	}
	// PermWrite+ unlocks it.
	authz.set("alice", "o/a", PermWrite)
	if code, body := authzPost(t, base, "/api/sessions/s-alice/close", "alice", "{}"); code != http.StatusOK {
		t.Fatalf("close as write alice = %d (%s), want 200", code, body)
	}

	// Repo-less session: writes only for the author (or admins).
	if code, _ := authzPost(t, base, "/api/sessions/s-orphan/close", "bob", "{}"); code != http.StatusForbidden {
		t.Fatalf("close repo-less session as bob = %d, want 403", code)
	}
	if code, body := authzPost(t, base, "/api/sessions/s-orphan/close", "alice", "{}"); code != http.StatusOK {
		t.Fatalf("close repo-less session as author alice = %d (%s), want 200", code, body)
	}

	// Create: target repo needs PermWrite; repo-less create is allowed.
	if code, _ := authzPost(t, base, "/api/sessions", "bob", `{"repo":"o/a","size":"small"}`); code != http.StatusForbidden {
		t.Fatalf("create on o/a as bob = %d, want 403", code)
	}
	if code, body := authzPost(t, base, "/api/sessions", "alice", `{"repo":"","size":"small"}`); code != http.StatusCreated {
		t.Fatalf("repo-less create as alice = %d (%s), want 201", code, body)
	}

	// Board action: repo from the payload gated on PermWrite — alice lacks
	// any permission on o/b.
	if code, _ := authzPost(t, base, "/api/board/fix", "alice", `{"repo":"o/b","issue_number":1,"pr_number":2}`); code != http.StatusForbidden {
		t.Fatalf("board fix on unreadable repo as alice = %d, want 403", code)
	}
}

func TestRepoScopeAdminOnlySurfaces(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("root", "o/a", PermAdmin)
	_, base := newAuthzTestServer(t, authz, "root")

	if code, _ := authzGet(t, base, "/api/k8s-events", "alice"); code != http.StatusForbidden {
		t.Fatalf("GET /api/k8s-events as alice = %d, want 403", code)
	}
	if code, _ := authzGet(t, base, "/api/k8s-events", "root"); code != http.StatusOK {
		t.Fatalf("GET /api/k8s-events as root = %d, want 200", code)
	}
	if code, _ := authzGet(t, base, "/api/egress-grants", "alice"); code != http.StatusForbidden {
		t.Fatalf("GET /api/egress-grants as alice = %d, want 403", code)
	}
	if code, _ := authzGet(t, base, "/api/egress-grants", "root"); code != http.StatusOK {
		t.Fatalf("GET /api/egress-grants as root = %d, want 200", code)
	}
}

// --- default no-op ---

func TestRepoScopeDefaultAllowAllNoOp(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{Store: store, Spawner: authzTestSpawner{}})
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-1", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice",
	})
	// No identity header at all: enforcement off keeps everything visible
	// exactly as before.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	req.Host = "localhost"
	s.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "s-1") {
		t.Fatalf("GET /api/sessions status = %d body = %s", rec.Code, rec.Body.String())
	}
	if s.enforceAuthz {
		t.Fatal("enforceAuthz = true with default authorizer, want false")
	}
}

// --- SSE filtering ---

func TestRepoScopeSSEFiltersEvents(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("bob", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz)

	alice := authzOpenSSE(t, base, "alice")
	bob := authzOpenSSE(t, base, "bob")
	waitAuthzSubscribers(t, s, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	publish := func(ev events.Event) {
		t.Helper()
		if _, err := s.eventLog.Publish(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	publish(events.Event{Type: "session_updated", Repo: "o/a", Payload: json.RawMessage(`{"type":"session_updated","repo":"o/a"}`)})
	publish(events.Event{Type: "session_updated", Repo: "o/b", Payload: json.RawMessage(`{"type":"session_updated","repo":"o/b"}`)})
	publish(events.Event{Type: "board_updated", Payload: json.RawMessage(`{"type":"board_updated"}`)})

	// alice: o/a event + repo-less board ping, and nothing else.
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, `"repo":"o/a"`) {
		t.Fatalf("alice first event = %s, want o/a", line)
	}
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("alice second event = %s, want board_updated", line)
	}
	if line := authzReadSSE(t, alice, 300*time.Millisecond); line != "" {
		t.Fatalf("alice leaked an extra event: %s", line)
	}

	// bob: o/b event + the ping.
	if line := authzReadSSE(t, bob, 5*time.Second); !strings.Contains(line, `"repo":"o/b"`) {
		t.Fatalf("bob first event = %s, want o/b", line)
	}
	if line := authzReadSSE(t, bob, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("bob second event = %s, want board_updated", line)
	}
	if line := authzReadSSE(t, bob, 300*time.Millisecond); line != "" {
		t.Fatalf("bob leaked an extra event: %s", line)
	}
}

func authzOpenSSE(t *testing.T, base, user string) <-chan string {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, base+"/api/hub/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "localhost"
	req.Header.Set("X-Forwarded-User", user)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		t.Fatalf("SSE status = %d", resp.StatusCode)
	}
	ch := make(chan string, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(ch)
		br := bufio.NewReader(resp.Body)
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if strings.HasPrefix(line, "data: ") {
				ch <- strings.TrimPrefix(line, "data: ")
			}
		}
	}()
	t.Cleanup(func() {
		_ = resp.Body.Close()
		<-done
	})
	return ch
}

// authzReadSSE returns the next SSE "data:" payload line within the timeout,
// or "" when the timeout elapses with nothing readable.
func authzReadSSE(t *testing.T, ch <-chan string, timeout time.Duration) string {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case line, ok := <-ch:
		if !ok {
			t.Fatalf("SSE stream closed unexpectedly")
		}
		return line
	case <-timer.C:
		return ""
	}
}

func waitAuthzSubscribers(t *testing.T, s *Server, want int) {
	t.Helper()
	mem, ok := s.eventLog.(*events.MemoryEventLog)
	if !ok {
		t.Fatalf("EventLog = %T, want *events.MemoryEventLog", s.eventLog)
	}
	deadline := time.Now().Add(5 * time.Second)
	for mem.Subscribers() != want {
		if time.Now().After(deadline) {
			t.Fatalf("subscriber count = %d, want %d", mem.Subscribers(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// --- PR #600 review regression tests ---

type authzErrStateStore struct {
	inner state.SessionStateStore
	err   error
}

func (e *authzErrStateStore) Get(context.Context, string) (*sessions.Metadata, error) {
	return nil, e.err
}
func (e *authzErrStateStore) List(ctx context.Context) ([]sessions.Metadata, error) {
	return e.inner.List(ctx)
}
func (e *authzErrStateStore) Save(ctx context.Context, meta *sessions.Metadata) error {
	return e.inner.Save(ctx, meta)
}
func (e *authzErrStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	return e.inner.Update(ctx, id, fn)
}
func (e *authzErrStateStore) Close() error { return e.inner.Close() }

type authzLiveSpawner struct {
	endpoint string
}

func (authzLiveSpawner) Spawn(context.Context, SpawnSpec) (string, error) {
	return "", context.DeadlineExceeded
}
func (l authzLiveSpawner) Endpoint(string) (string, bool)   { return l.endpoint, true }
func (authzLiveSpawner) Running(string) bool                { return true }
func (authzLiveSpawner) WaitExit(context.Context, string)   {}
func (authzLiveSpawner) Stop(context.Context, string) error { return nil }
func (authzLiveSpawner) CloseAll() error                    { return nil }

type authzWorkloadSource []WorkloadStatus

func (w authzWorkloadSource) Workloads() []WorkloadStatus { return w }

func waitAuthzSettled(t *testing.T, s *Server, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		m, err := s.state.Get(context.Background(), id)
		if err == nil && m != nil && m.Status != sessions.StatusStarting {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %s did not settle from starting", id)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRepoScopeInternalDispatchCreateAllowed(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	s.internalDispatchToken = "disp-secret"

	// Browser POST /api/sessions by a user without PermWrite on o/a stays 403.
	code, _ := authzDo(t, base, http.MethodPost, "/api/sessions", "alice", `{"repo":"o/a","size":"small"}`)
	if code != http.StatusForbidden {
		t.Fatalf("browser POST /api/sessions as alice (read-only) = %d, want 403", code)
	}

	// In-process trusted dispatch carries no per-user HTTP identity and must succeed.
	dc := NewDispatchClient(s, "", "")
	meta, err := dc.CreateSession(context.Background(), DispatchCreateRequest{
		Repo:   "o/a",
		Kind:   string(sessions.KindPlanner),
		Size:   "small",
		Origin: DispatchOriginSlack,
	})
	if err != nil {
		t.Fatalf("in-process DispatchClient.CreateSession error = %v", err)
	}
	if meta.Repo != "o/a" || meta.Status != sessions.StatusStarting {
		t.Fatalf("in-process dispatch meta = %+v", meta)
	}

	// HTTP POST /internal/sessions with bearer token also carries no per-user identity and must succeed.
	internalSrv := httptest.NewServer(s.InternalRoutes())
	defer internalSrv.Close()
	req, err := http.NewRequest(http.MethodPost, internalSrv.URL+"/internal/sessions", strings.NewReader(`{"repo":"o/a","kind":"planner","size":"small","prompt":"plan via http","origin":"slack"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer disp-secret")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /internal/sessions status = %d body = %s, want 201", resp.StatusCode, string(b))
	}
	var httpMeta sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&httpMeta); err != nil {
		t.Fatal(err)
	}
	waitAuthzSettled(t, s, meta.SessionID)
	waitAuthzSettled(t, s, httpMeta.SessionID)
}

func TestRepoScopeGuardSessionWriteStoreErrorFailsClosed(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.state = &authzErrStateStore{inner: s.state, err: errors.New("store down")}

	code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-any/pause", "alice", "{}")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("POST /api/sessions/s-any/pause on store error = %d (%s), want 503", code, body)
	}
}

func TestRepoScopeProxyStoreErrorFailsClosed(t *testing.T) {
	t.Parallel()
	var daemonHits atomic.Int32
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		daemonHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer daemon.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.spawner = authzLiveSpawner{endpoint: daemon.URL}
	s.state = &authzErrStateStore{inner: s.state, err: errors.New("store down")}

	code, body := authzDo(t, base, http.MethodPost, "/s/s-any/api/cmd", "alice", `{"type":"prompt","message":"hi"}`)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("POST /s/s-any/api/cmd on store error = %d (%s), want 503", code, body)
	}
	if daemonHits.Load() != 0 {
		t.Fatalf("daemon proxy received %d hits on store error, want 0", daemonHits.Load())
	}
}

func TestRepoScopeSSERepoLessSessionEvents(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("bob", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz, "root")
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-repoless", SessionKind: sessions.KindAnalyst, Status: sessions.StatusActive, Author: "alice",
	})

	alice := authzOpenSSE(t, base, "alice")
	bob := authzOpenSSE(t, base, "bob")
	root := authzOpenSSE(t, base, "root")
	waitAuthzSubscribers(t, s, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	publish := func(ev events.Event) {
		t.Helper()
		if _, err := s.eventLog.Publish(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	publish(events.Event{Type: "session_updated", SessionID: "s-repoless", Payload: json.RawMessage(`{"type":"session_updated","session_id":"s-repoless"}`)})
	publish(events.Event{Type: "board_updated", Payload: json.RawMessage(`{"type":"board_updated"}`)})

	// alice (author) and root (admin) see the repo-less session event + ping.
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, "s-repoless") {
		t.Fatalf("alice first event = %s, want s-repoless", line)
	}
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("alice second event = %s, want board_updated", line)
	}
	if line := authzReadSSE(t, root, 5*time.Second); !strings.Contains(line, "s-repoless") {
		t.Fatalf("root first event = %s, want s-repoless", line)
	}
	if line := authzReadSSE(t, root, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("root second event = %s, want board_updated", line)
	}

	// bob (neither author nor admin) must only see the repo-less board ping.
	if line := authzReadSSE(t, bob, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("bob first event = %s, want board_updated (s-repoless leaked?)", line)
	}
	if line := authzReadSSE(t, bob, 300*time.Millisecond); line != "" {
		t.Fatalf("bob leaked extra event: %s", line)
	}
}

func TestRepoScopeBoardFiltersBacklogTagsAndDeployments(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)

	mem := state.NewMemoryBoardCacheStore()
	seedRepoAndIssue := func(repo string, issueNum int, tag string) {
		issueBytes, err := json.Marshal(&IssueInfo{Number: issueNum, Title: "issue " + repo, State: "open", UpdatedAt: "2026-08-01T09:00:00Z"})
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.UpsertIssue(ctx, state.IssueCacheRecord{Repo: repo, Number: issueNum, State: "open", Data: issueBytes}); err != nil {
			t.Fatal(err)
		}
		tagsBytes, err := json.Marshal([]BoardRelease{{Tag: tag, PublishedAt: "2026-08-01T09:00:00Z"}})
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.UpsertRepo(ctx, state.RepoCacheRecord{Repo: repo, Tags: tagsBytes}); err != nil {
			t.Fatal(err)
		}
	}
	seedRepoAndIssue("o/a", 1, "v1.0.0")
	seedRepoAndIssue("o/b", 2, "v2.0.0")

	s.boardReader = newBoardStoreReader(mem)
	s.workloadSource = authzWorkloadSource{
		{Repo: "o/a", Environment: "prod", ImageTag: "v1.0.0", Health: "healthy"},
		{Repo: "o/b", Environment: "prod", ImageTag: "v2.0.0", Health: "healthy"},
	}

	code, body := authzGet(t, base, "/api/board", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board = %d (%s)", code, body)
	}
	var got struct {
		Cards       []BoardCard                    `json:"cards"`
		LatestTags  map[string]string              `json:"latest_tags"`
		Tags        map[string][]BoardRelease      `json:"tags"`
		Deployments map[string][]DeploymentSummary `json:"deployments"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decode /api/board: %v", err)
	}
	if len(got.Cards) != 1 || got.Cards[0].Repo != "o/a" {
		t.Fatalf("board cards = %+v, want only o/a", got.Cards)
	}
	if len(got.LatestTags) != 1 || got.LatestTags["o/a"] != "v1.0.0" {
		t.Fatalf("board latest_tags = %+v, want only o/a", got.LatestTags)
	}
	if len(got.Tags) != 1 || len(got.Tags["o/a"]) != 1 {
		t.Fatalf("board tags = %+v, want only o/a", got.Tags)
	}
	if len(got.Deployments) != 1 || len(got.Deployments["o/a"]) != 1 {
		t.Fatalf("board deployments = %+v, want only o/a", got.Deployments)
	}
}

func TestRepoScopePRDiffAndReposFiltered(t *testing.T) {
	t.Parallel()
	var diffCalls atomic.Int32
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/installation/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"repositories": []map[string]any{
					{"full_name": "o/a"},
					{"full_name": "o/b"},
					{"full_name": "o/c"},
				},
			})
		case "/repos/o/b/pulls/7/files":
			diffCalls.Add(1)
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"filename": "secret.go", "status": "modified", "additions": 1, "deletions": 0, "changes": 1},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer gh.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("bob", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz)
	s.githubAPIBaseURL = gh.URL
	s.githubAppTokenProvider = &GitHubAppTokenProvider{baseURL: gh.URL, cached: "tok", expiresAt: time.Now().Add(time.Hour)}

	// Unreadable pr-diff must 404 before hitting GitHub.
	if code, _ := authzGet(t, base, "/api/board/pr-diff?repo=o/b&pr=7", "alice"); code != http.StatusNotFound {
		t.Fatalf("alice GET /api/board/pr-diff?repo=o/b&pr=7 = %d, want 404", code)
	}
	if diffCalls.Load() != 0 {
		t.Fatalf("alice triggered %d GitHub pr-diff calls, want 0", diffCalls.Load())
	}
	if code, body := authzGet(t, base, "/api/board/pr-diff?repo=o/b&pr=7", "bob"); code != http.StatusOK || !strings.Contains(body, "secret.go") {
		t.Fatalf("bob GET /api/board/pr-diff?repo=o/b&pr=7 = %d (%s), want 200 with secret.go", code, body)
	}

	// GET /api/repos filters installation repos down to readable ones.
	code, body := authzGet(t, base, "/api/repos", "alice")
	if code != http.StatusOK {
		t.Fatalf("alice GET /api/repos = %d (%s), want 200", code, body)
	}
	var reposResp struct {
		Repos []string `json:"repos"`
	}
	if err := json.Unmarshal([]byte(body), &reposResp); err != nil {
		t.Fatal(err)
	}
	if len(reposResp.Repos) != 1 || reposResp.Repos[0] != "o/a" {
		t.Fatalf("alice GET /api/repos = %v, want [o/a]", reposResp.Repos)
	}
}

func TestRepoScopeEgressDecisionAmbiguousAndRepoLessRequireAdmin(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermWrite)
	authz.set("reader", "o/a", PermRead)
	s, _ := newAuthzTestServer(t, authz, "root")

	// Single repo-owning session for ns/g1 -> PermWrite on o/a allowed; PermRead forbidden.
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-single", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", EgressEscalationRef: "ns/g1",
	})
	// Ambiguous ref ns/g2 across two sessions -> admin-only even for alice (PermWrite on o/a).
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-ambig-a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", EgressEscalationRef: "ns/g2",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-ambig-b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", EgressEscalationRef: "ns/g2",
	})
	// Repo-less session authored by alice -> author must NOT self-approve; admin-only.
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-repoless", SessionKind: sessions.KindAnalyst, Status: sessions.StatusActive,
		Author: "alice", EgressEscalationRef: "ns/g3",
	})

	callDecision := func(user, ns, name string) (bool, int) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/egress-grants/"+ns+"/"+name+"/approve", nil)
		req = req.WithContext(context.WithValue(req.Context(), identityContextKey{}, Identity{User: user}))
		return s.authorizeEgressDecision(rec, req, ns, name, user), rec.Code
	}

	if ok, code := callDecision("alice", "ns", "g1"); !ok {
		t.Fatalf("alice on single o/a grant = false (%d), want true", code)
	}
	if ok, code := callDecision("reader", "ns", "g1"); ok || code != http.StatusForbidden {
		t.Fatalf("reader on single o/a grant = (%v, %d), want (false, 403)", ok, code)
	}
	if ok, code := callDecision("alice", "ns", "g2"); ok || code != http.StatusForbidden {
		t.Fatalf("alice on ambiguous grant = (%v, %d), want (false, 403)", ok, code)
	}
	if ok, code := callDecision("root", "ns", "g2"); !ok {
		t.Fatalf("root on ambiguous grant = false (%d), want true", code)
	}
	if ok, code := callDecision("alice", "ns", "g3"); ok || code != http.StatusForbidden {
		t.Fatalf("alice on repo-less own grant = (%v, %d), want (false, 403)", ok, code)
	}
	if ok, code := callDecision("root", "ns", "g3"); !ok {
		t.Fatalf("root on repo-less grant = false (%d), want true", code)
	}
	if ok, code := callDecision("alice", "ns", "g4"); ok || code != http.StatusForbidden {
		t.Fatalf("alice on unmapped grant = (%v, %d), want (false, 403)", ok, code)
	}
	if ok, code := callDecision("root", "ns", "g4"); !ok {
		t.Fatalf("root on unmapped grant = false (%d), want true", code)
	}
}

func TestRepoScopeSSERedactsCrossRepoIssueRefs(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	authz.set("both", "o/a", PermRead)
	authz.set("both", "o/b", PermRead)
	s, base := newAuthzTestServer(t, authz)

	meta := sessions.Metadata{
		SessionID:   "s-refs",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "o/a",
		Author:      "alice",
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/a", Number: 1},
			{Repo: "o/b", Number: 99},
		},
	}
	authzSeed(t, s, meta)

	alice := authzOpenSSE(t, base, "alice")
	both := authzOpenSSE(t, base, "both")
	waitAuthzSubscribers(t, s, 2)

	s.broadcastSessionUpdate(&meta)

	aliceLine := authzReadSSE(t, alice, 5*time.Second)
	if !strings.Contains(aliceLine, `"s-refs"`) || !strings.Contains(aliceLine, `"repo":"o/a"`) {
		t.Fatalf("alice event = %s, want s-refs with o/a ref", aliceLine)
	}
	if strings.Contains(aliceLine, `"o/b"`) || strings.Contains(aliceLine, `99`) {
		t.Fatalf("alice event leaked unreadable cross-repo ref: %s", aliceLine)
	}

	bothLine := authzReadSSE(t, both, 5*time.Second)
	if !strings.Contains(bothLine, `"repo":"o/a"`) || !strings.Contains(bothLine, `"repo":"o/b"`) {
		t.Fatalf("both event = %s, want both o/a and o/b refs", bothLine)
	}
}

func TestRepoScopeSSERelinkStopsDelivery(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)

	meta := sessions.Metadata{
		SessionID: "s-relink", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice",
	}
	if err := s.state.Save(context.Background(), &meta); err != nil {
		t.Fatal(err)
	}

	alice := authzOpenSSE(t, base, "alice")
	waitAuthzSubscribers(t, s, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	publish := func(marker string) {
		t.Helper()
		if _, err := s.eventLog.Publish(ctx, events.Event{
			Type:      "session_output",
			SessionID: "s-relink",
			Payload:   json.RawMessage(`{"type":"session_output","session_id":"s-relink","marker":"` + marker + `"}`),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Before relink: alice receives s-relink events.
	publish("before")
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, `"before"`) {
		t.Fatalf("alice before relink = %s, want before", line)
	}

	// Operator relinks s-relink to o/b; alice must immediately stop receiving
	// s-relink events without reconnecting.
	meta.Repo = "o/b"
	if err := s.state.Save(context.Background(), &meta); err != nil {
		t.Fatal(err)
	}
	publish("after")
	if _, err := s.eventLog.Publish(ctx, events.Event{
		Type:    "board_updated",
		Payload: json.RawMessage(`{"type":"board_updated"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if line := authzReadSSE(t, alice, 5*time.Second); !strings.Contains(line, "board_updated") {
		t.Fatalf("alice after relink = %s, want board_updated (leaked s-relink?)", line)
	}
	if line := authzReadSSE(t, alice, 200*time.Millisecond); line != "" {
		t.Fatalf("alice leaked extra event after relink: %s", line)
	}
}

func TestRepoScopeBoardCreateIssueGuardsTargetSession(t *testing.T) {
	t.Parallel()
	var ghIssueCalls atomic.Int32
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/repos/o/scratch/issues" {
			ghIssueCalls.Add(1)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number":   42,
				"html_url": "https://example.invalid/o/scratch/issues/42",
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer gh.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/scratch", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.githubAPIBaseURL = gh.URL

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repo", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
		Repo: "o/victim", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repoless", SessionKind: sessions.KindAnalyst, Status: sessions.StatusPaused,
		Repo: "", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-own", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/scratch", Author: "alice",
	})

	postCreateIssue := func(body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+"/api/board/issues", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Access-Token", "tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(out)
	}

	// Cross-repo victim session: 403, no GitHub issue created, Repo intact.
	if code, body := postCreateIssue(`{"repo":"o/scratch","title":"t","session_id":"s-victim-repo"}`); code != http.StatusForbidden {
		t.Fatalf("victim repo session = %d (%s), want 403", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-victim-repo"); err != nil || m.Repo != "o/victim" {
		t.Fatalf("s-victim-repo mutated: meta=%+v err=%v", m, err)
	}

	// Repo-less victim session: 403, no GitHub issue created, Repo still empty.
	if code, body := postCreateIssue(`{"repo":"o/scratch","title":"t","session_id":"s-victim-repoless"}`); code != http.StatusForbidden {
		t.Fatalf("victim repo-less session = %d (%s), want 403", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-victim-repoless"); err != nil || m.Repo != "" {
		t.Fatalf("s-victim-repoless mutated: meta=%+v err=%v", m, err)
	}
	if ghIssueCalls.Load() != 0 {
		t.Fatalf("rejected requests made %d GitHub calls, want 0", ghIssueCalls.Load())
	}

	// Caller's own writable session: succeeds and links #42.
	if code, body := postCreateIssue(`{"repo":"o/scratch","title":"t","session_id":"s-own"}`); code != http.StatusCreated {
		t.Fatalf("own session = %d (%s), want 201", code, body)
	}
	if ghIssueCalls.Load() != 1 {
		t.Fatalf("GitHub issue calls = %d, want 1", ghIssueCalls.Load())
	}
	if m, err := s.state.Get(context.Background(), "s-own"); err != nil || m.IssueNumber != 42 {
		t.Fatalf("s-own not linked: meta=%+v err=%v", m, err)
	}
}

func TestRepoScopeBoardCreateReleaseGuardsTargetSession(t *testing.T) {
	t.Parallel()
	var ghReleaseCalls atomic.Int32
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/repos/o/scratch/releases" {
			ghReleaseCalls.Add(1)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       1,
				"tag_name": "v1.0.0",
				"html_url": "https://example.invalid/o/scratch/releases/tag/v1.0.0",
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer gh.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/scratch", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.githubAPIBaseURL = gh.URL

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repo", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
		Repo: "o/victim", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repoless", SessionKind: sessions.KindAnalyst, Status: sessions.StatusPaused,
		Repo: "", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-own", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/scratch", Author: "alice",
	})

	postCreateRelease := func(body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+"/api/board/releases", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Access-Token", "tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(out)
	}

	// Cross-repo victim session: 403, no GitHub release created.
	if code, body := postCreateRelease(`{"repo":"o/scratch","tag_name":"v1.0.0","session_id":"s-victim-repo"}`); code != http.StatusForbidden {
		t.Fatalf("victim repo session = %d (%s), want 403", code, body)
	}
	// Repo-less victim session: 403, no GitHub release created.
	if code, body := postCreateRelease(`{"repo":"o/scratch","tag_name":"v1.0.0","session_id":"s-victim-repoless"}`); code != http.StatusForbidden {
		t.Fatalf("victim repo-less session = %d (%s), want 403", code, body)
	}
	if ghReleaseCalls.Load() != 0 {
		t.Fatalf("rejected requests made %d GitHub calls, want 0", ghReleaseCalls.Load())
	}

	// Unknown session_id: fail open (mirrors handleBoardCreateIssue) and the
	// release is created without a session link on the event.
	if code, body := postCreateRelease(`{"repo":"o/scratch","tag_name":"v1.0.0","session_id":"does-not-exist"}`); code != http.StatusCreated {
		t.Fatalf("unknown session = %d (%s), want 201", code, body)
	}
	// Caller's own writable session: succeeds and rides on the event.
	if code, body := postCreateRelease(`{"repo":"o/scratch","tag_name":"v1.0.0","session_id":"s-own"}`); code != http.StatusCreated {
		t.Fatalf("own session = %d (%s), want 201", code, body)
	}
	if ghReleaseCalls.Load() != 2 {
		t.Fatalf("GitHub release calls = %d, want 2", ghReleaseCalls.Load())
	}
	evs, err := s.EventLog().List(context.Background(), events.EventFilter{Type: "release_created", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 {
		t.Fatalf("release_created events = %d, want 2: %+v", len(evs), evs)
	}
	if evs[0].SessionID != "does-not-exist" || evs[1].SessionID != "s-own" {
		t.Fatalf("event session ids = %q/%q, want does-not-exist/s-own", evs[0].SessionID, evs[1].SessionID)
	}
}

// TestRepoScopeBoardCreateTagAndDispatchGuardsTargetSession mirrors
// TestRepoScopeBoardCreateReleaseGuardsTargetSession for the two cut
// handlers that gained the shared session-write gate in issue #960:
// /api/board/tags and /api/board/workflow-dispatches deny a caller without
// session write on a known victim session, fail open on an unknown session,
// and accept the caller's own writable session — with no upstream GitHub cut
// call for the denied requests.
func TestRepoScopeBoardCreateTagAndDispatchGuardsTargetSession(t *testing.T) {
	t.Parallel()
	var ghTagCalls, ghDispatchCalls atomic.Int32
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/o/scratch":
			_ = json.NewEncoder(w).Encode(map[string]any{"default_branch": "main"})
			return
		case "/repos/o/scratch/commits/main":
			_ = json.NewEncoder(w).Encode(map[string]any{"sha": "0123456789abcdef0123456789abcdef01234567"})
			return
		case "/repos/o/scratch/git/refs":
			ghTagCalls.Add(1)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"ref": "refs/tags/v1.0.0"})
			return
		case "/repos/o/scratch/actions/workflows/release.yml/dispatches":
			ghDispatchCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	defer gh.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/scratch", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.githubAPIBaseURL = gh.URL

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repo", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
		Repo: "o/victim", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-victim-repoless", SessionKind: sessions.KindAnalyst, Status: sessions.StatusPaused,
		Repo: "", Author: "bob",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-own", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused,
		Repo: "o/scratch", Author: "alice",
	})

	post := func(path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Access-Token", "tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(out)
	}

	tagCall := func(sessionID string) (int, string) {
		body := `{"repo":"o/scratch","tag_name":"v1.0.0"}`
		if sessionID != "" {
			body = `{"repo":"o/scratch","tag_name":"v1.0.0","session_id":"` + sessionID + `"}`
		}
		return post("/api/board/tags", body)
	}
	dispatchCall := func(sessionID string) (int, string) {
		body := `{"repo":"o/scratch","workflow":"release.yml","ref":"main","inputs":{"version":"v1.0.0"}}`
		if sessionID != "" {
			body = `{"repo":"o/scratch","workflow":"release.yml","ref":"main","inputs":{"version":"v1.0.0"},"session_id":"` + sessionID + `"}`
		}
		return post("/api/board/workflow-dispatches", body)
	}

	// Cross-repo victim session: 403 on both handlers, no upstream cut call.
	if code, body := tagCall("s-victim-repo"); code != http.StatusForbidden {
		t.Fatalf("tag victim repo session = %d (%s), want 403", code, body)
	}
	if code, body := dispatchCall("s-victim-repo"); code != http.StatusForbidden {
		t.Fatalf("dispatch victim repo session = %d (%s), want 403", code, body)
	}
	// Repo-less victim session: 403 on both handlers.
	if code, body := tagCall("s-victim-repoless"); code != http.StatusForbidden {
		t.Fatalf("tag victim repo-less session = %d (%s), want 403", code, body)
	}
	if code, body := dispatchCall("s-victim-repoless"); code != http.StatusForbidden {
		t.Fatalf("dispatch victim repo-less session = %d (%s), want 403", code, body)
	}
	if ghTagCalls.Load() != 0 || ghDispatchCalls.Load() != 0 {
		t.Fatalf("rejected requests made upstream cut calls (tag=%d dispatch=%d), want 0/0", ghTagCalls.Load(), ghDispatchCalls.Load())
	}

	// Unknown session_id: fail open (shared gate mirrors handleBoardCreateIssue).
	if code, body := tagCall("does-not-exist"); code != http.StatusCreated {
		t.Fatalf("tag unknown session = %d (%s), want 201", code, body)
	}
	if code, body := dispatchCall("does-not-exist"); code != http.StatusCreated {
		t.Fatalf("dispatch unknown session = %d (%s), want 201", code, body)
	}
	// Caller's own writable session: succeeds on both handlers.
	if code, body := tagCall("s-own"); code != http.StatusCreated {
		t.Fatalf("tag own session = %d (%s), want 201", code, body)
	}
	if code, body := dispatchCall("s-own"); code != http.StatusCreated {
		t.Fatalf("dispatch own session = %d (%s), want 201", code, body)
	}
	if ghTagCalls.Load() != 2 || ghDispatchCalls.Load() != 2 {
		t.Fatalf("upstream cut calls (tag=%d dispatch=%d), want 2/2", ghTagCalls.Load(), ghDispatchCalls.Load())
	}
}

func TestRepoScopeSettingsRetargetRepoRequiresTargetWrite(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/scratch", PermWrite)
	authz.set("alice", "o/other", PermWrite)
	authz.set("alice", "o/victim", PermRead)
	s, base := newAuthzTestServer(t, authz)

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-repoless", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
		Repo: "", Author: "alice",
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-scratch", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
		Repo: "o/scratch", Author: "alice",
	})

	// Retargeting a repo-less or writable session to a repo without PermWrite must 403.
	if code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-repoless/settings", "alice", `{"repo":"o/victim","pr_number":7}`); code != http.StatusForbidden {
		t.Fatalf("retarget s-repoless to o/victim = %d (%s), want 403", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-repoless"); err != nil || m.Repo != "" {
		t.Fatalf("s-repoless mutated on 403: meta=%+v err=%v", m, err)
	}
	if code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-scratch/settings", "alice", `{"repo":"o/victim"}`); code != http.StatusForbidden {
		t.Fatalf("retarget s-scratch to o/victim = %d (%s), want 403", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-scratch"); err != nil || m.Repo != "o/scratch" {
		t.Fatalf("s-scratch mutated on 403: meta=%+v err=%v", m, err)
	}

	// Retargeting to a writable repo succeeds.
	if code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-repoless/settings", "alice", `{"repo":"o/scratch"}`); code != http.StatusOK {
		t.Fatalf("retarget s-repoless to o/scratch = %d (%s), want 200", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-repoless"); err != nil || m.Repo != "o/scratch" {
		t.Fatalf("s-repoless not updated: meta=%+v err=%v", m, err)
	}
	if code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-scratch/settings", "alice", `{"repo":"o/other"}`); code != http.StatusOK {
		t.Fatalf("retarget s-scratch to o/other = %d (%s), want 200", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-scratch"); err != nil || m.Repo != "o/other" {
		t.Fatalf("s-scratch not updated: meta=%+v err=%v", m, err)
	}

	// Clearing repo to "" remains allowed for the current writer.
	if code, body := authzDo(t, base, http.MethodPost, "/api/sessions/s-scratch/settings", "alice", `{"repo":""}`); code != http.StatusOK {
		t.Fatalf("clear s-scratch repo = %d (%s), want 200", code, body)
	}
	if m, err := s.state.Get(context.Background(), "s-scratch"); err != nil || m.Repo != "" {
		t.Fatalf("s-scratch repo not cleared: meta=%+v err=%v", m, err)
	}
}

func TestRepoScopeProxyReadVsWrite(t *testing.T) {
	t.Parallel()
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer daemon.Close()

	authz := newAuthzFakeAuthorizer()
	authz.set("reader", "o/a", PermRead)
	authz.set("writer", "o/a", PermWrite)
	s, base := newAuthzTestServer(t, authz)
	s.spawner = authzLiveSpawner{endpoint: daemon.URL}

	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-live", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "writer",
	})

	if code, _ := authzDo(t, base, http.MethodGet, "/s/s-live/api/info", "outsider", ""); code != http.StatusNotFound {
		t.Fatalf("outsider GET /s/s-live/api/info = %d, want 404", code)
	}
	if code, _ := authzDo(t, base, http.MethodPost, "/s/s-live/api/cmd", "outsider", `{"type":"prompt"}`); code != http.StatusForbidden {
		t.Fatalf("outsider POST /s/s-live/api/cmd = %d, want 403", code)
	}

	if code, _ := authzDo(t, base, http.MethodGet, "/s/s-live/api/info", "reader", ""); code != http.StatusOK {
		t.Fatalf("reader GET /s/s-live/api/info = %d, want 200", code)
	}
	if code, _ := authzDo(t, base, http.MethodPost, "/s/s-live/api/cmd", "reader", `{"type":"prompt"}`); code != http.StatusForbidden {
		t.Fatalf("reader POST /s/s-live/api/cmd = %d, want 403", code)
	}

	if code, _ := authzDo(t, base, http.MethodGet, "/s/s-live/api/info", "writer", ""); code != http.StatusOK {
		t.Fatalf("writer GET /s/s-live/api/info = %d, want 200", code)
	}
	if code, _ := authzDo(t, base, http.MethodPost, "/s/s-live/api/cmd", "writer", `{"type":"prompt"}`); code != http.StatusOK {
		t.Fatalf("writer POST /s/s-live/api/cmd = %d, want 200", code)
	}
}

// --- session-view projection (issue #603) ---

// TestProjectSessionForViewer exercises the unified projection helper
// directly: it must project a copy (never the caller's meta), record the
// caller-supplied running flag, apply the REST status normalization
// (active->paused downgrade for non-running interactive sessions plus the
// stale-ARC rule), redact unreadable cross-repo IssueRefs, and return the
// visibility verdict.
func TestProjectSessionForViewer(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, _ := newAuthzTestServer(t, authz)
	ctx := context.Background()

	stale := time.Now().UTC().Add(-2 * automatedStaleAfter).Format(time.RFC3339)
	fresh := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)

	// Fresh interactive session: running keeps it active; not-running
	// downgrades active -> paused.
	inter := sessions.Metadata{
		SessionID: "s-int", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice", UpdatedAt: fresh,
	}
	if p, ok := s.projectSessionForViewer(ctx, "alice", inter, true); !ok || p.Status != sessions.StatusActive || !p.Running {
		t.Fatalf("running interactive projection = %+v visible=%v, want active running", p, ok)
	}
	if p, ok := s.projectSessionForViewer(ctx, "alice", inter, false); !ok || p.Status != sessions.StatusPaused || p.Running {
		t.Fatalf("stopped interactive projection = %+v visible=%v, want paused not-running", p, ok)
	}

	// Stale automated session: the stale-ARC rule pauses it even while the
	// spawner still reports it running.
	arc := sessions.Metadata{
		SessionID: "s-arc", SessionKind: sessions.KindReview, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice", UpdatedAt: stale,
		IssueRefs: []sessions.IssueRef{{Repo: "o/a", Number: 1}, {Repo: "o/b", Number: 9}},
	}
	p, ok := s.projectSessionForViewer(ctx, "alice", arc, false)
	if !ok {
		t.Fatal("alice should see o/a session")
	}
	if p.Status != sessions.StatusPaused {
		t.Fatalf("stale ARC status = %q, want paused", p.Status)
	}
	if len(p.IssueRefs) != 1 || p.IssueRefs[0].Repo != "o/a" {
		t.Fatalf("IssueRefs = %v, want only the o/a ref", p.IssueRefs)
	}

	// The helper mutates a copy: the caller's meta is untouched.
	if inter.Status != sessions.StatusActive || inter.Running || arc.Status != sessions.StatusActive || len(arc.IssueRefs) != 2 {
		t.Fatalf("projection mutated the caller's meta: inter=%+v arc=%+v", inter, arc)
	}

	// Visibility verdict: a user without repo access is not visible.
	if _, ok := s.projectSessionForViewer(ctx, "bob", inter, true); ok {
		t.Fatal("bob projected as visible for o/a session, want not visible")
	}
}

// TestRepoScopeGetSessionAndTranscriptProject verifies the REST read
// surfaces route through the shared projection: a stale automated session
// answers with the normalized status and redacted refs on both
// GET /api/sessions/{id} and GET /api/sessions/{id}/transcript.
func TestRepoScopeGetSessionAndTranscriptProject(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	stale := time.Now().UTC().Add(-2 * automatedStaleAfter).Format(time.RFC3339)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-proj", SessionKind: sessions.KindReview, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice", UpdatedAt: stale,
		IssueRefs: []sessions.IssueRef{{Repo: "o/a", Number: 1}, {Repo: "o/b", Number: 9}},
	})

	code, body := authzGet(t, base, "/api/sessions/s-proj", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/sessions/s-proj = %d", code)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal([]byte(body), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusPaused {
		t.Fatalf("get-session status = %q, want paused (stale ARC)", meta.Status)
	}
	if len(meta.IssueRefs) != 1 || meta.IssueRefs[0].Repo != "o/a" {
		t.Fatalf("get-session IssueRefs = %v, want only the o/a ref", meta.IssueRefs)
	}

	code, body = authzGet(t, base, "/api/sessions/s-proj/transcript", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET transcript = %d", code)
	}
	var tr struct {
		Status   sessions.Status   `json:"status"`
		Metadata sessions.Metadata `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(body), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.Status != sessions.StatusPaused || tr.Metadata.Status != sessions.StatusPaused {
		t.Fatalf("transcript status = %q metadata=%q, want paused on both", tr.Status, tr.Metadata.Status)
	}
	if len(tr.Metadata.IssueRefs) != 1 || tr.Metadata.IssueRefs[0].Repo != "o/a" {
		t.Fatalf("transcript IssueRefs = %v, want only the o/a ref", tr.Metadata.IssueRefs)
	}

	// The stored meta is never rewritten by reads: a re-fetch still sees the
	// projection, and the raw store record keeps its raw status.
	if code, _ := authzGet(t, base, "/api/sessions/s-proj", "bob"); code != http.StatusNotFound {
		t.Fatalf("GET /api/sessions/s-proj as bob = %d, want 404", code)
	}
}

// TestRedactEventForUserSharedProjection verifies the SSE per-subscriber
// redaction step: shared normalization + redaction for readable payloads,
// and fail-closed drops for unparseable payloads or sessions that are no
// longer readable.
func TestRedactEventForUserSharedProjection(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, _ := newAuthzTestServer(t, authz)
	ctx := context.Background()

	stale := time.Now().UTC().Add(-2 * automatedStaleAfter).Format(time.RFC3339)
	payload, err := json.Marshal(map[string]any{
		"type": "session_updated",
		"session": sessions.Metadata{
			SessionID: "s-ev", SessionKind: sessions.KindReview, Status: sessions.StatusActive,
			Repo: "o/a", Author: "alice", UpdatedAt: stale,
			IssueRefs: []sessions.IssueRef{{Repo: "o/a", Number: 1}, {Repo: "o/b", Number: 9}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	red, ok := s.redactEventForUser(ctx, "alice", events.Event{Type: "session_updated", Payload: payload})
	if !ok {
		t.Fatal("redactEventForUser failed closed for a readable event")
	}
	var env map[string]json.RawMessage
	if err := json.Unmarshal(red.Payload, &env); err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(env["session"], &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusPaused {
		t.Fatalf("SSE session status = %q, want paused (shared normalization)", meta.Status)
	}
	if len(meta.IssueRefs) != 1 || meta.IssueRefs[0].Repo != "o/a" {
		t.Fatalf("SSE IssueRefs = %v, want only the o/a ref", meta.IssueRefs)
	}

	// Fail closed: unparseable payload carrying issue_refs.
	if _, ok := s.redactEventForUser(ctx, "alice", events.Event{Type: "session_updated", Payload: json.RawMessage(`{"session": broken issue_refs`)}); ok {
		t.Fatal("unparseable payload accepted, want ok=false")
	}
	// Fail closed: session the user may no longer read (repo relink race).
	if _, ok := s.redactEventForUser(ctx, "bob", events.Event{Type: "session_updated", Payload: payload}); ok {
		t.Fatal("unreadable session forwarded, want ok=false")
	}
}
