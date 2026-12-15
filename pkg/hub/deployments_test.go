package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── issue #496: deployment record store + internal ingest ──

// fakeDeploymentStore is an in-memory state.DeploymentStore standing in
// for the Postgres/JSON-file backends.
type fakeDeploymentStore struct {
	mu      sync.Mutex
	records map[string]json.RawMessage // "repo|tag|environment" → doc
	failErr error
}

func newFakeDeploymentStore() *fakeDeploymentStore {
	return &fakeDeploymentStore{records: map[string]json.RawMessage{}}
}

func depKey(repo, tag, env string) string { return repo + "|" + tag + "|" + env }

func (f *fakeDeploymentStore) Load(_ context.Context, repo, tag, env string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	doc, ok := f.records[depKey(repo, tag, env)]
	if !ok {
		return nil, state.ErrDeploymentNotFound
	}
	return append([]byte(nil), doc...), nil
}

func (f *fakeDeploymentStore) Save(_ context.Context, repo, tag, env string, doc []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return f.failErr
	}
	f.records[depKey(repo, tag, env)] = append(json.RawMessage(nil), doc...)
	return nil
}

// Update mirrors the real stores' atomic read-merge-write: the whole
// merge-fn call runs under the store mutex, so it doubles as the
// lost-update barrier under concurrent posts.
func (f *fakeDeploymentStore) Update(_ context.Context, repo, tag, env string, mergeFn func([]byte) ([]byte, error)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return f.failErr
	}
	var existing []byte
	if doc, ok := f.records[depKey(repo, tag, env)]; ok {
		existing = append([]byte(nil), doc...)
	}
	merged, err := mergeFn(existing)
	if err != nil {
		return err
	}
	f.records[depKey(repo, tag, env)] = append(json.RawMessage(nil), merged...)
	return nil
}

func (f *fakeDeploymentStore) List(_ context.Context, repo string) ([]state.DeploymentRecordDoc, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []state.DeploymentRecordDoc{}
	for k, doc := range f.records {
		parts := strings.SplitN(k, "|", 3)
		if repo != "" && parts[0] != repo {
			continue
		}
		out = append(out, state.DeploymentRecordDoc{Repo: parts[0], Tag: parts[1], Environment: parts[2], Doc: doc})
	}
	return out, nil
}

func (f *fakeDeploymentStore) Close() error { return nil }

func (f *fakeDeploymentStore) get(t *testing.T, repo, tag, env string) hub.DeploymentRecord {
	t.Helper()
	doc, err := f.Load(context.Background(), repo, tag, env)
	if err != nil {
		t.Fatalf("Load %s: %v", depKey(repo, tag, env), err)
	}
	var rec hub.DeploymentRecord
	if err := json.Unmarshal(doc, &rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

const depTestToken = "dep-test-token"

func newDeploymentTestServer(t *testing.T, store state.DeploymentStore, ingestToken string) (*hub.Server, http.Handler) {
	t.Helper()
	dirStore, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 dirStore,
		DeploymentStore:       store,
		DeploymentIngestToken: ingestToken,
	})
	return srv, srv.Routes()
}

func deploymentsPost(t *testing.T, h http.Handler, token string, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/internal/deployments", strings.NewReader(body))
	req.Host = "localhost"
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func depRecordJSON(t *testing.T, rec hub.DeploymentRecord) string {
	t.Helper()
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestDeploymentIngestInertByDefault proves the fail-closed contract: an
// unconfigured token rejects everything (503, never processes the record),
// and the GET surface soft-disables (200, enabled=false) without a store.
func TestDeploymentIngestInertByDefault(t *testing.T) {
	t.Parallel()
	_, h := newDeploymentTestServer(t, newFakeDeploymentStore(), "")
	rec := deploymentsPost(t, h, depTestToken, `{"repo":"org/repo","tag":"v1.0.0","environment":"production","status":"deploying"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured token: got %d, want 503", rec.Code)
	}

	_, h = newDeploymentTestServer(t, nil, "")
	req := httptest.NewRequest(http.MethodGet, "/api/deployments", nil)
	req.Host = "localhost"
	grec := httptest.NewRecorder()
	h.ServeHTTP(grec, req)
	var body map[string]any
	if grec.Code != http.StatusOK {
		t.Fatalf("no-store GET: got %d, want 200 soft-disable", grec.Code)
	}
	if err := json.Unmarshal(grec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["enabled"] != false {
		t.Errorf("expected enabled=false, got %v", body["enabled"])
	}
	if deps, ok := body["deployments"].([]any); !ok || len(deps) != 0 {
		t.Errorf("expected empty deployments list, got %v", body["deployments"])
	}
}

func TestDeploymentIngestAuth(t *testing.T) {
	t.Parallel()
	_, h := newDeploymentTestServer(t, newFakeDeploymentStore(), depTestToken)
	body := `{"repo":"org/repo","tag":"v1.0.0","environment":"production","status":"deploying"}`
	for name, token := range map[string]string{
		"missing": "",
		"wrong":   "not-the-token",
		"prefix":  depTestToken + "x",
	} {
		rec := deploymentsPost(t, h, token, body)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s bearer: got %d, want 401", name, rec.Code)
		}
	}
}

func TestDeploymentIngestValidation(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	_, h := newDeploymentTestServer(t, store, depTestToken)
	for name, body := range map[string]string{
		"missing repo":        `{"tag":"v1.0.0","environment":"production","status":"deploying"}`,
		"missing tag":         `{"repo":"org/repo","environment":"production","status":"deploying"}`,
		"missing environment": `{"repo":"org/repo","tag":"v1.0.0","status":"deploying"}`,
		"unknown status":      `{"repo":"org/repo","tag":"v1.0.0","environment":"production","status":"shipped"}`,
		"empty status":        `{"repo":"org/repo","tag":"v1.0.0","environment":"production"}`,
		"invalid json":        `{`,
	} {
		rec := deploymentsPost(t, h, depTestToken, body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400 (body %s)", name, rec.Code, rec.Body.String())
		}
	}
	// Oversized body: 413, and the record never reaches the store.
	big := `{"repo":"org/repo","tag":"v1.0.0","environment":"production","status":"deploying","version":"` + strings.Repeat("x", 2<<20) + `"}`
	rec := deploymentsPost(t, h, depTestToken, big)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: got %d, want 413", rec.Code)
	}
	store.mu.Lock()
	n := len(store.records)
	store.mu.Unlock()
	if n != 0 {
		t.Fatalf("oversized record reached the store (%d records)", n)
	}
}

func TestDeploymentIngestUpsertAppendsChecksAndPublishes(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	srv, h := newDeploymentTestServer(t, store, depTestToken)

	first := hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "deploying",
		Checks: []hub.DeploymentCheck{{Name: "smoke", OK: true, DurationMS: 1200}},
	}
	rec := deploymentsPost(t, h, depTestToken, depRecordJSON(t, first))
	if rec.Code != http.StatusOK {
		t.Fatalf("first post: got %d (%s)", rec.Code, rec.Body.String())
	}
	var resp struct {
		Success    bool                 `json:"success"`
		Deployment hub.DeploymentRecord `json:"deployment"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Success || resp.Deployment.UpdatedAt == "" || resp.Deployment.StartedAt == "" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	firstStartedAt := resp.Deployment.StartedAt

	// Second post on the same (repo, tag, environment): upsert, check
	// history appended, unset scalars preserved from the first write.
	second := hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Version: "1.0.0", HelmRevision: 3, RunURL: "https://ci.example.com/run/2",
		Checks: []hub.DeploymentCheck{{Name: "healthz", OK: true, DurationMS: 30}},
	}
	rec = deploymentsPost(t, h, depTestToken, depRecordJSON(t, second))
	if rec.Code != http.StatusOK {
		t.Fatalf("second post: got %d (%s)", rec.Code, rec.Body.String())
	}
	stored := store.get(t, "org/repo", "v1.0.0", "production")
	if stored.Status != "verified" {
		t.Errorf("stored status = %q, want verified", stored.Status)
	}
	if stored.Version != "1.0.0" || stored.HelmRevision != 3 {
		t.Errorf("stored scalars lost: %+v", stored)
	}
	if len(stored.Checks) != 2 || stored.Checks[0].Name != "smoke" || stored.Checks[1].Name != "healthz" {
		t.Errorf("check history not appended: %+v", stored.Checks)
	}
	if stored.StartedAt != firstStartedAt || stored.StartedAt == "" {
		// StartedAt is sticky from the first write.
		t.Errorf("started_at not sticky: %q vs %q", stored.StartedAt, firstStartedAt)
	}

	// StartedAt is sticky: the persisted first-write value wins even when
	// the incoming record carries its own started_at (CI deploys typically
	// stamp one on every post).
	third := hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		StartedAt: "2020-01-01T00:00:00Z",
	}
	rec = deploymentsPost(t, h, depTestToken, depRecordJSON(t, third))
	if rec.Code != http.StatusOK {
		t.Fatalf("third post: got %d (%s)", rec.Code, rec.Body.String())
	}
	if stored := store.get(t, "org/repo", "v1.0.0", "production"); stored.StartedAt != firstStartedAt {
		t.Errorf("incoming started_at overwrote the sticky first write: %q vs %q", stored.StartedAt, firstStartedAt)
	}

	// The deployment_updated event rides the hub event log, repo-scoped
	// with a {"type": …, "deployment": …} envelope payload (the SSE
	// consumers dispatch on the payload's own type field).
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "deployment_updated", Repo: "org/repo"})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 3 {
		t.Fatalf("expected 3 deployment_updated events, got %d", len(evs))
	}
	last := evs[len(evs)-1]
	var evEnv struct {
		Type       string               `json:"type"`
		Deployment hub.DeploymentRecord `json:"deployment"`
	}
	if err := json.Unmarshal(last.Payload, &evEnv); err != nil {
		t.Fatal(err)
	}
	if evEnv.Type != "deployment_updated" {
		t.Errorf("event payload type = %q, want deployment_updated (SSE consumers dispatch on it)", evEnv.Type)
	}
	if evEnv.Deployment.Status != "verified" || evEnv.Deployment.Tag != "v1.0.0" {
		t.Errorf("event payload deployment = %+v", evEnv.Deployment)
	}
	// Repo scoping: another repo's event does not show under this filter.
	other, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "deployment_updated", Repo: "other/repo"})
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 0 {
		t.Errorf("event leaked across repo scopes: %v", other)
	}
}

func TestDeploymentListSurface(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	_, h := newDeploymentTestServer(t, store, depTestToken)

	for _, rec := range []hub.DeploymentRecord{
		{Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified", UpdatedAt: "2026-12-15T10:00:00Z"},
		{Repo: "org/repo", Tag: "v1.1.0", Environment: "staging", Status: "deploying", UpdatedAt: "2026-12-15T11:00:00Z"},
		{Repo: "other/repo", Tag: "v0.1.0", Environment: "production", Status: "failed", UpdatedAt: "2026-12-15T09:00:00Z"},
	} {
		if err := store.Save(context.Background(), rec.Repo, rec.Tag, rec.Environment, mustJSON(t, rec)); err != nil {
			t.Fatal(err)
		}
	}

	// Unqualified: everything, newest-first.
	req := httptest.NewRequest(http.MethodGet, "/api/deployments", nil)
	req.Host = "localhost"
	grec := httptest.NewRecorder()
	h.ServeHTTP(grec, req)
	var body struct {
		Enabled     bool                   `json:"enabled"`
		Deployments []hub.DeploymentRecord `json:"deployments"`
	}
	if grec.Code != http.StatusOK {
		t.Fatalf("got %d: %s", grec.Code, grec.Body.String())
	}
	if err := json.Unmarshal(grec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Enabled || len(body.Deployments) != 3 {
		t.Fatalf("unexpected body: %+v", body)
	}
	if body.Deployments[0].Tag != "v1.1.0" {
		t.Errorf("records not newest-first: %v", body.Deployments)
	}

	// ?repo= filters.
	req = httptest.NewRequest(http.MethodGet, "/api/deployments?repo=org/repo", nil)
	req.Host = "localhost"
	grec = httptest.NewRecorder()
	h.ServeHTTP(grec, req)
	if err := json.Unmarshal(grec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Deployments) != 2 {
		t.Errorf("repo filter: got %d, want 2", len(body.Deployments))
	}
}

// TestBoardDeploymentSummary proves the per-repo deployment summaries ride
// GET /api/board (single fetch) and are omitted entirely when nothing is
// recorded.
func TestBoardDeploymentSummary(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	_, emptyH := newDeploymentTestServer(t, newFakeDeploymentStore(), depTestToken)

	// Absent records: the deployments key is omitted.
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	emptyH.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty board: got %d: %s", rec.Code, rec.Body.String())
	}
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &probe); err != nil {
		t.Fatal(err)
	}
	if _, ok := probe["deployments"]; ok {
		t.Error("expected deployments key omitted when nothing recorded")
	}

	if err := store.Save(context.Background(), "org/repo", "v1.0.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Version: "1.0.0", RunURL: "https://ci.example.com/run/1", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	// Issue #498: the Flow detail drawer reads helm revision + smoke checks
	// straight off the board summary, so records carry both through.
	if err := store.Save(context.Background(), "org/repo", "v1.1.0", "staging", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.1.0", Environment: "staging", Status: "deploying",
		Version: "1.1.0", HelmRevision: 7, UpdatedAt: "2026-12-15T11:00:00Z",
		Checks: []hub.DeploymentCheck{{Name: "smoke", OK: true, DurationMS: 812, Message: "200 OK"}},
	})); err != nil {
		t.Fatal(err)
	}
	_, h := newDeploymentTestServer(t, store, depTestToken)
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("board: got %d: %s", rec.Code, rec.Body.String())
	}
	var board struct {
		Deployments map[string][]hub.DeploymentSummary `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &board); err != nil {
		t.Fatal(err)
	}
	sums, ok := board.Deployments["org/repo"]
	if !ok || len(sums) != 2 {
		t.Fatalf("expected 2 summaries for org/repo, got %+v", board.Deployments)
	}
	byEnv := map[string]hub.DeploymentSummary{}
	for _, s := range sums {
		byEnv[s.Environment] = s
	}
	prod, hasProd := byEnv["production"]
	if !hasProd || prod.Tag != "v1.0.0" || prod.Status != "verified" || prod.Version != "1.0.0" {
		t.Errorf("unexpected production summary: %+v", prod)
	} else if prod.HelmRevision != 0 || prod.Checks != nil {
		t.Errorf("record without helm/checks must omit both (omitempty), got %+v", prod)
	}
	stg, hasStg := byEnv["staging"]
	if !hasStg || stg.HelmRevision != 7 || len(stg.Checks) != 1 || stg.Checks[0].Name != "smoke" || !stg.Checks[0].OK {
		t.Errorf("staging summary must carry helm revision + checks, got %+v", stg)
	}
}

// TestBoardDeploymentSummaryCapsChecks (review on #503): the board summary
// embeds only the newest deploymentSummaryChecksCap checks — the drawer
// renders slice(-10) anyway, and the full retained history (up to
// maxDeploymentCheckHistory per record) must not bloat every /api/board poll.
func TestBoardDeploymentSummaryCapsChecks(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	checks := make([]hub.DeploymentCheck, 0, 25)
	for i := range 25 {
		checks = append(checks, hub.DeploymentCheck{Name: "check-" + strconv.Itoa(i), OK: true, DurationMS: int64(i)})
	}
	if err := store.Save(context.Background(), "org/repo", "v1.0.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Checks: checks,
	})); err != nil {
		t.Fatal(err)
	}
	_, h := newDeploymentTestServer(t, store, depTestToken)
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("board: got %d: %s", rec.Code, rec.Body.String())
	}
	var board struct {
		Deployments map[string][]hub.DeploymentSummary `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &board); err != nil {
		t.Fatal(err)
	}
	sums := board.Deployments["org/repo"]
	if len(sums) != 1 {
		t.Fatalf("expected 1 summary, got %+v", board.Deployments)
	}
	got := sums[0].Checks
	if len(got) != 10 {
		t.Fatalf("expected the check history capped to 10, got %d", len(got))
	}
	// Newest-first retained history → the summary keeps the LAST 10 entries.
	if got[0].DurationMS != 15 || got[9].DurationMS != 24 {
		t.Errorf("expected newest checks 15..24, got first=%d last=%d", got[0].DurationMS, got[9].DurationMS)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
