package hub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── issue #497: read-only workload observer merge ──

// boardTestRepoCap mirrors hub.boardDeploymentsPerRepoCap (unexported):
// the per-repo window of board deployment summaries.
const boardTestRepoCap = 10

// fakeWorkloadSource is a static hub.WorkloadSource standing in for the
// pkg/k8s informer watcher.
type fakeWorkloadSource struct {
	workloads []hub.WorkloadStatus
}

func (f fakeWorkloadSource) Workloads() []hub.WorkloadStatus { return f.workloads }

func newWorkloadTestServer(t *testing.T, store state.DeploymentStore, src hub.WorkloadSource) (*hub.Server, http.Handler) {
	t.Helper()
	dirStore, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 dirStore,
		DeploymentStore:       store,
		DeploymentIngestToken: depTestToken,
		WorkloadSource:        src,
	})
	return srv, srv.Routes()
}

// TestBoardWorkloadWithoutRecords pins the zero-record path: when the
// deployment store is unconfigured (or empty/erroring) deploymentSummaries
// returns nil, so applyWorkloadSummaries must initialize the map before
// the live-only append loop — otherwise /api/board panics on nil-map
// assignment as soon as one workload is observed.
func TestBoardWorkloadWithoutRecords(t *testing.T) {
	t.Parallel()
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "1.0.0", ReadyReplicas: 1, DesiredReplicas: 1,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, nil, src)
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
	if len(sums) != 1 || sums[0].Health != hub.WorkloadHealthHealthy || sums[0].Version != "1.0.0" {
		t.Fatalf("expected live-only summary, got %+v", board.Deployments)
	}
}

// TestDeploymentWorkloadNilSourceParity pins the nil-source contract: with
// no WorkloadSource the GET /api/deployments payload stays records-only —
// byte-identical shape to the pre-#497 surface (no "workload" keys, stored
// version untouched).
func TestDeploymentWorkloadNilSourceParity(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/repo", "v1.0.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Version: "1.0.0", RunURL: "https://ci.example.com/run/1", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	_, h := newWorkloadTestServer(t, store, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/deployments", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("deployments: got %d: %s", rec.Code, rec.Body.String())
	}
	if got := string(rec.Body.Bytes()); strings.Contains(got, `"workload"`) || strings.Contains(got, `"health"`) {
		t.Errorf("nil source must not emit workload overlays, got: %s", got)
	}
	var body struct {
		Enabled     bool                   `json:"enabled"`
		Deployments []hub.DeploymentRecord `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Enabled || len(body.Deployments) != 1 || body.Deployments[0].Version != "1.0.0" {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
}

// TestDeploymentWorkloadLivePrecedence proves the merge: a stored record
// whose tag matches the workload's running version or image tag (issue
// #549) keeps run_url/helm_revision/checks and rides the "workload"
// overlay, with the stored tag's representation winning the version field
// (mergeLiveVersion, issue #508). A workload with no stored record (a
// manual upgrade CI never posted) appears as a live-only entry.
func TestDeploymentWorkloadLivePrecedence(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/repo", "v1.2.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.2.0", Environment: "production", Status: "verified",
		Version: "1.2.0", RunURL: "https://ci.example.com/run/1", HelmRevision: 7,
		Checks:    []hub.DeploymentCheck{{Name: "smoke", OK: true}},
		UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			Repo: "org/repo", Environment: "production", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "1.2.0", ImageTag: "v1.2.0", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
		{
			Repo: "other/live-only", Environment: "prod", Namespace: "prod", Kind: "statefulset", Name: "db",
			RunningVersion: "9.9.9", ReadyReplicas: 3, DesiredReplicas: 3,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)
	req := httptest.NewRequest(http.MethodGet, "/api/deployments", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("deployments: got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Enabled     bool                 `json:"enabled"`
		Deployments []hub.DeploymentView `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Enabled {
		t.Fatalf("expected enabled: %s", rec.Body.String())
	}
	if len(body.Deployments) != 2 {
		t.Fatalf("expected 2 views (record + live-only), got: %s", rec.Body.String())
	}
	merged := body.Deployments[0]
	if merged.Repo != "org/repo" || merged.Workload == nil {
		t.Fatalf("expected merged record first, got: %+v", merged)
	}
	if merged.Version != "v1.2.0" {
		t.Errorf("v-prefix-only difference must keep the tag representation, got %q", merged.Version)
	}
	if merged.RunURL != "https://ci.example.com/run/1" || merged.HelmRevision != 7 || len(merged.Checks) != 1 {
		t.Errorf("record must supply run_url/helm_revision/checks, got: %+v", merged.DeploymentRecord)
	}
	if merged.Workload.Health != hub.WorkloadHealthHealthy || merged.Workload.Namespace != "prod" {
		t.Errorf("workload overlay: %+v", merged.Workload)
	}
	liveOnly := body.Deployments[1]
	if liveOnly.Repo != "other/live-only" || liveOnly.Version != "9.9.9" || liveOnly.Status != "" || liveOnly.Workload == nil {
		t.Errorf("live-only entry: %+v", liveOnly)
	}
}

// TestDeploymentWorkloadRepoFilter pins the repo-filter contract for the
// workload overlay: GET /api/deployments?repo=X must not merge the
// UNFILTERED workload list, or live-only entries of other watched repos
// leak into a repo-filtered response.
func TestDeploymentWorkloadRepoFilter(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/repo", "v1.0.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Version: "1.0.0", RunURL: "https://ci.example.com/run/1", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			Repo: "org/repo", Environment: "production", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "1.0.0", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
		{
			// Live-only entry for a DIFFERENT repo: must not ride the ?repo= response.
			Repo: "other/live-only", Environment: "prod", Namespace: "prod", Kind: "statefulset", Name: "db",
			RunningVersion: "9.9.9", ReadyReplicas: 3, DesiredReplicas: 3,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)
	req := httptest.NewRequest(http.MethodGet, "/api/deployments?repo=org/repo", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("deployments: got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Enabled     bool                 `json:"enabled"`
		Deployments []hub.DeploymentView `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Deployments) != 1 {
		t.Fatalf("repo filter must exclude other repos' workloads, got: %s", rec.Body.String())
	}
	view := body.Deployments[0]
	if view.Repo != "org/repo" || view.Workload == nil || view.Version != "v1.0.0" {
		t.Fatalf("expected merged org/repo view, got: %+v", view)
	}
	if strings.Contains(rec.Body.String(), "other/live-only") {
		t.Errorf("leaked other repo's workload into repo-filtered response: %s", rec.Body.String())
	}
}

// TestBoardWorkloadMerge proves the version-matched board merge
// (issue #549): a record whose tag matches the workload's running version
// gets the overlay; a record for a DIFFERENT version (v1.0.0 vs a running
// 1.2.0) stays records-only and the workload falls through to the live-only
// append path; live-only workloads appear as summaries; a nil source keeps
// the pre-#497 summary shape (no overlay fields serialized).
func TestBoardWorkloadMerge(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/repo", "v1.0.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v1.0.0", Environment: "production", Status: "verified",
		Version: "1.0.0", RunURL: "https://ci.example.com/run/1", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), "org/rel", "v1.2.0", "production", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/rel", Tag: "v1.2.0", Environment: "production", Status: "verified",
		Version: "1.2.0", RunURL: "https://ci.example.com/run/2", UpdatedAt: "2026-12-15T11:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			// Running 1.2.0: matches org/rel's tag, NOT org/repo's v1.0.0 record.
			Repo: "org/repo", Environment: "production", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "1.2.0", ImageTag: "v1.2.0", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
		{
			Repo: "org/rel", Environment: "production", Namespace: "prod", Kind: "deployment", Name: "org-rel",
			RunningVersion: "1.2.0", ImageTag: "v1.2.0", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
		{
			Repo: "other/live-only", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "svc",
			RunningVersion: "0.1.0", ReadyReplicas: 0, DesiredReplicas: 3,
			Health: hub.WorkloadHealthDegraded, Message: "only 0/3 replicas ready", ObservedAt: "2026-12-16T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)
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
	// org/repo: the v1.0.0 record stays records-only (no overlay) and the
	// 1.2.0 workload falls through to a live-only appended summary.
	orgRepo := board.Deployments["org/repo"]
	if len(orgRepo) != 2 {
		t.Fatalf("expected 2 summaries for org/repo (record + live-only), got %+v", orgRepo)
	}
	var recordOnly, appended *hub.DeploymentSummary
	for i := range orgRepo {
		if orgRepo[i].Tag == "v1.0.0" {
			recordOnly = &orgRepo[i]
		} else {
			appended = &orgRepo[i]
		}
	}
	if recordOnly == nil || appended == nil {
		t.Fatalf("missing record-only or live-only summary: %+v", orgRepo)
	}
	if recordOnly.Version != "1.0.0" || recordOnly.Health != "" || recordOnly.ObservedAt != "" || recordOnly.ImageTag != "" {
		t.Errorf("mismatched record must stay records-only: %+v", *recordOnly)
	}
	if recordOnly.RunURL != "https://ci.example.com/run/1" {
		t.Errorf("record must supply run_url: %+v", *recordOnly)
	}
	if appended.Version != "1.2.0" || appended.Health != hub.WorkloadHealthHealthy || appended.Tag != "" {
		t.Errorf("live-only appended summary: %+v", *appended)
	}
	// org/rel: the v1.2.0 tag matches the running version — overlay applied,
	// the tag's representation kept on the version field (issue #508).
	orgRel := board.Deployments["org/rel"]
	if len(orgRel) != 1 {
		t.Fatalf("expected 1 summary for org/rel, got %+v", orgRel)
	}
	if orgRel[0].Version != "v1.2.0" || orgRel[0].Health != hub.WorkloadHealthHealthy || orgRel[0].Kind != "deployment" {
		t.Errorf("merged summary: %+v", orgRel[0])
	}
	if orgRel[0].RunURL != "https://ci.example.com/run/2" {
		t.Errorf("record must supply run_url: %+v", orgRel[0])
	}
	liveOnly := board.Deployments["other/live-only"]
	if len(liveOnly) != 1 || liveOnly[0].Health != hub.WorkloadHealthDegraded || liveOnly[0].Version != "0.1.0" {
		t.Errorf("live-only summary: %+v", liveOnly)
	}

	// Nil source: the summary carries no overlay fields on the wire.
	_, h = newWorkloadTestServer(t, store, nil)
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &probe); err != nil {
		t.Fatal(err)
	}
	var byRepo map[string][]map[string]json.RawMessage
	if err := json.Unmarshal(probe["deployments"], &byRepo); err != nil {
		t.Fatal(err)
	}
	for repo, sums := range byRepo {
		for _, sum := range sums {
			if _, ok := sum["health"]; ok {
				t.Errorf("nil source must not emit health overlay, got: %s/%+v", repo, sum)
			}
		}
	}
}

// TestBoardWorkloadMultipleRecordsSingleOverlay is the issue #549
// regression: a repo posting a deployment record per release (v0.0.78…
// v0.0.81, all verified in prod) with ONE healthy workload running
// v0.0.81 must not stamp the live overlay onto every historical record —
// exactly one summary carries health/observed_at, and the older three
// keep their own versions with no overlay fields on the wire.
func TestBoardWorkloadMultipleRecordsSingleOverlay(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	tags := []string{"v0.0.78", "v0.0.79", "v0.0.80", "v0.0.81"}
	for i, tag := range tags {
		rec := hub.DeploymentRecord{
			Repo: "org/repo", Tag: tag, Environment: "prod", Status: "verified",
			Version:   strings.TrimPrefix(tag, "v"),
			UpdatedAt: "2026-12-1" + string(rune('0'+i)) + "T09:00:00Z",
		}
		if err := store.Save(context.Background(), "org/repo", tag, "prod", mustJSON(t, rec)); err != nil {
			t.Fatal(err)
		}
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "0.0.81", ImageTag: "0.0.81", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-20T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)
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
	if len(sums) != 4 {
		t.Fatalf("expected 4 summaries (one per record, no live-only append), got %+v", sums)
	}
	var overlaid int
	for _, s := range sums {
		if s.Health != "" || s.ObservedAt != "" {
			overlaid++
			if s.Tag != "v0.0.81" || s.Version != "v0.0.81" || s.Health != hub.WorkloadHealthHealthy {
				t.Errorf("only the running version may carry the overlay, got %+v", s)
			}
		} else if s.Version == "" || s.Version != strings.TrimPrefix(s.Tag, "v") {
			t.Errorf("historical summary must keep its own version, got %+v", s)
		}
	}
	if overlaid != 1 {
		t.Errorf("exactly one summary may carry the live overlay, got %d", overlaid)
	}
	// Byte-parity: on the wire the older records emit no overlay keys.
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &probe); err != nil {
		t.Fatal(err)
	}
	var byRepo map[string][]map[string]json.RawMessage
	if err := json.Unmarshal(probe["deployments"], &byRepo); err != nil {
		t.Fatal(err)
	}
	var keys int
	for _, sum := range byRepo["org/repo"] {
		if _, ok := sum["health"]; ok {
			keys++
		}
		if _, ok := sum["observed_at"]; ok {
			keys++
		}
	}
	if keys != 2 {
		t.Errorf("exactly the overlaid summary may emit health/observed_at keys, got %d", keys)
	}
}

// TestWorkloadVersionVPrefixNormalization pins issue #508: a live workload
// reporting a v-less running_version ("0.0.74") against a stored release tag
// ("v0.0.74") must not split one release across two representations — the
// merged payload keeps the tag's representation on the version field. Live-only
// entries (no stored record, hence no tag to contradict) keep the live
// version as-is, and the nil-source records-only path is untouched.
func TestWorkloadVersionVPrefixNormalization(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/repo", "v0.0.74", "prod", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/repo", Tag: "v0.0.74", Environment: "prod", Status: "verified",
		Version: "0.0.74", RunURL: "https://ci.example.com/run/1", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			// Same release as the stored tag, v-prefix dropped by the image tag.
			Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "0.0.74", ImageTag: "0.0.74", ReadyReplicas: 1, DesiredReplicas: 1,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
		{
			// Live-only: no stored record, so no tag to align with.
			Repo: "org/live-only", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "live",
			RunningVersion: "0.10.2", ImageTag: "0.10.2", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)

	get := func(path string) []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Host = "localhost"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: got %d: %s", path, rec.Code, rec.Body.String())
		}
		return rec.Body.Bytes()
	}

	// GET /api/deployments: merged view carries the stored tag's version.
	var body struct {
		Deployments []hub.DeploymentView `json:"deployments"`
	}
	if err := json.Unmarshal(get("/api/deployments"), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Deployments) < 1 {
		t.Fatalf("expected at least the merged view, got %d views", len(body.Deployments))
	}
	var merged *hub.DeploymentView
	for i := range body.Deployments {
		if body.Deployments[i].Repo == "org/repo" {
			merged = &body.Deployments[i]
		}
	}
	if merged == nil {
		t.Fatal("org/repo view missing")
	}
	if merged.Version != "v0.0.74" {
		t.Errorf("v-prefix-only difference must keep the tag representation, got version %q", merged.Version)
	}
	if merged.Workload == nil || merged.Workload.RunningVersion != "0.0.74" {
		t.Errorf("the live overlay keeps the observed running_version, got %+v", merged.Workload)
	}

	// GET /api/board: the summary aligns the same way.
	var board struct {
		Deployments map[string][]hub.DeploymentSummary `json:"deployments"`
	}
	if err := json.Unmarshal(get("/api/board"), &board); err != nil {
		t.Fatal(err)
	}
	sums := board.Deployments["org/repo"]
	if len(sums) != 1 || sums[0].Tag != "v0.0.74" || sums[0].Version != "v0.0.74" {
		t.Fatalf("board summary must align version with the tag, got %+v", sums)
	}
	liveOnly := board.Deployments["org/live-only"]
	if len(liveOnly) != 1 || liveOnly[0].Version != "0.10.2" || liveOnly[0].Tag != "" {
		t.Fatalf("live-only summary keeps the live version, got %+v", liveOnly)
	}
}

// TestWorkloadVersionVPrefixNormalizationInverse covers the other direction
// (issue #508): a stored v-less tag ("0.0.74") merged with a live
// running_version carrying the prefix ("v0.0.74") stays on the stored
// representation, and a genuinely different running version no longer
// overrides a mismatched record (issue #549) — it rides as a live-only
// entry instead.
func TestWorkloadVersionVPrefixNormalizationInverse(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	if err := store.Save(context.Background(), "org/vless", "0.0.74", "prod", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/vless", Tag: "0.0.74", Environment: "prod", Status: "verified",
		Version: "0.0.74", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), "org/other", "v1.0.0", "prod", mustJSON(t, hub.DeploymentRecord{
		Repo: "org/other", Tag: "v1.0.0", Environment: "prod", Status: "verified",
		Version: "1.0.0", UpdatedAt: "2026-12-15T10:00:00Z",
	})); err != nil {
		t.Fatal(err)
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{Repo: "org/vless", Environment: "prod", RunningVersion: "v0.0.74", ImageTag: "v0.0.74",
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z"},
		{Repo: "org/other", Environment: "prod", RunningVersion: "1.2.0", ImageTag: "v1.2.0",
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-16T09:00:00Z"},
	}}
	_, h := newWorkloadTestServer(t, store, src)
	req := httptest.NewRequest(http.MethodGet, "/api/deployments", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Deployments []hub.DeploymentView `json:"deployments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	byRepo := map[string]hub.DeploymentView{}
	var otherLive *hub.DeploymentView
	for i := range body.Deployments {
		v := body.Deployments[i]
		if v.Status == "" && v.Workload != nil {
			// Live-only appended entry (no stored record behind it).
			if v.Repo == "org/other" {
				live := v
				otherLive = &live
			}
			continue
		}
		byRepo[v.Repo] = v
	}
	if got := byRepo["org/vless"].Version; got != "0.0.74" {
		t.Errorf("v-less tag must keep its representation, got version %q", got)
	}
	// Issue #549: a genuinely different running version no longer overrides
	// the historical record — the v1.0.0 record stays records-only and the
	// 1.2.0 workload falls through to a live-only entry.
	if got := byRepo["org/other"].Version; got != "1.0.0" || byRepo["org/other"].Workload != nil {
		t.Errorf("a mismatched record must stay records-only, got %+v", byRepo["org/other"])
	}
	if otherLive == nil || otherLive.Version != "1.2.0" {
		t.Errorf("the running version falls through to a live-only entry, got %+v", otherLive)
	}
}

// TestBoardWorkloadCapEvictsOldestForLive pins the review #552 cap policy:
// when a repo's summary window is already full (boardTestRepoCap
// records) and the running workload matches none of them, the live-only
// summary must still reach GET /api/board — the oldest records-only entry is
// evicted to reserve the slot instead of the running deployment silently
// vanishing from the board.
func TestBoardWorkloadCapEvictsOldestForLive(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	// 10 records fills the per-repo window exactly; none matches 9.9.9.
	for i := range boardTestRepoCap {
		tag := fmt.Sprintf("v0.0.%02d", i)
		rec := hub.DeploymentRecord{
			Repo: "org/repo", Tag: tag, Environment: "prod", Status: "verified",
			Version: strings.TrimPrefix(tag, "v"), RunURL: "https://ci.example.com/run/" + tag,
			UpdatedAt: fmt.Sprintf("2026-12-%02dT09:00:00Z", i+1),
		}
		if err := store.Save(context.Background(), "org/repo", tag, "prod", mustJSON(t, rec)); err != nil {
			t.Fatal(err)
		}
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{
		{
			Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "org-repo",
			RunningVersion: "9.9.9", ImageTag: "v9.9.9", ReadyReplicas: 2, DesiredReplicas: 2,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-20T09:00:00Z",
		},
	}}
	_, h := newWorkloadTestServer(t, store, src)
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
	if len(sums) != boardTestRepoCap {
		t.Fatalf("cap must hold at %d summaries, got %d", boardTestRepoCap, len(sums))
	}
	var live *hub.DeploymentSummary
	var recordTags []string
	for i := range sums {
		s := &sums[i]
		if s.ObservedAt != "" {
			live = s
			continue
		}
		recordTags = append(recordTags, s.Tag)
	}
	if live == nil {
		t.Fatalf("running workload vanished behind the full per-repo window: %+v", sums)
	}
	if live.Version != "9.9.9" || live.Health != hub.WorkloadHealthHealthy || live.Tag != "" {
		t.Errorf("live-only summary must carry the running state, got %+v", *live)
	}
	// Exactly the oldest record (v0.0.00, list is newest-first) is evicted.
	if slices.Contains(recordTags, "v0.0.00") {
		t.Errorf("oldest records-only entry should have been evicted for the live summary, got %v", recordTags)
	}
	if len(recordTags) != boardTestRepoCap-1 {
		t.Errorf("expected 9 record-only summaries beside the live one, got %v", recordTags)
	}
}

// TestBoardWorkloadCapDropWhenWindowAllOverlaid pins the residual drop path:
// when every entry in the full per-repo window already carries a live
// overlay there is no records-only entry left to evict, so the unmatched
// live-only summary is dropped (and logged) rather than growing the window
// past the cap.
func TestBoardWorkloadCapDropWhenWindowAllOverlaid(t *testing.T) {
	t.Parallel()
	store := newFakeDeploymentStore()
	envs := make([]string, boardTestRepoCap)
	for i := range envs {
		envs[i] = fmt.Sprintf("env-%02d", i)
		tag := fmt.Sprintf("v1.%02d.0", i)
		rec := hub.DeploymentRecord{
			Repo: "org/repo", Tag: tag, Environment: envs[i], Status: "verified",
			Version:   strings.TrimPrefix(tag, "v"),
			UpdatedAt: fmt.Sprintf("2026-12-%02dT09:00:00Z", i+1),
		}
		if err := store.Save(context.Background(), "org/repo", tag, envs[i], mustJSON(t, rec)); err != nil {
			t.Fatal(err)
		}
	}
	src := fakeWorkloadSource{workloads: []hub.WorkloadStatus{}}
	for i, env := range envs {
		src.workloads = append(src.workloads, hub.WorkloadStatus{
			Repo: "org/repo", Environment: env, Namespace: env, Kind: "deployment", Name: "org-repo",
			RunningVersion: fmt.Sprintf("1.%02d.0", i), ImageTag: fmt.Sprintf("v1.%02d.0", i),
			ReadyReplicas: 1, DesiredReplicas: 1,
			Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-20T09:00:00Z",
		})
	}
	// An extra workload with no stored record at all: with the full window
	// entirely overlaid, its live-only summary has nowhere to go.
	src.workloads = append(src.workloads, hub.WorkloadStatus{
		Repo: "org/repo", Environment: "canary", Namespace: "canary", Kind: "deployment", Name: "org-repo",
		RunningVersion: "9.9.9", ReadyReplicas: 1, DesiredReplicas: 1,
		Health: hub.WorkloadHealthHealthy, ObservedAt: "2026-12-20T09:00:00Z",
	})
	_, h := newWorkloadTestServer(t, store, src)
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
	if len(sums) != boardTestRepoCap {
		t.Fatalf("window must stay at the cap, got %d summaries", len(sums))
	}
	if strings.Contains(rec.Body.String(), "canary") {
		t.Errorf("unmatched live-only summary must be dropped when the full window is overlaid: %s", rec.Body.String())
	}
	for _, s := range sums {
		if s.ObservedAt == "" {
			t.Errorf("expected fully overlaid window, got records-only %+v", s)
		}
	}
}
