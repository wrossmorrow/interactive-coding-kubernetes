package hub

import (
	"context"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http/httptest"
)

// TestStaleGenerationFlushSkipsSettleAfterRejoin covers issue #923: after a
// fast pause→rejoin cycle stamps a fresh pod generation on the record, a late
// paused/closed flush from the PREVIOUS pod generation must not settle (or
// transition) the new generation's open interval — the flush describes a dead
// pod, not the live one. Its payload fields still merge per the existing
// rules.
func TestStaleGenerationFlushSkipsSettleAfterRejoin(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-stale",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusPaused,
		StartedAt:     time.Now().UTC().Add(-3 * time.Hour).Format(time.RFC3339),
		PodGeneration: 1,
	})

	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// Rejoin: the respawn bumps the generation and re-opens the interval.
	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-gen-stale/rejoin", map[string]any{})
	if resp.StatusCode != 200 {
		t.Fatalf("rejoin status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()
	m := getSessionMeta(t, ts.URL, "sess-gen-stale")
	if m.PodGeneration != 2 {
		t.Fatalf("PodGeneration = %d after rejoin, want 2", m.PodGeneration)
	}
	if m.Status != sessions.StatusActive || m.ResumedAt == "" {
		t.Fatalf("rejoin did not open the fresh interval: status=%q ResumedAt=%q", m.Status, m.ResumedAt)
	}

	// A late paused flush from the dead generation 1 pod: payload accepted,
	// but no status transition and no interval settle.
	putDaemonMeta(t, ts.URL, "sess-gen-stale", sessions.Metadata{
		SessionID:     "sess-gen-stale",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusPaused,
		Branch:        "late-stale-branch",
		PodGeneration: 1,
	}, srv.tokens.Issue("sess-gen-stale"))

	m = getSessionMeta(t, ts.URL, "sess-gen-stale")
	if m.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active (the stale paused flush must not transition)", m.Status)
	}
	if m.ResumedAt == "" {
		t.Fatal("ResumedAt cleared by a stale-generation flush, want the fresh interval preserved")
	}
	if m.ActiveSec != 0 {
		t.Fatalf("ActiveSec = %v, want 0 (the stale flush must not accrue the new interval)", m.ActiveSec)
	}
	if m.PodGeneration != 2 {
		t.Fatalf("PodGeneration = %d, want the stored 2 preserved (hub-owned echo)", m.PodGeneration)
	}
	if m.Branch != "late-stale-branch" {
		t.Fatalf("Branch = %q, want the stale flush's payload field merged per existing rules", m.Branch)
	}
}

// TestStaleGenerationClosedFlushDoesNotStampTerminalMarkers covers the
// review follow-up for issue #923: the uploader's CloseSession stamps
// EndedAt/EndReason onto a closed flush's payload, so a late *closed*
// upload from the dead pod generation would otherwise project
// ended_at/end_reason onto the live record (mergeHubMetadata preserves
// Error/ExitCode conditionally but never touches the end markers). The
// stale-generation guard must restore the stored values in both windows.
func TestStaleGenerationClosedFlushDoesNotStampTerminalMarkers(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// A live record post-rejoin: active, open interval, generation 2.
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-stale-closed",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusActive,
		StartedAt:     time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		ResumedAt:     time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
		PodGeneration: 2,
	})

	sp := newPodCostSpawner()
	// Mark the session running so the REST view's status normalization
	// (normalizeSessionStatus) does not downgrade the live record's active
	// status to paused for an "unmanaged" session.
	sp.mu.Lock()
	sp.running["sess-gen-stale-closed"] = true
	sp.mu.Unlock()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// A late closed flush from the dead generation 1 pod: the uploader's
	// CloseSession set EndedAt/EndReason on the payload before uploading.
	putDaemonMeta(t, ts.URL, "sess-gen-stale-closed", sessions.Metadata{
		SessionID:     "sess-gen-stale-closed",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusClosed,
		EndedAt:       "2026-01-01T00:00:00Z",
		EndReason:     "daemon closed",
		PodGeneration: 1,
	}, srv.tokens.Issue("sess-gen-stale-closed"))

	m := getSessionMeta(t, ts.URL, "sess-gen-stale-closed")
	if m.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active (the stale closed flush must not transition)", m.Status)
	}
	if m.EndedAt != "" {
		t.Fatalf("EndedAt = %q, want empty (a dead pod's terminal marker must not stamp the live record)", m.EndedAt)
	}
	if m.EndReason != "" {
		t.Fatalf("EndReason = %q, want empty (a dead pod's terminal marker must not stamp the live record)", m.EndReason)
	}
	if m.ResumedAt == "" {
		t.Fatal("ResumedAt cleared by the stale flush, want the fresh interval preserved")
	}
}

// TestEchoZeroFlushAgainstStampedGenerationIsStale covers the review
// follow-up for issue #923: a rejoin after a force-deleted pre-#923 pod
// stamps a fresh stored generation, and the deleted pod's in-flight or
// retried CloseSession/pause PUT can land after the commit echoing no
// generation (it never saw the SESSION_POD_GENERATION env). The guard must
// treat echo 0 as stale once a generation is stored — a live pod always
// echoes >= 1 — so the dead pod's late flush cannot settle the new pod's
// open interval or project its terminal markers onto the live record.
func TestEchoZeroFlushAgainstStampedGenerationIsStale(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Post-rejoin record: fresh generation 1 stamped, interval re-opened.
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-echo0",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusActive,
		StartedAt:     time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		ResumedAt:     time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
		PodGeneration: 1,
	})

	sp := newPodCostSpawner()
	// Mark the session running so the REST view's status normalization
	// does not downgrade the live record's active status to paused for an
	// "unmanaged" session.
	sp.mu.Lock()
	sp.running["sess-gen-echo0"] = true
	sp.mu.Unlock()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// A late paused flush from the pre-upgrade pod: no echoed generation.
	putDaemonMeta(t, ts.URL, "sess-gen-echo0", sessions.Metadata{
		SessionID:   "sess-gen-echo0",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
	}, srv.tokens.Issue("sess-gen-echo0"))

	m := getSessionMeta(t, ts.URL, "sess-gen-echo0")
	if m.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active (the echo-0 flush from a replaced pre-upgrade pod must not transition)", m.Status)
	}
	if m.ResumedAt == "" {
		t.Fatal("ResumedAt cleared by the echo-0 flush, want the fresh interval preserved")
	}
	if m.ActiveSec != 0 {
		t.Fatalf("ActiveSec = %v, want 0 (the echo-0 flush must not accrue the new interval)", m.ActiveSec)
	}
	if m.PodGeneration != 1 {
		t.Fatalf("PodGeneration = %d, want the stored 1 preserved (hub-owned echo)", m.PodGeneration)
	}
}

// TestCurrentGenerationFlushSettles verifies the generation guard is
// additive: a flush whose echoed generation matches the stored one still
// drives the daemon-driven pause settle exactly as before issue #923.
func TestCurrentGenerationFlushSettles(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-current",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusActive,
		StartedAt:     time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		ResumedAt:     time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
		PodGeneration: 3,
	})

	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	putDaemonMeta(t, ts.URL, "sess-gen-current", sessions.Metadata{
		SessionID:     "sess-gen-current",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusPaused,
		PodGeneration: 3,
	}, srv.tokens.Issue("sess-gen-current"))

	m := getSessionMeta(t, ts.URL, "sess-gen-current")
	if m.Status != sessions.StatusPaused {
		t.Fatalf("status = %q, want paused (the current-generation pause flush must transition)", m.Status)
	}
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared by the settle", m.ResumedAt)
	}
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v, want ~3600 (the hour before the pause flush)", m.ActiveSec)
	}
	if m.PodGeneration != 3 {
		t.Fatalf("PodGeneration = %d, want the stored 3", m.PodGeneration)
	}
}

// TestLegacyGenerationFlushesUnchanged verifies backward compatibility:
// sessions with no stored generation (legacy rows) keep today's exact flush
// behavior, including when the daemon (already upgraded) echoes a generation
// the legacy row never stored.
func TestLegacyGenerationFlushesUnchanged(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		flushGen    int64
		wantSettles bool
	}{
		{name: "legacy row, legacy flush", flushGen: 0, wantSettles: true},
		{name: "legacy row, generation-echoing daemon", flushGen: 1, wantSettles: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			seedMeta(t, store, sessions.Metadata{
				SessionID: "sess-gen-legacy",
				Status:    sessions.StatusActive,
				StartedAt: time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
				ResumedAt: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
				// No stored generation: legacy row.
			})

			sp := newPodCostSpawner()
			srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
			ts := httptest.NewServer(srv.Routes())
			defer ts.Close()

			putDaemonMeta(t, ts.URL, "sess-gen-legacy", sessions.Metadata{
				SessionID:     "sess-gen-legacy",
				SessionKind:   sessions.KindInteractive,
				Status:        sessions.StatusPaused,
				PodGeneration: tc.flushGen,
			}, srv.tokens.Issue("sess-gen-legacy"))

			m := getSessionMeta(t, ts.URL, "sess-gen-legacy")
			if m.Status != sessions.StatusPaused {
				t.Fatalf("status = %q, want paused", m.Status)
			}
			if tc.wantSettles {
				if m.ResumedAt != "" {
					t.Fatalf("ResumedAt = %q, want cleared (legacy behavior unchanged)", m.ResumedAt)
				}
				if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
					t.Fatalf("ActiveSec = %v, want ~3600", m.ActiveSec)
				}
			}
			if m.PodGeneration != 0 {
				t.Fatalf("PodGeneration = %d, want the legacy 0 (a flush must not seed it)", m.PodGeneration)
			}
		})
	}
}

// TestFirstFlushDoesNotSeedGeneration verifies the hub-owned invariant: a
// first flush with no stored record must not seed a daemon-supplied
// generation (only the hub's create/fork/rejoin stamps own it).
func TestFirstFlushDoesNotSeedGeneration(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	putDaemonMeta(t, ts.URL, "sess-gen-first", sessions.Metadata{
		SessionID:     "sess-gen-first",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusActive,
		PodGeneration: 7,
	}, srv.tokens.Issue("sess-gen-first"))

	m := getSessionMeta(t, ts.URL, "sess-gen-first")
	if m.PodGeneration != 0 {
		t.Fatalf("PodGeneration = %d, want 0 (a first flush must not seed it)", m.PodGeneration)
	}
}

// TestCommitRejoinActiveStampsPodGeneration verifies the rejoin commit
// stamps the respawn's generation on the post-Spawn (freshPod) path and the
// live-pod fast path never regresses the stored generation.
func TestCommitRejoinActiveStampsPodGeneration(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-commit",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusPaused,
		StartedAt:     time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
		PodGeneration: 4,
	})
	srv := NewServer(Config{Store: store, Spawner: newPodCostSpawner(), Catalog: piconfig.DefaultCatalog()})
	ctx := context.Background()

	updated, err := srv.commitRejoinActive(ctx, "sess-gen-commit", nil, true, 5)
	if err != nil {
		t.Fatal(err)
	}
	if updated.PodGeneration != 5 {
		t.Fatalf("PodGeneration = %d after fresh-pod rejoin, want the respawn stamp 5", updated.PodGeneration)
	}

	// Fast path (podGen=0): stored generation untouched.
	fast, err := srv.commitRejoinActive(ctx, "sess-gen-commit", nil, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fast.PodGeneration != 5 {
		t.Fatalf("PodGeneration = %d after fast-path rejoin, want 5 preserved", fast.PodGeneration)
	}
}

// adoptedSpawner wraps podCostSpawner and reports adoption from SpawnFresh
// (issue #923): the spawn short-circuited onto an already-running pod
// instead of creating a fresh one (e.g. PodSpawner's live-pod preflight
// found a healthy pod after Running under-reported).
type adoptedSpawner struct{ *podCostSpawner }

func (a *adoptedSpawner) SpawnFresh(ctx context.Context, spec SpawnSpec) (string, bool, error) {
	ep, err := a.podCostSpawner.Spawn(ctx, spec)
	return ep, false, err
}

// TestRejoinAdoptedSpawnDoesNotBumpGeneration verifies the review follow-up
// for issue #923: the post-Spawn rejoin commit must only stamp the bumped
// pod generation when the spawn genuinely created a fresh pod. An adopted
// pod still runs its original SESSION_POD_GENERATION env, so bumping the
// stored generation would classify every one of its flushes as stale.
func TestRejoinAdoptedSpawnDoesNotBumpGeneration(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:     "sess-gen-adopt",
		SessionKind:   sessions.KindInteractive,
		Status:        sessions.StatusPaused,
		StartedAt:     time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		PodGeneration: 4,
	})

	srv := NewServer(Config{Store: store, Spawner: &adoptedSpawner{newPodCostSpawner()}, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-gen-adopt/rejoin", map[string]any{})
	if resp.StatusCode != 200 {
		t.Fatalf("rejoin status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()

	m := getSessionMeta(t, ts.URL, "sess-gen-adopt")
	if m.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active (the adopted pod is live)", m.Status)
	}
	if m.PodGeneration != 4 {
		t.Fatalf("PodGeneration = %d after an adopted respawn, want the stored 4 (an adopted pod never saw the bumped env generation)", m.PodGeneration)
	}
}

// TestMergeHubMetadataPreservesPodGeneration verifies PodGeneration is
// hub-owned across merges: a stale or empty daemon echo must not regress or
// wipe the stored generation.
func TestMergeHubMetadataPreservesPodGeneration(t *testing.T) {
	t.Parallel()
	existing := &sessions.Metadata{SessionID: "sess-923", Status: sessions.StatusActive, PodGeneration: 3}
	incoming := &sessions.Metadata{SessionID: "sess-923", Status: sessions.StatusPaused, PodGeneration: 1}
	mergeHubMetadata(incoming, existing, false)
	if incoming.PodGeneration != 3 {
		t.Fatalf("PodGeneration = %d, want the stored 3 (hub-owned echo)", incoming.PodGeneration)
	}
}
