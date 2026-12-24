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
