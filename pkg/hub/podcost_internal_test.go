package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// podCostSpawner implements Spawner + PodRequestsProvider (issue #913) with a
// caller-controlled running set: Spawn marks the session running, Stop clears
// it. PodRequests reports a fixed reservation-shaped profile so tests can
// assert the stamp end to end.
type podCostSpawner struct {
	mu      sync.Mutex
	running map[string]bool
	epoch   atomic.Int64
	// endpoint overrides the URL returned by Endpoint (e.g. a fake daemon
	// httptest server); empty means a dead address.
	endpoint string
}

func newPodCostSpawner() *podCostSpawner {
	return &podCostSpawner{running: map[string]bool{}}
}

func (f *podCostSpawner) Spawn(_ context.Context, spec SpawnSpec) (string, error) {
	f.mu.Lock()
	f.running[spec.SessionID] = true
	f.mu.Unlock()
	f.epoch.Add(1)
	return fmt.Sprintf("http://127.0.0.1:%d", 9000+f.epoch.Load()%1000), nil
}

func (f *podCostSpawner) Endpoint(id string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.running[id] {
		if f.endpoint == "" {
			return "http://127.0.0.1:9", true
		}
		return f.endpoint, true
	}
	return "", false
}

func (f *podCostSpawner) Running(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running[id]
}

func (f *podCostSpawner) RunningSet(_ context.Context) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]bool, len(f.running))
	for id, r := range f.running {
		if r {
			out[id] = true
		}
	}
	return out, nil
}

func (f *podCostSpawner) WaitExit(context.Context, string) {}

func (f *podCostSpawner) Stop(_ context.Context, id string) error {
	f.mu.Lock()
	delete(f.running, id)
	f.mu.Unlock()
	return nil
}

func (f *podCostSpawner) CloseAll() error { return nil }

func (f *podCostSpawner) PodRequests(SpawnSpec) sessions.PodRequests {
	return sessions.PodRequests{CPUMillis: 1550, MemBytes: 2<<30 + 64<<20, EphemeralBytes: 4 << 30}
}

// TestMergeHubMetadataPreservesPodCostFields verifies PodRequests/ActiveSec/
// ResumedAt are hub-owned across daemon flushes: a flush may neither forge
// requests nor wipe (or re-open) the active-lifetime ledger.
func TestMergeHubMetadataPreservesPodCostFields(t *testing.T) {
	t.Parallel()
	existing := &sessions.Metadata{
		SessionID:   "sess-913",
		Status:      sessions.StatusActive,
		StartedAt:   "2026-01-01T00:00:00Z",
		PodRequests: &sessions.PodRequests{CPUMillis: 2050, MemBytes: 4 << 30, EphemeralBytes: 8 << 30},
		ActiveSec:   120.5,
		ResumedAt:   "2026-01-01T01:00:00Z",
	}
	incoming := &sessions.Metadata{
		SessionID:   "sess-913",
		Status:      sessions.StatusActive,
		PodRequests: &sessions.PodRequests{CPUMillis: 1, MemBytes: 1, EphemeralBytes: 1},
		ActiveSec:   999,
		ResumedAt:   "2026-02-02T00:00:00Z",
	}
	mergeHubMetadata(incoming, existing, false)
	if incoming.PodRequests == nil || incoming.PodRequests.CPUMillis != 2050 || incoming.PodRequests.MemBytes != 4<<30 || incoming.PodRequests.EphemeralBytes != 8<<30 {
		t.Fatalf("PodRequests = %+v, want the hub-stamped record", incoming.PodRequests)
	}
	if incoming.ActiveSec != 120.5 {
		t.Fatalf("ActiveSec = %v, want the hub-accrued ledger preserved", incoming.ActiveSec)
	}
	if incoming.ResumedAt != "2026-01-01T01:00:00Z" {
		t.Fatalf("ResumedAt = %q, want the hub-stamped interval start preserved", incoming.ResumedAt)
	}
}

// TestSettleActiveInterval covers the pod-running interval accounting:
// ResumedAt-path accrual, the one-shot StartedAt fallback for legacy
// sessions, idempotence against duplicate pause/close signals, the
// negative-interval clamp, and the unparseable-stamp drop.
func TestSettleActiveInterval(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("resumed path accrues and clears", func(t *testing.T) {
		m := &sessions.Metadata{ActiveSec: 10, ResumedAt: now.Add(-2 * time.Hour).Format(time.RFC3339)}
		settleActiveInterval(m, now)
		if m.ActiveSec != 10+7200 {
			t.Fatalf("ActiveSec = %v, want 7210", m.ActiveSec)
		}
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want cleared", m.ResumedAt)
		}
		// Idempotent: a duplicate signal (late daemon flush + hub handler)
		// is a no-op once ResumedAt is cleared and no new interval opened.
		settleActiveInterval(m, now.Add(time.Hour))
		if m.ActiveSec != 10+7200 {
			t.Fatalf("ActiveSec after duplicate settle = %v, want unchanged 7210", m.ActiveSec)
		}
	})

	t.Run("legacy StartedAt fallback accrues once", func(t *testing.T) {
		m := &sessions.Metadata{StartedAt: now.Add(-time.Hour).Format(time.RFC3339)}
		settleActiveInterval(m, now)
		if m.ActiveSec != 3600 {
			t.Fatalf("ActiveSec = %v, want 3600 (StartedAt fallback)", m.ActiveSec)
		}
		settleActiveInterval(m, now.Add(time.Hour))
		if m.ActiveSec != 3600 {
			t.Fatalf("ActiveSec after duplicate settle = %v, want unchanged 3600 (fallback is one-shot)", m.ActiveSec)
		}
	})

	t.Run("negative interval clamps to zero", func(t *testing.T) {
		m := &sessions.Metadata{ResumedAt: now.Add(time.Hour).Format(time.RFC3339)}
		settleActiveInterval(m, now)
		if m.ActiveSec != 0 {
			t.Fatalf("ActiveSec = %v, want 0 (clamped)", m.ActiveSec)
		}
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want cleared", m.ResumedAt)
		}
	})

	t.Run("unparseable stamp is dropped without accruing", func(t *testing.T) {
		m := &sessions.Metadata{ResumedAt: "not-a-timestamp"}
		settleActiveInterval(m, now)
		if m.ActiveSec != 0 || m.ResumedAt != "" {
			t.Fatalf("meta = %+v, want dropped stamp and zero accrual", m)
		}
	})

	t.Run("nil meta is a no-op", func(t *testing.T) {
		settleActiveInterval(nil, now)
	})
}

// waitForStatus polls GET /api/sessions/{id} until the status matches want.
func waitForStatus(t *testing.T, url, id string, want sessions.Status) sessions.Metadata {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var m sessions.Metadata
	for time.Now().Before(deadline) {
		resp, err := http.Get(url + "/api/sessions/" + id)
		if err == nil {
			_ = json.NewDecoder(resp.Body).Decode(&m)
			_ = resp.Body.Close()
			if m.Status == want {
				return m
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session %s status %q (last %q)", id, want, m.Status)
	return m
}

func getSessionMeta(t *testing.T, url, id string) sessions.Metadata {
	t.Helper()
	resp, err := http.Get(url + "/api/sessions/" + id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var m sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	return m
}

func putDaemonMeta(t *testing.T, url, id string, meta sessions.Metadata, tok string) {
	t.Helper()
	b, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPut, url+"/internal/sessions/"+id+"/objects/metadata.json", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("daemon flush status = %d, want 200", resp.StatusCode)
	}
}

// postArchiveMeta POSTs an archive-update payload (terminal or active) to
// /internal/archive with the sink token.
func postArchiveMeta(t *testing.T, url, metaJSON string) {
	t.Helper()
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, err := mw.CreateFormFile("metadata", "metadata.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write([]byte(metaJSON)); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, url+"/internal/archive", &form)
	req.Header.Set("Authorization", "Bearer sink-tok")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("archive status = %d", resp.StatusCode)
	}
}

// TestPodRequestsAndActiveIntervalLifecycle exercises the full hub-side
// costing flow over the HTTP surface: spawn stamps PodRequests + ResumedAt,
// daemon flushes preserve them, pause settles the interval, rejoin re-opens
// it, and close settles again without double-counting.
func TestPodRequestsAndActiveIntervalLifecycle(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newPodCostSpawner()

	// Fake daemon: /api/pause and /api/close "exit" the sandbox by clearing
	// the spawner's running set, mirroring the real daemon shutdown. Close
	// additionally flushes closed metadata through the hub's ingest surface
	// (like the real daemon's terminal upload).
	var hubBase string
	var srv *Server
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/pause" || r.URL.Path == "/api/close" {
			sp.mu.Lock()
			var ids []string
			for k := range sp.running {
				ids = append(ids, k)
				delete(sp.running, k)
			}
			sp.mu.Unlock()
			if r.URL.Path == "/api/close" {
				for _, id := range ids {
					b, serr := store.Get(context.Background(), sessions.MetadataKey(id))
					if serr != nil {
						continue
					}
					var sess sessions.Metadata
					if json.Unmarshal(b, &sess) != nil {
						continue
					}
					sess.Status = sessions.StatusClosed
					sess.EndedAt = time.Now().UTC().Format(time.RFC3339)
					out, _ := json.Marshal(&sess)
					req, _ := http.NewRequest(http.MethodPut, hubBase+"/internal/sessions/"+id+"/objects/metadata.json", bytes.NewReader(out))
					req.Header.Set("Authorization", "Bearer "+srv.tokens.Issue(id))
					req.Header.Set("Content-Type", "application/json")
					if resp, perr := http.DefaultClient.Do(req); perr == nil {
						_ = resp.Body.Close()
					}
				}
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"success":true}`))
	}))
	defer daemon.Close()
	sp.endpoint = daemon.URL

	srv = NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()
	hubBase = ts.URL

	// 1. CREATE → provision stamps PodRequests + opens the interval.
	resp := postJSONRaw(t, ts.URL+"/api/sessions", map[string]any{"name": "costing", "toolchain": "golang"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d", resp.StatusCode)
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	waitForStatus(t, ts.URL, id, sessions.StatusActive)

	m := getSessionMeta(t, ts.URL, id)
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 1550 || m.PodRequests.MemBytes != 2<<30+64<<20 || m.PodRequests.EphemeralBytes != 4<<30 {
		t.Fatalf("spawn did not stamp PodRequests: %+v", m.PodRequests)
	}
	if m.ResumedAt == "" {
		t.Fatal("spawn did not stamp ResumedAt")
	}
	resumedAfterSpawn := m.ResumedAt

	// 2. A daemon flush may not forge or wipe the hub-owned fields.
	tok := srv.tokens.Issue(id)
	putDaemonMeta(t, ts.URL, id, sessions.Metadata{
		SessionID: id, Status: sessions.StatusActive,
		PodRequests: &sessions.PodRequests{CPUMillis: 1}, ActiveSec: 4242, ResumedAt: "2020-01-01T00:00:00Z",
	}, tok)
	m = getSessionMeta(t, ts.URL, id)
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 1550 {
		t.Fatalf("daemon flush forged PodRequests: %+v", m.PodRequests)
	}
	if m.ResumedAt != resumedAfterSpawn {
		t.Fatalf("ResumedAt = %q, want the hub stamp %q preserved", m.ResumedAt, resumedAfterSpawn)
	}

	// 3. PAUSE settles the interval: wait past the second boundary so the
	// accrual is visible at RFC3339 (second) precision.
	time.Sleep(1100 * time.Millisecond)
	if r := postJSONRaw(t, ts.URL+"/api/sessions/"+id+"/pause", map[string]any{}); r.StatusCode != http.StatusOK {
		bb, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		t.Fatalf("pause status = %d: %s", r.StatusCode, string(bb))
	} else {
		_ = r.Body.Close()
	}
	m = getSessionMeta(t, ts.URL, id)
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared after pause", m.ResumedAt)
	}
	if m.ActiveSec < 1 {
		t.Fatalf("ActiveSec = %v, want >= 1 after pause", m.ActiveSec)
	}
	activeAfterPause := m.ActiveSec

	// 4. REJOIN re-opens a fresh interval without touching the ledger.
	if r := postJSONRaw(t, ts.URL+"/api/sessions/"+id+"/rejoin", map[string]any{}); r.StatusCode != http.StatusOK {
		t.Fatalf("rejoin status = %d", r.StatusCode)
	} else {
		_ = r.Body.Close()
	}
	waitForStatus(t, ts.URL, id, sessions.StatusActive)
	m = getSessionMeta(t, ts.URL, id)
	if m.ResumedAt == "" {
		t.Fatal("rejoin did not stamp ResumedAt")
	}
	if m.ActiveSec != activeAfterPause {
		t.Fatalf("ActiveSec = %v, want unchanged %v after rejoin", m.ActiveSec, activeAfterPause)
	}
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 1550 {
		t.Fatalf("rejoin lost PodRequests: %+v", m.PodRequests)
	}

	// 5. CLOSE settles the second interval on top of the first.
	time.Sleep(1100 * time.Millisecond)
	if r := postJSONRaw(t, ts.URL+"/api/sessions/"+id+"/close", map[string]any{}); r.StatusCode != http.StatusOK {
		t.Fatalf("close status = %d", r.StatusCode)
	} else {
		_ = r.Body.Close()
	}
	m = getSessionMeta(t, ts.URL, id)
	if m.Status != sessions.StatusClosed {
		t.Fatalf("status = %q, want closed", m.Status)
	}
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared after close", m.ResumedAt)
	}
	if m.ActiveSec < activeAfterPause+1 {
		t.Fatalf("ActiveSec = %v, want >= %v after close", m.ActiveSec, activeAfterPause+1)
	}
}

// TestDaemonPausedFlushSettlesInterval verifies the ingest-side settle: a
// daemon-driven paused flush accrues the open interval exactly once, and a
// duplicate paused flush does not double-count.
func TestDaemonPausedFlushSettlesInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-paused-flush",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		StartedAt:   time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		ResumedAt:   time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
	})

	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	tok := srv.tokens.Issue("sess-paused-flush")
	putDaemonMeta(t, ts.URL, "sess-paused-flush", sessions.Metadata{
		SessionID: "sess-paused-flush", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
	}, tok)

	m := getSessionMeta(t, ts.URL, "sess-paused-flush")
	if m.Status != sessions.StatusPaused {
		t.Fatalf("status = %q, want paused", m.Status)
	}
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared by the paused flush", m.ResumedAt)
	}
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v, want ~3600 (the hour before the paused flush)", m.ActiveSec)
	}

	// Duplicate paused flush: no double-counting.
	putDaemonMeta(t, ts.URL, "sess-paused-flush", sessions.Metadata{
		SessionID: "sess-paused-flush", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
	}, tok)
	m2 := getSessionMeta(t, ts.URL, "sess-paused-flush")
	if m2.ActiveSec < 3599 || m2.ActiveSec > 3601 {
		t.Fatalf("ActiveSec after duplicate paused flush = %v, want unchanged ~3600", m2.ActiveSec)
	}
}

// TestArchiveDerivesActiveSecForAutomatedSessions verifies the archive ingest
// path: automated sessions derive ActiveSec from the StartedAt/EndedAt span,
// an explicit pod_requests payload stamps PodRequests, and re-archives that
// omit it preserve the stamped record.
func TestArchiveDerivesActiveSecForAutomatedSessions(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store, Catalog: piconfig.DefaultCatalog(), ArchiveSinkToken: "sink-tok"})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	postArchive := func(t *testing.T, sessionID, kind, metaJSON string) {
		t.Helper()
		postArchiveMeta(t, ts.URL, metaJSON)
	}

	// Automated session with a 1h span and explicit pod_requests.
	postArchive(t, "sess-arc-913", "review", `{"session_id":"sess-arc-913","session_kind":"review","session_name":"arc","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T01:00:00Z","end_reason":"closed","pod_requests":{"cpu_millis":3000,"mem_bytes":8589934592,"ephemeral_bytes":8589934592}}`)
	m := getSessionMeta(t, ts.URL, "sess-arc-913")
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v, want ~3600 (derived from the archive span)", m.ActiveSec)
	}
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 3000 || m.PodRequests.MemBytes != 8589934592 || m.PodRequests.EphemeralBytes != 8589934592 {
		t.Fatalf("PodRequests = %+v, want the archive payload stamped", m.PodRequests)
	}

	// Re-archive without pod_requests: the stamped record is preserved.
	postArchive(t, "sess-arc-913", "review", `{"session_id":"sess-arc-913","session_kind":"review","session_name":"arc","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T01:00:00Z","end_reason":"closed"}`)
	m = getSessionMeta(t, ts.URL, "sess-arc-913")
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 3000 {
		t.Fatalf("re-archive wiped PodRequests: %+v", m.PodRequests)
	}
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v after re-archive, want preserved ~3600", m.ActiveSec)
	}

	// Non-automated archived session: no lifetime derivation.
	postArchive(t, "sess-planner-913", "planner", `{"session_id":"sess-planner-913","session_kind":"planner","session_name":"pl","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T01:00:00Z","end_reason":"closed"}`)
	m = getSessionMeta(t, ts.URL, "sess-planner-913")
	if m.ActiveSec != 0 {
		t.Fatalf("ActiveSec = %v, want 0 (derivation is automated-only)", m.ActiveSec)
	}
}

// TestRearchiveTerminalUpdateClosesOpenInterval verifies the terminal archive
// path never persists a dangling open interval: an automated record with a
// hub-stamped ResumedAt (provisionSession stamps it for every spawned
// session) re-archived terminally drops the interval instead of restoring it
// (the derivation already covers the full span), and a non-automated record
// settles the preserved interval at EndedAt on top of the ledger.
func TestRearchiveTerminalUpdateClosesOpenInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store, Catalog: piconfig.DefaultCatalog(), ArchiveSinkToken: "sink-tok"})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	t.Run("automated drops the preserved interval", func(t *testing.T) {
		seedMeta(t, store, sessions.Metadata{
			SessionID:   "sess-arc-open-auto",
			SessionKind: sessions.KindReview,
			Status:      sessions.StatusActive,
			StartedAt:   "2026-01-01T00:00:00Z",
			ResumedAt:   "2026-01-01T00:10:00Z",
		})
		postArchiveMeta(t, ts.URL, `{"session_id":"sess-arc-open-auto","session_kind":"review","session_name":"arc","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T01:00:00Z","end_reason":"closed"}`)
		m := getSessionMeta(t, ts.URL, "sess-arc-open-auto")
		if m.Status != sessions.StatusClosed {
			t.Fatalf("status = %q, want closed", m.Status)
		}
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want cleared (no dangling interval on a closed record)", m.ResumedAt)
		}
		if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
			t.Fatalf("ActiveSec = %v, want ~3600 (derived span), not the span plus the open interval", m.ActiveSec)
		}
	})

	t.Run("non-automated settles the preserved interval at EndedAt", func(t *testing.T) {
		seedMeta(t, store, sessions.Metadata{
			SessionID:   "sess-arc-open-na",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			StartedAt:   "2026-01-01T00:00:00Z",
			ResumedAt:   "2026-01-01T00:30:00Z",
			ActiveSec:   100,
		})
		postArchiveMeta(t, ts.URL, `{"session_id":"sess-arc-open-na","session_kind":"interactive","session_name":"na","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T01:00:00Z","end_reason":"closed"}`)
		m := getSessionMeta(t, ts.URL, "sess-arc-open-na")
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want cleared", m.ResumedAt)
		}
		if m.ActiveSec < 1899 || m.ActiveSec > 1901 {
			t.Fatalf("ActiveSec = %v, want ~1900 (100 ledger + the 00:30..01:00 interval)", m.ActiveSec)
		}
	})
}

// TestNeedsAttentionIdlePauseFlushSettlesInterval verifies the ingest settle
// gates on the daemon's raw pre-merge status: a needs-attention session whose
// daemon idle-pauses (mergeHubMetadata preserves needs-attention across the
// flush) still settles the open pod interval — otherwise nothing would ever
// close it (the daemon is gone and ReconcileActiveSandboxes only sweeps
// active sessions).
func TestNeedsAttentionIdlePauseFlushSettlesInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-na-idle",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusNeedsAttention,
		StartedAt:   time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
		ResumedAt:   time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
	})

	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	putDaemonMeta(t, ts.URL, "sess-na-idle", sessions.Metadata{
		SessionID: "sess-na-idle", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused,
	}, srv.tokens.Issue("sess-na-idle"))

	m := getSessionMeta(t, ts.URL, "sess-na-idle")
	if m.Status != sessions.StatusNeedsAttention {
		t.Fatalf("status = %q, want needs-attention preserved across the flush", m.Status)
	}
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared by the raw paused flush", m.ResumedAt)
	}
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v, want ~3600 (the hour before the idle-pause flush)", m.ActiveSec)
	}
}

// TestReconcileStartingSurvivorStampsPodRequests verifies the pod-survived
// recovery branch of ReconcileStartingSessions re-stamps PodRequests: a
// session recovered from a hub restart mid-provision would otherwise stay
// Active with no reservation-cost data until a later pause/rejoin cycle.
func TestReconcileStartingSurvivorStampsPodRequests(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sp := newPodCostSpawner()
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})

	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-rec-913",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusStarting,
		StartedAt:   old,
		UpdatedAt:   old,
		Toolchain:   "golang",
		Size:        "small",
	})
	if _, err := sp.Spawn(context.Background(), SpawnSpec{SessionID: "sess-rec-913"}); err != nil {
		t.Fatal(err)
	}

	srv.ReconcileStartingSessions(0)

	m, err := srv.state.Get(context.Background(), "sess-rec-913")
	if err != nil {
		t.Fatal(err)
	}
	if m.Status != sessions.StatusActive {
		t.Fatalf("status = %q, want active", m.Status)
	}
	if m.ResumedAt != old {
		t.Fatalf("ResumedAt = %q, want the back-filled StartedAt %q", m.ResumedAt, old)
	}
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 1550 {
		t.Fatalf("PodRequests = %+v, want the spawner-reported stamp", m.PodRequests)
	}
}

// TestReconcileActiveSweepSettlesNeedsAttentionDanglingInterval verifies the
// pod-gone sweep settles the dangling interval of needs-attention sessions
// whose pod disappeared without a daemon flush (SIGKILL/eviction/node loss):
// the badge is kept, the interval is settled, and a repeated sweep is an
// idempotent no-op (no per-tick churn).
func TestReconcileActiveSweepSettlesNeedsAttentionDanglingInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-na-podgone",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusNeedsAttention,
		StartedAt:   time.Now().UTC().Add(-3 * time.Hour).Format(time.RFC3339),
		ResumedAt:   time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
	})

	sp := newPodCostSpawner() // no live pods
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	srv.ReconcileActiveSandboxes(0)

	m := getSessionMeta(t, ts.URL, "sess-na-podgone")
	if m.Status != sessions.StatusNeedsAttention {
		t.Fatalf("status = %q, want the needs-attention badge kept", m.Status)
	}
	if m.ResumedAt != "" {
		t.Fatalf("ResumedAt = %q, want cleared by the pod-gone sweep", m.ResumedAt)
	}
	if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
		t.Fatalf("ActiveSec = %v, want ~3600 (the hour before the pod vanished)", m.ActiveSec)
	}

	// Second sweep: the interval is already closed — idempotent, no churn.
	before := getSessionMeta(t, ts.URL, "sess-na-podgone")
	srv.ReconcileActiveSandboxes(0)
	after := getSessionMeta(t, ts.URL, "sess-na-podgone")
	if after.ActiveSec != before.ActiveSec || after.UpdatedAt != before.UpdatedAt {
		t.Fatalf("repeat sweep churned the record: ActiveSec %v→%v, UpdatedAt %q→%q", before.ActiveSec, after.ActiveSec, before.UpdatedAt, after.UpdatedAt)
	}
}

// TestReconcileActiveSweepDowngradesActiveSession verifies the pre-existing
// active → paused downgrade still settles and downgrades after the
// needs-attention sweep extension.
func TestReconcileActiveSweepDowngradesActiveSession(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-active-podgone",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		StartedAt:   time.Now().UTC().Add(-3 * time.Hour).Format(time.RFC3339),
		ResumedAt:   time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
	})

	sp := newPodCostSpawner() // no live pods
	srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	srv.ReconcileActiveSandboxes(0)

	m := getSessionMeta(t, ts.URL, "sess-active-podgone")
	if m.Status != sessions.StatusPaused {
		t.Fatalf("status = %q, want paused", m.Status)
	}
	if m.ResumedAt != "" || m.ActiveSec < 7199 || m.ActiveSec > 7201 {
		t.Fatalf("interval not settled: ResumedAt=%q ActiveSec=%v, want cleared and ~7200", m.ResumedAt, m.ActiveSec)
	}
}

// TestCommitRejoinRestampsDanglingInterval verifies the post-Spawn rejoin
// commit (freshPod) re-stamps an interval a crashed pod left dangling, while
// the live-pod fast path keeps an already-open interval.
func TestCommitRejoinRestampsDanglingInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stale := "2026-01-01T00:00:00Z"
	for _, sess := range []sessions.Metadata{
		{SessionID: "sess-rejoin-fresh", SessionKind: sessions.KindInteractive, Status: sessions.StatusNeedsAttention, StartedAt: "2025-12-31T00:00:00Z", ResumedAt: stale},
		{SessionID: "sess-rejoin-fast", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive, StartedAt: "2025-12-31T00:00:00Z", ResumedAt: stale},
	} {
		seedMeta(t, store, sess)
	}
	srv := NewServer(Config{Store: store, Spawner: newPodCostSpawner(), Catalog: piconfig.DefaultCatalog()})
	ctx := context.Background()

	fresh, err := srv.commitRejoinActive(ctx, "sess-rejoin-fresh", nil, true, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ResumedAt == stale || fresh.ResumedAt == "" {
		t.Fatalf("fresh-pod rejoin ResumedAt = %q, want re-stamped (not the dangling %q)", fresh.ResumedAt, stale)
	}
	if fresh.Status != sessions.StatusActive || !fresh.Running {
		t.Fatalf("rejoin did not commit the active transition: %+v", fresh)
	}

	fast, err := srv.commitRejoinActive(ctx, "sess-rejoin-fast", nil, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	if fast.ResumedAt != stale {
		t.Fatalf("live-pod fast path ResumedAt = %q, want the already-open interval %q preserved", fast.ResumedAt, stale)
	}
}

// TestSettingsRetargetSettlesNeedsAttentionInterval verifies the persisted
// needs-attention → paused flips in handleUpdateSettings (the linkage-only
// repo retarget and the full-path PR retarget) settle the open interval when
// the pod is not running, so the downtime gap is never folded into ActiveSec.
func TestSettingsRetargetSettlesNeedsAttentionInterval(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		id   string
		body map[string]any
		seed func(startedAt, resumedAt string) sessions.Metadata
	}{
		{
			name: "linkage-only repo retarget",
			id:   "sess-retarget-repo",
			body: map[string]any{"repo": "o/new"},
			seed: func(startedAt, resumedAt string) sessions.Metadata {
				return sessions.Metadata{SessionID: "sess-retarget-repo", SessionKind: sessions.KindInteractive, Status: sessions.StatusNeedsAttention, Repo: "o/old", StartedAt: startedAt, ResumedAt: resumedAt}
			},
		},
		{
			name: "full-path PR retarget",
			id:   "sess-retarget-pr",
			body: map[string]any{"pr_number": float64(42)},
			seed: func(startedAt, resumedAt string) sessions.Metadata {
				return sessions.Metadata{SessionID: "sess-retarget-pr", SessionKind: sessions.KindInteractive, Status: sessions.StatusNeedsAttention, Repo: "o/repo", PRNumber: 7, StartedAt: startedAt, ResumedAt: resumedAt}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			seedMeta(t, store, tc.seed(
				time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339),
				time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
			))

			sp := newPodCostSpawner() // pod not running
			srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
			ts := httptest.NewServer(srv.Routes())
			defer ts.Close()

			resp := postJSONRaw(t, ts.URL+"/api/sessions/"+tc.id+"/settings", tc.body)
			if resp.StatusCode != http.StatusOK {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				t.Fatalf("settings status = %d (body %s)", resp.StatusCode, b)
			}
			_ = resp.Body.Close()

			m := getSessionMeta(t, ts.URL, tc.id)
			if m.Status != sessions.StatusPaused {
				t.Fatalf("status = %q, want paused", m.Status)
			}
			if m.ResumedAt != "" {
				t.Fatalf("ResumedAt = %q, want cleared by the retarget settle", m.ResumedAt)
			}
			if m.ActiveSec < 3599 || m.ActiveSec > 3601 {
				t.Fatalf("ActiveSec = %v, want ~3600 (the hour before the pod vanished)", m.ActiveSec)
			}
		})
	}
}

// forkHookSpawner wraps podCostSpawner with a hook that fires inside Spawn
// (before the pod is marked running), simulating a hub-owned metadata write
// committed during the fork's Spawn window (PR #916 review): the fork's
// post-spawn stamp must not clobber it.
type forkHookSpawner struct {
	*podCostSpawner
	mu       sync.Mutex
	onSpawn  func(id string)
	spawnErr error
	hookID   string
}

func (f *forkHookSpawner) Spawn(ctx context.Context, spec SpawnSpec) (string, error) {
	f.mu.Lock()
	f.hookID = spec.SessionID
	f.mu.Unlock()
	if f.onSpawn != nil {
		f.onSpawn(spec.SessionID)
	}
	if f.spawnErr != nil {
		return "", f.spawnErr
	}
	return f.podCostSpawner.Spawn(ctx, spec)
}

// failUpdateStateStore wraps a SessionStateStore and fails Update calls when
// armed, simulating a transient store failure during the fork's post-spawn
// stamp (PR #916 review): the healthy pod must stay running.
type failUpdateStateStore struct {
	state.SessionStateStore
	mu       sync.Mutex
	failNext bool
}

func (f *failUpdateStateStore) arm() {
	f.mu.Lock()
	f.failNext = true
	f.mu.Unlock()
}

func (f *failUpdateStateStore) Update(ctx context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	f.mu.Lock()
	fail := f.failNext
	f.mu.Unlock()
	if fail {
		return nil, fmt.Errorf("transient store failure")
	}
	return f.SessionStateStore.Update(ctx, id, fn)
}

// TestForkPostSpawnStampDoesNotResurrectClosedSession verifies the fork's
// post-spawn active-interval stamp commits through the guarded Update: a
// session closed during the Spawn window stays closed (EndedAt/EndReason
// preserved, no ResumedAt/PodRequests stamp), the fork aborts with 409, and
// the just-spawned pod is stopped instead of orphaned (PR #916 review). A
// transient stamp failure is distinct: it leaves the healthy pod running and
// never broadcasts the stale pre-spawn snapshot. The spawn-error path gets
// the same guard.
func TestForkPostSpawnStampDoesNotResurrectClosedSession(t *testing.T) {
	t.Parallel()
	newClosedSrc := func(t *testing.T) *sessions.DirStore {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedMeta(t, store, sessions.Metadata{
			SessionID: "sess-fork-close-src", SessionKind: sessions.KindInteractive,
			Status: sessions.StatusClosed, Toolchain: "golang", Size: sessions.SizeSmall,
		})
		return store
	}
	closeMidSpawn := func(srvRef **Server) func(string) {
		return func(id string) {
			// A concurrent close commits mid-spawn, after the fork's
			// creation-time save.
			srv := *srvRef
			if _, uerr := srv.state.Update(context.Background(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
				if existing == nil {
					return nil, nil
				}
				existing.Status = sessions.StatusClosed
				existing.EndedAt = "2026-01-01T00:00:00Z"
				existing.EndReason = "closed"
				return existing, nil
			}); uerr != nil {
				t.Errorf("hook update: %v", uerr)
			}
		}
	}
	assertClosedNotResurrected := func(t *testing.T, url, forkID string) {
		t.Helper()
		m := getSessionMeta(t, url, forkID)
		if m.Status != sessions.StatusClosed {
			t.Fatalf("status = %q, want closed (not resurrected)", m.Status)
		}
		if m.EndedAt != "2026-01-01T00:00:00Z" || m.EndReason != "closed" {
			t.Fatalf("terminal fields clobbered: EndedAt=%q EndReason=%q", m.EndedAt, m.EndReason)
		}
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want unstamped on a closed fork", m.ResumedAt)
		}
		if m.PodRequests != nil {
			t.Fatalf("PodRequests = %+v, want unstamped on a closed fork", m.PodRequests)
		}
	}

	t.Run("spawn succeeds", func(t *testing.T) {
		t.Parallel()
		store := newClosedSrc(t)
		sp := &forkHookSpawner{podCostSpawner: newPodCostSpawner()}
		var srv *Server
		sp.onSpawn = closeMidSpawn(&srv)
		srv = NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-close-src/fork", map[string]any{})
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusConflict {
			t.Fatalf("fork status = %d, want 409: %s", resp.StatusCode, string(b))
		}
		forkID := sp.lastForkID(t)
		if sp.Running(forkID) {
			t.Fatal("fork pod still running after mid-spawn close: orphan not stopped")
		}
		assertClosedNotResurrected(t, ts.URL, forkID)
	})

	t.Run("spawn fails", func(t *testing.T) {
		t.Parallel()
		store := newClosedSrc(t)
		sp := &forkHookSpawner{podCostSpawner: newPodCostSpawner(), spawnErr: fmt.Errorf("boom")}
		var srv *Server
		sp.onSpawn = closeMidSpawn(&srv)
		srv = NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-close-src/fork", map[string]any{})
		code := resp.StatusCode
		_ = resp.Body.Close()
		if code != http.StatusBadGateway {
			t.Fatalf("fork status = %d, want 502", code)
		}
		assertClosedNotResurrected(t, ts.URL, sp.lastForkID(t))
	})

	t.Run("transient update error keeps pod running", func(t *testing.T) {
		t.Parallel()
		store := newClosedSrc(t)
		ss := &failUpdateStateStore{SessionStateStore: state.NewBlobStateStore(store)}
		sp := &forkHookSpawner{podCostSpawner: newPodCostSpawner()}
		sp.onSpawn = func(string) { ss.arm() }
		srv := NewServer(Config{Store: store, Spawner: sp, StateStore: ss, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-close-src/fork", map[string]any{})
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("fork status = %d, want 201: %s", resp.StatusCode, string(b))
		}
		forkID := sp.lastForkID(t)
		if !sp.Running(forkID) {
			t.Fatal("fork pod stopped on transient stamp failure; healthy pod must stay running")
		}
		m := getSessionMeta(t, ts.URL, forkID)
		if m.Status != sessions.StatusActive {
			t.Fatalf("status = %q, want active on a transient stamp failure", m.Status)
		}
		if m.ResumedAt != "" {
			t.Fatalf("ResumedAt = %q, want unstamped when the stamp update failed transiently", m.ResumedAt)
		}
	})
}

// lastForkID returns the session id handed to the spawn hook.
func (f *forkHookSpawner) lastForkID(t *testing.T) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hookID == "" {
		t.Fatal("spawn hook never ran")
	}
	return f.hookID
}

// TestForkPostSpawnStampPreservesConcurrentHubWrites verifies the fork's
// post-spawn stamp is a guarded read-modify-write: an ActiveSec accrual (and
// other hub-owned fields) committed during the Spawn window survives, and the
// fork still gets its ResumedAt/PodRequests stamp on top (PR #916 review —
// a blind Save of the pre-spawn snapshot wiped the lifetime ledger).
func TestForkPostSpawnStampPreservesConcurrentHubWrites(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID: "sess-fork-race-src", SessionKind: sessions.KindInteractive,
		Status: sessions.StatusClosed, Toolchain: "golang", Size: sessions.SizeSmall,
	})
	sp := &forkHookSpawner{podCostSpawner: newPodCostSpawner()}
	var srv *Server
	sp.onSpawn = func(id string) {
		// An intervening settle accrues lifetime on the fork's record.
		if _, uerr := srv.state.Update(context.Background(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, nil
			}
			existing.ActiveSec += 120
			existing.IssueNumber = 42
			return existing, nil
		}); uerr != nil {
			t.Errorf("hook update: %v", uerr)
		}
	}
	srv = NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-race-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	m := getSessionMeta(t, ts.URL, forked.SessionID)
	if m.ActiveSec != 120 {
		t.Fatalf("ActiveSec = %v, want the intervening accrual (120) preserved", m.ActiveSec)
	}
	if m.IssueNumber != 42 {
		t.Fatalf("IssueNumber = %v, want the concurrent hub write (42) preserved", m.IssueNumber)
	}
	if m.ResumedAt == "" {
		t.Fatal("fork post-spawn stamp did not open the active interval")
	}
	if m.PodRequests == nil || m.PodRequests.CPUMillis != 1550 {
		t.Fatalf("fork did not stamp PodRequests: %+v", m.PodRequests)
	}
	if m.Status != sessions.StatusActive || !m.Running {
		t.Fatalf("status/running = %q/%v, want active/true", m.Status, m.Running)
	}
}
