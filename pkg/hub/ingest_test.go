package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestDaemonFlushBranchGuard verifies the hub-side merge: an updated branch
// from a daemon flush is accepted for sessions without an explicitly linked
// PRNumber, but is rejected when the hub already has an explicitly linked PR
// targeting a different branch (the linked PR's head branch wins). HeadSHA
// updates freely.
func TestDaemonFlushBranchGuard(t *testing.T) {
	t.Parallel()
	metaRef := func(id string, pr int, branch string) sessions.Metadata {
		return sessions.Metadata{
			SessionID:   id,
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      branch,
			PRNumber:    pr,
			HeadSHA:     "oldsha",
		}
	}

	cases := []struct {
		name        string
		seed        sessions.Metadata
		flushBranch string
		wantBranch  string
		wantHeadSHA string
		autoLinked  bool
	}{
		{
			name:        "no PRNumber: branch is accepted",
			seed:        metaRef("sess-ing-a", 0, "feat/old"),
			flushBranch: "feat/new",
			wantBranch:  "feat/new",
			wantHeadSHA: "newsha",
		},
		{
			name:        "same branch: branch update accepted",
			seed:        metaRef("sess-ing-b", 9, "feat/base"),
			flushBranch: "feat/base",
			wantBranch:  "feat/base",
			wantHeadSHA: "newsha",
		},
		{
			name:        "linked PR on different branch: kept",
			seed:        metaRef("sess-ing-c", 42, "feat/linked"),
			flushBranch: "feat/changed",
			wantBranch:  "feat/linked",
			wantHeadSHA: "newsha", // HeadSHA updates freely
		},
		{
			name:        "auto-linked PR on different branch: live branch wins",
			seed:        metaRef("sess-ing-d", 42, "feat/linked"),
			flushBranch: "feat/changed",
			wantBranch:  "feat/changed",
			wantHeadSHA: "newsha",
			autoLinked:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			seed := tc.seed
			seed.PRAutoLinked = tc.autoLinked
			seedSessionMeta(t, store, seed)

			srv := hub.NewServer(hub.Config{
				Store: store,
				TokenLookup: func(id string) (string, bool) {
					if id == tc.seed.SessionID {
						return "tok-ing", true
					}
					return "", false
				},
			})
			ts := httptest.NewServer(srv.Routes())
			defer ts.Close()

			body := sessions.Metadata{
				SessionID:   tc.seed.SessionID,
				SessionKind: sessions.KindInteractive,
				Status:      sessions.StatusActive,
				Repo:        "wrossmorrow/k8s-agents",
				Branch:      tc.flushBranch,
				HeadSHA:     "newsha",
			}
			b, _ := json.Marshal(body)
			req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+tc.seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
			req.Header.Set("Authorization", "Bearer tok-ing")
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("ingest status = %d", resp.StatusCode)
			}

			gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(tc.seed.SessionID))
			if err != nil {
				t.Fatal(err)
			}
			var got sessions.Metadata
			_ = json.Unmarshal(gotBytes, &got)
			if got.Branch != tc.wantBranch {
				t.Fatalf("branch = %q, want %q", got.Branch, tc.wantBranch)
			}
			if got.HeadSHA != tc.wantHeadSHA {
				t.Fatalf("head sha = %q, want %q", got.HeadSHA, tc.wantHeadSHA)
			}
			if tc.seed.PRNumber > 0 && got.PRNumber != tc.seed.PRNumber {
				t.Fatalf("PRNumber = %d, want retained %d", got.PRNumber, tc.seed.PRNumber)
			}
			if got.PRAutoLinked != tc.autoLinked {
				t.Fatalf("PRAutoLinked = %t, want %t", got.PRAutoLinked, tc.autoLinked)
			}
		})
	}
}

// TestDaemonFlushPreservesRepo verifies the hub-side merge (issue #487): a
// daemon metadata flush whose repo is empty (e.g. one that beat the sandbox
// clone, so the git remote was not yet readable) must not clear the repo
// recorded at session creation. A non-empty incoming repo still updates it —
// the daemon stays authoritative on live git state.
func TestDaemonFlushPreservesRepo(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, seed sessions.Metadata, flushRepo string) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == seed.SessionID {
					return "tok-repo", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		body := sessions.Metadata{
			SessionID:   seed.SessionID,
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        flushRepo,
			Branch:      seed.Branch,
		}
		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-repo")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	t.Run("repo-less flush retains the seeded repo", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-repo-a",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/a",
		}
		got := flush(t, seed, "")
		if got.Repo != "wrossmorrow/k8s-agents" {
			t.Fatalf("Repo = %q, want retained %q", got.Repo, "wrossmorrow/k8s-agents")
		}
	})

	t.Run("non-empty flush updates the repo", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-repo-b",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/b",
		}
		got := flush(t, seed, "other/repo")
		if got.Repo != "other/repo" {
			t.Fatalf("Repo = %q, want updated %q", got.Repo, "other/repo")
		}
	})
}

// TestDaemonFlushPreservesIssueNumber verifies the hub-side merge: a daemon
// metadata.json flush without issue_number must not detach a session from its
// issue card. An explicitly flushed non-zero issue_number is still honored.
func TestDaemonFlushPreservesIssueNumber(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, seed sessions.Metadata, body map[string]any) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == seed.SessionID {
					return "tok-issue", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-issue")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	t.Run("flush without issue_number preserves seeded issue linkage", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-issue-a",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/a",
			PRNumber:    9,
			HeadSHA:     "oldsha",
			IssueNumber: 74,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/a",
			"head_sha":     "newsha",
		})
		if got.IssueNumber != 74 {
			t.Fatalf("IssueNumber = %d, want 74", got.IssueNumber)
		}
		if got.PRNumber != 9 {
			t.Fatalf("PRNumber = %d, want 9", got.PRNumber)
		}
	})

	t.Run("flush without issue_number or pr_number preserves both", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-issue-b",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/b",
			PRNumber:    42,
			HeadSHA:     "oldsha",
			IssueNumber: 75,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/b",
			"head_sha":     "newsha",
		})
		if got.IssueNumber != 75 {
			t.Fatalf("IssueNumber = %d, want 75", got.IssueNumber)
		}
		if got.PRNumber != 42 {
			t.Fatalf("PRNumber = %d, want 42", got.PRNumber)
		}
	})

	t.Run("explicitly flushed non-zero issue_number is honored", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-issue-c",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/c",
			HeadSHA:     "oldsha",
			IssueNumber: 74,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/c",
			"head_sha":     "newsha",
			"issue_number": 99,
		})
		if got.IssueNumber != 99 {
			t.Fatalf("IssueNumber = %d, want 99", got.IssueNumber)
		}
	})
}

// TestDaemonFlushPreservesRunLinkage verifies the hub-side merge (issue
// #813): a daemon metadata.json flush without run_id/run_attempt must not
// revert the CI run linkage stamped by archive ingest onto the session,
// since exact-attempt JobStore matching depends on it. A non-empty incoming
// value still updates it (first-wins otherwise).
func TestDaemonFlushPreservesRunLinkage(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, seed sessions.Metadata, body map[string]any) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == seed.SessionID {
					return "tok-run", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-run")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	t.Run("flush omitting run fields preserves stamped linkage", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-run-a",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/run-a",
			RunID:       "987654321",
			RunAttempt:  3,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/run-a",
		})
		if got.RunID != "987654321" {
			t.Fatalf("RunID = %q, want %q", got.RunID, "987654321")
		}
		if got.RunAttempt != 3 {
			t.Fatalf("RunAttempt = %d, want 3", got.RunAttempt)
		}
	})

	t.Run("flush with non-empty run linkage updates it", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-run-b",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/run-b",
			RunID:       "111",
			RunAttempt:  1,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/run-b",
			"run_id":       "222",
			"run_attempt":  2,
		})
		if got.RunID != "222" {
			t.Fatalf("RunID = %q, want %q", got.RunID, "222")
		}
		if got.RunAttempt != 2 {
			t.Fatalf("RunAttempt = %d, want 2", got.RunAttempt)
		}
	})

	t.Run("flush with a different non-empty run id drops the stale attempt", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-run-c",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			Branch:      "feat/run-c",
			RunID:       "111",
			RunAttempt:  1,
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"branch":       "feat/run-c",
			"run_id":       "333",
		})
		if got.RunID != "333" {
			t.Fatalf("RunID = %q, want %q", got.RunID, "333")
		}
		// The stored attempt belongs to the old run; carrying it over would
		// pin the new run to an attempt row that never existed.
		if got.RunAttempt != 0 {
			t.Fatalf("RunAttempt = %d, want 0 (stale attempt from the old run must not be preserved)", got.RunAttempt)
		}
	})
}

// TestDaemonMetricsObjectUpload verifies that PUT metrics.jsonl.gz succeeds
// for a session token and that arbitrary paths stay rejected.
func TestDaemonMetricsObjectUpload(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == "sess-metrics-1" {
				return "tok-metrics", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	body, err := sessions.GzipBytes([]byte(`{"v":1,"ts":"2026-01-01T00:00:00Z","cpu_usec":1000000,"mem_bytes":1024}` + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/sess-metrics-1/objects/metrics.jsonl.gz", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-metrics")
	req.Header.Set("Content-Type", "application/gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics PUT = %d", resp.StatusCode)
	}
	got, err := store.Get(context.Background(), "sessions/sess-metrics-1/metrics.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatalf("stored metrics object = %q", got)
	}

	// Arbitrary paths are rejected.
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/sess-metrics-1/objects/evil.bin", bytes.NewReader([]byte("x")))
	req.Header.Set("Authorization", "Bearer tok-metrics")
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("evil path = %d, want 400", resp.StatusCode)
	}

	// No token → 401.
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/sess-metrics-1/objects/metrics.jsonl.gz", bytes.NewReader(body))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated metrics PUT = %d, want 401", resp.StatusCode)
	}
}

// TestDaemonFlushPreservesResourceSummary verifies the hub-side merge: a
// metadata flush without resource_summary must not drop the roll-up archived
// by the daemon, while an incoming summary (or an explicit zero one) is kept.
func TestDaemonFlushPreservesResourceSummary(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, seed sessions.Metadata, body map[string]any) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == seed.SessionID {
					return "tok-rs", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-rs")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	t.Run("flush without resource_summary preserves seeded roll-up", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-rs-a",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			ResourceSummary: &sessions.ResourceSummary{
				CPUSec: 12.5, PeakMemBytes: 3_800_000_000, PeakPids: 42,
			},
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
		})
		if got.ResourceSummary == nil {
			t.Fatal("resource_summary dropped by metadata-only flush")
		}
		if got.ResourceSummary.CPUSec != 12.5 || got.ResourceSummary.PeakMemBytes != 3_800_000_000 || got.ResourceSummary.PeakPids != 42 {
			t.Fatalf("resource_summary = %+v", got.ResourceSummary)
		}
	})

	t.Run("flush with an incoming roll-up replaces the seeded one", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-rs-b",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			ResourceSummary: &sessions.ResourceSummary{
				CPUSec: 99, PeakMemBytes: 1_000_000_000,
			},
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"status":       "active",
			"resource_summary": map[string]any{
				"cpu_sec":        7.25,
				"peak_mem_bytes": 2_000_000_000,
			},
		})
		if got.ResourceSummary == nil {
			t.Fatal("resource_summary dropped")
		}
		if got.ResourceSummary.CPUSec != 7.25 || got.ResourceSummary.PeakMemBytes != 2_000_000_000 {
			t.Fatalf("resource_summary = %+v, want incoming values", got.ResourceSummary)
		}
	})
}

// TestSinkTokenMetricsObjectUpload verifies that metrics.jsonl.gz may be
// uploaded with the shared archive sink token (agentrunnerd resource
// telemetry), is readable via GET /api/sessions/{id}/metrics, and that the
// sink token is rejected on every other object path.
func TestSinkTokenMetricsObjectUpload(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		TokenLookup: func(id string) (string, bool) {
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	meta := `{"v":1,"ts":"2026-01-01T00:00:00Z","cpu_usec":2500000,"mem_bytes":2048,"disk_used":4096,"pids":7,"threads":9}` + "\n"
	body, err := sessions.GzipBytes([]byte(meta))
	if err != nil {
		t.Fatal(err)
	}
	put := func(sessionID, rel, token string, payload []byte) *http.Response {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sessionID+"/objects/"+rel, bytes.NewReader(payload))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", "application/gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp
	}

	// 1. Sink token uploads metrics.jsonl.gz -> 200 and the samples are readable.
	resp := put("ar-ci-1234", "metrics.jsonl.gz", "sink-secret-token", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics PUT with sink token = %d, want 200", resp.StatusCode)
	}

	rGet, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/sessions/ar-ci-1234/metrics", nil)
	respGet, err := http.DefaultClient.Do(rGet)
	if err != nil {
		t.Fatal(err)
	}
	defer respGet.Body.Close()
	if respGet.StatusCode != http.StatusOK {
		t.Fatalf("GET metrics = %d, want 200", respGet.StatusCode)
	}
	var metrics struct {
		SessionID string                    `json:"sessionId"`
		Samples   []sessions.ResourceSample `json:"samples"`
	}
	if err := json.NewDecoder(respGet.Body).Decode(&metrics); err != nil {
		t.Fatal(err)
	}
	if metrics.SessionID != "ar-ci-1234" || len(metrics.Samples) != 1 || metrics.Samples[0].CPUUsec != 2_500_000 {
		t.Fatalf("metrics samples = %+v", metrics)
	}

	// 2. Wrong bearer token -> 401.
	resp = put("ar-ci-1234", "metrics.jsonl.gz", "wrong-token", body)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong token metrics PUT = %d, want 401", resp.StatusCode)
	}

	// 3. Invalid session id (sink token must not bypass the safe-ID check) -> 401.
	resp = put("bad.id", "metrics.jsonl.gz", "sink-secret-token", body)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid id metrics PUT = %d, want 401", resp.StatusCode)
	}

	// 4. Sink token is rejected on all other object paths -> 401.
	for _, rel := range []string{"metadata.json", "workspace.bundle", "compacted.jsonl.gz", "_closed", "parts/part-000000000001.jsonl.gz"} {
		resp = put("ar-ci-1234", rel, "sink-secret-token", []byte("{}"))
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("sink token on %s = %d, want 401", rel, resp.StatusCode)
		}
	}

	// 5. Invalid gzip body -> 400 even with a good sink token.
	resp = put("ar-ci-1234", "metrics.jsonl.gz", "sink-secret-token", []byte("not-gzip"))
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid gzip metrics PUT = %d, want 400", resp.StatusCode)
	}
}

// TestDaemonFlushPreservesIssueNumbers verifies the hub-side merge: a daemon
// metadata.json flush that carries no issue_numbers list must not clear the
// hub-owned list, and an explicitly flushed non-empty list is honored.
func TestDaemonFlushPreservesIssueNumbers(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, seed sessions.Metadata, body map[string]any) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == seed.SessionID {
					return "tok-issue-numbers", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-issue-numbers")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	t.Run("flush without issue_numbers preserves seeded list", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:    "sess-issue-nums-a",
			SessionKind:  sessions.KindPlanner,
			Status:       sessions.StatusActive,
			Repo:         "owner/name",
			HeadSHA:      "oldsha",
			IssueNumber:  51,
			IssueNumbers: []int{51, 52, 53},
		}
		got := flush(t, seed, map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "planner",
			"status":       "active",
			"repo":         "owner/name",
			"head_sha":     "newsha",
		})
		if len(got.IssueNumbers) != 3 || got.IssueNumbers[0] != 51 || got.IssueNumbers[1] != 52 || got.IssueNumbers[2] != 53 {
			t.Fatalf("IssueNumbers = %v, want [51 52 53]", got.IssueNumbers)
		}
		if got.IssueNumber != 51 {
			t.Fatalf("IssueNumber = %d, want 51", got.IssueNumber)
		}
	})

	t.Run("explicitly flushed non-empty issue_numbers is honored", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:    "sess-issue-nums-b",
			SessionKind:  sessions.KindPlanner,
			Status:       sessions.StatusActive,
			Repo:         "owner/name",
			HeadSHA:      "oldsha",
			IssueNumber:  51,
			IssueNumbers: []int{51, 52},
		}
		got := flush(t, seed, map[string]any{
			"session_id":    seed.SessionID,
			"session_kind":  "planner",
			"status":        "active",
			"repo":          "owner/name",
			"head_sha":      "newsha",
			"issue_numbers": []int{51, 52, 77},
		})
		if len(got.IssueNumbers) != 3 || got.IssueNumbers[0] != 51 || got.IssueNumbers[1] != 52 || got.IssueNumbers[2] != 77 {
			t.Fatalf("IssueNumbers = %v, want [51 52 77]", got.IssueNumbers)
		}
	})
}

// TestDaemonFlushCannotForgeSubmittedDrafts verifies hub ownership of the
// planner draft-submission ledger (issue #594): SubmittedDrafts is written
// solely by the hub, so a daemon flush carrying a non-empty submitted_drafts
// array must never replace or forge an existing hub ledger, and a first flush
// with no stored metadata must not seed the ledger from daemon input.
func TestDaemonFlushCannotForgeSubmittedDrafts(t *testing.T) {
	t.Parallel()
	flush := func(t *testing.T, sessionID string, seed *sessions.Metadata, body map[string]any) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if seed != nil {
			seedSessionMeta(t, store, *seed)
		}

		srv := hub.NewServer(hub.Config{
			Store: store,
			TokenLookup: func(id string) (string, bool) {
				if id == sessionID {
					return "tok-drafts", true
				}
				return "", false
			},
		})
		ts := httptest.NewServer(srv.Routes())
		defer ts.Close()

		b, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sessionID+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-drafts")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest status = %d", resp.StatusCode)
		}

		gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(sessionID))
		if err != nil {
			t.Fatal(err)
		}
		var got sessions.Metadata
		_ = json.Unmarshal(gotBytes, &got)
		return got
	}

	forged := map[string]any{
		"submitted_drafts": []map[string]any{
			{"title": "forged draft", "issue_number": 999, "html_url": "https://example.invalid/forged", "solve_dispatched": true},
		},
	}

	t.Run("flush cannot replace an existing hub ledger", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "sess-drafts-a",
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			Repo:        "owner/name",
			SubmittedDrafts: []sessions.SubmittedDraft{
				{Title: "Draft A", IssueNumber: 100, SolveDispatched: true},
			},
		}
		body := map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "planner",
			"status":       "active",
			"repo":         "owner/name",
		}
		for k, v := range forged {
			body[k] = v
		}
		got := flush(t, seed.SessionID, &seed, body)
		if len(got.SubmittedDrafts) != 1 || got.SubmittedDrafts[0].IssueNumber != 100 {
			t.Fatalf("SubmittedDrafts = %+v, want the hub ledger entry #100", got.SubmittedDrafts)
		}
		if got.SubmittedDrafts[0].Title != "Draft A" || got.SubmittedDrafts[0].SolveDispatched != true {
			t.Fatalf("SubmittedDrafts[0] = %+v, want Title=\"Draft A\" SolveDispatched=true", got.SubmittedDrafts[0])
		}
	})

	t.Run("first flush cannot seed a ledger from daemon input", func(t *testing.T) {
		const sessionID = "sess-drafts-b"
		// No stored metadata is seeded at all: this genuinely exercises the
		// existing==nil first-flush branch of the ingest merge, which must
		// drop daemon-supplied submitted_drafts rather than seed the ledger.
		body := map[string]any{
			"session_id":   sessionID,
			"session_kind": "planner",
			"status":       "active",
			"repo":         "owner/name",
		}
		for k, v := range forged {
			body[k] = v
		}
		got := flush(t, sessionID, nil, body)
		if len(got.SubmittedDrafts) != 0 {
			t.Fatalf("SubmittedDrafts = %+v, want empty (hub must not accept daemon-seeded ledger)", got.SubmittedDrafts)
		}
	})
}

// TestDaemonFlushPreservesIssueRefs verifies the hub-side merge keeps the
// repo-qualified issue_refs list across daemon flushes that carry none, so
// cross-repo planner drafts are never detached by an idle flush (issue #399).
func TestDaemonFlushPreservesIssueRefs(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:    "sess-issue-refs",
		SessionKind:  sessions.KindPlanner,
		Status:       sessions.StatusActive,
		Repo:         "owner/name",
		HeadSHA:      "oldsha",
		IssueNumber:  51,
		IssueNumbers: []int{51},
		IssueRefs: []sessions.IssueRef{
			{Repo: "owner/name", Number: 51},
			{Repo: "other/repo", Number: 305},
		},
	}
	seedSessionMeta(t, store, seed)

	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == seed.SessionID {
				return "tok-issue-refs", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	body := map[string]any{
		"session_id":   seed.SessionID,
		"session_kind": "planner",
		"status":       "active",
		"repo":         "owner/name",
		"head_sha":     "newsha",
	}
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+seed.SessionID+"/objects/metadata.json", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer tok-issue-refs")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(seed.SessionID))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	if err := json.Unmarshal(gotBytes, &got); err != nil {
		t.Fatal(err)
	}
	want := []sessions.IssueRef{{Repo: "owner/name", Number: 51}, {Repo: "other/repo", Number: 305}}
	if len(got.IssueRefs) != 2 {
		t.Fatalf("IssueRefs = %+v, want %+v (empty incoming must not detach refs)", got.IssueRefs, want)
	}
	for i, w := range want {
		if got.IssueRefs[i] != w {
			t.Fatalf("IssueRefs[%d] = %+v, want %+v", i, got.IssueRefs[i], w)
		}
	}
	if got.HeadSHA != "newsha" {
		t.Fatalf("HeadSHA = %q, want newsha (unrelated flush fields still merge)", got.HeadSHA)
	}
}

// ── issue #362: egress-denial detection on the transcript ingest path ──

// TestSessionEventsEgressDenialDetection proves the /events ingest path
// records a structured "egress_denied" event and flags the session metadata
// for a denial-bearing chunk, and stays silent for a clean chunk (an
// ordinary curl 403 from an allowed host must not trigger).
func TestSessionEventsEgressDenialDetection(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ev-egress-1"
	seedEventsSession(t, store, sid, sessions.StatusActive)

	cleanChunk := eventsLine(`curl: (22) The requested URL returned error: 403`)
	w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": cleanChunk})
	expectNext(t, w, int64(len(cleanChunk)))
	meta := storedMeta(t, store, sid)
	if meta.EgressDenied {
		t.Fatalf("clean chunk must not flag egress_denied: %+v", meta)
	}
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "egress_denied", SessionID: sid})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("clean chunk published %d egress_denied events, want 0", len(evs))
	}

	// denialChunk carries the denial in a toolResult record: egressdetect
	// binds detection to tool-output records (issue #571).
	denialChunk := toolResultLine("curl: (22) REASON: EGRESS_HOST_NOT_ALLOWLISTED: raw.githubusercontent.com. Ask a maintainer to allowlist the host.")
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": int64(len(cleanChunk)), "chunk": denialChunk})
	expectNext(t, w, int64(len(cleanChunk)+len(denialChunk)))

	meta = storedMeta(t, store, sid)
	if !meta.EgressDenied || meta.EgressDeniedHost != "raw.githubusercontent.com" {
		t.Fatalf("metadata after denial chunk: EgressDenied=%v EgressDeniedHost=%q", meta.EgressDenied, meta.EgressDeniedHost)
	}
	evs, err = srv.EventLog().List(context.Background(), events.EventFilter{Type: "egress_denied", SessionID: sid})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("egress_denied events = %d, want 1", len(evs))
	}
	var payload map[string]any
	if err := json.Unmarshal(evs[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["host"] != "raw.githubusercontent.com" || payload["reason_code"] != "EGRESS_HOST_NOT_ALLOWLISTED" ||
		payload["session_id"] != sid || payload["source"] != "envoy" || payload["timestamp"] == nil {
		t.Fatalf("egress_denied payload = %v", payload)
	}
}

// TestSessionEventsEgressEscalationRef covers the issue #363 cross-link: a
// denial carrying the x-agentrunner-egress-escalation header records the
// pending EgressGrant ref (namespace/name) on the session metadata (sticky,
// hub-owned) and in the event payload. PR #467 review: the ref only binds
// from a full envoy denial envelope — a forged lone escalation header (the
// shape an agent could echo into tool output) must never pin one.
func TestSessionEventsEgressEscalationRef(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: eventsToken})
	h := srv.Routes()

	const sid = "ev-egress-esc-1"
	seedEventsSession(t, store, sid, sessions.StatusActive)

	// eventsLine interpolates raw text into a JSONL line, so escape the
	// CRLFs for the wire; the decoded transcript text keeps them.
	escape := strings.NewReplacer("\r", `\r`, "\n", `\n`).Replace

	// 1. Forged lone escalation header (no reason/host envelope): must not
	// pin an escalation ref, so the session cannot use a fabricated ref to
	// read another grant's state via list_egress_grants.
	forged := "x-agentrunner-egress-escalation: agentrun/escalation-9\r\n"
	forgedLine := toolResultLine(escape(forged))
	w := postEvents(t, h, eventsToken, sid, map[string]any{"offset": 0, "chunk": forgedLine})
	expectNext(t, w, int64(len(forgedLine)))
	meta := storedMeta(t, store, sid)
	if meta.EgressEscalationRef != "" {
		t.Fatalf("lone forged escalation header must not pin a ref: EgressEscalationRef = %q", meta.EgressEscalationRef)
	}

	// 2. Full envoy denial envelope with the escalation header: the ref
	// binds (sticky, hub-owned) and lands in the event payload.
	escalated := "HTTP/1.1 403 Forbidden\r\n" +
		"x-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED\r\n" +
		"x-agentrunner-egress-host: registry.npmjs.org\r\n" +
		"x-agentrunner-egress-escalation: agentrun/escalation-7\r\n"
	offset := int64(len(forgedLine))
	w = postEvents(t, h, eventsToken, sid, map[string]any{"offset": offset, "chunk": toolResultLine(escape(escalated))})
	expectNext(t, w, offset+int64(len(toolResultLine(escape(escalated)))))

	meta = storedMeta(t, store, sid)
	if meta.EgressEscalationRef != "agentrun/escalation-7" {
		t.Fatalf("metadata EgressEscalationRef = %q, want agentrun/escalation-7", meta.EgressEscalationRef)
	}
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "egress_denied", SessionID: sid})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("egress_denied events = %d, want 1", len(evs))
	}
	var payload map[string]any
	if err := json.Unmarshal(evs[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["escalation_ref"] != "agentrun/escalation-7" {
		t.Fatalf("egress_denied payload escalation_ref = %v, want agentrun/escalation-7", payload["escalation_ref"])
	}
}

// TestDaemonPartUploadEgressDenialDetection covers the pi-sessiond object
// upload path: a gzipped transcript part carrying a Squid CONNECT 403 is
// scanned on upload and flags the session metadata.
func TestDaemonPartUploadEgressDenialDetection(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sid = "sess-egress-part-1"
	seedSessionMeta(t, store, sessions.Metadata{SessionID: sid, Status: sessions.StatusActive, Repo: "owner/repo"})
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sid {
				return "tok-egress", true
			}
			return "", false
		},
	})
	h := srv.Routes()

	part := `{"role":"bashExecution","command":"curl -s https://metrics.example.com/","output":"curl: (56) Received HTTP code 403 from proxy after CONNECT\n<HTML><TITLE>Access Denied</TITLE>\nGenerated x by squid/5.3</HTML>","exitCode":56}` + "\n"
	gz, err := sessions.GzipBytes([]byte(part))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "/internal/sessions/"+sid+"/objects/parts/part-000000000000.jsonl.gz", bytes.NewReader(gz))
	req.Header.Set("Authorization", "Bearer tok-egress")
	req.Header.Set("Content-Type", "application/gzip")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	expectStatus(t, w, http.StatusOK, "part PUT")

	meta := storedMeta(t, store, sid)
	if !meta.EgressDenied || meta.EgressDeniedHost != "metrics.example.com" {
		t.Fatalf("metadata after denial part: EgressDenied=%v EgressDeniedHost=%q", meta.EgressDenied, meta.EgressDeniedHost)
	}
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "egress_denied", SessionID: sid})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("egress_denied events = %d, want 1", len(evs))
	}
	var payload map[string]any
	if err := json.Unmarshal(evs[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["source"] != "squid" || payload["host"] != "metrics.example.com" {
		t.Fatalf("egress_denied payload = %v", payload)
	}
	if payload["tool"] != "bash" {
		t.Fatalf("egress_denied payload tool = %v, want bash", payload["tool"])
	}
}

// TestDaemonFlushPreservesEgressDenial mirrors TestDaemonFlushPreservesIssueNumber
// for the hub-owned egress-denial flags: a daemon metadata.json flush carries
// neither field, and the merge must not wipe the sticky badge flag/host set by
// recordEgressDenials.
func TestDaemonFlushPreservesEgressDenial(t *testing.T) {
	t.Parallel()
	const sid = "sess-egress-flush-1"
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:               sid,
		SessionKind:             sessions.KindInteractive,
		Status:                  sessions.StatusActive,
		Repo:                    "wrossmorrow/k8s-agents",
		Branch:                  "feat/egress-flush",
		EgressDenied:            true,
		EgressDeniedHost:        "raw.githubusercontent.com",
		EgressEscalationRef:     "agentrun/escalation-1",
		LastEgressEscalationRef: "agentrun/escalation-0",
	})
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sid {
				return "tok-egress-flush", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	b, _ := json.Marshal(map[string]any{
		"session_id":   sid,
		"session_kind": "interactive",
		"status":       "active",
		"repo":         "wrossmorrow/k8s-agents",
		"branch":       "feat/egress-flush",
		"head_sha":     "newsha",
	})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sid+"/objects/metadata.json", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer tok-egress-flush")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	got := storedMeta(t, store, sid)
	if !got.EgressDenied || got.EgressDeniedHost != "raw.githubusercontent.com" {
		t.Fatalf("after daemon flush: EgressDenied=%v EgressDeniedHost=%q; want true/raw.githubusercontent.com", got.EgressDenied, got.EgressDeniedHost)
	}
	if got.EgressEscalationRef != "agentrun/escalation-1" {
		t.Fatalf("after daemon flush: EgressEscalationRef=%q; want agentrun/escalation-1", got.EgressEscalationRef)
	}
	if got.LastEgressEscalationRef != "agentrun/escalation-0" {
		t.Fatalf("after daemon flush: LastEgressEscalationRef=%q; want agentrun/escalation-0", got.LastEgressEscalationRef)
	}
}

// TestMergeHubMetadataPreservesAuthor verifies the issue #583 hub-owned
// creator invariant: Author stamped at session create/fork survives daemon
// metadata.json flushes that omit author.
func TestMergeHubMetadataPreservesAuthor(t *testing.T) {
	t.Parallel()
	const (
		sid         = "sess-author-flush-1"
		sidNoAuthor = "sess-author-flush-2"
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sid,
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "feat/author-flush",
		Author:      "alice",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sidNoAuthor,
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Author:      "",
	})
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sid || id == sidNoAuthor {
				return "tok-author-flush", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	putMeta := func(target string, payload map[string]any) {
		t.Helper()
		b, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+target+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-author-flush")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest %s status = %d", target, resp.StatusCode)
		}
	}

	putMeta(sid, map[string]any{
		"session_id":   sid,
		"session_kind": "interactive",
		"status":       "active",
		"repo":         "wrossmorrow/k8s-agents",
		"branch":       "feat/author-flush",
		"head_sha":     "newsha",
	})
	if got := storedMeta(t, store, sid); got.Author != "alice" {
		t.Fatalf("after empty-author daemon flush: Author = %q, want %q", got.Author, "alice")
	}

	putMeta(sid, map[string]any{
		"session_id":   sid,
		"session_kind": "interactive",
		"status":       "active",
		"repo":         "wrossmorrow/k8s-agents",
		"branch":       "feat/author-flush",
		"author":       "mallory",
	})
	if got := storedMeta(t, store, sid); got.Author != "alice" {
		t.Fatalf("after forged-author daemon flush: Author = %q, want %q", got.Author, "alice")
	}

	putMeta(sidNoAuthor, map[string]any{
		"session_id":   sidNoAuthor,
		"session_kind": "interactive",
		"status":       "active",
		"author":       "mallory",
	})
	if got := storedMeta(t, store, sidNoAuthor); got.Author != "" {
		t.Fatalf("daemon flush stamped Author = %q on authorless session, want empty", got.Author)
	}
}

type pinRepoTestAuthorizer struct{}

func (pinRepoTestAuthorizer) AuthorizeRepo(context.Context, string, string, string) (hub.RepoPermission, bool) {
	return hub.PermNone, false
}

func TestMergeHubMetadataPinsRepoUnderRepoScope(t *testing.T) {
	t.Parallel()
	const (
		sidRepo     = "sess-pin-repo-1"
		sidRepoless = "sess-pin-repo-2"
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sidRepo,
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "o/victim",
		Author:      "alice",
	})
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sidRepoless,
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "",
		Author:      "alice",
	})
	srv := hub.NewServer(hub.Config{
		Store:      store,
		Auth:       hub.AuthConfig{Mode: hub.AuthModeProxyHeaders},
		Authorizer: pinRepoTestAuthorizer{},
		TokenLookup: func(id string) (string, bool) {
			if id == sidRepo || id == sidRepoless {
				return "tok-pin-repo", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	putMeta := func(target, repo string) {
		t.Helper()
		b, _ := json.Marshal(map[string]any{
			"session_id":   target,
			"session_kind": "interactive",
			"status":       "active",
			"repo":         repo,
		})
		req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+target+"/objects/metadata.json", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-pin-repo")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ingest %s status = %d", target, resp.StatusCode)
		}
	}

	putMeta(sidRepo, "o/attacker")
	if got := storedMeta(t, store, sidRepo); got.Repo != "o/victim" {
		t.Fatalf("repo-owning session flush re-homed Repo = %q, want %q", got.Repo, "o/victim")
	}

	putMeta(sidRepoless, "o/attacker")
	if got := storedMeta(t, store, sidRepoless); got.Repo != "" {
		t.Fatalf("repo-less session flush re-homed Repo = %q, want empty", got.Repo)
	}
}

// TestMergeHubMetadataPinsPlannerRepoWithoutRepoScope covers the PR #688
// review boundary mismatch: with --auth-repo-scope=false (the default), a
// daemon flush on a planner session must still not re-home meta.Repo — the
// rejoin path mints the derived MCP bearer from meta.Repo, so an altered
// flush would otherwise earn a token scoped to a different repo on rejoin.
// Explicit user retargeting via POST /api/sessions/{id}/settings is the
// supported path and is unaffected.
func TestMergeHubMetadataPinsPlannerRepoWithoutRepoScope(t *testing.T) {
	t.Parallel()
	const sid = "sess-pin-planner-repo-1"
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sid,
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/victim",
		Author:      "alice",
	})
	signingKey := []byte("planner-repo-pin-regression-test-signing-key-0123456789")
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sid {
				return "tok-planner-pin", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// Daemon flush with an altered repo on the planner session
	// (--auth-repo-scope=false: no Authorizer configured).
	b, _ := json.Marshal(map[string]any{
		"session_id":   sid,
		"session_kind": "planner",
		"status":       "active",
		"repo":         "o/attacker",
	})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sid+"/objects/metadata.json", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer tok-planner-pin")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	got := storedMeta(t, store, sid)
	if got.Repo != "o/victim" {
		t.Fatalf("planner flush re-homed Repo = %q, want %q", got.Repo, "o/victim")
	}

	// The MCP bearer minted from the stored meta on rejoin keeps the
	// originally-signed repo claim.
	tm, err := hub.NewTokenManagerWithSigningKey(signingKey)
	if err != nil {
		t.Fatal(err)
	}
	tok, ok := tm.IssueMCPToken(sid, got.Repo)
	if !ok || tok == "" {
		t.Fatalf("IssueMCPToken(%q, %q) ok = %v", sid, got.Repo, ok)
	}
	_, repo, ok := tm.VerifyMCPToken(tok)
	if !ok || repo != "o/victim" {
		t.Fatalf("VerifyMCPToken repo = %q (ok=%v), want %q", repo, ok, "o/victim")
	}
}

// TestDaemonFlushPreservesAuditVerdict verifies the issue #638 merge
// invariant: the hub-recorded pre-release audit verdict (written at turn-end
// ingest; the daemon never computes it and only round-trips it from hub
// metadata seeded at (re)start) survives subsequent daemon metadata.json
// flushes — including stale non-empty ones — while daemon-driven status
// transitions (paused / closed) still win.
func TestDaemonFlushPreservesAuditVerdict(t *testing.T) {
	t.Parallel()
	const sid = "sess-audit-flush-1"
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   sid,
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		SessionName: "Pre-release audit (v1.2.3..HEAD)",
		Verdict:     "HOLD",
	})
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sid {
				return "tok-audit-flush", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// A daemon flush that carries no verdict (the normal planner flush shape)
	// must keep the hub-recorded verdict while still honoring the daemon's
	// status transition to paused.
	b, _ := json.Marshal(map[string]any{
		"session_id":   sid,
		"session_kind": "planner",
		"status":       "paused",
		"repo":         "wrossmorrow/k8s-agents",
	})
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sid+"/objects/metadata.json", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer tok-audit-flush")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	got := storedMeta(t, store, sid)
	if got.Verdict != "HOLD" {
		t.Fatalf("after daemon flush: Verdict = %q, want HOLD", got.Verdict)
	}
	if got.Status != sessions.StatusPaused {
		t.Fatalf("after daemon flush: Status = %q, want paused (daemon transition wins)", got.Status)
	}

	// A flush carrying a STALE non-empty verdict (a daemon re-seeded from an
	// older hub record, e.g. the pre-re-audit READY) must not revert the
	// hub-recorded verdict either: the hub is the sole writer of this field.
	b2, _ := json.Marshal(map[string]any{
		"session_id":   sid,
		"session_kind": "planner",
		"repo":         "wrossmorrow/k8s-agents",
		"verdict":      "READY",
	})
	req2, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sid+"/objects/metadata.json", bytes.NewReader(b2))
	req2.Header.Set("Authorization", "Bearer tok-audit-flush")
	req2.Header.Set("Content-Type", "application/json")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second ingest status = %d", resp2.StatusCode)
	}
	got = storedMeta(t, store, sid)
	if got.Verdict != "HOLD" {
		t.Fatalf("after stale-verdict daemon flush: Verdict = %q, want HOLD (hub wins unconditionally)", got.Verdict)
	}
}
