package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestDaemonFlushBranchGuard verifies the hub-side merge: an updated branch
// from a daemon flush is accepted for sessions without an explicitly linked
// PRNumber, but is rejected when the hub already has an explicitly linked PR
// targeting a different branch (the linked PR's head branch wins). HeadSHA
// updates freely.
func TestDaemonFlushBranchGuard(t *testing.T) {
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

// TestDaemonFlushPreservesIssueNumber verifies the hub-side merge: a daemon
// metadata.json flush without issue_number must not detach a session from its
// issue card. An explicitly flushed non-zero issue_number is still honored.
func TestDaemonFlushPreservesIssueNumber(t *testing.T) {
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
