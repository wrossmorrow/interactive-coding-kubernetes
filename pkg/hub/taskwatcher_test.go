package hub_test

import (
	"testing"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

func TestBoardFailOpenRouteNoGitHubToken(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID:             "sess-1",
		Repo:                  "o/r",
		SessionKind:           sessions.KindPlanner,
		Status:                sessions.StatusActive,
		UpdatedAt:             "2026-08-02T00:00:00Z",
		IssueNumber:           7,
		PRNumber:              9,
		WakeupsSinceHumanTurn: 1,
		ToolCalls:             3,
	})
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		GeneratedAt      string `json:"generated_at"`
		GitHubConfigured bool   `json:"github_configured"`
		Cards            []struct {
			Repo     string `json:"repo"`
			IssueNum int    `json:"issue_number"`
			PRNum    int    `json:"pr_number"`
			Sessions []struct {
				SessionID string `json:"session_id"`
			} `json:"sessions"`
			Stats struct {
				Wakeups   int   `json:"wakeups"`
				ToolCalls int64 `json:"tool_calls"`
			} `json:"stats"`
			PR *struct {
				Number int `json:"number"`
			} `json:"pr"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.GitHubConfigured {
		t.Fatal("github_configured = true, want false when no watcher attached")
	}
	if resp.GeneratedAt == "" {
		t.Fatal("generated_at is empty")
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	card := resp.Cards[0]
	if card.IssueNum != 7 || card.PRNum != 9 {
		t.Fatalf("card ids = issue %d pr %d, want issue 7 pr 9", card.IssueNum, card.PRNum)
	}
	if card.PR != nil {
		t.Fatal("pr should be null without GitHub data")
	}
	if card.Stats.Wakeups != 1 || card.Stats.ToolCalls != 3 {
		t.Fatalf("stats = %+v, want wakeups=1 tool_calls=3", card.Stats)
	}
	if len(card.Sessions) != 1 || card.Sessions[0].SessionID != "sess-1" {
		t.Fatalf("sessions = %+v, want sess-1", card.Sessions)
	}
}
