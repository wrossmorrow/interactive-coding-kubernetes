package hub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newTurnEndServer spins up a hub over a DirStore with a fixed per-session
// daemon token ("tok-turn") and seeds one metadata record. It returns the
// server, its test HTTP server, and the backing store so tests can assert on
// hub-recorded session metadata.
func newTurnEndServer(t *testing.T, meta sessions.Metadata) (*hub.Server, *httptest.Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			return "tok-turn", true
		},
	})
	b, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return srv, ts, store
}

func postTurnEnd(t *testing.T, url, sessionID, token, body string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+"/internal/sessions/"+sessionID+"/turn-end", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func listPlannerTurnEnd(t *testing.T, srv *hub.Server) []events.Event {
	t.Helper()
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "planner_turn_end", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

// TestTurnEndPublishesPlannerTurnEnd verifies the hub-side gating (issue
// #554): POST /internal/sessions/{id}/turn-end publishes planner_turn_end for
// planner sessions only, keeps the event-log payload shape, caps an
// oversized summary, and stays inert for interactive sessions, unknown
// sessions (404), unsupported types, and bad daemon tokens.
func TestTurnEndPublishesPlannerTurnEnd(t *testing.T) {
	t.Parallel()

	planner := func(id string) sessions.Metadata {
		return sessions.Metadata{
			SessionID:   id,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
		}
	}
	interactive := func(id string) sessions.Metadata {
		m := planner(id)
		m.SessionKind = sessions.KindInteractive
		return m
	}

	t.Run("planner session publishes the event", func(t *testing.T) {
		t.Parallel()
		srv, ts, _ := newTurnEndServer(t, planner("sess-turn-p1"))
		resp := postTurnEnd(t, ts.URL, "sess-turn-p1", "tok-turn",
			`{"type":"turn_end","summary":"Drafted issue #1: fix the flake."}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		var out struct {
			Success   bool `json:"success"`
			Published bool `json:"published"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || !out.Success || !out.Published {
			t.Fatalf("turn-end response = %+v (err %v)", out, err)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1: %+v", len(evs), evs)
		}
		if evs[0].Repo != "wrossmorrow/k8s-agents" || evs[0].SessionID != "sess-turn-p1" {
			t.Fatalf("event repo/session_id = %q/%q", evs[0].Repo, evs[0].SessionID)
		}
		var p struct {
			Type      string `json:"type"`
			Repo      string `json:"repo"`
			SessionID string `json:"session_id"`
			Summary   string `json:"summary"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Type != "planner_turn_end" || p.Repo != "wrossmorrow/k8s-agents" ||
			p.SessionID != "sess-turn-p1" || p.Summary != "Drafted issue #1: fix the flake." {
			t.Fatalf("unexpected planner_turn_end payload: %s", evs[0].Payload)
		}
		// Non-audit planner payloads stay byte-identical: no verdict key at all
		// (issue #638).
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(evs[0].Payload, &raw); err != nil {
			t.Fatal(err)
		}
		if _, ok := raw["verdict"]; ok {
			t.Fatalf("non-audit planner payload must not carry verdict: %s", evs[0].Payload)
		}
	})

	t.Run("interactive session is accepted but silent", func(t *testing.T) {
		t.Parallel()
		srv, ts, _ := newTurnEndServer(t, interactive("sess-turn-i1"))
		resp := postTurnEnd(t, ts.URL, "sess-turn-i1", "tok-turn", `{"type":"turn_end","summary":"hello"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200 (inert accept)", resp.StatusCode)
		}
		var out struct {
			Success   bool `json:"success"`
			Published bool `json:"published"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || !out.Success || out.Published {
			t.Fatalf("interactive turn-end response = %+v (err %v), want published=false", out, err)
		}
		if evs := listPlannerTurnEnd(t, srv); len(evs) != 0 {
			t.Fatalf("interactive session must not publish planner_turn_end: %+v", evs)
		}
	})

	t.Run("unknown session is 404 and silent", func(t *testing.T) {
		t.Parallel()
		srv, ts, _ := newTurnEndServer(t, planner("sess-turn-known"))
		resp := postTurnEnd(t, ts.URL, "sess-turn-unknown", "tok-turn", `{"type":"turn_end"}`)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown-session turn-end status = %d, want 404", resp.StatusCode)
		}
		if evs := listPlannerTurnEnd(t, srv); len(evs) != 0 {
			t.Fatalf("unknown session must not publish planner_turn_end: %+v", evs)
		}
	})

	t.Run("bad daemon token is 401 and silent", func(t *testing.T) {
		t.Parallel()
		srv, ts, _ := newTurnEndServer(t, planner("sess-turn-t1"))
		resp := postTurnEnd(t, ts.URL, "sess-turn-t1", "wrong-token", `{"type":"turn_end"}`)
		if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
			t.Fatalf("bad-token turn-end status = %d, want 401/403", resp.StatusCode)
		}
		if evs := listPlannerTurnEnd(t, srv); len(evs) != 0 {
			t.Fatalf("bad token must not publish planner_turn_end: %+v", evs)
		}
	})

	t.Run("unsupported event type is 400", func(t *testing.T) {
		t.Parallel()
		_, ts, _ := newTurnEndServer(t, planner("sess-turn-x1"))
		resp := postTurnEnd(t, ts.URL, "sess-turn-x1", "tok-turn", `{"type":"something_else"}`)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("unsupported-type turn-end status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("oversized summary is capped", func(t *testing.T) {
		t.Parallel()
		srv, ts, _ := newTurnEndServer(t, planner("sess-turn-c1"))
		long := strings.Repeat("x", 6<<10)
		resp := postTurnEnd(t, ts.URL, "sess-turn-c1", "tok-turn",
			fmt.Sprintf(`{"type":"turn_end","summary":%q}`, long))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("oversized turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			Summary string `json:"summary"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if len(p.Summary) > 2<<10 {
			t.Fatalf("published summary = %d bytes, want <= 2 KB cap", len(p.Summary))
		}
	})

	t.Run("oversized body is 413", func(t *testing.T) {
		t.Parallel()
		_, ts, _ := newTurnEndServer(t, planner("sess-turn-b1"))
		big := `{"type":"turn_end","summary":"` + strings.Repeat("y", 16<<10) + `"}`
		resp := postTurnEnd(t, ts.URL, "sess-turn-b1", "tok-turn", big)
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized-body turn-end status = %d, want 413", resp.StatusCode)
		}
	})
}

// TestTurnEndAuditVerdict verifies the issue #638 hub-side audit path:
// planner sessions whose name carries the "Pre-release audit" prefix get
// their verdict parsed from the turn summary, recorded on the session
// metadata, and carried on the planner_turn_end payload; audit sessions
// without a parseable verdict keep the payload shape unchanged.
func TestTurnEndAuditVerdict(t *testing.T) {
	t.Parallel()

	audit := sessions.Metadata{
		SessionID:   "sess-turn-a1",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		SessionName: "Pre-release audit (v1.2.3..HEAD)",
	}

	t.Run("audit session records and publishes the verdict", func(t *testing.T) {
		t.Parallel()
		srv, ts, store := newTurnEndServer(t, audit)
		summary := "Audit of wrossmorrow/k8s-agents complete.\n\n## Final verdict: **READY**\n"
		body, err := json.Marshal(map[string]string{"type": "turn_end", "summary": summary})
		if err != nil {
			t.Fatal(err)
		}
		resp := postTurnEnd(t, ts.URL, audit.SessionID, "tok-turn", string(body))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("audit turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			Type    string `json:"type"`
			Verdict string `json:"verdict"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Type != "planner_turn_end" || p.Verdict != "READY" {
			t.Fatalf("audit planner_turn_end payload = %s, want verdict READY", evs[0].Payload)
		}
		got := storedMeta(t, store, audit.SessionID)
		if got.Verdict != "READY" {
			t.Fatalf("recorded verdict = %q, want READY", got.Verdict)
		}
	})

	t.Run("audit session without a verdict omits the field", func(t *testing.T) {
		t.Parallel()
		srv, ts, store := newTurnEndServer(t, audit)
		body, err := json.Marshal(map[string]string{"type": "turn_end", "summary": "Still gathering the diff stats."})
		if err != nil {
			t.Fatal(err)
		}
		resp := postTurnEnd(t, ts.URL, audit.SessionID, "tok-turn", string(body))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("audit turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(evs[0].Payload, &raw); err != nil {
			t.Fatal(err)
		}
		if _, ok := raw["verdict"]; ok {
			t.Fatalf("no-verdict audit payload must omit verdict: %s", evs[0].Payload)
		}
		if got := storedMeta(t, store, audit.SessionID); got.Verdict != "" {
			t.Fatalf("recorded verdict = %q, want empty", got.Verdict)
		}
	})

	t.Run("non-audit planner session records no verdict", func(t *testing.T) {
		t.Parallel()
		srv, ts, store := newTurnEndServer(t, sessions.Metadata{
			SessionID:   "sess-turn-n1",
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
			SessionName: "Weekly planning",
		})
		body, err := json.Marshal(map[string]string{"type": "turn_end", "summary": "Done.\nREADY"})
		if err != nil {
			t.Fatal(err)
		}
		resp := postTurnEnd(t, ts.URL, "sess-turn-n1", "tok-turn", string(body))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(evs[0].Payload, &raw); err != nil {
			t.Fatal(err)
		}
		if _, ok := raw["verdict"]; ok {
			t.Fatalf("non-audit payload must omit verdict: %s", evs[0].Payload)
		}
		if got := storedMeta(t, store, "sess-turn-n1"); got.Verdict != "" {
			t.Fatalf("recorded verdict = %q, want empty", got.Verdict)
		}
	})
}
