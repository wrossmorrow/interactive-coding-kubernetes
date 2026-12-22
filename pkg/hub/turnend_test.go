package hub_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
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

	t.Run("forked audit close-out propagates the verdict to the fork source", func(t *testing.T) {
		// Issue #779 review: a closed audit's wrap-up fork records the fresh
		// close-out verdict on the fork, but the Slack root thread also maps the
		// closed original audit (slackbot !release resolves either key). The
		// turn-end verdict path must propagate the parsed verdict onto the
		// fork's ForkedFrom source so the thread's audit verdict is never stale.
		src := audit
		src.SessionID = "sess-turn-a1-src"
		src.Status = sessions.StatusClosed
		src.Verdict = "HOLD"
		_, ts, store := newTurnEndServer(t, src)
		fork := audit
		fork.SessionID = "sess-turn-a1-fork"
		fork.Status = sessions.StatusActive
		fork.ForkedFrom = src.SessionID
		fb, err := json.Marshal(fork)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(context.Background(), sessions.MetadataKey(fork.SessionID), fb, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
		summary := "Close-out complete.\n\n## Final verdict: **READY**\n"
		body, err := json.Marshal(map[string]string{"type": "turn_end", "summary": summary})
		if err != nil {
			t.Fatal(err)
		}
		resp := postTurnEnd(t, ts.URL, fork.SessionID, "tok-turn", string(body))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("fork turn-end status = %d, want 200", resp.StatusCode)
		}
		if got := storedMeta(t, store, fork.SessionID); got.Verdict != "READY" {
			t.Fatalf("fork verdict = %q, want READY", got.Verdict)
		}
		if got := storedMeta(t, store, src.SessionID); got.Verdict != "READY" {
			t.Fatalf("fork source verdict = %q, want READY (propagated from the fork close-out)", got.Verdict)
		}
	})

	t.Run("audit fork with a missing source records its verdict without failing", func(t *testing.T) {
		fork := audit
		fork.SessionID = "sess-turn-a1-orphan"
		fork.ForkedFrom = "sess-turn-a1-gone"
		srv, ts, store := newTurnEndServer(t, fork)
		body, err := json.Marshal(map[string]string{"type": "turn_end", "summary": "Verdict: READY"})
		if err != nil {
			t.Fatal(err)
		}
		resp := postTurnEnd(t, ts.URL, fork.SessionID, "tok-turn", string(body))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200 (fail-open)", resp.StatusCode)
		}
		if got := storedMeta(t, store, fork.SessionID); got.Verdict != "READY" {
			t.Fatalf("fork verdict = %q, want READY", got.Verdict)
		}
		_ = listPlannerTurnEnd(t, srv)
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

// seedTurnEndTranscript writes a single assistant transcript record with the
// given text into the store's transcript parts.
func seedTurnEndTranscript(t *testing.T, store sessions.Store, id, text string) {
	t.Helper()
	quoted, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	rec := fmt.Sprintf(`{"role":"assistant","content":[{"type":"text","text":%s}]}`, quoted)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write([]byte(rec + "\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	key := sessions.PartsPrefix(id) + "part-000000000000.jsonl.gz"
	if err := store.Put(context.Background(), key, gz.Bytes(), sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
}

// transcriptFailStore fails transcript reads (parts/compacted keys) while
// metadata reads keep working — the turn-end fail-open path.
type transcriptFailStore struct{ sessions.Store }

func (f transcriptFailStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/parts/") || strings.HasSuffix(key, "compacted.jsonl.gz") {
		return nil, errors.New("transcript unavailable")
	}
	return f.Store.Get(ctx, key)
}

// TestTurnEndFullTextEnrichment verifies issue #641: planner_turn_end
// carries full_text with the complete latest assistant message (>2 KB, 24 KB
// rune-boundary cap), and a transcript read failure still yields a 200 with
// the summary-only payload. Non-planner inertness is covered by
// TestTurnEndPublishesPlannerTurnEnd.
func TestTurnEndFullTextEnrichment(t *testing.T) {
	t.Parallel()

	planner := sessions.Metadata{
		SessionID:   "sess-turn-ft",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
	}
	multiDraftText := func() string {
		var b strings.Builder
		b.WriteString("Investigated. Drafting three issues:\n")
		for i, title := range []string{"Issue One", "Issue Two", "LATE DRAFT TITLE ZULU"} {
			fmt.Fprintf(&b, "\n<!-- BEGIN issue-draft -->\nTitle: %s\nDepends on: Issue %d\n## Problem\n%s\n<!-- END issue-draft -->\n", title, i, strings.Repeat("problem prose ", 60))
		}
		return strings.TrimRight(b.String(), "\n")
	}

	t.Run("full latest assistant text rides in the payload", func(t *testing.T) {
		t.Parallel()
		srv, ts, store := newTurnEndServer(t, planner)
		text := multiDraftText()
		if len(text) <= 2<<10 {
			t.Fatalf("test bug: text = %d bytes, want > 2 KB", len(text))
		}
		seedTurnEndTranscript(t, store, planner.SessionID, text)
		// Issue #818: the summary is the daemon's TAIL excerpt of the
		// just-finished message, so a fresh transcript matches it.
		summary := text[len(text)-40:]
		resp := postTurnEnd(t, ts.URL, planner.SessionID, "tok-turn",
			fmt.Sprintf(`{"type":"turn_end","summary":%q}`, summary))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			Summary  string `json:"summary"`
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Summary != summary || p.FullText != text {
			t.Fatalf("payload summary/full_text = %q/%d bytes, want the excerpt + full %d-byte text (incl. the late draft title)", p.Summary, len(p.FullText), len(text))
		}
	})

	t.Run("stale transcript falls back to summary-only", func(t *testing.T) {
		// Issue #818: on a resumed session the store can still hold the
		// PREVIOUS turn's assistant message when the turn-end signal lands.
		// The latest assistant text no longer ends with the live summary, so
		// the hub must publish summary-only instead of stale earlier-turn text.
		t.Parallel()
		m := planner
		m.SessionID = "sess-turn-ft-stale"
		srv, ts, store := newTurnEndServer(t, m)
		seedTurnEndTranscript(t, store, m.SessionID, "Stale turn-1 text: drafted the first issue draft and nothing else.")
		resp := postTurnEnd(t, ts.URL, m.SessionID, "tok-turn",
			`{"type":"turn_end","summary":"Live tail of the fresh turn-2 message."}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			Summary  string `json:"summary"`
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Summary != "Live tail of the fresh turn-2 message." || p.FullText != "" {
			t.Fatalf("payload = %+v, want summary-only fallback (stale full_text dropped)", p)
		}
	})

	t.Run("> 24 KB message with a matching uncapped tail still publishes full_text", func(t *testing.T) {
		// Issue #818 capping edge case: latestAssistantText's 24 KB HEAD cap
		// would slice the tail summary off a huge message, so the staleness
		// match must run against the uncapped text (and the payload still
		// carries the head-capped text).
		t.Parallel()
		m := planner
		m.SessionID = "sess-turn-ft-huge"
		srv, ts, store := newTurnEndServer(t, m)
		huge := strings.Repeat("a\u00e9", 16<<10) + " FINAL VERDICT SENTENCE"
		seedTurnEndTranscript(t, store, m.SessionID, huge)
		summary := " FINAL VERDICT SENTENCE"
		resp := postTurnEnd(t, ts.URL, m.SessionID, "tok-turn",
			fmt.Sprintf(`{"type":"turn_end","summary":%q}`, summary))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if len(p.FullText) == 0 || len(p.FullText) > 24<<10 {
			t.Errorf("full_text = %d bytes, want the head-capped text (non-empty, <= 24 KB) for a matching uncapped tail", len(p.FullText))
		}
	})

	t.Run("empty summary keeps current behavior", func(t *testing.T) {
		// Issue #818: with no daemon-captured summary there is nothing to
		// verify against, so the transcript text still publishes as full_text.
		t.Parallel()
		m := planner
		m.SessionID = "sess-turn-ft-nosum"
		srv, ts, store := newTurnEndServer(t, m)
		text := multiDraftText()
		seedTurnEndTranscript(t, store, m.SessionID, text)
		resp := postTurnEnd(t, ts.URL, m.SessionID, "tok-turn", `{"type":"turn_end"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.FullText != text {
			t.Fatalf("payload full_text = %d bytes, want the uncapped-summary fallback text (%d bytes)", len(p.FullText), len(text))
		}
	})

	t.Run("full_text is capped at 24 KB", func(t *testing.T) {
		t.Parallel()
		m := planner
		m.SessionID = "sess-turn-ft2"
		srv, ts, store := newTurnEndServer(t, m)
		huge := strings.Repeat("a\u00e9", 16<<10) // 48 KB of multi-byte runes
		seedTurnEndTranscript(t, store, m.SessionID, huge)
		// Summary must be a suffix of the message (issue #818 staleness guard).
		resp := postTurnEnd(t, ts.URL, m.SessionID, "tok-turn", `{"type":"turn_end","summary":"\u00e9"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200", resp.StatusCode)
		}
		evs := listPlannerTurnEnd(t, srv)
		if len(evs) != 1 {
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if len(p.FullText) == 0 || len(p.FullText) > 24<<10 {
			t.Errorf("full_text = %d bytes, want the capped text (1..24 KB, multi-byte-rune-safe)", len(p.FullText))
		}
	})

	t.Run("transcript read failure still publishes summary-only", func(t *testing.T) {
		t.Parallel()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		meta, err := json.Marshal(planner)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(context.Background(), sessions.MetadataKey(planner.SessionID), meta, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
		srv := hub.NewServer(hub.Config{
			Store: transcriptFailStore{Store: store},
			TokenLookup: func(id string) (string, bool) {
				return "tok-turn", true
			},
		})
		ts := httptest.NewServer(srv.Routes())
		t.Cleanup(ts.Close)
		resp := postTurnEnd(t, ts.URL, planner.SessionID, "tok-turn", `{"type":"turn_end","summary":"Drafted issue #1."}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn-end status = %d, want 200 (fail-open)", resp.StatusCode)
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
			t.Fatalf("planner_turn_end events = %d, want 1", len(evs))
		}
		var p struct {
			Summary  string `json:"summary"`
			FullText string `json:"full_text"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Summary != "Drafted issue #1." || p.FullText != "" {
			t.Fatalf("payload = %+v, want summary-only (full_text empty)", p)
		}
	})
}
