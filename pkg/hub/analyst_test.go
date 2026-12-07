package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestAnalystReadOnlyAPIAndSecurityBoundaries(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}

	var issuedAnalystTok string
	var issuedInteractiveTok string
	srv := hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		TokenLookup: func(id string) (string, bool) {
			if id == "sess-coding-1" {
				return issuedInteractiveTok, issuedInteractiveTok != ""
			}
			return "", false
		},
		AnalystTokenLookup: func(id string) (string, bool) {
			if id == "sess-analyst-1" {
				return issuedAnalystTok, issuedAnalystTok != ""
			}
			return "", false
		},
	})
	issuedInteractiveTok = "interactive-write-tok"
	issuedAnalystTok = "an_sess-analyst-1.readonlytok"

	// Seed one interactive session and one archived CI review session.
	m1 := sessions.Metadata{
		SessionID:   "sess-coding-1",
		SessionName: "fix-auth",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "wrossmorrow/k8s-agents",
		PRNumber:    7,
		ModelConfig: map[string]any{"provider": "gateway", "modelId": "Qwen/Qwen3.8-27B"},
		UpdatedAt:   "2026-11-27T10:00:00Z",
	}
	b1, _ := json.Marshal(m1)
	_ = store.Put(context.Background(), sessions.MetadataKey(m1.SessionID), b1, sessions.JSONContentType)
	gz1, _ := sessions.GzipBytes([]byte(`{"type":"message","message":{"role":"user","content":[{"type":"text","text":"please fix auth retry"}]}}` + "\n"))
	_ = store.Put(context.Background(), sessions.PartKey(m1.SessionID, 0), gz1, sessions.PartContentType)

	m2 := sessions.Metadata{
		SessionID:   "sess-review-2",
		SessionName: "wrossmorrow/k8s-agents#7",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusClosed,
		Repo:        "wrossmorrow/k8s-agents",
		PRNumber:    7,
		Verdict:     "REQUEST_CHANGES",
		ModelConfig: map[string]any{"provider": "gateway", "modelId": "gemini-3.8-flash"},
		UpdatedAt:   "2026-11-27T11:00:00Z",
	}
	b2, _ := json.Marshal(m2)
	_ = store.Put(context.Background(), sessions.MetadataKey(m2.SessionID), b2, sessions.JSONContentType)
	gz2, _ := sessions.GzipBytes([]byte(`{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"Found TOCTOU lock bug in handleUpdateSettings"}]}}` + "\n"))
	_ = store.Put(context.Background(), sessions.CompactedKey(m2.SessionID), gz2, sessions.PartContentType)

	h := srv.Routes()

	// 1. Security: interactive session token MUST NOT access /internal/analyst/*.
	rUnauth := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil)
	rUnauth.Header.Set("Authorization", "Bearer "+issuedInteractiveTok)
	wUnauth := httptest.NewRecorder()
	h.ServeHTTP(wUnauth, rUnauth)
	if wUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("interactive token on analyst API = %d, want 401", wUnauth.Code)
	}

	// 2. Security: analyst token MUST NOT write to another session's objects.
	rWrite := httptest.NewRequest(http.MethodPut, "/internal/sessions/sess-coding-1/objects/metadata.json", strings.NewReader(`{"status":"closed"}`))
	rWrite.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wWrite := httptest.NewRecorder()
	h.ServeHTTP(wWrite, rWrite)
	if wWrite.Code != http.StatusUnauthorized {
		t.Fatalf("analyst token on session write = %d, want 401", wWrite.Code)
	}

	// 3. Analyst list with filters (kind=review, pr=7, verdict=REQUEST_CHANGES).
	rList := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions?kind=review&pr=7&verdict=REQUEST_CHANGES", nil)
	rList.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wList := httptest.NewRecorder()
	h.ServeHTTP(wList, rList)
	if wList.Code != http.StatusOK {
		t.Fatalf("analyst list status = %d: %s", wList.Code, wList.Body.String())
	}
	var listed struct {
		Sessions []sessions.Metadata `json:"sessions"`
	}
	_ = json.Unmarshal(wList.Body.Bytes(), &listed)
	if len(listed.Sessions) != 1 || listed.Sessions[0].SessionID != "sess-review-2" {
		t.Fatalf("unexpected analyst list: %+v", listed.Sessions)
	}

	// 4. Analyst transcript fetch (parsed + raw JSONL).
	rTr := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-review-2/transcript", nil)
	rTr.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wTr := httptest.NewRecorder()
	h.ServeHTTP(wTr, rTr)
	if wTr.Code != http.StatusOK || !strings.Contains(wTr.Body.String(), "TOCTOU lock bug") {
		t.Fatalf("analyst transcript = %d: %s", wTr.Code, wTr.Body.String())
	}

	rRaw := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-review-2/transcript?format=raw", nil)
	rRaw.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wRaw := httptest.NewRecorder()
	h.ServeHTTP(wRaw, rRaw)
	if wRaw.Code != http.StatusOK || !strings.Contains(wRaw.Body.String(), `"role":"assistant"`) {
		t.Fatalf("analyst raw transcript = %d: %s", wRaw.Code, wRaw.Body.String())
	}

	// 5. Analyst search across transcripts.
	rSearch := httptest.NewRequest(http.MethodGet, "/internal/analyst/search?q=toctou", nil)
	rSearch.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wSearch := httptest.NewRecorder()
	h.ServeHTTP(wSearch, rSearch)
	if wSearch.Code != http.StatusOK {
		t.Fatalf("analyst search status = %d: %s", wSearch.Code, wSearch.Body.String())
	}
	var sr struct {
		Hits []struct {
			SessionID string   `json:"session_id"`
			Snippets  []string `json:"snippets"`
		} `json:"hits"`
	}
	_ = json.Unmarshal(wSearch.Body.Bytes(), &sr)
	if len(sr.Hits) != 1 || sr.Hits[0].SessionID != "sess-review-2" || len(sr.Hits[0].Snippets) == 0 {
		t.Fatalf("unexpected search hits: %+v", sr.Hits)
	}

	// 5b. Unicode case-folding search (e.g. 'İ' changes UTF-8 byte length under ToLower) must not panic.
	gzUni, _ := sessions.GzipBytes([]byte(`{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"İstanbul İ"}]}}` + "\n"))
	_ = store.Put(context.Background(), sessions.PartKey(m1.SessionID, 1), gzUni, sessions.PartContentType)
	rUni := httptest.NewRequest(http.MethodGet, "/internal/analyst/search?q=%C4%B0", nil)
	rUni.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wUni := httptest.NewRecorder()
	h.ServeHTTP(wUni, rUni)
	if wUni.Code != http.StatusOK {
		t.Fatalf("unicode analyst search status = %d: %s", wUni.Code, wUni.Body.String())
	}

	// 6. Rejoining an already-running analyst session must not rotate/break its token.
	createBody := `{"kind":"analyst","name":"audit-run","toolchain":"agent"}`
	rCreate := httptest.NewRequest(http.MethodPost, "/api/sessions", strings.NewReader(createBody))
	rCreate.Host = "127.0.0.1:8787"
	rCreate.Header.Set("Content-Type", "application/json")
	wCreate := httptest.NewRecorder()
	h.ServeHTTP(wCreate, rCreate)
	if wCreate.Code != http.StatusCreated {
		t.Fatalf("create analyst session = %d: %s", wCreate.Code, wCreate.Body.String())
	}
	var created sessions.Metadata
	_ = json.Unmarshal(wCreate.Body.Bytes(), &created)
	// Create is request-detached (issue #348): poll until the spawn recorded
	// (the stub marks the session running in the same locked update).
	spec := spawner.waitSpawned(t, created.SessionID)
	origTok := spec.AnalystToken
	if origTok == "" {
		t.Fatal("expected analyst token on initial Spawn")
	}

	// Wait for the detached provisioning to flip the session starting → active
	// so the rejoin below exercises the rejoin-while-running path (a starting
	// session is rejected with 409 until provisioning settles).
	waitForProvisioned(t, h, created.SessionID, sessions.StatusActive)

	rRejoin := httptest.NewRequest(http.MethodPost, "/api/sessions/"+created.SessionID+"/rejoin", nil)
	rRejoin.Host = "127.0.0.1:8787"
	rRejoin.Header.Set("Content-Type", "application/json")
	wRejoin := httptest.NewRecorder()
	h.ServeHTTP(wRejoin, rRejoin)
	if wRejoin.Code != http.StatusOK {
		t.Fatalf("rejoin running analyst session = %d: %s", wRejoin.Code, wRejoin.Body.String())
	}

	// Original analyst token must still be accepted after rejoin-while-running.
	rCheck := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil)
	rCheck.Header.Set("Authorization", "Bearer "+origTok)
	wCheck := httptest.NewRecorder()
	h.ServeHTTP(wCheck, rCheck)
	if wCheck.Code != http.StatusOK {
		t.Fatalf("original analyst token rejected after rejoin-while-running: %d %s", wCheck.Code, wCheck.Body.String())
	}

	// 7. Stale NotifyExit while session is still running must NOT revoke its token;
	// once the spawner marks it stopped, NotifyExit revokes the in-memory token.
	srv.NotifyExit(created.SessionID)
	rStillLive := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil)
	rStillLive.Header.Set("Authorization", "Bearer "+origTok)
	wStillLive := httptest.NewRecorder()
	h.ServeHTTP(wStillLive, rStillLive)
	if wStillLive.Code != http.StatusOK {
		t.Fatalf("stale NotifyExit while running revoked live token: %d %s", wStillLive.Code, wStillLive.Body.String())
	}

	_ = spawner.Stop(context.Background(), created.SessionID)
	srv.NotifyExit(created.SessionID)
	rRevoked := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions", nil)
	rRevoked.Header.Set("Authorization", "Bearer "+origTok)
	wRevoked := httptest.NewRecorder()
	h.ServeHTTP(wRevoked, rRevoked)
	if wRevoked.Code != http.StatusUnauthorized {
		t.Fatalf("revoked analyst token status = %d, want 401", wRevoked.Code)
	}
}

// TestAnalystMetricsEndpoint covers the read-only resource-series endpoint:
// analyst bearer returns the samples array, missing objects 404, and
// unauthenticated/interactive tokens are rejected.
func TestAnalystMetricsEndpoint(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var issuedAnalystTok string
	var issuedInteractiveTok string
	srv := hub.NewServer(hub.Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == "sess-m-1" {
				return issuedInteractiveTok, issuedInteractiveTok != ""
			}
			return "", false
		},
		AnalystTokenLookup: func(id string) (string, bool) {
			if id == "sess-m-1" {
				return issuedAnalystTok, issuedAnalystTok != ""
			}
			return "", false
		},
	})
	issuedAnalystTok = "an_sess-m-1.readonlytok"
	issuedInteractiveTok = "sess-write-tok"

	samples := []sessions.ResourceSample{
		{TS: "2026-05-06T12:00:01Z", CPUUsec: 1_500_000, ThrottledUsec: 250_000, MemBytes: 1_000_000_000, DiskUsed: 500_000_000, Pids: 12, Threads: 34, TopProcs: []sessions.ResourceProcStat{{Name: "go", CPUUsec: 150_000, MemBytes: 2_000_000}, {Name: "compile", CPUUsec: 100_000, MemBytes: 1_000_000}, {Name: "link", CPUUsec: 50_000, MemBytes: 512_000}}, SessionID: "sess-m-1", Toolchain: "golang", Size: "medium"},
		{TS: "2026-05-06T12:00:02Z", CPUUsec: 2_500_000, ThrottledUsec: 500_000, MemBytes: 2_000_000_000, DiskUsed: 700_000_000, Pids: 18, Threads: 40, SessionID: "sess-m-1", Toolchain: "golang", Size: "medium"},
	}
	if err := sessions.WriteMetrics(context.Background(), store, "sess-m-1", samples); err != nil {
		t.Fatal(err)
	}

	// Public control-plane mux also serves the endpoint (session-scoped auth).
	h := srv.Routes()

	// 1. Analyst token returns the sample array.
	r := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-m-1/metrics", nil)
	r.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("analyst metrics status = %d: %s", w.Code, w.Body.String())
	}
	var body struct {
		SessionID string                    `json:"sessionId"`
		Samples   []sessions.ResourceSample `json:"samples"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SessionID != "sess-m-1" || len(body.Samples) != 2 || body.Samples[0].CPUUsec != 1_500_000 || body.Samples[1].MemBytes != 2_000_000_000 {
		t.Fatalf("unexpected metrics body: %s", w.Body.String())
	}
	if body.Samples[0].Toolchain != "golang" || body.Samples[0].Size != "medium" || body.Samples[0].TopProcs[0].Name != "go" {
		t.Fatalf("sample tags lost: %+v", body.Samples[0])
	}

	// 2. No metrics object for that session → 404.
	r = httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-none/metrics", nil)
	r.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("missing metrics = %d, want 404", w.Code)
	}

	// Public control-plane route serves the same payload (guarded only by the
	// mux-level UI middleware, which is disabled outside proxy-headers mode).
	r = httptest.NewRequest(http.MethodGet, "/api/sessions/sess-m-1/metrics", nil)
	r.Host = "localhost"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("public metrics route = %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"CPUUsec"`) && !strings.Contains(w.Body.String(), `"cpu_usec"`) {
		t.Fatalf("public metrics body missing samples: %s", w.Body.String())
	}

	r = httptest.NewRequest(http.MethodGet, "/api/sessions/sess-none/metrics", nil)
	r.Host = "localhost"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("public missing metrics = %d, want 404", w.Code)
	}

	// 3. No token → 401.
	r = httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-m-1/metrics", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated = %d, want 401", w.Code)
	}

	// 4. Interactive session token is rejected.
	r = httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions/sess-m-1/metrics", nil)
	r.Header.Set("Authorization", "Bearer "+issuedInteractiveTok)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("interactive token = %d, want 401", w.Code)
	}
}
