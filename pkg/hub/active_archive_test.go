package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// buildArchiveMultipart builds a POST /internal/archive request carrying the
// given metadata map and an optional gzipped transcript part.
func buildArchiveMultipart(t *testing.T, token string, meta map[string]any, transcriptJSONL string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	metaHeader := make(textproto.MIMEHeader)
	metaHeader.Set("Content-Disposition", `form-data; name="metadata"; filename="metadata.json"`)
	metaHeader.Set("Content-Type", "application/json")
	mp, err := mw.CreatePart(metaHeader)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp.Write(b); err != nil {
		t.Fatal(err)
	}

	if transcriptJSONL != "" {
		gz, err := sessions.GzipBytes([]byte(transcriptJSONL))
		if err != nil {
			t.Fatal(err)
		}
		trHeader := make(textproto.MIMEHeader)
		trHeader.Set("Content-Disposition", `form-data; name="transcript"; filename="transcript.jsonl.gz"`)
		trHeader.Set("Content-Type", "application/gzip")
		tp, err := mw.CreatePart(trHeader)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tp.Write(gz); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/internal/archive", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}

func archiveMeta(sessionID string, status string) map[string]any {
	return map[string]any{
		"session_id":   sessionID,
		"session_kind": "review",
		"session_name": "wrossmorrow/k8s-agents#99",
		"repo":         "wrossmorrow/k8s-agents",
		"pr_number":    99,
		"run_id":       "424242",
		"head_sha":     "deadbeef",
		"provider":     "gateway",
		"model":        "Qwen/Qwen3.8-27B",
		"turns":        1,
		"started_at":   time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339),
		"status":       status,
	}
}

func getSessionJSON(t *testing.T, h http.Handler, path string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Host = "localhost"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var out map[string]any
	if w.Body.Len() > 0 {
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatalf("parse response body: %v", err)
		}
	}
	return w, out
}

func getTranscriptMessages(t *testing.T, h http.Handler, path string) []map[string]any {
	t.Helper()
	w, body := getSessionJSON(t, h, path)
	if w.Code != http.StatusOK {
		t.Fatalf("transcript status = %d: %s", w.Code, w.Body.String())
	}
	raw, _ := json.Marshal(body["messages"])
	var msgs []map[string]any
	if err := json.Unmarshal(raw, &msgs); err != nil {
		t.Fatalf("parse messages: %v", err)
	}
	return msgs
}

func TestActiveArchiveUpdateLifecycle(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	// 1. First active update: no _closed object, metadata persisted as active.
	transcriptV1 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"review the PR"}]}}` + "\n" +
		`{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"looking..."}]}}` + "\n"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", archiveMeta("ar-live-1", "active"), transcriptV1))
	if w.Code != http.StatusOK {
		t.Fatalf("active archive status = %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		Success bool   `json:"success"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Success || resp.Status != "active" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// No _closed object may be written for an in-progress run.
	if _, err := store.Get(context.Background(), sessions.ClosedKey("ar-live-1")); err == nil {
		t.Fatal("_closed must not be written for an active update")
	} else if err != sessions.ErrNotFound {
		t.Fatalf("_closed get err = %v, want ErrNotFound", err)
	}

	// List and detail both report the session as active, without end state.
	wGet, listBody := getSessionJSON(t, h, "/api/sessions")
	if wGet.Code != http.StatusOK {
		t.Fatalf("list status = %d", wGet.Code)
	}
	var list []sessions.Metadata
	b, _ := json.Marshal(listBody["sessions"])
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	var found *sessions.Metadata
	for i := range list {
		if list[i].SessionID == "ar-live-1" {
			found = &list[i]
		}
	}
	if found == nil {
		t.Fatal("ar-live-1 missing from session list")
	}
	if found.Status != sessions.StatusActive {
		t.Fatalf("list status = %s, want active", found.Status)
	}
	if found.EndedAt != "" || found.EndReason != "" {
		t.Fatalf("active session must not record end state: %+v", found)
	}

	wGet, detail := getSessionJSON(t, h, "/api/sessions/ar-live-1")
	if wGet.Code != http.StatusOK {
		t.Fatalf("get status = %d", wGet.Code)
	}
	if detail["status"] != "active" {
		t.Fatalf("detail status = %v, want active (%v)", detail["status"], detail)
	}
	if detail["ended_at"] != nil || detail["end_reason"] != nil {
		t.Fatalf("active session must not record end state: %+v", detail)
	}

	// Transcript from the first update is readable.
	msgs := getTranscriptMessages(t, h, "/api/sessions/ar-live-1/transcript")
	if len(msgs) != 2 {
		t.Fatalf("messages len = %d, want 2 (%v)", len(msgs), msgs)
	}
	msgsJSON, _ := json.Marshal(msgs)
	if !strings.Contains(string(msgsJSON), "looking...") {
		t.Fatalf("transcript messages missing v1 content: %s", msgsJSON)
	}

	// 2. Repeated active update overwrites the transcript with new content.
	transcriptV2 := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"review the PR"}]}}` + "\n" +
		`{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"second pass done"}]}}` + "\n"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", archiveMeta("ar-live-1", "active"), transcriptV2))
	if w.Code != http.StatusOK {
		t.Fatalf("second active archive status = %d: %s", w.Code, w.Body.String())
	}
	msgs = getTranscriptMessages(t, h, "/api/sessions/ar-live-1/transcript")
	msgsJSON, _ = json.Marshal(msgs)
	if !strings.Contains(string(msgsJSON), "second pass done") {
		t.Fatalf("transcript messages missing v2 content: %s", msgsJSON)
	}
	if strings.Contains(string(msgsJSON), "looking...") {
		t.Fatalf("transcript was not overwritten by repeated active update: %s", msgsJSON)
	}

	// 3. Subsequent closed update finalizes and writes _closed.
	meta3 := archiveMeta("ar-live-1", "closed")
	meta3["end_reason"] = "completed"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", meta3, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("closed archive status = %d: %s", w.Code, w.Body.String())
	}
	if _, err := store.Get(context.Background(), sessions.ClosedKey("ar-live-1")); err != nil {
		t.Fatalf("_closed must be written after finalization: %v", err)
	}
	wGet, detail3 := getSessionJSON(t, h, "/api/sessions/ar-live-1")
	if wGet.Code != http.StatusOK {
		t.Fatalf("get status = %d", wGet.Code)
	}
	if detail3["status"] != "closed" {
		t.Fatalf("detail status = %v, want closed (%v)", detail3["status"], detail3)
	}
	if detail3["ended_at"] == nil || detail3["ended_at"] == "" {
		t.Fatalf("closed session must record ended_at: %+v", detail3)
	}
	if detail3["end_reason"] != "completed" {
		t.Fatalf("end_reason = %v, want completed (%v)", detail3["end_reason"], detail3)
	}

	// 4. Late out-of-order active update must not regress the closed session.
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", archiveMeta("ar-live-1", "active"), ""))
	if w.Code != http.StatusConflict {
		t.Fatalf("late active update status = %d, want 409 (%s)", w.Code, w.Body.String())
	}
	wGet, detail4 := getSessionJSON(t, h, "/api/sessions/ar-live-1")
	if wGet.Code != http.StatusOK {
		t.Fatalf("get status = %d", wGet.Code)
	}
	if detail4["status"] != "closed" {
		t.Fatalf("late active update regressed status to %v", detail4["status"])
	}
}

func seedTestMetadata(t *testing.T, store *sessions.DirStore, metas ...sessions.Metadata) {
	t.Helper()
	for _, m := range metas {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
}

func listStatuses(t *testing.T, listBody map[string]any) map[string]sessions.Status {
	t.Helper()
	var list []sessions.Metadata
	b, _ := json.Marshal(listBody["sessions"])
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatal(err)
	}
	out := make(map[string]sessions.Status, len(list))
	for _, m := range list {
		out[m.SessionID] = m.Status
	}
	return out
}

func TestAutomatedStalenessFallback(t *testing.T) {
	t.Parallel()
	old := time.Now().UTC().Add(-25 * time.Minute).Format(time.RFC3339)
	fresh := time.Now().UTC().Format(time.RFC3339)
	staleMeta := sessions.Metadata{
		SessionID:   "ar-stale-1",
		SessionName: "stale review",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		UpdatedAt:   old,
		StartedAt:   old,
	}
	freshMeta := sessions.Metadata{
		SessionID:   "ar-fresh-1",
		SessionName: "fresh review",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		UpdatedAt:   fresh,
		StartedAt:   fresh,
	}

	// 1. Stale active automated session normalizes to paused in all views.
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedTestMetadata(t, store, staleMeta)
	var issuedAnalystTok string
	srv := hub.NewServer(hub.Config{
		Store: store,
		AnalystTokenLookup: func(id string) (string, bool) {
			return issuedAnalystTok, issuedAnalystTok != ""
		},
	})
	issuedAnalystTok = "an_stale.readonlytok"
	h := srv.Routes()

	wGet, detail := getSessionJSON(t, h, "/api/sessions/ar-stale-1")
	if wGet.Code != http.StatusOK {
		t.Fatalf("get status = %d", wGet.Code)
	}
	if detail["status"] != "paused" {
		t.Fatalf("stale automated session detail status = %v, want paused", detail["status"])
	}

	wGet, listBody := getSessionJSON(t, h, "/api/sessions")
	if wGet.Code != http.StatusOK {
		t.Fatalf("list status = %d", wGet.Code)
	}
	if st, ok := listStatuses(t, listBody)["ar-stale-1"]; !ok || st != sessions.StatusPaused {
		t.Fatalf("stale automated session list status = %s, want paused", st)
	}

	// Analyst list variant.
	rAnalyst := httptest.NewRequest(http.MethodGet, "/internal/analyst/sessions?kind=review", nil)
	rAnalyst.Header.Set("Authorization", "Bearer "+issuedAnalystTok)
	wAnalyst := httptest.NewRecorder()
	h.ServeHTTP(wAnalyst, rAnalyst)
	if wAnalyst.Code != http.StatusOK {
		t.Fatalf("analyst list status = %d: %s", wAnalyst.Code, wAnalyst.Body.String())
	}
	var analystWrap struct {
		Sessions []sessions.Metadata `json:"sessions"`
	}
	if err := json.Unmarshal(wAnalyst.Body.Bytes(), &analystWrap); err != nil {
		t.Fatal(err)
	}
	var analystFound bool
	for _, m := range analystWrap.Sessions {
		if m.SessionID == "ar-stale-1" {
			analystFound = true
			if m.Status != sessions.StatusPaused {
				t.Fatalf("stale automated session analyst status = %s, want paused", m.Status)
			}
		}
	}
	if !analystFound {
		t.Fatal("ar-stale-1 missing from analyst list")
	}

	// 2. Fresh active automated session keeps its active status (no flip).
	store2, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedTestMetadata(t, store2, freshMeta)
	srv2 := hub.NewServer(hub.Config{Store: store2})
	h2 := srv2.Routes()

	wGet, detail2 := getSessionJSON(t, h2, "/api/sessions/ar-fresh-1")
	if wGet.Code != http.StatusOK {
		t.Fatalf("get status = %d", wGet.Code)
	}
	if detail2["status"] != "active" {
		t.Fatalf("fresh automated session detail status = %v, want active", detail2["status"])
	}
	wGet, listBody2 := getSessionJSON(t, h2, "/api/sessions")
	if wGet.Code != http.StatusOK {
		t.Fatalf("list status = %d", wGet.Code)
	}
	if st, ok := listStatuses(t, listBody2)["ar-fresh-1"]; !ok || st != sessions.StatusActive {
		t.Fatalf("fresh automated session list status = %s, want active", st)
	}
}

func TestSSEBroadcastNormalizesStaleAutomatedSession(t *testing.T) {
	t.Parallel()
	stale := sessions.Metadata{
		SessionID:   "ar-sse-1",
		SessionName: "stale review",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		UpdatedAt:   time.Now().UTC().Add(-25 * time.Minute).Format(time.RFC3339),
		StartedAt:   time.Now().UTC().Add(-25 * time.Minute).Format(time.RFC3339),
	}
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedTestMetadata(t, store, stale)
	srv := hub.NewServer(hub.Config{Store: store})

	evCh := waitForHubEvents(t, srv)
	srv.NotifyExit("ar-sse-1")

	ev := waitForBroadcast(t, evCh, `"session_id":"ar-sse-1"`)
	var payload struct {
		Type    string            `json:"type"`
		Session sessions.Metadata `json:"session"`
	}
	if err := json.Unmarshal([]byte(ev), &payload); err != nil {
		t.Fatalf("parse broadcast event: %v (%s)", err, ev)
	}
	if payload.Type != "session_updated" {
		t.Fatalf("event type = %s, want session_updated", payload.Type)
	}
	if payload.Session.Status != sessions.StatusPaused {
		t.Fatalf("broadcast status = %s, want paused (stale automated session must be normalized)", payload.Session.Status)
	}

	// The broadcast normalizes a copy only: the raw persisted metadata must
	// stay active, exactly as the list/detail views treat the raw status.
	b, err := store.Get(context.Background(), sessions.MetadataKey("ar-sse-1"))
	if err != nil {
		t.Fatal(err)
	}
	var raw sessions.Metadata
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if raw.Status != sessions.StatusActive {
		t.Fatalf("raw persisted status = %s, want active", raw.Status)
	}
}

func TestLateActiveUpdateSerializesAgainstConcurrentFinalize(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	const sessionID = "ar-race-1"
	seedTestMetadata(t, store, sessions.Metadata{
		SessionID:   sessionID,
		SessionName: "race",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        "wrossmorrow/k8s-agents",
		StartedAt:   time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339),
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
	})

	// A closed archive update is a concurrent finalize. The late-active
	// update must never commit an active state over the finalized one.
	closedReq := buildArchiveMultipart(t, "sink-secret-token", archiveMeta(sessionID, "closed"), "")
	activeReq := buildArchiveMultipart(t, "sink-secret-token", archiveMeta(sessionID, "active"), "")

	var wg sync.WaitGroup
	var closedW, activeW *httptest.ResponseRecorder
	wg.Add(2)
	go func() {
		defer wg.Done()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, closedReq)
		closedW = w
	}()
	go func() {
		defer wg.Done()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, activeReq)
		activeW = w
	}()
	wg.Wait()

	if closedW == nil || closedW.Code != http.StatusOK {
		t.Fatalf("closed archive update status = %d, want 200", closedW.Code)
	}
	if activeW == nil || (activeW.Code != http.StatusOK && activeW.Code != http.StatusConflict) {
		t.Fatalf("late active update status = %d, want 200 or 409", activeW.Code)
	}

	// Regardless of which request won the race, the final stored state must
	// be closed with a _closed object present: never status=active with a
	// stale _closed key, nor a _closed write silently dropped.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := store.Get(ctx, sessions.MetadataKey(sessionID))
	if err != nil {
		t.Fatalf("read final metadata: %v", err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(b, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Status != sessions.StatusClosed {
		t.Fatalf("final status = %s, want closed", meta.Status)
	}
	if _, err := store.Get(ctx, sessions.ClosedKey(sessionID)); err != nil {
		t.Fatalf("_closed must be written after finalize: %v", err)
	}
}

// TestArchivePublishesSolveStarted verifies the solve_started emission (issue
// #551): the event fires exactly once when POST /internal/archive creates the
// session record — the only production path that creates issue-linked
// write-branch (CI solve) sessions, since the sink token is not accepted on
// the metadata.json PUT path — whether the first archive is an active resync
// or the final terminal upload. Re-archiving a known session stays silent,
// and other session kinds or issue-less write-branches emit nothing.
func TestArchivePublishesSolveStarted(t *testing.T) {
	t.Parallel()

	const sinkToken = "sink-solve-token"

	postArchive := func(t *testing.T, h http.Handler, meta map[string]any) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, buildArchiveMultipart(t, sinkToken, meta, ""))
		if w.Code != http.StatusOK {
			t.Fatalf("archive status = %d: %s", w.Code, w.Body.String())
		}
	}
	listSolveStarted := func(t *testing.T, srv *hub.Server) []events.Event {
		t.Helper()
		evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: "solve_started", Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		return evs
	}
	newArchiveServer := func(t *testing.T) (*hub.Server, http.Handler) {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		srv := hub.NewServer(hub.Config{Store: store, ArchiveSinkToken: sinkToken})
		return srv, srv.Routes()
	}

	t.Run("active first archive emits once, re-archive silent", func(t *testing.T) {
		t.Parallel()
		srv, h := newArchiveServer(t)
		meta := map[string]any{
			"session_id":   "sess-solve-start-1",
			"session_kind": sessions.KindWriteBranch,
			"status":       "active",
			"repo":         "wrossmorrow/k8s-agents",
			"issue_number": 42,
		}
		postArchive(t, h, meta)

		evs := listSolveStarted(t, srv)
		if len(evs) != 1 {
			t.Fatalf("solve_started events after first archive = %d, want 1: %+v", len(evs), evs)
		}
		if evs[0].Repo != "wrossmorrow/k8s-agents" || evs[0].SessionID != "sess-solve-start-1" {
			t.Fatalf("event repo/session_id = %q/%q", evs[0].Repo, evs[0].SessionID)
		}
		var p struct {
			Type        string `json:"type"`
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			SessionID   string `json:"session_id"`
		}
		if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Type != "solve_started" || p.Repo != "wrossmorrow/k8s-agents" ||
			p.IssueNumber != 42 || p.SessionID != "sess-solve-start-1" {
			t.Fatalf("unexpected solve_started payload: %s", evs[0].Payload)
		}

		// A later terminal archive of the now-known session: no second event.
		final := map[string]any{
			"session_id":   "sess-solve-start-1",
			"session_kind": sessions.KindWriteBranch,
			"status":       "closed",
			"repo":         "wrossmorrow/k8s-agents",
			"issue_number": 42,
			"end_reason":   "closed",
		}
		postArchive(t, h, final)
		if evs := listSolveStarted(t, srv); len(evs) != 1 {
			t.Fatalf("solve_started events after terminal archive = %d, want 1: %+v", len(evs), evs)
		}
	})

	t.Run("terminal first archive emits once", func(t *testing.T) {
		t.Parallel()
		srv, h := newArchiveServer(t)
		// The predicate must also fire when the first contact is the final
		// archive (no prior active resync).
		meta := map[string]any{
			"session_id":   "sess-solve-start-2",
			"session_kind": sessions.KindWriteBranch,
			"status":       "closed",
			"repo":         "wrossmorrow/k8s-agents",
			"issue_number": 42,
			"end_reason":   "closed",
		}
		postArchive(t, h, meta)
		if evs := listSolveStarted(t, srv); len(evs) != 1 {
			t.Fatalf("solve_started events after terminal archive = %d, want 1: %+v", len(evs), evs)
		}
	})

	cases := []struct {
		name string
		meta map[string]any
	}{
		{
			name: "planner session emits nothing",
			meta: map[string]any{
				"session_id": "s", "session_kind": sessions.KindPlanner,
				"status": "active", "repo": "wrossmorrow/k8s-agents", "issue_number": 42,
			},
		},
		{
			name: "review session emits nothing",
			meta: map[string]any{
				"session_id": "s", "session_kind": sessions.KindReview,
				"status": "active", "repo": "wrossmorrow/k8s-agents", "pr_number": 7,
			},
		},
		{
			name: "write-branch without issue number emits nothing",
			meta: map[string]any{
				"session_id": "s", "session_kind": sessions.KindWriteBranch,
				"status": "active", "repo": "wrossmorrow/k8s-agents",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, h := newArchiveServer(t)
			postArchive(t, h, tc.meta)
			if evs := listSolveStarted(t, srv); len(evs) != 0 {
				t.Fatalf("solve_started events = %d, want 0: %+v", len(evs), evs)
			}
		})
	}
}
