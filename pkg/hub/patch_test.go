package hub_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// buildWipArchiveRequest posts a multipart session archive to /internal/archive
// with an optional gzipped "patch" part. patchGz may be nil (no patch part).
func buildWipArchiveRequest(t *testing.T, token, sessionID, kind, repo, baseSHA string, patchGz []byte) *http.Request {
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
	metaJSON := map[string]any{
		"session_id":   sessionID,
		"session_kind": kind,
		"session_name": repo + "#42",
		"repo":         repo,
		"pr_number":    42,
		"head_sha":     "deadbeef",
		"end_reason":   "maxTurns",
		"status":       "closed",
		"started_at":   time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339),
		"ended_at":     time.Now().UTC().Format(time.RFC3339),
	}
	if baseSHA != "" {
		metaJSON["wip_patch_base_sha"] = baseSHA
	}
	b, _ := json.Marshal(metaJSON)
	_, _ = mp.Write(b)

	jsonl := `{"type":"message","message":{"role":"user","content":[{"type":"text","text":"rescue write-branch"}]}}` + "\n"
	gz, err := sessions.GzipBytes([]byte(jsonl))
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
	_, _ = tp.Write(gz)

	if patchGz != nil {
		pHeader := make(textproto.MIMEHeader)
		pHeader.Set("Content-Disposition", `form-data; name="patch"; filename="wip.patch.gz"`)
		pHeader.Set("Content-Type", "application/gzip")
		pp, err := mw.CreatePart(pHeader)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = pp.Write(patchGz)
	}
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/internal/archive", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Session-Id", sessionID)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}

func ingestPatchSession(t *testing.T, h http.Handler, token, sessionID, kind, repo, baseSHA string, patchGz []byte) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildWipArchiveRequest(t, token, sessionID, kind, repo, baseSHA, patchGz))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	return w
}

func TestWipPatchIngestServesViaGETAndMCP(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-1234"
	const patchText = "diff --git a/pkg/hub/mcp.go b/pkg/hub/mcp.go\n--- a/pkg/hub/mcp.go\n+++ b/pkg/hub/mcp.go\n@@ -1,2 +1,2 @@\n-old line\n+new line\n"
	const baseSHA = "abcdef1234567890abcdef1234567890abcdef12"
	patchGz, err := sessions.GzipBytes([]byte(patchText))
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", baseSHA, patchGz)
	var ack struct {
		Success bool   `json:"success"`
		Warning string `json:"warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatalf("archive ack success = false: %s", w.Body.String())
	}
	if ack.Warning != "" {
		t.Fatalf("expected no warning, got %q", ack.Warning)
	}

	// Metadata persisted with has_wip_patch + base SHA.
	meta := readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = false, want true")
	}
	if meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("metadata WipPatchBaseSHA = %q, want %q", meta.WipPatchBaseSHA, baseSHA)
	}

	// GET /api/sessions/{id}/patch returns the gunzipped text/plain patch.
	rPatch := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	rPatch.Host = "localhost"
	wPatch := httptest.NewRecorder()
	h.ServeHTTP(wPatch, rPatch)
	if wPatch.Code != http.StatusOK {
		t.Fatalf("patch status = %d, want 200 (%s)", wPatch.Code, wPatch.Body.String())
	}
	if ct := wPatch.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("patch Content-Type = %q, want text/plain", ct)
	}
	if wPatch.Body.String() != patchText {
		t.Fatalf("patch body:\n%s\nwant:\n%s", wPatch.Body.String(), patchText)
	}

	// MCP get_session_patch returns the same patch text.
	call := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_patch",
			"arguments": map[string]any{"session_id": sessionID},
		},
	})
	text, isErr := decodeMCPToolText(t, call)
	if isErr {
		t.Fatalf("get_session_patch returned error: %s", text)
	}
	var patchOut struct {
		SessionID  string `json:"session_id"`
		BaseSHA    string `json:"base_sha"`
		Truncated  bool   `json:"truncated"`
		PatchBytes int    `json:"patch_bytes"`
		Patch      string `json:"patch"`
	}
	if err := json.Unmarshal([]byte(text), &patchOut); err != nil {
		t.Fatal(err)
	}
	if patchOut.SessionID != sessionID {
		t.Fatalf("patch session_id = %q, want %q", patchOut.SessionID, sessionID)
	}
	if patchOut.BaseSHA != baseSHA {
		t.Fatalf("patch base_sha = %q, want %q", patchOut.BaseSHA, baseSHA)
	}
	if patchOut.Truncated {
		t.Fatal("patch unexpectedly marked truncated")
	}
	if patchOut.PatchBytes != len(patchText) {
		t.Fatalf("patch_bytes = %d, want %d", patchOut.PatchBytes, len(patchText))
	}
	if patchOut.Patch != patchText {
		t.Fatalf("patch text mismatch:\n%s\nwant:\n%s", patchOut.Patch, patchText)
	}

	// MCP list_sessions + get_session_summary surface has_wip_patch.
	lst := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "list_sessions", "arguments": map[string]any{"repo": "wrossmorrow/k8s-agents", "limit": 5}},
	})
	lstText, _ := decodeMCPToolText(t, lst)
	var lstOut struct {
		Sessions []struct {
			SessionID       string `json:"session_id"`
			HasWipPatch     bool   `json:"has_wip_patch"`
			WipPatchBaseSHA string `json:"wip_patch_base_sha"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(lstText), &lstOut); err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, sess := range lstOut.Sessions {
		if sess.SessionID == sessionID {
			found = true
			if !sess.HasWipPatch {
				t.Fatal("list_sessions has_wip_patch = false, want true")
			}
			if sess.WipPatchBaseSHA != baseSHA {
				t.Fatalf("list_sessions wip_patch_base_sha = %q, want %q", sess.WipPatchBaseSHA, baseSHA)
			}
		}
	}
	if !found {
		t.Fatal("session missing from list_sessions output")
	}

	sum := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "get_session_summary", "arguments": map[string]any{"session_id": sessionID}},
	})
	sumText, _ := decodeMCPToolText(t, sum)
	var sumOut struct {
		SessionID       string `json:"session_id"`
		HasWipPatch     bool   `json:"has_wip_patch"`
		WipPatchBaseSHA string `json:"wip_patch_base_sha"`
	}
	if err := json.Unmarshal([]byte(sumText), &sumOut); err != nil {
		t.Fatal(err)
	}
	if !sumOut.HasWipPatch {
		t.Fatal("get_session_summary has_wip_patch = false, want true")
	}
	if sumOut.WipPatchBaseSHA != baseSHA {
		t.Fatalf("get_session_summary wip_patch_base_sha = %q, want %q", sumOut.WipPatchBaseSHA, baseSHA)
	}
}

func TestWipPatchAbsentBackwardsCompatible(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-review-1234"

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "review", "wrossmorrow/k8s-agents", "", nil)
	var ack struct {
		Success bool `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatalf("archive ack success = false: %s", w.Body.String())
	}

	meta := readStoredMetadata(t, store, sessionID)
	if meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = true, want false (no patch ingested)")
	}
	if meta.WipPatchBaseSHA != "" {
		t.Fatalf("WipPatchBaseSHA = %q, want empty", meta.WipPatchBaseSHA)
	}

	rPatch := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	rPatch.Host = "localhost"
	wPatch := httptest.NewRecorder()
	h.ServeHTTP(wPatch, rPatch)
	if wPatch.Code != http.StatusNotFound {
		t.Fatalf("patch status = %d, want 404", wPatch.Code)
	}

	call := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_patch",
			"arguments": map[string]any{"session_id": sessionID},
		},
	})
	text, isErr := decodeMCPToolText(t, call)
	if !isErr {
		t.Fatalf("get_session_patch unexpectedly succeeded: %s", text)
	}
	if !strings.Contains(text, "no wip patch") {
		t.Fatalf("error text = %q, want mention of missing patch", text)
	}

	lst := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "list_sessions", "arguments": map[string]any{"repo": "wrossmorrow/k8s-agents", "limit": 5}},
	})
	lstText, _ := decodeMCPToolText(t, lst)
	var lstOut struct {
		Sessions []struct {
			SessionID   string `json:"session_id"`
			HasWipPatch bool   `json:"has_wip_patch"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(lstText), &lstOut); err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, sess := range lstOut.Sessions {
		if sess.SessionID == sessionID {
			found = true
			if sess.HasWipPatch {
				t.Fatal("list_sessions has_wip_patch = true, want false")
			}
		}
	}
	if !found {
		t.Fatal("session missing from list_sessions output")
	}
}

func TestWipPatchOversizedDroppedCleanly(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-big-1"

	// Random bytes are incompressible, so this exceeds the 5 MiB compressed cap.
	big := make([]byte, 6<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	bigGz, err := sessions.GzipBytes(big)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("oversized patch gzip bytes = %d (cap 5 MiB)", len(bigGz))

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", "", bigGz)
	var ack struct {
		Success bool   `json:"success"`
		Warning string `json:"warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatal("archive session ingestion must survive an oversized patch")
	}
	if !strings.Contains(ack.Warning, "wip patch dropped") {
		t.Fatalf("expected drop warning, got %q", ack.Warning)
	}

	// Transcript survived; patch did not.
	_, err = sessions.ReadRawJSONL(context.Background(), store, sessionID)
	if err != nil {
		t.Fatalf("transcript missing after failed patch ingest: %v", err)
	}
	meta := readStoredMetadata(t, store, sessionID)
	if meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = true, want false after oversized patch drop")
	}
	tr := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	tr.Host = "localhost"
	wTr := httptest.NewRecorder()
	h.ServeHTTP(wTr, tr)
	if wTr.Code != http.StatusNotFound {
		t.Fatalf("patch status = %d, want 404", wTr.Code)
	}

	call := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_patch",
			"arguments": map[string]any{"session_id": sessionID},
		},
	})
	_, isErr := decodeMCPToolText(t, call)
	if !isErr {
		t.Fatal("get_session_patch unexpectedly succeeded after patch drop")
	}
}

func TestWipPatchInvalidGzipDropped(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-bad-1"

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", "", []byte("this is not gzip data"))
	var ack struct {
		Success bool   `json:"success"`
		Warning string `json:"warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatal("archive session ingestion must survive an invalid patch")
	}
	if !strings.Contains(ack.Warning, "wip patch dropped") {
		t.Fatalf("expected drop warning, got %q", ack.Warning)
	}
	meta := readStoredMetadata(t, store, sessionID)
	if meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = true, want false after invalid patch drop")
	}
}

func TestWipPatchTruncatedByMaxChars(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-trunc-1"
	// Build a >4 KiB patch with a known tail to see truncation.
	var bigPatch strings.Builder
	for i := 0; i < 300; i++ {
		bigPatch.WriteString(fmt.Sprintf("diff --git a/f%03d.go b/f%03d.go\n+%s\n", i, i, strings.Repeat("y", 12)))
	}
	bigPatch.WriteString(strings.Repeat("TAIL", 200))
	bigPatchStr := bigPatch.String()
	bigGz, err := sessions.GzipBytes([]byte(bigPatchStr))
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	_ = ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", "", bigGz)

	call := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_patch",
			"arguments": map[string]any{"session_id": sessionID, "max_chars": 1000},
		},
	})
	text, isErr := decodeMCPToolText(t, call)
	if isErr {
		t.Fatalf("get_session_patch returned error: %s", text)
	}
	var out struct {
		Truncated  bool   `json:"truncated"`
		Patch      string `json:"patch"`
		PatchBytes int    `json:"patch_bytes"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatal(err)
	}
	if !out.Truncated {
		t.Fatal("expected truncated=true for a 4 KiB patch with max_chars=1000")
	}
	if len(out.Patch) > 1000+3 { // truncateUTF8 may append "…" (3 bytes)
		t.Fatalf("patch length = %d, want <= ~1003", len(out.Patch))
	}
	if out.PatchBytes != len(bigPatchStr) {
		t.Fatalf("patch_bytes = %d, want %d", out.PatchBytes, len(bigPatchStr))
	}
	if strings.Contains(out.Patch, "TAIL") {
		t.Fatal("truncated output still contains the tail of the patch")
	}
}

func TestWipPatchPreservedAcrossUpdatesWithoutPatch(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-preserve-1"
	const patchText = "diff --git a/pkg/hub/archive.go b/pkg/hub/archive.go\n+line\n"
	const baseSHA = "abcdef1234567890abcdef1234567890abcdef12"
	patchGz, err := sessions.GzipBytes([]byte(patchText))
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	// First update: closed archive carrying the patch part.
	ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", baseSHA, patchGz)
	meta := readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = false after first update, want true")
	}
	if meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("WipPatchBaseSHA = %q, want %q", meta.WipPatchBaseSHA, baseSHA)
	}

	// Later update omits the patch part: the patch linkage must be preserved
	// (the wip.patch.gz object remains in the store and is still served).
	ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", "", nil)
	meta = readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = false after update without patch part, want true")
	}
	if meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("WipPatchBaseSHA = %q, want preserved %q", meta.WipPatchBaseSHA, baseSHA)
	}

	data, err := store.Get(context.Background(), sessions.WipPatchKey(sessionID))
	if err != nil {
		t.Fatalf("wip.patch.gz missing after patch-less update: %v", err)
	}
	if !bytes.Equal(data, patchGz) {
		t.Fatal("stored wip.patch.gz changed across patch-less update")
	}

	rPatch := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	rPatch.Host = "localhost"
	wPatch := httptest.NewRecorder()
	h.ServeHTTP(wPatch, rPatch)
	if wPatch.Code != http.StatusOK {
		t.Fatalf("patch status = %d, want 200 (%s)", wPatch.Code, wPatch.Body.String())
	}
	if wPatch.Body.String() != patchText {
		t.Fatalf("patch body = %q, want %q", wPatch.Body.String(), patchText)
	}
}

// patchPutFailStore wraps a sessions.Store and fails Put calls for wip patch
// objects once fail is set, simulating a store-write failure on the patch.
type patchPutFailStore struct {
	sessions.Store
	fail bool
}

func (p *patchPutFailStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if p.fail && strings.HasSuffix(key, "/wip.patch.gz") {
		return fmt.Errorf("injected patch put failure")
	}
	return p.Store.Put(ctx, key, data, contentType)
}

func TestWipPatchPutFailurePreservesPriorLinkage(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inner := &patchPutFailStore{Store: store}
	const sessionID = "ar-wb-putfail-1"
	const patchText = "diff --git a/pkg/hub/archive.go b/pkg/hub/archive.go\n+line\n"
	const baseSHA = "abcdef1234567890abcdef1234567890abcdef12"
	patchGz, err := sessions.GzipBytes([]byte(patchText))
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:            inner,
		ArchiveSinkToken: "sink-secret-token",
		MCPTokens: []hub.MCPToken{
			{ID: "repo-a-ro", Token: "mcp_token_secret", Repos: []string{"wrossmorrow/k8s-agents"}},
		},
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", baseSHA, patchGz)
	var ack struct {
		Success bool   `json:"success"`
		Warning string `json:"warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success || ack.Warning != "" {
		t.Fatalf("first ingest: success=%t warning=%q, want success with no warning", ack.Success, ack.Warning)
	}
	meta := readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch || meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("after first ingest: HasWipPatch=%t baseSHA=%q, want true/%q", meta.HasWipPatch, meta.WipPatchBaseSHA, baseSHA)
	}

	// Now fail the patch Put and re-ingest a patch-bearing update with entirely
	// different content and base SHA.
	inner.fail = true
	const newPatchText = "diff --git a/pkg/hub/mcp.go b/pkg/hub/mcp.go\n+other line\n"
	const newBaseSHA = "bbbbb1234567890bbbbb1234567890bbbbb12"
	newGz, err := sessions.GzipBytes([]byte(newPatchText))
	if err != nil {
		t.Fatal(err)
	}
	w = ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", newBaseSHA, newGz)
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatalf("second ingest success = false: %s", w.Body.String())
	}
	if !strings.Contains(ack.Warning, "wip patch dropped") {
		t.Fatalf("expected wip patch drop warning, got %q", ack.Warning)
	}

	// Linkage must be preserved (not cleared) and the previously stored patch
	// must remain in the store and continue to be served.
	meta = readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = false after failed Put; want preserved true")
	}
	if meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("WipPatchBaseSHA = %q, want preserved %q", meta.WipPatchBaseSHA, baseSHA)
	}
	data, err := store.Get(context.Background(), sessions.WipPatchKey(sessionID))
	if err != nil {
		t.Fatalf("wip.patch.gz missing after failed Put: %v", err)
	}
	if !bytes.Equal(data, patchGz) {
		t.Fatal("stored wip.patch.gz was overwritten by the failed Put")
	}

	rPatch := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	rPatch.Host = "localhost"
	wPatch := httptest.NewRecorder()
	h.ServeHTTP(wPatch, rPatch)
	if wPatch.Code != http.StatusOK {
		t.Fatalf("patch status = %d, want 200 (%s)", wPatch.Code, wPatch.Body.String())
	}
	if wPatch.Body.String() != patchText {
		t.Fatalf("patch body = %q, want preserved %q", wPatch.Body.String(), patchText)
	}

	call := mcpPost(t, h, "mcp_token_secret", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{
			"name":      "get_session_patch",
			"arguments": map[string]any{"session_id": sessionID},
		},
	})
	text, isErr := decodeMCPToolText(t, call)
	if isErr {
		t.Fatalf("get_session_patch returned error: %s", text)
	}
	var patchOut struct {
		BaseSHA string `json:"base_sha"`
		Patch   string `json:"patch"`
	}
	if err := json.Unmarshal([]byte(text), &patchOut); err != nil {
		t.Fatal(err)
	}
	if patchOut.BaseSHA != baseSHA {
		t.Fatalf("MCP base_sha = %q, want preserved %q", patchOut.BaseSHA, baseSHA)
	}
	if patchOut.Patch != patchText {
		t.Fatalf("MCP patch = %q, want preserved %q", patchOut.Patch, patchText)
	}
}

func TestWipPatchPutFailureWithoutPriorPatch(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inner := &patchPutFailStore{Store: store, fail: true}
	const sessionID = "ar-wb-putfail-2"
	patchGz, err := sessions.GzipBytes([]byte("diff --git a/x b/x\n+line\n"))
	if err != nil {
		t.Fatal(err)
	}

	srv := hub.NewServer(hub.Config{
		Store:            inner,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := ingestPatchSession(t, h, "sink-secret-token", sessionID, "write-branch", "wrossmorrow/k8s-agents", "", patchGz)
	var ack struct {
		Success bool   `json:"success"`
		Warning string `json:"warning"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil {
		t.Fatal(err)
	}
	if !ack.Success {
		t.Fatalf("archive ack success = false: %s", w.Body.String())
	}
	if !strings.Contains(ack.Warning, "wip patch dropped") {
		t.Fatalf("expected wip patch drop warning, got %q", ack.Warning)
	}

	// With no previously stored patch, the metadata must report no linkage and
	// the object must not be served.
	meta := readStoredMetadata(t, store, sessionID)
	if meta.HasWipPatch {
		t.Fatal("metadata HasWipPatch = true, want false after failed first Put")
	}
	if meta.WipPatchBaseSHA != "" {
		t.Fatalf("WipPatchBaseSHA = %q, want empty", meta.WipPatchBaseSHA)
	}
	rPatch := httptest.NewRequest(http.MethodGet, "/api/sessions/"+sessionID+"/patch", nil)
	rPatch.Host = "localhost"
	wPatch := httptest.NewRecorder()
	h.ServeHTTP(wPatch, rPatch)
	if wPatch.Code != http.StatusNotFound {
		t.Fatalf("patch status = %d, want 404", wPatch.Code)
	}
}

// blockingPatchPutStore fails the patch Put only after signalling, blocking
// until the test unblocks it, so a patch-bearing finalize can be observed
// mid-commit holding the metadata lock.
type blockingPatchPutStore struct {
	sessions.Store
	signal  chan struct{}
	proceed chan struct{}
}

func (b *blockingPatchPutStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if strings.HasSuffix(key, "/wip.patch.gz") {
		b.signal <- struct{}{}
		<-b.proceed
	}
	return b.Store.Put(ctx, key, data, contentType)
}

// Simulates update A (patch-bearing) committing while update B (patch-less)
// is in flight and asserts the store-consistent final state: B's preservation
// read must see A's committed record, so metadata cannot claim no patch while
// the stored wip.patch.gz remains.
func TestWipPatchPreservationSerializedWithConcurrentFinalize(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const sessionID = "ar-wb-race-1"
	const repo = "wrossmorrow/k8s-agents"
	patchText := "diff --git a/pkg/hub/archive.go b/pkg/hub/archive.go\n+patch\n"
	const baseSHA = "abcdef1234567890abcdef1234567890abcdef12"
	patchGz, err := sessions.GzipBytes([]byte(patchText))
	if err != nil {
		t.Fatal(err)
	}

	wrapped := &blockingPatchPutStore{
		Store:   store,
		signal:  make(chan struct{}, 1),
		proceed: make(chan struct{}),
	}
	srv := hub.NewServer(hub.Config{
		Store:            wrapped,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	reqA := buildWipArchiveRequest(t, "sink-secret-token", sessionID, "write-branch", repo, baseSHA, patchGz)
	reqB := buildWipArchiveRequest(t, "sink-secret-token", sessionID, "write-branch", repo, "", nil)

	aCode := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, reqA)
		aCode <- w.Code
	}()
	// Wait until update A is inside the store, blocked mid-commit holding the
	// state-layer update lock.
	<-wrapped.signal

	bCode := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, reqB)
		bCode <- w.Code
	}()
	// Let update B reach the state-layer update lock wait before A releases,
	// so it cannot observe the pre-A state.
	time.Sleep(200 * time.Millisecond)
	close(wrapped.proceed)

	if code := <-aCode; code != http.StatusOK {
		t.Fatalf("update A status = %d, want 200", code)
	}
	if code := <-bCode; code != http.StatusOK {
		t.Fatalf("update B status = %d, want 200", code)
	}

	meta := readStoredMetadata(t, store, sessionID)
	if !meta.HasWipPatch {
		t.Fatal("final metadata HasWipPatch = false while wip.patch.gz remains in the store (state drift)")
	}
	if meta.WipPatchBaseSHA != baseSHA {
		t.Fatalf("final WipPatchBaseSHA = %q, want preserved %q", meta.WipPatchBaseSHA, baseSHA)
	}
	data, err := store.Get(context.Background(), sessions.WipPatchKey(sessionID))
	if err != nil {
		t.Fatalf("wip.patch.gz missing after concurrent updates: %v", err)
	}
	if !bytes.Equal(data, patchGz) {
		t.Fatal("stored wip.patch.gz changed across concurrent updates")
	}
}
