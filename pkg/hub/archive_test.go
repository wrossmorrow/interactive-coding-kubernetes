package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func buildAgentrunnerArchiveRequest(t *testing.T, token string) *http.Request {
	t.Helper()
	return buildArchiveRequest(t, token, nil)
}

func buildArchiveRequest(t *testing.T, token string, extra map[string]any) *http.Request {
	t.Helper()
	return buildArchiveRequestWithSessionID(t, token, "ar-review-1234", extra)
}

// defaultArchiveTranscriptJSONL is the standard review-session transcript
// body of buildArchiveRequestWithSessionID: a user prompt and a plain-text
// (non-JSON) final assistant message.
const defaultArchiveTranscriptJSONL = "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"review PR #42\"}]}}\n" +
	"{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"Found 2 issues.\"}]}}\n"

func buildArchiveRequestWithSessionID(t *testing.T, token, sessionID string, extra map[string]any) *http.Request {
	t.Helper()
	return buildArchiveRequestWithSessionIDAndTranscript(t, token, sessionID, extra, defaultArchiveTranscriptJSONL)
}

// buildArchiveRequestWithSessionIDAndTranscript is the full archive-request
// builder: standard review-session metadata (extra fields overlaid) plus a
// custom gzipped transcript JSONL part. An empty transcriptJSONL omits the
// transcript part entirely (the metadata-only flush path).
func buildArchiveRequestWithSessionIDAndTranscript(t *testing.T, token, sessionID string, extra map[string]any, transcriptJSONL string) *http.Request {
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
		"session_kind": "review",
		"session_name": "wrossmorrow/k8s-agents#42",
		"repo":         "wrossmorrow/k8s-agents",
		"pr_number":    42,
		"run_id":       "987654321",
		"head_sha":     "deadbeef",
		"provider":     "gateway",
		"model":        "Qwen/Qwen3.8-27B",
		"mode":         "read-only",
		"output":       "pr-review",
		"verdict":      "REQUEST_CHANGES",
		"findings":     2,
		"turns":        4,
		"end_reason":   "closed",
		"started_at":   time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339),
		"ended_at":     time.Now().UTC().Format(time.RFC3339),
		"stats": map[string]any{
			"tokens":    map[string]any{"input": 1000, "output": 250},
			"toolCalls": 3,
		},
	}
	for k, v := range extra {
		metaJSON[k] = v
	}
	b, _ := json.Marshal(metaJSON)
	_, _ = mp.Write(b)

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
		_, _ = tp.Write(gz)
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

func TestAgentrunnerMultipartArchiveIngestAndReadOnlyEnforcement(t *testing.T) {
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

	// 1. Unauthorized upload -> 401.
	wBad := httptest.NewRecorder()
	h.ServeHTTP(wBad, buildAgentrunnerArchiveRequest(t, "wrong-token"))
	if wBad.Code != http.StatusUnauthorized {
		t.Fatalf("bad token status = %d, want 401", wBad.Code)
	}

	// 2. Authorized upload -> 200.
	wOK := httptest.NewRecorder()
	h.ServeHTTP(wOK, buildAgentrunnerArchiveRequest(t, "sink-secret-token"))
	if wOK.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", wOK.Code, wOK.Body.String())
	}

	// 3. Transcript is browsable with 0 running daemons.
	rTr := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234/transcript", nil)
	rTr.Host = "localhost"
	wTr := httptest.NewRecorder()
	h.ServeHTTP(wTr, rTr)
	if wTr.Code != http.StatusOK {
		t.Fatalf("transcript status = %d: %s", wTr.Code, wTr.Body.String())
	}
	var tr struct {
		Status   sessions.Status   `json:"status"`
		Metadata sessions.Metadata `json:"metadata"`
		Messages []map[string]any  `json:"messages"`
	}
	if err := json.Unmarshal(wTr.Body.Bytes(), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.Status != sessions.StatusClosed || tr.Metadata.SessionKind != sessions.KindReview || tr.Metadata.Verdict != "REQUEST_CHANGES" || tr.Metadata.Findings != 2 {
		t.Fatalf("unexpected archived metadata: %+v", tr.Metadata)
	}
	if len(tr.Messages) != 2 {
		t.Fatalf("messages len = %d, want 2", len(tr.Messages))
	}
	if !tr.Metadata.SessionKind.IsAutomated() {
		t.Fatal("review kind must be treated as automated")
	}

	// 4. Attempting to rejoin an automated CI session -> 409 Conflict.
	rRejoin := httptest.NewRequest(http.MethodPost, "/api/sessions/ar-review-1234/rejoin", bytes.NewReader([]byte("{}")))
	rRejoin.Host = "localhost"
	rRejoin.Header.Set("Content-Type", "application/json")
	wRejoin := httptest.NewRecorder()
	h.ServeHTTP(wRejoin, rRejoin)
	if wRejoin.Code != http.StatusConflict {
		t.Fatalf("rejoin automated session status = %d, want 409", wRejoin.Code)
	}
}

// TestAgentrunnerArchivePreservesRunLinkage verifies that a re-archive payload
// omitting run_id/run_attempt does not revert the CI run linkage stamped by
// the first archive (issue #813): exact-attempt JobStore matching depends on
// the stored run_id/run_attempt, so the merge keeps the stamped values.
func TestAgentrunnerArchivePreservesRunLinkage(t *testing.T) {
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

	// First archive stamps the run linkage (run_attempt added via extra).
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{"run_attempt": 3}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	// Re-archive omitting both fields must not clear the stored linkage.
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, buildArchiveRequest(t, "sink-secret-token", map[string]any{"run_id": "", "run_attempt": 0}))
	if w2.Code != http.StatusOK {
		t.Fatalf("re-archive status = %d, want 200 (%s)", w2.Code, w2.Body.String())
	}

	metaBytes, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.RunID != "987654321" {
		t.Fatalf("RunID = %q, want %q", meta.RunID, "987654321")
	}
	if meta.RunAttempt != 3 {
		t.Fatalf("RunAttempt = %d, want 3", meta.RunAttempt)
	}

	// Re-archive with a *different* non-empty run id and no attempt must not
	// carry over the stale stored attempt: it belongs to the old run and would
	// pin the new run to an attempt row that never existed (exact-attempt
	// JobStore matching has no latest-attempt fallback on a miss).
	w3 := httptest.NewRecorder()
	h.ServeHTTP(w3, buildArchiveRequest(t, "sink-secret-token", map[string]any{"run_id": "555000", "run_attempt": 0}))
	if w3.Code != http.StatusOK {
		t.Fatalf("re-archive status = %d, want 200 (%s)", w3.Code, w3.Body.String())
	}

	metaBytes3, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var meta3 sessions.Metadata
	if err := json.Unmarshal(metaBytes3, &meta3); err != nil {
		t.Fatal(err)
	}
	if meta3.RunID != "555000" {
		t.Fatalf("RunID = %q, want %q", meta3.RunID, "555000")
	}
	if meta3.RunAttempt != 0 {
		t.Fatalf("RunAttempt = %d, want 0 (stale attempt from the old run must not be preserved)", meta3.RunAttempt)
	}
}

// TestAgentrunnerArchiveEnrichSplitsSummaryAndError drives the full
// archive-ingest path over a seeded JobStore row (issue #825): the archived
// transcript's structured agent-response summary lands on Job.Summary while
// the metadata error reason lands on Job.Error — and a metadata-only flush
// (no transcript part) fails open to an empty Summary.
func TestAgentrunnerArchiveEnrichSplitsSummaryAndError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	jobs := state.NewMemoryJobStore()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-token",
		Jobs:             jobs,
	})

	// Review-session transcript whose final assistant message carries the
	// structured agent response: the summary lands on Job.Summary and the
	// metadata error on Job.Error (never on Summary).
	reviewed := seedJob(t, jobs, "987654321", 1)
	reviewTranscript := `{"type":"message","message":{"role":"assistant","content":[{"type":"text","text":"{\"verdict\":\"APPROVE\",\"summary\":\"LGTM with nits\"}"}]}}` + "\n"
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, buildArchiveRequestWithSessionIDAndTranscript(t, "sink-token", "ar-review-1234",
		map[string]any{"error": "exit status 1"}, reviewTranscript))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	job, err := jobs.GetJob(ctx, reviewed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Summary != "LGTM with nits" {
		t.Fatalf("job Summary = %q, want %q", job.Summary, "LGTM with nits")
	}
	if job.Error != "exit status 1" {
		t.Fatalf("job Error = %q, want %q", job.Error, "exit status 1")
	}

	// Metadata-only terminal flush (no transcript part) for another run:
	// fail-open — the failure reason lands on Error and Summary stays empty.
	metadataOnly := seedJob(t, jobs, "555000", 1)
	w2 := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w2, buildArchiveRequestWithSessionIDAndTranscript(t, "sink-token", "ar-solve-555",
		map[string]any{"run_id": "555000", "verdict": "", "exit_code": 1, "error": "boom"}, ""))
	if w2.Code != http.StatusOK {
		t.Fatalf("metadata-only archive status = %d, want 200 (%s)", w2.Code, w2.Body.String())
	}
	job2, err := jobs.GetJob(ctx, metadataOnly.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job2.Error != "boom" {
		t.Fatalf("metadata-only job Error = %q, want boom", job2.Error)
	}
	if job2.Summary != "" {
		t.Fatalf("metadata-only job Summary = %q, want empty (fail-open)", job2.Summary)
	}
}

// TestAgentrunnerArchiveDuplicateIssuePRDrop verifies that an ingested archive
// carrying issue_number == pr_number has its issue_number dropped to 0 so the
// bogus alias never lands in the persisted record.
func TestAgentrunnerArchiveDuplicateIssuePRDrop(t *testing.T) {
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

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{"issue_number": 42}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rTr := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234/transcript", nil)
	rTr.Host = "localhost"
	wTr := httptest.NewRecorder()
	h.ServeHTTP(wTr, rTr)
	if wTr.Code != http.StatusOK {
		t.Fatalf("transcript status = %d: %s", wTr.Code, wTr.Body.String())
	}
	var tr struct {
		Status   sessions.Status   `json:"status"`
		Metadata sessions.Metadata `json:"metadata"`
	}
	if err := json.Unmarshal(wTr.Body.Bytes(), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.Metadata.PRNumber != 42 {
		t.Fatalf("pr_number = %d, want 42", tr.Metadata.PRNumber)
	}
	if tr.Metadata.IssueNumber != 0 {
		t.Fatalf("issue_number = %d, want 0 (issue_number == pr_number must be dropped)", tr.Metadata.IssueNumber)
	}
}

// TestAgentrunnerArchiveStampsTaskIDOnIssueLink verifies task linkage
// stamping at archive ingest (issue #730): the record-creation branch of
// POST /internal/archive resolves (repo, issue_number) through the task
// reverse lookup and stamps TaskID; an unmatched issue leaves it empty and
// a re-archive preserves the stamped value across task-less updates.
func TestAgentrunnerArchiveStampsTaskIDOnIssueLink(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	srv := hub.NewServer(hub.Config{
		Store:            store,
		Tasks:            tasks,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	// The task owns issue 9 on wrossmorrow/k8s-agents (the ExternalRef shape
	// the task-backed submission writes).
	task := &state.Task{
		ID:     "task-arch-1",
		Repo:   "wrossmorrow/k8s-agents",
		Title:  "solve thing",
		Body:   "body",
		Status: state.TaskStatusSolving,
		ExternalRef: &state.TaskExternalRef{
			Provider: "github",
			Number:   9,
			URL:      "https://github.com/wrossmorrow/k8s-agents/issues/9",
		},
	}
	if err := tasks.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	getMeta := func(id string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	postArchive := func(extra map[string]any) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", extra))
		if w.Code != http.StatusOK {
			t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
		}
	}

	// Matched issue: record creation stamps the matching task.
	postArchive(map[string]any{"issue_number": 9})
	if got := getMeta("ar-review-1234"); got.TaskID != "task-arch-1" {
		t.Fatalf("stamped TaskID = %q, want task-arch-1", got.TaskID)
	}

	// A re-archive carrying a task-less payload preserves the stamped value.
	postArchive(nil)
	if got := getMeta("ar-review-1234"); got.TaskID != "task-arch-1" {
		t.Fatalf("re-archive TaskID = %q, want task-arch-1 (existing stamp must survive)", got.TaskID)
	}

	// Unmatched issue on a fresh record: the archive lazily mints a Task row
	// for the externally-filed issue (issue #768) and stamps it.
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequestWithSessionID(t, "sink-secret-token", "ar-unmatched-1", map[string]any{"issue_number": 998}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	if got := getMeta("ar-unmatched-1"); got.TaskID == "" || got.IssueNumber != 998 {
		t.Fatalf("unmatched archive = {issue_number: %d, task_id: %q}, want {998, <lazily-created task>}", got.IssueNumber, got.TaskID)
	} else if auto, err := tasks.GetTask(context.Background(), got.TaskID); err != nil || auto.Status != state.TaskStatusSolving {
		t.Fatalf("lazily-created task = %+v, %v, want a solving row", auto, err)
	}

	// A re-archive carrying a different issue_number re-derives the stamp
	// against the new issue (issue numbers are per-repo, so the old stamp
	// would join on the wrong issue).
	task2 := &state.Task{
		ID:     "task-arch-2",
		Repo:   "wrossmorrow/k8s-agents",
		Title:  "solve other",
		Body:   "body",
		Status: state.TaskStatusSolving,
		ExternalRef: &state.TaskExternalRef{
			Provider: "github",
			Number:   10,
			URL:      "https://github.com/wrossmorrow/k8s-agents/issues/10",
		},
	}
	if err := tasks.CreateTask(context.Background(), task2); err != nil {
		t.Fatal(err)
	}
	postArchive(map[string]any{"issue_number": 10})
	if got := getMeta("ar-review-1234"); got.TaskID != "task-arch-2" || got.IssueNumber != 10 {
		t.Fatalf("re-archive issue-10 = {issue_number: %d, task_id: %q}, want {10, task-arch-2}", got.IssueNumber, got.TaskID)
	}

	// A repo re-home with an UNCHANGED issue_number must also re-derive the
	// stamp: issue numbers are per-repo, so a session re-homed to another
	// repo whose issue #10 has no task must not keep the old repo's task
	// attached (mirrors the settings path's repoRetargeted handling).
	task3 := &state.Task{
		ID:     "task-arch-3",
		Repo:   "other/rerun",
		Title:  "solve re-homed",
		Body:   "body",
		Status: state.TaskStatusSolving,
		ExternalRef: &state.TaskExternalRef{
			Provider: "github",
			Number:   10,
			URL:      "https://github.com/other/rerun/issues/10",
		},
	}
	if err := tasks.CreateTask(context.Background(), task3); err != nil {
		t.Fatal(err)
	}
	postArchive(map[string]any{"repo": "other/rerun"})
	if got := getMeta("ar-review-1234"); got.Repo != "other/rerun" || got.TaskID != "task-arch-3" || got.IssueNumber != 10 {
		t.Fatalf("re-archive re-home = {repo: %q, issue_number: %d, task_id: %q}, want {other/rerun, 10, task-arch-3}", got.Repo, got.IssueNumber, got.TaskID)
	}

	// And a re-home to a repo whose issue #10 owns no task clears the stale
	// stamp instead of restoring the old repo's task.
	postArchive(map[string]any{"repo": "other/empty"})
	if got := getMeta("ar-review-1234"); got.Repo != "other/empty" || got.TaskID != "" {
		t.Fatalf("re-archive re-home to task-less repo = {repo: %q, task_id: %q}, want {other/empty, \"\"}", got.Repo, got.TaskID)
	}
}

// erringTaskStore wraps a working task store but fails every LookupByIssueRef
// with a transient (non-ErrTaskNotFound) error, simulating a store hiccup
// during the re-derive lookup.
type erringTaskStore struct {
	*state.MemoryTaskStore
}

func (e erringTaskStore) LookupByIssueRef(ctx context.Context, repo, provider string, issueNumber int) (*state.Task, error) {
	return nil, errors.New("pgconn: connection reset by peer")
}

// TestAgentrunnerArchiveLookupErrorKeepsTaskID verifies the archive re-derive
// branch keeps the stored stamp when the task lookup fails transiently (a
// store error is not a genuine miss): clearing on a hiccup would be sticky —
// later re-archives with an unchanged (repo, issue) take the restore branch
// and never bring the stamp back.
func TestAgentrunnerArchiveLookupErrorKeepsTaskID(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	srv := hub.NewServer(hub.Config{
		Store:            store,
		Tasks:            erringTaskStore{tasks},
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	// Seed a record carrying a good stamp; a re-archive whose issue_number
	// changed triggers the re-derive, which fails transiently and must keep
	// the stored stamp.
	seed := &sessions.Metadata{
		SessionID:   "ar-review-1234",
		Repo:        "wrossmorrow/k8s-agents",
		IssueNumber: 9,
		TaskID:      "task-kept-1",
		Status:      sessions.StatusPaused,
	}
	seedBytes, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(seed.SessionID), seedBytes, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{"issue_number": 10}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	b, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.IssueNumber != 10 {
		t.Fatalf("issue_number = %d, want 10 (the re-archive itself must still apply)", got.IssueNumber)
	}
	if got.TaskID != "task-kept-1" {
		t.Fatalf("TaskID = %q, want task-kept-1 (a transient lookup failure must not clear a good stamp)", got.TaskID)
	}
}

// TestAgentrunnerArchivePreservesExistingIssueNumber verifies that an archive
// whose bogus issue_number == pr_number is dropped to 0 does not detach a
// session that was already linked to a real issue: the existing issue linkage
// is restored before the record is saved (mirroring the ingest path guard).
func TestAgentrunnerArchivePreservesExistingIssueNumber(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "ar-review-1234",
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusClosed,
		PRNumber:    42,
		IssueNumber: 126,
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{"issue_number": 42}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.PRNumber != 42 {
		t.Fatalf("pr_number = %d, want 42", sess.PRNumber)
	}
	if sess.IssueNumber != 126 {
		t.Fatalf("issue_number = %d, want 126 (existing issue linkage must survive the bogus drop)", sess.IssueNumber)
	}
}

// TestAgentrunnerArchivePreservesIssueRefs verifies that the archive-ingest
// path preserves a planner's repo-qualified issue links across an archive
// update that carries none (the agentrunner metadata shape has no
// issue_refs). Without this, a submitted planner loses its cross-repo draft
// cards the moment its session archives, defeating the IssueRefs fan-out
// (mirror mergeHubMetadata and the IssueNumbers preservation; issue #399).
func TestAgentrunnerArchivePreservesIssueRefs(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "ar-review-1234",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "o/a",
		IssueNumber: 51,
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/a", Number: 51},
			{Repo: "o/b", Number: 305},
		},
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if len(sess.IssueRefs) != 2 || sess.IssueRefs[0] != (sessions.IssueRef{Repo: "o/a", Number: 51}) || sess.IssueRefs[1] != (sessions.IssueRef{Repo: "o/b", Number: 305}) {
		t.Fatalf("issue_refs = %+v, want [{o/a 51} {o/b 305}] (cross-repo refs must survive the archive update)", sess.IssueRefs)
	}
	if sess.IssueNumber != 51 {
		t.Fatalf("issue_number = %d, want 51", sess.IssueNumber)
	}
}

// TestAgentrunnerArchiveMintsHomeRepoRefForBareIssueNumber verifies the issue
// -#399 gate parity fix on the archive path: a planner archive that carries a
// bare issue_number without a matching home-repo IssueRef (e.g. the session
// only had cross-repo refs before the archive) would have its IssueNumber
// zeroed by the board's refs-confirmation gate, detaching the planner from
// its card/flow edge. Ingest must append the {meta.Repo, issue_number} ref so
// the gate confirms the link (mirror the settings "Link Issue" fix).
func TestAgentrunnerArchiveMintsHomeRepoRefForBareIssueNumber(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "ar-planner-1234",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "o/a",
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/b", Number: 305},
		},
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{
		"session_id":   "ar-planner-1234",
		"session_kind": "planner",
		"repo":         "o/a",
		"pr_number":    0,
		"issue_number": 51,
	}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-planner-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.IssueNumber != 51 {
		t.Fatalf("issue_number = %d, want 51", sess.IssueNumber)
	}
	hasHomeRef := false
	for _, ref := range sess.IssueRefs {
		if ref.Number == 51 && strings.EqualFold(strings.TrimSpace(ref.Repo), "o/a") {
			hasHomeRef = true
		}
	}
	if !hasHomeRef {
		t.Fatalf("issue_refs = %+v, want a {o/a 51} home-repo ref confirming the bare issue_number", sess.IssueRefs)
	}
	// The cross-repo ref must survive too.
	hasCrossRef := false
	for _, ref := range sess.IssueRefs {
		if ref.Number == 305 && ref.Repo == "o/b" {
			hasCrossRef = true
		}
	}
	if !hasCrossRef {
		t.Fatalf("issue_refs = %+v, want the pre-existing {o/b 305} cross-repo ref preserved", sess.IssueRefs)
	}
}

// TestAgentrunnerArchiveMintsHomeRepoRefFallsBackToExistingRepo covers the
// issue-#97 empty/typo'd-seed case the #399 heal targets: the archive
// payload carries the bare issue_number but NO repo, while the stored record
// knows the home repo. The mint must fall back to existing.Repo (matching the
// IssueNumber/IssueNumbers/IssueRefs preservation right above it), or the
// restored refs fail the board's refs-confirmation gate and detach the
// planner from its card.
func TestAgentrunnerArchiveMintsHomeRepoRefFallsBackToExistingRepo(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:   "ar-planner-norepo",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "o/a",
		IssueRefs: []sessions.IssueRef{
			{Repo: "o/b", Number: 305},
		},
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{
		"session_id":   "ar-planner-norepo",
		"session_kind": "planner",
		"repo":         "",
		"pr_number":    0,
		"issue_number": 51,
	}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-planner-norepo", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.IssueNumber != 51 {
		t.Fatalf("issue_number = %d, want 51", sess.IssueNumber)
	}
	hasHomeRef := false
	for _, ref := range sess.IssueRefs {
		if ref.Number == 51 && strings.EqualFold(strings.TrimSpace(ref.Repo), "o/a") {
			hasHomeRef = true
		}
	}
	if !hasHomeRef {
		t.Fatalf("issue_refs = %+v, want a minted {o/a 51} ref falling back to the stored repo when the archive carries none", sess.IssueRefs)
	}
}

// TestAgentrunnerArchivePreservesRepo verifies the archive-sink counterpart
// of the daemon-flush repo guard (issue #487): an archive payload that
// carries no repo must not wipe the repo recorded at session creation, and
// a non-empty arriving repo still updates it.
func TestAgentrunnerArchivePreservesRepo(t *testing.T) {
	t.Parallel()
	ingest := func(t *testing.T, seed sessions.Metadata, archiveRepo string) sessions.Metadata {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedSessionMeta(t, store, seed)
		srv := hub.NewServer(hub.Config{
			Store:            store,
			ArchiveSinkToken: "sink-secret-token",
		})
		h := srv.Routes()

		payload := map[string]any{
			"session_id":   seed.SessionID,
			"session_kind": "interactive",
			"repo":         archiveRepo,
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", payload))
		if w.Code != http.StatusOK {
			t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
		}

		rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/"+seed.SessionID, nil)
		rGet.Host = "localhost"
		wGet := httptest.NewRecorder()
		h.ServeHTTP(wGet, rGet)
		if wGet.Code != http.StatusOK {
			t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
		}
		var sess sessions.Metadata
		if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
			t.Fatal(err)
		}
		return sess
	}

	t.Run("repo-less archive retains the seeded repo", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "ar-repo-keep",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
		}
		sess := ingest(t, seed, "")
		if sess.Repo != "wrossmorrow/k8s-agents" {
			t.Fatalf("Repo = %q, want retained %q", sess.Repo, "wrossmorrow/k8s-agents")
		}
	})

	t.Run("non-empty archive repo updates the repo", func(t *testing.T) {
		seed := sessions.Metadata{
			SessionID:   "ar-repo-update",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "wrossmorrow/k8s-agents",
		}
		sess := ingest(t, seed, "other/repo")
		if sess.Repo != "other/repo" {
			t.Fatalf("Repo = %q, want updated %q", sess.Repo, "other/repo")
		}
	})
}

// TestAgentrunnerArchivePreservesForkedFrom verifies that fork lineage
// survives an archive update that omits forked_from (the agentrunner metadata
// shape carries no forked_from). Without this, a resumed fork's lineage is
// wiped by its own archive update and the board can no longer tell that the
// source session's WIP patch was consumed by the fork (issue #227).
func TestAgentrunnerArchivePreservesForkedFrom(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:  "ar-fork-1234",
		Status:     sessions.StatusClosed,
		ForkedFrom: "ar-src-1234",
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveRequest(t, "sink-secret-token", map[string]any{"session_id": "ar-fork-1234", "session_kind": "interactive"}))
	if w.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-fork-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.ForkedFrom != "ar-src-1234" {
		t.Fatalf("forked_from = %q, want ar-src-1234 (fork lineage must survive archive updates)", sess.ForkedFrom)
	}
}

// TestAgentrunnerArchiveResourceSummary verifies that resource_summary in the
// archive metadata is persisted (readable via GET /api/sessions/{id}) and that
// a follow-up archive update omitting resource_summary preserves the earlier
// roll-up.
func TestAgentrunnerArchiveResourceSummary(t *testing.T) {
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

	resourceSummary := map[string]any{
		"cpu_sec":         42.5,
		"throttled_sec":   1.25,
		"peak_mem_bytes":  2_500_000_000,
		"peak_disk_bytes": 4_000_000_000,
		"peak_pids":       12,
		"peak_threads":    30,
	}

	// 1. Archive update with resource_summary -> 200, summary persisted.
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, buildArchiveRequest(t, "sink-secret-token", map[string]any{"resource_summary": resourceSummary}))
	if w1.Code != http.StatusOK {
		t.Fatalf("archive with resource_summary status = %d (%s)", w1.Code, w1.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d (%s)", wGet.Code, wGet.Body.String())
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.ResourceSummary == nil {
		t.Fatal("metadata.resource_summary missing after archive upload")
	}
	if sess.ResourceSummary.CPUSec != 42.5 || sess.ResourceSummary.ThrottledSec != 1.25 ||
		sess.ResourceSummary.PeakMemBytes != 2_500_000_000 || sess.ResourceSummary.PeakDiskBytes != 4_000_000_000 ||
		sess.ResourceSummary.PeakPids != 12 || sess.ResourceSummary.PeakThreads != 30 {
		t.Fatalf("unexpected resource_summary: %+v", sess.ResourceSummary)
	}

	// 2. Follow-up archive update WITHOUT resource_summary -> previous summary preserved.
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, buildArchiveRequest(t, "sink-secret-token", nil))
	if w2.Code != http.StatusOK {
		t.Fatalf("follow-up archive status = %d (%s)", w2.Code, w2.Body.String())
	}

	rGet2 := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234", nil)
	rGet2.Host = "localhost"
	wGet2 := httptest.NewRecorder()
	h.ServeHTTP(wGet2, rGet2)
	if wGet2.Code != http.StatusOK {
		t.Fatalf("GET session after follow-up status = %d", wGet2.Code)
	}
	var sess2 sessions.Metadata
	if err := json.Unmarshal(wGet2.Body.Bytes(), &sess2); err != nil {
		t.Fatal(err)
	}
	if sess2.ResourceSummary == nil {
		t.Fatal("follow-up update wiped the preserved resource_summary")
	}
	if sess2.ResourceSummary.CPUSec != 42.5 || sess2.ResourceSummary.PeakThreads != 30 {
		t.Fatalf("resource_summary not preserved: %+v", sess2.ResourceSummary)
	}
}

// TestAgentrunnerArchiveResourceSummaryZeroPreserves verifies that a follow-up
// archive update carrying an explicit all-zero resource_summary does not wipe a
// previously persisted non-zero roll-up (mirroring mergeHubMetadata).
func TestAgentrunnerArchiveResourceSummaryZeroPreserves(t *testing.T) {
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

	nonZeroSummary := map[string]any{
		"cpu_sec":         42.5,
		"throttled_sec":   1.25,
		"peak_mem_bytes":  2_500_000_000,
		"peak_disk_bytes": 4_000_000_000,
		"peak_pids":       12,
		"peak_threads":    30,
	}
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, buildArchiveRequest(t, "sink-secret-token", map[string]any{"resource_summary": nonZeroSummary}))
	if w1.Code != http.StatusOK {
		t.Fatalf("archive with resource_summary status = %d (%s)", w1.Code, w1.Body.String())
	}

	// Follow-up update carrying an explicit all-zero roll-up.
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, buildArchiveRequest(t, "sink-secret-token", map[string]any{"resource_summary": map[string]any{
		"cpu_sec":         0,
		"throttled_sec":   0,
		"peak_mem_bytes":  0,
		"peak_disk_bytes": 0,
		"peak_pids":       0,
		"peak_threads":    0,
	}}))
	if w2.Code != http.StatusOK {
		t.Fatalf("follow-up archive status = %d (%s)", w2.Code, w2.Body.String())
	}

	rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/ar-review-1234", nil)
	rGet.Host = "localhost"
	wGet := httptest.NewRecorder()
	h.ServeHTTP(wGet, rGet)
	if wGet.Code != http.StatusOK {
		t.Fatalf("GET session status = %d", wGet.Code)
	}
	var sess sessions.Metadata
	if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.ResourceSummary == nil {
		t.Fatal("zero-valued resource_summary wiped the preserved roll-up")
	}
	if sess.ResourceSummary.CPUSec != 42.5 || sess.ResourceSummary.ThrottledSec != 1.25 ||
		sess.ResourceSummary.PeakMemBytes != 2_500_000_000 || sess.ResourceSummary.PeakDiskBytes != 4_000_000_000 ||
		sess.ResourceSummary.PeakPids != 12 || sess.ResourceSummary.PeakThreads != 30 {
		t.Fatalf("resource_summary not preserved: %+v", sess.ResourceSummary)
	}
}

// TestArchiveTerminalOutcomePersistedAndPreserved verifies POST
// /internal/archive persists the optional terminal outcome fields
// (error/exit_code), that a follow-up archive update omitting them
// preserves the recorded outcome, and that an archive carrying neither
// stores zero values with no error/exit_code keys in the persisted
// metadata.json (omitempty back-compat with older archives).
func TestArchiveTerminalOutcomePersistedAndPreserved(t *testing.T) {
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

	getMeta := func(t *testing.T, id string) sessions.Metadata {
		t.Helper()
		rGet := httptest.NewRequest(http.MethodGet, "/api/sessions/"+id, nil)
		rGet.Host = "localhost"
		wGet := httptest.NewRecorder()
		h.ServeHTTP(wGet, rGet)
		if wGet.Code != http.StatusOK {
			t.Fatalf("GET /api/sessions/%s status = %d (%s)", id, wGet.Code, wGet.Body.String())
		}
		var sess sessions.Metadata
		if err := json.Unmarshal(wGet.Body.Bytes(), &sess); err != nil {
			t.Fatal(err)
		}
		return sess
	}

	// 1. Archive with error + exit_code persists both.
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, buildArchiveRequest(t, "sink-secret-token", map[string]any{
		"error":     "exceeded maxTurns (100)",
		"exit_code": 1,
	}))
	if w1.Code != http.StatusOK {
		t.Fatalf("archive status = %d (%s)", w1.Code, w1.Body.String())
	}
	sess := getMeta(t, "ar-review-1234")
	if sess.Error != "exceeded maxTurns (100)" || sess.ExitCode != 1 {
		t.Fatalf("terminal outcome not persisted: error=%q exit_code=%d", sess.Error, sess.ExitCode)
	}

	// 2. A follow-up update that omits both fields preserves the outcome.
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, buildArchiveRequest(t, "sink-secret-token", nil))
	if w2.Code != http.StatusOK {
		t.Fatalf("follow-up archive status = %d (%s)", w2.Code, w2.Body.String())
	}
	sess = getMeta(t, "ar-review-1234")
	if sess.Error != "exceeded maxTurns (100)" || sess.ExitCode != 1 {
		t.Fatalf("terminal outcome not preserved across an update omitting it: error=%q exit_code=%d", sess.Error, sess.ExitCode)
	}

	// 3. An archive carrying neither field stores zero values, and the
	// persisted metadata.json contains no error/exit_code keys (omitempty).
	w3 := httptest.NewRecorder()
	h.ServeHTTP(w3, buildArchiveRequest(t, "sink-secret-token", map[string]any{"session_id": "ar-ok-5678"}))
	if w3.Code != http.StatusOK {
		t.Fatalf("clean archive status = %d (%s)", w3.Code, w3.Body.String())
	}
	sess = getMeta(t, "ar-ok-5678")
	if sess.Error != "" || sess.ExitCode != 0 {
		t.Fatalf("clean archive recorded an outcome: error=%q exit_code=%d", sess.Error, sess.ExitCode)
	}
	gb, err := store.Get(context.Background(), sessions.MetadataKey("ar-ok-5678"))
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(gb, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["error"]; ok {
		t.Fatalf("metadata.json contains an error key for a clean archive: %s", gb)
	}
	if _, ok := raw["exit_code"]; ok {
		t.Fatalf("metadata.json contains an exit_code key for a clean archive: %s", gb)
	}
}

// TestAgentrunnerArchivePreservesHubOwnedEgressFields proves the terminal
// archive upload does not silently drop the hub-owned egress denial /
// escalation fields (issue #362/#363): the archive payload carries none of
// them, so the closure inside handleInternalArchive must restore them from
// the stored record (mirror mergeHubMetadata). Without this, the sticky
// LastEgressEscalationRef stamping a decided "approved — retry now" /
// "denied" outcome vanishes exactly when the run finishes (PR #467 review).
func TestAgentrunnerArchivePreservesHubOwnedEgressFields(t *testing.T) {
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

	seed := sessions.Metadata{
		SessionID:               "ar-review-1234",
		Status:                  sessions.StatusActive,
		EgressDenied:            true,
		EgressDeniedHost:        "registry.npmjs.org",
		EgressEscalationRef:     "agentrun/escalation-1",
		LastEgressEscalationRef: "agentrun/escalation-0",
	}
	b, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey("ar-review-1234"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	wOK := httptest.NewRecorder()
	h.ServeHTTP(wOK, buildAgentrunnerArchiveRequest(t, "sink-secret-token"))
	if wOK.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", wOK.Code, wOK.Body.String())
	}

	data, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.Status != sessions.StatusClosed {
		t.Fatalf("archived status = %q, want closed", m.Status)
	}
	if !m.EgressDenied || m.EgressDeniedHost != "registry.npmjs.org" {
		t.Fatalf("egress denial fields not preserved: denied=%v host=%q", m.EgressDenied, m.EgressDeniedHost)
	}
	if m.EgressEscalationRef != "agentrun/escalation-1" {
		t.Fatalf("egress_escalation_ref = %q, want agentrun/escalation-1", m.EgressEscalationRef)
	}
	if m.LastEgressEscalationRef != "agentrun/escalation-0" {
		t.Fatalf("last_egress_escalation_ref = %q, want agentrun/escalation-0 (approved — retry now outcome must survive the final archive)", m.LastEgressEscalationRef)
	}
}

// TestHandleInternalArchivePreservesAuthor verifies the issue #583 hub-owned
// creator invariant: Author stamped on an existing session survives a
// POST /internal/archive update that carries no author field.
func TestHandleInternalArchivePreservesAuthor(t *testing.T) {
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

	seed := sessions.Metadata{
		SessionID: "ar-review-1234",
		Status:    sessions.StatusActive,
		Author:    "alice",
	}
	b, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey("ar-review-1234"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	wOK := httptest.NewRecorder()
	h.ServeHTTP(wOK, buildAgentrunnerArchiveRequest(t, "sink-secret-token"))
	if wOK.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", wOK.Code, wOK.Body.String())
	}

	data, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.Author != "alice" {
		t.Fatalf("archived Author = %q, want %q", m.Author, "alice")
	}
}

func TestHandleInternalArchivePinsRepoUnderRepoScope(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
		Auth:             hub.AuthConfig{Mode: hub.AuthModeProxyHeaders},
		Authorizer:       pinRepoTestAuthorizer{},
	})
	h := srv.Routes()

	seed := sessions.Metadata{
		SessionID: "ar-review-1234",
		Status:    sessions.StatusActive,
		Repo:      "o/victim",
		Author:    "alice",
	}
	b, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey("ar-review-1234"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	wOK := httptest.NewRecorder()
	h.ServeHTTP(wOK, buildArchiveRequest(t, "sink-secret-token", map[string]any{"repo": "o/attacker"}))
	if wOK.Code != http.StatusOK {
		t.Fatalf("archive status = %d, want 200 (%s)", wOK.Code, wOK.Body.String())
	}

	data, err := store.Get(context.Background(), sessions.MetadataKey("ar-review-1234"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.Repo != "o/victim" {
		t.Fatalf("archived Repo = %q, want %q", m.Repo, "o/victim")
	}
}

// TestAgentrunnerArchivePreservesPodGeneration verifies the hub-owned
// pod generation stamp (issue #923) survives archive updates: the
// `if existing != nil` preservation block mirrors mergeHubMetadata, so an
// archive update (active resync or terminal close) must carry the stored
// generation forward instead of resetting it to 0, and an archive payload
// carrying pod_generation must not seed or forge it.
func TestAgentrunnerArchivePreservesPodGeneration(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedSessionMeta(t, store, sessions.Metadata{
		SessionID:     "ar-gen-1234",
		Status:        sessions.StatusActive,
		PodGeneration: 3,
		ResumedAt:     time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339),
	})
	srv := hub.NewServer(hub.Config{
		Store:            store,
		ArchiveSinkToken: "sink-secret-token",
	})
	h := srv.Routes()

	getGen := func() int64 {
		t.Helper()
		data, err := store.Get(context.Background(), sessions.MetadataKey("ar-gen-1234"))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
		return m.PodGeneration
	}

	// 1. Mid-run active resync: the stored generation must survive and the
	// payload must not forge it (pod_generation 99 in the payload).
	active := archiveMeta("ar-gen-1234", "active")
	active["pod_generation"] = 99
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", active, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("active archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	if got := getGen(); got != 3 {
		t.Fatalf("PodGeneration after active resync = %d, want the stored 3", got)
	}

	// 2. Terminal close update: same preservation invariant.
	closed := archiveMeta("ar-gen-1234", "closed")
	closed["end_reason"] = "completed"
	w = httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", closed, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("closed archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	if got := getGen(); got != 3 {
		t.Fatalf("PodGeneration after close = %d, want the stored 3", got)
	}
}

// TestAgentrunnerArchiveFreshPathDropsPodGeneration verifies issue #939:
// the hub-owned pod generation stamp (issue #923) is dropped
// unconditionally on the fresh archive path (existing == nil), mirroring
// the SubmittedDrafts/TaskID first-flush drops in handleInternalFlush — a
// sink-supplied pod_generation on a first archive must never seed the
// stamp. (The existing-row carry-over from #929 is covered by
// TestAgentrunnerArchivePreservesPodGeneration.)
func TestAgentrunnerArchiveFreshPathDropsPodGeneration(t *testing.T) {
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

	fresh := archiveMeta("ar-gen-fresh", "closed")
	fresh["pod_generation"] = 99
	w := httptest.NewRecorder()
	h.ServeHTTP(w, buildArchiveMultipart(t, "sink-secret-token", fresh, ""))
	if w.Code != http.StatusOK {
		t.Fatalf("fresh archive status = %d, want 200 (%s)", w.Code, w.Body.String())
	}

	data, err := store.Get(context.Background(), sessions.MetadataKey("ar-gen-fresh"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.PodGeneration != 0 {
		t.Fatalf("PodGeneration on a fresh archive = %d, want 0 (a sink-supplied pod_generation must not seed the hub-owned stamp)", m.PodGeneration)
	}
}
