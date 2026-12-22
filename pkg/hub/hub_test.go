package hub_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"github.com/wrossmorrow/k8s-agents/ui"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

var (
	sessiondBuildOnce sync.Once
	sessiondBinDir    string
	sessiondBinPath   string
	sessiondBinErr    error
)

// TestMain sets FAKE_PI_SPEED process-wide (so the E2E tests can call
// t.Parallel, which is incompatible with t.Setenv) and cleans up the shared
// pi-sessiond build after the suite.
func TestMain(m *testing.M) {
	if err := os.Setenv("FAKE_PI_SPEED", "0"); err != nil {
		fmt.Fprintln(os.Stderr, "set FAKE_PI_SPEED:", err)
		os.Exit(1)
	}
	code := m.Run()
	if sessiondBinDir != "" {
		_ = os.RemoveAll(sessiondBinDir)
	}
	os.Exit(code)
}

// buildSessiondBin builds pi-sessiond once per test binary and shares the
// binary between the E2E tests instead of building it per test.
func buildSessiondBin(t *testing.T) string {
	t.Helper()
	sessiondBuildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "pi-sessiond-bin")
		if err != nil {
			sessiondBinErr = err
			return
		}
		sessiondBinDir = dir
		sessiondBinPath = filepath.Join(dir, "pi-sessiond")
		cmd := exec.Command("go", "build", "-o", sessiondBinPath, "./cmd/pi-sessiond")
		cmd.Dir = repoRoot(t)
		if out, err := cmd.CombinedOutput(); err != nil {
			sessiondBinErr = fmt.Errorf("build pi-sessiond: %w\n%s", err, out)
		}
	})
	if sessiondBinErr != nil {
		t.Fatal(sessiondBinErr)
	}
	return sessiondBinPath
}

func postJSON(t *testing.T, url string, body any) *http.Response {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

// waitForProvisioned polls the recorder-served mux until the session's
// persisted status reaches want. Create is request-detached (issue #348):
// the starting → active/paused transition lands shortly after the 201.
func waitForProvisioned(t *testing.T, h http.Handler, id string, want sessions.Status) sessions.Metadata {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var m sessions.Metadata
	for time.Now().Before(deadline) {
		r := httptest.NewRequest(http.MethodGet, "/api/sessions/"+id, nil)
		r.Host = "127.0.0.1:8787"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		_ = json.Unmarshal(w.Body.Bytes(), &m)
		if m.Status == want {
			return m
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session %s status %q (last %q)", id, want, m.Status)
	return m
}

// waitForActive polls GET /api/sessions/{id} until the session reports status
// active. Session create is request-detached (issue #348): the 201 arrives
// while the sandbox is still provisioning, so tests must wait for the spawn
// to settle before exercising the live session.
func waitForActive(t *testing.T, url, id string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url + "/api/sessions/" + id)
		if err == nil {
			var m sessions.Metadata
			err := json.NewDecoder(resp.Body).Decode(&m)
			_ = resp.Body.Close()
			if err == nil && m.Status == sessions.StatusActive {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session %s to become active", id)
}

// TestEndToEndCreateLeavePauseBrowseRejoinCloseFork exercises the full
// Milestone 1 lifecycle locally with session-hub + LocalSpawner + pi-sessiond +
// fake-pi.mjs + DirStore.
func TestEndToEndCreateLeavePauseBrowseRejoinCloseFork(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}

	sessiondBin := buildSessiondBin(t)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workRoot := t.TempDir()
	fakePi := filepath.Join(repoRoot(t), "testdata", "fake-pi.mjs")

	var hubSrv *hub.Server
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin:      sessiondBin,
		WorkRoot:         workRoot,
		PiBin:            "node",
		PiArgs:           fakePi,
		FlushIntervalSec: 60,
		OnExit: func(id string) {
			if hubSrv != nil {
				hubSrv.NotifyExit(id)
			}
		},
	})
	defer func() { _ = spawner.CloseAll() }()

	hubSrv = hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Catalog: piconfig.DefaultCatalog(),
		UIFS:    ui.FS(),
	})
	ts := httptest.NewServer(hubSrv.Routes())
	defer ts.Close()
	hubSrv.SetHubBaseURL(ts.URL)

	// 1. CREATE a new interactive session.
	resp := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"name":      "e2e-session",
		"repo":      "wrossmorrow/k8s-agents",
		"toolchain": "golang",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	if id == "" || created.Status != sessions.StatusStarting || created.Running {
		t.Fatalf("unexpected created session: %+v", created)
	}
	waitForActive(t, ts.URL, id)

	// 2. ATTACH SSE, send prompt, wait for agent_settled, then LEAVE (disconnect SSE).
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 15*time.Second)
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/s/"+id+"/api/events", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	settledCh := make(chan struct{})
	go func() {
		defer func() { _ = sseResp.Body.Close() }()
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			if strings.Contains(sc.Text(), `"agent_settled"`) {
				close(settledCh)
				return
			}
		}
	}()

	cmdResp := postJSON(t, ts.URL+"/s/"+id+"/api/cmd", map[string]any{"type": "prompt", "message": "hello first turn"})
	if cmdResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(cmdResp.Body)
		t.Fatalf("prompt 1 status = %d: %s", cmdResp.StatusCode, string(b))
	}
	_ = cmdResp.Body.Close()

	select {
	case <-settledCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for agent_settled on turn 1")
	}
	// Leave (disconnect SSE).
	sseCancel()

	// Create an uncommitted file in the session's scratch git workspace to verify workspace.bundle save/restore.
	dirtyFile := filepath.Join(workRoot, id, "uncommitted.txt")
	if err := os.WriteFile(dirtyFile, []byte("saved across pause\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. PAUSE the session -> flushes part 0, saves workspace.bundle, exits daemon (0 running daemons).
	pauseResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/pause", map[string]any{})
	if pauseResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(pauseResp.Body)
		t.Fatalf("pause status = %d: %s", pauseResp.StatusCode, string(b))
	}
	var paused sessions.Metadata
	if err := json.NewDecoder(pauseResp.Body).Decode(&paused); err != nil {
		t.Fatal(err)
	}
	_ = pauseResp.Body.Close()
	if paused.Status != sessions.StatusPaused || spawner.Running(id) {
		t.Fatalf("expected paused with 0 running daemons, got status=%q running=%v", paused.Status, spawner.Running(id))
	}
	if _, err := store.Get(context.Background(), sessions.ClosedKey(id)); err != sessions.ErrNotFound {
		t.Fatalf("pause must NOT write _closed, got err=%v", err)
	}
	if _, err := store.Get(context.Background(), sessions.WorkspaceBundleKey(id)); err != nil {
		t.Fatalf("expected workspace.bundle saved on pause: %v", err)
	}

	// 4. BROWSE read-only transcript with 0 running daemons.
	trResp, err := http.Get(ts.URL + "/api/sessions/" + id + "/transcript")
	if err != nil {
		t.Fatal(err)
	}
	var tr struct {
		Status   sessions.Status  `json:"status"`
		Messages []map[string]any `json:"messages"`
	}
	if err := json.NewDecoder(trResp.Body).Decode(&tr); err != nil {
		t.Fatal(err)
	}
	_ = trResp.Body.Close()
	if tr.Status != sessions.StatusPaused || len(tr.Messages) < 2 {
		t.Fatalf("unexpected paused transcript: status=%q messages=%d", tr.Status, len(tr.Messages))
	}

	// Delete the local uncommitted file to prove Rejoin restores it from workspace.bundle.
	if err := os.Remove(dirtyFile); err != nil {
		t.Fatal(err)
	}

	// 5. REJOIN -> spawns fresh pi-sessiond, restores workspace.bundle + JSONL + lastOffset.
	rejoinResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/rejoin", map[string]any{})
	if rejoinResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(rejoinResp.Body)
		t.Fatalf("rejoin status = %d: %s", rejoinResp.StatusCode, string(b))
	}
	_ = rejoinResp.Body.Close()

	restoredBytes, err := os.ReadFile(dirtyFile)
	if err != nil || string(restoredBytes) != "saved across pause\n" {
		t.Fatalf("workspace.bundle did not restore uncommitted.txt: %q (err=%v)", string(restoredBytes), err)
	}

	// Send turn 2 and verify a second part is appended without overwriting part-000000000000.
	sseCtx2, sseCancel2 := context.WithTimeout(context.Background(), 15*time.Second)
	defer sseCancel2()
	sseReq2, _ := http.NewRequestWithContext(sseCtx2, http.MethodGet, ts.URL+"/s/"+id+"/api/events", nil)
	sseResp2, err := http.DefaultClient.Do(sseReq2)
	if err != nil {
		t.Fatal(err)
	}
	settledCh2 := make(chan struct{})
	go func() {
		defer func() { _ = sseResp2.Body.Close() }()
		sc := bufio.NewScanner(sseResp2.Body)
		for sc.Scan() {
			if strings.Contains(sc.Text(), `"agent_settled"`) {
				close(settledCh2)
				return
			}
		}
	}()

	cmdResp2 := postJSON(t, ts.URL+"/s/"+id+"/api/cmd", map[string]any{"type": "prompt", "message": "hello second turn"})
	if cmdResp2.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(cmdResp2.Body)
		t.Fatalf("prompt 2 status = %d: %s", cmdResp2.StatusCode, string(b))
	}
	_ = cmdResp2.Body.Close()
	select {
	case <-settledCh2:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for agent_settled on turn 2")
	}

	// 6. CLOSE -> writes _closed + composes compacted.jsonl.gz with both turns.
	closeResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/close", map[string]any{})
	if closeResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(closeResp.Body)
		t.Fatalf("close status = %d: %s", closeResp.StatusCode, string(b))
	}
	_ = closeResp.Body.Close()

	parts, err := store.List(context.Background(), sessions.PartsPrefix(id))
	if err != nil || len(parts) < 2 {
		t.Fatalf("expected >= 2 distinct parts after pause+rejoin, got %v (err=%v)", parts, err)
	}
	if _, err := store.Get(context.Background(), sessions.CompactedKey(id)); err != nil {
		t.Fatalf("expected compacted.jsonl.gz on close: %v", err)
	}

	// Rejoining a closed session must fail with 409 Conflict.
	rejoinClosed := postJSON(t, ts.URL+"/api/sessions/"+id+"/rejoin", map[string]any{})
	_ = rejoinClosed.Body.Close()
	if rejoinClosed.StatusCode != http.StatusConflict {
		t.Fatalf("rejoin closed status = %d, want 409", rejoinClosed.StatusCode)
	}

	// 7. FORK the closed session into a new active session.
	forkResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/fork", map[string]any{})
	if forkResp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(forkResp.Body)
		t.Fatalf("fork status = %d: %s", forkResp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(forkResp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = forkResp.Body.Close()
	if forked.ForkedFrom != id || forked.Status != sessions.StatusActive {
		t.Fatalf("unexpected forked metadata: %+v", forked)
	}
}

// TestThinkingLevelCreateSpawnFlush covers the spawn-time --thinking flow:
// create-time validation, hub metadata recording, spawn-time propagation to
// fake-pi via pi-sessiond (PI_THINKING_LEVEL -> --thinking), and flush-time
// reflection of mid-session set_thinking_level changes in metadata.
func TestThinkingLevelCreateSpawnFlush(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}

	sessiondBin := buildSessiondBin(t)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fakePi := filepath.Join(repoRoot(t), "testdata", "fake-pi.mjs")

	var hubSrv *hub.Server
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin:      sessiondBin,
		WorkRoot:         t.TempDir(),
		PiBin:            "node",
		PiArgs:           fakePi,
		FlushIntervalSec: 60,
		OnExit: func(id string) {
			if hubSrv != nil {
				hubSrv.NotifyExit(id)
			}
		},
	})
	defer func() { _ = spawner.CloseAll() }()

	hubSrv = hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Catalog: piconfig.DefaultCatalog(),
		UIFS:    ui.FS(),
	})
	ts := httptest.NewServer(hubSrv.Routes())
	defer ts.Close()
	hubSrv.SetHubBaseURL(ts.URL)

	// 1. CREATE with a reasoning model (model-alpha) + thinking_level high.
	resp := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"name":           "think-high",
		"model":          "model-alpha",
		"thinking_level": "high",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	if lvl, _ := created.ModelConfig["thinkingLevel"].(string); lvl != "high" {
		t.Fatalf("created metadata thinkingLevel = %v, want high", created.ModelConfig["thinkingLevel"])
	}
	// Create is request-detached (issue #348): wait for the spawn to settle
	// before driving the live session over /s/{id}/api/cmd.
	waitForActive(t, ts.URL, id)

	// GET metadata carries the recorded level.
	getResp, err := http.Get(ts.URL + "/api/sessions/" + id)
	if err != nil {
		t.Fatal(err)
	}
	var fetched sessions.Metadata
	if err := json.NewDecoder(getResp.Body).Decode(&fetched); err != nil {
		t.Fatal(err)
	}
	_ = getResp.Body.Close()
	if lvl, _ := fetched.ModelConfig["thinkingLevel"].(string); lvl != "high" {
		t.Fatalf("fetched metadata thinkingLevel = %v, want high", fetched.ModelConfig["thinkingLevel"])
	}

	// 2. The spawned session actually runs at the requested level: fake-pi
	// honors --thinking high, so get_state reports thinkingLevel=high.
	stateResp := postJSON(t, ts.URL+"/s/"+id+"/api/cmd", map[string]any{"type": "get_state"})
	if stateResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(stateResp.Body)
		t.Fatalf("get_state status = %d: %s", stateResp.StatusCode, string(b))
	}
	var stateOut struct {
		Data struct {
			ThinkingLevel string `json:"thinkingLevel"`
		} `json:"data"`
	}
	if err := json.NewDecoder(stateResp.Body).Decode(&stateOut); err != nil {
		t.Fatal(err)
	}
	_ = stateResp.Body.Close()
	if stateOut.Data.ThinkingLevel != "high" {
		t.Fatalf("spawned get_state thinkingLevel = %q, want high", stateOut.Data.ThinkingLevel)
	}

	// 3. Mid-session set_thinking_level -> the next flush's metadata reflects
	// the new level (ModelConfigFromState carries state.thinkingLevel).
	setResp := postJSON(t, ts.URL+"/s/"+id+"/api/cmd", map[string]any{"type": "set_thinking_level", "level": "low"})
	if setResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(setResp.Body)
		t.Fatalf("set_thinking_level status = %d: %s", setResp.StatusCode, string(b))
	}
	_ = setResp.Body.Close()

	pauseResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/pause", map[string]any{})
	if pauseResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(pauseResp.Body)
		t.Fatalf("pause status = %d: %s", pauseResp.StatusCode, string(b))
	}
	var paused sessions.Metadata
	if err := json.NewDecoder(pauseResp.Body).Decode(&paused); err != nil {
		t.Fatal(err)
	}
	_ = pauseResp.Body.Close()
	if lvl, _ := paused.ModelConfig["thinkingLevel"].(string); lvl != "low" {
		t.Fatalf("flushed metadata thinkingLevel = %v, want low", paused.ModelConfig["thinkingLevel"])
	}

	// 4. Non-reasoning model (model-beta) rejects a non-off level.
	badModel := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"name":           "think-bad-model",
		"model":          "model-beta",
		"thinking_level": "high",
	})
	_ = badModel.Body.Close()
	if badModel.StatusCode != http.StatusBadRequest {
		t.Fatalf("non-reasoning model create status = %d, want 400", badModel.StatusCode)
	}

	// 5. Invalid level is rejected.
	badLevel := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"name":           "think-bad-level",
		"thinking_level": "ultra",
	})
	_ = badLevel.Body.Close()
	if badLevel.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid level create status = %d, want 400", badLevel.StatusCode)
	}

	// 6. "off" is allowed on a non-reasoning model.
	okOff := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"name":           "think-off",
		"model":          "model-beta",
		"thinking_level": "off",
	})
	if okOff.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(okOff.Body)
		t.Fatalf("off level create status = %d: %s", okOff.StatusCode, string(b))
	}
	var offCreated sessions.Metadata
	if err := json.NewDecoder(okOff.Body).Decode(&offCreated); err != nil {
		t.Fatal(err)
	}
	_ = okOff.Body.Close()
	// Let the detached spawn settle so its daemon is fully up (and later
	// stopped by CloseAll) before TempDir cleanup runs (issue #348).
	waitForActive(t, ts.URL, offCreated.SessionID)
}

// TestPlannerTurnEndEventE2E verifies the full daemon → hub turn-end signal
// chain (issue #554): a planner session running fake-pi (which emits
// agent_end at turn end) makes pi-sessiond POST the turn-end signal to the
// hub's internal ingest path, and the hub publishes a planner_turn_end event
// carrying the session id and repo.
func TestPlannerTurnEndEventE2E(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}

	sessiondBin := buildSessiondBin(t)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workRoot := t.TempDir()
	fakePi := filepath.Join(repoRoot(t), "testdata", "fake-pi.mjs")

	var hubSrv *hub.Server
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin:      sessiondBin,
		WorkRoot:         workRoot,
		PiBin:            "node",
		PiArgs:           fakePi,
		FlushIntervalSec: 60,
		OnExit: func(id string) {
			if hubSrv != nil {
				hubSrv.NotifyExit(id)
			}
		},
	})
	defer func() { _ = spawner.CloseAll() }()

	hubSrv = hub.NewServer(hub.Config{
		Store:   store,
		Spawner: spawner,
		Catalog: piconfig.DefaultCatalog(),
		UIFS:    ui.FS(),
	})
	ts := httptest.NewServer(hubSrv.Routes())
	defer ts.Close()
	hubSrv.SetHubBaseURL(ts.URL)

	// 1. CREATE a planner session.
	resp := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"kind":      "planner",
		"name":      "plan-e2e",
		"repo":      "wrossmorrow/k8s-agents",
		"toolchain": "golang",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	waitForActive(t, ts.URL, id)

	// 2. Run one turn; fake-pi ends it with agent_end, which must reach the
	// event log as planner_turn_end.
	cmdResp := postJSON(t, ts.URL+"/s/"+id+"/api/cmd", map[string]any{"type": "prompt", "message": "plan the thing"})
	if cmdResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(cmdResp.Body)
		t.Fatalf("prompt status = %d: %s", cmdResp.StatusCode, string(b))
	}
	_ = cmdResp.Body.Close()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		evs, err := hubSrv.EventLog().List(context.Background(), events.EventFilter{
			Type: "planner_turn_end", SessionID: id, Limit: 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) >= 1 {
			var p struct {
				Type      string `json:"type"`
				Repo      string `json:"repo"`
				SessionID string `json:"session_id"`
			}
			if err := json.Unmarshal(evs[0].Payload, &p); err != nil {
				t.Fatal(err)
			}
			if p.Type != "planner_turn_end" || p.SessionID != id || p.Repo != "wrossmorrow/k8s-agents" {
				t.Fatalf("unexpected planner_turn_end payload: %s", evs[0].Payload)
			}
			if evs[0].Repo != "wrossmorrow/k8s-agents" {
				t.Fatalf("event repo = %q, want wrossmorrow/k8s-agents", evs[0].Repo)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for planner_turn_end for session %s", id)
}

// TestPlannerWaveWrapUpE2E is the spawner-parity E2E for the planner wave
// wrap-up (issue #778): a signed GitHub "issues closed" webhook lands on the
// hub, the task lifecycle advances the planner's last open task to done, and
// the wave-completion hook delivers the wrap-up prompt through the internal
// dispatch path to the planner's LIVE LocalSpawner daemon (fake-pi), which
// runs the turn to completion (planner_turn_end). The hub-owned WaveWrapUpAt
// stamp is persisted exactly once.
func TestPlannerWaveWrapUpE2E(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}

	sessiondBin := buildSessiondBin(t)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workRoot := t.TempDir()
	fakePi := filepath.Join(repoRoot(t), "testdata", "fake-pi.mjs")

	var hubSrv *hub.Server
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin:      sessiondBin,
		WorkRoot:         workRoot,
		PiBin:            "node",
		PiArgs:           fakePi,
		FlushIntervalSec: 60,
		OnExit: func(id string) {
			if hubSrv != nil {
				hubSrv.NotifyExit(id)
			}
		},
	})
	defer func() { _ = spawner.CloseAll() }()

	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	hubSrv = hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             spawner,
		Catalog:             piconfig.DefaultCatalog(),
		UIFS:                ui.FS(),
		Tasks:               tasks,
		TasksWaveWrapUp:     true,
		GitHubWebhookSecret: "e2e-wave-secret",
	})
	ts := httptest.NewServer(hubSrv.Routes())
	defer ts.Close()
	hubSrv.SetHubBaseURL(ts.URL)

	// Wire the task watcher as the webhook handler so the signed delivery
	// drives the task lifecycle exactly like production.
	watcher := hub.NewTaskWatcher(hubSrv, nil, 0)
	hubSrv.SetGitHubWebhookHandler(watcher.HandleGitHubWebhookEvent)

	// 1. CREATE the planner session and wait for its live sandbox.
	resp := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"kind":      "planner",
		"name":      "wave-plan-e2e",
		"repo":      "o/r",
		"toolchain": "golang",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	waitForActive(t, ts.URL, id)

	// 2. Seed the planner's single-task wave (issue #1, in flight).
	task := &state.Task{
		ID:               "task-wave-e2e",
		Repo:             "o/r",
		Title:            "Wave task",
		Body:             "body",
		Status:           state.TaskStatusSolving,
		PlannerSessionID: id,
		ExternalRef: &state.TaskExternalRef{
			Provider: "github",
			Number:   1,
			URL:      "https://github.com/o/r/issues/1",
		},
	}
	if err := tasks.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	// 3. POST a signed "issues closed" webhook for the wave's issue.
	body := []byte(`{"action":"closed","issue":{"number":1,"state":"closed","state_reason":"completed","title":"Wave task","repository":{"full_name":"o/r"},"html_url":"https://github.com/o/r/issues/1"}}`)
	mac := hmac.New(sha256.New, []byte("e2e-wave-secret"))
	mac.Write(body)
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/webhooks/github", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "issues")
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	webhookResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = webhookResp.Body.Close()
	if webhookResp.StatusCode != http.StatusOK {
		t.Fatalf("webhook status = %d, want 200", webhookResp.StatusCode)
	}

	// 4. The wrap-up prompt reaches the live daemon and the turn runs:
	// fake-pi ends it with planner_turn_end, and WaveWrapUpAt is stamped.
	deadline := time.Now().Add(30 * time.Second)
	stamped := false
	for time.Now().Before(deadline) {
		getResp, err := http.Get(ts.URL + "/api/sessions/" + id)
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		_ = json.NewDecoder(getResp.Body).Decode(&m)
		_ = getResp.Body.Close()
		if m.WaveWrapUpAt != "" {
			stamped = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !stamped {
		t.Fatalf("timed out waiting for WaveWrapUpAt on session %s", id)
	}
	for time.Now().Before(deadline) {
		evs, err := hubSrv.EventLog().List(context.Background(), events.EventFilter{
			Type: "planner_turn_end", SessionID: id, Limit: 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) >= 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for planner_turn_end (wrap-up turn) for session %s", id)
}

// TestPlannerWaveWrapUpClosedForkE2E is the spawner-parity E2E for the
// closed-session wave wrap-up (issue #780): the planner is closed before
// its wave completes, so the wave hook stamps WaveWrapUpAt on the original
// session, forks it in-process through the LocalSpawner (the k8s proxy), and
// delivers the wrap-up prompt to the fork — the fork's turn runs to
// completion (planner_turn_end on the FORK's session id) with the planner
// kind preserved.
func TestPlannerWaveWrapUpClosedForkE2E(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}

	sessiondBin := buildSessiondBin(t)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workRoot := t.TempDir()
	fakePi := filepath.Join(repoRoot(t), "testdata", "fake-pi.mjs")

	var hubSrv *hub.Server
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin:      sessiondBin,
		WorkRoot:         workRoot,
		PiBin:            "node",
		PiArgs:           fakePi,
		FlushIntervalSec: 60,
		OnExit: func(id string) {
			if hubSrv != nil {
				hubSrv.NotifyExit(id)
			}
		},
	})
	defer func() { _ = spawner.CloseAll() }()

	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	hubSrv = hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             spawner,
		Catalog:             piconfig.DefaultCatalog(),
		UIFS:                ui.FS(),
		Tasks:               tasks,
		TasksWaveWrapUp:     true,
		GitHubWebhookSecret: "e2e-wave-fork-secret",
	})
	ts := httptest.NewServer(hubSrv.Routes())
	defer ts.Close()
	hubSrv.SetHubBaseURL(ts.URL)

	watcher := hub.NewTaskWatcher(hubSrv, nil, 0)
	hubSrv.SetGitHubWebhookHandler(watcher.HandleGitHubWebhookEvent)

	// 1. CREATE the planner session and wait for its live sandbox.
	resp := postJSON(t, ts.URL+"/api/sessions", map[string]any{
		"kind":      "planner",
		"name":      "wave-plan-closed-e2e",
		"repo":      "o/r",
		"toolchain": "golang",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create status = %d: %s", resp.StatusCode, string(b))
	}
	var created sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	id := created.SessionID
	waitForActive(t, ts.URL, id)

	// 2. CLOSE the planner: closed is terminal for direct delivery, so the
	// wrap-up must route through a fork (issue #780).
	closeResp := postJSON(t, ts.URL+"/api/sessions/"+id+"/close", map[string]any{})
	if closeResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(closeResp.Body)
		t.Fatalf("close status = %d: %s", closeResp.StatusCode, string(b))
	}
	_ = closeResp.Body.Close()

	// 3. Seed the planner's single-task wave (issue #1, in flight).
	task := &state.Task{
		ID:               "task-wave-fork-e2e",
		Repo:             "o/r",
		Title:            "Wave task",
		Body:             "body",
		Status:           state.TaskStatusSolving,
		PlannerSessionID: id,
		ExternalRef: &state.TaskExternalRef{
			Provider: "github",
			Number:   1,
			URL:      "https://github.com/o/r/issues/1",
		},
	}
	if err := tasks.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	// 4. POST a signed "issues closed" webhook for the wave's issue.
	body := []byte(`{"action":"closed","issue":{"number":1,"state":"closed","state_reason":"completed","title":"Wave task","repository":{"full_name":"o/r"},"html_url":"https://github.com/o/r/issues/1"}}`)
	mac := hmac.New(sha256.New, []byte("e2e-wave-fork-secret"))
	mac.Write(body)
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/webhooks/github", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "issues")
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	webhookResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = webhookResp.Body.Close()
	if webhookResp.StatusCode != http.StatusOK {
		t.Fatalf("webhook status = %d, want 200", webhookResp.StatusCode)
	}

	// 5. The wrap-up lands on a FORK of the closed planner: wait for a
	// planner_turn_end event on a session other than the closed original.
	deadline := time.Now().Add(30 * time.Second)
	forkID := ""
	for time.Now().Before(deadline) && forkID == "" {
		evs, err := hubSrv.EventLog().List(context.Background(), events.EventFilter{
			Type: "planner_turn_end", Limit: 50,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			if ev.SessionID != "" && ev.SessionID != id {
				forkID = ev.SessionID
				break
			}
		}
		if forkID == "" {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if forkID == "" {
		t.Fatalf("timed out waiting for planner_turn_end on the wrap-up fork of %s", id)
	}

	// 6. The fork is a live planner session forked from the closed original,
	// and the original carries the at-most-once stamp (unchanged closed).
	getResp, err := http.Get(ts.URL + "/api/sessions/" + forkID)
	if err != nil {
		t.Fatal(err)
	}
	var fork sessions.Metadata
	_ = json.NewDecoder(getResp.Body).Decode(&fork)
	_ = getResp.Body.Close()
	if fork.SessionKind != sessions.KindPlanner {
		t.Fatalf("fork kind = %q, want planner", fork.SessionKind)
	}
	if fork.ForkedFrom != id {
		t.Fatalf("fork forked_from = %q, want %q", fork.ForkedFrom, id)
	}

	origResp, err := http.Get(ts.URL + "/api/sessions/" + id)
	if err != nil {
		t.Fatal(err)
	}
	var orig sessions.Metadata
	_ = json.NewDecoder(origResp.Body).Decode(&orig)
	_ = origResp.Body.Close()
	if orig.WaveWrapUpAt == "" {
		t.Fatalf("original session %s has no WaveWrapUpAt stamp", id)
	}
	if orig.Status != sessions.StatusClosed {
		t.Fatalf("original status = %q, want closed (untouched)", orig.Status)
	}
}
