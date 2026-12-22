package hub

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// forkRecordingSpawner records the SpawnSpecs handed to it so tests can
// assert on what the forked session was provisioned with.
type forkRecordingSpawner struct {
	mu    sync.Mutex
	specs []SpawnSpec
}

func (f *forkRecordingSpawner) Spawn(_ context.Context, spec SpawnSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.specs = append(f.specs, spec)
	return "http://127.0.0.1:9", nil
}
func (f *forkRecordingSpawner) Endpoint(string) (string, bool)     { return "", false }
func (f *forkRecordingSpawner) Running(string) bool                { return false }
func (f *forkRecordingSpawner) WaitExit(context.Context, string)   {}
func (f *forkRecordingSpawner) Stop(context.Context, string) error { return nil }
func (f *forkRecordingSpawner) CloseAll() error                    { return nil }

func (f *forkRecordingSpawner) lastSpec(t *testing.T) SpawnSpec {
	t.Helper()
	specs := f.lastSpecs(t)
	if len(specs) == 0 {
		t.Fatal("spawner recorded no spawns")
	}
	return specs[len(specs)-1]
}

func (f *forkRecordingSpawner) lastSpecs(t *testing.T) []SpawnSpec {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]SpawnSpec(nil), f.specs...)
}

// TestForkSessionAppliesOverrides verifies that explicit toolchain/size/model/
// provider/name overrides are applied to the forked metadata and the spawn
// spec, and that the source session is left untouched.
func TestForkSessionAppliesOverrides(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
		ModelConfig: map[string]any{"provider": "openai", "modelId": "gpt-x"},
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{
		"name":      "my-fork",
		"toolchain": "rust",
		"size":      "medium",
		"provider":  "anthropic",
		"model":     "claude-y",
	})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if forked.SessionID == "" || forked.SessionID == "sess-fork-src" {
		t.Fatalf("forked session id = %q, want fresh id", forked.SessionID)
	}
	if forked.SessionName != "my-fork" {
		t.Fatalf("name = %q, want %q", forked.SessionName, "my-fork")
	}
	if forked.Toolchain != "rust" {
		t.Fatalf("toolchain = %q, want %q", forked.Toolchain, "rust")
	}
	if forked.Size != sessions.SizeMedium {
		t.Fatalf("size = %q, want %q", forked.Size, sessions.SizeMedium)
	}
	if got := forked.ModelConfig["provider"]; got != "anthropic" {
		t.Fatalf("provider = %v, want %q", got, "anthropic")
	}
	if got := forked.ModelConfig["modelId"]; got != "claude-y" {
		t.Fatalf("modelId = %v, want %q", got, "claude-y")
	}
	if forked.ForkedFrom != "sess-fork-src" {
		t.Fatalf("forked_from = %q, want %q", forked.ForkedFrom, "sess-fork-src")
	}

	spec := sp.lastSpec(t)
	if spec.Toolchain != "rust" || spec.Size != sessions.SizeMedium {
		t.Fatalf("spawn spec toolchain/size = %q/%q, want rust/medium", spec.Toolchain, spec.Size)
	}
	if spec.Provider != "anthropic" || spec.Model != "claude-y" {
		t.Fatalf("spawn spec provider/model = %q/%q, want anthropic/claude-y", spec.Provider, spec.Model)
	}
	if spec.SessionName != "my-fork" {
		t.Fatalf("spawn spec name = %q, want %q", spec.SessionName, "my-fork")
	}

	// The source session must remain untouched.
	raw, err := store.Get(context.Background(), sessions.MetadataKey("sess-fork-src"))
	if err != nil {
		t.Fatal(err)
	}
	var src sessions.Metadata
	if err := json.Unmarshal(raw, &src); err != nil {
		t.Fatal(err)
	}
	if src.Toolchain != "golang" || src.Size != sessions.SizeSmall {
		t.Fatalf("source mutated: toolchain=%q size=%q", src.Toolchain, src.Size)
	}
	if src.ModelConfig["provider"] != "openai" || src.ModelConfig["modelId"] != "gpt-x" {
		t.Fatalf("source model config mutated: %v", src.ModelConfig)
	}
}

// TestForkSessionEmptyBodyBackwardsCompat verifies that an empty "{}" request
// body inherits every value from the source session.
func TestForkSessionEmptyBodyBackwardsCompat(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeMedium,
		ModelConfig: map[string]any{"provider": "openai", "modelId": "gpt-x"},
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if forked.SessionName != "src-name (fork)" {
		t.Fatalf("name = %q, want %q", forked.SessionName, "src-name (fork)")
	}
	if forked.Toolchain != "golang" || forked.Size != sessions.SizeMedium {
		t.Fatalf("toolchain/size = %q/%q, want golang/medium", forked.Toolchain, forked.Size)
	}
	if forked.ModelConfig["provider"] != "openai" || forked.ModelConfig["modelId"] != "gpt-x" {
		t.Fatalf("model config = %v, want provider openai/modelId gpt-x", forked.ModelConfig)
	}

	spec := sp.lastSpec(t)
	if spec.Toolchain != "golang" || spec.Size != sessions.SizeMedium {
		t.Fatalf("spawn spec toolchain/size = %q/%q, want golang/medium", spec.Toolchain, spec.Size)
	}
	if spec.Provider != "openai" || spec.Model != "gpt-x" {
		t.Fatalf("spawn spec provider/model = %q/%q, want openai/gpt-x", spec.Provider, spec.Model)
	}
}

// TestForkSessionInvalidSize verifies that a non-preset size is rejected with 400.
func TestForkSessionInvalidSize(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{"size": "huge"})
	if resp.StatusCode != http.StatusBadRequest {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d (want %d): %s", resp.StatusCode, http.StatusBadRequest, string(b))
	}
	_ = resp.Body.Close()

	if len(sp.lastSpecs(t)) > 0 {
		t.Fatal("spawner must not be called when size validation fails")
	}
}

// TestForkSessionNameOnlyOverride verifies that a name-only override leaves
// every other value inherited from the source session.
func TestForkSessionNameOnlyOverride(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "python",
		Size:        sessions.SizeLarge,
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{"name": "renamed"})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if forked.SessionName != "renamed" {
		t.Fatalf("name = %q, want %q", forked.SessionName, "renamed")
	}
	if forked.Toolchain != "python" || forked.Size != sessions.SizeLarge {
		t.Fatalf("toolchain/size = %q/%q, want python/large", forked.Toolchain, forked.Size)
	}
}

// TestForkSessionRejectsThinkingOnNonReasoningModel verifies that a fork
// onto a non-reasoning model rejects an inherited non-off thinking level
// with 400 (mirroring create-time validation), and that a reasoning model
// override keeps the level.
func TestForkSessionRejectsThinkingOnNonReasoningModel(t *testing.T) {
	t.Parallel()
	newSrv := func(t *testing.T) (*sessions.DirStore, *forkRecordingSpawner, *httptest.Server) {
		t.Helper()
		store, err := sessions.NewDirStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		seedMeta(t, store, sessions.Metadata{
			SessionID:   "sess-fork-src",
			SessionName: "src-name",
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusClosed,
			Toolchain:   "golang",
			Size:        sessions.SizeSmall,
			ModelConfig: map[string]any{"provider": "gateway", "modelId": "model-alpha", "thinkingLevel": "high"},
		})
		sp := &forkRecordingSpawner{}
		srv := NewServer(Config{Store: store, Spawner: sp, Catalog: piconfig.DefaultCatalog()})
		ts := httptest.NewServer(srv.Routes())
		t.Cleanup(ts.Close)
		return store, sp, ts
	}

	t.Run("non-reasoning override rejected", func(t *testing.T) {
		_, sp, ts := newSrv(t)
		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{"model": "model-beta"})
		if resp.StatusCode != http.StatusBadRequest {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("fork status = %d (want 400): %s", resp.StatusCode, string(b))
		}
		_ = resp.Body.Close()
		if specs := sp.lastSpecs(t); len(specs) > 0 {
			t.Fatalf("spawner called %d times on rejected fork, want 0", len(specs))
		}
	})

	t.Run("reasoning override keeps level", func(t *testing.T) {
		_, sp, ts := newSrv(t)
		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{"model": "model-alpha"})
		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
		}
		var forked sessions.Metadata
		if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if lvl := forked.ModelConfig["thinkingLevel"]; lvl != "high" {
			t.Fatalf("thinkingLevel = %v, want high", lvl)
		}
		if spec := sp.lastSpec(t); spec.ThinkingLevel != "high" {
			t.Fatalf("spawn spec ThinkingLevel = %q, want high", spec.ThinkingLevel)
		}
	})

	t.Run("inherited level on reasoning source allowed", func(t *testing.T) {
		_, _, ts := newSrv(t)
		resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
		}
		_ = resp.Body.Close()
	})
}

// TestForkSessionCopiesWipPatch verifies that a source session with a rescued
// WIP patch has the patch object copied into the fork's store (rehydration
// depends on the object key), but the fork's metadata does NOT carry
// HasWipPatch/WipPatchBaseSHA: the patch was captured for the source's run
// and is consumed at fork startup (issue #227).
func TestForkSessionCopiesWipPatch(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wipObj, err := sessions.GzipBytes([]byte("diff --git a/f.txt b/f.txt\n"))
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:       "sess-fork-src",
		SessionName:     "src-name",
		SessionKind:     sessions.KindInteractive,
		Status:          sessions.StatusClosed,
		Toolchain:       "golang",
		Size:            sessions.SizeSmall,
		HasWipPatch:     true,
		WipPatchBaseSHA: "base-sha-123",
	})
	if err := store.Put(context.Background(), sessions.WipPatchKey("sess-fork-src"), wipObj, sessions.PartContentType); err != nil {
		t.Fatal(err)
	}
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if forked.ForkedFrom != "sess-fork-src" {
		t.Fatalf("forked_from = %q, want sess-fork-src", forked.ForkedFrom)
	}
	if forked.HasWipPatch {
		t.Fatal("fork HasWipPatch = true, want false (patch is consumed at fork startup)")
	}
	if forked.WipPatchBaseSHA != "" {
		t.Fatalf("fork WipPatchBaseSHA = %q, want empty", forked.WipPatchBaseSHA)
	}

	cp, err := store.Get(context.Background(), sessions.WipPatchKey(forked.SessionID))
	if err != nil {
		t.Fatalf("fork wip patch: %v", err)
	}
	if string(cp) != string(wipObj) {
		t.Fatal("fork wip patch bytes differ from source")
	}
}

// TestForkSessionNoWipPatchLeavesNoObject verifies that a source session
// without a rescued WIP patch produces no patch object on the fork.
func TestForkSessionNoWipPatchLeavesNoObject(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if forked.HasWipPatch {
		t.Fatal("fork HasWipPatch = true, want false")
	}
	if forked.WipPatchBaseSHA != "" {
		t.Fatalf("fork WipPatchBaseSHA = %q, want empty", forked.WipPatchBaseSHA)
	}
	if _, err := store.Get(context.Background(), sessions.WipPatchKey(forked.SessionID)); err == nil {
		t.Fatal("fork wip patch object exists, want none")
	}
}

// TestForkSessionPreservesSourceKind verifies that a fork of a planner
// session stays KindPlanner end-to-end (forked metadata + spawn spec, so the
// planner sandbox prompt and draft tools apply), while an interactive source
// keeps today's KindInteractive behavior (issue #780).
func TestForkSessionPreservesSourceKind(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-planner",
		SessionName: "plan-src",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-int",
		SessionName: "int-src",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	for _, c := range []struct {
		src  string
		want sessions.Kind
	}{
		{"sess-fork-planner", sessions.KindPlanner},
		{"sess-fork-int", sessions.KindInteractive},
	} {
		resp := postJSONRaw(t, ts.URL+"/api/sessions/"+c.src+"/fork", map[string]any{})
		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("fork of %s status = %d: %s", c.src, resp.StatusCode, string(b))
		}
		var forked sessions.Metadata
		if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if forked.SessionKind != c.want {
			t.Fatalf("fork of %s kind = %q, want %q", c.src, forked.SessionKind, c.want)
		}
		if forked.ForkedFrom != c.src {
			t.Fatalf("fork of %s forked_from = %q", c.src, forked.ForkedFrom)
		}
	}
	specs := sp.lastSpecs(t)
	if len(specs) != 2 {
		t.Fatalf("spawner spawns = %d, want 2", len(specs))
	}
	if got := specs[0].SessionKind; got != sessions.KindPlanner {
		t.Fatalf("planner-fork spawn spec kind = %q, want planner", got)
	}
	if got := specs[1].SessionKind; got != sessions.KindInteractive {
		t.Fatalf("interactive-fork spawn spec kind = %q, want interactive", got)
	}
}

// TestForkSessionIssuesKindCredentials verifies that the fork core issues
// the derived credentials the preserved kind requires, mirroring the create
// and rejoin paths (issue #780 review): a planner fork gets the derived
// per-session MCP bearer (verified against the fork's own session ID + repo
// scope, so the sandbox's SESSION_HUB_MCP_TOKEN authenticates on /mcp and
// the draft write tools' SessionOwnerID gate resolves), an analyst fork gets
// a read-only analyst token, and an interactive fork gets neither.
func TestForkSessionIssuesKindCredentials(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-creds-planner",
		SessionName: "plan-src",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Repo:        "O/R",
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-creds-analyst",
		SessionName: "analyst-src",
		SessionKind: sessions.KindAnalyst,
		Status:      sessions.StatusClosed,
		Repo:        "o/r",
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-creds-int",
		SessionName: "int-src",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Repo:        "o/r",
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{
		Store:           store,
		Spawner:         sp,
		TokenSigningKey: []byte("fork-creds-test-signing-key-32b+"),
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	for _, src := range []string{"sess-fork-creds-planner", "sess-fork-creds-analyst", "sess-fork-creds-int"} {
		resp := postJSONRaw(t, ts.URL+"/api/sessions/"+src+"/fork", map[string]any{})
		if resp.StatusCode != http.StatusCreated {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("fork of %s status = %d: %s", src, resp.StatusCode, string(b))
		}
		_ = resp.Body.Close()
	}
	specs := sp.lastSpecs(t)
	if len(specs) != 3 {
		t.Fatalf("spawner spawns = %d, want 3", len(specs))
	}

	// Planner fork: the derived per-session MCP bearer, pinned to the FORK's
	// session ID and the source's (lowercased) repo.
	planner := specs[0]
	if planner.AnalystToken != "" {
		t.Fatalf("planner-fork analyst token = %q, want empty", planner.AnalystToken)
	}
	if planner.McpToken == "" {
		t.Fatal("planner-fork spawn spec has no McpToken; the fork would have no /mcp credentials")
	}
	if gotID, gotRepo, ok := srv.tokens.VerifyMCPToken(planner.McpToken); !ok || gotID != planner.SessionID || gotRepo != "o/r" {
		t.Fatalf("planner-fork MCP token verify = (%q, %q, ok=%v), want (%q, o/r, true)", gotID, gotRepo, ok, planner.SessionID)
	}

	// Analyst fork: the read-only analyst token, no MCP bearer.
	analyst := specs[1]
	if analyst.AnalystToken == "" {
		t.Fatal("analyst-fork spawn spec has no AnalystToken")
	}
	if !srv.tokens.VerifyAnalyst(analyst.AnalystToken) {
		t.Fatal("analyst-fork analyst token does not verify")
	}
	if analyst.McpToken != "" {
		t.Fatalf("analyst-fork McpToken = %q, want empty", analyst.McpToken)
	}

	// Interactive fork: neither credential.
	interactive := specs[2]
	if interactive.AnalystToken != "" || interactive.McpToken != "" {
		t.Fatalf("interactive-fork credentials = analyst %q / mcp %q, want both empty", interactive.AnalystToken, interactive.McpToken)
	}
}

// TestForkSessionInheritsSlackThreadMapping verifies that a fork copies the
// source's ThreadStore (session key → channel, thread_ts) mapping so the
// fork's events thread onto the source's original root (issue #780).
func TestForkSessionInheritsSlackThreadMapping(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	threads := notify.NewMemoryThreadStore(time.Hour)
	if err := threads.Put(ctx, "sess-fork-src", "C-wave", "111.222", ""); err != nil {
		t.Fatal(err)
	}
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp, NotifyThreadStore: threads})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	ch, tsRef, _, ok, err := threads.Lookup(ctx, forked.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || ch != "C-wave" || tsRef != "111.222" {
		t.Fatalf("fork thread mapping = (%q, %q, ok=%v), want (C-wave, 111.222, true)", ch, tsRef, ok)
	}
}

// TestForkSessionThreadMappingAbsentDegrades verifies that an absent source
// mapping is a graceful degradation: the fork is still created, and its
// first notification simply opens a fresh root (issue #780).
func TestForkSessionThreadMappingAbsentDegrades(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-fork-src",
		SessionName: "src-name",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusClosed,
		Toolchain:   "golang",
		Size:        sessions.SizeSmall,
	})
	threads := notify.NewMemoryThreadStore(time.Hour)
	sp := &forkRecordingSpawner{}
	srv := NewServer(Config{Store: store, Spawner: sp, NotifyThreadStore: threads})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp := postJSONRaw(t, ts.URL+"/api/sessions/sess-fork-src/fork", map[string]any{})
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("fork status = %d: %s", resp.StatusCode, string(b))
	}
	var forked sessions.Metadata
	if err := json.NewDecoder(resp.Body).Decode(&forked); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if _, _, _, ok, err := threads.Lookup(ctx, forked.SessionID); err != nil || ok {
		t.Fatalf("fork thread lookup = (ok=%v, err=%v), want (false, nil): fresh root degradation", ok, err)
	}
}
