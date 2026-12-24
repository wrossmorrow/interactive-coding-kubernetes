// Command pi-sessiond runs the headless per-sandbox daemon managing a single
// `pi --mode rpc` session, writing model-agnostic Agent Router models.json,
// shipping JSONL parts and workspace.bundle to session-hub over HTTP, and
// pausing cleanly on /api/pause, idle timeout, or SIGTERM.
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/pirpc"
	"github.com/wrossmorrow/k8s-agents/pkg/sessiond"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"github.com/wrossmorrow/k8s-agents/pkg/telemetry"
	"github.com/wrossmorrow/k8s-agents/pkg/workspace"
)

func main() {
	sessionID := envOr("SESSION_ID", sessions.NewID())
	sessionName := os.Getenv("SESSION_NAME")
	sessionKind := sessions.Kind(envOr("SESSION_KIND", string(sessions.KindInteractive)))
	addr := envOr("PI_SESSIOND_ADDR", "127.0.0.1:8787")
	// PI_SESSIOND_ADDR_FILE (issue #706): when set, the daemon atomically
	// writes the ACTUAL bound address (ln.Addr().String()) to this file after
	// a successful bind. Launchers combine it with PI_SESSIOND_ADDR port 0
	// for race-free ephemeral port discovery (bind-then-report instead of
	// probe-then-release). Unset -> behavior unchanged.
	addrFile := strings.TrimSpace(os.Getenv("PI_SESSIOND_ADDR_FILE"))
	workDir := envOr("PI_WORK_DIR", mustGetwd())
	agentDir := envOr("PI_AGENT_DIR", filepath.Join(os.TempDir(), "pi-agent-"+sessionID))
	hubURL := strings.TrimSpace(os.Getenv("SESSION_HUB_URL"))
	// SESSION_HUB_URL/TOKEN are the archive-ingest endpoint + bearer. On the
	// K8s (envoy) backend the bearer is injected by the in-pod credential
	// proxy at SESSION_HUB_URL (EGR-14a, issue #407), so SESSION_HUB_TOKEN is
	// absent and the hub authenticates daemon RPC with the per-session
	// PI_SESSIOND_TOKEN instead. LocalSpawner (just dev) sets neither the URL
	// rewrite nor a distinct RPC token, so the pre-#407 SESSION_HUB_TOKEN
	// fallback stays the RPC bearer there.
	hubToken := strings.TrimSpace(os.Getenv("SESSION_HUB_TOKEN"))
	// SESSION_POD_GENERATION (issue #923): the hub-stamped sandbox generation
	// this daemon was spawned with. The daemon echoes it back on every
	// metadata flush so the hub can ignore flushes that arrive late from a
	// previous (dead) pod generation. Unset/0 = legacy, unchanged behavior.
	podGeneration := int64(envIntOr("SESSION_POD_GENERATION", 0))
	authToken := envOr("PI_SESSIOND_TOKEN", hubToken)
	toolchain := os.Getenv("TOOLCHAIN")
	flushInterval := time.Duration(envIntOr("PI_FLUSH_INTERVAL_SECONDS", 30)) * time.Second
	idleTimeout := time.Duration(envIntOr("PI_IDLE_PAUSE_SECONDS", 0)) * time.Second
	// Metrics collection is enabled by default; the kill-switch env can disable
	// it entirely (no file, no route) for very idle sessions or constrained
	// images.
	metricsEnabled := envBoolOr("PI_METRICS_ENABLED", true)
	metricsInterval := envIntOr("PI_METRICS_INTERVAL_SECONDS", 5)
	if metricsInterval < 1 {
		metricsInterval = 1
	}
	if metricsInterval > 60 {
		metricsInterval = 60
	}

	var store sessions.Store
	if hubURL != "" {
		store = sessions.NewHTTPStore(hubURL, sessionID, hubToken)
		// Issue #939: echo the hub-stamped generation on every object PUT
		// (sessions.PodGenerationHeader) so the hub can fence object writes
		// that arrive late from a dead pod generation, mirroring the metadata
		// flush echo.
		store.(*sessions.HTTPStore).SetPodGeneration(podGeneration)
	}

	// Prepare agent config dir (models.json + AGENTS.md) and session file path.
	sessionsDir := filepath.Join(agentDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o700); err != nil {
		log.Fatalf("create sessions dir: %v", err)
	}
	sessionFile := filepath.Join(sessionsDir, sessionID+".jsonl")

	cat := piconfig.DefaultCatalog()
	if catPath := os.Getenv("PI_MODEL_CATALOG"); catPath != "" {
		loaded, err := piconfig.LoadCatalog(catPath)
		if err != nil {
			log.Fatalf("load model catalog: %v", err)
		}
		cat = loaded
	}
	if gw := strings.TrimSpace(os.Getenv("AGENT_GATEWAY_URL")); gw != "" {
		cat.GatewayEndpoint = gw
	}
	var agentsMD string
	if agentsPath := os.Getenv("PI_AGENTS_MD"); agentsPath != "" {
		if b, err := os.ReadFile(agentsPath); err == nil {
			agentsMD = string(b)
		}
	}
	// Issue #683: planner sessions register the hub's read-only MCP endpoint
	// as the session-hub MCP server (mcp.json); other kinds get no MCP config.
	var mcpServerURL string
	if sessionKind == sessions.KindPlanner {
		mcpServerURL = strings.TrimSpace(os.Getenv("SESSION_HUB_MCP_URL"))
	}
	if err := piconfig.WriteConfigDir(agentDir, piconfig.WriteOptions{
		Catalog:      cat,
		GatewayToken: os.Getenv("AGENT_GATEWAY_TOKEN"),
		MCPServerURL: mcpServerURL,
		AgentsMD:     agentsMD,
		Attribution: piconfig.Attribution{
			SessionID:   sessionID,
			SessionName: sessionName,
			SessionKind: string(sessionKind),
			GitHubRepo:  os.Getenv("GITHUB_REPO"),
			GitHubPR:    envIntOr("GITHUB_PR", 0),
		},
	}); err != nil {
		log.Fatalf("write pi config dir: %v", err)
	}

	uploader := sessions.NewUploader(store, flushInterval, sessions.DefaultMaxPartBytes, nil)
	uploader.SetWorkDir(workDir)

	// Clone the target GitHub repo (if configured and not yet present) before
	// rehydrating workspace.bundle so unpushed commits and dirty edits apply
	// cleanly on top of the cloned repository. Analyst sessions have zero repo access.
	if sessionKind != sessions.KindAnalyst {
		if repo := strings.TrimSpace(os.Getenv("GITHUB_REPO")); repo != "" {
			cloneCtx, cloneCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			if err := workspace.EnsureCloned(cloneCtx, workDir, repo, os.Getenv("GITHUB_BRANCH")); err != nil {
				log.Printf("clone repo %s warning: %v", repo, err)
			}
			cloneCancel()
		}
	}

	// Rehydrate existing transcript + workspace.bundle + upload offset if this
	// session is being rejoined or forked.
	if store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		var rewrittenLen int64 = -1
		if raw, err := sessions.ReadRawJSONL(ctx, store, sessionID); err == nil && len(raw) > 0 {
			rewritten := sessions.RewriteSessionHeaderCWD(raw, workDir)
			if err := os.WriteFile(sessionFile, rewritten, 0o600); err != nil {
				log.Printf("rehydrate session file warning: %v", err)
			} else if len(rewritten) != len(raw) {
				rewrittenLen = int64(len(rewritten))
			}
		}
		if bundle, err := store.Get(ctx, sessions.WorkspaceBundleKey(sessionID)); err == nil && len(bundle) > 0 {
			if err := workspace.RestoreBundle(ctx, workDir, bundle); err != nil {
				log.Printf("restore workspace.bundle warning: %v", err)
			}
		}
		// Rehydrate the rescued WIP patch (if any) so terminated sessions can
		// be continued with their uncommitted work. Best-effort / fail-open.
		if patchObj, err := store.Get(ctx, sessions.WipPatchKey(sessionID)); err == nil && len(patchObj) > 0 {
			if patch, err := sessions.GunzipBytes(patchObj, 32<<20); err != nil {
				log.Printf("wip patch warning: %v", err)
			} else if err := workspace.ApplyPatch(ctx, workDir, patch); err != nil {
				log.Printf("apply wip patch warning: %v", err)
			}
		}
		if _, err := uploader.Hydrate(ctx, sessionID, sessionFile); err != nil {
			log.Printf("hydrate uploader warning: %v", err)
		} else if rewrittenLen >= 0 {
			uploader.AdjustOffset(sessionID, rewrittenLen)
			// Issue #823: when the rehydration rewrite left the local prefix
			// SHORTER than the stored compacted.jsonl.gz base, the resumed run's
			// new parts would start at offsets ReadRawJSONL shadows as
			// pre-compaction, silently dropping the post-resume turns from every
			// store read. Rebase the compacted base to the rehydrated prefix so
			// the new offsets are always fetched. Best-effort / fail-open like
			// the rest of the resume path.
			if err := uploader.RebaseResumedPrefix(ctx, sessionID); err != nil {
				log.Printf("resume compacted-base rebase warning: %v", err)
			}
		}
		cancel()
	}

	piBin := envOr("PI_BIN", "pi")
	var piArgs []string
	if rawArgs := strings.TrimSpace(os.Getenv("PI_ARGS")); rawArgs != "" {
		piArgs = strings.Fields(rawArgs)
	} else {
		piArgs = []string{"--mode", "rpc"}
		if extPath := envOr("PI_EXTENSION_PATH", ""); extPath != "" {
			piArgs = append(piArgs, "--extension", extPath)
		}
		if provider := envOr("PI_PROVIDER", cat.DefaultProvider); provider != "" {
			piArgs = append(piArgs, "--provider", provider)
		}
		if model := envOr("PI_MODEL", cat.DefaultModel); model != "" {
			piArgs = append(piArgs, "--model", model)
		}
	}
	piArgs = append(piArgs, "--session", sessionFile)
	if sessionName != "" {
		piArgs = append(piArgs, "--name", sessionName)
	}
	// Thinking level applies on both the default-args path and the PI_ARGS
	// path (e.g. `just dev` / E2E with fake-pi), so it goes after the
	// PI_ARGS branch alongside --session/--name.
	if thinking := strings.TrimSpace(os.Getenv("PI_THINKING_LEVEL")); thinking != "" {
		piArgs = append(piArgs, "--thinking", thinking)
	}

	// Scrub hub/gateway/cloud tokens before exec'ing pi so bash tool calls
	// inside the sandbox cannot read them. Analyst sessions receive ONLY their
	// separate read-only SESSION_ANALYST_URL (plus SESSION_ANALYST_TOKEN in
	// local/dev mode, where no credential proxy injects the bearer — EGR-14a,
	// issue #407). Accepted residual (EGR-14b territory): PI_SESSIOND_TOKEN is
	// scrubbed from pi's env but remains readable via /proc/1/environ; it
	// grants control of exactly this agent's own daemon and never archive
	// ingest, so it is intentionally not scrubbed from the daemon process.
	extraEnv := map[string]string{
		"PI_CODING_AGENT_DIR": agentDir,
		"SESSION_ID":          sessionID,
		"SESSION_NAME":        sessionName,
		"SESSION_KIND":        string(sessionKind),
	}
	if sessionKind == sessions.KindAnalyst {
		if u := strings.TrimSpace(os.Getenv("SESSION_ANALYST_URL")); u != "" {
			extraEnv["SESSION_ANALYST_URL"] = u
		}
		if t := strings.TrimSpace(os.Getenv("SESSION_ANALYST_TOKEN")); t != "" {
			extraEnv["SESSION_ANALYST_TOKEN"] = t
		}
	}
	// Issue #683: planner MCP wiring. SESSION_HUB_MCP_TOKEN is scrubbed from
	// the inherited environment (pkg/piconfig/env.go) so tool calls cannot
	// pick it up by ambient inheritance; it is re-added here explicitly so
	// pi's MCP client can resolve the ${SESSION_HUB_MCP_TOKEN} header
	// reference in mcp.json at config level (same pattern as the analyst
	// token in local/dev mode).
	if sessionKind == sessions.KindPlanner {
		if u := strings.TrimSpace(os.Getenv("SESSION_HUB_MCP_URL")); u != "" {
			extraEnv["SESSION_HUB_MCP_URL"] = u
		}
		if t := strings.TrimSpace(os.Getenv("SESSION_HUB_MCP_TOKEN")); t != "" {
			extraEnv["SESSION_HUB_MCP_TOKEN"] = t
		}
	}
	piEnv := piconfig.ScrubEnv(os.Environ(), extraEnv)

	rpc := pirpc.NewClient(piBin, piArgs, piEnv, workDir)
	if err := rpc.Start(); err != nil {
		log.Fatalf("start pi rpc: %v", err)
	}

	var metrics *telemetry.Collector
	if metricsEnabled {
		metricsPath := filepath.Join(agentDir, "metrics.jsonl")
		if c, err := telemetry.NewCollector(telemetry.Options{
			Path:     metricsPath,
			Interval: time.Duration(metricsInterval) * time.Second,
		}); err != nil {
			log.Printf("metrics disabled: %v", err)
			metrics = nil
		} else {
			metrics = c
			metrics.Start(context.Background())
			defer metrics.Stop()
		}
	}

	var srv *http.Server
	var shutdownOnce sync.Once
	triggerShutdown := func() {
		shutdownOnce.Do(func() {
			go func() {
				time.Sleep(150 * time.Millisecond)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if srv != nil {
					_ = srv.Shutdown(ctx)
				}
				_ = rpc.Stop()
			}()
		})
	}

	d := sessiond.NewServer(rpc, sessiond.Config{
		SessionID:     sessionID,
		SessionKind:   sessionKind,
		SessionFile:   sessionFile,
		WorkDir:       workDir,
		Toolchain:     toolchain,
		AuthToken:     authToken,
		BuildSHA:      os.Getenv("PI_BUILD_SHA"),
		PodGeneration: podGeneration,
		Store:         store,
		Uploader:      uploader,
		OnShutdown:    triggerShutdown,
		Metrics:       metrics,
		// Turn-end signals (issue #554) ride the same hub ingest path and
		// per-session daemon bearer (PI_SESSIOND_TOKEN, or the
		// pre-#407 SESSION_HUB_TOKEN fallback in local/dev mode).
		TurnReportURL:   hubURL,
		TurnReportToken: authToken,
	})

	if uploader.Enabled() {
		uploader.Start(context.Background())
	}
	stopIdle := d.StartIdleWatcher(context.Background(), idleTimeout)
	defer stopIdle()

	srv = &http.Server{
		Addr:    addr,
		Handler: d.Routes(),
	}

	// Handle SIGTERM/SIGINT -> Pause (resumable, NEVER writes _closed).
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("pi-sessiond received %v; pausing session %s", sig, sessionID)
		pctx, pcancel := context.WithTimeout(context.Background(), 30*time.Second)
		if _, err := d.Pause(pctx); err != nil {
			log.Printf("pause on signal error: %v", err)
		}
		pcancel()
		triggerShutdown()
	}()

	// If pi exits unexpectedly, pause the session so work isn't locked or lost.
	go func() {
		err := rpc.Wait()
		if err != nil {
			log.Printf("pi rpc exited: %v", err)
		}
		pctx, pcancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, perr := d.Pause(pctx); perr != nil {
			log.Printf("pause on child exit error: %v", perr)
		}
		pcancel()
		triggerShutdown()
	}()

	// Bind before serving so the log line and the optional addr file report a
	// port the process actually bound, never a merely configured one (issue
	// #706). Port 0 works here; the real address is discovered from
	// ln.Addr() and published via addrFile for the launcher.
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("http listen error: %v", err)
	}
	if addrFile != "" {
		if err := writeAddrFile(addrFile, ln.Addr().String()); err != nil {
			log.Fatalf("write addr file %s: %v", addrFile, err)
		}
	}
	log.Printf("pi-sessiond listening on http://%s (session=%s)", ln.Addr().String(), sessionID)
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server error: %v", err)
	}
}

// writeAddrFile atomically writes addr to path via a temp file + rename with
// 0o600 permissions, so concurrent readers never observe a partial address.
func writeAddrFile(path, addr string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.WriteString(addr); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBoolOr(key string, fallback bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if v == "" {
		return fallback
	}
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func mustGetwd() string {
	wd, err := os.Getwd()
	if err != nil {
		return "."
	}
	return wd
}
