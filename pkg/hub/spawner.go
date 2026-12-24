package hub

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// InitialPodGeneration is the pod generation stamped on sessions.Metadata
// and SpawnSpec.PodGeneration for the first pod of a created or forked
// session (issue #923). Rejoin respawns increment it; 0 stays reserved for
// legacy rows that predate generation tracking.
const InitialPodGeneration int64 = 1

// SpawnSpec describes the runtime parameters for launching a pi-sessiond instance.
type SpawnSpec struct {
	SessionID   string
	SessionName string
	SessionKind sessions.Kind
	Repo        string
	Branch      string
	Toolchain   string
	Size        string
	Provider    string
	Model       string
	// PodGeneration is the hub-assigned monotonic sandbox generation for this
	// spawn (issue #923): 1 for the first pod of a create/fork, incremented
	// on every rejoin respawn. Spawners inject it into the sandbox env
	// (SESSION_POD_GENERATION) so pi-sessiond echoes it back on metadata
	// flushes and ingest can ignore flushes from a dead pod generation.
	// The hub persists the same value on sessions.Metadata.PodGeneration.
	// 0 = unset/legacy (no generation env injected; flush handling unchanged).
	PodGeneration int64
	// ThinkingLevel is the pi thinking level requested at spawn time (e.g.
	// "high"). Empty means inherit pi's default (no --thinking flag).
	ThinkingLevel string
	HubURL        string
	HubToken      string
	AnalystToken  string
	// McpToken is the derived per-session read-only MCP bearer for POST /mcp
	// (issues #682/#683), planner sessions only in signing-key mode. Empty
	// when issuance is disabled (legacy mode or non-planner kinds).
	McpToken string
}

// Spawner abstracts sandbox lifecycle management (LocalSpawner in Milestone 1,
// K8sPodSpawner in Milestone 2).
type Spawner interface {
	Spawn(ctx context.Context, spec SpawnSpec) (endpoint string, err error)
	Endpoint(sessionID string) (string, bool)
	Running(sessionID string) bool
	WaitExit(ctx context.Context, sessionID string)
	Stop(ctx context.Context, sessionID string) error
	CloseAll() error
}

// spawnFreshnessReporter is an optional Spawner capability (issue #923):
// Spawn can short-circuit to an already-running pod instead of creating a
// fresh one — PodSpawner adopts a live pod via its cached endpoint, its
// preflight live-pod Get, or a concurrent-spawn replacement, and the
// rejoin respawn path only bumps the session's PodGeneration when the pod
// is genuinely new. An adopted pod still runs with its original
// SESSION_POD_GENERATION env, so stamping the bumped generation on the
// record would classify every one of its flushes as stale forever. Spawners
// that can adopt implement SpawnFresh; a spawner that does not is assumed
// to always create a fresh pod.
type spawnFreshnessReporter interface {
	SpawnFresh(ctx context.Context, spec SpawnSpec) (endpoint string, created bool, err error)
}

// PodRequestsProvider is an optional Spawner capability (same pattern as
// RunningSetProvider) that reports the total resource requests (cpu / memory /
// ephemeral storage) of the sandbox pod the spawner runs for a spec — the
// agent container plus every sidecar (envoy, decision-point, github-auth).
// The hub stamps the result on sessions.Metadata.PodRequests at spawn/rejoin
// time for reservation-based compute costing (issue #913). Spawners that do
// not implement it leave PodRequests untouched (LocalSpawner parity: no pod
// requests exist for local child processes).
type PodRequestsProvider interface {
	PodRequests(spec SpawnSpec) sessions.PodRequests
}

// podRequestsFor returns the spawner-reported pod resource requests for spec,
// or nil when no spawner is wired or the spawner does not implement
// PodRequestsProvider.
func (s *Server) podRequestsFor(spec SpawnSpec) *sessions.PodRequests {
	if s.spawner == nil {
		return nil
	}
	if p, ok := s.spawner.(PodRequestsProvider); ok {
		pr := p.PodRequests(spec)
		return &pr
	}
	return nil
}

// recoverySpec reconstructs a SpawnSpec from a persisted record so callers
// without the original spec (ReconcileStartingSessions' pod-survived branch,
// which runs after a hub restart dropped the in-flight spec) can still render
// the pod's resource requests for the PodRequests stamp (issue #913).
// Provider/model fall back to the catalog defaults, mirroring the rejoin path.
func (s *Server) recoverySpec(meta *sessions.Metadata) SpawnSpec {
	provider, _ := meta.ModelConfig["provider"].(string)
	modelID, _ := meta.ModelConfig["modelId"].(string)
	thinkingLevel, _ := meta.ModelConfig["thinkingLevel"].(string)
	if provider == "" {
		provider = s.catalog.DefaultProvider
	}
	if modelID == "" {
		modelID = s.catalog.DefaultModel
	}
	return SpawnSpec{
		SessionID:     meta.SessionID,
		SessionName:   meta.SessionName,
		SessionKind:   meta.SessionKind,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     meta.Toolchain,
		Size:          meta.Size,
		Provider:      provider,
		Model:         modelID,
		ThinkingLevel: thinkingLevel,
	}
}

// RunningSetProvider is an optional Spawner capability that reports every
// currently running sandbox session in a single call (e.g. one Kubernetes
// pod List) instead of one pod probe per session on list hot paths.
type RunningSetProvider interface {
	RunningSet(ctx context.Context) (map[string]bool, error)
}

// runningSet returns the subset of metas that currently have a live sandbox.
// Closed and automated sessions never run interactive sandbox pods, so they
// are excluded before probing at all. Spawners that do not implement
// RunningSetProvider fall back to per-session Running.
func (s *Server) runningSet(ctx context.Context, metas []sessions.Metadata) map[string]bool {
	out := map[string]bool{}
	if s.spawner == nil {
		return out
	}
	var candidates []string
	for i := range metas {
		m := metas[i]
		if m.Status == sessions.StatusClosed || m.SessionKind.IsAutomated() {
			continue
		}
		candidates = append(candidates, m.SessionID)
	}
	if rs, ok := s.spawner.(RunningSetProvider); ok {
		if set, err := rs.RunningSet(ctx); err == nil {
			for _, id := range candidates {
				if set[id] {
					out[id] = true
				}
			}
			return out
		}
	}
	for _, id := range candidates {
		if s.spawner.Running(id) {
			out[id] = true
		}
	}
	return out
}

// runningSetStrict is runningSet for destructive reconcilers that must not
// mistake "apiserver is unreachable" for "sandbox is gone". On a
// RunningSetProvider spawner a RunningSet failure returns ok=false instead of
// falling back to per-session probes: those probe the same API and read false
// on transient errors too, so an apiserver brownout would mass-flip every
// active session to paused. The per-session fallback is kept only for
// spawners that do not implement RunningSet (LocalSpawner, tests).
func (s *Server) runningSetStrict(ctx context.Context) (map[string]bool, bool) {
	rs, ok := s.spawner.(RunningSetProvider)
	if !ok {
		return nil, true
	}
	set, err := rs.RunningSet(ctx)
	if err != nil {
		return nil, false
	}
	return set, true
}

// LocalSpawnerConfig configures LocalSpawner for local dev and E2E tests.
type LocalSpawnerConfig struct {
	SessiondBin         string
	WorkRoot            string
	PiBin               string
	PiArgs              string
	AgentsMDPath        string
	AnalystAgentsMDPath string
	PlannerAgentsMDPath string
	ModelCatalogPath    string
	GatewayURL          string
	GatewayToken        string
	FlushIntervalSec    int
	IdlePauseSec        int
	OnExit              func(sessionID string)
}

type localProc struct {
	endpoint string
	cmd      *exec.Cmd
	done     chan struct{}
	// addrFile is the path the child publishes its bound address to
	// (PI_SESSIOND_ADDR_FILE, issue #706); removed best-effort on Stop.
	addrFile string
}

// LocalSpawner runs pi-sessiond instances as local child processes on ephemeral
// loopback ports, each with its own scratch git repository under WorkRoot.
type LocalSpawner struct {
	cfg LocalSpawnerConfig

	mu    sync.RWMutex
	procs map[string]*localProc
}

func NewLocalSpawner(cfg LocalSpawnerConfig) *LocalSpawner {
	return &LocalSpawner{
		cfg:   cfg,
		procs: map[string]*localProc{},
	}
}

func (l *LocalSpawner) Spawn(ctx context.Context, spec SpawnSpec) (string, error) {
	l.mu.Lock()
	if existing, ok := l.procs[spec.SessionID]; ok {
		l.mu.Unlock()
		// The proc may still be discovering its child's address (bind-then-report,
		// issue #706): procs are registered in l.procs before the endpoint is
		// known. Wait (bounded) for the address instead of handing ("", nil) back
		// to the caller; if the child exits or discovery never lands, report an
		// error so the caller can retry rather than dispatching against "".
		return l.awaitEndpoint(ctx, existing)
	}
	l.mu.Unlock()

	workRoot, err := filepath.Abs(l.cfg.WorkRoot)
	if err != nil {
		return "", fmt.Errorf("resolve work root: %w", err)
	}
	workDir := filepath.Join(workRoot, spec.SessionID)
	if err := ensureScratchGitRepo(ctx, workDir); err != nil {
		return "", fmt.Errorf("prepare workdir: %w", err)
	}
	agentDir := filepath.Join(workRoot, ".agent-"+spec.SessionID)

	// Issue #706: port selection is bind-then-report, not probe-then-release.
	// The child binds an ephemeral port (PI_SESSIOND_ADDR port 0) and writes
	// the real address atomically to addrFile; no racy free-port probe that a
	// concurrent spawn could steal between release and bind.
	if err := os.MkdirAll(workRoot, 0o755); err != nil {
		return "", fmt.Errorf("create work root: %w", err)
	}
	addrFile := filepath.Join(workRoot, "session-"+spec.SessionID+".addr")
	_ = os.Remove(addrFile) // stale file from a prior run would be discovered immediately

	// Scrub hub/cloud/GitHub credentials from the inherited environment so local
	// pi-sessiond and pi subprocesses never inherit session-hub secrets.
	env := piconfig.ScrubEnv(os.Environ(), nil)
	env = append(env,
		"SESSION_ID="+spec.SessionID,
		"SESSION_NAME="+spec.SessionName,
		"SESSION_KIND="+string(spec.SessionKind),
		"SESSION_HUB_URL="+spec.HubURL,
		"SESSION_HUB_TOKEN="+spec.HubToken,
		"PI_SESSIOND_TOKEN="+spec.HubToken,
		"PI_SESSIOND_ADDR=127.0.0.1:0",
		"PI_SESSIOND_ADDR_FILE="+addrFile,
		"PI_WORK_DIR="+workDir,
		"PI_AGENT_DIR="+agentDir,
		"TOOLCHAIN="+spec.Toolchain,
	)
	// Issue #923: hand the sandbox its hub-assigned pod generation so
	// pi-sessiond echoes it back on metadata flushes (parity with the k8s
	// render's SESSION_POD_GENERATION injection). Unset/legacy specs (0)
	// inject nothing and keep the pre-generation behavior.
	if spec.PodGeneration > 0 {
		env = append(env, fmt.Sprintf("SESSION_POD_GENERATION=%d", spec.PodGeneration))
	}
	if spec.AnalystToken != "" {
		env = append(env,
			"SESSION_ANALYST_URL="+spec.HubURL,
			"SESSION_ANALYST_TOKEN="+spec.AnalystToken,
		)
	}
	// Issue #683 (spawner parity): planner sandboxes get the derived MCP
	// bearer plus the hub base URL serving /mcp (the internal listener in
	// split mode — same host as /internal/* ingest), mirroring the
	// SESSION_HUB_MCP_TOKEN/SESSION_HUB_MCP_URL env the k8s render injects.
	if spec.McpToken != "" {
		env = append(env,
			"SESSION_HUB_MCP_URL="+spec.HubURL,
			"SESSION_HUB_MCP_TOKEN="+spec.McpToken,
		)
	}
	if l.cfg.PiBin != "" {
		env = append(env, "PI_BIN="+l.cfg.PiBin)
	}
	if l.cfg.PiArgs != "" {
		env = append(env, "PI_ARGS="+l.cfg.PiArgs)
	}
	if spec.Provider != "" {
		env = append(env, "PI_PROVIDER="+spec.Provider)
	}
	if spec.Model != "" {
		env = append(env, "PI_MODEL="+spec.Model)
	}
	if spec.ThinkingLevel != "" {
		env = append(env, "PI_THINKING_LEVEL="+spec.ThinkingLevel)
	}
	var agentsMD string
	switch spec.SessionKind {
	case sessions.KindAnalyst:
		agentsMD = l.cfg.AnalystAgentsMDPath
	case sessions.KindPlanner:
		// Planner sessions use the dedicated planner instructions; never fall
		// back to the interactive AgentsMDPath.
		agentsMD = l.cfg.PlannerAgentsMDPath
	default:
		agentsMD = l.cfg.AgentsMDPath
	}
	if agentsMD != "" {
		if abs, err := filepath.Abs(agentsMD); err == nil {
			agentsMD = abs
		}
		env = append(env, "PI_AGENTS_MD="+agentsMD)
	}
	if l.cfg.ModelCatalogPath != "" {
		env = append(env, "PI_MODEL_CATALOG="+l.cfg.ModelCatalogPath)
	}
	if l.cfg.GatewayURL != "" {
		env = append(env, "AGENT_GATEWAY_URL="+l.cfg.GatewayURL)
	}
	if l.cfg.GatewayToken != "" {
		env = append(env, "AGENT_GATEWAY_TOKEN="+l.cfg.GatewayToken)
	}
	if l.cfg.FlushIntervalSec > 0 {
		env = append(env, fmt.Sprintf("PI_FLUSH_INTERVAL_SECONDS=%d", l.cfg.FlushIntervalSec))
	}
	if l.cfg.IdlePauseSec > 0 {
		env = append(env, fmt.Sprintf("PI_IDLE_PAUSE_SECONDS=%d", l.cfg.IdlePauseSec))
	}

	cmd := exec.Command(l.cfg.SessiondBin)
	cmd.Dir = workDir
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start pi-sessiond: %w", err)
	}

	proc := &localProc{
		cmd:      cmd,
		done:     make(chan struct{}),
		addrFile: addrFile,
	}
	l.mu.Lock()
	l.procs[spec.SessionID] = proc
	l.mu.Unlock()

	go func() {
		defer close(proc.done)
		if err := cmd.Wait(); err != nil {
			log.Printf("pi-sessiond (%s) exited: %v", spec.SessionID, err)
		}
		l.mu.Lock()
		if cur, ok := l.procs[spec.SessionID]; ok && cur == proc {
			delete(l.procs, spec.SessionID)
		}
		l.mu.Unlock()
		if l.cfg.OnExit != nil {
			l.cfg.OnExit(spec.SessionID)
		}
	}()

	boundAddr, err := waitForBoundAddr(ctx, addrFile, proc.done)
	if err == nil {
		// The addr file lives at a predictable path under a shared workRoot:
		// validate the published address before trusting it in the daemon
		// URL, or a malformed/planted file could crash waitHealthy (nil
		// request) or route hub->daemon bearer-token traffic to an arbitrary
		// host (PR #709 review).
		err = validateBoundAddr(boundAddr)
	}
	if err != nil {
		_ = l.stopIfCurrent(ctx, spec.SessionID, proc)
		return "", fmt.Errorf("discover pi-sessiond address: %w", err)
	}
	endpoint := "http://" + boundAddr
	l.mu.Lock()
	if cur, ok := l.procs[spec.SessionID]; ok && cur == proc {
		proc.endpoint = endpoint
	}
	l.mu.Unlock()

	if err := waitHealthy(ctx, endpoint+"/api/health", proc.done); err != nil {
		_ = l.stopIfCurrent(ctx, spec.SessionID, proc)
		return "", fmt.Errorf("pi-sessiond health check failed: %w", err)
	}
	return endpoint, nil
}

func (l *LocalSpawner) Endpoint(sessionID string) (string, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	p, ok := l.procs[sessionID]
	if !ok || p.endpoint == "" {
		// A proc registered while its child is still discovering its address
		// (issue #706) is not usable yet: report not-ready instead of an empty
		// endpoint so proxies/dispatch never build requests against "".
		return "", false
	}
	return p.endpoint, true
}

func (l *LocalSpawner) Running(sessionID string) bool {
	_, ok := l.Endpoint(sessionID)
	return ok
}

func (l *LocalSpawner) RunningSet(_ context.Context) (map[string]bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make(map[string]bool, len(l.procs))
	for id, p := range l.procs {
		if p.endpoint != "" {
			out[id] = true
		}
	}
	return out, nil
}

func (l *LocalSpawner) WaitExit(ctx context.Context, sessionID string) {
	l.mu.RLock()
	p, ok := l.procs[sessionID]
	l.mu.RUnlock()
	if !ok {
		return
	}
	select {
	case <-p.done:
	case <-ctx.Done():
	}
}

func (l *LocalSpawner) Stop(ctx context.Context, sessionID string) error {
	l.mu.RLock()
	p, ok := l.procs[sessionID]
	l.mu.RUnlock()
	if !ok {
		return nil
	}
	return l.stopProc(ctx, p)
}

// stopIfCurrent stops proc only if it is still the generation registered
// under sessionID, claiming it atomically by deleting the map entry. Spawn
// failure cleanup must not act by session ID alone: by the time it runs the
// failing proc may already have been reaped, and a concurrent respawn of the
// same session can register a new generation with its own child process and
// just-published addr file. A plain session-ID Stop would then SIGINT/SIGKILL
// the healthy replacement and delete its addr file (PR #709 review).
func (l *LocalSpawner) stopIfCurrent(ctx context.Context, sessionID string, proc *localProc) error {
	l.mu.Lock()
	cur, ok := l.procs[sessionID]
	if !ok || cur != proc {
		// Already reaped (and exited) or replaced by a newer generation:
		// this proc is not ours to stop, and the addr file path may now
		// belong to the new generation.
		l.mu.Unlock()
		return nil
	}
	delete(l.procs, sessionID)
	l.mu.Unlock()
	return l.stopProc(ctx, proc)
}

// stopProc runs the SIGINT->wait->kill sequence for an already-claimed proc.
func (l *LocalSpawner) stopProc(ctx context.Context, p *localProc) error {
	if p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	// Remove the addr file before waiting, not after: once the process exits
	// it is dropped from l.procs and a respawn of the same session can publish
	// its own address at the same per-session path; a lagging deferred Remove
	// would delete the new generation's freshly written addr file. The
	// spawn-time os.Remove already handles stale files from crashed
	// generations, so removing it here (before signaling/waiting) is safe for
	// both the exit and ctx.Done() paths.
	if p.addrFile != "" {
		_ = os.Remove(p.addrFile)
	}
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case <-p.done:
		return nil
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		return nil
	case <-ctx.Done():
		_ = p.cmd.Process.Kill()
		return ctx.Err()
	}
}

func (l *LocalSpawner) CloseAll() error {
	l.mu.RLock()
	ids := make([]string, 0, len(l.procs))
	for id := range l.procs {
		ids = append(ids, id)
	}
	l.mu.RUnlock()
	for _, id := range ids {
		_ = l.Stop(context.Background(), id)
	}
	return nil
}

// awaitEndpoint waits (bounded) for an in-flight proc to publish its
// endpoint. LocalSpawner registers procs before the child binds and reports
// its address (issue #706), so concurrent Spawners for the same session must
// not observe the empty-endpoint window as a usable endpoint. Fails when the
// child exits (done closed) or the wait budget expires.
func (l *LocalSpawner) awaitEndpoint(ctx context.Context, p *localProc) (string, error) {
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		l.mu.RLock()
		ep := p.endpoint
		l.mu.RUnlock()
		if ep != "" {
			return ep, nil
		}
		select {
		case <-p.done:
			return "", fmt.Errorf("spawn already in progress but the process exited before reporting its endpoint")
		case <-deadline.C:
			return "", fmt.Errorf("timed out waiting for an in-progress spawn to report its endpoint")
		case <-ctx.Done():
			return "", ctx.Err()
		case <-tick.C:
		}
	}
}

// waitForBoundAddr polls addrFile (the child's PI_SESSIOND_ADDR_FILE, issue
// #706) until the child publishes its actually-bound address. The child
// writes the file atomically (temp + rename), so a successful read is always
// the complete address. Bounded by the same 15s budget as waitHealthy; fails
// fast if the child exits first (done).
func waitForBoundAddr(ctx context.Context, addrFile string, done <-chan struct{}) (string, error) {
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if b, err := os.ReadFile(addrFile); err == nil {
			if addr := strings.TrimSpace(string(b)); addr != "" {
				return addr, nil
			}
		}
		select {
		case <-done:
			return "", fmt.Errorf("process exited before reporting its address")
		case <-deadline.C:
			return "", fmt.Errorf("timed out waiting for address file %s", addrFile)
		case <-ctx.Done():
			return "", ctx.Err()
		case <-tick.C:
		}
	}
}

// validateBoundAddr rejects addr-file content that is not a well-formed
// host:port bound to a loopback/unspecified address. The file is written by
// the child via atomic rename, but sits at a predictable path under a shared
// workRoot, so hostile or corrupt content must never flow into the daemon
// URL that carries the per-session bearer token.
func validateBoundAddr(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return fmt.Errorf("malformed bound address %q: %w", addr, err)
	}
	ip := ap.Addr()
	if !ip.IsLoopback() && !ip.IsUnspecified() {
		return fmt.Errorf("bound address %q is not loopback", addr)
	}
	return nil
}

func waitHealthy(ctx context.Context, url string, done <-chan struct{}) error {
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			// Never build requests against a malformed URL: a nil request
			// would panic client.Do (PR #709 review).
			return fmt.Errorf("build health request for %s: %w", url, err)
		}
		if resp, err := client.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-done:
			return fmt.Errorf("process exited before becoming healthy")
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for %s", url)
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func ensureScratchGitRepo(ctx context.Context, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
		return nil
	}
	run := func(args ...string) error {
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Dev",
			"GIT_AUTHOR_EMAIL=dev@local",
			"GIT_COMMITTER_NAME=Dev",
			"GIT_COMMITTER_EMAIL=dev@local",
		)
		return cmd.Run()
	}
	if err := run("init", "-b", "main"); err != nil {
		return err
	}
	readme := filepath.Join(dir, "README.md")
	if _, err := os.Stat(readme); os.IsNotExist(err) {
		if err := os.WriteFile(readme, []byte("# Scratch Workspace\n"), 0o644); err != nil {
			return err
		}
	}
	if err := run("add", "README.md"); err != nil {
		return err
	}
	return run("commit", "-m", "initial scratch commit")
}
