// Package hub implements the session-hub control plane: session index,
// store-backed archive browsing (0 running daemons), scoped-token internal
// ingest API, live /s/<id>/* SSE/RPC reverse proxy, and sandbox spawner.
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Config configures a session-hub Server.
type Config struct {
	Store                   sessions.Store
	Spawner                 Spawner
	Catalog                 piconfig.Catalog
	UIFS                    fs.FS
	HubBaseURL              string     // Internal URL passed to spawned pi-sessiond instances
	ArchiveSinkToken        string     // Shared bearer token for agentrunner POST /internal/archive
	MCPTokens               []MCPToken // Read-only repo-scoped bearer tokens for POST /mcp
	TokenLookup             func(sessionID string) (string, bool)
	AnalystTokenLookup      func(sessionID string) (string, bool)
	AllowedHosts            []string
	GitHubAppTokenProvider  TokenProvider // GitHub App installation token provider for GET /api/repos (may be nil)
	RepoListCacheTTL        time.Duration // TTL for the /api/repos server-side cache (zero = default 5m; negative = disabled)
	Auth                    AuthConfig    // trusted-proxy identity header contract (zero = none)
	PublicURL               string        // public base URL the hub is served at behind a reverse proxy (e.g. https://agents.example.com); empty = local/dev behavior
	StreamKeepaliveInterval time.Duration // interval for SSE keepalive comments on active streams (zero = default 25s)
	GitHubAPIBaseURL        string        // GitHub REST API base URL for user-attributed board actions (default https://api.github.com)
}

// Server is the session-hub HTTP control plane.
type Server struct {
	taskWatcher             *TaskWatcher
	store                   sessions.Store
	spawner                 Spawner
	catalog                 piconfig.Catalog
	uiFS                    fs.FS
	hubBaseURL              string
	archiveSinkToken        string
	mcpTokens               []MCPToken
	allowedHosts            map[string]bool
	tokens                  *TokenManager
	auth                    AuthConfig
	public                  *publicOrigin // parsed publicUrl (nil when unset)
	streamKeepaliveInterval time.Duration

	metaMu sync.Mutex

	// In-memory index of persisted session metadata, hydrated lazily on
	// first list so UI loads do not pay one store Get per session. Values
	// are returned as (shallow) copies so callers cannot overwrite scalar
	// fields of a cached entry; nested maps (ModelConfig etc.) are shared
	// with the cache, which is safe because no caller mutates them.
	// hydrating is non-nil (closed when the in-flight hydration finishes)
	// so concurrent list callers wait for it instead of erroring.
	// The index is written by hydration and saveMetadata write-through
	// only: store changes made outside this hub process are not visible
	// until restart (acceptable for the single-replica deployment).
	// indexRetryAfter suppresses a new hydration sweep for a short window
	// after a failed one, so a degraded store fails fast (5xx / skipped
	// sweep) instead of re-sweeping on every list request.
	indexMu           sync.RWMutex
	metaCache         map[string]sessions.Metadata
	indexLoaded       bool
	hydrating         chan struct{}
	indexRetryAfter   time.Time
	hydrationCooldown time.Duration

	subsMu sync.Mutex
	subs   map[chan []byte]struct{}

	// GitHub App installation repos cache for GET /api/repos (nil provider = disabled).
	githubAppTokenProvider TokenProvider
	repoListCacheTTL       time.Duration
	githubAPIBaseURL       string
	reposMu                sync.Mutex
	repoListCache          []string
	repoListCacheAt        time.Time
	reposFetchMu           sync.Mutex
}

// NewServer creates a session-hub Server.
func NewServer(cfg Config) *Server {
	hosts := map[string]bool{"localhost": true, "127.0.0.1": true, "::1": true}
	for _, h := range cfg.AllowedHosts {
		if h = strings.TrimSpace(h); h != "" {
			hosts[strings.ToLower(h)] = true
		}
	}
	public, err := parsePublicURL(cfg.PublicURL)
	if err != nil {
		// Fail-open: an unusable publicUrl must not prevent startup; the
		// configuration is reported at startup (main) and the origin check
		// degrades to the pre-existing local behavior.
		log.Printf("WARNING: %v; ignoring publicUrl", err)
		public = nil
	}
	if public != nil {
		// The configured public host must be accepted on the Host header
		// (requests arrive through the reverse proxy under the public host).
		hosts[public.hostname] = true
	}
	streamKeepaliveInterval := cfg.StreamKeepaliveInterval
	if streamKeepaliveInterval <= 0 {
		streamKeepaliveInterval = defaultStreamKeepaliveInterval
	}
	if len(cfg.Catalog.Models) == 0 {
		cfg.Catalog = piconfig.DefaultCatalog()
	}
	githubAPIBaseURL := strings.TrimRight(strings.TrimSpace(cfg.GitHubAPIBaseURL), "/")
	if githubAPIBaseURL == "" {
		githubAPIBaseURL = "https://api.github.com"
	}
	repoListCacheTTL := cfg.RepoListCacheTTL
	switch {
	case repoListCacheTTL == 0:
		repoListCacheTTL = defaultRepoListCacheTTL
	case repoListCacheTTL < 0:
		repoListCacheTTL = 0 // explicitly disabled
	}
	tm := NewTokenManager()
	if cfg.TokenLookup != nil {
		tm.SetLookup(cfg.TokenLookup)
	}
	if cfg.AnalystTokenLookup != nil {
		tm.SetAnalystLookup(cfg.AnalystTokenLookup)
	}
	return &Server{
		store:                   cfg.Store,
		auth:                    normalizeAuthConfig(cfg.Auth),
		spawner:                 cfg.Spawner,
		catalog:                 cfg.Catalog,
		uiFS:                    cfg.UIFS,
		hubBaseURL:              strings.TrimRight(cfg.HubBaseURL, "/"),
		archiveSinkToken:        strings.TrimSpace(cfg.ArchiveSinkToken),
		mcpTokens:               normalizeMCPTokens(cfg.MCPTokens),
		allowedHosts:            hosts,
		tokens:                  tm,
		public:                  public,
		streamKeepaliveInterval: streamKeepaliveInterval,
		metaCache:               map[string]sessions.Metadata{},
		hydrationCooldown:       10 * time.Second,
		subs:                    map[chan []byte]struct{}{},
		githubAppTokenProvider:  cfg.GitHubAppTokenProvider,
		repoListCacheTTL:        repoListCacheTTL,
		githubAPIBaseURL:        githubAPIBaseURL,
	}
}

// SetHubBaseURL updates the internal URL passed to spawned pi-sessiond processes
// (useful in tests when binding to an ephemeral port).
func (s *Server) SetHubBaseURL(u string) {
	s.hubBaseURL = strings.TrimRight(u, "/")
}

// automatedStaleAfter is how long an automated (ARC) session may sit in
// active state without an updated_at before the hub treats it as paused.
// ARC pods are not managed by session-hub's Spawner, so they can stay in
// active state (e.g. after a pod crash/eviction before its final closed
// archive arrives); without this fallback, orphaned runs would never leave
// the active state.
const automatedStaleAfter = 20 * time.Minute

// normalizeAutomatedStatus applies the automated-session status rules to a
// copy of meta: unlike interactive sessions, ARC runs are never flipped
// active -> paused because the hub does not manage their daemons; instead,
// an active automated session whose updated_at is older than
// automatedStaleAfter is normalized to paused.
func normalizeAutomatedStatus(meta *sessions.Metadata) {
	if meta == nil || !meta.SessionKind.IsAutomated() || meta.Status != sessions.StatusActive {
		return
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(meta.UpdatedAt))
	if err != nil {
		return
	}
	if time.Since(t) > automatedStaleAfter {
		meta.Status = sessions.StatusPaused
	}
}

// NotifyExit should be called by the spawner when a session daemon exits so
// connected inbox clients see the updated paused/closed state promptly.
func (s *Server) NotifyExit(sessionID string) {
	if s.spawner != nil && s.spawner.Running(sessionID) {
		return
	}
	s.tokens.Revoke(sessionID)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if meta, err := s.loadMetadata(ctx, sessionID); err == nil && meta != nil {
		meta.Running = false
		s.broadcastSessionUpdate(meta)
	}
}

// Routes returns the complete HTTP handler for session-hub: the single-listener
// wiring used when no separate internal listener is configured. It mounts the
// unguarded internal routes (/mcp, /internal/*, /api/health) alongside the
// guarded browser-facing mux.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()

	// Health probe (exempt from browser Host guard so Kubernetes kubelet PodIP
	// probes succeed).
	mux.HandleFunc("GET /api/health", s.handleHealth)

	// Read-only Streamable-HTTP MCP server + internal sandbox ingest API +
	// agentrunner multipart archive sink + read-only analyst API.
	s.registerInternal(mux)

	mux.Handle("/", s.publicHandler())
	return mux
}

// PublicRoutes returns the HTTP handler for the public listener used when a
// separate internal listener is configured (INTERNAL_LISTEN_ADDR set). It
// serves the browser-facing UI, /api/* and WebSocket/SSE endpoints. /internal/*
// and /mcp are not mounted and return 404 here; they are served only by
// InternalRoutes.
func (s *Server) PublicRoutes() http.Handler {
	mux := http.NewServeMux()

	// Health probe (exempt from browser Host guard so Kubernetes kubelet PodIP
	// probes succeed). Kept for backwards compatibility with the single-port
	// mode; the Helm chart's probes target the internal listener when configured.
	mux.HandleFunc("GET /api/health", s.handleHealth)

	// Fail closed: internal routes must 404 on the public listener instead of
	// falling through to the SPA fallback.
	mux.HandleFunc("/mcp", notFound)
	mux.HandleFunc("/mcp/", notFound)
	mux.HandleFunc("/internal/", notFound)
	mux.HandleFunc("/internal", notFound)

	mux.Handle("/", s.publicHandler())
	return mux
}

// InternalRoutes returns the HTTP handler for the private internal listener
// used when a separate internal listener is configured (INTERNAL_LISTEN_ADDR
// set). It serves /internal/*, /mcp, and the /healthz /readyz probes. The
// browser-facing UI and /api/* endpoints are not mounted.
func (s *Server) InternalRoutes() http.Handler {
	mux := http.NewServeMux()
	s.registerInternal(mux)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	return mux
}

// registerInternal mounts the cluster-internal routes (unguarded) on mux:
// the read-only Streamable-HTTP MCP server, the internal sandbox ingest API,
// the agentrunner multipart archive sink, and the read-only analyst API.
func (s *Server) registerInternal(mux *http.ServeMux) {
	// Read-only Streamable-HTTP MCP server for repo-scoped session history lookup.
	mux.HandleFunc("/mcp", s.handleMCP)

	// Internal sandbox ingest API + agentrunner multipart archive sink + read-only analyst API.
	mux.HandleFunc("POST /internal/archive", s.handleInternalArchive)
	mux.HandleFunc("GET /internal/analyst/sessions", s.handleAnalystListSessions)
	mux.HandleFunc("GET /internal/analyst/sessions/{id}/transcript", s.handleAnalystGetTranscript)
	mux.HandleFunc("GET /internal/analyst/sessions/{id}/metrics", s.handleAnalystGetMetrics)
	mux.HandleFunc("GET /internal/analyst/search", s.handleAnalystSearch)
	mux.HandleFunc("PUT /internal/sessions/{id}/objects/{path...}", s.handleInternalPutObject)
	mux.HandleFunc("GET /internal/sessions/{id}/objects/{path...}", s.handleInternalGetObject)
	mux.HandleFunc("GET /internal/sessions/{id}/objects", s.handleInternalListObjects)
	mux.HandleFunc("POST /internal/sessions/{id}/compose", s.handleInternalCompose)
}

// publicHandler returns the browser-facing control plane + live session proxy
// + decoupled SPA, wrapped in the Host/Origin guard.
func (s *Server) publicHandler() http.Handler {
	pub := http.NewServeMux()
	pub.HandleFunc("GET /api/me", s.handleMe)
	pub.HandleFunc("GET /api/models", s.handleModels)
	pub.HandleFunc("GET /api/repos", s.handleRepos)
	pub.HandleFunc("GET /api/hub/events", s.handleHubEvents)
	pub.HandleFunc("GET /api/sessions", s.handleListSessions)
	pub.HandleFunc("GET /api/board", s.handleBoard)
	pub.HandleFunc("POST /api/board/issues", s.handleBoardCreateIssue)
	pub.HandleFunc("POST /api/board/solve", s.handleBoardSolve)
	pub.HandleFunc("POST /api/board/fix", s.handleBoardFix)
	pub.HandleFunc("POST /api/sessions", s.handleCreateSession)
	pub.HandleFunc("GET /api/sessions/{id}", s.handleGetSession)
	pub.HandleFunc("GET /api/sessions/{id}/transcript", s.handleGetTranscript)
	pub.HandleFunc("GET /api/sessions/{id}/metrics", s.handleGetMetrics)
	pub.HandleFunc("GET /api/sessions/{id}/patch", s.handleGetPatch)
	pub.HandleFunc("POST /api/sessions/{id}/rejoin", s.handleRejoinSession)
	pub.HandleFunc("POST /api/sessions/{id}/pause", s.handlePauseSession)
	pub.HandleFunc("POST /api/sessions/{id}/close", s.handleCloseSession)
	pub.HandleFunc("POST /api/sessions/{id}/fork", s.handleForkSession)
	pub.HandleFunc("POST /api/sessions/{id}/settings", s.handleUpdateSettings)
	pub.HandleFunc("POST /api/sessions/{id}/archive", s.handleSetArchived(true))
	pub.HandleFunc("POST /api/sessions/{id}/unarchive", s.handleSetArchived(false))

	// Live session proxy to active pi-sessiond.
	pub.HandleFunc("GET /s/{id}/{rest...}", s.handleSessionProxy)
	pub.HandleFunc("POST /s/{id}/{rest...}", s.handleSessionProxy)

	if s.uiFS != nil {
		fsHandler := http.FileServer(http.FS(s.uiFS))
		pub.Handle("GET /", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/vendor/") {
				w.Header().Set("Cache-Control", "public, max-age=86400")
			} else {
				w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
			}
			fsHandler.ServeHTTP(w, r)
		}))
	}

	return s.authMiddleware(s.guard(pub))
}

// notFound is a handler that always replies 404 Not Found; used to fail closed
// for internal routes on the public listener when a split listener is configured.
func notFound(w http.ResponseWriter, r *http.Request) {
	http.NotFound(w, r)
}

func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.Trim(strings.ToLower(host), "[]")
		if !s.allowedHosts[host] {
			log.Printf("guard: rejected %s %s (external=%s, forbidden host %q)", r.Method, r.URL.Path, externalBaseURL(r), host)
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		if origin := r.Header.Get("Origin"); origin != "" {
			u, err := url.Parse(origin)
			if err != nil {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
			if s.public != nil {
				// When publicUrl is configured, an Origin is accepted only if
				// it matches the configured public origin exactly (scheme +
				// host): this is the WebSocket/SSE Origin validation contract
				// behind the reverse proxy.
				if !s.public.matches(u) {
					http.Error(w, "forbidden origin", http.StatusForbidden)
					return
				}
			} else if !strings.EqualFold(u.Host, r.Host) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
				http.Error(w, "content type must be application/json", http.StatusUnsupportedMediaType)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleReady serves the readiness probe. It intentionally reports process
// health (same as /healthz): the hub has no separate readiness signal beyond
// its own liveness, so it always replies 200 once the process is up.
func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ready": true})
}

func (s *Server) handleModels(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"defaultProvider": s.catalog.DefaultProvider,
		"defaultModel":    s.catalog.DefaultModel,
		"models":          s.catalog.Models,
	})
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	metas := s.listSessionMetas(r.Context())
	if metas == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "failed to list sessions"})
		return
	}

	statusFilter := strings.TrimSpace(r.URL.Query().Get("status"))
	kindFilter := strings.TrimSpace(r.URL.Query().Get("kind"))
	repoFilter := strings.TrimSpace(r.URL.Query().Get("repo"))

	running := s.runningSet(r.Context(), metas)
	list := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		meta := metas[i]
		meta.Running = running[meta.SessionID]
		if meta.Status == sessions.StatusActive && !meta.Running && !meta.SessionKind.IsAutomated() {
			meta.Status = sessions.StatusPaused
		}
		normalizeAutomatedStatus(&meta)
		if statusFilter != "" && string(meta.Status) != statusFilter {
			continue
		}
		if kindFilter != "" && string(meta.SessionKind) != kindFilter {
			continue
		}
		if repoFilter != "" && meta.Repo != repoFilter {
			continue
		}
		list = append(list, meta)
	}

	sort.Slice(list, func(i, j int) bool {
		ti := list[i].UpdatedAt
		if ti == "" {
			ti = list[i].StartedAt
		}
		tj := list[j].UpdatedAt
		if tj == "" {
			tj = list[j].StartedAt
		}
		return ti > tj
	})
	writeJSON(w, http.StatusOK, map[string]any{"sessions": list})
}

// normalizeSessions applies the same running-flag / automated-state normalization
// used by the session list and returns a fresh, updated-desc-sorted slice.
func (s *Server) normalizeSessions(ctx context.Context, metas []sessions.Metadata) []sessions.Metadata {
	running := s.runningSet(ctx, metas)
	list := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		meta := metas[i]
		meta.Running = running[meta.SessionID]
		if meta.Status == sessions.StatusActive && !meta.Running && !meta.SessionKind.IsAutomated() {
			meta.Status = sessions.StatusPaused
		}
		normalizeAutomatedStatus(&meta)
		list = append(list, meta)
	}
	sort.Slice(list, func(i, j int) bool {
		ti, tj := updatedOrStarted(list[i]), updatedOrStarted(list[j])
		return ti > tj
	})
	return list
}

// handleBoard serves the read-only pipeline "board" view: local sessions
// stitched into cards plus GitHub-cached PR/issue/check/policy data.
// Fail-open with no GitHub token: 200 with github_configured=false and cards
// built purely from the local meta index.
func (s *Server) handleBoard(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	metas := s.listSessionMetas(ctx)
	if metas == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "failed to list sessions"})
		return
	}
	normalized := s.normalizeSessions(ctx, metas)
	githubConfigured := s.taskWatcher != nil
	var cards []BoardCard
	if githubConfigured {
		cards = s.taskWatcher.BoardCards(normalized)
	} else {
		cards = boardViewFromCards(buildCards(normalized, nil))
	}
	var latestTags map[string]string
	if githubConfigured {
		latestTags = s.taskWatcher.LatestTags()
	}
	writeJSON(w, http.StatusOK, boardResponse{
		GeneratedAt:      time.Now().UTC().Format(time.RFC3339),
		GitHubConfigured: githubConfigured,
		Cards:            cards,
		LatestTags:       latestTags,
	})
}

// SetTaskWatcher attaches the board poller. Safe to call with nil.
func (s *Server) SetTaskWatcher(w *TaskWatcher) {
	s.taskWatcher = w
}

// broadcastBoardUpdate notifies SSE subscribers that the board changed.
func (s *Server) broadcastBoardUpdate() {
	b, err := json.Marshal(map[string]any{
		"type": "board_updated",
		"at":   time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		return
	}
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- b:
		default:
		}
	}
}

// validThinkingLevels mirrors the pi CLI's --thinking levels. Invalid values
// produce a pi diagnostic rather than a hard failure, so the hub rejects them
// up front instead.
var validThinkingLevels = []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}

func validThinkingLevel(level string) bool {
	for _, v := range validThinkingLevels {
		if level == v {
			return true
		}
	}
	return false
}

// modelSupportsReasoning reports whether the catalog entry for
// provider/modelID has Reasoning enabled. Unknown models are assumed to
// support reasoning (pi validates at the model level anyway).
func (s *Server) modelSupportsReasoning(provider, modelID string) bool {
	for _, m := range s.catalog.Models {
		if m.ID != modelID {
			continue
		}
		if provider != "" && m.Provider != "" && m.Provider != provider {
			continue
		}
		return m.Reasoning
	}
	return true
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name          string        `json:"name"`
		Repo          string        `json:"repo"`
		Branch        string        `json:"branch"`
		Toolchain     string        `json:"toolchain"`
		Size          string        `json:"size"`
		Provider      string        `json:"provider"`
		Model         string        `json:"model"`
		ThinkingLevel string        `json:"thinking_level"`
		Kind          sessions.Kind `json:"kind"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	req.Size = strings.ToLower(strings.TrimSpace(req.Size))
	if !sessions.ValidSize(req.Size) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid size: want small, medium, or large"})
		return
	}
	if req.Kind == "" {
		req.Kind = sessions.KindInteractive
	}
	if req.Kind.IsAutomated() {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "cannot create automated ARC sessions via interactive API"})
		return
	}
	if req.Kind == sessions.KindAnalyst {
		req.Repo = ""
		req.Branch = ""
	}
	if req.Toolchain == "" {
		if req.Kind == sessions.KindAnalyst {
			req.Toolchain = "python"
		} else {
			// Interactive and planner sessions default to the base (agent) toolchain.
			req.Toolchain = "agent"
		}
	}
	if req.Provider == "" {
		req.Provider = s.catalog.DefaultProvider
	}
	if req.Model == "" {
		req.Model = s.catalog.DefaultModel
	}
	req.ThinkingLevel = strings.TrimSpace(req.ThinkingLevel)
	if req.ThinkingLevel != "" && !validThinkingLevel(req.ThinkingLevel) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid thinking_level: want " + strings.Join(validThinkingLevels, ", ")})
		return
	}
	if req.ThinkingLevel != "" && req.ThinkingLevel != "off" && !s.modelSupportsReasoning(req.Provider, req.Model) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": fmt.Sprintf("model %s/%s does not support reasoning; thinking_level must be off", req.Provider, req.Model)})
		return
	}

	id := sessions.NewID()
	now := time.Now().UTC().Format(time.RFC3339)
	wakePolicy := sessions.WakePolicyEvaluateAndStage
	if req.Kind == sessions.KindAnalyst || req.Kind == sessions.KindPlanner {
		// Analyst and planner sessions never wake on GitHub PR reviews.
		wakePolicy = sessions.WakePolicyOff
	}
	meta := &sessions.Metadata{
		SessionID:              id,
		SessionName:            req.Name,
		SessionKind:            req.Kind,
		Status:                 sessions.StatusActive,
		Repo:                   req.Repo,
		Branch:                 req.Branch,
		Toolchain:              req.Toolchain,
		Size:                   req.Size,
		WakePolicy:             wakePolicy,
		MaxWakeupsPerHumanTurn: sessions.DefaultMaxWakeupsPerHumanTurn,
		ModelConfig:            map[string]any{"provider": req.Provider, "modelId": req.Model},
		Author:                 ActorFromContext(r.Context()),
		StartedAt:              now,
		UpdatedAt:              now,
		Running:                true,
	}
	if req.ThinkingLevel != "" {
		meta.ModelConfig["thinkingLevel"] = req.ThinkingLevel
	}
	log.Printf("session created id=%s kind=%s author=%q repo=%s branch=%s", id, req.Kind, meta.Author, meta.Repo, meta.Branch)
	if err := s.saveMetadata(r.Context(), meta); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}

	tok := s.tokens.Issue(id)
	var analystTok string
	if req.Kind == sessions.KindAnalyst {
		analystTok = s.tokens.IssueAnalyst(id)
	}
	if _, err := s.spawner.Spawn(r.Context(), SpawnSpec{
		SessionID:     id,
		SessionName:   req.Name,
		SessionKind:   req.Kind,
		Repo:          req.Repo,
		Branch:        req.Branch,
		Toolchain:     req.Toolchain,
		Size:          req.Size,
		Provider:      req.Provider,
		Model:         req.Model,
		HubURL:        s.hubBaseURL,
		HubToken:      tok,
		AnalystToken:  analystTok,
		ThinkingLevel: req.ThinkingLevel,
	}); err != nil {
		meta.Status = sessions.StatusPaused
		meta.Running = false
		_ = s.saveMetadata(r.Context(), meta)
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}

	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusCreated, meta)
}

func (s *Server) handleGetSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	meta.Running = s.spawner != nil && s.spawner.Running(id)
	if meta.Status == sessions.StatusActive && !meta.Running && !meta.SessionKind.IsAutomated() {
		meta.Status = sessions.StatusPaused
	}
	normalizeAutomatedStatus(meta)
	writeJSON(w, http.StatusOK, meta)
}

func (s *Server) handleGetTranscript(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	msgs, err := sessions.ReadTranscript(r.Context(), s.store, id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sessionId": id,
		"status":    meta.Status,
		"metadata":  meta,
		"messages":  msgs,
	})
}

func (s *Server) handleGetPatch(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	data, err := s.store.Get(r.Context(), sessions.WipPatchKey(id))
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	patch, err := sessions.GunzipBytes(data, maxWipPatchDecompressed)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "read wip patch: " + err.Error()})
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="wip.patch"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(patch)
}

func (s *Server) handleRejoinSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if meta.Status == sessions.StatusClosed {
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot rejoin closed session; fork it instead"})
		return
	}
	if meta.SessionKind.IsAutomated() {
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot rejoin automated CI session; fork it instead"})
		return
	}
	if s.spawner.Running(id) {
		meta.Status = sessions.StatusActive
		meta.Running = true
		writeJSON(w, http.StatusOK, meta)
		return
	}

	rejoined, err := s.rejoinSession(r.Context(), meta)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rejoined)
}

func (s *Server) rejoinSession(ctx context.Context, meta *sessions.Metadata) (*sessions.Metadata, error) {
	id := meta.SessionID
	if s.spawner.Running(id) {
		meta.Status = sessions.StatusActive
		meta.Running = true
		return meta, nil
	}
	provider, _ := meta.ModelConfig["provider"].(string)
	modelID, _ := meta.ModelConfig["modelId"].(string)
	thinkingLevel, _ := meta.ModelConfig["thinkingLevel"].(string)
	if provider == "" {
		provider = s.catalog.DefaultProvider
	}
	if modelID == "" {
		modelID = s.catalog.DefaultModel
	}

	tok := s.tokens.Issue(id)
	var analystTok string
	if meta.SessionKind == sessions.KindAnalyst {
		analystTok = s.tokens.IssueAnalyst(id)
	}
	if _, err := s.spawner.Spawn(ctx, SpawnSpec{
		SessionID:     id,
		SessionName:   meta.SessionName,
		SessionKind:   meta.SessionKind,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     meta.Toolchain,
		Size:          meta.Size,
		Provider:      provider,
		Model:         modelID,
		HubURL:        s.hubBaseURL,
		HubToken:      tok,
		AnalystToken:  analystTok,
		ThinkingLevel: thinkingLevel,
	}); err != nil {
		return nil, err
	}

	// Re-sync the in-memory token to the shared token secret: when a
	// concurrent Spawn re-created or was re-used against it, the pod may
	// have been started with that token rather than the one issued above,
	// and proxied requests must verify against what the pod presents.
	s.tokens.Reconcile(id)

	meta.Status = sessions.StatusActive
	meta.Running = true
	meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	_ = s.saveMetadata(ctx, meta)
	s.broadcastSessionUpdate(meta)
	return meta, nil
}

func (s *Server) handleUpdateSettings(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Repo                   *string              `json:"repo"`
		Branch                 *string              `json:"branch"`
		HeadSHA                *string              `json:"head_sha"`
		PRNumber               *int                 `json:"pr_number"`
		WakePolicy             *sessions.WakePolicy `json:"wake_policy"`
		MaxWakeupsPerHumanTurn *int                 `json:"max_wakeups_per_human_turn"`
		IssueNumber            *int                 `json:"issue_number"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	if req.PRNumber != nil && *req.PRNumber < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "pr_number must be >= 0"})
		return
	}
	if req.IssueNumber != nil && *req.IssueNumber < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "issue_number must be >= 0"})
		return
	}
	if req.WakePolicy != nil {
		switch *req.WakePolicy {
		case sessions.WakePolicyEvaluateAndStage, sessions.WakePolicyAutoPush, sessions.WakePolicyOff:
		default:
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid wake_policy"})
			return
		}
	}
	if req.MaxWakeupsPerHumanTurn != nil && *req.MaxWakeupsPerHumanTurn < 1 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "max_wakeups_per_human_turn must be >= 1 (use wake_policy=off to disable)"})
		return
	}

	// Linkage-only update: issue_number and/or repo, with no PR/wake-up/branch
	// fields in the request. Relaxed guards below allow linking/unlinking the
	// issue and fixing a typo'd repo on interactive and planner sessions,
	// including closed ones.
	linkageOnly := (req.IssueNumber != nil || req.Repo != nil) &&
		req.PRNumber == nil && req.WakePolicy == nil && req.MaxWakeupsPerHumanTurn == nil &&
		req.Branch == nil && req.HeadSHA == nil

	running := s.spawner != nil && s.spawner.Running(id)

	s.metaMu.Lock()
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		s.metaMu.Unlock()
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if linkageOnly {
		// Issue/repo linking is allowed on interactive and planner sessions
		// (including closed ones); analyst and automated CI sessions stay
		// rejected.
		if meta.SessionKind != "" && meta.SessionKind != sessions.KindInteractive && meta.SessionKind != sessions.KindPlanner {
			s.metaMu.Unlock()
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "issue/repo linking is only supported on interactive or planner sessions"})
			return
		}
		if req.IssueNumber != nil {
			meta.IssueNumber = *req.IssueNumber
		}
		if req.Repo != nil {
			if trimmed := strings.TrimSpace(*req.Repo); trimmed != meta.Repo {
				meta.Repo = trimmed
				// A retarget mirrors the PR-target change semantics of the full
				// path below: stale review/wake-up state must not carry over.
				meta.LastProcessedReviewID = 0
				meta.WakeupsSinceHumanTurn = 0
				meta.LastReviewSessionID = ""
				meta.WakeSummary = ""
				meta.LastWakeAt = ""
				// Mirror the full-path flip: a stale needs-attention badge has
				// no summary/counter left to clear once wake state is reset.
				// Closed sessions keep their closed-by-design status.
				if meta.Status == sessions.StatusNeedsAttention {
					if running {
						meta.Status = sessions.StatusActive
					} else {
						meta.Status = sessions.StatusPaused
					}
				}
			}
		}
		meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		err = s.saveMetadata(r.Context(), meta)
		s.metaMu.Unlock()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		meta.Running = running
		s.broadcastSessionUpdate(meta)
		writeJSON(w, http.StatusOK, meta)
		return
	}
	if meta.SessionKind != "" && meta.SessionKind != sessions.KindInteractive {
		s.metaMu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "PR wake-up settings are only supported on interactive sessions"})
		return
	}
	if meta.Status == sessions.StatusClosed {
		s.metaMu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot modify closed session settings"})
		return
	}
	prTargetChanged := false
	if req.Repo != nil {
		if trimmed := strings.TrimSpace(*req.Repo); trimmed != meta.Repo {
			meta.Repo = trimmed
			prTargetChanged = true
		}
	}
	if req.Branch != nil {
		meta.Branch = strings.TrimSpace(*req.Branch)
	}
	if req.HeadSHA != nil {
		if trimmed := strings.TrimSpace(*req.HeadSHA); trimmed != meta.HeadSHA {
			meta.HeadSHA = trimmed
			prTargetChanged = true
		}
	}
	if req.PRNumber != nil {
		if *req.PRNumber != meta.PRNumber {
			meta.PRNumber = *req.PRNumber
			prTargetChanged = true
		}
		// An explicit user link (or unlink) is authoritative; clear the
		// auto-link marker so hub-side guards treat the link as manual.
		meta.PRAutoLinked = false
		// An explicit user unlink is sticky: suppress auto-link until the
		// user explicitly links a PR again.
		meta.PRExplicitlyUnlinked = *req.PRNumber == 0
	}
	if prTargetChanged {
		meta.LastProcessedReviewID = 0
		meta.WakeupsSinceHumanTurn = 0
		meta.LastReviewSessionID = ""
		meta.WakeSummary = ""
		meta.LastWakeAt = ""
		if meta.Status == sessions.StatusNeedsAttention {
			if running {
				meta.Status = sessions.StatusActive
			} else {
				meta.Status = sessions.StatusPaused
			}
		}
	}
	if req.WakePolicy != nil {
		meta.WakePolicy = *req.WakePolicy
	}
	if req.MaxWakeupsPerHumanTurn != nil {
		meta.MaxWakeupsPerHumanTurn = *req.MaxWakeupsPerHumanTurn
	}
	if req.IssueNumber != nil {
		meta.IssueNumber = *req.IssueNumber
	}
	meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	err = s.saveMetadata(r.Context(), meta)
	s.metaMu.Unlock()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	meta.Running = running
	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusOK, meta)
}

// handleSetArchived sets or clears the hub-owned archived flag on a session.
// Archived sessions are kept in the board payload and hidden from the default
// board view by the UI (and the archived filter can surface them); the flag
// never deletes or mutates stored objects and remains retrievable via the
// per-session endpoints.
func (s *Server) handleSetArchived(archived bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")

		s.metaMu.Lock()
		meta, err := s.loadMetadata(r.Context(), id)
		if err != nil {
			s.metaMu.Unlock()
			if errors.Is(err, sessions.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		// Take the running snapshot under the lock so the 409 guard is atomic
		// with the load/mutate/save below.
		running := s.spawner != nil && s.spawner.Running(id)
		if running {
			s.metaMu.Unlock()
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot archive a running session"})
			return
		}
		if archived {
			meta.Archived = true
			meta.ArchivedAt = time.Now().UTC().Format(time.RFC3339)
		} else {
			meta.Archived = false
			meta.ArchivedAt = ""
		}
		meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		err = s.saveMetadata(r.Context(), meta)
		s.metaMu.Unlock()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		meta.Running = running
		s.broadcastSessionUpdate(meta)
		writeJSON(w, http.StatusOK, meta)
	}
}

// resetHumanTurn resets the anti-ping-pong wake-up counter whenever a human
// sends a prompt, steer, or follow_up command through the browser UI.
func (s *Server) resetHumanTurn(sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.metaMu.Lock()
	meta, err := s.loadMetadata(ctx, sessionID)
	if err != nil || meta == nil {
		s.metaMu.Unlock()
		return
	}
	changed := false
	if meta.WakeupsSinceHumanTurn != 0 {
		meta.WakeupsSinceHumanTurn = 0
		changed = true
	}
	if meta.Status == sessions.StatusNeedsAttention {
		meta.Status = sessions.StatusActive
		meta.WakeSummary = ""
		changed = true
	}
	if !changed {
		s.metaMu.Unlock()
		return
	}
	meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	saveErr := s.saveMetadata(ctx, meta)
	s.metaMu.Unlock()
	if saveErr == nil {
		meta.Running = s.spawner != nil && s.spawner.Running(sessionID)
		s.broadcastSessionUpdate(meta)
	}
}

func (s *Server) handlePauseSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if ep, ok := s.spawner.Endpoint(id); ok {
		if err := s.postDaemon(r.Context(), id, ep+"/api/pause"); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
			return
		}
		waitCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		s.spawner.WaitExit(waitCtx, id)
		cancel()
	}
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	meta.Running = s.spawner.Running(id)
	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusOK, meta)
}

func (s *Server) handleCloseSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if ep, ok := s.spawner.Endpoint(id); ok {
		if err := s.postDaemon(r.Context(), id, ep+"/api/close"); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
			return
		}
		waitCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		s.spawner.WaitExit(waitCtx, id)
		cancel()
	} else {
		// Session is already paused/stopped: finalize directly in hub without booting a pod.
		// Hold metaMu across load+mutate+save+_closed write so a late active
		// archive update racing this finalize cannot commit an active write
		// over the closed state.
		s.metaMu.Lock()
		meta, err := s.loadMetadata(r.Context(), id)
		if err != nil {
			s.metaMu.Unlock()
			if errors.Is(err, sessions.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		now := time.Now().UTC().Format(time.RFC3339)
		meta.Status = sessions.StatusClosed
		meta.UpdatedAt = now
		meta.EndedAt = now
		meta.EndReason = "closed"
		if err := s.saveMetadata(r.Context(), meta); err != nil {
			s.metaMu.Unlock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		rep := sessions.ClosedReport{
			Status:      "ok",
			FinalOffset: meta.LastOffset,
			PartCount:   meta.PartCount,
			Hash:        meta.Hash,
		}
		cb, _ := json.Marshal(rep)
		_ = s.store.Put(r.Context(), sessions.ClosedKey(id), cb, sessions.JSONContentType)
		_ = sessions.ComposeSession(r.Context(), s.store, id)
		s.metaMu.Unlock()
	}

	s.tokens.Revoke(id)

	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	meta.Running = s.spawner.Running(id)
	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusOK, meta)
}

func (s *Server) handleForkSession(w http.ResponseWriter, r *http.Request) {
	srcID := r.PathValue("id")
	srcMeta, err := s.loadMetadata(r.Context(), srcID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "source session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}

	// Optional overrides. An empty body (or "{}") is fully backwards-compatible
	// with the pre-override behavior: the fork inherits the source session's
	// values.
	var req struct {
		Name      string `json:"name"`
		Toolchain string `json:"toolchain"`
		Size      string `json:"size"`
		Provider  string `json:"provider"`
		Model     string `json:"model"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	req.Size = strings.ToLower(strings.TrimSpace(req.Size))
	if !sessions.ValidSize(req.Size) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid size: want small, medium, or large"})
		return
	}

	raw, err := sessions.ReadRawJSONL(r.Context(), s.store, srcID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}

	name := srcMeta.SessionName
	if name != "" {
		name += " (fork)"
	}
	if n := strings.TrimSpace(req.Name); n != "" {
		name = n
	}
	toolchain := strings.TrimSpace(req.Toolchain)
	if toolchain == "" {
		toolchain = srcMeta.Toolchain
	}
	size := req.Size
	if size == "" {
		size = srcMeta.Size
	}
	provider, _ := srcMeta.ModelConfig["provider"].(string)
	modelID, _ := srcMeta.ModelConfig["modelId"].(string)
	if p := strings.TrimSpace(req.Provider); p != "" {
		provider = p
	}
	if m := strings.TrimSpace(req.Model); m != "" {
		modelID = m
	}
	// Copy the source model config so the fork can be reconfigured without
	// mutating the source session's cached metadata.
	modelConfig := make(map[string]any, len(srcMeta.ModelConfig))
	for k, v := range srcMeta.ModelConfig {
		modelConfig[k] = v
	}
	if provider != "" {
		modelConfig["provider"] = provider
	}
	if modelID != "" {
		modelConfig["modelId"] = modelID
	}
	thinkingLevel, _ := modelConfig["thinkingLevel"].(string)
	// The fork may override provider/model; re-validate the inherited
	// thinking level against the resolved model, same as create.
	if thinkingLevel != "" && thinkingLevel != "off" && !s.modelSupportsReasoning(provider, modelID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": fmt.Sprintf("model %s/%s does not support reasoning; thinking_level must be off", provider, modelID)})
		return
	}

	newID := sessions.NewID()
	now := time.Now().UTC().Format(time.RFC3339)

	var partCount int64
	if len(raw) > 0 {
		gz, err := sessions.GzipBytes(raw)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		if err := s.store.Put(r.Context(), sessions.PartKey(newID, 0), gz, sessions.PartContentType); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		partCount = 1
	}

	// Copy workspace.bundle if present on source.
	if bundle, err := s.store.Get(r.Context(), sessions.WorkspaceBundleKey(srcID)); err == nil && len(bundle) > 0 {
		_ = s.store.Put(r.Context(), sessions.WorkspaceBundleKey(newID), bundle, sessions.BundleContentType)
	}

	// Copy the rescued WIP patch (if any) so the fork rehydrates the source's
	// uncommitted work alongside its transcript. Only flag the fork when the
	// object actually landed in the store.
	hasWipPatch := false
	wipPatchBaseSHA := ""
	if srcMeta.HasWipPatch {
		if patch, err := s.store.Get(r.Context(), sessions.WipPatchKey(srcID)); err == nil && len(patch) > 0 {
			if err := s.store.Put(r.Context(), sessions.WipPatchKey(newID), patch, sessions.PartContentType); err == nil {
				hasWipPatch = true
				wipPatchBaseSHA = srcMeta.WipPatchBaseSHA
			}
		}
	}

	meta := &sessions.Metadata{
		SessionID:       newID,
		HasWipPatch:     hasWipPatch,
		WipPatchBaseSHA: wipPatchBaseSHA,
		SessionName:     name,
		SessionKind:     sessions.KindInteractive,
		Status:          sessions.StatusActive,
		Repo:            srcMeta.Repo,
		Branch:          srcMeta.Branch,
		Toolchain:       toolchain,
		Size:            size,
		ForkedFrom:      srcID,
		LastOffset:      int64(len(raw)),
		PartCount:       partCount,
		ModelConfig:     modelConfig,
		Author:          ActorFromContext(r.Context()),
		StartedAt:       now,
		UpdatedAt:       now,
		Running:         true,
	}
	if err := s.saveMetadata(r.Context(), meta); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}

	tok := s.tokens.Issue(newID)
	if _, err := s.spawner.Spawn(r.Context(), SpawnSpec{
		SessionID:     newID,
		SessionName:   meta.SessionName,
		SessionKind:   sessions.KindInteractive,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     toolchain,
		Size:          size,
		Provider:      provider,
		Model:         modelID,
		HubURL:        s.hubBaseURL,
		HubToken:      tok,
		ThinkingLevel: thinkingLevel,
	}); err != nil {
		meta.Status = sessions.StatusPaused
		meta.Running = false
		_ = s.saveMetadata(r.Context(), meta)
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusCreated, meta)
}

func (s *Server) handleHubEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprint(w, "retry: 2000\n\n")
	flusher.Flush()

	ch := make(chan []byte, 64)
	s.subsMu.Lock()
	s.subs[ch] = struct{}{}
	s.subsMu.Unlock()
	defer func() {
		s.subsMu.Lock()
		delete(s.subs, ch)
		s.subsMu.Unlock()
	}()

	ping := time.NewTicker(s.streamKeepaliveInterval)
	defer ping.Stop()

	for {
		select {
		case msg := <-ch:
			if _, err := fmt.Fprintf(w, "data: %s\n\n", msg); err != nil {
				return
			}
			flusher.Flush()
		case <-ping.C:
			// SSE keepalive comment: keeps long-lived streams alive so
			// external load balancers and proxies do not drop the connection.
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) broadcastSessionUpdate(meta *sessions.Metadata) {
	if meta == nil {
		return
	}
	// Normalize automated (ARC) sessions the same way the list/detail/analyst
	// views do, so an already-open UI agrees with a re-fetch of the session.
	// Marshal a copy so callers keep the persisted (raw) status.
	evMeta := *meta
	normalizeAutomatedStatus(&evMeta)
	b, err := json.Marshal(map[string]any{
		"type":    "session_updated",
		"session": &evMeta,
	})
	if err != nil {
		return
	}
	s.subsMu.Lock()
	defer s.subsMu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- b:
		default:
		}
	}
}

func (s *Server) postDaemon(ctx context.Context, sessionID, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader([]byte("{}")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok, ok := s.tokens.Get(sessionID); ok && tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	client := &http.Client{Timeout: 45 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("daemon %s returned status %d", endpoint, resp.StatusCode)
	}
	return nil
}

// sessionIDFromMetadataKey derives the session id from a
// "sessions/<id>/metadata.json" store key.
func sessionIDFromMetadataKey(key string) string {
	return strings.TrimSuffix(strings.TrimPrefix(key, "sessions/"), "/metadata.json")
}

// hydrateMetadataIndex (re)builds the in-memory metadata index by listing
// sessions/ and fetching every */metadata.json object concurrently with a
// bounded worker pool. It runs on its own bounded context (not the caller's
// request ctx, so a client disconnect cannot abort the sweep) and merges its
// results into the existing cache under the lock: entries installed by
// concurrent write-throughs since the sweep started survive, because they
// reflect newer hub writes. If any store read fails, the index is left
// unloaded so the next list re-hydrates and retries the misses.
func (s *Server) hydrateMetadataIndex() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	keys, listErr := s.store.List(ctx, "sessions/")
	if listErr != nil {
		log.Printf("metadata index hydrate list sessions: %v", listErr)
	}
	var failedGets int32
	cache := make(map[string]sessions.Metadata)
	if listErr == nil {
		cache = make(map[string]sessions.Metadata, len(keys))
		jobs := make(chan string, len(keys))
		for _, k := range keys {
			if strings.HasSuffix(k, "/metadata.json") {
				jobs <- k
			}
		}
		close(jobs)
		var wg sync.WaitGroup
		var cacheMu sync.Mutex
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := range jobs {
					b, err := s.store.Get(ctx, k)
					if err != nil {
						// A key that vanished between List and Get (eventual
						// consistency, out-of-band deletion) is not a store
						// failure that should block the index from loading.
						// All Store implementations report this as
						// sessions.ErrNotFound (never fs.ErrNotExist).
						if !errors.Is(err, sessions.ErrNotFound) {
							atomic.AddInt32(&failedGets, 1)
						}
						continue
					}
					var m sessions.Metadata
					if err := json.Unmarshal(b, &m); err != nil {
						continue
					}
					if m.SessionID == "" {
						m.SessionID = sessionIDFromMetadataKey(k)
					}
					cacheMu.Lock()
					cache[m.SessionID] = m
					cacheMu.Unlock()
				}
			}()
		}
		wg.Wait()
	}
	s.indexMu.Lock()
	if listErr == nil {
		for id, m := range cache {
			if _, ok := s.metaCache[id]; !ok {
				s.metaCache[id] = m
			}
		}
	}
	if listErr == nil && failedGets == 0 {
		s.indexLoaded = true
	} else {
		// A failed sweep must not become a retry storm: callers fail
		// fast (5xx / skipped sweep) until the cooldown expires.
		s.indexRetryAfter = time.Now().Add(s.hydrationCooldown)
	}
	s.indexMu.Unlock()
}

// listSessionMetas returns the persisted metadata for every indexed session.
// The index is hydrated lazily on first use; concurrent callers wait for the
// in-flight hydration (bounded by its own timeout) rather than erroring.
// It returns nil when the store could not be read, so callers can surface a
// 5xx (or skip the sweep) instead of an empty UI, and the next call retries.
func (s *Server) listSessionMetas(ctx context.Context) []sessions.Metadata {
	s.indexMu.Lock()
	var done chan struct{}
	start := false
	if !s.indexLoaded {
		switch {
		case s.hydrating != nil:
			// A hydration is in flight: wait for it below.
			done = s.hydrating
		case time.Now().After(s.indexRetryAfter):
			s.hydrating = make(chan struct{})
			done = s.hydrating
			start = true
		default:
			// Within the cooldown after a failed hydration: fail fast
			// (5xx / skipped sweep) instead of re-sweeping a degraded
			// store on every request.
		}
	}
	s.indexMu.Unlock()

	if start {
		s.hydrateMetadataIndex()
		close(done)
		s.indexMu.Lock()
		s.hydrating = nil
		s.indexMu.Unlock()
	} else if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return nil
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	if !s.indexLoaded {
		return nil
	}
	out := make([]sessions.Metadata, 0, len(s.metaCache))
	for _, m := range s.metaCache {
		out = append(out, m)
	}
	return out
}

func (s *Server) loadMetadata(ctx context.Context, id string) (*sessions.Metadata, error) {
	// Serve from the in-memory index when present; a single session read
	// never forces a full store hydration.
	s.indexMu.RLock()
	if meta, ok := s.metaCache[id]; ok {
		cp := meta
		s.indexMu.RUnlock()
		return &cp, nil
	}
	s.indexMu.RUnlock()

	b, err := s.store.Get(ctx, sessions.MetadataKey(id))
	if err != nil {
		return nil, err
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(b, &meta); err != nil {
		return nil, err
	}
	if meta.SessionID == "" {
		meta.SessionID = id
	}
	// A concurrent write-through may have installed a newer value for this
	// id after our store read; prefer it over the stale copy.
	s.indexMu.Lock()
	if cur, ok := s.metaCache[id]; ok {
		cp := cur
		s.indexMu.Unlock()
		return &cp, nil
	}
	s.metaCache[id] = meta
	s.indexMu.Unlock()
	return &meta, nil
}

func (s *Server) saveMetadata(ctx context.Context, meta *sessions.Metadata) error {
	cp := *meta
	cp.Running = false // transient runtime flag is never persisted
	b, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	if err := s.store.Put(ctx, sessions.MetadataKey(meta.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		return err
	}
	// Write-through: the index tracks exactly what the store now holds, so
	// list handlers never re-read what this hub just wrote.
	s.indexMu.Lock()
	s.metaCache[meta.SessionID] = cp
	s.indexMu.Unlock()
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
