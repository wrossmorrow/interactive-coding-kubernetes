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
	"time"

	"k8s.io/client-go/dynamic"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Config configures a session-hub Server.
type Config struct {
	Store                    sessions.Store
	Spawner                  Spawner
	Catalog                  piconfig.Catalog
	UIFS                     fs.FS
	HubBaseURL               string     // Internal URL passed to spawned pi-sessiond instances
	ArchiveSinkToken         string     // Shared bearer token for agentrunner POST /internal/archive
	EventsMaxTranscriptBytes int64      // cumulative uncompressed transcript cap for POST /internal/sessions/{id}/events (zero = DefaultEventsMaxTranscriptBytes)
	EventsCompactPartEvery   int        // compact the /events part stream into one base part every N appends (zero = DefaultEventsCompactPartEvery, negative = disabled)
	MCPTokens                []MCPToken // Read-only repo-scoped bearer tokens for POST /mcp
	TokenSigningKey          []byte     // optional shared HMAC-SHA256 key (>=32 bytes) enabling stateless per-session token derivation for multi-replica hubs; empty = legacy random in-memory tokens
	TokenLookup              func(sessionID string) (string, bool)
	AnalystTokenLookup       func(sessionID string) (string, bool)
	// RPCTokenLookup recovers the per-session daemon-RPC bearer (the K8s
	// spawner's per-session Secret "rpc-token" key, EGR-14a issue #407).
	// Nil (LocalSpawner) means the daemon authenticates with the session
	// token, exactly as before.
	RPCTokenLookup         func(sessionID string) (string, bool)
	AllowedHosts           []string
	GitHubAppTokenProvider TokenProvider // GitHub App installation token provider for GET /api/repos (may be nil)
	RepoListCacheTTL       time.Duration // TTL for the /api/repos server-side cache (zero = default 5m; negative = disabled)
	Auth                   AuthConfig    // trusted-proxy identity header contract (zero = none)
	// Authorizer enforces per-user GitHub repository scope on the hub's
	// HTTP/SSE surfaces (issue #583). Nil or AllowAllAuthorizer (the
	// default) keeps every authz gate a no-op; a real RepoAuthorizer
	// restricts reads/writes/SSE to the caller's GitHub permissions.
	Authorizer RepoAuthorizer
	// AuthAdminUsers lists GitHub logins (case-insensitive) exempted from
	// the repo-less-session owner rule and granted the admin-only surfaces
	// (GET /api/k8s-events, unmapped GET /api/egress-grants). While
	// Authorizer enforces repo scope, their per-repo AuthorizeRepo checks
	// also resolve locally and UNCONDITIONALLY (PermAdmin on every repo at
	// all times, zero GitHub collaborator API calls — admins are fully
	// trusted principals, not just a rate-limit fallback; issue #721).
	// Consulted only when Authorizer enforces scope (issue #583).
	AuthAdminUsers []string
	// Users is the optional hub-known user registry (issue #870, Phase 1
	// PR 1.2). When set, the auth middleware resolves each request's
	// hub-level UserRole (state.UserRole: admin/member/readonly — a hub
	// identity role, distinct from the process --role flag all/web/
	// ingestor) via LookupByGitHub, records throttled last-login
	// timestamps, and the browser-facing session-creating surfaces
	// (handleCreateSession, handleForkSession) fail closed with 403 for
	// readonly callers. Nil (DirStore/dev mode) keeps the static
	// allowlist behavior unchanged.
	Users state.UserStore
	// Settings is the hub-wide runtime settings registry (issue #872,
	// Phase 3 PR 3.1): the cost-estimation rate table (GET/PUT
	// /api/settings/cost-rates) and future safe runtime toggles. Nil
	// (DirStore/dev mode) falls back to an in-memory store, so the API
	// works everywhere; writes stay admin-gated through the UserStore
	// role regardless.
	Settings                state.SettingsStore
	PublicURL               string        // public base URL the hub is served at behind a reverse proxy (e.g. https://agents.example.com); empty = local/dev behavior
	StreamKeepaliveInterval time.Duration // interval for SSE keepalive comments on active streams (zero = default 25s)
	GitHubAPIBaseURL        string        // GitHub REST API base URL for user-attributed board actions (default https://api.github.com)
	// AutoRerunKinds enables the auto-rerun feature (issue #556): when a
	// hard-failed automated session finalizes through POST /internal/archive
	// (missing verdict / error set / non-zero exit code), the hub asks GitHub
	// to re-run the workflow run. Comma-split session kind values (e.g.
	// "review", "suggest"); empty (default) disables the feature. Requires a
	// non-nil GitHubAppTokenProvider: without one the feature is disabled with
	// a startup warning.
	AutoRerunKinds []string
	// AutoRerunMaxAttempts is the total GitHub Actions attempt count (the
	// original attempt plus every hub-issued rerun) allowed per run before the
	// auto-rerun gives up (issue #556); <= 0 falls back to
	// defaultAutoRerunMaxAttempts.
	AutoRerunMaxAttempts int
	StateStore           state.SessionStateStore // optional override for the session-metadata state layer (tests); nil = state.NewBlobStateStore(Store)
	EventLog             events.EventLog         // optional hub event log behind GET /api/hub/events SSE; nil = in-memory ring buffer
	GitHubWebhookSecret  string                  // HMAC-SHA256 secret (raw bytes, no decoding) for POST /webhooks/github; empty = receiver disabled (route answers 404)
	GitHubWebhookHandler GitHubWebhookHandler    // optional hook invoked for verified/parsed webhook events; nil = no-op
	// BoardCache is the shared board-cache store behind GET /api/board for
	// stateless reader replicas (--role=web, issue #520): cards are built
	// directly from its snapshots (short-TTL singleflight-coalesced loads,
	// no persistent RAM mirror) and stitched with local session metas.
	// Nil (the default) keeps the TaskWatcher-backed path (role=all).
	BoardCache state.BoardCacheStore
	// IngestorURL is the webhook-ingestor endpoint POST /webhooks/github is
	// reverse-proxied to verbatim (raw body + X-Hub-Signature-256, no
	// re-signing) for --role=web replicas (--ingestor-url, issue #520).
	// Empty (the default) keeps the local receiver behavior.
	IngestorURL string
	// EgressGrantClient is the optional dynamic client over
	// agentrunner.wrossmorrow.org/v1alpha1 EgressGrant CRs backing the
	// /api/egress-grants read/approve surface (issue #363); nil disables the
	// surface. EgressGrantNamespaces scopes the list/decision surface to the
	// given namespaces (issue #369: multiple, e.g. sandbox + CI-runner
	// namespaces); an empty list disables the surface like a nil client.
	EgressGrantClient     dynamic.Interface
	EgressGrantNamespaces []string
	// EgressGrantDecisionMode selects how approve/deny decisions are applied
	// (issue #389): "patch" (default) JSON-patches the EgressGrant CR
	// directly; "rpc" routes the decision through the central proctor's
	// EgressService Approve/Deny via github-agent-runner addons/egress-proctor
	// pkg/proctorclient.
	// Unknown values fall back to the patch path.
	EgressGrantDecisionMode string
	// EgressProctorAddress/EgressProctorCAFile/EgressProctorTokenFile are the
	// TLS-only proctor channel coordinates for the rpc decision path (issue
	// #389); EgressGrantTTL is the approval TTL applied by that path
	// (1s–proctorclient.MaxTTL, validated by the caller; zero = default 24h).
	EgressProctorAddress   string
	EgressProctorCAFile    string
	EgressProctorTokenFile string
	EgressGrantTTL         time.Duration
	// K8sEvents is the optional read-only Kubernetes event surface backing
	// GET /api/k8s-events (issue #426): a per-replica bounded informer view
	// over core/v1 Events in configured namespaces. Nil (the default, and
	// always for LocalSpawner) soft-disables the surface (200 enabled=false).
	K8sEvents K8sEventSource
	// WorkloadSource is the optional read-only live workload surface
	// (issue #497): observed apps/v1 Deployment/StatefulSet state merged
	// into GET /api/board and GET /api/deployments. Nil (the default, and
	// always without --k8s-deploy-watch) keeps both payloads records-only.
	WorkloadSource WorkloadSource
	// DeploymentStore is the optional post-release deployment-record store
	// backing POST /internal/deployments ingest and GET /api/deployments
	// (issue #496). Nil (the default) disables the surface: the ingest
	// endpoint answers 503 and the read endpoint soft-disables (200 with
	// enabled=false).
	DeploymentStore state.DeploymentStore
	// DeploymentIngestToken is the dedicated bearer secret accepted on
	// POST /internal/deployments (issue #496). Empty (default) rejects
	// every request: the ingest feature is inert until configured.
	DeploymentIngestToken string
	// Tasks is the hub-owned planner-draft task store (issues #696/#697/#698):
	// first-class planner drafts (lifecycle status, dependency graph,
	// created-issue linkage). Backs both the structured planner-draft MCP
	// tools (create_draft / update_draft / abandon_draft / list_drafts —
	// derived per-session planner tokens only) and the task-backed submit
	// pipeline, which prefers it over the transcript draft path for sessions
	// that have tasks (legacy transcript fallback when a session has none).
	// buildStores always populates it (MemoryTaskStore without --database-url,
	// PostgresTaskStore with); nil is accepted and keeps every task-backed
	// path inert (zero tasks → the legacy transcript path, and the MCP draft
	// tools answer unavailable).
	Tasks state.TaskStore
	// Jobs is the hub-owned execution ledger (issues #793/#794/#797): workflow_run
	// webhooks and /internal/archive ingests upsert Job rows keyed on
	// (github_actions, repo, run_id, attempt) via UpsertByExternalRef, and the
	// JobRunner dispatch/cancel seam (pkg/hub/jobrunner.go) persists queued
	// dispatch rows through it. Nil (the default — local DirStore / dev mode,
	// or no --database-url) is the fail-open unconfigured path: ingest, dispatch,
	// re-run, and cancel proceed unchanged; no ledger rows are written.
	Jobs state.JobStore
	// TasksAutoUnblock enables the hub-native auto-unblock of queued tasks
	// when their last dependency reaches done (--tasks-auto-unblock, issue
	// #733): the done transition (pkg/hub/taskunblock.go) dispatches /solve
	// on queued dependents whose non-abandoned deps are all done. False
	// (default) = unchanged behavior; the external chain workflow
	// (.github/workflows/agent-chain-issues.yml) remains the dispatcher.
	TasksAutoUnblock bool
	// TasksWaveWrapUp enables the planner wave wrap-up (issue #778,
	// --tasks-wave-wrap-up / SESSION_PLANNER_WAVE_WRAPUP): when the last
	// task a planner session authored reaches done (every wave task
	// terminal with at least one done), the hub delivers a wrap-up prompt
	// to the planner — resumed first when paused, skipped when closed — to
	// verify the wave landed, triage findings into draft-only follow-ups,
	// and post a concise close-out (at-most-once guarded by the hub-owned
	// WaveWrapUpAt stamp). False (default) = unchanged behavior.
	TasksWaveWrapUp bool
	// ReleaseWatch enables the post-release verification watch (issue
	// #850, --release-watch / SESSION_RELEASE_WATCH): when a release is cut
	// from a pre-release audit session, the hub arms a watcher over the
	// JobStore ledger and DeploymentStore records for the tag and wakes the
	// audit session on settle/fast-fail/timeout to verify the release
	// artifacts actually landed (at-most-once per (repo, tag) watch).
	// False (default) = unchanged behavior.
	ReleaseWatch bool
	// InternalDispatchToken is the dedicated bearer secret accepted on the
	// internal dispatch endpoints POST /internal/sessions and
	// POST /internal/sessions/{id}/prompt (issue #532): the ingestor tier
	// (no Spawner) asks a web replica's internal listener to create or
	// prompt sessions. Empty (default) answers 404 on both routes: the
	// dispatch feature is inert until configured.
	InternalDispatchToken string
	// WebInternalURL is the web tier's internal listener base URL for
	// --role=ingestor (issue #532): the base hub.DispatchClient targets
	// when dispatching to a web replica. Empty (the default, and always
	// for role=all/web) keeps dispatch in-process.
	WebInternalURL string
	// EgressGrantNamespaces/EgressGrantDecisionMode selector (issue #389)
	// above. The outbound notifier (issue #504): NotifySlackWebhookURL is a
	// Slack incoming-webhook URL (secret; never logged) and
	// NotifySlackBotToken + NotifySlackChannel select the Slack Web API
	// transport (chat.postMessage, issue #531; the token is a secret; when
	// both are configured the Bot Token wins). Empty (default) =
	// feature fully inert: no notifier goroutine, no outbound traffic.
	// NotifyFilters is the comma-separated filter allowlist. Delivery is
	// single-writer by construction (only the ingestor, or the
	// single-process hub, runs the notifier — issue #520/#521), so no
	// cross-replica leader lock pins it. Caveat (review #523): N
	// --role=all replicas would each deliver every notification — dedup
	// is per-process in-memory and the Postgres ThreadStore only
	// correlates threads, it does not dedup sends — so multi-replica
	// requires the split topology; the chart fails hub.replicas > 1
	// unless hub.ingestor.enabled.
	NotifySlackWebhookURL string
	NotifySlackBotToken   string
	NotifySlackChannel    string
	NotifyFilters         string
	// NotifySlackLlm* wire the opt-in stateless LLM Slackifier (issue
	// #595): NotifySlackLlmEndpoint is an OpenAI-compatible base URL and
	// NotifySlackLlmModel the model name; NotifySlackLlmToken is a bearer
	// secret (never logged, never quoted in errors). Empty endpoint (or
	// endpoint without model) leaves the Slackifier fully disabled — the
	// deterministic planner render is unchanged and no outbound calls
	// happen.
	NotifySlackLlmEndpoint string
	NotifySlackLlmModel    string
	NotifySlackLlmToken    string
	// NotifySlackLlmTimeout bounds the digest LLM calls (issue #652);
	// zero = notify.DefaultSlackifierTimeout.
	NotifySlackLlmTimeout time.Duration
	// NotifyThreadStore persists the Slack thread correlation mapping
	// (issue #505): session-scoped events thread into one root message per
	// session. Nil (default) = the notifier's in-memory per-replica map (a
	// restart or replica change may re-root a conversation — documented
	// known limitation); set the Postgres-backed store from pkg/hub/state
	// for restart-safe, cross-replica threads.
	NotifyThreadStore notify.ThreadStore
	ProvisionTimeout  time.Duration // bounds the request-detached spawn of a newly created session (zero = defaultProvisionTimeout); tests lower it to exercise the wedged-spawn path
}

// Server is the session-hub HTTP control plane.
type Server struct {
	taskWatcher              *TaskWatcher
	store                    sessions.Store
	spawner                  Spawner
	catalog                  piconfig.Catalog
	uiFS                     fs.FS
	hubBaseURL               string
	archiveSinkToken         string
	eventsMaxTranscriptBytes int64
	eventsCompactPartEvery   int
	mcpTokens                []MCPToken
	allowedHosts             map[string]bool
	tokens                   *TokenManager
	auth                     AuthConfig

	// users is the optional hub-known user registry (issue #870); nil keeps
	// the static allowlist behavior. loginTouch throttles the middleware's
	// TouchLastLogin writes per user id (see touchUserLastLogin in auth.go).
	users        state.UserStore
	loginTouch   map[string]time.Time
	loginTouchMu sync.Mutex

	// settings is the hub-wide runtime settings registry (issue #872):
	// cost-estimation rates and future safe runtime toggles. Never nil —
	// an unset Config.Settings falls back to an in-memory store so the
	// settings API keeps working in DirStore/dev mode (writes stay
	// admin-gated through the UserStore role).
	settings state.SettingsStore

	// Repo-scope enforcement (issue #583): authorizer + admin allowlist +
	// the precomputed enforcement flag (false for nil/AllowAllAuthorizer,
	// which keep every gate a no-op). See authz_http.go.
	authorizer              RepoAuthorizer
	authzAdmins             map[string]bool
	enforceAuthz            bool
	public                  *publicOrigin // parsed publicUrl (nil when unset)
	streamKeepaliveInterval time.Duration

	// Browser-facing route-policy declarations (issue #604): every /api
	// route registered through registerRoute records its declared policy
	// here (key "METHOD pattern"). Read-only test introspection via
	// RoutePolicyDeclarations; never consulted in the request path.
	routesMu       sync.Mutex
	declaredRoutes map[string]routePolicy

	// state is the session-metadata state layer: indexed, copy-returning
	// persistence over cfg.Store with the load→mutate→save serialization
	// lock (pkg/hub/state). All metadata mutations go through
	// Get/Save/Update; the atomicity contract lives in that package.
	state state.SessionStateStore

	// tasks is the hub-owned planner-draft task store (cfg.Tasks, issues
	// #696/#697/#698): backs the MCP planner draft tools
	// (create_draft/update_draft/abandon_draft/list_drafts) and the
	// task-backed submit pipeline, which prefers it over the transcript
	// draft path; nil = both stay inert (every session submits through the
	// legacy transcript draft path).
	tasks state.TaskStore

	// tasksAutoUnblock is the issue #733 flag (cfg.TasksAutoUnblock):
	// the done transition auto-dispatches queued dependents whose deps are
	// all done (pkg/hub/taskunblock.go). False = the external chain
	// workflow stays the only dispatcher (unchanged behavior).
	// jobs is the hub-owned execution ledger (cfg.Jobs, issues #793/#794):
	// workflow_run webhook deliveries and archive ingests upsert Job rows
	// (pkg/hub/jobs.go); nil = both ingestion paths are inert.
	jobs state.JobStore

	tasksAutoUnblock bool

	// tasksWaveWrapUp is the issue #778 flag (cfg.TasksWaveWrapUp): the
	// wave-completion hook (pkg/hub/wavewrapup.go) delivers a wrap-up
	// prompt to the planner session once every task it authored is
	// terminal. False = unchanged behavior.
	tasksWaveWrapUp bool

	// waveWrapUpWaitTimeout / waveWrapUpRetryEvery bound the wrap-up
	// delivery's daemon-wait retry loop (waitForDaemonAndPrompt pattern).
	// Default defaultWaveWrapUpWaitTimeout / defaultWaveWrapUpRetryEvery;
	// tests shorten them.
	waveWrapUpWaitTimeout time.Duration
	waveWrapUpRetryEvery  time.Duration

	// waveWrapUpWG tracks the in-flight wave wrap-up delivery goroutines
	// (maybeWaveWrapUp detaches them from the webhook/poll request).
	// Non-observational: production code never reads it; tests wait on it.
	waveWrapUpWG sync.WaitGroup

	// releaseWatch is the issue #850 flag (cfg.ReleaseWatch): a release cut
	// from an audit session arms a watcher over the release/deploy ledger
	// rows and deployment records for the tag (pkg/hub/releasewatch.go).
	// False = unchanged behavior.
	releaseWatch bool

	// releaseWatchTiming holds the watch windows (grace/quiet/timeout/
	// poll); zero fields fall back to the defaults. Tests shrink them.
	releaseWatchTiming releaseWatchTiming

	// releaseWatchMu guards releaseWatches (the armed (repo, tag) → watch
	// registry, whose per-watch flag makes delivery at-most-once).
	releaseWatchMu sync.Mutex
	releaseWatches map[string]*releaseWatch
	releaseWatchWG sync.WaitGroup

	// unblockPostBackoffs are the pauses between the inline /solve post
	// attempts of dispatchUnblockedTask (issue #743 review): the hook
	// fires only on the one-shot done transition, so a transient GitHub
	// failure must be retried in-request rather than stranding the queued
	// dependent. Default defaultTaskUnblockPostBackoffs; tests shorten it.
	unblockPostBackoffs []time.Duration

	// provisionTimeout bounds the request-detached spawn of a newly
	// created session (defaultProvisionTimeout unless overridden).
	provisionTimeout time.Duration

	// provisions tracks the in-flight background provisioning goroutines
	// started by create requests (see WaitProvisions). Non-observational:
	// production code never reads it.
	provisions sync.WaitGroup

	eventLog events.EventLog

	// GitHub App installation repos cache for GET /api/repos (nil provider = disabled).
	githubAppTokenProvider TokenProvider
	repoListCacheTTL       time.Duration
	githubAPIBaseURL       string
	reposMu                sync.Mutex
	repoListCache          []string
	repoListCacheAt        time.Time
	reposFetchMu           sync.Mutex

	// auto-rerun (issue #556): bounded, fire-and-forget evaluator for
	// hard-failed automated sessions finalized through the archive endpoint.
	// A nil autoRerunCancel means the feature is disabled (no kinds
	// configured, or no token provider).
	autoRerunKinds       map[sessions.Kind]bool
	autoRerunMaxAttempts int
	autoRerunCtx         context.Context
	autoRerunCancel      context.CancelFunc
	autoRerunSem         chan struct{}

	// GitHub webhook receiver (POST /webhooks/github): empty secret =
	// disabled (404); handler nil = no-op.
	githubWebhookSecret  string
	githubWebhookHandler GitHubWebhookHandler

	// boardReader is the store-backed GET /api/board read path (--role=web,
	// issue #520): cards are built from shared BoardCacheStore snapshots
	// instead of a per-replica RAM mirror. Nil = TaskWatcher-backed path.
	boardReader *boardStoreReader

	// ingestorURL/ingestorClient reverse-proxy POST /webhooks/github verbatim
	// to the ingestor writer replica (--role=web, issue #520); empty URL =
	// the local receiver keeps handling deliveries.
	ingestorURL    string
	ingestorClient *http.Client

	// egressGrants is the EgressGrant escalation read/approve surface
	// (issue #363); nil = disabled (no envoy egress stack wired).
	egressGrants *egressGrantStore

	// k8sEvents is the read-only Kubernetes event surface (issue #426)
	// behind GET /api/k8s-events; nil = disabled (no informer wired).
	k8sEvents K8sEventSource

	// workloadSource is the read-only live workload surface (issue
	// #497) merged into the board/deployments payloads; nil = disabled
	// (no informer wired, payloads records-only).
	workloadSource WorkloadSource

	// deployments is the post-release deployment-record store (issue
	// #496); nil = disabled (POST /internal/deployments 503, GET
	// /api/deployments soft-disables).
	deployments           state.DeploymentStore
	deploymentIngestToken string

	// internal dispatch surface (issue #532): bearer-gated
	// POST /internal/sessions + POST /internal/sessions/{id}/prompt on the
	// internal listener, and the ingestor-side web internal listener base
	// URL the DispatchClient targets (empty = in-process, role=all parity).
	internalDispatchToken string
	webInternalURL        string

	// notifier is the opt-in outbound Slack notifier (issue #504); nil =
	// disabled (no sink configured: no goroutine, no outbound traffic).
	notifier *notify.Notifier

	// notifyThreadStore is the Slack thread correlation store (issue #780):
	// forkSessionCore copies the source's session-key → (channel, thread_ts)
	// mapping onto the fork so the fork's events thread onto the same root
	// message. nil = nothing to inherit (a fresh root).
	notifyThreadStore notify.ThreadStore

	// rejoinMu guards rejoinLocks, the per-session keyed mutexes that
	// serialize rejoinSession (PR #635 review): auto-resume makes
	// concurrent rejoins of the same paused session routine, and an
	// unserialized pair double-spawns (PodSpawner preflight force-deletes
	// the winner's ContainerCreating pod; LocalSpawner leaks the first
	// process). Entries are keyed by session id and never removed: the
	// hub holds one small mutex per session id it ever rejoins.
	rejoinMu    sync.Mutex
	rejoinLocks map[string]*sync.Mutex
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
	if cfg.EventsMaxTranscriptBytes <= 0 {
		cfg.EventsMaxTranscriptBytes = DefaultEventsMaxTranscriptBytes
	}
	if cfg.EventsCompactPartEvery == 0 {
		cfg.EventsCompactPartEvery = DefaultEventsCompactPartEvery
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
	if len(cfg.TokenSigningKey) > 0 {
		var terr error
		tm, terr = NewTokenManagerWithSigningKey(cfg.TokenSigningKey)
		if terr != nil {
			// Fail-fast: an unusable signing key must not silently degrade to
			// per-process random tokens on a multi-replica deployment.
			log.Fatalf("invalid token signing key: %v", terr)
		}
		log.Printf("stateless per-session token mode enabled (shared signing key)")
	}
	if cfg.TokenLookup != nil {
		tm.SetLookup(cfg.TokenLookup)
	}
	if cfg.AnalystTokenLookup != nil {
		tm.SetAnalystLookup(cfg.AnalystTokenLookup)
	}
	if cfg.RPCTokenLookup != nil {
		tm.SetRPCLookup(cfg.RPCTokenLookup)
	}
	authorizer := cfg.Authorizer
	if authorizer == nil {
		authorizer = AllowAllAuthorizer{}
	}
	enforceAuthz := true
	if _, ok := authorizer.(AllowAllAuthorizer); ok {
		// Opt-out default: zero GitHub permission calls, zero behavior change.
		enforceAuthz = false
	}
	authzAdmins := make(map[string]bool, len(cfg.AuthAdminUsers))
	for _, u := range cfg.AuthAdminUsers {
		if u = strings.ToLower(strings.TrimSpace(u)); u != "" {
			authzAdmins[u] = true
		}
	}
	if enforceAuthz {
		// Admin bypass (issue #721): configured admin logins resolve
		// every repo-scoped AuthorizeRepo check locally (PermAdmin, no
		// GitHub collaborator API round trip), UNCONDITIONALLY — admins
		// get admin on every repo at all times, even when GitHub is
		// healthy. That makes the bypass a guaranteed escape hatch for
		// GitHub rate-limit windows (a cold restart with an empty authz
		// cache keeps admin access even when every live lookup would
		// answer 403/429) at the cost of treating admins as fully trusted
		// principals. Only applied when repo-scope enforcement is active
		// (a non-AllowAll authorizer); the Slack listener wraps its
		// authorizer with the same helper (hub.WrapAuthzAdmins) so both
		// surfaces share the behavior.
		authorizer = WrapAuthzAdmins(authorizer, cfg.AuthAdminUsers)
	}
	stateStore := cfg.StateStore
	if stateStore == nil {
		stateStore = state.NewBlobStateStore(cfg.Store)
	}
	// Store-backed board read path + webhook ingestor proxy (--role=web,
	// issue #520): both optional; see Config for the contracts. A malformed
	// ingestor URL is logged and the proxy stays off (fail-open, matching
	// the other optional hub surfaces); main rejects it at startup first.
	var boardReader *boardStoreReader
	if cfg.BoardCache != nil {
		boardReader = newBoardStoreReader(cfg.BoardCache)
	}
	ingestorEndpoint := ""
	var ingestorClient *http.Client
	if endpoint, perr := ParseIngestorURL(cfg.IngestorURL); perr != nil {
		log.Printf("WARNING: %v; webhook proxy disabled", perr)
	} else if endpoint != "" {
		ingestorEndpoint = endpoint
		ingestorClient = &http.Client{
			Timeout: ingestorProxyTimeout,
			// Verbatim-relay contract: never follow a 301/302/307/308 from
			// the ingestor hop. Following could re-POST the raw body plus
			// X-Hub-Signature-256 to a redirect target (leaking the signed
			// delivery) or silently turn the delivery into a GET, so the
			// ingestor's status (and Location header) is relayed verbatim
			// instead; GitHub retries on non-2xx as designed.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	eventLog := cfg.EventLog
	if eventLog == nil {
		eventLog = events.NewMemoryEventLog(events.DefaultCapacity)
	}
	provisionTimeout := cfg.ProvisionTimeout
	if provisionTimeout <= 0 {
		provisionTimeout = defaultProvisionTimeout
	}
	srv := &Server{
		store:                    cfg.Store,
		auth:                     normalizeAuthConfig(cfg.Auth),
		users:                    cfg.Users,
		settings:                 cfg.Settings,
		loginTouch:               map[string]time.Time{},
		spawner:                  cfg.Spawner,
		catalog:                  cfg.Catalog,
		uiFS:                     cfg.UIFS,
		hubBaseURL:               strings.TrimRight(cfg.HubBaseURL, "/"),
		archiveSinkToken:         strings.TrimSpace(cfg.ArchiveSinkToken),
		eventsMaxTranscriptBytes: cfg.EventsMaxTranscriptBytes,
		eventsCompactPartEvery:   cfg.EventsCompactPartEvery,
		mcpTokens:                normalizeMCPTokens(cfg.MCPTokens),
		tasks:                    cfg.Tasks,
		jobs:                     cfg.Jobs,
		tasksAutoUnblock:         cfg.TasksAutoUnblock,
		tasksWaveWrapUp:          cfg.TasksWaveWrapUp,
		releaseWatch:             cfg.ReleaseWatch,
		waveWrapUpWaitTimeout:    defaultWaveWrapUpWaitTimeout,
		waveWrapUpRetryEvery:     defaultWaveWrapUpRetryEvery,
		unblockPostBackoffs:      defaultTaskUnblockPostBackoffs,
		allowedHosts:             hosts,
		tokens:                   tm,
		public:                   public,
		authorizer:               authorizer,
		authzAdmins:              authzAdmins,
		enforceAuthz:             enforceAuthz,
		streamKeepaliveInterval:  streamKeepaliveInterval,
		state:                    stateStore,
		provisionTimeout:         provisionTimeout,
		eventLog:                 eventLog,
		githubAppTokenProvider:   cfg.GitHubAppTokenProvider,
		repoListCacheTTL:         repoListCacheTTL,
		githubAPIBaseURL:         githubAPIBaseURL,
		githubWebhookSecret:      strings.TrimSpace(cfg.GitHubWebhookSecret),
		githubWebhookHandler:     cfg.GitHubWebhookHandler,
		boardReader:              boardReader,
		ingestorURL:              ingestorEndpoint,
		ingestorClient:           ingestorClient,
		deployments:              cfg.DeploymentStore,
		deploymentIngestToken:    strings.TrimSpace(cfg.DeploymentIngestToken),
		internalDispatchToken:    strings.TrimSpace(cfg.InternalDispatchToken),
		webInternalURL:           strings.TrimRight(strings.TrimSpace(cfg.WebInternalURL), "/"),
		rejoinLocks:              map[string]*sync.Mutex{},
	}
	if kinds := parseAutoRerunKinds(cfg.AutoRerunKinds); len(kinds) > 0 {
		switch {
		case cfg.GitHubAppTokenProvider == nil:
			// Fail-closed like the rest of the GitHub write surfaces: without a
			// hub-side token there is no way to ask GitHub to re-run.
			log.Printf("WARNING: auto-rerun configured (kinds=%v) but no GitHub App token provider is set; auto-rerun disabled", cfg.AutoRerunKinds)
		default:
			maxAttempts := cfg.AutoRerunMaxAttempts
			if maxAttempts <= 0 {
				maxAttempts = defaultAutoRerunMaxAttempts
			}
			srv.autoRerunKinds = kinds
			srv.autoRerunMaxAttempts = maxAttempts
			srv.autoRerunCtx, srv.autoRerunCancel = context.WithCancel(context.Background())
			srv.autoRerunSem = make(chan struct{}, autoRerunConcurrency)
			log.Printf("auto-rerun enabled for kinds %v (max attempts=%d)", sortedAutoRerunKinds(kinds), maxAttempts)
		}
	}
	if cfg.EgressGrantClient != nil {
		if st := newEgressGrantStore(cfg.EgressGrantClient, cfg.EgressGrantNamespaces); len(st.namespaces) > 0 {
			if strings.EqualFold(strings.TrimSpace(cfg.EgressGrantDecisionMode), "rpc") {
				ttl := cfg.EgressGrantTTL
				if ttl <= 0 {
					ttl = 24 * time.Hour
				}
				st.decider = newRPCProctorDecider(cfg.EgressProctorAddress, cfg.EgressProctorCAFile, cfg.EgressProctorTokenFile, ttl, st.getEgressGrant)
				log.Printf("egress grants: approve/deny decisions routed through the proctor EgressService RPC path (%s)", cfg.EgressProctorAddress)
			}
			srv.egressGrants = st
		}
	}
	srv.k8sEvents = cfg.K8sEvents
	srv.workloadSource = cfg.WorkloadSource
	srv.notifyThreadStore = cfg.NotifyThreadStore
	// Outbound Slack notifier (issue #504): opt-in only — neither a webhook
	// URL nor a bot token leaves the feature fully inert (no subscription,
	// no goroutine). The sink is process-scoped like the event log itself; a misconfigured
	// sink is logged and never blocks startup (fail-open, matching the
	// other optional hub surfaces). The webhook URL and the bot token are
	// secrets: only the failure reason is ever logged.
	if webhook, botToken, channel := strings.TrimSpace(cfg.NotifySlackWebhookURL), strings.TrimSpace(cfg.NotifySlackBotToken), strings.TrimSpace(cfg.NotifySlackChannel); webhook != "" || botToken != "" || channel != "" {
		n, nerr := notify.New(notify.Config{
			EventLog:         eventLog,
			SlackWebhookURL:  webhook,
			SlackBotToken:    botToken,
			SlackChannel:     channel,
			Filters:          cfg.NotifyFilters,
			PublicURL:        cfg.PublicURL,
			SlackLlmEndpoint: cfg.NotifySlackLlmEndpoint,
			SlackLlmModel:    cfg.NotifySlackLlmModel,
			SlackLlmToken:    cfg.NotifySlackLlmToken,
			SlackLlmTimeout:  cfg.NotifySlackLlmTimeout,
			// LeaderLock stays unset: the notifier runs only on the single
			// writer (ingestor / role=all), so there is no cross-replica
			// delivery to pin (issue #521).
			ThreadStore: cfg.NotifyThreadStore,
			// Task-backed draft fan-out (issue #699): the notifier renders
			// planner draft messages from the hub-owned task rows when the
			// session has any (nil store = transcript fallback, unchanged).
			TaskDrafts: cfg.Tasks,
		})
		if nerr != nil {
			log.Printf("hub notifier disabled (config: %v)", nerr)
		} else {
			transport := "slack webhook"
			if botToken != "" {
				transport = "slack bot token"
			}
			log.Printf("hub outbound notifier enabled (%s; filters=%q)", transport, strings.TrimSpace(cfg.NotifyFilters))
			srv.notifier = n
			n.Start(context.Background())
		}
	}
	if srv.settings == nil {
		// Dev/DirStore fallback (issue #872): the settings API stays fully
		// functional without Postgres; writes just don't persist across
		// restarts (and remain admin-gated via the UserStore role).
		srv.settings = state.NewMemorySettingsStore()
	}
	return srv
}

// Notifier returns the outbound notifier (issue #504), or nil when no sink
// is configured (tests publish/inspect directly).
func (s *Server) Notifier() *notify.Notifier { return s.notifier }

// EventLog returns the hub's event log (tests publish/inspect directly).
func (s *Server) EventLog() events.EventLog { return s.eventLog }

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

// normalizeSessionStatus applies the status normalization shared by every
// REST-facing session-view surface (issue #603): an active interactive
// (non-automated) session that is not running is downgraded to paused (the
// hub does not manage their daemons), and active automated sessions go
// through normalizeAutomatedStatus (stale-ARC rule). The caller owning a
// spawner/runningSet in scope sets meta.Running before calling; the SSE
// surfaces deliberately skip the downgrade and use normalizeAutomatedStatus
// alone (see projectSessionForViewer).
func normalizeSessionStatus(meta *sessions.Metadata) {
	if meta.Status == sessions.StatusActive && !meta.Running && !meta.SessionKind.IsAutomated() {
		meta.Status = sessions.StatusPaused
	}
	normalizeAutomatedStatus(meta)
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
// unguarded internal routes (/mcp, /internal/*, /api/health, /healthz)
// alongside the guarded browser-facing mux.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()

	// Health probe (exempt from browser Host guard so Kubernetes kubelet PodIP
	// probes succeed). /healthz is mounted here too so the chart's startupProbe
	// works in both single-listener and split-listener modes.
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("GET /healthz", s.handleHealth)

	// Read-only Streamable-HTTP MCP server + internal sandbox ingest API +
	// agentrunner multipart archive sink + read-only analyst API.
	s.registerInternal(mux)

	// GitHub webhook receiver (opt-in via GitHubWebhookSecret). Mounted on
	// the outer mux so it bypasses the browser Host/Origin guard and the
	// proxy-headers auth middleware: GitHub cannot send OAuth2 Proxy
	// identity headers, and its authentication is the HMAC signature only.
	mux.HandleFunc("POST /webhooks/github", s.handleGitHubWebhook)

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

	// GitHub webhook receiver (opt-in via GitHubWebhookSecret); see Routes()
	// for why it sits outside publicHandler()'s guard/auth wrapping.
	mux.HandleFunc("POST /webhooks/github", s.handleGitHubWebhook)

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

// IngestorRoutes returns the minimal HTTP handler for the --role=ingestor
// writer replica (issue #520): the GitHub webhook receiver plus the health
// probes and nothing else. No UI, no /api, no /internal ingest, no MCP — the
// single writer owns the GitHub-side stack (board sweep, wake polling,
// notifier) out-of-band, and web replicas proxy webhook deliveries here.
func (s *Server) IngestorRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.HandleFunc("POST /webhooks/github", s.handleGitHubWebhook)
	return mux
}

// registerInternal mounts the cluster-internal routes (unguarded) on mux:
// the read-only Streamable-HTTP MCP server, the internal sandbox ingest API,
// the agentrunner multipart archive sink, and the read-only analyst API.
func (s *Server) registerInternal(mux *http.ServeMux) {
	// Read-only Streamable-HTTP MCP server for repo-scoped session history lookup.
	// MCP authz is token-scoped (per-token repo allowlist), not per-user:
	// the RepoAuthorizer enforcement (issue #583) covers the user-facing
	// /api/* and SSE surfaces only — /mcp deliberately stays untouched.
	mux.HandleFunc("/mcp", s.handleMCP)

	// Internal sandbox ingest API + agentrunner multipart archive sink + read-only analyst API.
	mux.HandleFunc("POST /internal/archive", s.handleInternalArchive)
	mux.HandleFunc("POST /internal/deployments", s.handleInternalDeployment)
	mux.HandleFunc("POST /internal/sessions/{id}/events", s.handleInternalSessionEvents)
	// Internal session dispatch (issue #532): bearer-gated create/prompt/rejoin
	// for the ingestor tier; inert (404) without --internal-dispatch-token.
	mux.HandleFunc("POST /internal/sessions", s.handleInternalDispatchCreate)
	mux.HandleFunc("POST /internal/sessions/{id}/prompt", s.handleInternalDispatchPrompt)
	mux.HandleFunc("POST /internal/sessions/{id}/rejoin", s.handleInternalDispatchRejoin)
	mux.HandleFunc("POST /internal/sessions/{id}/close", s.handleInternalDispatchClose)
	mux.HandleFunc("POST /internal/sessions/{id}/pause", s.handleInternalDispatchPause)
	mux.HandleFunc("POST /internal/sessions/{id}/fork", s.handleInternalDispatchFork)
	mux.HandleFunc("GET /internal/sessions/{id}/drafts", s.handleInternalDispatchDrafts)
	mux.HandleFunc("POST /internal/sessions/{id}/submit-drafts", s.handleInternalDispatchSubmitDrafts)
	// Task-backed planner submit (issue #698): the session's TaskStore tasks
	// and their submission endpoints, same internal dispatch bearer gate as
	// the draft routes above. Sessions with zero tasks keep submitting
	// through the legacy submit-drafts path unchanged.
	mux.HandleFunc("GET /internal/sessions/{id}/tasks", s.handleInternalDispatchTasks)
	mux.HandleFunc("POST /internal/tasks/{id}/submit", s.handleInternalDispatchSubmitTask)
	mux.HandleFunc("POST /internal/sessions/{id}/tasks/submit", s.handleInternalDispatchSubmitTasks)
	// Notification-receipt resolution (issue #699): the ingestor's Slack
	// listener resolves a reacted draft message back to its task through
	// the web tier's task store (same bearer gate).
	mux.HandleFunc("GET /internal/tasks/by-notification", s.handleInternalTaskByNotification)
	mux.HandleFunc("GET /internal/analyst/sessions", s.handleAnalystListSessions)
	mux.HandleFunc("GET /internal/analyst/sessions/{id}/transcript", s.handleAnalystGetTranscript)
	mux.HandleFunc("GET /internal/analyst/sessions/{id}/metrics", s.handleAnalystGetMetrics)
	mux.HandleFunc("GET /internal/analyst/search", s.handleAnalystSearch)
	mux.HandleFunc("PUT /internal/sessions/{id}/objects/{path...}", s.handleInternalPutObject)
	mux.HandleFunc("GET /internal/sessions/{id}/objects/{path...}", s.handleInternalGetObject)
	mux.HandleFunc("GET /internal/sessions/{id}/objects", s.handleInternalListObjects)
	mux.HandleFunc("POST /internal/sessions/{id}/compose", s.handleInternalCompose)
	// Resume rebase (issue #823 follow-up): daemon-token gated, swaps the
	// compacted base and drops shadowed tail parts atomically under the state
	// lock (see handleInternalRebase).
	mux.HandleFunc("POST /internal/sessions/{id}/rebase", s.handleInternalRebase)
	// Turn-end signal from pi-sessiond (issue #554): daemon-token gated, the
	// hub publishes planner_turn_end for planner sessions only.
	mux.HandleFunc("POST /internal/sessions/{id}/turn-end", s.handleInternalTurnEnd)
}

// routePolicy names the authorization policy a browser-facing route declares
// (issue #604). Every /api route registered in publicHandler() goes through
// registerRoute with exactly one of these policies, so the authz surface is
// recorded in one place instead of scattered across handler bodies.
//
// The declaration documents and pins the *intended* policy; enforcement
// stays where it lives today (no request-time behavior change): the
// registration-time wrapper for policySessionWrite, in-handler gates for the
// rest. pkg/hub/route_policies_test.go pins the route→policy fixture table.
type routePolicy string

const (
	// policyPublic: any authenticated caller; no repo-scope or admin gate
	// (identity comes from the auth middleware).
	policyPublic routePolicy = "public"
	// policyAdmin: cluster-wide admin surface; requireAdmin gate inside the
	// handler (e.g. k8s events, unmapped egress-grant listing).
	policyAdmin routePolicy = "admin"
	// policyUserAdmin: hub user-registry management surface (issue #871)
	// and hub-wide settings writes (issue #872); gated inside the handler
	// by the Phase 1b context UserRole being admin (the UserStore role),
	// not the static AuthAdminUsers list.
	policyUserAdmin routePolicy = "user-admin"
	// policyRepoRead: repo-scoped read surface; PermRead+ on the target
	// repo(s), enforced in-handler (filters or existence-hiding 404s).
	policyRepoRead routePolicy = "repo-read"
	// policyRepoWrite: repo-scoped write surface; PermWrite+ on the target
	// repo, enforced in-handler.
	policyRepoWrite routePolicy = "repo-write"
	// policySessionWrite: session action surface; the repo-scope write gate
	// on the session's repo, applied at registration via guardSessionWrite.
	policySessionWrite routePolicy = "session-write"
)

// RoutePolicyDeclaration records one browser-facing route registration
// (method + ServeMux pattern) and the authorization policy it declares.
type RoutePolicyDeclaration struct {
	Method  string
	Pattern string
	Policy  string // a routePolicy value: "public", "admin", "user-admin", "repo-read", "repo-write", "session-write"
}

// RoutePolicyDeclarations returns the browser-facing route table recorded by
// registerRoute in publicHandler() (issue #604), for test introspection that
// pins the /api surface and its declared policies. The result is a copy,
// ordered by method+pattern.
func (s *Server) RoutePolicyDeclarations() []RoutePolicyDeclaration {
	s.routesMu.Lock()
	defer s.routesMu.Unlock()
	out := make([]RoutePolicyDeclaration, 0, len(s.declaredRoutes))
	for key, policy := range s.declaredRoutes {
		method, pattern, _ := strings.Cut(key, " ")
		out = append(out, RoutePolicyDeclaration{Method: method, Pattern: pattern, Policy: string(policy)})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Method != out[j].Method {
			return out[i].Method < out[j].Method
		}
		return out[i].Pattern < out[j].Pattern
	})
	return out
}

// registerRoute registers one browser-facing route on pub and records its
// declared authorization policy on the server (RoutePolicyDeclarations), so
// every /api route carries an explicit authz decision (issue #604). It:
//
//   - rejects empty or unknown policies at startup (panic): a route must
//     declare exactly one of the routePolicy values;
//   - applies the registration-time session-write gate for policySessionWrite
//     (s.guardSessionWrite), preserving today's wiring;
//   - otherwise registers the handler as-is — the admin/repoRead/repoWrite
//     gates that live inside handler bodies stay there, unchanged.
//
// Only the browser-facing /api surface goes through this helper. The live
// session proxy (/s/{id}/{rest...}) and the static-UI fallback are
// deliberately exempt: the proxy's gate is method-dependent inside
// handleSessionProxy (GET/HEAD → repo read, mutating → session write) and
// the UI fallback carries no API authz.
func (s *Server) registerRoute(pub *http.ServeMux, method, pattern string, policy routePolicy, h http.HandlerFunc) {
	switch policy {
	case policyPublic, policyAdmin, policyUserAdmin, policyRepoRead, policyRepoWrite, policySessionWrite:
	default:
		panic(fmt.Sprintf("hub: route %s %s declares unknown route policy %q", method, pattern, policy))
	}
	handler := h
	if policy == policySessionWrite {
		handler = s.guardSessionWrite(h)
	}
	pub.HandleFunc(method+" "+pattern, handler)
	s.routesMu.Lock()
	defer s.routesMu.Unlock()
	if s.declaredRoutes == nil {
		s.declaredRoutes = map[string]routePolicy{}
	}
	s.declaredRoutes[method+" "+pattern] = policy
}

// publicHandler returns the browser-facing control plane + live session proxy
// + decoupled SPA, wrapped in the Host/Origin guard.
//
// Every /api route is registered through s.registerRoute with its declared
// authz policy (issue #604); see registerRoute for the exempt surfaces
// (session proxy, static UI).
func (s *Server) publicHandler() http.Handler {
	pub := http.NewServeMux()
	s.registerRoute(pub, "GET", "/api/me", policyPublic, s.handleMe)
	s.registerRoute(pub, "GET", "/api/models", policyPublic, s.handleModels)
	// Repo listing filters to repos the caller may read (repos.go).
	s.registerRoute(pub, "GET", "/api/repos", policyRepoRead, s.handleRepos)
	// Hub SSE stream: repo-carrying events are filtered per subscriber
	// (filterEventsForUser); repo-less events pass through.
	s.registerRoute(pub, "GET", "/api/hub/events", policyRepoRead, s.handleHubEvents)
	s.registerRoute(pub, "GET", "/api/sessions", policyRepoRead, s.handleListSessions)
	s.registerRoute(pub, "GET", "/api/board", policyRepoRead, s.handleBoard)
	s.registerRoute(pub, "POST", "/api/board/issues", policyRepoWrite, s.handleBoardCreateIssue)
	s.registerRoute(pub, "POST", "/api/board/solve", policyRepoWrite, s.handleBoardSolve)
	s.registerRoute(pub, "POST", "/api/board/fix", policyRepoWrite, s.handleBoardFix)
	s.registerRoute(pub, "GET", "/api/board/pr-diff", policyRepoRead, s.handleBoardPRDiff)
	s.registerRoute(pub, "POST", "/api/board/pr/review", policyRepoWrite, s.handleBoardPRReview)
	s.registerRoute(pub, "POST", "/api/board/pr/automerge", policyRepoWrite, s.handleBoardPRAutomerge)
	s.registerRoute(pub, "POST", "/api/board/pr/merge", policyRepoWrite, s.handleBoardPRMerge)
	s.registerRoute(pub, "POST", "/api/board/releases", policyRepoWrite, s.handleBoardCreateRelease)
	s.registerRoute(pub, "POST", "/api/board/tags", policyRepoWrite, s.handleBoardCreateTag)
	// Workflow-target detection is a repo-scoped read; repo scope is enforced
	// by the fail-closed user-token GitHub call inside the handler.
	s.registerRoute(pub, "GET", "/api/board/workflow-dispatch-target", policyRepoRead, s.handleBoardWorkflowDispatchTarget)
	s.registerRoute(pub, "POST", "/api/board/workflow-dispatches", policyRepoWrite, s.handleBoardWorkflowDispatch)
	// Task resolution (issue #748): browser-facing Task rows by task_id /
	// (repo, issue-PR number); same repo-scope read gate as /api/board.
	s.registerRoute(pub, "GET", "/api/tasks/resolve", policyRepoRead, s.handleResolveTasks)
	// JobStore execution history (issue #796, Phase 2.2): per-task and
	// repo-scoped reads over the hub-owned execution ledger; pure JobStore
	// reads (no GitHub REST), repo-scope read gates inside the handlers.
	s.registerRoute(pub, "GET", "/api/tasks/{id}/jobs", policyRepoRead, s.handleListTaskJobs)
	s.registerRoute(pub, "GET", "/api/jobs", policyRepoRead, s.handleListJobs)
	// Create requires PermWrite+ on the target repo (repo-less creates are
	// allowed; the caller becomes the session's Author).
	s.registerRoute(pub, "POST", "/api/sessions", policyRepoWrite, s.handleCreateSession)
	s.registerRoute(pub, "GET", "/api/sessions/{id}", policyRepoRead, s.handleGetSession)
	s.registerRoute(pub, "GET", "/api/sessions/{id}/transcript", policyRepoRead, s.handleGetTranscript)
	// Task-aware planner surface (issue #699): the Submit modal reads the
	// session's TaskStore tasks (same read auth as the transcript) and
	// submits/edits them under the session-write gate.
	s.registerRoute(pub, "GET", "/api/sessions/{id}/tasks", policyRepoRead, s.handleGetSessionTasks)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/tasks/submit", policySessionWrite, s.handleBatchSubmitSessionTasks)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/tasks/{task_id}", policySessionWrite, s.handleUpdateSessionTask)
	s.registerRoute(pub, "GET", "/api/sessions/{id}/metrics", policyRepoRead, s.handleGetMetrics)
	s.registerRoute(pub, "GET", "/api/sessions/{id}/patch", policyRepoRead, s.handleGetPatch)
	// Session action endpoints ride the repo-scope write gate (issue #583):
	// PermWrite+ on the session's repo (repo-less: author/admin) or 403.
	s.registerRoute(pub, "POST", "/api/sessions/{id}/rejoin", policySessionWrite, s.handleRejoinSession)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/pause", policySessionWrite, s.handlePauseSession)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/close", policySessionWrite, s.handleCloseSession)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/cancel", policySessionWrite, s.handleCancelSession)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/fork", policySessionWrite, s.handleForkSession)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/settings", policySessionWrite, s.handleUpdateSettings)
	s.registerRoute(pub, "POST", "/api/sessions/{id}/archive", policySessionWrite, s.handleSetArchived(true))
	s.registerRoute(pub, "POST", "/api/sessions/{id}/unarchive", policySessionWrite, s.handleSetArchived(false))

	// EgressGrant escalation surface (issue #363): the cluster-wide listing
	// is admin-gated; approve/deny decisions keep their per-grant repo write
	// gate (admin-only fallback when the grant maps to no session repo).
	s.registerRoute(pub, "GET", "/api/egress-grants", policyAdmin, s.handleListEgressGrants)
	s.registerRoute(pub, "POST", "/api/egress-grants/{ns}/{name}/approve", policyRepoWrite, s.handleEgressGrantDecision("approve"))
	s.registerRoute(pub, "POST", "/api/egress-grants/{ns}/{name}/deny", policyRepoWrite, s.handleEgressGrantDecision("deny"))

	// Kubernetes event surface (issue #426): read-only per-namespace
	// core/v1 events explaining slow/failed sandbox provisioning (admin-gated).
	s.registerRoute(pub, "GET", "/api/k8s-events", policyAdmin, s.handleListK8sEvents)

	// Hub user-registry admin API (issue #871, Phase 2 PR 2.1): runtime
	// collaborator management, strictly gated on the context UserRole being
	// admin (see requireUserAdmin); Helm auth flags remain bootstrap seeds.
	s.registerRoute(pub, "GET", "/api/admin/users", policyUserAdmin, s.handleAdminListUsers)
	s.registerRoute(pub, "POST", "/api/admin/users", policyUserAdmin, s.handleAdminCreateUser)
	s.registerRoute(pub, "PATCH", "/api/admin/users/{id}", policyUserAdmin, s.handleAdminUpdateUser)
	s.registerRoute(pub, "DELETE", "/api/admin/users/{id}", policyUserAdmin, s.handleAdminDeleteUser)
	// Hub settings API (issue #872, Phase 3 PR 3.1): the cost-estimation
	// rate table. Reads are any authenticated caller; writes are strictly
	// admin (requireUserAdmin, the Phase 2 gate).
	s.registerRoute(pub, "GET", "/api/settings/cost-rates", policyPublic, s.handleGetCostRates)
	s.registerRoute(pub, "PUT", "/api/settings/cost-rates", policyUserAdmin, s.handlePutCostRates)

	// Deployment record surface (issue #496): read-only post-release
	// deployment records posted by CI via POST /internal/deployments;
	// listing filters to repos the caller may read.
	s.registerRoute(pub, "GET", "/api/deployments", policyRepoRead, s.handleListDeployments)

	// Live session proxy to active pi-sessiond (method-dependent gate inside
	// handleSessionProxy; exempt from registerRoute, see its doc comment).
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

	ctx := r.Context()
	running := s.runningSet(ctx, metas)
	user := ActorFromContext(ctx)
	list := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		// Per-session viewer projection (issues #583/#603): running flag,
		// status normalization, repo-scope visibility and IssueRef redaction.
		// Sessions the user may not read drop off the list.
		meta, visible := s.projectSessionForViewer(ctx, user, metas[i], running[metas[i].SessionID])
		if !visible {
			continue
		}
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

// projectSessionForViewer returns the per-viewer projection of a copy of
// meta for REST session reads (issue #603), composing, in order:
//
//  1. running flag: running (sourced from the spawner or runningSet by the
//     caller, which has it in scope) is recorded on the projected copy.
//  2. status normalization: normalizeSessionStatus — the active->paused
//     downgrade for non-running interactive sessions, then the stale-ARC
//     rule from normalizeAutomatedStatus.
//  3. repo-scope visibility: sessionVisibleTo (issue #583).
//  4. cross-repo IssueRef redaction: redactIssueRefs.
//
// The bool return is the visibility verdict: handleGetSession and
// handleGetTranscript use it to answer the existence-hiding 404
// (hideUnreadableSession). The projection mutates a copy and never the
// caller's meta, so JSON output shape stays exactly sessions.Metadata.
//
// Per surface: the list, get-session, get-transcript and board pipelines
// (normalizeSessions, via normalizeSessionStatus) apply all steps. The SSE
// path deliberately diverges: broadcastSessionUpdate emits with
// normalizeAutomatedStatus only, and redactEventForUser applies
// normalizeAutomatedStatus + redaction without the active->paused downgrade
// or a visibility drop (event visibility is eventVisibleTo's job); applying
// the downgrade to SSE payloads is follow-up work, not this issue.
func (s *Server) projectSessionForViewer(ctx context.Context, user string, meta sessions.Metadata, running bool) (sessions.Metadata, bool) {
	out := meta
	out.Running = running
	normalizeSessionStatus(&out)
	return out, s.projectSessionRead(ctx, user, &out)
}

// normalizeSessions applies the shared status normalization (normalizeSessionStatus)
// used by every session-view surface and returns a fresh, updated-desc-sorted
// slice. Repo-scope visibility is applied separately by the board pipeline
// (visibleSessionMetas); this helper is viewer-agnostic.
func (s *Server) normalizeSessions(ctx context.Context, metas []sessions.Metadata) []sessions.Metadata {
	running := s.runningSet(ctx, metas)
	list := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		meta := metas[i]
		meta.Running = running[meta.SessionID]
		normalizeSessionStatus(&meta)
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
	// Repo-scope read filter (issue #583): sessions the user may not read
	// drop off the board (and their unreadable cross-repo refs go with them).
	user := ActorFromContext(ctx)
	normalized = s.visibleSessionMetas(ctx, user, normalized)
	// Optional query parameters (issue #710), processed strictly after the
	// fail-closed repo-scope filter above so pagination/narrowing can never
	// leak unreadable cards. Invalid values degrade to "unset".
	query := parseBoardQuery(r)
	// Authoritative repos list (issue #750): computed from the full
	// authorized set strictly BEFORE the query-param narrowing below, so the
	// UI's repo dropdowns stay complete on any filtered/paginated page and
	// never surface a repo the viewer cannot read. The repo= filter narrows
	// the metas before card construction, so capture the visible metas'
	// repos here and union them with the built cards' repos (cross-repo
	// issue refs can anchor a card on a repo no visible session's home repo
	// names).
	repos := visibleSessionRepos(normalized)
	if query.repo != "" {
		normalized = filterSessionMetasByRepo(normalized, query.repo)
	}
	// Two board read paths (issue #520): the poller-backed RAM mirror
	// (--role=all/ingestor, today's behavior) or the stateless, store-backed
	// reader (--role=web: cards are built from shared BoardCacheStore
	// snapshots with short-TTL coalesced loads, never a persistent mirror).
	githubConfigured := s.taskWatcher != nil
	var cards []BoardCard
	var latestTags map[string]string
	var tags map[string][]BoardRelease
	// Rate-limit exposure (issue #722): repoRateLimits is only populated on
	// the store-backed read path (per-repo repos.rate_limited_until rows);
	// the poller's deadline is global and has no repo attribution.
	var repoRateLimits map[string]time.Time
	var rateLimitedUntil time.Time
	switch {
	case s.taskWatcher != nil:
		cards = s.taskWatcher.BoardCards(normalized)
		latestTags = s.taskWatcher.LatestTags()
		tags = s.taskWatcher.TagsByRepo()
		rateLimitedUntil = s.taskWatcher.RateLimitedUntil()
	case s.boardReader != nil:
		if view, rerr := s.boardReader.View(ctx); rerr != nil {
			// Fail-open: a transient store error must not 500 the board; serve
			// local-only cards and report github_configured=false for this
			// request (the next request retries the load).
			log.Printf("board: store-backed read failed (%v); serving local-only cards", rerr)
		} else {
			githubConfigured = true
			cards = view.BoardCards(normalized)
			latestTags = view.LatestTags()
			tags = view.TagsByRepo()
			repoRateLimits = s.visibleRepoTimeMap(ctx, user, view.RepoRateLimits())
			rateLimitedUntil = maxRepoRateLimits(repoRateLimits, "")
		}
	}
	if !githubConfigured {
		cards = boardViewFromCards(buildCards(normalized, nil))
	}
	cards = s.visibleBoardCards(ctx, user, cards)
	repos = mergeBoardRepos(repos, visibleBoardRepos(cards))
	latestTags = s.visibleRepoStringMap(ctx, user, latestTags)
	tags = s.visibleBoardTags(ctx, user, tags)
	deployments := s.visibleBoardDeployments(ctx, user, s.boardDeployments(ctx))
	if query.repo != "" {
		// repo= narrows the cards and every repo-keyed payload to one repo
		// (invalid values were already normalized to "unset" in parseBoardQuery).
		cards = filterBoardCardsByRepo(cards, query.repo)
		latestTags = filterRepoStringMap(latestTags, query.repo)
		tags = filterRepoKeyedMap(tags, query.repo)
		deployments = filterRepoKeyedMap(deployments, query.repo)
		if repoRateLimits != nil {
			// The store-backed rate-limit deadline narrows per repo too
			// (issue #722); the poller's global deadline carries no repo
			// attribution and stays as-is.
			rateLimitedUntil = maxRepoRateLimits(repoRateLimits, query.repo)
		}
	}
	// state= partitions the cards into the UI's coarse open/closed buckets;
	// include_archived=false drops the archived-only cards (the UI's
	// default-view pre-filter, issue #714) before pagination so totals and
	// has_more stay consistent with the returned set;
	// limit=/offset= paginate the filtered slice and report total_cards /
	// has_more so SSE-triggered refetches can render one page at a time.
	cards = filterBoardCardsByState(cards, query.state)
	if !query.includeArchived {
		cards = filterBoardCardsHideArchivedOnly(cards)
	}
	page, totalCards, hasMore := paginateBoardCards(cards, query)
	var rateLimitedUntilStr string
	if !rateLimitedUntil.IsZero() {
		rateLimitedUntilStr = rateLimitedUntil.UTC().Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, boardResponse{
		GeneratedAt:      time.Now().UTC().Format(time.RFC3339),
		GitHubConfigured: githubConfigured,
		Cards:            page,
		Repos:            repos,
		TotalCards:       totalCards,
		HasMore:          hasMore,
		LatestTags:       latestTags,
		Tags:             tags,
		Deployments:      deployments,
		RateLimitedUntil: rateLimitedUntilStr,
	})
}

// SetTaskWatcher attaches the board poller. Safe to call with nil.
func (s *Server) SetTaskWatcher(w *TaskWatcher) {
	s.taskWatcher = w
}

// LatestTag returns the newest known tag for repo — the same semver-aware
// value the board reports — reporting ok=false when the tag watcher is
// absent (role=web/ingestor) or the repo's latest tag is unknown. The Slack
// /audit seam (issue #578) uses it to name the audit scope and falls back
// to HEAD-scope naming when ok is false.
func (s *Server) LatestTag(repo string) (string, bool) {
	if s.taskWatcher == nil {
		return "", false
	}
	tag, ok := s.taskWatcher.LatestTags()[repo]
	return strings.TrimSpace(tag), ok && strings.TrimSpace(tag) != ""
}

// SessionRepo resolves the repository a session targets ("" / false for an
// unknown session or a zero-repo session). The Slack listener's repo-scope
// enforcement (issue #584) checks planner-thread reply forwarding against
// the mapped session's repo.
func (s *Server) SessionRepo(ctx context.Context, id string) (string, bool) {
	meta, err := s.loadMetadata(ctx, id)
	if err != nil || meta == nil {
		return "", false
	}
	return strings.TrimSpace(meta.Repo), strings.TrimSpace(meta.Repo) != ""
}

// AuditReleaseTarget is the audit-release seam (issue #684): it resolves
// the repo of a session that qualifies as an in-thread release target —
// a pre-release audit session (name prefix auditSessionNamePrefix) whose
// ingested verdict is READY — and returns ("", false) for every other
// session, so the Slack listener enforces the audit+READY gate in one
// call (mirroring SessionRepo, which carries no verdict check).
func (s *Server) AuditReleaseTarget(ctx context.Context, id string) (string, bool) {
	meta, err := s.loadMetadata(ctx, id)
	if err != nil || meta == nil {
		return "", false
	}
	if !isAuditSessionMeta(meta) {
		return "", false
	}
	if meta.Verdict != "READY" {
		return "", false
	}
	// Fail closed on the repo shape (issue #684 review): meta.Repo comes from
	// unvalidated session-creation input, and this seam's repo flows into the
	// outbound GitHub API URL and the release ledger's repo|tag key. With
	// repo-scope enforcement off no other gate checks the format, so mirror
	// the board handlers' guard here.
	repo := strings.TrimSpace(meta.Repo)
	if !validBoardRepo(repo) {
		return "", false
	}
	return repo, true
}

// SetGitHubWebhookHandler attaches the webhook event hook (the seam a board
// push-path consumer uses to receive verified GitHub webhook events).
// Safe to call with nil.
func (s *Server) SetGitHubWebhookHandler(h GitHubWebhookHandler) {
	s.githubWebhookHandler = h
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
	s.publishEvent(events.Event{Type: "board_updated", Payload: json.RawMessage(b)})
}

// publishEvent publishes to the hub event log with a bounded background
// context (broadcasters run outside request scopes; Publish itself is
// non-blocking).
func (s *Server) publishEvent(ev events.Event) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := s.eventLog.Publish(ctx, ev); err != nil {
		log.Printf("hub events: publish %s: %v", ev.Type, err)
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

// defaultProvisionTimeout bounds the request-detached spawn of a newly
// created session. It covers slow cold-start provisioning (~40s image pulls
// after a release or node scale-up) while ensuring a wedged spawn cannot run
// forever; the spawner's own ctx handling (LocalSpawner waitHealthy, PodSpawner
// pod readiness) bounds the actual wait inside this budget.
const defaultProvisionTimeout = 5 * time.Minute

// internalDispatchTrustedKey marks a request context as having entered via
// the authenticated internal dispatch route (POST /internal/sessions, or the
// in-process DispatchClient equivalent): handleCreateSession honors the
// create body's origin marker only under this key, so the public /api/
// sessions route cannot accept a client-supplied origin.
type internalDispatchTrustedKey struct{}

// withInternalDispatchTrust marks ctx as an authenticated internal dispatch
// call.
func withInternalDispatchTrust(ctx context.Context) context.Context {
	return context.WithValue(ctx, internalDispatchTrustedKey{}, true)
}

// readonlyCreateUser reports the readonly caller blocking a
// browser-facing session-creating request (issue #870), or ok=false when
// the caller may create. Shared by handleCreateSession and
// handleForkSession so the "readonly users create no new sessions"
// invariant lives at one choke point: repo scope is orthogonal to hub
// role, so a readonly caller holding PermWrite (or forking their own
// repo-less session) must not slip through the repo-scope gate. The
// trusted internal dispatch path carries no browser identity (empty
// Role) and is exempt — slackbot enforces the role on its own dispatch
// path; an empty role (no UserStore, unknown user, "none" mode) also
// passes through unchanged.
func readonlyCreateUser(r *http.Request) (user string, blocked bool) {
	if id, ok := IdentityFromContext(r.Context()); ok && id.Role == state.UserRoleReadOnly {
		return id.User, true
	}
	return "", false
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	// Role gate (issue #870): when the configured UserStore resolves the
	// caller as readonly, session creation fails closed with 403 — closing
	// the repo-less interactive/analyst creation gap; member/admin behavior
	// is unchanged. See readonlyCreateUser for the choke-point contract.
	if user, blocked := readonlyCreateUser(r); blocked {
		log.Printf("auth: rejected %s %s (user=%q role=readonly, remote=%s)", r.Method, r.URL.Path, user, r.RemoteAddr)
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "forbidden: readonly users cannot create sessions"})
		return
	}
	if s.spawner == nil {
		// Server-level fail-closed contract (issue #520): a server built without
		// a Spawner (e.g. --role=ingestor, or a web deployment that failed to
		// wire one) cannot own a new session's lifecycle. Fail closed with 503
		// before the "starting" row is persisted, rather than nil-dereferencing
		// the provisioning path. Defense-in-depth even though role=web now ships
		// a spawner (issue #525).
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session creation is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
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
		// Origin is the create-origin marker (slackbot's /plan and /audit
		// planner creates, hub.DispatchOriginSlack). It is only echoed into
		// the planner_session_started event below; the notifier uses it to
		// skip Slack-originated sessions (it roots them itself). It is
		// honored only on the authenticated internal dispatch path (see
		// internalDispatchTrustedKey): a browser client could otherwise set
		// it on POST /api/sessions and suppress the notifier's planner root
		// for its own session.
		Origin string `json:"origin"`
		// Author is the GitHub login of the human who invoked a Slack
		// session create (issue #870: slackbot /plan and /audit resolve it
		// from the static user map or UserStore.LookupBySlack). Like Origin,
		// it is honored only on the trusted internal dispatch path; a
		// browser-supplied author is dropped.
		Author string `json:"author"`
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
	// Repo-scope write gate (issue #583): creating against a repo needs
	// PermWrite+ on it; a repo-less create is allowed (the caller becomes
	// the session's Author, which gates later repo-less writes). The
	// trusted internal dispatch path (Slack /plan, ingestor dispatch)
	// carries no per-user identity — the dispatcher enforced repo scope —
	// so it is exempt; browser requests always carry proxy-headers identity.
	trusted, _ := r.Context().Value(internalDispatchTrustedKey{}).(bool)
	if !trusted {
		if !s.requireRepoWrite(w, r, req.Repo) {
			return
		}
	}
	// Author attribution (issue #870): browser creates stamp the proxy-
	// headers principal; the trusted internal dispatch path may carry the
	// invoking Slack member's resolved GitHub login (slackbot resolves it
	// from the static user map or UserStore.LookupBySlack). Like Origin,
	// req.Author is honored only under the dispatch trust marker: a
	// browser-supplied author on POST /api/sessions is dropped.
	author := ActorFromContext(r.Context())
	if trusted {
		if a := strings.TrimSpace(req.Author); a != "" {
			author = a
		}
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
		Status:                 sessions.StatusStarting,
		Repo:                   req.Repo,
		Branch:                 req.Branch,
		Toolchain:              req.Toolchain,
		Size:                   req.Size,
		WakePolicy:             wakePolicy,
		MaxWakeupsPerHumanTurn: sessions.DefaultMaxWakeupsPerHumanTurn,
		ModelConfig:            map[string]any{"provider": req.Provider, "modelId": req.Model},
		Author:                 author,
		StartedAt:              now,
		UpdatedAt:              now,
		Running:                false,
		// Issue #923: first pod of a fresh session is generation 1; the same
		// value rides the spawn spec into the sandbox env so daemon flushes
		// can be matched against the live generation.
		PodGeneration: InitialPodGeneration,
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
	// Issue #683: planner sandboxes get the derived per-session read-only
	// MCP bearer (signing-key mode only; empty in legacy mode) for the
	// session-hub MCP tools on /mcp.
	var mcpTok string
	if req.Kind == sessions.KindPlanner {
		mcpTok = s.issuePlannerMCPToken(id, req.Repo)
	}
	spec := SpawnSpec{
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
		McpToken:      mcpTok,
		ThinkingLevel: req.ThinkingLevel,
		PodGeneration: meta.PodGeneration,
	}
	// Provision in the background with a detached context: the create request
	// answers 201 immediately, and a slow cold pull (or a client hanging up /
	// gateway timeout) cannot cancel a half-started sandbox. The outcome is
	// observed via session_updated and GET /api/sessions/{id}.
	s.provisions.Add(1)
	go func() {
		defer s.provisions.Done()
		s.provisionSession(spec)
	}()

	s.broadcastSessionUpdate(meta)

	// Honor the origin marker only from the trusted internal dispatch path
	// (issue #586 review): the public /api/sessions route drops it so a
	// browser client cannot self-suppress the notifier's planner root.
	origin := ""
	if trusted, _ := r.Context().Value(internalDispatchTrustedKey{}).(bool); trusted {
		origin = strings.TrimSpace(req.Origin)
	}
	if req.Kind == sessions.KindPlanner {
		// planner_session_started (issues #586/#589): the Slack notifier
		// auto-roots UI-created planner sessions (a pre-release audit name
		// gets the /audit-shaped root). Slack-originated sessions (/plan,
		// /audit) emit this too and carry the request's explicit origin
		// marker: their slackbot thread record is written strictly AFTER
		// this event is published, so the notifier skips on the marker
		// deterministically rather than racing the mapping's presence. The
		// marker is only threaded from the trusted internal dispatch path;
		// anything else (including a browser-supplied "slack") becomes "".
		// Best-effort: a publish failure logs inside publishEvent and never
		// fails the create.
		if b, err := json.Marshal(map[string]any{
			"type":         "planner_session_started",
			"session_id":   meta.SessionID,
			"session_name": meta.SessionName,
			"session_kind": string(meta.SessionKind),
			"repo":         meta.Repo,
			"author":       meta.Author,
			"origin":       origin,
		}); err == nil {
			s.publishEvent(events.Event{
				Type:      "planner_session_started",
				Repo:      meta.Repo,
				SessionID: meta.SessionID,
				Payload:   b,
			})
		}
	}
	writeJSON(w, http.StatusCreated, meta)
}

// WaitProvisions blocks until every background provisioning goroutine
// started by a create request has finished, including the guarded settle
// write that follows Spawner.Spawn. Provisioning is intentionally detached
// (issue #348), so production code never calls this; tests use it to drain
// before t.TempDir cleanup so the detached store write cannot race
// directory removal.
func (s *Server) WaitProvisions() {
	s.provisions.Wait()
}

// provisionSession runs the spawn for a freshly created session outside the
// request scope (issue #348) and flips the guarded starting → active/paused
// transition once the spawner settles. A user close/pause that lands during
// provisioning wins: the transition only applies while the persisted status
// is still StatusStarting. A daemon flush that re-asserts "active" while the
// sandbox is live (issue #355) is treated as already settled, never as a
// user exit whose sandbox must be stopped.
func (s *Server) provisionSession(spec SpawnSpec) {
	id := spec.SessionID
	ctx, cancel := context.WithTimeout(context.Background(), s.provisionTimeout)
	// Defensive (issue #520): handleCreateSession answers 503 when no
	// spawner is configured, so this bare goroutine must never
	// nil-dereference the interface — an unrecovered panic here would kill
	// the whole process. A missing spawner settles as a failed spawn.
	var err error
	if s.spawner != nil {
		_, err = s.spawner.Spawn(ctx, spec)
	} else {
		log.Printf("hub provision %s: no spawner on this replica; settling as paused", id)
		err = errors.New("spawner unavailable on this replica")
	}
	cancel()

	// Issue #913: pod resource requests for reservation-based costing. Nil
	// when the spawner does not implement PodRequestsProvider (LocalSpawner).
	pr := s.podRequestsFor(spec)

	// The guarded update runs on a context that outlives the spawn: in the
	// wedged-spawn case this timeout exists for, the deadline has already
	// fired and cancelled ctx, and a ctx-aware store path (e.g.
	// PostgresStateStore opens its transaction with the ctx) would fail the
	// update, stranding the session at "starting" with only a log line.
	updated, uerr := s.state.Update(context.WithoutCancel(ctx), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			// Deleted during provisioning: nothing to settle.
			return nil, nil
		}
		if existing.Status != sessions.StatusStarting {
			// The daemon's periodic uploader unconditionally re-asserts
			// "active" (pkg/sessions/uploader.go); a flush ingested between
			// the spawn and this update can flip the persisted status even
			// though the settle has not run (issue #355). With the spawner
			// reporting a live sandbox, treat that flip as already settled —
			// the broadcast below finalizes it — instead of a user exit whose
			// sandbox must be stopped.
			if err == nil && existing.Status == sessions.StatusActive && s.spawner != nil && s.spawner.Running(id) {
				// Issue #913: the pod is live — open the active interval and
				// stamp pod requests if the settle has not run yet.
				if existing.ResumedAt == "" {
					existing.ResumedAt = time.Now().UTC().Format(time.RFC3339)
				}
				if pr != nil {
					existing.PodRequests = pr
				}
				existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
				return existing, nil
			}
			// Closed/paused (or otherwise exited) during provisioning: leave it alone.
			return nil, nil
		}
		if err != nil {
			existing.Status = sessions.StatusPaused
			existing.Error = err.Error()
		} else {
			existing.Status = sessions.StatusActive
			// Issue #913: the pod is now running — open the active pod
			// interval (settled on the pause/close transitions) and stamp the
			// pod's total resource requests.
			existing.ResumedAt = time.Now().UTC().Format(time.RFC3339)
		}
		if pr != nil {
			existing.PodRequests = pr
		}
		existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		return existing, nil
	})
	if uerr != nil {
		log.Printf("hub provision %s: state update: %v", id, uerr)
		return
	}
	if updated == nil {
		// Session left starting via user close/pause or deletion while the
		// spawn was in flight; a successfully started sandbox must not leak a
		// pod or process for a session nobody will attach to (a closed
		// session whose spawn completed after the close still has its
		// sandbox stopped here). A healthy sandbox whose status was flipped
		// by a daemon flush never reaches this Stop: the already-settled
		// branch above handles active + running (issue #355), and
		// mergeHubMetadata keeps "starting" durable across flushes. Stop is
		// a no-op when the sandbox already exited.
		if err == nil && s.spawner != nil {
			_ = s.spawner.Stop(context.WithoutCancel(ctx), id)
		}
		return
	}
	updated.Running = s.spawner != nil && s.spawner.Running(id)
	s.broadcastSessionUpdate(updated)
}

// ReconcileStartingSessions re-settles sessions persisted with status
// "starting" while the hub was down (issue #348): a hub restart/crash between
// the 201 and the guarded starting → active/paused transition would otherwise
// strand the session at "starting" forever, since the detached provisioning
// goroutine did not survive and no read path downgrades starting. Called once
// at startup: each starting session is flipped to active when the spawner
// still reports a live sandbox (e.g. a k8s pod that survived the hub restart),
// otherwise settled as paused with Error set. Fail-open on store errors.
//
// minAge guards the role-split restart race (issue #525): when > 0, starting
// sessions whose UpdatedAt is newer than minAge are skipped — a restarting
// web replica must not settle a session a peer replica may still be actively
// provisioning (the detached spawn goroutine lives in the peer). 0 settles
// every starting session (the single-process role=all behavior).
func (s *Server) ReconcileStartingSessions(minAge time.Duration) {
	ctx := context.Background()
	metas := s.listSessionMetas(ctx)
	settled := 0
	for i := range metas {
		if metas[i].Status != sessions.StatusStarting {
			continue
		}
		if minAge > 0 && metas[i].UpdatedAt != "" {
			if ts, terr := time.Parse(time.RFC3339, metas[i].UpdatedAt); terr == nil && time.Since(ts) < minAge {
				continue
			}
		}
		id := metas[i].SessionID
		updated, err := s.state.Update(context.WithoutCancel(ctx), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil || existing.Status != sessions.StatusStarting {
				return nil, nil
			}
			if s.spawner != nil && s.spawner.Running(existing.SessionID) {
				existing.Status = sessions.StatusActive
				// Issue #913: the pod survived the restart and is running —
				// open the active interval at the session's start (the pod
				// has been up since creation; nothing recorded a ResumedAt).
				if existing.ResumedAt == "" {
					if existing.StartedAt != "" {
						existing.ResumedAt = existing.StartedAt
					} else {
						existing.ResumedAt = time.Now().UTC().Format(time.RFC3339)
					}
				}
				// Issue #913 review: this path leaves "starting" without
				// re-running provisionSession's settle (which owns the
				// PodRequests stamp), so stamp the requests here from the
				// stored record's spec inputs — otherwise a session recovered
				// from a hub restart mid-provision carries no reservation-cost
				// data until a later pause/rejoin cycle.
				if existing.PodRequests == nil {
					if pr := s.podRequestsFor(s.recoverySpec(existing)); pr != nil {
						existing.PodRequests = pr
					}
				}
			} else {
				existing.Status = sessions.StatusPaused
				existing.Error = "hub restarted while the session was provisioning; sandbox not running"
			}
			existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			return existing, nil
		})
		if err != nil {
			log.Printf("hub reconcile starting %s: %v", id, err)
			continue
		}
		if updated != nil {
			updated.Running = s.spawner != nil && s.spawner.Running(updated.SessionID)
			s.broadcastSessionUpdate(updated)
			settled++
		}
	}
	if settled > 0 {
		log.Printf("hub reconcile: re-settled %d starting session(s) from the previous run", settled)
	}
}

// ReconcileActiveSandboxes persists the active → paused downgrade for
// interactive sessions whose sandbox is gone (issue #525 review): only the
// replica that spawned a sandbox runs that session's exit watcher
// (Spawner.WaitExit → NotifyExit), so when that replica crashes or is rolled
// no other replica ever observes the exit. The read paths (list/detail)
// already downgrade the display copy at render time, but nothing was
// persisted and nothing was broadcast: subscribed clients never saw the
// session_updated event and the shared store drifted at "active" until the
// next daemon flush or reconcile. This sweep closes the gap symmetric to
// ReconcileStartingSessions: it resolves liveness cluster-wide via
// Spawner.RunningSet (one pod List) with a per-session Running fallback
// downgrades interactive "active" sessions with no live sandbox,
// publishes the transition and revokes this replica's session tokens
// (mirroring NotifyExit). Automated (ARC) sessions are excluded — their
// daemons are not hub-managed — as is every session on a replica with no
// Spawner.
//
// The sweep is fail-open like the read paths: when the spawner implements
// RunningSetProvider and RunningSet fails, the tick is skipped rather than
// falling back to per-session probes. Those probe the same API and read false
// on transient errors too, so during an apiserver brownout/rollout the sweep
// would otherwise persist+broadcast a mass active→paused downgrade and revoke
// tokens for perfectly live sessions. The per-session fallback remains only
// for spawners without RunningSet (LocalSpawner).
//
// minAge mirrors ReconcileStartingSessions: when > 0, sessions whose
// UpdatedAt is newer than minAge are left alone so a restarting web replica
// does not race a peer that is still provisioning (or a pod still
// materializing right after its spawn settled). 0 settles everything.
//
// needs-attention sessions are swept too (issue #913 review): a pod that
// disappears without a daemon flush (SIGKILL / eviction / node loss) leaves
// the needs-attention badge — and, worse, an open pod-running interval — in
// place, so the sweep settles that dangling interval without downgrading the
// badge.
func (s *Server) ReconcileActiveSandboxes(minAge time.Duration) {
	if s.spawner == nil {
		return
	}
	ctx := context.Background()
	metas := s.listSessionMetas(ctx)
	// Fail open: a failed cluster-wide liveness probe means "cannot tell",
	// not "sandbox is gone" (see the method doc).
	liveSet, ok := s.runningSetStrict(ctx)
	if !ok {
		log.Printf("hub reconcile active: liveness probe failed; skipping sweep (apiserver unreachable is not sandbox-gone)")
		return
	}
	// Spawners without RunningSetProvider keep the per-session fallback;
	// runningSetStrict only returns a nil set in that case.
	running := liveSet
	if running == nil {
		running = s.runningSet(ctx, metas)
	}
	downgraded := 0
	settled := 0
	for i := range metas {
		if (metas[i].Status != sessions.StatusActive && metas[i].Status != sessions.StatusNeedsAttention) || metas[i].SessionKind.IsAutomated() {
			continue
		}
		if running[metas[i].SessionID] {
			continue
		}
		if minAge > 0 && metas[i].UpdatedAt != "" {
			if ts, terr := time.Parse(time.RFC3339, metas[i].UpdatedAt); terr == nil && time.Since(ts) < minAge {
				continue
			}
		}
		id := metas[i].SessionID
		updated, err := s.state.Update(context.WithoutCancel(ctx), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil || (existing.Status != sessions.StatusActive && existing.Status != sessions.StatusNeedsAttention) || existing.SessionKind.IsAutomated() {
				return nil, nil
			}
			// Liveness is re-checked inside the guarded update: the listing above
			// is a snapshot, and pausing a sandbox that came back (or that a peer
			// just finished spawning) would take a live agent down. The per-session
			// probe is cheap because it only runs for the few candidates.
			if s.spawner.Running(existing.SessionID) {
				return nil, nil
			}
			if existing.Status == sessions.StatusNeedsAttention {
				// Issue #913 review: keep the badge but close the dangling
				// pod-running interval — the pod is gone without a daemon
				// flush, so a later pause/close/finalize settle must not
				// accrue the whole downtime gap. Skip records with nothing
				// open to settle (no churn on every sweep tick).
				if existing.ResumedAt == "" && (existing.ActiveSec > 0 || existing.StartedAt == "") {
					return nil, nil
				}
				settleActiveInterval(existing, time.Now())
				existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
				return existing, nil
			}
			existing.Status = sessions.StatusPaused
			// Issue #913: the sandbox is gone — settle the open pod-running
			// interval so the downgrade never bills paused pod time.
			settleActiveInterval(existing, time.Now())
			existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			return existing, nil
		})
		if err != nil {
			log.Printf("hub reconcile active %s: %v", id, err)
			continue
		}
		if updated == nil {
			continue
		}
		updated.Running = false
		s.broadcastSessionUpdate(updated)
		if updated.Status == sessions.StatusNeedsAttention {
			// Badge kept: publish the settled record without revoking tokens
			// (a rejoin against a fresh pod reissues what it needs).
			settled++
			continue
		}
		s.tokens.Revoke(id)
		downgraded++
	}
	if downgraded > 0 {
		log.Printf("hub reconcile: downgraded %d active session(s) whose sandbox is no longer running", downgraded)
	}
	if settled > 0 {
		log.Printf("hub reconcile: settled the dangling pod interval of %d needs-attention session(s) whose sandbox is no longer running", settled)
	}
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
	// Viewer projection (issues #583/#603): running flag, status
	// normalization, repo-scope read gate and IssueRef redaction.
	// Unreadable sessions 404 (not 403) so existence is not leaked.
	projected, visible := s.projectSessionForViewer(r.Context(), ActorFromContext(r.Context()), *meta, s.spawner != nil && s.spawner.Running(id))
	if !visible {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	writeJSON(w, http.StatusOK, projected)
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
	// Viewer projection (issues #583/#603), same existence-hiding 404 rule
	// as handleGetSession: running flag, status normalization, repo-scope
	// read gate and IssueRef redaction.
	projected, visible := s.projectSessionForViewer(r.Context(), ActorFromContext(r.Context()), *meta, s.spawner != nil && s.spawner.Running(id))
	if !visible {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	msgs, err := sessions.ReadTranscript(r.Context(), s.store, id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sessionId": id,
		"status":    projected.Status,
		"metadata":  projected,
		"messages":  msgs,
	})
}

func (s *Server) handleGetPatch(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.enforceAuthz {
		// Repo-scope read gate (issue #583): resolve the owning session
		// before serving its patch; an unknown or unreadable session 404s.
		meta, merr := s.loadMetadata(r.Context(), id)
		if merr != nil || meta == nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		if !s.hideUnreadableSession(w, r, meta) {
			return
		}
	}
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
	s.rejoinDaemonSession(w, r)
}

// rejoinDaemonSession is the rejoin core shared by the public
// /api/sessions/{id}/rejoin handler and the internal dispatch surface
// (issue #631): same guards (closed/automated 409, starting 409, no-spawner
// 503, pause-teardown 503), same rejoinSession spawn + active transition +
// broadcast.
func (s *Server) rejoinDaemonSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		// In-process dispatch path: ServeMux never populated the path value
		// (there is no mux hop), so recover the session id from the URL.
		id = dispatchPathID(r.URL.Path)
	}
	if id == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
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
	if meta.Status == sessions.StatusStarting {
		// The blocking rejoin path must not double-spawn a session whose
		// detached create-spawn is still in flight (issue #348).
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "session is still provisioning; wait for it to become active or paused"})
		return
	}
	if s.spawner == nil {
		// --role=web (issue #520): fail closed instead of nil-dereferencing.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session rejoin is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	// No pre-lock spawner.Running shortcut here (PR #635 review): the
	// live-pod fast path must run under the per-session rejoin lock inside
	// rejoinSession, where a paused row with a still-up (shutting-down) pod
	// is handled instead of blindly reporting active and skipping the
	// guarded persistence.
	rejoined, err := s.rejoinSession(r.Context(), meta)
	if err != nil {
		var re *rejoinError
		if errors.As(err, &re) {
			writeJSON(w, re.status, map[string]any{"success": false, "error": re.msg})
			return
		}
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rejoined)
}

// rejoinError is a rejoin eligibility failure detected inside the locked
// rejoin critical section (metadata changed after the handler's initial
// snapshot): it carries the HTTP status the handler should surface instead
// of the generic 502 used for Spawn/IO failures.
type rejoinError struct {
	status int
	msg    string
}

func (e *rejoinError) Error() string { return e.msg }

// lockRejoin acquires the per-session rejoin mutex for id and returns its
// release func. Concurrent rejoins of the same session (public API, internal
// dispatch, Slack auto-resume, wake delivery) queue on it so the loser
// re-evaluates spawner.Running after the winner's Spawn has completed
// instead of racing it into a double-spawn.
func (s *Server) lockRejoin(id string) func() {
	s.rejoinMu.Lock()
	mu, ok := s.rejoinLocks[id]
	if !ok {
		mu = &sync.Mutex{}
		s.rejoinLocks[id] = mu
	}
	s.rejoinMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

func (s *Server) rejoinSession(ctx context.Context, meta *sessions.Metadata) (*sessions.Metadata, error) {
	id := meta.SessionID
	// Serialize per session (PR #635 review): the Running check below is
	// only meaningful under this lock — two callers could otherwise both
	// see "not running" and both reach Spawn.
	unlock := s.lockRejoin(id)
	defer unlock()
	// Re-validate under the lock (PR #635 review): callers load their
	// metadata snapshot before their own guards run, so a close or another
	// metadata write may have committed since. Reload the row and re-check
	// eligibility so this critical section can't spawn for a session that
	// closed (or became automated/starting) in the interim.
	fresh, err := s.loadMetadata(ctx, id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, &rejoinError{status: http.StatusNotFound, msg: "session not found"}
		}
		return nil, err
	}
	meta = fresh
	switch {
	case meta.Status == sessions.StatusClosed:
		return nil, &rejoinError{status: http.StatusConflict, msg: "cannot rejoin closed session; fork it instead"}
	case meta.SessionKind.IsAutomated():
		return nil, &rejoinError{status: http.StatusConflict, msg: "cannot rejoin automated CI session; fork it instead"}
	case meta.Status == sessions.StatusStarting:
		return nil, &rejoinError{status: http.StatusConflict, msg: "session is still provisioning; wait for it to become active or paused"}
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
	// The spawn spec is built up-front (credentials attached just before
	// Spawn below) so the live-pod fast path can also resolve the pod's
	// resource requests for the PodRequests stamp (issue #913).
	spec := SpawnSpec{
		SessionID:     id,
		SessionName:   meta.SessionName,
		SessionKind:   meta.SessionKind,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     meta.Toolchain,
		Size:          meta.Size,
		Provider:      provider,
		Model:         modelID,
		ThinkingLevel: thinkingLevel,
		// Issue #923: a respawn (below) bumps the pod generation; the live-pod
		// fast path keeps the stored generation (podGen=0 = no bump).
		PodGeneration: meta.PodGeneration + 1,
	}
	if s.spawner.Running(id) {
		if meta.Status != sessions.StatusPaused {
			// Live and healthy (active, or needs-attention with a live
			// pod): commit the active transition through the same guarded
			// read-modify-write Update used post-Spawn instead of blindly
			// flipping the in-memory snapshot, so concurrent metadata
			// writes survive and a row closed under the lock is not
			// resurrected.
			updated, cerr := s.commitRejoinActive(context.WithoutCancel(ctx), id, s.podRequestsFor(spec), false, 0)
			if cerr != nil {
				return nil, cerr
			}
			return updated, nil
		}
		// Pause-teardown window: the daemon already uploaded status=paused
		// and called onShutdown, but the pod has not been reaped yet, so
		// Running is still true. Reporting (or persisting) active here
		// would point the UI and Slack auto-resume at a dying daemon —
		// promptDaemonSession would 409 on paused right after a "resumed"
		// reply. Give the exiting pod a brief grace window: if it exits,
		// fall through to the normal respawn below; if it is still up, fail
		// with 503 so auto-resume cleanly falls back to the resume link.
		waitCtx, cancel := context.WithTimeout(ctx, rejoinShutdownGrace)
		s.spawner.WaitExit(waitCtx, id)
		cancel()
		if s.spawner.Running(id) {
			return nil, &rejoinError{status: http.StatusServiceUnavailable, msg: "session is paused while its sandbox shuts down; try again shortly"}
		}
	}

	tok := s.tokens.Issue(id)
	var analystTok string
	if meta.SessionKind == sessions.KindAnalyst {
		analystTok = s.tokens.IssueAnalyst(id)
	}
	var mcpTok string
	if meta.SessionKind == sessions.KindPlanner {
		mcpTok = s.issuePlannerMCPToken(meta.SessionID, meta.Repo)
	}
	spec.HubURL = s.hubBaseURL
	spec.HubToken = tok
	spec.AnalystToken = analystTok
	spec.McpToken = mcpTok
	// Issue #923: only bump the pod generation when the spawn genuinely
	// created a fresh pod. Spawners that can adopt an already-running pod
	// (PodSpawner's cached-endpoint / live-pod preflight / concurrent-replacement
	// paths, reachable when Running under-reported against a healthy pod —
	// e.g. a transient Kubernetes API error) report that via
	// spawnFreshnessReporter: the adopted pod still runs its original
	// SESSION_POD_GENERATION env, so stamping N+1 here would permanently
	// classify its flushes as stale. Spawners without the capability always
	// create fresh (spawnedFresh stays true).
	spawnedFresh := true
	if rep, ok := s.spawner.(spawnFreshnessReporter); ok {
		_, created, serr := rep.SpawnFresh(ctx, spec)
		if serr != nil {
			return nil, serr
		}
		spawnedFresh = created
	} else if _, serr := s.spawner.Spawn(ctx, spec); serr != nil {
		return nil, serr
	}
	podGen := int64(0)
	if spawnedFresh {
		podGen = spec.PodGeneration
	}

	// Re-sync the in-memory token to the shared token secret: when a
	// concurrent Spawn re-created or was re-used against it, the pod may
	// have been started with that token rather than the one issued above,
	// and proxied requests must verify against what the pod presents.
	s.tokens.Reconcile(id)

	// Commit the transition with a read-modify-write Update instead of a
	// blind Save of the snapshot (PR #635 review): metadata fields committed
	// during the multi-second Spawn window (a UI settings PATCH, wake
	// bookkeeping) survive, and if the session closed mid-spawn the rejoin
	// aborts — stopping the orphaned sandbox — instead of writing
	// Status=active back over the closed row.
	updated, err := s.commitRejoinActive(context.WithoutCancel(ctx), id, s.podRequestsFor(spec), spawnedFresh, podGen)
	if err != nil {
		var re *rejoinError
		if errors.As(err, &re) {
			// The just-spawned sandbox has no live metadata row to serve
			// (deleted, or closed during the spawn window): don't leave it
			// running orphaned. Detach from the request context so a
			// canceled client request can't leave the sandbox running.
			if serr := s.spawner.Stop(context.WithoutCancel(ctx), id); serr != nil {
				log.Printf("rejoin: orphan stop after aborted spawn of %s failed: %v", id, serr)
			}
		}
		return nil, err
	}
	s.broadcastSessionUpdate(updated)
	return updated, nil
}

// rejoinShutdownGrace bounds how long a rejoin waits for a pod that is
// already shutting down (the daemon has uploaded status=paused but the pod
// has not been reaped yet) to exit before failing the rejoin instead of
// pointing callers at the dying daemon.
const rejoinShutdownGrace = 5 * time.Second

// commitRejoinActive persists the rejoin's active transition through the
// state layer's guarded read-modify-write Update (PR #635 review): fields
// committed concurrently survive, and a session closed underneath the
// rejoin aborts with 409 instead of being resurrected. Shared by the
// post-Spawn commit and the already-running fast path. pr is the
// spawner-reported pod resource requests for the rejoin's spec (issue #913),
// or nil when the spawner does not report them. freshPod marks the
// post-Spawn commit: the pod being attached to is a fresh one, so the
// interval is re-stamped unconditionally (issue #913 review) — an interval
// left open by a crashed pod (SIGKILL/eviction: no daemon flush ever
// settled it) must not bill the new pod from the pre-crash stamp.
// podGen is the new pod generation for a post-Spawn commit (issue #923),
// or 0 for the fast path / no bump: it is only adopted when newer than the
// stored generation, so a legacy row (0) gets stamped and a concurrent bump
// is never regressed.
func (s *Server) commitRejoinActive(ctx context.Context, id string, pr *sessions.PodRequests, freshPod bool, podGen int64) (*sessions.Metadata, error) {
	updatedAt := time.Now().UTC().Format(time.RFC3339)
	return s.state.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, &rejoinError{status: http.StatusNotFound, msg: "session not found"}
		}
		if existing.Status == sessions.StatusClosed {
			return nil, &rejoinError{status: http.StatusConflict, msg: "session was closed while rejoining"}
		}
		existing.Status = sessions.StatusActive
		existing.Running = true
		existing.UpdatedAt = updatedAt
		// Issue #913: open the fresh active pod interval (paused → rejoin;
		// the pause transition cleared ResumedAt) or keep an already-open
		// interval open (live-pod fast path), and re-stamp the pod's
		// resource requests. The post-Spawn commit (freshPod) always
		// re-stamps: a non-empty ResumedAt there is an interval a crashed
		// pod left dangling, not the fast path's live pod.
		if freshPod || existing.ResumedAt == "" {
			existing.ResumedAt = updatedAt
		}
		if pr != nil {
			existing.PodRequests = pr
		}
		// Issue #923: stamp the respawn's pod generation (post-Spawn commit
		// only): late flushes from the previous generation carry a lower
		// number and ingest skips their interval bookkeeping.
		if podGen > existing.PodGeneration {
			existing.PodGeneration = podGen
		}
		return existing, nil
	})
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
	// Repo-scope write gate (issue #583): retargeting a session to a non-empty
	// repo requires PermWrite+ on the target repo (in addition to
	// guardSessionWrite's check on the session's current repo/author).
	// Clearing repo (empty string) remains allowed for the current writer.
	if req.Repo != nil && !s.requireRepoWrite(w, r, *req.Repo) {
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

	// The state layer serializes load→fn→save under one lock; the guards
	// below run inside fn so they are atomic with the save.
	updated, err := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, &metaUpdateError{status: http.StatusNotFound, msg: "session not found"}
		}
		meta := existing
		stampTaskLinkage := func() {
			// Task linkage backfill (issue #730): a user linking an issue also
			// attaches the owning task when the (repo, issue) reverse lookup
			// matches; unlinking (0) clears the stamp. A genuine miss clears the
			// stamp; a transient task-store failure (ok=false) keeps the existing
			// stamp rather than clearing a good value.
			if id, ok := s.resolveTaskIDForIssue(r.Context(), strings.TrimSpace(meta.Repo), meta.IssueNumber); ok {
				meta.TaskID = id
			}
		}
		if linkageOnly {
			// Issue/repo linking is allowed on interactive and planner sessions
			// (including closed ones); analyst and automated CI sessions stay
			// rejected.
			if meta.SessionKind != "" && meta.SessionKind != sessions.KindInteractive && meta.SessionKind != sessions.KindPlanner {
				return nil, &metaUpdateError{status: http.StatusConflict, msg: "issue/repo linking is only supported on interactive or planner sessions"}
			}
			oldIssueNumber := meta.IssueNumber
			oldHomeRepo := strings.TrimSpace(meta.Repo)
			if req.IssueNumber != nil {
				meta.IssueNumber = *req.IssueNumber
			}
			if req.Repo != nil {
				if trimmed := strings.TrimSpace(*req.Repo); trimmed != meta.Repo {
					// Persist the corrected casing, but only a beyond-case edit is a
					// retarget: GitHub repo slugs are case-insensitive, so a case-only
					// edit is the same repo and must not reset PR review/wake-up state
					// (mirrors the full path below).
					retarget := !strings.EqualFold(trimmed, oldHomeRepo)
					meta.Repo = trimmed
					if retarget {
						// A retarget mirrors the PR-target change semantics of the
						// full path below: stale review/wake-up state must not carry
						// over.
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
								// Issue #913 review: this persists the
								// needs-attention → paused flip for a pod
								// that is not running — settle the open
								// interval here so the downtime gap is never
								// folded into ActiveSec by a later
								// pause/close/finalize settle.
								settleActiveInterval(meta, time.Now())
							}
						}
					}
				}
			}
			// Stamp the task linkage AFTER both fields are applied: issue numbers
			// are per-repo, so a combined {repo, issue_number} call must resolve
			// (repo, issue) against the corrected repo — stamping earlier would
			// resolve against the stale repo. A repo-only retarget with an
			// existing issue linkage also re-derives, mirroring the full path.
			// EqualFold, mirroring the archive path: GitHub repo slugs are
			// case-insensitive, so a case-only repo edit is not a retarget —
			// re-deriving through the case-sensitive task lookup would miss and
			// silently clear a valid stamp.
			repoRetargeted := req.Repo != nil && !strings.EqualFold(strings.TrimSpace(meta.Repo), oldHomeRepo)
			if req.IssueNumber != nil || (repoRetargeted && meta.IssueNumber > 0) {
				stampTaskLinkage()
			}
			// An explicit user link on a planner session also records a
			// home-repo IssueRef (issue #399): the board's refs-confirmation
			// gate zeroes a planner's bare IssueNumber once it carries any
			// IssueRefs, so without this the settings "Link Issue" button
			// would silently detach the session from the linked issue's card
			// and flow edge. Conversely, unlinking (0) drops the matching
			// home-repo ref (oldHomeRepo, oldIssueNumber) so "0 to unlink"
			// still detaches the planner from that card while preserving any
			// cross-repo or other home-repo refs. Evaluated after the repo
			// fix-up above so a combined repo+issue link records the ref
			// against the corrected repo.
			if req.IssueNumber != nil && meta.SessionKind == sessions.KindPlanner {
				if *req.IssueNumber > 0 && strings.TrimSpace(meta.Repo) != "" {
					homeRepo := strings.TrimSpace(meta.Repo)
					dup := false
					for _, ref := range meta.IssueRefs {
						if ref.Number == *req.IssueNumber && strings.EqualFold(strings.TrimSpace(ref.Repo), homeRepo) {
							dup = true
							break
						}
					}
					if !dup {
						meta.IssueRefs = append(meta.IssueRefs, sessions.IssueRef{Repo: homeRepo, Number: *req.IssueNumber})
					}
				} else if *req.IssueNumber == 0 && oldIssueNumber > 0 && oldHomeRepo != "" && len(meta.IssueRefs) > 0 {
					kept := meta.IssueRefs[:0]
					for _, ref := range meta.IssueRefs {
						if ref.Number == oldIssueNumber && strings.EqualFold(strings.TrimSpace(ref.Repo), oldHomeRepo) {
							continue
						}
						kept = append(kept, ref)
					}
					if len(kept) == 0 {
						meta.IssueRefs = nil
					} else {
						meta.IssueRefs = kept
					}
				}
			}
			meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			return meta, nil
		}
		if meta.SessionKind != "" && meta.SessionKind != sessions.KindInteractive {
			return nil, &metaUpdateError{status: http.StatusConflict, msg: "PR wake-up settings are only supported on interactive sessions"}
		}
		if meta.Status == sessions.StatusClosed {
			return nil, &metaUpdateError{status: http.StatusConflict, msg: "cannot modify closed session settings"}
		}
		prTargetChanged := false
		repoRetargeted := false
		if req.Repo != nil {
			if trimmed := strings.TrimSpace(*req.Repo); trimmed != meta.Repo {
				// Persist the corrected casing, but only a beyond-case edit is a
				// retarget: GitHub repo slugs are case-insensitive, so a case-only
				// edit is the same repo — it must not reset PR review state, nor
				// re-derive the task stamp through the case-sensitive task lookup
				// (which would miss and silently clear a valid stamp). Mirrors the
				// EqualFold guard of the archive path and the linkage-only gate.
				retarget := !strings.EqualFold(trimmed, meta.Repo)
				meta.Repo = trimmed
				prTargetChanged = retarget
				repoRetargeted = retarget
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
					// Issue #913 review: settle the open interval on the
					// persisted needs-attention → paused flip for a pod that
					// is not running (mirrors the linkage-only retarget path).
					settleActiveInterval(meta, time.Now())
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
			stampTaskLinkage()
		} else if repoRetargeted && meta.IssueNumber > 0 {
			// A repo retarget can re-home the issue linkage, so re-derive the
			// task stamp against the corrected repo (issue numbers are
			// per-repo; mirror the linkageOnly path above).
			stampTaskLinkage()
		}
		meta.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		return meta, nil
	})
	if err != nil {
		respondMetaUpdate(w, err)
		return
	}
	updated.Running = running
	s.broadcastSessionUpdate(updated)
	writeJSON(w, http.StatusOK, updated)
}

// handleSetArchived sets or clears the hub-owned archived flag on a session.
// Archived sessions are kept in the board payload and hidden from the default
// board view by the UI (and the archived filter can surface them); the flag
// never deletes or mutates stored objects and remains retrievable via the
// per-session endpoints.
func (s *Server) handleSetArchived(archived bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")

		// The running snapshot moves inside fn so the 409 guard is atomic
		// with the load/mutate/save below (the state layer holds its
		// serialization lock across all three).
		var running bool
		updated, err := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, &metaUpdateError{status: http.StatusNotFound, msg: "session not found"}
			}
			// Take the running snapshot under the state lock so the 409 guard
			// is atomic with the load/mutate/save below.
			running = s.spawner != nil && s.spawner.Running(id)
			if running {
				return nil, &metaUpdateError{status: http.StatusConflict, msg: "cannot archive a running session"}
			}
			if archived {
				existing.Archived = true
				existing.ArchivedAt = time.Now().UTC().Format(time.RFC3339)
			} else {
				existing.Archived = false
				existing.ArchivedAt = ""
			}
			existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			return existing, nil
		})
		if err != nil {
			respondMetaUpdate(w, err)
			return
		}
		updated.Running = running
		s.broadcastSessionUpdate(updated)
		writeJSON(w, http.StatusOK, updated)
	}
}

// resetHumanTurn resets the anti-ping-pong wake-up counter whenever a human
// sends a prompt, steer, or follow_up command through the browser UI.
func (s *Server) resetHumanTurn(sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	meta, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil // absent session: nothing to reset, no save
		}
		changed := false
		if existing.WakeupsSinceHumanTurn != 0 {
			existing.WakeupsSinceHumanTurn = 0
			changed = true
		}
		if existing.Status == sessions.StatusNeedsAttention {
			existing.Status = sessions.StatusActive
			existing.WakeSummary = ""
			changed = true
		}
		if !changed {
			return nil, nil
		}
		existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		return existing, nil
	})
	if err != nil || meta == nil {
		return
	}
	meta.Running = s.spawner != nil && s.spawner.Running(sessionID)
	s.broadcastSessionUpdate(meta)
}

func (s *Server) handlePauseSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		// In-process dispatch path (issue #776): ServeMux never populated
		// the path value (there is no mux hop), so recover the session id
		// from the URL, exactly like handleCloseSession.
		id = dispatchPathID(r.URL.Path)
	}
	if s.spawner == nil {
		// --role=web (issue #520): fail closed instead of nil-dereferencing.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session pause is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	if ep, ok := s.spawner.Endpoint(id); ok {
		if err := s.postDaemon(r.Context(), id, ep+"/api/pause"); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
			return
		}
		waitCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		s.spawner.WaitExit(waitCtx, id)
		cancel()
		// Issue #913: the pod stopped — settle the open pod-running
		// interval. The daemon's paused flush settles it again via ingest;
		// clearing ResumedAt here first keeps both idempotent. Only settle
		// once the sandbox is actually gone (a WaitExit timeout must not
		// close a still-running interval).
		if !s.spawner.Running(id) {
			if _, serr := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
				if existing == nil {
					return nil, nil
				}
				settleActiveInterval(existing, time.Now())
				return existing, nil
			}); serr != nil {
				log.Printf("hub pause %s: active-interval settle failed: %v", id, serr)
			}
		}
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
	if id == "" {
		// In-process dispatch path (issue #632): ServeMux never populated
		// the path value (there is no mux hop), so recover the session id
		// from the URL, exactly like promptDaemonSession.
		id = dispatchPathID(r.URL.Path)
	}
	if id == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	if s.spawner == nil {
		// --role=web (issue #520): fail closed instead of nil-dereferencing.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session close is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	if ep, ok := s.spawner.Endpoint(id); ok {
		if err := s.postDaemon(r.Context(), id, ep+"/api/close"); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
			return
		}
		waitCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		s.spawner.WaitExit(waitCtx, id)
		cancel()
		// Issue #913: the daemon-close path settled by the pod exiting —
		// close the open pod-running interval here too (only once the pod
		// is actually gone); a late daemon closed flush is idempotent
		// (ResumedAt already cleared).
		if !s.spawner.Running(id) {
			if _, serr := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
				if existing == nil {
					return nil, nil
				}
				settleActiveInterval(existing, time.Now())
				return existing, nil
			}); serr != nil {
				log.Printf("hub close %s: active-interval settle failed: %v", id, serr)
			}
		}
	} else {
		// Session is already paused/stopped: finalize directly in hub without booting a pod.
		// The state layer serializes load+mutate+save inside Update, so a late
		// active archive update racing this finalize cannot commit an active
		// write over the closed state: every competing write goes through the
		// same Update lock. The _closed write and compose stay after the
		// metadata commit, preserving the historical save-then-_closed ordering.
		meta, err := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil {
				return nil, &metaUpdateError{status: http.StatusNotFound, msg: "session not found"}
			}
			now := time.Now().UTC().Format(time.RFC3339)
			existing.Status = sessions.StatusClosed
			existing.UpdatedAt = now
			existing.EndedAt = now
			existing.EndReason = "closed"
			// Issue #913: closing settles the open pod-running interval
			// (no-op when the pod-stop already settled it).
			settleActiveInterval(existing, time.Now())
			return existing, nil
		})
		if err != nil {
			respondMetaUpdate(w, err)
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
		// Under the state lock so a concurrent daemon resume-rebase cannot be
		// observed mid-flight (see composeSessionLocked).
		_ = s.composeSessionLocked(r.Context(), id)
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

// forkOptions carries the explicit per-fork overrides; empty fields inherit
// the source session's values.
type forkOptions struct {
	Name      string
	Toolchain string
	Size      string
	Provider  string
	Model     string
}

// forkError is a forkSessionCore failure carrying the HTTP status the fork
// route surfaces; in-process callers (the wave wrap-up fork, issue #780)
// treat every failure uniformly as a logged skip.
type forkError struct {
	status int
	msg    string
}

func (e *forkError) Error() string { return e.msg }

func (s *Server) handleForkSession(w http.ResponseWriter, r *http.Request) {
	if s.spawner == nil {
		// --role=web (issue #520): a fork must spawn a sandbox; fail closed
		// instead of nil-dereferencing before anything is persisted.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session fork is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	// Role gate (issue #870): a fork spawns a brand-new sandbox-backed
	// session, so the readonly role blocks it just like POST /api/sessions
	// (readonlyCreateUser) — the session-write gate above is repo scope,
	// which is orthogonal to hub role.
	if user, blocked := readonlyCreateUser(r); blocked {
		log.Printf("auth: rejected %s %s (user=%q role=readonly, remote=%s)", r.Method, r.URL.Path, user, r.RemoteAddr)
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "forbidden: readonly users cannot create sessions"})
		return
	}
	srcID := r.PathValue("id")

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
	forked, err := s.forkSessionCore(r.Context(), srcID, forkOptions{
		Name:      req.Name,
		Toolchain: req.Toolchain,
		Size:      req.Size,
		Provider:  req.Provider,
		Model:     req.Model,
	}, ActorFromContext(r.Context()))
	if err != nil {
		var fe *forkError
		if errors.As(err, &fe) {
			writeJSON(w, fe.status, map[string]any{"success": false, "error": fe.msg})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, forked)
}

// forkSessionCore is the in-process fork core (issue #780): it copies the
// source session's transcript, workspace bundle, and rescued WIP patch into
// a fresh session and spawns it through the wired Spawner (spawner parity:
// LocalSpawner stays the k8s proxy). The fork preserves the source's
// SessionKind — a planner fork stays KindPlanner end-to-end (planner sandbox
// prompt, planner draft tools) — and inherits the source's Slack thread
// mapping so the fork's events thread onto the same root message. The fork
// also gets the derived credentials its preserved kind requires (the same
// issuance the create and rejoin paths perform): a planner fork gets the
// derived per-session MCP bearer, an analyst fork a read-only analyst token.
// Interactive sources keep the pre-#780 KindInteractive behavior.
func (s *Server) forkSessionCore(ctx context.Context, srcID string, opts forkOptions, author string) (*sessions.Metadata, error) {
	srcMeta, err := s.loadMetadata(ctx, srcID)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			return nil, &forkError{status: http.StatusNotFound, msg: "source session not found"}
		}
		return nil, fmt.Errorf("load source session: %w", err)
	}

	size := strings.ToLower(strings.TrimSpace(opts.Size))
	if !sessions.ValidSize(size) {
		return nil, &forkError{status: http.StatusBadRequest, msg: "invalid size: want small, medium, or large"}
	}

	raw, err := sessions.ReadRawJSONL(ctx, s.store, srcID)
	if err != nil {
		return nil, fmt.Errorf("read source transcript: %w", err)
	}

	name := srcMeta.SessionName
	if name != "" {
		name += " (fork)"
	}
	if n := strings.TrimSpace(opts.Name); n != "" {
		name = n
	}
	toolchain := strings.TrimSpace(opts.Toolchain)
	if toolchain == "" {
		toolchain = srcMeta.Toolchain
	}
	if size == "" {
		size = srcMeta.Size
	}
	provider, _ := srcMeta.ModelConfig["provider"].(string)
	modelID, _ := srcMeta.ModelConfig["modelId"].(string)
	if p := strings.TrimSpace(opts.Provider); p != "" {
		provider = p
	}
	if m := strings.TrimSpace(opts.Model); m != "" {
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
		return nil, &forkError{status: http.StatusBadRequest, msg: fmt.Sprintf("model %s/%s does not support reasoning; thinking_level must be off", provider, modelID)}
	}

	// Preserve the source's session kind (issue #780): a planner fork stays
	// KindPlanner end-to-end (planner sandbox prompt + planner draft tools);
	// an interactive source keeps today's KindInteractive behavior (a legacy
	// empty kind normalizes to interactive).
	kind := srcMeta.SessionKind
	if kind == "" {
		kind = sessions.KindInteractive
	}

	newID := sessions.NewID()
	now := time.Now().UTC().Format(time.RFC3339)

	var partCount int64
	if len(raw) > 0 {
		gz, err := sessions.GzipBytes(raw)
		if err != nil {
			return nil, fmt.Errorf("gzip transcript: %w", err)
		}
		if err := s.store.Put(ctx, sessions.PartKey(newID, 0), gz, sessions.PartContentType); err != nil {
			return nil, fmt.Errorf("store transcript part: %w", err)
		}
		partCount = 1
	}

	// Copy workspace.bundle if present on source.
	if bundle, err := s.store.Get(ctx, sessions.WorkspaceBundleKey(srcID)); err == nil && len(bundle) > 0 {
		_ = s.store.Put(ctx, sessions.WorkspaceBundleKey(newID), bundle, sessions.BundleContentType)
	}

	// Copy the rescued WIP patch (if any) so the fork rehydrates the source's
	// uncommitted work alongside its transcript (pi-sessiond rehydrates by
	// object key at startup, independent of the metadata flag). Do NOT stamp
	// HasWipPatch on the fork: the patch was captured for the source's run and
	// is consumed at fork startup. If the forked run later fails resumably,
	// /internal/archive re-sets the flag with the new base SHA.
	if srcMeta.HasWipPatch {
		if patch, err := s.store.Get(ctx, sessions.WipPatchKey(srcID)); err == nil && len(patch) > 0 {
			if err := s.store.Put(ctx, sessions.WipPatchKey(newID), patch, sessions.PartContentType); err != nil {
				log.Printf("fork %s: failed to copy wip patch from %s: %v", newID, srcID, err)
			}
		}
	}

	meta := &sessions.Metadata{
		SessionID:   newID,
		SessionName: name,
		SessionKind: kind,
		Status:      sessions.StatusActive,
		Repo:        srcMeta.Repo,
		Branch:      srcMeta.Branch,
		Toolchain:   toolchain,
		Size:        size,
		ForkedFrom:  srcID,
		LastOffset:  int64(len(raw)),
		PartCount:   partCount,
		ModelConfig: modelConfig,
		Author:      author,
		StartedAt:   now,
		UpdatedAt:   now,
		Running:     true,
		// Issue #923: a fork is a fresh session with its own first pod, so
		// it starts at generation 1 like a create.
		PodGeneration: InitialPodGeneration,
	}
	if err := s.saveMetadata(ctx, meta); err != nil {
		return nil, fmt.Errorf("save fork metadata: %w", err)
	}

	// Inherit the source's Slack thread mapping (issue #780): ThreadStore
	// supports N keys → one (channel, thread_ts) (the issue #593 alias keys),
	// so the fork's events — including the planner_turn_end notifier — thread
	// onto the source's original root. Degrade gracefully: an absent/expired
	// mapping (memory-store TTL, no Postgres) means the fork's first
	// notification opens a fresh root. Accepted inbound limitation: with two
	// session keys mapped to one thread, LookupByThread's single-key reply
	// forwarding is ambiguous — fine for a one-shot wrap-up fork, whose
	// thread replies may resolve to either key.
	if s.notifyThreadStore != nil {
		switch ch, ts, creator, ok, lerr := s.notifyThreadStore.Lookup(ctx, srcID); {
		case lerr != nil:
			log.Printf("fork %s: thread mapping lookup for source %s failed: %v", newID, srcID, lerr)
		case !ok:
			log.Printf("fork %s: no thread mapping for source %s; the fork's first notification opens a fresh root", newID, srcID)
		default:
			// The creator rides along (issue #786): a fork of a Slack-rooted
			// session keeps the human the fork's alerts can @-mention.
			if perr := s.notifyThreadStore.Put(ctx, newID, ch, ts, creator); perr != nil {
				log.Printf("fork %s: failed to inherit thread mapping from %s: %v", newID, srcID, perr)
			}
		}
	}

	tok := s.tokens.Issue(newID)
	// Issue the preserved kind's derived credentials, mirroring the create
	// and rejoin paths (issue #780 review): the spawners only inject
	// SESSION_HUB_MCP_URL/TOKEN when McpToken is set and the analyst URL/TOKEN
	// when AnalystToken is set, and /mcp accepts only the derived per-session
	// bearer (its SessionOwnerID gates the draft write tools). Without these
	// a fork would keep the kind but lose the tools the kind exists for.
	var analystTok string
	if kind == sessions.KindAnalyst {
		analystTok = s.tokens.IssueAnalyst(newID)
	}
	var mcpTok string
	if kind == sessions.KindPlanner {
		mcpTok = s.issuePlannerMCPToken(newID, meta.Repo)
	}
	if _, err := s.spawner.Spawn(ctx, SpawnSpec{
		SessionID:     newID,
		SessionName:   meta.SessionName,
		SessionKind:   kind,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     toolchain,
		Size:          size,
		Provider:      provider,
		Model:         modelID,
		HubURL:        s.hubBaseURL,
		HubToken:      tok,
		AnalystToken:  analystTok,
		McpToken:      mcpTok,
		ThinkingLevel: thinkingLevel,
		PodGeneration: meta.PodGeneration,
	}); err != nil {
		// Mark the fork paused through the guarded read-modify-write Update:
		// a blind Save of the creation-time meta would clobber hub-owned
		// writes committed during the Spawn window (and resurrect a record
		// closed mid-spawn).
		if _, uerr := s.state.Update(context.WithoutCancel(ctx), newID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			if existing == nil || existing.Status == sessions.StatusClosed {
				return nil, nil // record gone or closed mid-spawn: do not resurrect
			}
			existing.Status = sessions.StatusPaused
			existing.Running = false
			existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			return existing, nil
		}); uerr != nil {
			log.Printf("fork %s: failed to mark paused after spawn error: %v", newID, uerr)
		}
		return nil, &forkError{status: http.StatusBadGateway, msg: err.Error()}
	}
	// Issue #913: the fork's pod is running — open the active interval and
	// stamp the pod resource requests on the new record (best-effort: a
	// failed stamp never fails the fork). Commit through the state layer's
	// guarded read-modify-write Update (mirroring commitRejoinActive) instead
	// of a blind Save of the creation-time meta: the snapshot above is stale
	// by the time Spawn returns, and a concurrent hub-owned write committed
	// during the Spawn window (e.g. a close) must not be clobbered or a
	// closed record resurrected.
	forkSpec := SpawnSpec{
		SessionID:     newID,
		SessionName:   meta.SessionName,
		SessionKind:   kind,
		Repo:          meta.Repo,
		Branch:        meta.Branch,
		Toolchain:     toolchain,
		Size:          size,
		Provider:      provider,
		Model:         modelID,
		ThinkingLevel: thinkingLevel,
		PodGeneration: meta.PodGeneration,
	}
	stamp := time.Now().UTC().Format(time.RFC3339)
	pr := s.podRequestsFor(forkSpec)
	updated, uerr := s.state.Update(context.WithoutCancel(ctx), newID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			// Deleted mid-spawn: typed as forkError so the caller can tell a
			// terminal abort apart from a transient store failure.
			return nil, &forkError{status: http.StatusNotFound, msg: "fork session record not found"}
		}
		if existing.Status == sessions.StatusClosed {
			// The fork closed mid-spawn: keep the closed terminal state
			// (EndedAt/EndReason) instead of resurrecting it. With no live
			// row to serve, the just-spawned pod would be orphaned — the
			// caller's forkError branch stops it.
			return nil, &forkError{status: http.StatusConflict, msg: "fork session was closed during spawn"}
		}
		existing.ResumedAt = stamp
		existing.UpdatedAt = stamp
		if pr != nil {
			existing.PodRequests = pr
		}
		return existing, nil
	})
	if uerr != nil {
		var fe *forkError
		if errors.As(uerr, &fe) {
			// Terminal mid-spawn close/delete (e.g. handleCloseSession's
			// no-endpoint finalize branch): the just-spawned pod has no live
			// metadata row to serve, so don't leave it running orphaned
			// (mirroring rejoinSession/commitRejoinActive). Detach from the
			// request context so a canceled client request can't leave the
			// sandbox running, and revoke the session token.
			if serr := s.spawner.Stop(context.WithoutCancel(ctx), newID); serr != nil {
				log.Printf("fork %s: orphan stop after aborted spawn failed: %v", newID, serr)
			}
			s.tokens.Revoke(newID)
			return nil, &forkError{status: fe.status, msg: fe.msg}
		}
		// Transient store failure: the pod is healthy — leave it running —
		// but never broadcast the stale pre-spawn snapshot. Reload best-
		// effort so SSE subscribers still track the stored record.
		log.Printf("fork %s: failed to stamp active interval: %v", newID, uerr)
		if fresh, rerr := s.loadMetadata(context.WithoutCancel(ctx), newID); rerr == nil {
			s.broadcastSessionUpdate(fresh)
			return fresh, nil
		}
		return meta, nil
	}
	s.broadcastSessionUpdate(updated)
	return updated, nil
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

	// Last-Event-ID is the reconnect cursor; an unparseable/unknown cursor
	// degrades to live-only streaming rather than erroring, so browser
	// EventSource does not retry-loop on a hard failure.
	ch, err := s.eventLog.Subscribe(r.Context(), strings.TrimSpace(r.Header.Get("Last-Event-ID")))
	if err != nil {
		ch, err = s.eventLog.Subscribe(r.Context(), "")
		if err != nil {
			http.Error(w, "event stream unavailable", http.StatusInternalServerError)
			return
		}
	}
	// Repo-scope SSE filter (issue #583): events carrying a repo (or a
	// SessionID resolvable to one) reach only subscribers with PermRead+
	// on that repo; repo-less events (cluster level, board pings) pass
	// through unchanged.
	if s.enforceAuthz {
		ch = s.filterEventsForUser(r.Context(), ch, ActorFromContext(r.Context()))
	}

	ping := time.NewTicker(s.streamKeepaliveInterval)
	defer ping.Stop()

	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", ev.ID, ev.Payload); err != nil {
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
	// SSE normalization core (issue #603): normalizeAutomatedStatus only —
	// deliberately no active->paused interactive downgrade on the wire (the
	// REST-only downgrade lives in normalizeSessionStatus/projectSessionForViewer).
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
	s.publishEvent(events.Event{
		Type:      "session_updated",
		Repo:      evMeta.Repo,
		SessionID: meta.SessionID,
		Payload:   json.RawMessage(b),
	})
}

func (s *Server) postDaemon(ctx context.Context, sessionID, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader([]byte("{}")))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok, ok := s.tokens.daemonToken(sessionID); ok && tok != "" {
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

// loadMetadata reads one session's metadata through the state layer
// (index-first, store read-through, copy returned).
func (s *Server) loadMetadata(ctx context.Context, id string) (*sessions.Metadata, error) {
	return s.state.Get(ctx, id)
}

// saveMetadata persists session metadata through the state layer (copy,
// transient Running flag forced off, write-through to the index). The
// caller's pointer is not mutated.
func (s *Server) saveMetadata(ctx context.Context, meta *sessions.Metadata) error {
	return s.state.Save(ctx, meta)
}

// listSessionMetas returns the persisted metadata for every indexed session.
// The state layer hydrates its index lazily on first use; concurrent callers
// wait for the in-flight hydration (bounded by its own timeout) rather than
// erroring. It returns nil when the index could not be read, so callers can
// surface a 5xx (or skip their sweep) instead of an empty UI, and the next
// call retries.
func (s *Server) listSessionMetas(ctx context.Context) []sessions.Metadata {
	metas, err := s.state.List(ctx)
	if err != nil {
		return nil
	}
	return metas
}

// metaUpdateError aborts a state-layer Update without saving and carries the
// HTTP status/message the handler should surface for the failed guard.
type metaUpdateError struct {
	status int
	msg    string
}

func (e *metaUpdateError) Error() string { return e.msg }

// respondMetaUpdate writes the handler response for a failed state-layer
// Update: a metaUpdateError's own status, or 500 for store/serialization
// failures.
func respondMetaUpdate(w http.ResponseWriter, err error) {
	var mu *metaUpdateError
	if errors.As(err, &mu) {
		writeJSON(w, mu.status, map[string]any{"success": false, "error": mu.msg})
		return
	}
	writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
