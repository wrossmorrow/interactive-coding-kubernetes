// Command session-hub runs the control-plane API, archive viewer, internal
// sandbox ingest endpoint, live /s/<id>/* SSE/RPC proxy, and decoupled SPA.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/wrossmorrow/github-agent-runner/addons/egress-proctor/pkg/proctorclient"
	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/slackbot"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/k8s"
	"github.com/wrossmorrow/k8s-agents/pkg/piconfig"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"github.com/wrossmorrow/k8s-agents/ui"
)

func main() {
	var (
		addr                     = flag.String("addr", envOr("SESSION_HUB_ADDR", "127.0.0.1:8787"), "HTTP listen address")
		role                     = flag.String("role", envOr("SESSION_HUB_ROLE", "all"), "process role (issues #520/#525): all = single-process hub (today's behavior, unchanged); web = stateless UI + interactive-session + live-proxy tier (UI, /api/*, /internal/*, /mcp, SSE; builds a stateless Spawner + token lookups so session create/fork/pause/close/rejoin, the /s/{id} live proxy and the EgressGrant list/decision surface all work; GET /api/board cards come from the shared board cache store — no TaskWatcher/WakeWatcher/notifier, no direct webhook ingest, no board RAM mirror; requires --database-url); ingestor = the single GitHub-side writer (board sweep write-through to the board cache store, POST /webhooks/github, deploy-watch, Slack notifier; no Spawner, no k8s client and therefore no wake polling — wake delivery needs daemon endpoints only a spawner role holds; HTTP surface is the webhook receiver plus /healthz and /readyz only; requires --database-url)")
		ingestorURL              = flag.String("ingestor-url", os.Getenv("SESSION_HUB_INGESTOR_URL"), "ingestor webhook endpoint for --role=web: POST /webhooks/github is reverse-proxied verbatim (raw body + X-Hub-Signature-256, no re-signing) to this http(s) URL so the ingestor's own HMAC verification runs; --role=web with --github-webhook-secret requires this (fail fast at startup, otherwise web acks deliveries it cannot handle); ignored unless --role=web")
		webInternalURL           = flag.String("web-internal-url", os.Getenv("SESSION_HUB_WEB_INTERNAL_URL"), "base URL of the web tier's internal listener (e.g. http://session-hub-web.ns.svc:8788) for --role=ingestor (issue #532): the base hub.DispatchClient targets to create/prompt sessions on a web replica, since the ingestor builds no Spawner of its own; ignored unless --role=ingestor (role=all dispatches in-process)")
		internalDispatchToken    = flag.String("internal-dispatch-token", os.Getenv("SESSION_INTERNAL_DISPATCH_TOKEN"), "bearer token accepted on the internal dispatch endpoints POST /internal/sessions and POST /internal/sessions/{id}/prompt (issue #532), used by ingestor-side features to dispatch session create/prompt to a web replica's internal listener; empty (default) makes both routes answer 404 (feature inert); mirroring the --deployment-ingest-token precedent")
		internalAddr             = flag.String("internal-addr", os.Getenv("INTERNAL_LISTEN_ADDR"), "optional internal HTTP listen address (e.g. 0.0.0.0:8788); when set, /internal/*, /mcp and /healthz, /readyz are served on this listener instead of the public one")
		hubURL                   = flag.String("hub-url", os.Getenv("SESSION_HUB_URL"), "internal URL passed to spawned sandboxes (defaults to http://<internal-addr> in split mode, else http://<addr>); in split mode this MUST point at the internal listener")
		spawnerMode              = flag.String("spawner", envOr("SESSION_SPAWNER", "local"), "sandbox spawner mode: local or k8s")
		storeDir                 = flag.String("store-dir", envOr("SESSION_STORE_DIR", ".dev/store"), "local DirStore path (used when --gcs-bucket, --s3-bucket and --abs-container are empty)")
		gcsBucket                = flag.String("gcs-bucket", os.Getenv("SESSION_GCS_BUCKET"), "GCS bucket for session storage (uses Workload Identity / ADC)")
		s3Bucket                 = flag.String("s3-bucket", os.Getenv("SESSION_S3_BUCKET"), "S3 (or S3-compatible) bucket for session storage (uses the SDK default credential chain, e.g. IRSA via the hub ServiceAccount); mutually exclusive with --gcs-bucket")
		s3Endpoint               = flag.String("s3-endpoint", os.Getenv("SESSION_S3_ENDPOINT"), "optional custom endpoint URL for --s3-bucket (e.g. http://minio:9000); empty uses the AWS endpoint")
		s3ForcePathStyle         = flag.Bool("s3-force-path-style", envBool("SESSION_S3_FORCE_PATH_STYLE", false), "use path-style addressing for --s3-bucket (required by most MinIO/Azurite-style endpoints)")
		absAccountURL            = flag.String("abs-account-url", os.Getenv("SESSION_ABS_ACCOUNT_URL"), "Azure Blob Storage account URL for session storage, e.g. https://<account>.blob.core.windows.net (uses DefaultAzureCredential, e.g. Azure Workload Identity via the hub ServiceAccount); mutually exclusive with --gcs-bucket/--s3-bucket")
		absContainer             = flag.String("abs-container", os.Getenv("SESSION_ABS_CONTAINER"), "Azure Blob Storage container for session storage; mutually exclusive with --gcs-bucket/--s3-bucket (all empty falls back to --store-dir)")
		absEndpoint              = flag.String("abs-endpoint", os.Getenv("SESSION_ABS_ENDPOINT"), "optional custom blob service endpoint URL for --abs-container (e.g. http://127.0.0.1:10000/devstoreaccount1 for Azurite); empty uses --abs-account-url")
		tokenSigningKey          = flag.String("token-signing-key", envOr("SESSION_TOKEN_SIGNING_KEY", ""), "optional shared per-session token signing key (raw bytes, >=32 chars; no decoding); when non-empty, tokens are derived via HMAC-SHA256 so any hub replica verifies any sandbox pod's uploads (multi-replica mode)")
		databaseURL              = flag.String("database-url", envOr("DATABASE_URL", ""), "optional Postgres connection URL for session-metadata state (e.g. postgres://user:pass@host/db); empty = object-store-backed state (default, fully backwards-compatible). The object store (--gcs-bucket/--s3-bucket/--abs-container/--store-dir) remains required because non-metadata objects still live there.")
		backfillFromStore        = flag.Bool("backfill-from-store", envBool("BACKFILL_FROM_STORE", false), "one-time import of existing store metadata.json objects into the Postgres sessions table (requires --database-url; also runs automatically when the table is empty; existing rows are never overwritten)")
		workDir                  = flag.String("work-dir", envOr("SESSION_WORK_DIR", ".dev/work"), "local work directory for LocalSpawner")
		sessiondBin              = flag.String("sessiond-bin", envOr("PI_SESSIOND_BIN", "pi-sessiond"), "path to pi-sessiond binary for LocalSpawner")
		piBin                    = flag.String("pi-bin", envOr("PI_BIN", "pi"), "pi binary passed to LocalSpawner")
		piArgs                   = flag.String("pi-args", os.Getenv("PI_ARGS"), "optional override args for pi")
		agentsMD                 = flag.String("agents-md", os.Getenv("PI_AGENTS_MD"), "optional AGENTS.md path for LocalSpawner interactive sessions")
		analystAgentsMD          = flag.String("analyst-agents-md", envOr("PI_ANALYST_AGENTS_MD", existingFile("agents/analyst.md")), "optional AGENTS.md path for LocalSpawner analyst sessions")
		plannerAgentsMD          = flag.String("planner-agents-md", envOr("PI_PLANNER_AGENTS_MD", existingFile("agents/planner.md")), "optional AGENTS.md path for LocalSpawner planner sessions")
		modelCatalog             = flag.String("model-catalog", os.Getenv("PI_MODEL_CATALOG"), "optional JSON model catalog path")
		archiveSinkToken         = flag.String("archive-sink-token", os.Getenv("SESSION_SINK_TOKEN"), "bearer token accepted on POST /internal/archive for agentrunner CI archives")
		deploymentIngestToken    = flag.String("deployment-ingest-token", os.Getenv("DEPLOYMENT_INGEST_TOKEN"), "bearer token accepted on POST /internal/deployments for CI/human post-release deployment records (issue #496); empty (default) rejects every request (feature inert)")
		eventsMaxTranscriptBytes = flag.Int64("events-max-transcript-bytes", envInt64("SESSION_EVENTS_MAX_TRANSCRIPT_BYTES", int64(60)<<20), "cumulative uncompressed transcript cap (bytes) for POST /internal/sessions/{id}/events; must stay <= the 60 MiB /internal/archive transcript-part cap so the 413 full-archive-resync fallback is feasible; <= 0 falls back to the hub default (60 MiB)")
		mcpTokensFile            = flag.String("mcp-tokens-file", os.Getenv("MCP_TOKENS_FILE"), "optional JSON file path defining repo-scoped read-only bearer tokens for POST /mcp")
		mcpTokensJSON            = flag.String("mcp-tokens", os.Getenv("SESSION_HUB_MCP_TOKENS"), "optional inline JSON array defining repo-scoped read-only bearer tokens for POST /mcp")
		allowedHosts             = flag.String("allowed-hosts", os.Getenv("SESSION_HUB_ALLOWED_HOSTS"), "comma-separated extra allowed Host headers")
		publicURL                = flag.String("public-url", os.Getenv("SESSION_PUBLIC_URL"), "public base URL the hub is served at behind a reverse proxy (e.g. https://agents.example.com); when set, WebSocket/SSE Origins are validated against it and its host is added to the Host allowlist")
		authMode                 = flag.String("auth-mode", envOr("SESSION_AUTH_MODE", "none"), "auth mode: none or proxy-headers")
		authUserHeader           = flag.String("auth-user-header", envOr("SESSION_AUTH_USER_HEADER", "X-Forwarded-User"), "header carrying the authenticated user (proxy-headers mode)")
		authEmailHeader          = flag.String("auth-email-header", envOr("SESSION_AUTH_EMAIL_HEADER", "X-Forwarded-Email"), "fallback email header (proxy-headers mode)")
		authAccessTokenHeader    = flag.String("auth-access-token-header", envOr("SESSION_AUTH_ACCESS_TOKEN_HEADER", "X-Forwarded-Access-Token"), "header carrying the logged-in user's GitHub access token (proxy-headers mode)")
		authAllowedUsersFlag     = flag.String("auth-allowed-users", os.Getenv("SESSION_AUTH_ALLOWED_USERS"), "comma-separated allowlist matching user or email (proxy-headers mode; empty = allow all authenticated)")
		authRepoScope            = flag.Bool("auth-repo-scope", envBool("SESSION_AUTH_REPO_SCOPE", false), "enforce per-user GitHub repository permissions on the hub surfaces (issues #583/#584): the browser-facing /api + SSE surfaces gate reads/writes on the caller's GitHub permission (read/write) on the target repo, cluster-wide surfaces (GET /api/k8s-events, GET /api/egress-grants) are admin-only, and the inbound Slack command listener requires the same permissions per --slack-user-map GitHub login; requires --auth-mode=proxy-headers and the GitHub App token provider (with 'Members: read' permission for collaborator lookups; missing permission fails closed deny-all); false (default) = unchanged behavior with zero GitHub permission calls")
		authAdminUsersFlag       = flag.String("auth-admin-users", os.Getenv("SESSION_AUTH_ADMIN_USERS"), "comma-separated GitHub logins granted the repo-scope admin escapes (--auth-repo-scope=true only, issue #583): read/write of repo-less sessions they did not create plus the admin-only surfaces (GET /api/k8s-events, GET /api/egress-grants, unmapped EgressGrant decisions)")
		authRepoCacheTTL         = flag.Duration("auth-repo-cache-ttl", envDuration("SESSION_AUTH_REPO_CACHE_TTL", 5*time.Minute), "cache TTL for --auth-repo-scope GitHub collaborator-permission lookups (e.g. 5m)")
		authLogoutURL            = flag.String("auth-logout-url", os.Getenv("SESSION_AUTH_LOGOUT_URL"), "sign-out URL surfaced to the UI (e.g. /oauth2/sign_out)")
		flushIntervalSec         = flag.Int("flush-interval", 30, "periodic flush interval (seconds) for spawned daemons")
		wakeupInterval           = flag.Int("wakeup-interval", 60, "GitHub PR wake-up poll interval in seconds (0 disables polling)")
		autoRerunKindsFlag       = flag.String("auto-rerun-kinds", envOr("SESSION_HUB_AUTO_RERUN_KINDS", ""), "comma-separated session kinds whose hard-failed automated sessions (missing verdict / error set / non-zero exit code on the final archive) are auto-re-run by the hub via the GitHub Actions rerun API (issue #556), e.g. review,suggest; empty (default) disables the feature; requires the GitHub App installation to have Actions write on the target repos")
		autoRerunMaxAttemptsFlag = flag.Int("auto-rerun-max-attempts", 2, "total GitHub Actions attempts (the original attempt plus every hub-issued rerun) allowed per run before auto-rerun gives up (issue #556)")
		boardInterval            = flag.Int("board-interval", 30, "PR board poll interval in seconds (0 disables polling)")
		githubToken              = flag.String("github-token", os.Getenv("GITHUB_TOKEN"), "optional static GitHub token for PR wake-up polling")
		githubAppID              = flag.String("github-app-id", os.Getenv("GITHUB_APP_ID"), "GitHub App ID for PR wake-up polling (preferred over static token)")
		githubInstallID          = flag.String("github-app-installation-id", os.Getenv("GITHUB_APP_INSTALLATION_ID"), "GitHub App installation ID for PR wake-up polling")
		githubKeyPath            = flag.String("github-app-private-key-path", os.Getenv("GITHUB_APP_PRIVATE_KEY_PATH"), "path to GitHub App private key PEM for PR wake-up polling")
		repoCacheTTLFlag         = flag.Duration("repo-cache-ttl", envDuration("SESSION_HUB_REPO_CACHE_TTL", 5*time.Minute), "repo list cache TTL (e.g. 5m); 0 disables caching")
		eventsRetentionTTL       = flag.Duration("events-retention-ttl", envDuration("EVENTS_RETENTION_TTL", events.DefaultRetentionTTL), "hub_events retention TTL (e.g. 720h): monthly partitions whose range upper bound is at least this old are archived to events/YYYY-MM.jsonl.gz in the object store before being dropped; <= 0 disables the retention pruner")
		boardPollConcurrency     = flag.Int("board-poll-concurrency", envInt("BOARD_POLL_CONCURRENCY", 8), "max concurrent GitHub fetches per board sweep (0/negative falls back to default 8)")
		board404CacheTTLFlag     = flag.Duration("board-404-cache-ttl", envDuration("BOARD_404_CACHE_TTL", 15*time.Minute), "negative-cache TTL for per-repo open-issue 404s (e.g. 15m); 0 disables the cache")
		absInsecureHTTP          = flag.Bool("abs-insecure-http", envBool("SESSION_ABS_INSECURE_HTTP", false), "permit bearer-token requests over plaintext HTTP for --abs-container (local Azurite testing only; never enable against real Azure Storage)")
		githubWebhookSecret      = flag.String("github-webhook-secret", envOr("GITHUB_WEBHOOK_SECRET", ""), "optional HMAC-SHA256 secret (raw bytes, no decoding) for the GitHub webhook receiver at POST /webhooks/github; empty disables the receiver (route answers 404)")
		notifySlackWebhookURL    = flag.String("notify-slack-webhook-url", os.Getenv("SESSION_NOTIFY_SLACK_WEBHOOK_URL"), "optional Slack incoming-webhook URL for the outbound hub notifier (issue #504): filtered hub events (needs-attention/closed sessions, egress denials, deployment updates) are POSTed by a single leader replica; the URL is a secret and never logged; empty (default) = feature fully inert (no goroutine, no outbound traffic)")
		notifySlackBotToken      = flag.String("notify-slack-bot-token", os.Getenv("SESSION_NOTIFY_SLACK_BOT_TOKEN"), "optional Slack bot token (xoxb-…) for the outbound hub notifier (issue #531): when set (with --notify-slack-channel), events post through the Slack Web API (chat.postMessage) instead of an incoming webhook, enabling real thread_ts threading; wins over --notify-slack-webhook-url when both are configured; the token is a secret and never logged")
		notifySlackChannel       = flag.String("notify-slack-channel", os.Getenv("SESSION_NOTIFY_SLACK_CHANNEL"), "optional Slack channel (e.g. C0123456789 or #ops) required with --notify-slack-bot-token (issue #531): chat.postMessage target for the outbound hub notifier; a channel without a bot token is a startup config error")
		notifyFilters            = flag.String("notify-filters", envOr("SESSION_NOTIFY_FILTERS", "needs-attention,closed,egress_denied,deployment_updated,pr_opened,pr_review,pr_merged,issue_created,solve_started,planner_turn_end"), "comma-separated allowlist for the outbound hub notifier (issue #504): needs-attention/closed filter session_updated by status, egress_denied/deployment_updated gate those event types, pr_opened/pr_review/pr_merged gate the PR lifecycle events (issue #511), issue_created gates the Submit-as-Issue report (issue #550), solve_started gates the write-branch solve-start report (issue #551), planner_turn_end gates the /plan per-turn summary report (issue #554); unrecognized tokens are ignored at startup")
		slackAppToken            = flag.String("slack-app-token", os.Getenv("SLACK_APP_TOKEN"), "optional Slack Socket Mode app token (xapp-…) for the inbound Slack command listener (issue #533): /plan, /solve and /fix slash commands plus planner-thread reply forwarding over an outbound WebSocket (no Ingress needed); runs only on --role=all/ingestor (never web); empty (default) = listener fully inert (no goroutine, no outbound traffic); the token is a secret and never logged")
		slackAllowedUsers        = flag.String("slack-allowed-users", os.Getenv("SLACK_ALLOWED_USERS"), "comma-separated Slack member-ID allowlist (e.g. U0123…,U0456…) for the inbound Slack command listener (issue #533); fail-closed: every command is rejected with 'not authorized' unless the sender is listed; empty = all commands rejected")
		slackUserMap             = flag.String("slack-user-map", os.Getenv("SLACK_USER_MAP"), "comma-separated Slack member-ID to GitHub login mapping (e.g. U0123ABC:alice,U0456DEF:bob) for the inbound Slack command listener (issue #584); required for --auth-repo-scope enforcement and for @login attribution on /solve and /fix; neither side is a secret; malformed entries (missing colon or empty side) fail startup")
		slackChannel             = flag.String("slack-channel", os.Getenv("SLACK_CHANNEL"), "optional Slack channel (ID or #name) that the inbound listener's /plan root messages post to (issue #533); required to enable the listener alongside --slack-app-token")
		slackBotToken            = flag.String("slack-bot-token", envOr("SESSION_SLACK_BOT_TOKEN", os.Getenv("SESSION_NOTIFY_SLACK_BOT_TOKEN")), "optional Slack bot token (xoxb-…) for the inbound listener's chat.postMessage replies (issue #533); defaults to the outbound notifier's bot token; without one, error replies fall back to the slash command's response_url")
		slackLlmEndpoint         = flag.String("slack-llm-endpoint", os.Getenv("SLACK_LLM_ENDPOINT"), "optional OpenAI-compatible base URL (e.g. http://ai-gateway.ai-gateway.svc.cluster.local:8080/v1) enabling the opt-in stateless LLM Slack features (issue #595): the notifier condenses long planner_turn_end replies into a short Slack digest, and the inbound listener routes natural-language submit intent ('submit them all and start solving') to the deterministic !submit primitive; both fail open to today's behavior on any LLM error; the hub is the only component that calls the LLM; empty (default) = both features fully disabled (no outbound calls)")
		slackLlmModel            = flag.String("slack-llm-model", os.Getenv("SLACK_LLM_MODEL"), "optional model name required with --slack-llm-endpoint for the opt-in LLM Slack features (issue #595); an endpoint without a model leaves both features disabled")
		slackLlmToken            = flag.String("slack-llm-token", os.Getenv("SLACK_LLM_TOKEN"), "optional bearer token (Authorization: Bearer …) for the LLM endpoint of the opt-in LLM Slack features (issue #595); a secret and never logged or quoted in errors; empty = unauthenticated endpoint")

		// Kubernetes PodSpawner options (--spawner=k8s).
		k8sNamespace           = flag.String("k8s-namespace", envOr("K8S_SANDBOX_NAMESPACE", k8s.DefaultNamespace), "namespace for sandbox Pods")
		k8sEgressGrantNS       = flag.String("k8s-egress-grant-namespaces", envOr("K8S_EGRESS_GRANT_NAMESPACES", ""), "comma-separated namespaces the hub lists/decides EgressGrant CRs in (issue #369); defaults to --k8s-namespace")
		k8sEventNamespaces     = flag.String("k8s-event-namespaces", envOr("K8S_EVENT_NAMESPACES", ""), "comma-separated namespaces the hub watches core/v1 Events in for the read-only GET /api/k8s-events surface (issue #426); empty (default) = feature off")
		k8sDeployWatch         = flag.String("k8s-deploy-watch", envOr("K8S_DEPLOY_WATCH", ""), "read-only workload observer targets (issue #497), merged into GET /api/board + GET /api/deployments: either a JSON array/map of {repo: {environment, namespace, kind, name}} or comma-separated repo=env=ns/kind/name pairs (kind: deployment|statefulset); empty (default) = feature off (no informer, no RBAC)")
		k8sImageRepo           = flag.String("k8s-image-repo", envOr("K8S_SANDBOX_IMAGE_REPO", "ghcr.io/wrossmorrow"), "container registry/repo for sandbox images")
		k8sImageTag            = flag.String("k8s-image-tag", envOr("K8S_SANDBOX_IMAGE_TAG", "latest"), "image tag for sandbox images")
		k8sGatewayURL          = flag.String("k8s-gateway-url", envOr("AGENT_GATEWAY_URL", "http://agent-router.ai-gateway.svc.cluster.local:8080/v1"), "Agent Router OpenAI-compatible base URL")
		k8sGatewaySecret       = flag.String("k8s-gateway-secret", os.Getenv("K8S_GATEWAY_SECRET"), "Secret name holding AGENT_GATEWAY_TOKEN in sandbox namespace")
		k8sGitHubSecret        = flag.String("k8s-github-app-secret", os.Getenv("K8S_GITHUB_APP_SECRET"), "Secret name holding interactive author GitHub App PEM")
		k8sGitHubCM            = flag.String("k8s-github-app-configmap", os.Getenv("K8S_GITHUB_APP_CONFIGMAP"), "ConfigMap name holding interactive GitHub App ID and installation ID")
		k8sGitHubBroker        = flag.Bool("k8s-github-broker", envBool("K8S_GITHUB_BROKER", false), "route interactive sandbox GitHub traffic through the policy-gated in-pod gh-broker (EGR-15b): no /tokens mount in the agent container; requires --k8s-github-app-secret and a session repo (zero-repo sessions keep the legacy token mount); needs the broker-enabled agentrunner-github-auth base image")
		k8sModelCatalogCM      = flag.String("k8s-model-catalog-configmap", envOr("K8S_MODEL_CATALOG_CONFIGMAP", "session-model-catalog"), "ConfigMap name holding models.json catalog in sandbox namespace")
		k8sIdlePauseSec        = flag.Int("k8s-idle-pause-seconds", k8s.DefaultIdlePauseSeconds, "idle auto-pause timeout (seconds) for sandbox Pods")
		k8sActiveDeadlineSec   = flag.Int("k8s-active-deadline-seconds", k8s.DefaultActiveDeadlineSeconds, "pod-level activeDeadlineSeconds backstop (seconds) for sandbox Pods; 0 disables the Kubernetes-level deadline")
		k8sEgressBackend       = flag.String("k8s-egress-backend", envOr("K8S_EGRESS_BACKEND", k8s.EgressBackendEnvoy), "sandbox egress proxy backend: envoy (only supported backend; squid has been retired)")
		k8sEgressDynamicGrants = flag.Bool("k8s-egress-dynamic-grants", envBool("K8S_EGRESS_DYNAMIC_GRANTS", false), "use the dynamic-grants model: per-pod decision-point ext_proc sidecar + EgressGrant CR watches + central proctor escalation (false (default) renders the static Envoy bootstrap with the allowlist enforced in-pod; the decision-point/proctor flags below are inert in static mode)")
		k8sEnvoyImage          = flag.String("k8s-envoy-image", envOr("K8S_ENVOY_IMAGE", k8s.DefaultEnvoyImage), "Envoy sidecar image when --k8s-egress-backend=envoy")
		k8sDecisionPointImage  = flag.String("k8s-decision-point-image", envOr("K8S_DECISION_POINT_IMAGE", k8s.DefaultDecisionPointImage), "decision-point ext_proc sidecar image when --k8s-egress-backend=envoy")
		k8sEgressProctorAddr   = flag.String("k8s-egress-proctor-address", envOr("K8S_EGRESS_PROCTOR_ADDRESS", k8s.DefaultEgressProctorAddress), "central proctor escalation gRPC host:port when --k8s-egress-backend=envoy")
		k8sEgressProctorCA     = flag.String("k8s-egress-proctor-ca-configmap", envOr("K8S_EGRESS_PROCTOR_CA_CONFIGMAP", k8s.DefaultEgressProctorCAConfigMap), "ConfigMap name (sandbox namespace) holding the proctor TLS CA (ca.crt) for the mandatory decision-point v0.8.0 proctor channel (cluster-distributed; not release-prefixed)")
		k8sEgressProctorAud    = flag.String("k8s-egress-proctor-token-audience", envOr("K8S_EGRESS_PROCTOR_TOKEN_AUDIENCE", k8s.DefaultEgressProctorTokenAudience), "audience for the projected decision-point proctor token verified by the proctor's TokenReview when --k8s-egress-backend=envoy")
		k8sEgressApprovals     = flag.String("k8s-egress-proctor-approvals", envOr("K8S_EGRESS_PROCTOR_APPROVALS", "patch"), "how the hub applies EgressGrant approve/deny decisions (issue #389): patch (default) JSON-patches the EgressGrant CR directly; rpc routes through the central proctor's EgressService Approve/Deny via pkg/proctorclient")
		k8sEgressProctorCAFi   = flag.String("k8s-egress-proctor-ca-file", envOr("K8S_EGRESS_PROCTOR_CA_FILE", "/etc/proctor-ca/ca.crt"), "PEM CA bundle verifying the proctor's serving certificate for --k8s-egress-proctor-approvals=rpc (TLS-only; bearer tokens never ride plaintext)")
		k8sEgressProctorTFi    = flag.String("k8s-egress-proctor-token-file", envOr("K8S_EGRESS_PROCTOR_TOKEN_FILE", "/var/run/secrets/agentrunner/proctor-token/token"), "projected ServiceAccount token file (agentrunner-egress-proctor audience) for the hub's proctor RPC decisions; re-read on every RPC so kubelet rotation applies without restart")
		k8sEgressGrantTTLDur   = flag.Duration("k8s-egress-grant-ttl", envDuration("K8S_EGRESS_GRANT_TTL", 24*time.Hour), "TTL applied to egress grant approvals routed through the proctor rpc decision path (1s-168h per proctorclient.MaxTTL)")
		k8sEgressGateAddr      = flag.String("k8s-egress-gate-address", envOr("K8S_EGRESS_GATE_ADDRESS", ""), "host:port of the cluster egress-gate Service for EGR-01 outer-tunnel gating (envoy backend only; empty = gate off). Must carry --k8s-egress-gate-dns-servers")
		k8sEgressGateCA        = flag.String("k8s-egress-gate-ca-configmap", envOr("K8S_EGRESS_GATE_CA_CONFIGMAP", ""), "ConfigMap name (sandbox namespace) holding the egress-gate TLS CA (ca.crt) in-pod Envoy trusts when dialing the gate (cluster-distributed; not release-prefixed). Defaults to "+defaultEgressGateCAConfigMap+" when --k8s-egress-gate-address is set")
		k8sEgressGateAud       = flag.String("k8s-egress-gate-audience", envOr("K8S_EGRESS_GATE_AUDIENCE", ""), "audience for the projected sandbox gate token verified by the egress-gate's TokenReview; must match the gate install's TokenReview audience. Defaults to "+egresswire.DefaultEgressGateAudience+" when --k8s-egress-gate-address is set")
		k8sEgressGateDNS       = flag.String("k8s-egress-gate-dns-servers", os.Getenv("K8S_EGRESS_GATE_DNS_SERVERS"), "comma-separated cluster resolver IPv4 literals pinned in sandbox dnsConfig when egress gating is on (dnsPolicy None never falls back to the node resolver, so this is required with --k8s-egress-gate-address)")
		k8sEgressSinkAddr      = flag.String("k8s-egress-sink-address", envOr("K8S_EGRESS_SINK_ADDRESS", ""), "host:port of the optional Envoy ALS (AccessLogService) egress sink for interactive sandbox pods (issue #447; envoy backend only; empty = sink off). The host must be an in-cluster Service DNS name (<svc>.<ns>.svc[.cluster.local]) — startup validation rejects anything else, since NetworkPolicy cannot scope an egress rule to an external host. Every sandbox HCM then streams structured access logs to the sink over gRPC/h2c ALONGSIDE the always-on stdout access log. Fail-open: Envoy drops ALS logs when the sink is unreachable; sandbox egress is never blocked by sink health")
		k8sEgressSinkNS        = flag.String("k8s-egress-sink-namespace", envOr("K8S_EGRESS_SINK_NAMESPACE", ""), "Namespace hosting the egress-sink, scoping the sandbox NetworkPolicy sink egress rule (issue #447). Defaults to "+k8s.DefaultEgressSinkNamespace+" when empty; a namespace embedded in a cluster-scoped --k8s-egress-sink-address (<svc>.<ns>.svc) takes precedence")
		k8sAPIEgressCIDRs      = flag.String("k8s-api-egress-cidrs", os.Getenv("K8S_API_EGRESS_CIDRS"), "comma-separated private/RFC1918 Kubernetes API server CIDRs allowed for decision-point grant watches when --k8s-egress-backend=envoy (empty uses unroutable 192.0.2.1/32 placeholder for private API endpoints; public API IPs use the external 443 rule)")
		k8sEnvoyBootstrapCM    = flag.String("k8s-envoy-bootstrap-configmap", envOr("K8S_ENVOY_BOOTSTRAP_CONFIGMAP", k8s.EnvoyBootstrapConfigMapName), "ConfigMap name for the Envoy sidecar bootstrap in the sandbox namespace (override to avoid cross-release name collisions)")
		k8sDPOptionsCM         = flag.String("k8s-decision-point-server-options-configmap", envOr("K8S_DECISION_POINT_SERVER_OPTIONS_CONFIGMAP", k8s.DecisionPointServerOptionsConfigMapName), "ConfigMap name for the decision-point ext_proc server options in the sandbox namespace (override to avoid cross-release name collisions)")
		k8sDPSA                = flag.String("k8s-decision-point-serviceaccount", envOr("K8S_DECISION_POINT_SERVICEACCOUNT", k8s.DecisionPointServiceAccountName), "ServiceAccount name sandbox pods run under in envoy mode (created by the chart; override to avoid cross-release name collisions)")
	)
	flag.Parse()

	hubRole, rerr := parseHubRole(*role)
	if rerr != nil {
		log.Fatalf("%v", rerr)
	}
	// --ingestor-url only participates in the web role's webhook proxy
	// (issue #520): validate its shape up front and ignore it elsewhere.
	ingestorURLTrimmed := strings.TrimSpace(*ingestorURL)
	if hubRole == "web" && ingestorURLTrimmed != "" {
		if _, uerr := hub.ParseIngestorURL(ingestorURLTrimmed); uerr != nil {
			log.Fatalf("invalid --ingestor-url: %v", uerr)
		}
	} else if ingestorURLTrimmed != "" && hubRole != "web" {
		log.Printf("WARNING: --ingestor-url is only used with --role=web; ignoring it (role=%s)", hubRole)
	}
	// --web-internal-url only participates in the ingestor role's dispatch
	// wiring (issue #532): role=all dispatches in-process and role=web is
	// the dispatch target, never the caller.
	webInternalURLTrimmed := strings.TrimSpace(*webInternalURL)
	if hubRole == "ingestor" && webInternalURLTrimmed != "" {
		if u, uerr := url.Parse(webInternalURLTrimmed); uerr != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			log.Fatalf("invalid --web-internal-url: must be an absolute http(s) URL (e.g. http://session-hub-web.ns.svc:8788)")
		}
	} else if webInternalURLTrimmed != "" {
		log.Printf("WARNING: --web-internal-url is only used with --role=ingestor; ignoring it (role=%s)", hubRole)
		webInternalURLTrimmed = ""
	}
	// --role=web runs no TaskWatcher (issue #520), so it has no local webhook
	// handler: a delivery reaching the secret-configured local receiver would
	// be HMAC-verified and acked 200, then silently discarded while GitHub
	// stops retrying (stale board, no signal anywhere). Fail fast: a web
	// replica must proxy deliveries to the ingestor, or not accept webhooks
	// at all (no secret).
	if hubRole == "web" && ingestorURLTrimmed == "" && strings.TrimSpace(*githubWebhookSecret) != "" {
		log.Fatalf("--role=web with --github-webhook-secret requires --ingestor-url: web replicas run no local webhook handler, and deliveries acked locally would be silently discarded")
	}

	if mode := strings.ToLower(strings.TrimSpace(*authMode)); mode != "" && mode != "none" && mode != "proxy-headers" {
		log.Fatalf("invalid --auth-mode=%q (want none or proxy-headers)", *authMode)
	}
	if p := strings.TrimSpace(*publicURL); p != "" {
		u, err := url.Parse(p)
		if err != nil || u.Scheme == "" || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			log.Fatalf("invalid --public-url=%q (want an absolute http(s) URL like https://agents.example.com)", *publicURL)
		}
	}
	// EgressGrant decision path (issue #389): mode + proctor-channel TTL are
	// validated up front so a misconfigured install fails at startup rather
	// than at the first approval. The patch default keeps today's behavior;
	// rpc additionally dials the proctor lazily per hub.Config.
	egressApprovals := strings.ToLower(strings.TrimSpace(*k8sEgressApprovals))
	if egressApprovals != "patch" && egressApprovals != "rpc" {
		log.Fatalf("invalid --k8s-egress-proctor-approvals=%q (want patch or rpc)", *k8sEgressApprovals)
	}
	if *k8sEgressGrantTTLDur < time.Second || *k8sEgressGrantTTLDur > proctorclient.MaxTTL {
		log.Fatalf("invalid --k8s-egress-grant-ttl=%s (want 1s-%s per proctorclient.MaxTTL)", *k8sEgressGrantTTLDur, proctorclient.MaxTTL)
	}
	// Startup validation for the optional stateless token signing key: the
	// raw bytes are used as-is (no decoding); non-empty but too short is a
	// misconfiguration that must not silently degrade to per-process tokens.
	// Whitespace-only values are treated as unset (nil key) so the guard and
	// the key actually handed to hub.Config always agree — otherwise a
	// short, predictable whitespace key would silently enable key mode.
	signingKey := resolveTokenSigningKey(*tokenSigningKey)
	if len(signingKey) > 0 && len(signingKey) < 32 {
		log.Fatalf("invalid --token-signing-key: must be at least 32 bytes (raw bytes, no decoding) or empty")
	}

	var (
		store sessions.Store
		err   error
	)
	if verr := validateStoreFlags(*gcsBucket, *s3Bucket, *absContainer, *absAccountURL, *absEndpoint, *absInsecureHTTP); verr != nil {
		log.Fatalf("%v", verr)
	}
	if *gcsBucket != "" {
		gcs, gerr := sessions.NewGCSStore(context.Background(), *gcsBucket)
		if gerr != nil {
			log.Fatalf("init gcs store: %v", gerr)
		}
		defer func() { _ = gcs.Close() }()
		store = gcs
	} else if *s3Bucket != "" {
		var s3Opts []sessions.S3StoreOption
		if *s3Endpoint != "" {
			s3Opts = append(s3Opts, sessions.WithS3Endpoint(*s3Endpoint))
		}
		if *s3ForcePathStyle {
			s3Opts = append(s3Opts, sessions.WithS3ForcePathStyle(true))
		}
		s3Store, serr := sessions.NewS3Store(context.Background(), *s3Bucket, s3Opts...)
		if serr != nil {
			log.Fatalf("init s3 store: %v", serr)
		}
		store = s3Store
	} else if *absContainer != "" {
		if *absAccountURL == "" && *absEndpoint == "" {
			log.Fatalf("--abs-container requires --abs-account-url (or --abs-endpoint) to locate the blob storage account")
		}
		accountURL := *absAccountURL
		var absOpts []sessions.ABSStoreOption
		if *absEndpoint != "" {
			accountURL = *absEndpoint
		}
		if *absInsecureHTTP {
			absOpts = append(absOpts, sessions.WithABSInsecureHTTP(true))
		}
		absStore, aerr := sessions.NewABSStore(context.Background(), accountURL, *absContainer, absOpts...)
		if aerr != nil {
			log.Fatalf("init abs store: %v", aerr)
		}
		store = absStore
	} else {
		store, err = sessions.NewDirStore(*storeDir)
		if err != nil {
			log.Fatalf("init dir store: %v", err)
		}
	}

	// Optional Postgres session-state backing (--database-url / DATABASE_URL).
	// Empty (the default) keeps today's blob-backed state path untouched.
	// When set, Postgres owns session metadata; the object store keeps every
	// non-metadata object and receives a fail-open cold-archive mirror of
	// terminal metadata.json writes. Postgres credentials live only in this
	// process (sandboxes hold none).
	var stateStore state.SessionStateStore
	var pgStore *state.PostgresStateStore
	// localStore records whether the local DirStore is the selected session
	// store (no cloud bucket configured); the deployment store below only
	// falls back to its file backend in that case.
	localStore := *gcsBucket == "" && *s3Bucket == "" && *absContainer == ""
	// eventLog stays nil unless --database-url is set: hub.NewServer then
	// defaults to the in-memory ring buffer (single-replica behavior).
	var eventLog events.EventLog
	if dbURL := strings.TrimSpace(*databaseURL); dbURL != "" {
		var perr error
		pgStore, perr = state.NewPostgresStateStore(context.Background(), dbURL)
		if perr != nil {
			log.Fatalf("init postgres state store: %v", perr)
		}
		defer pgStore.Close()
		empty, cerr := pgStore.IsEmpty(context.Background())
		if cerr != nil {
			log.Fatalf("check postgres sessions table: %v", cerr)
		}
		if empty || *backfillFromStore {
			// Idempotent one-time import: ON CONFLICT DO NOTHING, so re-running
			// (including the forced --backfill-from-store path) is a no-op for
			// already-imported ids and never overwrites existing rows.
			n, berr := pgStore.BackfillFromStore(context.Background(), store)
			if berr != nil {
				log.Fatalf("postgres backfill: %v", berr)
			}
			log.Printf("postgres backfill: imported %d session(s) from store", n)
		}
		stateStore = state.NewMirroringStateStore(pgStore, store, log.Printf)
		log.Printf("postgres session-state backing enabled (empty-table backfill=%t, forced-backfill=%t)", empty, *backfillFromStore)
		// Durable cross-replica event log on top of the same database. The
		// state store above already ran runMigrations, so the hub_events
		// partitioned table exists before the event log connects.
		evLog, eerr := events.NewPostgresEventLog(context.Background(), dbURL, events.WithRetention(store, *eventsRetentionTTL))
		if eerr != nil {
			log.Fatalf("init postgres event log: %v", eerr)
		}
		defer evLog.Close() //nolint:errcheck // shutdown path
		eventLog = evLog
		if *eventsRetentionTTL > 0 {
			log.Printf("postgres event log enabled (partitioned hub_events, LISTEN/NOTIFY fan-out, retention ttl=%s)", *eventsRetentionTTL)
		} else {
			log.Printf("postgres event log enabled (partitioned hub_events, LISTEN/NOTIFY fan-out, retention disabled)")
		}
	}
	// Role requirements (issue #520): web and ingestor replicas both live on
	// the shared Postgres state (session metadata + the board cache store the
	// web board reader loads); without --database-url there is nothing for
	// them to read or write, so fail fast instead of serving an empty board.
	if hubRole != "all" && pgStore == nil {
		log.Fatalf("--role=%s requires --database-url (the shared board cache and session state live in Postgres)", hubRole)
	}

	// Post-release deployment records (issue #496): Postgres-backed on the
	// shared --database-url pool when configured. Otherwise a JSON-file
	// fallback under the store dir — but only when the local DirStore is the
	// selected session store (just dev / LocalSpawner, no Postgres). With a
	// cloud object store (GCS/S3/ABS) and no --database-url, the file path
	// would be the pod's ephemeral disk (lost on restart, divergent across
	// replicas), so the feature stays soft-disabled and deployment records
	// require --database-url.
	var deploymentStore state.DeploymentStore
	switch {
	case pgStore != nil:
		deploymentStore = state.NewPostgresDeploymentStore(pgStore)
	case localStore:
		if dstore, derr := state.NewFileDeploymentStore(filepath.Join(*storeDir, "deployments")); derr != nil {
			// Optional feature: a failure here must never block hub startup.
			log.Printf("deployment store disabled (file store init: %v)", derr)
		} else {
			deploymentStore = dstore
		}
	default:
		if strings.TrimSpace(*deploymentIngestToken) != "" {
			log.Printf("WARNING: deployment ingest token configured but deployment records disabled: cloud object store selected without --database-url (deployment records require --database-url)")
		}
	}

	cat := piconfig.DefaultCatalog()
	if *modelCatalog != "" {
		loaded, err := piconfig.LoadCatalog(*modelCatalog)
		if err != nil {
			log.Fatalf("load model catalog: %v", err)
		}
		cat = loaded
	}

	var (
		srv                *hub.Server
		spawner            hub.Spawner
		tokenLookup        func(string) (string, bool)
		rpcTokenLookup     func(string) (string, bool)
		analystTokenLookup func(string) (string, bool)
		egressGrantClient  dynamic.Interface
		egressGrantNSs     []string
		k8sEventsSource    hub.K8sEventSource
		workloadSource     hub.WorkloadSource
	)
	onExit := func(id string) {
		if srv != nil {
			srv.NotifyExit(id)
		}
	}

	// Role wiring (issues #520/#525): --role=all and --role=web both build
	// the Spawner, token lookups and the EgressGrant client — web is the
	// interactive-session + live-proxy tier and serves session mutations and
	// grant decisions. Only --role=ingestor wires none.
	wiring, wirr := buildSpawnerAndEgress(hubRole, *spawnerMode,
		hub.LocalSpawnerConfig{
			SessiondBin:         *sessiondBin,
			WorkRoot:            *workDir,
			PiBin:               *piBin,
			PiArgs:              *piArgs,
			AgentsMDPath:        *agentsMD,
			AnalystAgentsMDPath: *analystAgentsMD,
			PlannerAgentsMDPath: *plannerAgentsMD,
			ModelCatalogPath:    *modelCatalog,
			FlushIntervalSec:    *flushIntervalSec,
			OnExit:              onExit,
		},
		func() (*kubernetes.Clientset, dynamic.Interface, error) {
			restCfg, rerr := buildKubeRESTConfig()
			if rerr != nil {
				return nil, nil, rerr
			}
			clientset, cerr := kubernetes.NewForConfig(restCfg)
			if cerr != nil {
				return nil, nil, cerr
			}
			dyn, derr := dynamic.NewForConfig(restCfg)
			if derr != nil {
				return nil, nil, derr
			}
			return clientset, dyn, nil
		},
		func() (k8s.PodConfig, error) {
			var apiCIDRs []string
			for _, c := range strings.Split(*k8sAPIEgressCIDRs, ",") {
				if trimmed := strings.TrimSpace(c); trimmed != "" {
					apiCIDRs = append(apiCIDRs, trimmed)
				}
			}
			// Egress-gate (EGR-01) flags (issue #394): fail fast on partial gate
			// configuration at startup (PodConfig.Validate below re-checks the
			// host:port / IPv4-literal shapes for non-chart deploys).
			gateDNSServers, gateCA, gateAud, gerr := parseEgressGateFlags(*k8sEgressGateAddr, *k8sEgressGateCA, *k8sEgressGateAud, *k8sEgressGateDNS)
			if gerr != nil {
				return k8s.PodConfig{}, gerr
			}
			podCfg := k8s.PodConfig{
				Namespace:                               *k8sNamespace,
				ImageRepository:                         *k8sImageRepo,
				ImageTag:                                *k8sImageTag,
				EgressBackend:                           *k8sEgressBackend,
				DynamicGrants:                           *k8sEgressDynamicGrants,
				EnvoyImage:                              *k8sEnvoyImage,
				DecisionPointImage:                      *k8sDecisionPointImage,
				EgressProctorAddress:                    *k8sEgressProctorAddr,
				EgressProctorCAConfigMap:                *k8sEgressProctorCA,
				EgressProctorTokenAudience:              *k8sEgressProctorAud,
				KubernetesAPIEgressCIDRs:                apiCIDRs,
				EgressGateAddress:                       *k8sEgressGateAddr,
				EgressGateCAConfigMap:                   gateCA,
				EgressGateTokenAudience:                 gateAud,
				EgressGateDNSServers:                    gateDNSServers,
				EgressSinkAddress:                       *k8sEgressSinkAddr,
				EgressSinkNamespace:                     *k8sEgressSinkNS,
				GatewayEndpoint:                         *k8sGatewayURL,
				GatewaySecretName:                       *k8sGatewaySecret,
				GitHubAppSecretName:                     *k8sGitHubSecret,
				GitHubAppConfigMapName:                  *k8sGitHubCM,
				GitHubBroker:                            *k8sGitHubBroker,
				ModelCatalogConfigMap:                   *k8sModelCatalogCM,
				IdlePauseSeconds:                        *k8sIdlePauseSec,
				ActiveDeadlineSeconds:                   *k8sActiveDeadlineSec,
				FlushIntervalSeconds:                    *flushIntervalSec,
				EnvoyBootstrapConfigMapName:             *k8sEnvoyBootstrapCM,
				DecisionPointServerOptionsConfigMapName: *k8sDPOptionsCM,
				DecisionPointServiceAccountName:         *k8sDPSA,
			}
			if err := podCfg.Validate(); err != nil {
				return k8s.PodConfig{}, err
			}
			return podCfg, nil
		},
		onExit,
		*k8sEgressGrantNS,
		*k8sNamespace,
	)
	if wirr != nil {
		log.Fatalf("%v", wirr)
	}
	spawner = wiring.spawner
	tokenLookup = wiring.tokenLookup
	rpcTokenLookup = wiring.rpcTokenLookup
	analystTokenLookup = wiring.analystTokenLookup
	egressGrantClient = wiring.egressGrantClient
	egressGrantNSs = wiring.egressGrantNSs
	// Read-only Kubernetes surfaces (GET /api/k8s-events informer and the
	// --k8s-deploy-watch workload observer): shared by role=all and
	// role=web, which both build a k8s client; the ingestor wires none.
	if wiring.clientset != nil {
		var stopReadOnlySources func()
		k8sEventsSource, workloadSource, stopReadOnlySources = buildK8sReadOnlySources(wiring.clientset, *k8sEventNamespaces, *k8sDeployWatch)
		defer stopReadOnlySources()
	}
	defer func() {
		if spawner != nil {
			_ = spawner.CloseAll()
		}
	}()

	internalAddrTrimmed := strings.TrimSpace(*internalAddr)

	// SESSION_HUB_URL: in split mode the public listener 404s /internal/* and
	// /mcp, so the sandbox-facing URL must name the internal listener. When
	// --hub-url is unset it is derived from the internal listener; when set
	// explicitly, verify it points at the internal listener and fail fast.
	hubBaseURL := strings.TrimSpace(*hubURL)
	if hubBaseURL == "" {
		hubBaseURL = defaultHubBaseURL(*addr, internalAddrTrimmed)
	} else if internalAddrTrimmed != "" {
		if err := validateInternalHubURL(hubBaseURL, internalAddrTrimmed); err != nil {
			log.Fatalf("%v", err)
		}
	}

	var mcpTokens []hub.MCPToken
	if *mcpTokensFile != "" {
		loaded, merr := hub.LoadMCPTokens(*mcpTokensFile, "")
		if merr != nil {
			if errors.Is(merr, os.ErrNotExist) {
				log.Printf("WARNING: MCP tokens file %s not found; skipping file source", *mcpTokensFile)
			} else {
				log.Fatalf("load mcp tokens file: %v", merr)
			}
		} else {
			mcpTokens = append(mcpTokens, loaded...)
		}
	}
	if *mcpTokensJSON != "" {
		loaded, merr := hub.LoadMCPTokens("", *mcpTokensJSON)
		if merr != nil {
			log.Fatalf("load inline mcp tokens: %v", merr)
		}
		mcpTokens = append(mcpTokens, loaded...)
	}
	if len(mcpTokens) > 0 {
		log.Printf("read-only MCP endpoint /mcp enabled (%d token(s))", len(mcpTokens))
	}

	githubAppTokenProvider := buildGitHubAppTokenProvider(*githubAppID, *githubInstallID, *githubKeyPath)

	// Repo-scope fail-fast (issues #583/#584): refuse to boot misconfigured
	// rather than run unenforced.
	if err := validateRepoScopeFlags(*authRepoScope, *authMode, githubAppTokenProvider != nil); err != nil {
		log.Fatalf("%v", err)
	}

	// Repo-scope authorizer (issue #583/#584): one shared GitHub-backed
	// authorizer for the hub HTTP/SSE gates and the Slack listener, or nil
	// (AllowAll in the hub, allowlist-only in Slack) when the flag is off.
	var repoScopeAuthorizer hub.RepoAuthorizer
	if *authRepoScope {
		repoScopeAuthorizer = hub.NewGitHubRepoAuthorizer(githubAppTokenProvider, "", *authRepoCacheTTL, 0)
	}

	var authAdminUsers []string
	for _, u := range strings.Split(*authAdminUsersFlag, ",") {
		if u = strings.TrimSpace(u); u != "" {
			authAdminUsers = append(authAdminUsers, u)
		}
	}

	// Explicit 0 disables caching; a zero hub value defaults to 5m, so the
	// disabled state is passed as an explicit negative sentinel.
	var repoCacheTTL time.Duration
	if *repoCacheTTLFlag != 0 {
		repoCacheTTL = *repoCacheTTLFlag
	} else {
		repoCacheTTL = -time.Nanosecond
	}

	var authAllowedUsers []string
	for _, u := range strings.Split(*authAllowedUsersFlag, ",") {
		if u = strings.TrimSpace(u); u != "" {
			authAllowedUsers = append(authAllowedUsers, u)
		}
	}

	// Slack thread correlation store (issue #505): Postgres-backed when
	// --database-url is configured, so a session's Slack thread survives hub
	// restarts and is shared across replicas. Nil without Postgres: the
	// notifier falls back to its in-memory per-replica map (threads may
	// re-root on replica change — documented known limitation).
	var notifyThreads notify.ThreadStore
	if pgStore != nil {
		notifyThreads = state.NewPostgresNotifyThreadStore(pgStore, notify.DefaultThreadTTL)
	} else if slackSocketEnabled(hubRole, *slackAppToken, *slackChannel) {
		// Share one in-memory store between the notifier and the inbound
		// listener (issue #533): /plan roots recorded by the listener must be
		// visible to the notifier's thread correlation (and vice versa).
		notifyThreads = notify.NewMemoryThreadStore(notify.DefaultThreadTTL)
	}

	// Slack notifier (issue #504): web replicas run no notifier (issue
	// #520) — only the single ingestor writer (role=ingestor) or the
	// single-process hub (role=all) does, and the writer runs it
	// unconditionally (no leader lock, issue #520).
	notifySlackURL := strings.TrimSpace(*notifySlackWebhookURL)
	notifyBotToken := strings.TrimSpace(*notifySlackBotToken)
	notifyChannel := strings.TrimSpace(*notifySlackChannel)
	if hubRole == "web" {
		notifySlackURL = ""
		notifyBotToken = ""
		notifyChannel = ""
	}
	// Store-backed board read path for --role=web (issue #520): GET
	// /api/board builds cards directly from the shared Postgres board cache
	// store; web replicas keep no board RAM mirror. The --ingestor-url proxy
	// target likewise only participates in the web role.
	var boardCacheReaderStore state.BoardCacheStore
	ingestorURLEndpoint := ""
	if hubRole == "web" {
		boardCacheReaderStore = state.NewPostgresBoardCacheStore(pgStore)
		ingestorURLEndpoint = ingestorURLTrimmed
	}

	srv = hub.NewServer(hub.Config{
		Store: store,
		// StateStore is nil unless --database-url is set, so NewServer keeps
		// defaulting to the blob-backed state layer (today's behavior).
		StateStore: stateStore,
		// EventLog is nil unless --database-url is set; NewServer then keeps
		// defaulting to the in-memory ring buffer (today's single-replica
		// behavior). With Postgres, every replica shares the hub_events log
		// and sees every other replica's SSE events.
		EventLog:                 eventLog,
		Auth:                     hub.AuthConfig{Mode: *authMode, UserHeader: *authUserHeader, EmailHeader: *authEmailHeader, AccessTokenHeader: *authAccessTokenHeader, AllowedUsers: authAllowedUsers, LogoutURL: *authLogoutURL},
		Authorizer:               repoScopeAuthorizer,
		AuthAdminUsers:           authAdminUsers,
		Spawner:                  spawner,
		Catalog:                  cat,
		UIFS:                     ui.FS(),
		HubBaseURL:               hubBaseURL,
		ArchiveSinkToken:         *archiveSinkToken,
		EventsMaxTranscriptBytes: *eventsMaxTranscriptBytes,
		MCPTokens:                mcpTokens,
		TokenSigningKey:          signingKey,
		TokenLookup:              tokenLookup,
		RPCTokenLookup:           rpcTokenLookup,
		AnalystTokenLookup:       analystTokenLookup,
		AllowedHosts:             strings.Split(*allowedHosts, ","),
		PublicURL:                strings.TrimSpace(*publicURL),
		GitHubAppTokenProvider:   githubAppTokenProvider,
		RepoListCacheTTL:         repoCacheTTL,
		GitHubWebhookSecret:      *githubWebhookSecret,
		EgressGrantClient:        egressGrantClient,
		EgressGrantNamespaces:    egressGrantNSs,
		EgressGrantDecisionMode:  egressApprovals,
		EgressProctorAddress:     *k8sEgressProctorAddr,
		EgressProctorCAFile:      *k8sEgressProctorCAFi,
		EgressProctorTokenFile:   *k8sEgressProctorTFi,
		EgressGrantTTL:           *k8sEgressGrantTTLDur,
		K8sEvents:                k8sEventsSource,
		WorkloadSource:           workloadSource,
		DeploymentStore:          deploymentStore,
		DeploymentIngestToken:    *deploymentIngestToken,
		InternalDispatchToken:    *internalDispatchToken,
		WebInternalURL:           webInternalURLTrimmed,
		NotifySlackWebhookURL:    notifySlackURL,
		NotifySlackBotToken:      notifyBotToken,
		NotifySlackChannel:       notifyChannel,
		NotifySlackLlmEndpoint:   strings.TrimSpace(*slackLlmEndpoint),
		NotifySlackLlmModel:      strings.TrimSpace(*slackLlmModel),
		NotifySlackLlmToken:      strings.TrimSpace(*slackLlmToken),
		NotifyFilters:            strings.TrimSpace(*notifyFilters),
		NotifyThreadStore:        notifyThreads,
		AutoRerunKinds:           strings.Split(*autoRerunKindsFlag, ","),
		AutoRerunMaxAttempts:     *autoRerunMaxAttemptsFlag,
		// Role-split surfaces (issue #520): stateless web readers serve the
		// board from the shared store; webhook deliveries proxy to the
		// ingestor. Both are inert unless --role=web (see the guards above).
		BoardCache:  boardCacheReaderStore,
		IngestorURL: ingestorURLEndpoint,
	})
	if notifySlackURL != "" || notifyBotToken != "" {
		log.Printf("hub outbound notifier enabled (Slack %s, filters=%q)", map[bool]string{true: "bot token", false: "webhook"}[notifyBotToken != ""], strings.TrimSpace(*notifyFilters))
	}
	// Slack Socket Mode inbound listener (issue #533): opt-in and fail-closed.
	// Runs only on role=all or role=ingestor — the single-replica tier, so
	// zero duplicate command deliveries — and never on web. Socket Mode is an
	// outbound WebSocket dialed via apps.connections.open, so no Ingress /
	// oauth2-proxy changes are needed and the sandbox no-new-egress invariant
	// is untouched (the hub itself, not a sandbox, dials Slack's API host).
	if slackSocketEnabled(hubRole, *slackAppToken, *slackChannel) {
		// Repo-scope enforcement (issue #584): the shared authorizer built
		// above (nil when --auth-repo-scope is off) leaves the listener's
		// allowlist-only behavior untouched.
		// The inbound listener roots /plan threads in --slack-channel while
		// the outbound notifier posts session events with its own transport:
		// mismatched channels (or a webhook-only notifier, which cannot reply
		// in-thread at all) make the notifier re-root /plan threads and
		// overwrite the shared thread mapping — warn loudly at startup.
		if warn := slackThreadRoutingWarning(*slackChannel, notifySlackURL, notifyBotToken, notifyChannel); warn != "" {
			log.Printf("WARNING: %s", warn)
		}
		l, lerr := slackbot.New(slackbot.Config{
			AppToken:       *slackAppToken,
			BotToken:       *slackBotToken,
			Channel:        *slackChannel,
			AllowedUsers:   *slackAllowedUsers,
			UserMap:        *slackUserMap,
			Authorizer:     repoScopeAuthorizer,
			SessionRepo:    srv.SessionRepo,
			PublicURL:      strings.TrimSpace(*publicURL),
			Threads:        notifyThreads,
			Dispatch:       srv.Dispatch(),
			Tokens:         githubAppTokenProvider,
			DraftSubmitter: srv,
			LLMEndpoint:    strings.TrimSpace(*slackLlmEndpoint),
			LLMModel:       strings.TrimSpace(*slackLlmModel),
			LLMToken:       strings.TrimSpace(*slackLlmToken),
			DraftRegistry:  srv,
			DraftSelector:  srv,
			LatestTag:      func(repo string) (string, bool) { return srv.LatestTag(repo) },
		})
		if lerr != nil {
			log.Printf("slackbot disabled (config: %v)", lerr)
		} else if l != nil {
			l.Start(context.Background())
			if slackLLMEnabled(*slackLlmEndpoint, *slackLlmModel) {
				log.Printf("slack LLM features enabled (slackifier + submit-intent routing, model=%s)", strings.TrimSpace(*slackLlmModel))
			}
			log.Printf("slack socket-mode listener enabled (commands /plan /solve /fix /create /audit; in-thread !solve/!fix/!create/!submit)")
		}
	}
	if strings.TrimSpace(*deploymentIngestToken) != "" {
		log.Printf("deployment ingest enabled (POST /internal/deployments)")
	}
	if strings.TrimSpace(*internalDispatchToken) != "" {
		log.Printf("internal dispatch enabled (POST /internal/sessions, POST /internal/sessions/{id}/prompt)")
	}
	if strings.TrimSpace(*githubWebhookSecret) != "" {
		log.Printf("github webhook receiver enabled (POST /webhooks/github)")
	}
	if ingestorURLEndpoint != "" {
		log.Printf("webhook proxy enabled (POST /webhooks/github -> %s)", ingestorURLEndpoint)
	}
	if hubRole == "web" {
		log.Printf("role=web: stateless UI + interactive-session tier (Spawner + token lookups + EgressGrant client wired; board from the shared board cache store; no TaskWatcher/WakeWatcher/notifier, no direct webhook ingest)")
	} else if hubRole == "ingestor" {
		log.Printf("role=ingestor: single GitHub-side writer (webhook receiver + probes only)")
	}

	// Re-settle any sessions stranded at "starting" by a previous hub run
	// (issue #348): the detached provisioning goroutine did not survive the
	// restart, so without this sweep the 201-final "starting" status would be
	// the terminal persisted truth. Deliberately not inside NewServer: an
	// earlier attempt there pinned the blob state index before out-of-band
	// seeded sessions could be added. Role placement (issue #525): the sweep
	// runs only where a Spawner exists. role=all is a single process and
	// settles immediately. role=web builds a spawner but replicas share it:
	// a restarting web replica must not race a peer's in-flight provisioning
	// (a k8s PodSpawner sees every pod but cannot know whether the peer's
	// detached spawn goroutine is still between the 201 and pod creation, so
	// settling a fresh "starting" row would falsely pause a live session),
	// hence the grace window. role=ingestor has no spawner at all — it cannot
	// tell "stranded" from "a web replica is provisioning" — so it runs no
	// sweep. The grace window alone only helps at replica boot: a web replica
	// that crashes mid-provision would strand its sessions at "starting"
	// until some later boot or peer settles them, so web also re-runs the
	// sweep on a timer (the conditional Update in the settle path makes
	// repeated sweeps race-safe).
	//
	// The symmetric gap for live sessions is swept by the same loop
	// (ReconcileActiveSandboxes, issue #525 review): only the replica that
	// spawned a sandbox runs its exit watcher (Spawner.WaitExit →
	// NotifyExit), so if that replica crashes or is rolled while its sandbox
	// is running no replica ever persisted the transition or broadcast
	// session_updated — the store stayed at "active" and subscribers never
	// heard about the exit, while each replica's read paths silently
	// downgraded only their own response copy. The sweep resolves liveness
	// cluster-wide (RunningSet = one pod List) and persists/broadcasts the
	// active → paused downgrade, revoking this replica's session tokens.
	reconcile := newReconcileSweep(srv)
	switch hubRole {
	case "all":
		reconcile(0)
	case "web":
		reconcile(webReconcileGrace)
		// Never-closed stop channel: the sweep lives for the process lifetime.
		go startReconcileLoop(reconcile, webReconcileSweepInterval, webReconcileGrace, make(chan struct{}))
	}

	// Explicit 0 disables caching; a zero hub value defaults to 15m, so the
	// disabled state is passed as an explicit negative sentinel.
	var board404CacheTTL time.Duration
	if *board404CacheTTLFlag != 0 {
		board404CacheTTL = *board404CacheTTLFlag
	} else {
		board404CacheTTL = -time.Nanosecond
	}

	// Role split (issue #520): web replicas run no TaskWatcher — they read
	// the shared board cache store per request instead. The ingestor writer
	// (or role=all) runs the sweep.
	if *boardInterval > 0 && hubRole != "web" {
		var fetcher *hub.GitHubBoardFetcher
		staticTok := strings.TrimSpace(*githubToken)
		switch {
		case githubAppTokenProvider != nil:
			fetcher = &hub.GitHubBoardFetcher{TokenProvider: githubAppTokenProvider}
			log.Printf("PR board watcher enabled via GitHub App %s (interval=%ds)", strings.TrimSpace(*githubAppID), *boardInterval)
		case staticTok != "":
			fetcher = &hub.GitHubBoardFetcher{Token: staticTok}
			log.Printf("PR board watcher enabled via static token (interval=%ds)", *boardInterval)
		default:
			log.Printf("PR board watcher disabled (no GitHub App or GITHUB_TOKEN configured)")
		}
		if fetcher != nil {
			boardOpts := []hub.TaskWatcherOption{
				hub.WithBoardPollWorkers(*boardPollConcurrency),
				hub.WithNotFoundCacheTTL(board404CacheTTL),
			}
			if pgStore != nil {
				// Persistent board cache on the same Postgres pool: the watcher
				// warm-hydrates on Start and writes through on every fetch
				// (fail-open; persistence errors are logged, never fatal).
				boardOpts = append(boardOpts, hub.WithBoardCache(state.NewPostgresBoardCacheStore(pgStore)))
				log.Printf("PR board cache persisted to Postgres (shared --database-url pool)")
			}
			board := hub.NewTaskWatcher(srv, fetcher, time.Duration(*boardInterval)*time.Second, boardOpts...)
			srv.SetTaskWatcher(board)
			// Wire parsed webhook events into the watcher's caches for
			// sub-second board updates (zero GitHub polling for data events).
			// With no board watcher the hook stays nil: deliveries are still
			// accepted with 200 and ignored.
			srv.SetGitHubWebhookHandler(board.HandleGitHubWebhookEvent)
			stopBoard := board.Start(context.Background())
			defer stopBoard()
		}
	}

	// Role split (issues #520/#525): the WakeWatcher runs only on role=all.
	// Wake delivery targets a sandbox daemon endpoint via the spawner. The
	// ingestor builds no Spawner at all (delivery is impossible; with the old
	// hubRole != "web" gate the ingestor started wake polling and panicked in
	// TriggerWakeup on the first actionable review). role=web does build a
	// Spawner, but N web replicas would each poll and deliver duplicate
	// wake-ups on every actionable review — multi-replica-safe wake delivery
	// is deferred to a follow-up issue, so the gate stays explicit here.
	//
	// Review #523: docs once claimed wake-up sweeps move to the ingestor —
	// they cannot (delivery needs a Spawner). Make the loss loud instead of
	// silent: any split-role process still carrying a non-zero wake
	// interval warns at startup that PR-review wake-ups are off.
	if hubRole != "all" && *wakeupInterval > 0 {
		if hubRole == "web" {
			log.Printf("WARNING: --role=web defers PR-review wake-up polling: N web replicas would each poll and deliver duplicate wake-ups (multi-replica-safe wake delivery is deferred to a follow-up issue); PR-review wake-ups are disabled in this split topology (run a --role=all hub to keep them)")
		} else {
			log.Printf("WARNING: --role=%s runs no PR-review wake-up polling: wake delivery needs a Spawner, which this role never builds; PR-review wake-ups are disabled in this split topology (run a --role=all hub to keep them)", hubRole)
		}
	}
	if *wakeupInterval > 0 && hubRole == "all" && spawner != nil {
		var fetcher *hub.GitHubReviewFetcher
		staticTok := strings.TrimSpace(*githubToken)
		switch {
		case githubAppTokenProvider != nil:
			fetcher = &hub.GitHubReviewFetcher{TokenProvider: githubAppTokenProvider}
			log.Printf("PR review wake-up watcher enabled via GitHub App %s (interval=%ds)", strings.TrimSpace(*githubAppID), *wakeupInterval)
		case staticTok != "":
			fetcher = &hub.GitHubReviewFetcher{Token: staticTok}
			log.Printf("PR review wake-up watcher enabled via static token (interval=%ds)", *wakeupInterval)
		default:
			log.Printf("PR review wake-up watcher disabled (no GitHub App or GITHUB_TOKEN configured)")
		}
		if fetcher != nil {
			watcher := hub.NewWakeWatcher(srv, fetcher, time.Duration(*wakeupInterval)*time.Second)
			stopWatcher := watcher.Start(context.Background())
			defer stopWatcher()
		}
	}

	httpHandler := http.Handler(srv.Routes())
	var internalSrv *http.Server
	if hubRole == "ingestor" {
		// Minimal writer surface (issue #520): the webhook receiver plus the
		// /healthz and /readyz probes — no UI, no /api, no /internal ingest,
		// no MCP, and no public/internal listener split.
		httpHandler = srv.IngestorRoutes()
	} else if internalAddrTrimmed != "" {
		// Split listener mode: public listener serves UI/API/WS only and
		// internal routes (/internal/*, /mcp) move to the private listener,
		// which also serves the /healthz and /readyz probes.
		httpHandler = srv.PublicRoutes()
		internalSrv = &http.Server{
			Addr:    internalAddrTrimmed,
			Handler: srv.InternalRoutes(),
		}
	}

	httpSrv := &http.Server{
		Addr:    *addr,
		Handler: httpHandler,
	}

	// In split mode the internal listener owns /internal/*, /mcp, /healthz
	// and /readyz. If it dies, the fail-fast must propagate to this main
	// goroutine so the non-zero exit is owned here — racing os.Exit from
	// the watcher goroutine against the public server's return and the
	// deferred clean shutdown below is not deterministic.
	var internalErrCh chan error
	if internalSrv != nil {
		internalErrCh = make(chan error, 1)
		startInternalWatcher(internalSrv, httpSrv, internalErrCh)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("session-hub shutting down: %v", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
		if internalSrv != nil {
			_ = internalSrv.Shutdown(ctx)
		}
		if spawner != nil {
			_ = spawner.CloseAll()
		}
		srv.ShutdownAutoRerun()
	}()

	if strings.ToLower(strings.TrimSpace(*authMode)) == "proxy-headers" {
		if len(authAllowedUsers) > 0 {
			log.Printf("auth: proxy-headers mode enabled (user-header=%s, email-header=%s, allowlist=%d, logout-url=%q)", *authUserHeader, *authEmailHeader, len(authAllowedUsers), *authLogoutURL)
		} else {
			log.Printf("auth: proxy-headers mode enabled (user-header=%s, email-header=%s)", *authUserHeader, *authEmailHeader)
		}
	}
	log.Printf("session-hub listening on %s (spawner=%s, hub-url=%s, public-url=%s)", *addr, *spawnerMode, hubBaseURL, strings.TrimSpace(*publicURL))
	if internalSrv != nil {
		log.Printf("session-hub internal listener listening on %s (/internal/*, /mcp, /healthz, /readyz)", internalAddrTrimmed)
	}
	serveErr := httpSrv.ListenAndServe()

	// The internal listener's death closes the public listener from the
	// watcher goroutine; the main goroutine owns the fail-fast exit so the
	// exit code cannot race the deferred clean shutdown. Bypass the
	// deferred spawner.CloseAll()/stopWatcher group on this path: the
	// internal listener is gone, so the process must not exit cleanly.
	if internalErr := awaitInternalFailure(internalErrCh); internalErr != nil {
		log.Printf("session-hub internal listener error: %v; exiting non-zero", internalErr)
		os.Exit(1)
	}

	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		log.Fatalf("http server error: %v", serveErr)
	}
}

// startInternalWatcher runs the internal listener on its own goroutine. If
// the internal listener dies with a non-shutdown error, it reports the
// error on internalErrCh and closes the public server (publicSrv) so the
// main flow unwinds and owns the non-zero exit. A clean shutdown of the
// internal listener is not an error: nothing is reported and the public
// server is left to its own shutdown path.
func startInternalWatcher(internalSrv, publicSrv *http.Server, internalErrCh chan<- error) {
	go func() {
		if err := internalSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			internalErrCh <- err
			_ = publicSrv.Close()
		}
	}()
}

// awaitInternalFailure non-blockingly reports a pending internal-listener
// error sent by startInternalWatcher. The send happens-before the public
// server is closed, so a non-nil return here means the internal listener
// died, regardless of ordering with the public server's return.
func awaitInternalFailure(internalErrCh <-chan error) error {
	if internalErrCh == nil {
		return nil
	}
	select {
	case err := <-internalErrCh:
		return err
	default:
		return nil
	}
}

// parseHubRole normalizes and validates the --role flag value (issue #520).
// The empty value (and the flag default) is "all": today's single-process
// behavior, unchanged. "web" and "ingestor" select the role-split startup
// paths; any other value is a startup error.
func parseHubRole(raw string) (string, error) {
	switch v := strings.ToLower(strings.TrimSpace(raw)); v {
	case "", "all":
		return "all", nil
	case "web":
		return "web", nil
	case "ingestor":
		return "ingestor", nil
	default:
		return "", fmt.Errorf("invalid --role=%q (want all, web or ingestor)", raw)
	}
}

// slackLLMEnabled reports whether the opt-in LLM-backed Slack features
// (issue #595: notifier Slackifier + inbound submit-intent routing) are
// enabled: both an endpoint and a model must be set. An empty endpoint (or
// an endpoint without a model) disables both — no goroutine work, no
// outbound HTTP, and the deterministic paths stay byte-for-byte unchanged.
func slackLLMEnabled(endpoint, model string) bool {
	return strings.TrimSpace(endpoint) != "" && strings.TrimSpace(model) != ""
}

// slackSocketEnabled reports whether the Slack Socket Mode inbound listener
// (issue #533) may run for this configuration: it needs the app token and a
// target channel, and never runs on --role=web (N web replicas would each
// open their own socket and duplicate every command; the single-replica
// role=all / role=ingestor tiers deliver each command exactly once).
func slackSocketEnabled(role, appToken, channel string) bool {
	return role != "web" && strings.TrimSpace(appToken) != "" && strings.TrimSpace(channel) != ""
}

// slackThreadRoutingWarning returns a startup warning for a Slack Socket
// Mode configuration (issue #533) where the inbound listener and the
// outbound notifier cannot share planner threads: the listener roots /plan
// threads in --slack-channel, and the notifier threads session events onto
// those roots via the shared notify.ThreadStore. If the notifier uses an
// incoming webhook (no bot token) it cannot reply in-thread at all, and if
// its channel differs, Slack rejects the foreign thread_ts and the
// notifier re-roots — overwriting the mapping and silently breaking
// planner-thread forwarding. Returns "" when the configuration is coherent
// (no notifier configured, or an aligned bot-token notifier channel).
func slackThreadRoutingWarning(listenerChannel, webhookURL, botToken, notifyChannel string) string {
	listenerChannel = strings.TrimSpace(listenerChannel)
	webhookURL = strings.TrimSpace(webhookURL)
	botToken = strings.TrimSpace(botToken)
	notifyChannel = strings.TrimSpace(notifyChannel)
	if botToken == "" && webhookURL == "" {
		return "" // no outbound notifier configured: nothing to collide with
	}
	if botToken == "" {
		return fmt.Sprintf("slack socket-mode listener enabled but the outbound notifier uses an incoming webhook (set --notify-slack-bot-token): webhooks cannot reply in-thread, so the notifier will re-root /plan threads posted in %q and overwrite the shared thread mapping, breaking planner-thread forwarding", listenerChannel)
	}
	if notifyChannel != "" && notifyChannel != listenerChannel {
		return fmt.Sprintf("slack socket-mode listener channel %q differs from --notify-slack-channel %q: the notifier posts session events in %q, cannot see the listener's /plan thread roots there, and will re-root them (Slack rejects the foreign thread_ts), breaking planner-thread forwarding; align the two channels", listenerChannel, notifyChannel, notifyChannel)
	}
	return ""
}

// buildK8sReadOnlySources wires the optional read-only Kubernetes surfaces
// shared by --role=all and --role=web (both serve the read API; the
// ingestor writer role never builds the k8s client at all, issue #520):
//
//   - Kubernetes event surface (issue #426): per-replica bounded in-memory
//     informer view behind GET /api/k8s-events. Opt-in only: empty
//     eventNamespaces keeps K8sEvents nil so installs gain no informer/RBAC
//     and the endpoint soft-disables.
//   - Read-only workload observer (issue #497): bounded apps/v1 informer
//     over configured Deployments/StatefulSets merged into the
//     board/deployments payloads. Opt-in only: empty deployWatch keeps
//     WorkloadSource nil so installs gain no informer or RBAC and the
//     payloads stay records-only.
//
// The returned stop func tears down any started informer.
func buildK8sReadOnlySources(clientset *kubernetes.Clientset, eventNamespaces, deployWatch string) (k8sEventsSource hub.K8sEventSource, workloadSource hub.WorkloadSource, stop func()) {
	var stoppers []func()
	var k8sEventNSs []string
	for _, ns := range strings.Split(eventNamespaces, ",") {
		if trimmed := strings.TrimSpace(ns); trimmed != "" {
			k8sEventNSs = append(k8sEventNSs, trimmed)
		}
	}
	if len(k8sEventNSs) > 0 {
		watcher := k8s.NewK8sEventWatcher(clientset, k8sEventNSs)
		k8sEventsSource = watcher
		stoppers = append(stoppers, watcher.Stop)
		log.Printf("kubernetes event surface enabled (GET /api/k8s-events, namespaces=%s)", strings.Join(watcher.Namespaces(), ","))
	}
	if raw := strings.TrimSpace(deployWatch); raw != "" {
		deploySpecs, werr := parseDeployWatchSpecs(raw)
		if werr != nil {
			log.Fatalf("invalid --k8s-deploy-watch: %v", werr)
		}
		if len(deploySpecs) > 0 {
			workloadWatcher := k8s.NewWorkloadWatcher(clientset, deploySpecs)
			workloadSource = workloadWatcher
			stoppers = append(stoppers, workloadWatcher.Stop)
			log.Printf("kubernetes deploy watch enabled (GET /api/deployments overlay, %d workload(s) in %s)", len(deploySpecs), strings.Join(workloadWatcher.Namespaces(), ","))
		}
	}
	return k8sEventsSource, workloadSource, func() {
		for i := len(stoppers) - 1; i >= 0; i-- {
			stoppers[i]()
		}
	}
}

// resolveTokenSigningKey normalizes the raw --token-signing-key value into
// the bytes handed to hub.Config. A whitespace-only value is treated as unset
// (nil key, i.e. legacy per-process tokens); any other value is used as raw
// bytes without trimming or decoding, so the startup length guard and the
// configured key always agree.
func resolveTokenSigningKey(raw string) []byte {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	return []byte(raw)
}

// defaultHubBaseURL derives the sandbox-facing hub base URL when --hub-url is
// unset: the internal listener in split mode (the only listener that serves
// /internal/*, /mcp, /healthz and /readyz), otherwise the public --addr.
func defaultHubBaseURL(publicAddr, internalAddr string) string {
	listenAddr := publicAddr
	if trimmed := strings.TrimSpace(internalAddr); trimmed != "" {
		listenAddr = trimmed
	}
	if strings.HasPrefix(listenAddr, ":") {
		return "http://127.0.0.1" + listenAddr
	}
	return "http://" + listenAddr
}

// validateInternalHubURL checks that an explicit --hub-url points at the
// internal listener in split mode (split mode + an explicit --hub-url must
// agree on the port). A hub URL whose effective port differs from the internal
// listener's port is a misconfiguration and is rejected at startup. Returns
// an error describing the mismatch; nil when the internal address cannot be
// parsed or the URL is consistent with the internal listener.
func validateInternalHubURL(hubBaseURL, internalAddr string) error {
	internalPort := addrPort(internalAddr)
	if internalPort == "" {
		// Cannot parse the internal addr; do not block startup.
		return nil
	}
	u, err := url.Parse(strings.TrimSpace(hubBaseURL))
	if err != nil {
		return fmt.Errorf("invalid --hub-url %q: %w", hubBaseURL, err)
	}
	if u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("--hub-url (%s) must be an http(s) URL; point at the internal listener", hubBaseURL)
	}
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}
	if port != "" && port != internalPort {
		return fmt.Errorf("--hub-url (%s) must point at the internal listener in split mode (port %s); got port %s", hubBaseURL, internalPort, port)
	}
	return nil
}

// defaultEgressGateCAConfigMap is the gate CA ConfigMap applied when
// --k8s-egress-gate-address is set but --k8s-egress-gate-ca-configmap is
// empty (issue #394 documented default; the flag itself defaults to "" so
// gate-off deploys carry no gate knobs and PodConfig.Validate treats the
// gate as off).
const defaultEgressGateCAConfigMap = "egress-gate-ca"

// validateStoreFlags validates the session-store flag selection: at most one
// of --gcs-bucket / --s3-bucket / --abs-container may be set (all empty falls
// back to --store-dir), and the auxiliary ABS flags require --abs-container
// so a partial ABS configuration fails fast instead of silently falling back
// to the ephemeral pod-local DirStore (PR #483 review finding).
func validateStoreFlags(gcsBucket, s3Bucket, absContainer, absAccountURL, absEndpoint string, absInsecureHTTP bool) error {
	if (gcsBucket != "" && (s3Bucket != "" || absContainer != "")) ||
		(s3Bucket != "" && absContainer != "") {
		return fmt.Errorf("--gcs-bucket, --s3-bucket and --abs-container are mutually exclusive; set at most one (all empty falls back to --store-dir)")
	}
	if absContainer == "" && (absAccountURL != "" || absEndpoint != "" || absInsecureHTTP) {
		return fmt.Errorf("--abs-account-url, --abs-endpoint and --abs-insecure-http require --abs-container (all empty falls back to --store-dir)")
	}
	return nil
}

// parseEgressGateFlags parses the --k8s-egress-gate-* flag family (issue
// #394) and enforces the all-or-nothing gate contract: an empty address
// leaves gating off and every knob must be empty too (a stray knob without
// an address fails fast instead of being silently dropped — the gate would
// otherwise stay off with no signal); a set address applies the documented
// CA ConfigMap (defaultEgressGateCAConfigMap) and token-audience
// (egresswire.DefaultEgressGateAudience) defaults to empty knobs, and
// requires at least one cluster resolver IP so the hub never renders a
// partially gated sandbox (dnsPolicy None with an empty
// dnsConfig.nameservers would leave pods with no resolver at all). The
// returned CA ConfigMap and audience are the values to use for
// k8s.PodConfig (all-empty with the address, so gate-off stays a no-op).
// Host:port and IPv4-literal shapes are re-validated by
// k8s.PodConfig.Validate on the pod config.
func parseEgressGateFlags(address, caConfigMap, audience, dnsServersRaw string) (dnsServers []string, ca, aud string, err error) {
	for _, s := range strings.Split(dnsServersRaw, ",") {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			dnsServers = append(dnsServers, trimmed)
		}
	}
	if strings.TrimSpace(address) == "" {
		if strings.TrimSpace(caConfigMap) != "" || strings.TrimSpace(audience) != "" || len(dnsServers) > 0 {
			return nil, "", "", fmt.Errorf("--k8s-egress-gate-address is empty (gate off) but gate knobs are set (--k8s-egress-gate-ca-configmap / --k8s-egress-gate-audience / --k8s-egress-gate-dns-servers): refusing to silently drop them; set --k8s-egress-gate-address to enable gating or clear the knobs")
		}
		return nil, "", "", nil // gate off: all knobs empty, render path ignores them
	}
	ca = strings.TrimSpace(caConfigMap)
	if ca == "" {
		ca = defaultEgressGateCAConfigMap
	}
	aud = strings.TrimSpace(audience)
	if aud == "" {
		aud = egresswire.DefaultEgressGateAudience
	}
	if len(dnsServers) == 0 {
		return nil, "", "", fmt.Errorf("--k8s-egress-gate-address is set but --k8s-egress-gate-dns-servers is empty: gating pins the pod resolver (dnsPolicy None), so at least one cluster resolver IPv4 literal is required")
	}
	return dnsServers, ca, aud, nil
}

// addrPort extracts the port from a listen address ("host:port", ":port",
// "[::]:port"). Returns "" when the address has no usable port.
func addrPort(addr string) string {
	_, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return ""
	}
	return port
}

// buildGitHubAppTokenProvider constructs the GitHub App installation token
// provider used both by GET /api/repos and (when polling is enabled) by the
// PR wake-up watcher. It returns nil when the GitHub App config is absent or
// unusable (UI works in free-text mode regardless); partial or invalid config
// is reported as a warning and yields no provider.
func buildGitHubAppTokenProvider(appID, installID, keyPath string) hub.TokenProvider {
	appID = strings.TrimSpace(appID)
	installID = strings.TrimSpace(installID)
	keyPath = strings.TrimSpace(keyPath)
	if appID == "" && installID == "" && keyPath == "" {
		return nil
	}
	if appID == "" || installID == "" || keyPath == "" {
		log.Printf("WARNING: incomplete GitHub App config (appID=%v, installationID=%v, keyPath=%v); /api/repos unavailable", appID != "", installID != "", keyPath != "")
		return nil
	}
	tp, err := hub.NewGitHubAppTokenProviderFromFile(appID, installID, keyPath, "")
	if err != nil {
		// Fail-open: a complete-but-unusable App config must not prevent
		// startup. /api/repos reports "not configured" and the wake-up
		// watcher falls back to the static token (or disables).
		log.Printf("WARNING: invalid GitHub App config: %v; /api/repos unavailable", err)
		return nil
	}
	return tp
}

// validateRepoScopeFlags fails fast at startup when --auth-repo-scope=true
// cannot be honored (issues #583/#584): enforcement without
// --auth-mode=proxy-headers would leave every request unauthenticated (and
// therefore every user unauthorized), and without the GitHub App
// installation token provider the authorizer fails closed for everyone.
// Refuse to boot misconfigured rather than run a hub whose authz silently
// denies (or, worse, cannot resolve identities).
func validateRepoScopeFlags(repoScope bool, authMode string, hasTokenProvider bool) error {
	if !repoScope {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(authMode), "proxy-headers") {
		return errors.New("--auth-repo-scope=true requires --auth-mode=proxy-headers (no authenticated identities to enforce repo scope against)")
	}
	if !hasTokenProvider {
		return errors.New("--auth-repo-scope=true requires the GitHub App installation token provider (--github-app-id, --github-app-installation-id and --github-app-private-key-path)")
	}
	return nil
}

// envDuration parses an optional duration env var, falling back to def.
// Logs a warning and falls back to def on an unparseable value.
func envInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Printf("WARNING: invalid %s %q (%v); using default %d", key, v, err, def)
		return def
	}
	return n
}

// envInt64 parses an optional int64 env var, falling back to def. Logs a
// warning and falls back to def on an unparseable value.
func envInt64(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		log.Printf("WARNING: invalid %s %q (%v); using default %d", key, v, err, def)
		return def
	}
	return n
}

// envBool parses an optional bool env var, falling back to def. Logs a
// warning and falls back to def on an unparseable value.
func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		log.Printf("WARNING: invalid %s %q (%v); using default %t", key, v, err, def)
		return def
	}
	return b
}

func envDuration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		log.Printf("WARNING: invalid %s %q (%v); using default %s", key, v, err, def)
		return def
	}
	return d
}

// newReconcileSweep bundles the two crash-reconcile sweeps behind one closure
// so the boot sweep and the periodic web sweep (startReconcileLoop) run the
// same pair: stranded "starting" rows are re-settled and interactive "active"
// rows whose sandbox is gone cluster-wide are downgraded, persisted and
// broadcast (issue #525 review). minAge is the grace window: > 0 skips rows
// updated inside it (a restarting web replica must not race a peer).
func newReconcileSweep(srv *hub.Server) func(minAge time.Duration) {
	return func(minAge time.Duration) {
		srv.ReconcileStartingSessions(minAge)
		srv.ReconcileActiveSandboxes(minAge)
	}
}

// webReconcileGrace is how old a "starting" session must be before a
// restarting role=web replica settles it (issue #525): within the window a
// peer replica may still be running the detached provisioning goroutine, so
// the sweep must not race it into a false paused.
const webReconcileGrace = 5 * time.Minute

// webReconcileSweepInterval is how often a role=web replica re-runs the
// grace-windowed reconcile sweep: a replica that crashes between the 201 and
// the provisioning goroutine flipping the session off "starting" would
// otherwise strand the row at "starting" indefinitely (no later boot happens
// to settle it), and a replica holding an exit watcher would never report the
// exit of its sandbox — so peers settle both on their next tick.
const webReconcileSweepInterval = time.Minute

// startReconcileLoop re-runs the reconcile sweep on a timer until stop is
// closed (issue #525 review): sweep is the boot-time sweep closure (both
// ReconcileStartingSessions and ReconcileActiveSandboxes), invoked with the
// grace window each tick.
func startReconcileLoop(sweep func(minAge time.Duration), interval, grace time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			sweep(grace)
		}
	}
}

// roleWiring bundles the role-dependent spawner/EgressGrant wiring: the
// Spawner (nil only for --role=ingestor), the k8s typed client (nil unless
// k8s mode with a spawner role; feeds the read-only event/deploy-watch
// informers), the per-session token lookups (k8s mode only), and the
// EgressGrant dynamic client + namespaces.
type roleWiring struct {
	spawner            hub.Spawner
	clientset          *kubernetes.Clientset
	tokenLookup        func(string) (string, bool)
	rpcTokenLookup     func(string) (string, bool)
	analystTokenLookup func(string) (string, bool)
	egressGrantClient  dynamic.Interface
	egressGrantNSs     []string
}

// buildSpawnerAndEgress wires the Spawner, token lookups and EgressGrant
// client per hub role (issues #520/#525). Both --role=all and --role=web
// build them: web is the stateless UI + interactive-session + live-proxy
// tier and serves POST /api/sessions, pause/close/fork/rejoin, the /s/{id}
// live proxy and the EgressGrant list/decision surface (the k8s PodSpawner +
// shared token signing key are stateless across replicas). Only
// --role=ingestor wires none: no Spawner, no k8s client, no grant decisions
// (it serves the webhook receiver + probes). buildK8sClients and
// buildPodConfig are called lazily — only in k8s mode for the spawner roles
// — so the role gates stay testable without a cluster.
func buildSpawnerAndEgress(
	role, mode string,
	localCfg hub.LocalSpawnerConfig,
	buildK8sClients func() (*kubernetes.Clientset, dynamic.Interface, error),
	buildPodConfig func() (k8s.PodConfig, error),
	onExit func(string),
	egressGrantNSRaw, defaultNamespace string,
) (roleWiring, error) {
	var w roleWiring
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "local":
		if role != "ingestor" {
			w.spawner = hub.NewLocalSpawner(localCfg)
		}
	case "k8s":
		if role == "ingestor" {
			// Writer role (issue #520): no spawner and no k8s client — the
			// ingestor serves only the webhook receiver + probes.
			break
		}
		clientset, dyn, cerr := buildK8sClients()
		if cerr != nil {
			return roleWiring{}, cerr
		}
		// EgressGrant escalation surface (issue #363): dynamic client sharing
		// the PodSpawner's rest config; the CRs are decoded as unstructured in
		// pkg/hub. Wired for role=all and role=web (issue #525); only the
		// ingestor skips it.
		w.clientset = clientset
		w.egressGrantClient = dyn
		for _, ns := range strings.Split(egressGrantNSRaw, ",") {
			if trimmed := strings.TrimSpace(ns); trimmed != "" {
				w.egressGrantNSs = append(w.egressGrantNSs, trimmed)
			}
		}
		if len(w.egressGrantNSs) == 0 {
			w.egressGrantNSs = []string{defaultNamespace} // default: the sandbox namespace, as before
		}
		podCfg, perr := buildPodConfig()
		if perr != nil {
			return roleWiring{}, perr
		}
		k8sSpawner := k8s.NewPodSpawner(clientset, podCfg, onExit)
		w.spawner = k8sSpawner
		w.tokenLookup = k8sSpawner.LookupToken
		// The daemon-RPC bearer is the per-session Secret's rpc-token key
		// (EGR-14a, issue #407): the archive-upload bearer no longer rides the
		// agent container, so the hub must not present it to pi-sessiond.
		w.rpcTokenLookup = k8sSpawner.LookupRPCToken
		w.analystTokenLookup = k8sSpawner.LookupAnalystToken
	default:
		return roleWiring{}, fmt.Errorf("unsupported --spawner=%q (want local or k8s)", mode)
	}
	return w, nil
}

// buildKubeRESTConfig resolves the in-cluster (or kubeconfig fallback) rest
// config shared by the typed clientset and the EgressGrant dynamic client
// (issue #363).
func buildKubeRESTConfig() (*rest.Config, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
		if err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func existingFile(path string) string {
	if st, err := os.Stat(path); err == nil && !st.IsDir() {
		return path
	}
	return ""
}

// deployWatchJSON is the JSON shape accepted by --k8s-deploy-watch: an
// array of entries (repo optional, taken from the map key in the map
// form) or a repo → entry map.
type deployWatchJSON struct {
	Repo        string `json:"repo,omitempty"`
	Environment string `json:"environment"`
	Namespace   string `json:"namespace"`
	Kind        string `json:"kind,omitempty"`
	Name        string `json:"name"`
}

// parseDeployWatchSpecs parses the --k8s-deploy-watch flag value (issue
// #497) into workload specs. Two forms are accepted:
//
//   - JSON: an array of {repo, environment, namespace, kind, name}
//     objects, or a map of repo → {environment, namespace, kind, name};
//   - comma-separated pairs of repo=env=ns/kind/name (kind defaults to
//     deployment when omitted from the pair, i.e. repo=env=ns/name).
//
// Entries missing required fields or carrying an unknown kind are
// rejected: a typo must fail at startup, not silently drop a watched
// workload.
func parseDeployWatchSpecs(raw string) ([]hub.WorkloadSpec, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.HasPrefix(raw, "[") || strings.HasPrefix(raw, "{") {
		return parseDeployWatchJSON(raw)
	}
	var specs []hub.WorkloadSpec
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.Split(entry, "=")
		if len(parts) != 3 {
			return nil, fmt.Errorf("entry %q: want repo=env=ns/kind/name", entry)
		}
		repo := strings.TrimSpace(parts[0])
		env := strings.TrimSpace(parts[1])
		target := strings.Split(parts[2], "/")
		kind := "deployment"
		if len(target) == 3 {
			kind = strings.TrimSpace(target[1])
		} else if len(target) != 2 {
			return nil, fmt.Errorf("entry %q: want repo=env=ns/kind/name (or repo=env=ns/name)", entry)
		}
		ns, name := strings.TrimSpace(target[0]), strings.TrimSpace(target[len(target)-1])
		spec, err := validateDeployWatchSpec(hub.WorkloadSpec{Repo: repo, Environment: env, Namespace: ns, Kind: kind, Name: name})
		if err != nil {
			return nil, fmt.Errorf("entry %q: %w", entry, err)
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

// parseDeployWatchJSON parses the JSON forms of --k8s-deploy-watch.
func parseDeployWatchJSON(raw string) ([]hub.WorkloadSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "{") {
		var byRepo map[string]deployWatchJSON
		if err := json.Unmarshal([]byte(trimmed), &byRepo); err != nil {
			return nil, fmt.Errorf("invalid JSON map: %w", err)
		}
		repos := make([]string, 0, len(byRepo))
		for repo := range byRepo {
			repos = append(repos, repo)
		}
		sort.Strings(repos)
		var specs []hub.WorkloadSpec
		for _, repo := range repos {
			entry := byRepo[repo]
			if strings.TrimSpace(entry.Repo) == "" {
				entry.Repo = repo
			}
			spec, err := validateDeployWatchSpec(toDeployWatchSpec(entry))
			if err != nil {
				return nil, fmt.Errorf("entry %q: %w", repo, err)
			}
			specs = append(specs, spec)
		}
		return specs, nil
	}
	var entries []deployWatchJSON
	if err := json.Unmarshal([]byte(trimmed), &entries); err != nil {
		return nil, fmt.Errorf("invalid JSON array: %w", err)
	}
	var specs []hub.WorkloadSpec
	for i, entry := range entries {
		spec, err := validateDeployWatchSpec(toDeployWatchSpec(entry))
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, err)
		}
		specs = append(specs, spec)
	}
	return specs, nil
}

func toDeployWatchSpec(e deployWatchJSON) hub.WorkloadSpec {
	kind := strings.ToLower(strings.TrimSpace(e.Kind))
	if kind == "" {
		kind = "deployment"
	}
	return hub.WorkloadSpec{Repo: e.Repo, Environment: e.Environment, Namespace: e.Namespace, Kind: kind, Name: e.Name}
}

// validateDeployWatchSpec normalizes and validates one parsed spec: repo,
// environment, namespace and name are required and kind must be
// deployment or statefulset.
func validateDeployWatchSpec(spec hub.WorkloadSpec) (hub.WorkloadSpec, error) {
	spec.Repo = strings.TrimSpace(spec.Repo)
	spec.Environment = strings.TrimSpace(spec.Environment)
	spec.Namespace = strings.TrimSpace(spec.Namespace)
	spec.Kind = strings.ToLower(strings.TrimSpace(spec.Kind))
	spec.Name = strings.TrimSpace(spec.Name)
	if spec.Repo == "" {
		return spec, fmt.Errorf("repo is required")
	}
	if spec.Environment == "" {
		return spec, fmt.Errorf("environment is required")
	}
	if spec.Namespace == "" {
		return spec, fmt.Errorf("namespace is required")
	}
	if spec.Name == "" {
		return spec, fmt.Errorf("name is required")
	}
	if spec.Kind != "deployment" && spec.Kind != "statefulset" {
		return spec, fmt.Errorf("unknown kind %q (want deployment or statefulset)", spec.Kind)
	}
	return spec, nil
}
