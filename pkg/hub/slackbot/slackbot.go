// Package slackbot implements the opt-in Slack Socket Mode inbound listener
// (issue #533): /plan, /solve, /fix, /create and /audit slash commands plus
// planner-thread reply forwarding and in-thread !solve/!fix/!create/!submit/
// !close/!release commands (issue #570: Slack never delivers slash commands
// typed inside a thread; #632 adds !close; #684 adds !release; #776 adds
// !pause), layered on the
// plumbing the outbound side already built
// (notify.ThreadStore reverse lookup, hub.DispatchClient, the GitHub App
// installation token provider, and the board comment shapes), plus
// reaction_added handling on planner issue-draft messages (issue #656:
// 👍 creates, ✅ creates+solves, ✖/👎 prompt the planner for feedback).
// The in-thread !release command (issue #684) cuts a GitHub release from a
// READY /audit thread through the shared hub release-creation core.
//
// The listener is fail-closed and inert by default: it runs only when a
// Socket Mode app token (xapp-…) and a target channel are configured, and
// every command is rejected with a "not authorized" reply unless the sender
// is in the SLACK_ALLOWED_USERS allowlist. Bot-originated events (bot_id /
// bot_message / any subtype) are ignored so the bot never talks to itself.
// Socket Mode is an outbound WebSocket dialed through apps.connections.open,
// so the listener needs no Ingress and no new egress beyond Slack's API host.
//
// Replies reuse the notifier's chat.postMessage transport (issue #531) and
// the notifier's thread-key conventions (session id for session threads,
// "pr:<repo>#<N>" for PR threads), so a session's later notify events thread
// under the root message this package posts.
package slackbot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Configuration defaults and bounds.
const (
	// DefaultSlackAPIBaseURL is the Slack Web API base the listener posts to
	// (chat.postMessage + apps.connections.open are appended); tests override
	// it via Config.SlackAPIBaseURL, mirroring the notify seam.
	DefaultSlackAPIBaseURL = "https://slack.com/api/"
	// DefaultGitHubAPIBaseURL is the GitHub REST API base the /solve and /fix
	// comment posts target; tests override it via Config.GitHubAPIBaseURL.
	DefaultGitHubAPIBaseURL = "https://api.github.com"
	// defaultHTTPTimeout bounds every outbound Slack/GitHub call.
	defaultHTTPTimeout = 15 * time.Second
	// defaultPromptRetryInterval / defaultPromptWaitTimeout bound the
	// /plan wait for the freshly spawned daemon to come up before the
	// initial prompt is dispatched.
	defaultPromptRetryInterval = 2 * time.Second
	defaultPromptWaitTimeout   = 2 * time.Minute
	// maxResponseBytes caps every response body the listener reads.
	maxResponseBytes int64 = 1 << 20
	// maxSeenKeys bounds the envelope-dedup map.
	maxSeenKeys = 8192
)

// repoPattern matches "owner/name" repo slugs (mirrors pkg/hub
// validBoardRepo; duplicated to avoid an export change in a hot file).
var repoPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// Dispatcher is the listener's view of the internal session dispatch
// surface: *hub.DispatchClient satisfies it (split mode posts to the web
// tier's internal listener, role=all runs in-process).
type Dispatcher interface {
	CreateSession(ctx context.Context, req hub.DispatchCreateRequest) (*sessions.Metadata, error)
	PromptSession(ctx context.Context, id, prompt string) error
	// ResumeSession resumes a paused session (issue #631): used by the
	// opt-in --slack-auto-resume path to bring a paused planner back before
	// re-delivering a thread reply.
	ResumeSession(ctx context.Context, id string) error
	// CloseSession closes a session (issue #632): the in-thread !close
	// command ends the session linked to the thread (active or paused).
	CloseSession(ctx context.Context, id string) error
	// PauseSession pauses a session (issue #776): the in-thread !pause
	// command parks the session linked to the thread (pause-to-zero) so a
	// later thread reply resumes it.
	PauseSession(ctx context.Context, id string) error
}

// TokenProvider mints GitHub API tokens; *hub.GitHubAppTokenProvider
// satisfies it. A nil provider leaves /solve and /fix disabled (they reply
// with a clear error), while /plan and thread forwarding keep working.
type TokenProvider interface {
	Token(ctx context.Context) (string, error)
}

// DraftSubmitter is the listener's view of the planner draft-chain
// submission surface (issue #594): *hub.Server satisfies it via
// SubmitPlannerDrafts. mode is "", "solve" or "queue". A nil submitter
// leaves the in-thread !submit command disabled with a clear error.
type DraftSubmitter interface {
	SubmitPlannerDrafts(ctx context.Context, sessionID, mode string) ([]hub.PlannerDraftSubmission, error)
}

// Config configures a Listener. AppToken and Channel are required for the
// listener to be enabled at all — New returns (nil, nil) otherwise (the
// feature is fully inert: no goroutine, no outbound traffic). An empty
// AllowedUsers list keeps the listener running but rejects every command
// with "not authorized" (fail-closed). Dispatch is required. Threads
// defaults to a fresh in-memory store; wire the notifier's store
// (notify.NewMemoryThreadStore or the Postgres-backed one) so /plan roots
// and notify events share one mapping.
type Config struct {
	// AppToken is the Socket Mode app token (xapp-…). A secret: never logged.
	AppToken string
	// BotToken is the bot token (xoxb-…) used for chat.postMessage replies;
	// optional (error replies then fall back to the slash command's
	// response_url, which needs no token). A secret: never logged.
	BotToken string
	// Channel is the Slack channel (ID or #name) that /plan root messages
	// post to (SLACK_CHANNEL).
	Channel string
	// AllowedUsers is the comma-separated Slack member-ID allowlist
	// (SLACK_ALLOWED_USERS). Empty = every command is rejected.
	AllowedUsers string
	// UserMap is the comma-separated Slack member-ID → GitHub login mapping
	// (SLACK_USER_MAP), e.g. "U0123ABC:alice,U0456DEF:bob". Neither side is a
	// secret (same plaintext precedent as AllowedUsers). Malformed entries
	// (missing colon, empty member-ID or login) fail New so the
	// misconfiguration surfaces at startup, not at the first command.
	UserMap string
	// ReactionActions is the comma-separated Slack shortcode → action mapping
	// for reaction_added events on planner issue-draft messages (issue
	// #656), e.g. "+1=create-issue,white_check_mark=create-and-solve,
	// x=request-feedback,-1=request-feedback" (SLACK_REACTION_ACTIONS).
	// Shortcodes are bare Slack names (no colons); actions are the fixed enum
	// create-issue | create-and-solve | request-feedback, so the mapping
	// cannot escalate beyond the three wired actions. Malformed entries
	// (missing "=", an empty side, or an unknown action) fail New, exactly
	// like the UserMap parse. Empty/unset = DefaultReactionActions.
	ReactionActions string
	// Authorizer enforces per-user GitHub repository permissions when set
	// (the --auth-repo-scope=true wiring): mapped senders must hold at least
	// PermRead (read commands) or PermWrite (solve/fix/create/thread-reply)
	// on the target repo, and unmapped senders are denied every command.
	// Nil = repo-scope enforcement off — today's allowlist-only behavior,
	// zero regression for existing deployments.
	Authorizer hub.RepoAuthorizer
	// SessionRepo resolves a session's repo from its id (wired to
	// hub.Server.SessionRepo); the planner-thread reply gate checks
	// PermWrite+ on the mapped session's repo. Required (fail-closed denial)
	// for thread-reply forwarding when enforcement is on.
	SessionRepo func(ctx context.Context, sessionID string) (string, bool)
	// AuditReleaseTarget is the audit-release gate (issue #684): resolves
	// the repo of a session that qualifies as an in-thread release target —
	// a pre-release audit session with a READY verdict (wired to
	// hub.Server.AuditReleaseTarget, which enforces both in one call). Nil
	// or a ("", false) result leaves the in-thread !release command failing
	// closed with a clear in-thread error.
	AuditReleaseTarget func(ctx context.Context, sessionID string) (string, bool)
	// PublicURL is the hub public base URL; session deep links render as
	// <publicURL>/#s/<id> (the notifier's link format).
	PublicURL string
	// Threads persists the (channel, root ts) ↔ key mapping. Should be the
	// same store instance the notifier uses. Nil = a private in-memory store
	// (thread correlation then only covers this listener's own roots).
	Threads notify.ThreadStore
	// Dispatch creates/prompt sessions (required when enabled).
	Dispatch Dispatcher
	// AutoResume opts into paused-session auto-resume (issue #631): when a
	// planner-thread reply hits the hub's paused 409 (session_inactive), the
	// listener resumes the session and delivers the prompt through the
	// daemon-wait retry loop instead of only replying with the resume link.
	// Any resume failure falls back to the resume-link reply. False (the
	// default) = today's behavior, byte-for-byte.
	AutoResume bool
	// Tokens mints GitHub App installation tokens for /solve and /fix
	// comments; nil disables those two commands with a clear error.
	Tokens TokenProvider
	// DraftSubmitter submits a planner session's drafted issue chain for
	// the in-thread !submit command (issue #594); nil disables !submit
	// with a clear error.
	DraftSubmitter DraftSubmitter
	// ReleaseCreator creates a GitHub release + tag with the given API token
	// for the in-thread !release command (issue #684); wired to
	// hub.Server.CreateRelease so the Slack and web paths share one tested
	// core. Nil disables !release with a clear error.
	ReleaseCreator func(ctx context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseResult, error)
	// ReleaseDispatcher performs the dispatch-aware release cut (issue
	// #723): wired to hub.Server.CutRelease, it runs the repo's release
	// workflow (workflow_dispatch) when the repo has one — instead of
	// creating a GitHub Release the repo's own release automation never
	// runs for — and otherwise delegates to the same CreateRelease core.
	// Takes precedence over ReleaseCreator when both are set; nil keeps the
	// pre-#723 direct-create behavior.
	ReleaseDispatcher func(ctx context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseCutResult, error)
	// TagExists reports whether the tag already exists for repo with the
	// given API token (wired to hub.Server.TagExists, a GET on
	// /git/ref/tags/{tag}; issue #755). The in-thread !release command
	// consults it after a failed tag-first cut (hub.ErrTagCutFailure) to
	// recognize a cut whose response was lost, mirroring ReleaseExists.
	// Nil = no existence check (the failed cut stays retriable).
	TagExists func(ctx context.Context, token, repo, tag string) bool
	// ReleaseExists reports whether a release already exists for repo+tag
	// with the given API token (wired to hub.Server.ReleaseExists, a GET on
	// /releases/tags/{tag}). The in-thread !release command consults it after
	// a failed create to recognize a cut whose response was lost (timeout
	// after the POST landed, or a decode failure) instead of failing retries
	// with the raw upstream error. Nil = no existence check (the failed
	// create stays retriable).
	ReleaseExists func(ctx context.Context, token, repo, tag string) bool
	// ReleasePublisher publishes the release_created hub event after a
	// successful !release cut (issue #685): wired to
	// hub.Server.PublishReleaseCreated with the audit session id and
	// origin "slack", so the hub event stream records the cut and the
	// notifier threads/skips it like any other release_created event. Nil =
	// no publication (the in-thread confirmation is unchanged).
	ReleasePublisher func(repo, tag, htmlURL, sessionID, origin string)
	// ReleaseWatchArmer arms the release watch (issue #850) for tag-first
	// !release cuts (cut.Tagged and the tag-recovery branch), which publish
	// no release_created event and so cannot arm through
	// ReleasePublisher: wired to hub.Server.ArmReleaseWatchForCut with the
	// audit session id and the cut tag. Nil = disabled (unchanged behavior).
	ReleaseWatchArmer func(repo, tag, sessionID string)
	// Natural-language submit-intent routing (issue #595): LLMEndpoint is
	// an OpenAI-compatible base URL (…/v1; /chat/completions is appended)
	// and LLMModel the model name; LLMToken is a bearer secret (never
	// logged, never quoted in errors). Empty endpoint (or endpoint without
	// model) = routing disabled: forwardThreadReply is unchanged and issues
	// no outbound calls. DraftRegistry lists a session's drafted issues and
	// DraftSelector submits selected ones (both *hub.Server); either nil
	// also disables the routing.
	LLMEndpoint   string
	LLMModel      string
	LLMToken      string
	LLMClient     *http.Client // overrides the classifier client (tests); zero = intentLLMTimeout
	DraftRegistry PlannerDraftReader
	DraftSelector DraftSubsetSubmitter
	// Task-backed reaction resolution (issue #699): TaskNotifications
	// resolves a reacted Slack draft message back to its hub-owned TaskStore
	// task through the task_notifications receipts the notifier's task
	// fan-out records. TaskSubmitter submits one such task. Both are wired
	// to srv.Dispatch() (*hub.DispatchClient) in cmd/session-hub/slack.go;
	// TaskNotifications nil = reaction resolution stays on the pre-#699
	// transcript seam-key path.
	TaskNotifications TaskNotificationResolver
	TaskSubmitter     TaskSubmitter
	// LatestTag resolves a repo's newest known release tag (the same
	// semver-aware value the board reports; issue #578). Nil or a
	// ("", false) result leaves /audit on HEAD-scope naming.
	LatestTag func(repo string) (string, bool)
	// Users augments the static UserMap for unified Slack→GitHub identity
	// (issue #870): for a sender with no static mapping entry,
	// Users.LookupBySlack is consulted for the resolved GitHub login, which
	// is stamped onto /plan and /audit session creates' Author and used by
	// the repo-scope authCheck as its identity resolver; store-resolved
	// readonly senders are also denied the session-creating commands here
	// (the trusted internal dispatch path carries no browser identity, so
	// the hub-side readonly gate is inert for them). Nil = the static
	// UserMap alone (today's behavior).
	Users SlackUserResolver
	// SlackAPIBaseURL overrides the Slack Web API base (tests).
	SlackAPIBaseURL string
	// GitHubAPIBaseURL overrides the GitHub API base (tests).
	GitHubAPIBaseURL string
	// HTTPClient overrides the outbound client (tests); the default carries
	// defaultHTTPTimeout.
	HTTPClient *http.Client
	// PromptRetryInterval / PromptWaitTimeout bound the /plan wait for the
	// daemon to come up; zero = the defaults above.
	PromptRetryInterval time.Duration
	PromptWaitTimeout   time.Duration
	// Logf redirects logs (tests); nil = log.Printf.
	Logf func(format string, args ...any)
}

// SlackUserResolver is the hub user-store resolution seam for unified
// Slack→GitHub identity (issue #870): state.MemoryUserStore /
// state.PostgresUserStore (hub.Config.Users) satisfy it. A missing or
// failed lookup is not an error here — the listener simply falls back to
// no attribution. Genuine store errors are logged and the readonly gate
// fails open with that log as the only trace (issue #882).
type SlackUserResolver interface {
	LookupBySlack(ctx context.Context, slackUserID string) (*state.User, error)
}

// Listener is the inbound Slack command handler. Start launches the single
// socket-mode goroutine; all command handling happens either on that
// goroutine (fast acks) or on short-lived per-command goroutines.
type Listener struct {
	appToken   string
	botToken   string
	channel    string
	allowed    map[string]bool
	userMap    map[string]string
	users      SlackUserResolver
	authorizer hub.RepoAuthorizer
	// sessionRepo resolves a session's repo from its id (thread-reply gate).
	sessionRepo func(ctx context.Context, sessionID string) (string, bool)
	// auditReleaseTarget is the !release audit+READY gate (issue #684).
	auditReleaseTarget func(ctx context.Context, sessionID string) (string, bool)
	// releaseCreator creates releases for the in-thread !release command
	// (issue #684); nil leaves !release disabled.
	releaseCreator func(ctx context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseResult, error)
	// releaseDispatcher performs the dispatch-aware !release cut (issue
	// #723); takes precedence over releaseCreator when set.
	releaseDispatcher func(ctx context.Context, token string, req hub.ReleaseRequest) (hub.ReleaseCutResult, error)
	// tagExists checks whether the tag already exists (issue #755); consulted
	// after a failed tag-first cut to recognize a lost-response cut. Nil = no
	// check (a failed cut stays retriable).
	tagExists func(ctx context.Context, token, repo, tag string) bool
	// releaseExists checks whether a release already exists for repo+tag;
	// consulted after a failed create to recognize a lost-response cut
	// (issue #684 review). Nil = no check (a failed create stays retriable).
	releaseExists func(ctx context.Context, token, repo, tag string) bool
	// releasePublisher publishes the release_created hub event after a
	// successful !release cut (issue #685); nil = no publication.
	releasePublisher func(repo, tag, htmlURL, sessionID, origin string)
	// releaseWatchArmer arms the release watch for tag-first cuts (issue
	// #961), which publish no release_created event; nil = disabled.
	releaseWatchArmer func(repo, tag, sessionID string)
	publicURL         string
	threads           notify.ThreadStore
	dispatch          Dispatcher
	autoResume        bool
	tokens            TokenProvider
	drafts            DraftSubmitter
	// reactionActions maps Slack reaction shortcodes to the wired reaction
	// actions (issue #656); written once in New, read-only after.
	reactionActions map[string]string
	// intent-router state (issue #595): written once in New, read-only after.
	// Empty llmURL = routing disabled (no outbound calls).
	llmURL        string
	llmModel      string
	llmToken      string // bearer secret: never logged, never quoted in errors
	llmClient     *http.Client
	draftReader   PlannerDraftReader
	draftSelector DraftSubsetSubmitter
	// Task-backed reaction seams (issue #699); both nil = seam-key path only.
	taskNotifications TaskNotificationResolver
	taskSubmitter     TaskSubmitter
	latestTag         func(repo string) (string, bool)
	chatURL           string // chat.postMessage endpoint
	openURL           string // apps.connections.open endpoint
	githubURL         string // GitHub API base (comments are appended)
	client            *http.Client

	retryEvery  time.Duration
	waitTimeout time.Duration
	logf        func(string, ...any)

	// baseBackoff is the first reconnect backoff (doubles to a cap); a test
	// seam so the reconnect path is exercised quickly.
	baseBackoff time.Duration

	// minHealthy overrides the connection lifetime after which the
	// reconnect backoff resets (zero = minHealthyConn); a test seam.
	minHealthy time.Duration

	// seenMu guards the redelivery-dedup set (Slack retries unacked
	// envelopes). seenOrder tracks insertion order so eviction drops the
	// oldest envelope ids first (FIFO): the newest ids always survive.
	seenMu    sync.Mutex
	seen      map[string]bool
	seenOrder []string

	// releaseMu guards the recent-!release ledger (issue #684 review):
	// "repo|tag" -> claimed/cut entry, making !release idempotent within a
	// short window so a repeated or racing invocation cannot race a second
	// GitHub create for the same tag. releaseCutOrder tracks insertion
	// order for bounded FIFO eviction, like the envelope-dedup set.
	releaseMu       sync.Mutex
	releaseCuts     map[string]releaseCutEntry
	releaseCutOrder []string

	// releaseNow overrides the ledger clock (zero = time.Now); a test seam
	// so the dedup window is exercised quickly.
	releaseNow func() time.Time
}

// New validates the configuration and builds a Listener. It returns
// (nil, nil) when the listener is disabled (no app token or no channel):
// callers must then start nothing, so an unconfigured deployment issues no
// goroutine and no outbound traffic. An error (never quoting the app token)
// means a misconfigured-but-enabled listener.
func New(cfg Config) (*Listener, error) {
	appToken := strings.TrimSpace(cfg.AppToken)
	channel := strings.TrimSpace(cfg.Channel)
	if appToken == "" || channel == "" {
		// Inert: missing Socket Mode app token or target channel.
		return nil, nil
	}
	if cfg.Dispatch == nil {
		return nil, errors.New("slackbot: Dispatch is required")
	}
	base := strings.TrimSpace(cfg.SlackAPIBaseURL)
	if base == "" {
		base = DefaultSlackAPIBaseURL
	}
	if bu, err := url.Parse(base); err != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
		return nil, errors.New("slackbot: SlackAPIBaseURL must be an absolute http(s) URL")
	}
	ghBase := strings.TrimSpace(cfg.GitHubAPIBaseURL)
	if ghBase == "" {
		ghBase = DefaultGitHubAPIBaseURL
	}
	if bu, err := url.Parse(ghBase); err != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
		return nil, errors.New("slackbot: GitHubAPIBaseURL must be an absolute http(s) URL")
	}
	retryEvery := cfg.PromptRetryInterval
	if retryEvery <= 0 {
		retryEvery = defaultPromptRetryInterval
	}
	waitTimeout := cfg.PromptWaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = defaultPromptWaitTimeout
	}
	logf := cfg.Logf
	if logf == nil {
		logf = log.Printf
	}
	threads := cfg.Threads
	if threads == nil {
		threads = notify.NewMemoryThreadStore(notify.DefaultThreadTTL)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	allowed := map[string]bool{}
	for _, u := range strings.Split(cfg.AllowedUsers, ",") {
		if u = strings.TrimSpace(u); u != "" {
			allowed[u] = true
		}
	}
	// Slack member-ID → GitHub login map (issue #584): strict parsing so a
	// malformed entry (missing colon or an empty side) fails at startup.
	userMap := map[string]string{}
	for _, entry := range strings.Split(cfg.UserMap, ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		uid, login, found := strings.Cut(entry, ":")
		uid, login = strings.TrimSpace(uid), strings.TrimSpace(login)
		if !found || uid == "" || login == "" {
			return nil, fmt.Errorf("slackbot: invalid UserMap entry %q (want slackMemberId:githubLogin pairs)", entry)
		}
		userMap[uid] = login
	}
	if cfg.Authorizer != nil && len(userMap) == 0 {
		// Fail-closed, but flag the footgun: with enforcement on and no
		// mapping, every allowlisted sender is denied every command.
		logf("slackbot: WARNING: repo-scope enforcement is enabled but no Slack user→GitHub login map is configured; every command will be denied")
	}
	// Reaction shortcode → action map (issue #656): strict parsing like the
	// UserMap, so a malformed entry (missing "=", an empty side, or an
	// unknown action) fails at startup. Empty/unset = the built-in defaults.
	reactionSpec := strings.TrimSpace(cfg.ReactionActions)
	if reactionSpec == "" {
		reactionSpec = DefaultReactionActions
	}
	reactionActions, rerr := parseReactionActions(reactionSpec)
	if rerr != nil {
		return nil, rerr
	}
	base = strings.TrimRight(base, "/")
	// Intent-router LLM (issue #595): opt-in and inert unless both an
	// endpoint and a model are configured (both features fail open to the
	// deterministic paths when unset).
	var llmURL, llmModel, llmToken string
	var llmClient *http.Client
	if endpoint := strings.TrimSpace(cfg.LLMEndpoint); endpoint != "" {
		if model := strings.TrimSpace(cfg.LLMModel); model != "" {
			if bu, berr := url.Parse(endpoint); berr != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
				// Degrade, do not abort (issue #595 review): the router is an
				// opt-in add-on, so one bad endpoint typo must not silence the
				// whole listener — disable just the routing, like the
				// endpoint-without-model case below.
				logf("slackbot: WARNING: LLMEndpoint %q is not an absolute http(s) URL; submit-intent routing disabled", endpoint)
			} else {
				llmURL = strings.TrimRight(endpoint, "/") + "/chat/completions"
				llmModel = model
				llmToken = strings.TrimSpace(cfg.LLMToken)
				llmClient = cfg.LLMClient
				if llmClient == nil {
					llmClient = &http.Client{Timeout: intentLLMTimeout}
				}
			}
		} else {
			logf("slackbot: LLMEndpoint set without LLMModel; submit-intent routing disabled")
		}
	}
	if (cfg.DraftRegistry == nil) != (cfg.DraftSelector == nil) {
		// Half-wired intent routing is inert but worth flagging (issue #595).
		logf("slackbot: WARNING: submit-intent routing needs both DraftRegistry and DraftSelector; one is missing, routing disabled")
	}
	return &Listener{
		appToken:           appToken,
		botToken:           strings.TrimSpace(cfg.BotToken),
		channel:            channel,
		allowed:            allowed,
		userMap:            userMap,
		users:              cfg.Users,
		authorizer:         cfg.Authorizer,
		sessionRepo:        cfg.SessionRepo,
		auditReleaseTarget: cfg.AuditReleaseTarget,
		releaseCreator:     cfg.ReleaseCreator,
		releaseDispatcher:  cfg.ReleaseDispatcher,
		tagExists:          cfg.TagExists,
		releaseExists:      cfg.ReleaseExists,
		releasePublisher:   cfg.ReleasePublisher,
		releaseWatchArmer:  cfg.ReleaseWatchArmer,
		reactionActions:    reactionActions,
		publicURL:          strings.TrimRight(strings.TrimSpace(cfg.PublicURL), "/"),
		threads:            threads,
		dispatch:           cfg.Dispatch,
		autoResume:         cfg.AutoResume,
		tokens:             cfg.Tokens,
		drafts:             cfg.DraftSubmitter,
		llmURL:             llmURL,
		llmModel:           llmModel,
		llmToken:           llmToken,
		llmClient:          llmClient,
		draftReader:        cfg.DraftRegistry,
		draftSelector:      cfg.DraftSelector,
		taskNotifications:  cfg.TaskNotifications,
		taskSubmitter:      cfg.TaskSubmitter,
		latestTag:          cfg.LatestTag,
		chatURL:            base + "/chat.postMessage",
		openURL:            base + "/apps.connections.open",
		githubURL:          strings.TrimRight(ghBase, "/"),
		client:             client,
		retryEvery:         retryEvery,
		waitTimeout:        waitTimeout,
		logf:               logf,
		baseBackoff:        time.Second,
		seen:               map[string]bool{},
		releaseCuts:        map[string]releaseCutEntry{},
	}, nil
}

// Start launches the socket-mode connection loop. Call once, only on a
// non-nil Listener (New returns nil for the disabled configuration).
func (l *Listener) Start(ctx context.Context) {
	go l.run(ctx)
}

// githubLoginFor maps a Slack member ID to its configured GitHub login
// (Config.UserMap). ok is false when the sender has no mapping — callers
// with repo-scope enforcement on treat an unmapped sender as unauthorized.
func (l *Listener) githubLoginFor(userID string) (string, bool) {
	login, ok := l.userMap[userID]
	return login, ok
}

// storeUser resolves the sender's UserStore row via LookupBySlack
// (issue #870 unified Slack→GitHub identity); nil when no store is
// configured or the sender is absent — store-only resolution is an
// augmentation, never a hard dependency.
//
// Failure mode (issue #882, deliberate): a genuine store error (e.g. a
// Postgres blip) fails OPEN with a log — the same treatment as the auth
// middleware twin — so attribution falls back to no author and readonlyDeny
// passes the sender through un-gated, but the fail-open decision leaves a
// trace instead of being indistinguishable from a healthy empty lookup.
// state.ErrUserNotFound is a normal absence, not an error worth logging.
func (l *Listener) storeUser(ctx context.Context, userID string) *state.User {
	if l.users == nil {
		return nil
	}
	u, err := l.users.LookupBySlack(ctx, userID)
	if err != nil {
		if !errors.Is(err, state.ErrUserNotFound) {
			// Fail-open with signal: this also means the readonly gate below
			// is silently inert for the duration of the store outage.
			l.logf("slackbot: storeUser %s: user store lookup failed (readonly gate and attribution degrade open): %v", userID, err)
		}
		return nil
	}
	return u
}

// authorLogin resolves the invoking member's GitHub login: the static
// Config.UserMap entry first, then the optional Users store
// (LookupBySlack). "" when neither resolves — the session then carries no
// author, exactly like an unmapped sender today.
func (l *Listener) authorLogin(ctx context.Context, userID string) string {
	if login, ok := l.githubLoginFor(userID); ok {
		return login
	}
	if u := l.storeUser(ctx, userID); u != nil {
		return u.GitHubLogin
	}
	return ""
}

// readonlyDeny enforces the hub-level readonly role on the session-
// creating Slack commands (issue #870): the trusted internal dispatch
// path carries no browser identity, so the hub's readonly session gate is
// inert here and the listener checks the role itself. Only senders the
// UserStore knows carry a role — static-map-only senders have no hub role
// row and pass unchanged (backward compatible with the pre-UserStore
// behavior).
//
// Failure mode (issue #882, deliberate): the gate fails OPEN on a store
// error (availability-first, matching the auth middleware's role
// resolution), with storeUser logging the error so the ungated window is
// observable. Fail-closed was considered and rejected: a transient store
// blip would deny /plan and /audit to every sender, and the hub-side
// readonly gate still applies to browser-originated creates.
func (l *Listener) readonlyDeny(ctx context.Context, userID string) string {
	if u := l.storeUser(ctx, userID); u != nil && u.Role == state.UserRoleReadOnly {
		return "not authorized: your hub role is readonly"
	}
	return ""
}

// authCheck is the fail-closed per-user repo-scope gate (issue #584), run
// after the allowlist gate and before any session creation, thread record,
// or GitHub call. With no Authorizer configured (repo-scope enforcement
// off) it always allows and reports no login. Identity resolution
// (issue #870) uses the SAME resolver as session Author attribution — the
// static Config.UserMap first, then the optional Users store
// (LookupBySlack) — so a store-only sender is authorized against its
// resolved GitHub login instead of being denied as unmapped while still
// getting Author attribution. With enforcement on: an unresolved sender is
// denied every command ("no GitHub login mapped"), and a resolved sender
// must hold at least minPerm on repo or the reply is the existence-hiding
// "not authorized for <repo>".
func (l *Listener) authCheck(ctx context.Context, userID, repo string, minPerm hub.RepoPermission) (login, deny string) {
	if l.authorizer == nil {
		return "", ""
	}
	login = l.authorLogin(ctx, userID)
	if login == "" {
		return "", "not authorized: no GitHub login mapped for your Slack user"
	}
	return login, l.checkRepoPermission(ctx, login, repo, minPerm)
}

// checkRepoPermission verifies login's GitHub permission on repo is at
// least minPerm. An unresolvable repo fails closed with a generic denial
// (nothing repo-shaped to reveal); a determined denial reveals only the
// repo the caller already named.
func (l *Listener) checkRepoPermission(ctx context.Context, login, repo string, minPerm hub.RepoPermission) string {
	if !validRepo(repo) {
		return "not authorized"
	}
	owner, name, _ := strings.Cut(repo, "/")
	perm, allowed := l.authorizer.AuthorizeRepo(ctx, login, owner, name)
	if !allowed || perm < minPerm {
		return "not authorized for " + repo
	}
	return ""
}

// slashPayload is the slash-command envelope payload (Socket Mode delivers
// slash commands as envelope type "slash_commands").
type slashPayload struct {
	UserID      string          `json:"user_id"`
	Command     json.RawMessage `json:"command"`
	Text        string          `json:"text"`
	ChannelID   string          `json:"channel_id"`
	ThreadTS    string          `json:"thread_ts"`
	ResponseURL string          `json:"response_url"`
}

// messageEvent is the message-event envelope payload.
type messageEvent struct {
	BotID      string `json:"bot_id"`
	Subtype    string `json:"subtype"`
	User       string `json:"user"`
	Channel    string `json:"channel"`
	ThreadTS   string `json:"thread_ts"`
	TS         string `json:"ts"`
	Text       string `json:"text"`
	BotMessage string `json:"bot_message"`
}

// commandName extracts the slash-command name ("/plan" → "plan") from the
// payload's command field, which Slack delivers either as a string or as an
// object depending on the app registration.
func commandName(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimPrefix(strings.TrimSpace(s), "/")
	}
	var obj struct {
		Name       string `json:"name"`
		CallbackID string `json:"callback_id"`
		Title      string `json:"title"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	for _, v := range []string{obj.Name, obj.CallbackID, obj.Title} {
		if v = strings.TrimPrefix(strings.TrimSpace(v), "/"); v != "" {
			return v
		}
	}
	return ""
}

// handleEnvelope processes one Socket Mode envelope: parse, dedup, ack, and
// route. It runs on the connection goroutine and returns promptly — the
// slow work (session creation, GitHub posts) runs on per-command
// goroutines. ack writes the envelope response (a slash-command ack nests
// the ephemeral response_type/text under "payload" for the immediate reply
// Slack requires within 3s). Envelopes without an envelope_id ("hello")
// are never acked.
func (l *Listener) handleEnvelope(ctx context.Context, raw []byte, ack func(v any)) {
	var env struct {
		Type       string          `json:"type"`
		EnvelopeID string          `json:"envelope_id"`
		Payload    json.RawMessage `json:"payload"`
	}
	if json.Unmarshal(raw, &env) != nil {
		return
	}
	// Dedup Slack redeliveries (an ack lost to a dropped connection can make
	// Slack resend the same envelope).
	if env.EnvelopeID != "" {
		l.seenMu.Lock()
		if l.seen[env.EnvelopeID] {
			l.seenMu.Unlock()
			// Redelivery: side effects already ran exactly once, but Slack
			// still has the envelope outstanding — ack it so it stops being
			// retried until its retry budget runs out.
			ack(map[string]any{"envelope_id": env.EnvelopeID})
			return
		}
		if len(l.seen) >= maxSeenKeys {
			// FIFO eviction: drop the oldest envelope id so the newest ids
			// always survive. A wholesale reset would discard recent ids and
			// let an in-flight redelivery re-run side effects (duplicate
			// GitHub comments / planner prompts).
			delete(l.seen, l.seenOrder[0])
			l.seenOrder = l.seenOrder[1:]
		}
		l.seen[env.EnvelopeID] = true
		l.seenOrder = append(l.seenOrder, env.EnvelopeID)
		l.seenMu.Unlock()
	}
	// ackEnvelope sends the envelope response. Envelopes without an
	// envelope_id ("hello" frames) must NOT be acked: the response would
	// carry an empty envelope_id, which Slack rejects.
	ackEnvelope := func(v any) {
		if env.EnvelopeID != "" {
			ack(v)
		}
	}
	switch env.Type {
	case "hello", "interactive":
		// hello: connection established (nothing to do — and no envelope_id
		// to ack). interactive: not used by the v1 command set.
		ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
	case "slash_commands":
		var sp slashPayload
		if json.Unmarshal(env.Payload, &sp) != nil {
			ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
			return
		}
		// Slash-command acks must nest the response under "payload"
		// ({"envelope_id": …, "payload": {"response_type": …, "text": …}}):
		// a top-level response_type/text is ignored by Slack, so the
		// user-visible ephemeral reply would never render.
		slashAck := func(text string) {
			ackEnvelope(map[string]any{
				"envelope_id": env.EnvelopeID,
				"payload":     map[string]any{"response_type": "ephemeral", "text": text},
			})
		}
		name := commandName(sp.Command)
		switch {
		case !l.allowed[sp.UserID]:
			// Fail-closed: an empty allowlist lands here too.
			l.logf("slackbot: rejecting /%s from non-allowlisted user", name)
			slashAck("not authorized")
		case name != "plan" && name != "solve" && name != "fix" && name != "create" && name != "audit":
			slashAck("unknown command; supported: /plan, /solve, /fix, /create, /audit")
		default:
			// Ack immediately (Slack's 3s deadline): the async work below
			// reports progress via the root thread / response_url.
			slashAck("/" + name + ": working on it…")
			go l.runSlashCommand(ctx, sp, name)
		}
	case "events_api":
		// Socket Mode wraps Events API payloads: the inner event lives
		// under payload.event (there is no top-level "message" envelope).
		// The event's own "type" discriminator routes it (issue #656):
		// "reaction_added" goes to the reaction handler, "message" keeps
		// today's path, and any other type (reaction_removed,
		// app_mention, …) is acked and ignored.
		var wrapper struct {
			Event json.RawMessage `json:"event"`
		}
		if json.Unmarshal(env.Payload, &wrapper) != nil || len(wrapper.Event) == 0 {
			ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
			return
		}
		var evType struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(wrapper.Event, &evType) != nil || evType.Type == "" {
			// Malformed or type-less event: ack (no prior dispatch existed for
			// it either) and drop.
			ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
			return
		}
		ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
		if evType.Type == "reaction_added" {
			var re reactionEvent
			if json.Unmarshal(wrapper.Event, &re) != nil {
				return
			}
			go l.runReaction(ctx, re)
			return
		}
		if evType.Type != "message" {
			return // reaction_removed and every other event type: acked and inert
		}
		var ev messageEvent
		if json.Unmarshal(wrapper.Event, &ev) != nil {
			return
		}
		if isBotMessage(ev) {
			return // no self-talk loops
		}
		if !l.allowed[ev.User] {
			return
		}
		// In-thread !solve/!fix/!create/!submit/!close/!release/!pause
		// (issues #570/#594/#632/#684/#776): Slack blocks slash commands in threads, so
		// these commands are typed as plain messages here. Everything else
		// keeps forwarding as a planner prompt.
		if action, text, ok := bangCommand(ev.Text); ok {
			go l.runBangCommand(ctx, ev, action, text)
			return
		}
		go l.forwardThreadReply(ctx, ev)
	default:
		// Unknown envelope type: ack it so Slack stops retrying (an
		// unacked envelope is redelivered until its retry budget runs out).
		ackEnvelope(map[string]any{"envelope_id": env.EnvelopeID})
	}
}

// bangCommand extracts an in-thread "!solve"/"!fix"/"!create"/"!submit"/
// "!close"/"!release"/"!pause" command from message text
// (issues #570/#594/#632/#684/#776): the first whitespace-delimited token
// must be exactly one of the seven; any other text (including
// "!createish"/"!closey"/"!releasy"/"!pausey") is a plain planner prompt.
func bangCommand(text string) (action, rest string, ok bool) {
	text = strings.TrimSpace(text)
	cmd, rest := text, ""
	if i := strings.IndexAny(text, " \t\n"); i >= 0 {
		cmd, rest = text[:i], strings.TrimSpace(text[i:])
	}
	switch cmd {
	case "!solve":
		return "solve", rest, true
	case "!fix":
		return "fix", rest, true
	case "!create":
		return "create", rest, true
	case "!submit":
		return "submit", rest, true
	case "!close":
		return "close", rest, true
	case "!release":
		return "release", rest, true
	case "!pause":
		return "pause", rest, true
	}
	return "", "", false
}

// runBangCommand implements the in-thread !solve/!fix/!create/!submit/
// !close/!release/!pause message commands: the same pipelines the slash
// commands use (!solve/!fix share runSolveFix; !create uses runCreate;
// !submit uses runSubmit; !close uses runClose; !release uses runRelease;
// !pause uses runPause). Message events
// carry no response_url, so failure notices post into the thread via
// postChat (mirroring forwardThreadReply's reply helper) instead of an
// ephemeral reply.
func (l *Listener) runBangCommand(ctx context.Context, ev messageEvent, action, text string) {
	threadTS := ev.ThreadTS
	if threadTS == "" {
		threadTS = ev.TS
	}
	fail := func(msg string) {
		if _, _, perr := l.postChat(ctx, map[string]any{"channel": ev.Channel, "thread_ts": threadTS, "text": msg}); perr != nil {
			l.logf("slackbot: !%s error reply failed: %v", action, perr)
		}
	}
	switch action {
	case "create":
		l.runCreate(ctx, ev.User, ev.Channel, threadTS, text, fail)
	case "submit":
		l.runSubmit(ctx, ev.User, ev.Channel, threadTS, text, fail)
	case "close":
		l.runClose(ctx, ev.User, ev.Channel, threadTS, fail)
	case "release":
		l.runRelease(ctx, ev.User, ev.Channel, threadTS, text, fail)
	case "pause":
		l.runPause(ctx, ev.User, ev.Channel, threadTS, fail)
	default:
		l.runSolveFix(ctx, ev.User, ev.Channel, threadTS, action, text, fail)
	}
}

// isBotMessage reports whether a message event is bot-originated (app bot
// messages carry bot_id; legacy integrations carry bot_message; subtypes are
// non-user events like channel_join/bot_message).
func isBotMessage(ev messageEvent) bool {
	return ev.BotID != "" || ev.BotMessage != "" || ev.Subtype != ""
}

// runSlashCommand dispatches one allowlisted slash command.
func (l *Listener) runSlashCommand(ctx context.Context, sp slashPayload, name string) {
	switch name {
	case "plan":
		l.runPlan(ctx, sp, strings.TrimSpace(sp.Text))
	case "solve", "fix":
		l.runSolveFix(ctx, sp.UserID, sp.ChannelID, sp.ThreadTS, name, strings.TrimSpace(sp.Text), func(msg string) {
			l.replyEphemeral(ctx, sp, msg)
		})
	case "create":
		l.runCreate(ctx, sp.UserID, sp.ChannelID, sp.ThreadTS, strings.TrimSpace(sp.Text), func(msg string) {
			l.replyEphemeral(ctx, sp, msg)
		})
	case "audit":
		l.runAudit(ctx, sp, strings.TrimSpace(sp.Text))
	}
}

// runPlan implements /plan <repo> <prompt>: post the root message in the
// configured channel, create a planner session, record the (channel, root ts)
// ↔ session mapping under the notifier's session-key convention (before the
// daemon wait, so notified events in that window can never orphan the
// /plan root), wait for the daemon and send the initial prompt, then reply
// in-thread with the deep link.
func (l *Listener) runPlan(ctx context.Context, sp slashPayload, args string) {
	i := strings.IndexAny(args, " \t\n")
	if i <= 0 {
		l.replyEphemeral(ctx, sp, "usage: /plan <repo> <prompt> (repo as owner/name)")
		return
	}
	repo, prompt := args[:i], strings.TrimSpace(args[i:])
	if !validRepo(repo) || prompt == "" {
		l.replyEphemeral(ctx, sp, "usage: /plan <repo> <prompt> (repo as owner/name)")
		return
	}
	if deny := l.readonlyDeny(ctx, sp.UserID); deny != "" {
		l.logf("slackbot: /plan denied for user=%s: %s", sp.UserID, deny)
		l.replyEphemeral(ctx, sp, deny)
		return
	}
	if _, deny := l.authCheck(ctx, sp.UserID, repo, hub.PermRead); deny != "" {
		l.logf("slackbot: /plan denied for repo %s: %s", repo, deny)
		l.replyEphemeral(ctx, sp, deny)
		return
	}
	// Issue #664: the root posts the same "*Issue Planning* — <prompt> —
	// <repo>" header the root-summary tracker's chat.update refresh renders
	// (shared helper, so the two paths cannot drift). The tracker can only
	// re-derive the prompt from the stored session name, so both render from
	// the SAME one-line prompt line: oneLine(prompt, notify.SlackPlanPromptCap)
	// goes into the posted header AND into the stored name ("Slack /plan: " +
	// the line — keeping the token the origin guards and the hub UI key on).
	// The caps must match the helper's prompt cap or long prompts would make
	// the first chat.update rewrite the root.
	promptLine := oneLine(prompt, notify.SlackPlanPromptCap)
	rootChannel, rootTS, err := l.postChat(ctx, map[string]any{
		"channel": l.channel,
		"text":    notify.SlackPlanRootHeader(promptLine, repo),
	})
	if err != nil {
		l.logf("slackbot: /plan root post failed: %v", err)
		l.replyEphemeral(ctx, sp, "could not start planning: "+err.Error())
		return
	}
	name := "Slack /plan: " + promptLine
	meta, err := l.dispatch.CreateSession(ctx, hub.DispatchCreateRequest{Name: name, Repo: repo, Kind: "planner", Origin: hub.DispatchOriginSlack, Author: l.authorLogin(ctx, sp.UserID)})
	if err != nil {
		l.logf("slackbot: /plan session create failed for %s: %v", repo, err)
		l.replyEphemeral(ctx, sp, "could not create planner session: "+err.Error())
		return
	}
	if meta == nil {
		// Defensive: a (nil, nil) create must not panic the command goroutine.
		l.logf("slackbot: /plan session create returned no metadata for %s", repo)
		l.replyEphemeral(ctx, sp, "could not create planner session: empty response")
		return
	}
	id := meta.SessionID
	// Record the mapping before the daemon wait: the notifier can emit a
	// notified event as soon as the session exists, and its Lookup miss would
	// post its own root whose recordThread Put could land after and overwrite
	// this one (session-key convention: the key IS the session id). Recorded
	// regardless of the prompt outcome. The invoking member rides the row
	// (issue #786): a later needs-attention stall @-mentions the human whose
	// /plan started the conversation.
	if perr := l.threads.Put(ctx, id, rootChannel, rootTS, sp.UserID); perr != nil {
		l.logf("slackbot: /plan thread record failed for %s: %v", id, perr)
	}
	promptErr := l.waitForDaemonAndPrompt(ctx, id, prompt)
	text := "Session: " + l.sessionLink(id)
	if promptErr != nil {
		l.logf("slackbot: /plan initial prompt failed for %s: %v", id, promptErr)
		text += "\n⚠️ initial prompt failed: " + promptErr.Error()
	}
	if _, _, perr := l.postChat(ctx, map[string]any{"channel": rootChannel, "thread_ts": rootTS, "text": text}); perr != nil {
		l.logf("slackbot: /plan in-thread link reply failed for %s: %v", id, perr)
	}
}

// waitForDaemonAndPrompt sends the initial prompt once the freshly spawned
// daemon is live: retryable only while DispatchError.StartupTransient holds
// — 503 (prompting is unavailable on this replica), 502 (daemon not
// reachable yet: the hub's connect failure while pi-sessiond has not bound
// its port, or the daemon's own pre-delivery write failure — the prompt
// never reached pi), or a hub 409 with the endpoint_pending code (the
// spawner has no endpoint yet) — on PromptRetryInterval until
// PromptWaitTimeout; any other error (or the timeout) is returned.
// Fail-fast on everything StartupTransient rejects: a daemon-answered error
// (the daemon_answered code — e.g. its 504 pi-ack timeout, where pi may
// already be executing the prompt, or its paused/closed 409 guard) and a
// hub paused/closed 409 (the session_inactive code) are not retried, so a
// prompt already delivered is never duplicated and a terminal session never
// burns the wait window. Accepted caveat on 502: the hub's transport 502
// cannot cleanly distinguish connect-refused (pre-delivery) from a
// reset/timeout after the request may have been delivered, so a retry can
// duplicate the initial prompt in that rare delivered-then-lost case; it
// only targets the startup-window failure (daemon not yet bound) this loop
// exists for. If duplication must be impossible, the hub transport path
// needs a distinct typed error for "connect refused before delivery".
func (l *Listener) waitForDaemonAndPrompt(ctx context.Context, id, prompt string) error {
	deadline := time.Now().Add(l.waitTimeout)
	for {
		err := l.dispatch.PromptSession(ctx, id, prompt)
		if err == nil {
			return nil
		}
		var de *hub.DispatchError
		if errors.As(err, &de) && de.StartupTransient() && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(l.retryEvery):
			}
			continue
		}
		return err
	}
}

// runAudit implements /audit <owner/repo> [extra guidance]: the Slack twin
// of the UI's pre-release audit modal (issue #578). It resolves the latest
// tag via the Config.LatestTag seam (""/absent → HEAD-scope naming), posts
// the root message, creates the planner session under the exact name the UI
// keys on ("Pre-release audit (<tag>..HEAD)" / "Pre-release audit (HEAD)"),
// records the thread mapping before the daemon wait (runPlan's ordering),
// delivers the mirrored audit prompt via waitForDaemonAndPrompt, and replies
// in-thread with the deep link. No GitHub writes, so no Tokens requirement.
func (l *Listener) runAudit(ctx context.Context, sp slashPayload, args string) {
	const usage = "usage: /audit <owner/repo> [extra guidance]"
	repo, guidance := args, ""
	if i := strings.IndexAny(args, " \t\n"); i >= 0 {
		repo, guidance = args[:i], strings.TrimSpace(args[i:])
	}
	if repo == "" || !validRepo(repo) {
		l.replyEphemeral(ctx, sp, usage)
		return
	}
	if deny := l.readonlyDeny(ctx, sp.UserID); deny != "" {
		l.logf("slackbot: /audit denied for user=%s: %s", sp.UserID, deny)
		l.replyEphemeral(ctx, sp, deny)
		return
	}
	if _, deny := l.authCheck(ctx, sp.UserID, repo, hub.PermRead); deny != "" {
		l.logf("slackbot: /audit denied for repo %s: %s", repo, deny)
		l.replyEphemeral(ctx, sp, deny)
		return
	}
	lastTag := ""
	if l.latestTag != nil {
		if tag, ok := l.latestTag(repo); ok {
			lastTag = strings.TrimSpace(tag)
		}
	}
	name := "Pre-release audit (HEAD)"
	if lastTag != "" {
		name = fmt.Sprintf("Pre-release audit (%s..HEAD)", lastTag)
	}
	rootChannel, rootTS, err := l.postChat(ctx, map[string]any{
		"channel": l.channel,
		// Shared audit-root render (issue #665): bold header, plain
		// repo and version range — the same text the notifier's
		// chat.update root refresh renders for audit sessions.
		"text": notify.AuditRootText(name, repo),
	})
	if err != nil {
		l.logf("slackbot: /audit root post failed: %v", err)
		l.replyEphemeral(ctx, sp, "could not start the audit: "+err.Error())
		return
	}
	prompt := auditPromptText(repo, lastTag)
	if guidance != "" {
		prompt += "\n\nAdditional guidance: " + guidance
	}
	meta, err := l.dispatch.CreateSession(ctx, hub.DispatchCreateRequest{Name: name, Repo: repo, Kind: "planner", Origin: hub.DispatchOriginSlack, Author: l.authorLogin(ctx, sp.UserID)})
	if err != nil {
		l.logf("slackbot: /audit session create failed for %s: %v", repo, err)
		l.replyEphemeral(ctx, sp, "could not create audit session: "+err.Error())
		return
	}
	if meta == nil {
		l.logf("slackbot: /audit session create returned no metadata for %s", repo)
		l.replyEphemeral(ctx, sp, "could not create audit session: empty response")
		return
	}
	id := meta.SessionID
	// Record the mapping before the daemon wait, mirroring runPlan: a
	// notified event in that window must never orphan the /audit root. The
	// invoking member rides the row (issue #786).
	if perr := l.threads.Put(ctx, id, rootChannel, rootTS, sp.UserID); perr != nil {
		l.logf("slackbot: /audit thread record failed for %s: %v", id, perr)
	}
	promptErr := l.waitForDaemonAndPrompt(ctx, id, prompt)
	text := "Session: " + l.sessionLink(id)
	if promptErr != nil {
		l.logf("slackbot: /audit initial prompt failed for %s: %v", id, promptErr)
		text += "\n⚠️ initial prompt failed: " + promptErr.Error()
	}
	if _, _, perr := l.postChat(ctx, map[string]any{"channel": rootChannel, "thread_ts": rootTS, "text": text}); perr != nil {
		l.logf("slackbot: /audit in-thread link reply failed for %s: %v", id, perr)
	}
}

// runSolveFix implements /solve, /fix and their in-thread !solve/!fix
// message forms: resolve the target (explicit <repo>#<n> [guidance], or
// bare in-thread via the reverse thread lookup), enforce PermWrite+ on the
// *resolved* repo (not the requester's assumption, issue #584), then post
// the board-shaped comment ("/solve" or "/fix" + optional guidance) through
// the GitHub App installation token and reply in-thread with the comment
// URL. fail delivers user-facing error notices: the slash path replies
// ephemerally via response_url, the message-event path posts into the
// thread (no response_url exists there).
func (l *Listener) runSolveFix(ctx context.Context, userID, channel, threadTS, action, text string, fail func(string)) {
	if l.tokens == nil {
		fail("/" + action + " requires a GitHub App installation token (none is configured on this hub)")
		return
	}
	if channel == "" {
		channel = l.channel
	}
	repo, num, guidance, err := l.resolveTarget(ctx, channel, threadTS, action, text)
	if err != nil {
		fail(err.Error())
		return
	}
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: /%s denied for repo %s: %s", action, repo, deny)
		fail(deny)
		return
	}
	body := "/" + action
	if guidance != "" {
		body += "\n" + guidance
	}
	// Attribution (issue #584): when the sender maps to a GitHub login,
	// name them in the GitHub-facing payload so downstream PR attribution
	// reflects the human who asked. Append rather than prepend: in-repo
	// workflow gates match startsWith(body, "/solve") / startsWith(body, "/fix"),
	// so the command token must stay first.
	if login, mapped := l.githubLoginFor(userID); mapped && login != "" {
		body += fmt.Sprintf("\n\nRequested by @%s via Slack.", login)
	}
	tok, err := l.tokens.Token(ctx)
	if err != nil {
		l.logf("slackbot: /%s token mint failed: %v", action, err)
		fail("could not mint a GitHub App token: " + err.Error())
		return
	}
	var comment struct {
		HTMLURL string `json:"html_url"`
	}
	if err := l.githubPostComment(ctx, tok, repo, num, body, &comment); err != nil {
		l.logf("slackbot: /%s comment post failed for %s#%d: %v", action, repo, num, err)
		fail("github comment failed: " + err.Error())
		return
	}
	payload := map[string]any{"channel": channel, "text": comment.HTMLURL}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: /%s comment-url reply failed: %v", action, err)
	}
}

// runCreate implements /create and its in-thread !create message form:
// resolve the target repo (explicit <owner/repo> first token, or the
// pr:/issue-correlated thread via the reverse lookup), split the remaining
// text into a title (first non-empty line) and an optional body (the rest),
// open the issue with POST /repos/<repo>/issues, and reply with the new
// issue's html_url in-thread (message form) or ephemerally on errors (slash
// form), reusing runSolveFix's payload shape. fail delivers user-facing
// error notices: the slash path replies ephemerally via response_url, the
// message-event path posts into the thread (no response_url exists there).
func (l *Listener) runCreate(ctx context.Context, userID, channel, threadTS, text string, fail func(string)) {
	const usage = "usage: !create <owner/repo> <title\u2026>, or run it inside a pr:/issue-correlated thread"
	if l.tokens == nil {
		fail("/create requires a GitHub App installation token (none is configured on this hub)")
		return
	}
	if channel == "" {
		channel = l.channel
	}
	repo := ""
	text = strings.TrimSpace(text)
	if text != "" {
		first, rest := text, ""
		if i := strings.IndexAny(text, " \t\n"); i >= 0 {
			first, rest = text[:i], strings.TrimSpace(text[i:])
		}
		if validRepo(first) {
			repo, text = first, rest
		}
	}
	if repo == "" {
		if threadTS == "" || l.threads == nil {
			fail(usage)
			return
		}
		key, _, lerr := l.targetThreadKey(ctx, channel, threadTS)
		if lerr != nil {
			fail("thread lookup failed: " + lerr.Error())
			return
		}
		// Only pr:/issue:/repo#N-shaped keys are a repo target; a
		// session-keyed thread (a /plan root) has no target key, so it
		// falls to usage.
		r, _, ok := parseRepoKey(key)
		if !ok {
			fail(usage)
			return
		}
		repo = r
	}
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: /create denied for repo %s: %s", repo, deny)
		fail(deny)
		return
	}
	lines := strings.Split(text, "\n")
	i := 0
	for i < len(lines) && strings.TrimSpace(lines[i]) == "" {
		i++
	}
	if i == len(lines) {
		fail(usage)
		return
	}
	title := strings.TrimSpace(lines[i])
	body := strings.TrimSpace(strings.Join(lines[i+1:], "\n"))
	tok, err := l.tokens.Token(ctx)
	if err != nil {
		l.logf("slackbot: /create token mint failed: %v", err)
		fail("could not mint a GitHub App token: " + err.Error())
		return
	}
	var issue struct {
		HTMLURL string `json:"html_url"`
	}
	if err := l.githubCreateIssue(ctx, tok, repo, title, body, &issue); err != nil {
		l.logf("slackbot: /create issue create failed for %s: %v", repo, err)
		fail("github issue create failed: " + err.Error())
		return
	}
	payload := map[string]any{"channel": channel, "text": issue.HTMLURL}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: /create issue-url reply failed: %v", err)
	}
}

// runSubmit implements the in-thread !submit [solve|queue] command
// (issue #594): resolve the planner session from the thread mapping (only
// session-keyed /plan threads qualify), enforce PermWrite+ on the session's
// repo (issue #584), then submit its drafted issue chain through the
// DraftSubmitter seam in dependency order — rewriting
// "Depends on: <title>" lines to real issue numbers, linking each issue to
// the session, publishing issue_created, and dispatching "/solve" (mode
// "solve") or the queued-solve label (mode "queue") per the argument. The
// reply summarizes the created issues in-thread.
func (l *Listener) runSubmit(ctx context.Context, userID, channel, threadTS, text string, fail func(string)) {
	const usage = "usage: !submit [solve|queue], run inside a /plan thread with drafted issue drafts"
	if l.drafts == nil {
		fail("!submit requires the hub's planner draft submission surface (not configured on this hub)")
		return
	}
	mode := strings.TrimSpace(text)
	switch mode {
	case "", "solve", "queue":
	default:
		fail(usage)
		return
	}
	if threadTS == "" || l.threads == nil {
		fail(usage)
		return
	}
	if channel == "" {
		channel = l.channel
	}
	key, ok, err := l.threads.LookupByThread(ctx, channel, threadTS)
	if err != nil {
		fail("thread lookup failed: " + err.Error())
		return
	}
	if !ok {
		fail(usage)
		return
	}
	// Only session-keyed threads qualify: pr:/issue:/repo#N keys are
	// notification roots, not planner sessions (same filter as
	// forwardThreadReply).
	if strings.HasPrefix(key, "pr:") || strings.HasPrefix(key, "issue:") || strings.Contains(key, "#") {
		fail("!submit only works inside a /plan session thread")
		return
	}
	// Repo-scope gate (issue #584): !submit creates issues and (in solve mode)
	// dispatches the solve automation with the hub's GitHub App token, so it
	// requires PermWrite+ on the session's repo — fail closed when the repo
	// cannot be resolved, exactly like forwardThreadReply. With no Authorizer
	// configured authCheck always allows (repo-scope enforcement off).
	repo := ""
	if l.sessionRepo != nil {
		repo, _ = l.sessionRepo(ctx, key)
	}
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: !submit denied for session %s: %s", key, deny)
		fail(deny)
		return
	}
	subs, err := l.drafts.SubmitPlannerDrafts(ctx, key, mode)
	var b strings.Builder
	for _, sub := range subs {
		fmt.Fprintf(&b, "\u2713 #%d %s \u2014 %s%s\n", sub.IssueNumber, slackEscape(sub.Title), sub.HTMLURL, submitSuffix(sub))
	}
	if err != nil {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString("\u26a0\ufe0f " + slackEscape(err.Error()))
		fail(b.String())
		return
	}
	if b.Len() == 0 {
		fail("no issues were submitted")
		return
	}
	payload := map[string]any{"channel": channel, "text": strings.TrimRight(b.String(), "\n")}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: !submit summary reply failed: %v", err)
	}
}

// runClose implements the in-thread !close command (issue #632): resolve
// the planner session from the thread mapping (only session-keyed /plan
// threads qualify), enforce PermWrite+ on the session's repo (same gate as
// !submit), then close the session through the dispatch surface — the close
// core works for active and paused sessions alike — and reply in-thread
// with the session deep link. Unknown sessions surface the hub's not-found
// error in-thread.
func (l *Listener) runClose(ctx context.Context, userID, channel, threadTS string, fail func(string)) {
	const usage = "usage: !close, run inside a /plan session thread"
	if threadTS == "" || l.threads == nil {
		fail(usage)
		return
	}
	if channel == "" {
		channel = l.channel
	}
	key, ok, err := l.threads.LookupByThread(ctx, channel, threadTS)
	if err != nil {
		fail("thread lookup failed: " + err.Error())
		return
	}
	if !ok {
		fail(usage)
		return
	}
	// Only session-keyed threads qualify: pr:/issue:/repo#N keys are
	// notification roots, not planner sessions (same filter as runSubmit).
	if strings.HasPrefix(key, "pr:") || strings.HasPrefix(key, "issue:") || strings.Contains(key, "#") {
		fail("!close only works inside a /plan session thread")
		return
	}
	// Repo-scope gate (issue #584): closing ends the session's GitHub-facing
	// work, so require PermWrite+ on the session's repo — fail closed when
	// the repo cannot be resolved, exactly like runSubmit. With no Authorizer
	// configured authCheck always allows (repo-scope enforcement off).
	repo := ""
	if l.sessionRepo != nil {
		repo, _ = l.sessionRepo(ctx, key)
	}
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: !close denied for session %s: %s", key, deny)
		fail(deny)
		return
	}
	if err := l.dispatch.CloseSession(ctx, key); err != nil {
		l.logf("slackbot: !close failed for session %s: %v", key, err)
		fail("could not close the session: " + err.Error())
		return
	}
	l.logf("slackbot: closed session %s", key)
	payload := map[string]any{"channel": channel, "text": "✅ Closed the session: " + l.sessionLink(key)}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: !close confirmation reply failed: %v", err)
	}
}

// runPause implements the in-thread !pause command (issue #776): resolve
// the planner session from the thread mapping (only session-keyed /plan
// threads qualify), enforce PermWrite+ on the session's repo (same gate as
// !close), then pause the session through the dispatch surface — the pause
// core parks active sessions (pause-to-zero) and is idempotent for
// already-paused ones — and reply in-thread with the session deep link plus
// the resume hint the auto-resume setting allows. Unknown sessions surface
// the hub's not-found error in-thread.
func (l *Listener) runPause(ctx context.Context, userID, channel, threadTS string, fail func(string)) {
	const usage = "usage: !pause, run inside a /plan session thread"
	if threadTS == "" || l.threads == nil {
		fail(usage)
		return
	}
	if channel == "" {
		channel = l.channel
	}
	key, ok, err := l.threads.LookupByThread(ctx, channel, threadTS)
	if err != nil {
		fail("thread lookup failed: " + err.Error())
		return
	}
	if !ok {
		fail(usage)
		return
	}
	// Only session-keyed threads qualify: pr:/issue:/repo#N keys are
	// notification roots, not planner sessions (same filter as runClose).
	if strings.HasPrefix(key, "pr:") || strings.HasPrefix(key, "issue:") || strings.Contains(key, "#") {
		fail("!pause only works inside a /plan session thread")
		return
	}
	// Repo-scope gate (issue #584): pausing parks the session's GitHub-facing
	// work, so require PermWrite+ on the session's repo — fail closed when
	// the repo cannot be resolved, exactly like runClose. With no Authorizer
	// configured authCheck always allows (repo-scope enforcement off).
	repo := ""
	if l.sessionRepo != nil {
		repo, _ = l.sessionRepo(ctx, key)
	}
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: !pause denied for session %s: %s", key, deny)
		fail(deny)
		return
	}
	if err := l.dispatch.PauseSession(ctx, key); err != nil {
		l.logf("slackbot: !pause failed for session %s: %v", key, err)
		fail("could not pause the session: " + err.Error())
		return
	}
	l.logf("slackbot: paused session %s", key)
	text := "\u23f8\ufe0f Paused the session: " + l.sessionLink(key)
	if l.autoResume {
		text += " — reply here later and I'll resume it"
	} else {
		text += " — reply here later for the resume link"
	}
	payload := map[string]any{"channel": channel, "text": text}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: !pause confirmation reply failed: %v", err)
	}
}

// submitSuffix renders the per-draft follow-up verdict for one submission
// (issue #594 review), shared by runSubmit and the #595 intent-router
// confirmation so both paths surface the actual per-draft outcome —
// including QueueLabelFailed (issue created but NOT on the queued-solve
// queue) and BlockedBy (issue #732: the /solve dispatch was refused — on
// either the reuse re-dispatch branch or the first-dispatch create branch) —
// instead of a success line that hides an unqueued or undelivered dispatch.
// A gated create that DID land on the queued-solve queue (BlockedBy + Queued,
// issue #833) reports the automatic dispatch instead of "re-run !submit".
func submitSuffix(sub hub.PlannerDraftSubmission) string {
	var b strings.Builder
	switch {
	case sub.BlockedBy != "":
		if sub.Queued && !sub.QueueLabelFailed {
			// Freshly-created, dependency-gated issue that DID land on the
			// queued-solve queue (issue #833): auto-unblock dispatches /solve
			// automatically once the blockers close — telling the user to re-run
			// !submit would be inaccurate and invites a duplicate manual dispatch.
			b.WriteString(" \u00b7 \u23f3 /solve blocked \u2014 deps not done: " + slackEscape(sub.BlockedBy) + " \u2014 queued: will dispatch automatically when blockers close")
		} else {
			// Dependency gate (issue #732) refused the /solve dispatch — re-dispatch
			// or unqueued create-branch block: name the blockers and keep the
			// manual re-run guidance.
			b.WriteString(" \u00b7 \u26a0\ufe0f /solve blocked \u2014 deps not done: " + slackEscape(sub.BlockedBy) + "; re-run !submit after they close")
			if sub.QueueLabelFailed {
				// The create-branch dispatch can carry both flags (tasksubmit.go sets
				// BlockedBy AND QueueLabelFailed when applyQueuedSolveLabel fails on a
				// gated create): surface the unqueued outcome instead of silently
				// dropping it (#737 review).
				b.WriteString("; \u26a0\ufe0f queued-solve label failed \u2014 issue created but NOT queued; add the label or re-run !submit")
			}
		}
	case sub.Reused:
		b.WriteString(" \u00b7 already submitted")
		if sub.Solve {
			// A retry re-dispatched the /solve comment an earlier attempt
			// failed to land (issue #594 review): say so, not just "already
			// submitted".
			b.WriteString(" \u00b7 /solve")
		}
		if sub.Queued {
			// Symmetrically: a retry re-applied the queued-solve label an
			// earlier attempt failed to land (issue #594 review).
			b.WriteString(" \u00b7 queued")
		}
	case sub.Solve:
		b.WriteString(" \u00b7 /solve")
	case sub.Queued:
		b.WriteString(" \u00b7 queued")
	case sub.QueueLabelFailed:
		// Queue mode: the issue was created but the queued-solve label
		// did not land (e.g. a 422 for a missing label) — surface it so the
		// user knows the issue is NOT on the queued-solve queue and to add
		// the label or re-run !submit (issue #594 review).
		b.WriteString(" \u26a0\ufe0f queued-solve label failed \u2014 not queued; add the label or re-run !submit")
	}
	return b.String()
}

// resolveTarget resolves the repo/number/guidance triple for /solve, /fix
// and the !solve/!fix message forms: an explicit "<repo>#<n> [guidance]"
// wins; otherwise the whole text is guidance and the target comes from the
// reverse thread lookup (pr:/issue: keyed correlation roots included).
func (l *Listener) resolveTarget(ctx context.Context, channel, threadTS, action, text string) (repo string, num int, guidance string, err error) {
	usage := fmt.Sprintf("usage: /%s <repo>#<n> [guidance], or run it inside a correlated thread", action)
	if text != "" {
		if r, n, g, ok := parseTarget(text); ok {
			return r, n, g, nil
		}
	}
	if threadTS == "" || l.threads == nil {
		return "", 0, "", errors.New(usage)
	}
	key, anyKey, lerr := l.targetThreadKey(ctx, channel, threadTS)
	if lerr != nil {
		return "", 0, "", fmt.Errorf("thread lookup failed: %w", lerr)
	}
	if !anyKey {
		return "", 0, "", errors.New(usage)
	}
	r, n, ok := parseRepoKey(key)
	if !ok {
		return "", 0, "", errors.New("this thread is not correlated to a repo#N; use /" + action + " <repo>#<n> [guidance]")
	}
	return r, n, text, nil
}

// targetThreadKey resolves the newest target key (pr:/issue:/repo#N shape)
// among every live key mapped to (channel, threadTS) (issue #593): a /plan
// thread accumulates the planner session key plus issue:/pr: alias keys, and
// LookupByThread deliberately prefers the session key for reply forwarding —
// !solve/!fix/!create must instead pick the newest key parseRepoKey accepts.
// The returned key is "" and anyKey reports whether the thread maps to any
// live key at all, so callers can tell "uncorrelated" (usage) from
// "session-keyed only" (not a repo target).
func (l *Listener) targetThreadKey(ctx context.Context, channel, threadTS string) (key string, anyKey bool, err error) {
	keys, err := l.threads.LookupAllByThread(ctx, channel, threadTS)
	if err != nil {
		return "", false, err
	}
	for _, k := range keys { // newest-first
		if _, _, ok := parseRepoKey(k); ok {
			return k, true, nil
		}
	}
	return "", len(keys) > 0, nil
}

// parseTarget parses "<repo>#<n> [guidance]" (the number token must be
// digits; anything else is not an explicit target).
func parseTarget(text string) (repo string, num int, guidance string, ok bool) {
	hash := strings.Index(text, "#")
	if hash <= 0 {
		return "", 0, "", false
	}
	repo = strings.TrimSpace(text[:hash])
	rest := strings.TrimSpace(text[hash+1:])
	if repo == "" || rest == "" {
		return "", 0, "", false
	}
	space := strings.IndexAny(rest, " \t\n")
	numTok, guidance := rest, ""
	if space >= 0 {
		numTok, guidance = rest[:space], strings.TrimSpace(rest[space:])
	}
	n, cerr := strconv.Atoi(numTok)
	if cerr != nil || n <= 0 || !validRepo(repo) {
		return "", 0, "", false
	}
	return repo, n, guidance, true
}

// parseRepoKey parses a notify thread key ("repo#N", optionally prefixed
// with "pr:" or "issue:") into its repo/number parts.
func parseRepoKey(key string) (repo string, num int, ok bool) {
	key = strings.TrimPrefix(strings.TrimPrefix(key, "pr:"), "issue:")
	hash := strings.LastIndex(key, "#")
	if hash <= 0 {
		return "", 0, false
	}
	n, err := strconv.Atoi(key[hash+1:])
	if err != nil || n <= 0 {
		return "", 0, false
	}
	repo = key[:hash]
	if !validRepo(repo) {
		return "", 0, false
	}
	return repo, n, true
}

// forwardThreadReply forwards a plain text reply inside a correlated
// planner thread as a prompt to the live planner session (the !solve/!fix
// message commands are intercepted before this; issue #570). Paused/closed/unknown
// sessions get the resume deep link in-thread instead — or, with
// AutoResume on (issue #631), a paused session is resumed and the prompt
// delivered through the daemon-wait retry loop.
func (l *Listener) forwardThreadReply(ctx context.Context, ev messageEvent) {
	threadTS := ev.ThreadTS
	if threadTS == "" {
		threadTS = ev.TS
	}
	if threadTS == "" || l.threads == nil {
		return
	}
	key, ok, err := l.threads.LookupByThread(ctx, ev.Channel, threadTS)
	if err != nil {
		l.logf("slackbot: thread lookup failed: %v", err)
		return
	}
	if !ok {
		return
	}
	// Only session-keyed threads forward; PR/issue/repo-keyed threads
	// ("pr:…", "issue:…", "repo#N") are notification roots, not planner
	// sessions (their in-band !solve and !fix targets resolve via
	// parseRepoKey, which understands the pr:/issue: prefixes).
	if strings.HasPrefix(key, "pr:") || strings.HasPrefix(key, "issue:") || strings.Contains(key, "#") {
		return
	}
	// Repo-scope gate (issue #584): forwarding a prompt into a planner
	// session drives GitHub-facing work, so require PermWrite+ on the
	// session's repo (fail-closed when the repo cannot be resolved).
	if l.authorizer != nil {
		reply := func(text string) {
			if _, _, perr := l.postChat(ctx, map[string]any{"channel": ev.Channel, "thread_ts": threadTS, "text": text}); perr != nil {
				l.logf("slackbot: thread reply denied-notice failed for %s: %v", key, perr)
			}
		}
		login, mapped := l.githubLoginFor(ev.User)
		if !mapped {
			reply("not authorized: no GitHub login mapped for your Slack user")
			return
		}
		repo := ""
		if l.sessionRepo != nil {
			repo, _ = l.sessionRepo(ctx, key)
		}
		if deny := l.checkRepoPermission(ctx, login, repo, hub.PermWrite); deny != "" {
			l.logf("slackbot: thread reply denied for session %s: %s", key, deny)
			reply(deny)
			return
		}
	}
	prompt := strings.TrimSpace(ev.Text)
	if prompt == "" {
		return
	}
	// Opt-in natural-language submit-intent routing (issue #595): allowlisted
	// sender, session-keyed /plan thread, drafts present, and a valid
	// submit_drafts classification handled in-thread; every other outcome
	// (disabled, registry error, classifier failure, "chat") falls through
	// to forwarding the prompt exactly as before.
	if l.routeSubmitIntent(ctx, key, prompt, ev.Channel, threadTS) {
		return
	}
	reply := func(text string) {
		if _, _, perr := l.postChat(ctx, map[string]any{"channel": ev.Channel, "thread_ts": threadTS, "text": text}); perr != nil {
			l.logf("slackbot: thread reply failed for %s: %v", key, perr)
		}
	}
	perr := l.dispatch.PromptSession(ctx, key, prompt)
	if perr == nil {
		// Log the forward instead of acking in-thread: the forwarded prompt
		// lands visibly in the session, so a bot message on every exchange is
		// noise. The log line stays as the internal trace when a reply goes
		// missing downstream (issue #565).
		l.logf("slackbot: forwarded prompt to planner session %s", key)
		return
	}
	var de *hub.DispatchError
	// Auto-resume (issue #631, opt-in): a paused-session 409 (the hub
	// session_inactive code with status "paused") is resumable — bring the
	// sandbox back and deliver the prompt through the daemon-wait loop, whose
	// StartupTransient retries cover the post-spawn endpoint_pending/502
	// startup window and whose fail-fast rules keep an already-delivered
	// prompt from being duplicated. Closed sessions are terminal (the resume
	// route 409s), unknown sessions (404) are never resumed, and any resume
	// failure falls through to the resume-link reply below. This runs strictly
	// after the repo-scope PermWrite gate (issue #584) above.
	if l.autoResume && errors.As(perr, &de) && de.Status == http.StatusConflict && de.Code == hub.DispatchCodeSessionInactive && de.SessionStatus == string(sessions.StatusPaused) {
		if rerr := l.dispatch.ResumeSession(ctx, key); rerr == nil {
			reply("Session is paused — resuming it and delivering your reply…")
			derr := l.waitForDaemonAndPrompt(ctx, key, prompt)
			if derr == nil {
				l.logf("slackbot: auto-resumed paused session %s and forwarded prompt", key)
				return
			}
			// Resumed, but the prompt never landed: surface the delivery
			// failure with the session link instead of silently dropping it.
			l.logf("slackbot: auto-resume of %s resumed the session but prompt delivery failed", key)
			reply("Resumed the paused session, but the prompt could not be delivered: " + derr.Error() + " Track it: " + l.sessionLink(key))
			return
		}
		l.logf("slackbot: auto-resume of paused session %s failed", key)
	}
	if errors.As(perr, &de) && (de.Status == http.StatusConflict || de.Status == http.StatusNotFound) {
		reply("The planner session is not accepting prompts (" + de.Message + "). Resume it: " + l.sessionLink(key))
		return
	}
	l.logf("slackbot: thread reply forward failed for %s: %v", key, perr)
	reply("Could not forward the prompt: " + perr.Error())
}

// replyEphemeral posts an ephemeral reply through the slash command's
// response_url (no bot token needed). Best-effort: failures are logged.
func (l *Listener) replyEphemeral(ctx context.Context, sp slashPayload, text string) {
	if sp.ResponseURL == "" {
		l.logf("slackbot: no response_url for ephemeral reply: %s", text)
		return
	}
	rctx, cancel := context.WithTimeout(ctx, defaultHTTPTimeout)
	defer cancel()
	body, _ := json.Marshal(map[string]string{"response_type": "ephemeral", "text": text})
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, sp.ResponseURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		l.logf("slackbot: ephemeral reply failed: %v", unwrapURLError(err))
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

// postChat posts a chat.postMessage payload with the bot token (reusing the
// notifier's Bot Token transport, issue #531) and returns the response
// channel/ts for thread correlation.
func (l *Listener) postChat(ctx context.Context, payload map[string]any) (channel, ts string, err error) {
	if l.botToken == "" {
		return "", "", errors.New("slack bot token is not configured (replies need chat.postMessage)")
	}
	rctx, cancel := context.WithTimeout(ctx, defaultHTTPTimeout)
	defer cancel()
	// Disable link unfurling (issue #540): session links posted here sit
	// behind OAuth-gated hub auth, and Slack's unfurl previews render as
	// giant billboards in the channel.
	payload["unfurl_links"] = false
	payload["unfurl_media"] = false
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, l.chatURL, bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+l.botToken)
	resp, err := l.client.Do(req)
	if err != nil {
		return "", "", unwrapURLError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	var parsed struct {
		OK      *bool  `json:"ok"`
		Channel string `json:"channel"`
		TS      string `json:"ts"`
		Error   string `json:"error"`
	}
	_ = json.Unmarshal(raw, &parsed)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return parsed.Channel, parsed.TS, fmt.Errorf("slack api returned status %d", resp.StatusCode)
	}
	if parsed.OK != nil && !*parsed.OK {
		return parsed.Channel, parsed.TS, fmt.Errorf("slack rejected post: %s", parsed.Error)
	}
	return parsed.Channel, parsed.TS, nil
}

// githubPostComment posts one issue/PR comment with the given installation
// token (the exact board comment shape: {"body": \u2026} \u2192 {"html_url": \u2026}).
func (l *Listener) githubPostComment(ctx context.Context, token, repo string, num int, body string, out any) error {
	u := fmt.Sprintf("%s/repos/%s/issues/%d/comments", l.githubURL, repo, num)
	return l.githubPost(ctx, token, u, map[string]string{"body": body}, out)
}

// githubCreateIssue opens a new issue on the repo with the given
// installation token ({"title": \u2026, "body": \u2026} \u2192 the issue object).
func (l *Listener) githubCreateIssue(ctx context.Context, token, repo, title, body string, out any) error {
	u := fmt.Sprintf("%s/repos/%s/issues", l.githubURL, repo)
	return l.githubPost(ctx, token, u, map[string]string{"title": title, "body": body}, out)
}

// githubPost issues one authenticated GitHub API POST to url and decodes the
// response into out (when non-nil). The error path redacts the token so it
// never rides an error message into logs or Slack replies.
func (l *Listener) githubPost(ctx context.Context, token, url string, payload, out any) error {
	rctx, cancel := context.WithTimeout(ctx, defaultHTTPTimeout)
	defer cancel()
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "k8s-agents-session-hub")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := l.client.Do(req)
	if err != nil {
		return unwrapURLError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		if msg == "" {
			msg = resp.Status
		}
		// Never let a token leak into the error path.
		return fmt.Errorf("github api error (%d): %s", resp.StatusCode, strings.ReplaceAll(msg, token, "[redacted]"))
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// sessionLink builds the hub deep link to a session (the notifier's link
// format), falling back to the bare id when no public URL is configured.
func (l *Listener) sessionLink(id string) string {
	if l.publicURL == "" || id == "" {
		return id
	}
	return l.publicURL + "/#s/" + id
}

// validRepo reports whether repo is an "owner/name" slug without dot
// segments (mirrors pkg/hub validBoardRepo).
func validRepo(repo string) bool {
	if len(repo) > 140 || !repoPattern.MatchString(repo) {
		return false
	}
	for _, part := range strings.Split(repo, "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	return true
}

// slackEscape escapes Slack mrkdwn control characters so user-influenced
// values cannot inject live links or mentions.
func slackEscape(s string) string {
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")
	return strings.ReplaceAll(s, ">", "&gt;")
}

// oneLine flattens and caps s to a single truncated line.
func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > max {
		// "..." instead of the unicode ellipsis so Slack-derived session
		// names (stamped onto x-session-name header values) stay ASCII-safe.
		return string(r[:max-3]) + "..."
	}
	return s
}

// unwrapURLError strips url.Error so a failing URL (which can embed secrets)
// never rides an error message.
func unwrapURLError(err error) error {
	var uerr *url.Error
	if errors.As(err, &uerr) {
		return uerr.Err
	}
	return err
}
