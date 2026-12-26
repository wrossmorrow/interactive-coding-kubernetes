// Package notify implements the opt-in hub outbound notifier (issue #504,
// extended by issue #505): a bounded background loop that subscribes to the
// hub event log, filters events through a configured allowlist, suppresses
// repeats within a cooldown, and delivers the survivors to a Slack sink.
// Two transports are supported (issue #531): a Slack incoming webhook
// (SlackWebhookURL) or the Slack Web API via chat.postMessage (SlackBotToken
// + SlackChannel); when both are configured the Bot Token transport wins.
// Session-scoped events are correlated into Slack
// threads (issue #505): the first event for a session opens a root message
// and later filtered events for the same session reply into it via thread_ts,
// with the mapping persisted through an optional ThreadStore (Postgres
// backing survives restarts; the default is an in-memory per-replica map).
// Threading requires the sink's success response to carry a message ts: it
// does when the webhook response is JSON {ok, channel, ts} and always with
// the Web API (chat.postMessage answers {ok, channel, ts}), but a plain
// Slack incoming webhook replies with text/plain "ok" and no ts — with a
// plain webhook threading is inert (one root per event, the pre-#505
// behavior) and the missing ts is logged once.
//
// The /plan root message doubles as a live summary (issue #574, see
// rootsummary.go): the notifier tracks the issues each planner session
// produced from the event stream and rewrites the root via chat.update
// (Web API transport only) when a bullet's state changes. Without a bot
// token the feature is inert. Start rehydrates the tracker from the
// persisted event log (issue #597) so a rollout does not strand the
// /plan root: the pre-restart bullets and state emojis are rebuilt and
// pushed once — on the notifier's own goroutine under a bounded deadline,
// off the hub-startup critical path. The post-cursor Subscribe closes the
// gap between the rehydrate reads and the subscription for the tracker,
// but events published before this process started (at or below the
// captured replay horizon) never re-alert: alerting resumes at the live
// tail, so a rollout does not re-post the previous process's backlog.
//
// The notifier is inert unless a sink is configured (hub.Config
// NotifySlackWebhookURL or NotifySlackBotToken + NotifySlackChannel):
// hub.Server then starts exactly one goroutine per
// replica. A failing sink never affects hub request handling — delivery
// happens on the notifier's own goroutine with a bounded per-attempt
// timeout, bounded retries, and drop-after semantics. The webhook URL and
// the bot token are secrets and are never included in log output or errors.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// Recognized filter tokens (comma-separated configuration surface, e.g.
// "needs-attention,egress_denied,deployment_updated"). needs-attention and
// closed are predicates on session_updated events (the session status must
// match); egress_denied, deployment_updated, pr_opened, pr_review, pr_merged,
// issue_created, solve_started, planner_turn_end, release_created, and
// wave_wrapup gate whole event types.
const (
	FilterNeedsAttention    = "needs-attention"
	FilterClosed            = "closed"
	FilterEgressDenied      = "egress_denied"
	FilterDeploymentUpdated = "deployment_updated"
	FilterPROpened          = "pr_opened"
	FilterPRReview          = "pr_review"
	FilterPRMerged          = "pr_merged"
	FilterIssueCreated      = "issue_created"
	FilterSolveStarted      = "solve_started"
	FilterPlannerTurnEnd    = "planner_turn_end"
	FilterReleaseCreated    = "release_created"
	FilterWaveWrapUp        = "wave_wrapup"
	DefaultDedupCooldown    = 10 * time.Minute
	DefaultDeliverTimeout   = 10 * time.Second
	DefaultRetryBaseDelay   = 1 * time.Second
	DefaultThreadTTL        = 7 * 24 * time.Hour
	// DefaultSlackAPIBaseURL is the Slack Web API base the Bot Token
	// transport posts to (chat.postMessage is appended); tests override it
	// with Config.SlackAPIBaseURL to point at an httptest server.
	DefaultSlackAPIBaseURL       = "https://slack.com/api/"
	maxDeliverAttempts           = 3
	maxDedupKeys                 = 4096
	maxLoggedBodyBytes     int64 = 4 << 10
)

// DefaultFilterTokens is the recognized filter-token set. An empty
// configuration enables every token here, and cmd/session-hub builds the
// shipped --notify-filters fallback from this same list, so the production
// default allowlist cannot drift from the empty-config behavior (issue #845
// review: wave_wrapup was missing from the flag default and silently never
// posted in default installs). Do not add filter constants without appending
// them here as well.
var DefaultFilterTokens = []string{
	FilterNeedsAttention, FilterClosed, FilterEgressDenied, FilterDeploymentUpdated,
	FilterPROpened, FilterPRReview, FilterPRMerged, FilterIssueCreated,
	FilterSolveStarted, FilterPlannerTurnEnd, FilterReleaseCreated, FilterWaveWrapUp,
}

// notifyRepoPattern mirrors pkg/hub boardRepoPattern: an "owner/name" repo
// slug safe to interpolate into a github.com URL (the hub is GitHub-only).
var notifyRepoPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// prHeadIssueRegex mirrors pkg/hub's branchIssueRegex (the head-branch half
// of stitchIssueNumber): a solve PR's head branch "bot/issue-<N>" stitches
// back to the planned issue number. Only the branch rule is reused —
// PRLifecycleEvent carries no PR body, so body-based stitching does not
// apply here (issue #553).
var prHeadIssueRegex = regexp.MustCompile(`^bot/issue-([0-9]+)$`)

// LeaderLock is the notifier's view of hub.BoardPollLeaderLock (the sticky
// cross-replica board-poll claim): when set, only the leader replica posts,
// matching how the other background loops avoid duplication.
type LeaderLock interface {
	// TryClaim attempts a non-blocking claim. Holder-idempotent: the current
	// holder gets claimed=true back (doubling as a liveness check).
	// claimed=false with a nil error means a peer holds the claim.
	TryClaim(ctx context.Context) (release func(), claimed bool, err error)
}

// Config configures a Notifier. Exactly one Slack transport must be
// configured — either SlackWebhookURL (incoming webhook) or SlackBotToken +
// SlackChannel (Web API chat.postMessage; when both transports are set the
// Bot Token wins and the webhook URL is ignored) — otherwise New fails (the
// feature is fully inert until configured); EventLog is required. All other
// fields are optional with documented defaults.
type Config struct {
	EventLog events.EventLog
	// SlackWebhookURL is the Slack incoming-webhook transport. It is a
	// secret: New's errors and all logs never quote it.
	SlackWebhookURL string
	// SlackBotToken (xoxb-…) and SlackChannel select the Slack Web API
	// transport (chat.postMessage, issue #531): responses carry
	// {ok, channel, ts}, so thread correlation is active. SlackBotToken is
	// a secret: New's errors and all logs never quote it. A Bot Token
	// without a channel (or a channel without a token) is a startup error.
	SlackBotToken string
	SlackChannel  string
	// SlackAPIBaseURL overrides the Slack Web API base for the Bot Token
	// transport (default DefaultSlackAPIBaseURL); tests point it at an
	// httptest server (mirrors the HTTPClient seam).
	SlackAPIBaseURL string
	// Filters is the comma-separated allowlist ("needs-attention",
	// "closed", "egress_denied", "deployment_updated", "pr_opened",
	// "pr_review", "pr_merged", "issue_created", "solve_started",
	// "planner_turn_end", "release_created", "wave_wrapup"). Empty = all
	// recognized filters; unrecognized tokens are ignored (logged).
	Filters string
	// PublicURL is the hub public base URL (SESSION_PUBLIC_URL); when set,
	// session events carry a deep link to the hub session view.
	PublicURL string
	// LeaderLock pins delivery to a single replica; nil = always the leader.
	LeaderLock LeaderLock
	// HTTPClient overrides the Slack delivery client (tests); the default
	// carries DefaultDeliverTimeout.
	HTTPClient *http.Client
	// DedupCooldown suppresses repeats of the same (identity, type,
	// status/reason) key; zero = DefaultDedupCooldown.
	DedupCooldown time.Duration
	// RetryBaseDelay is the first retry backoff (exponential thereafter);
	// zero = DefaultRetryBaseDelay.
	RetryBaseDelay time.Duration
	// Now supplies the dedup clock (tests); nil = time.Now.
	Now func() time.Time
	// ThreadStore persists the session → Slack-thread mapping (issue #505);
	// nil = the built-in in-memory per-replica store (a hub restart or
	// replica change may re-root a conversation — documented known
	// limitation). Postgres-backed stores live in pkg/hub/state.
	ThreadStore ThreadStore
	// ThreadTTL is how long a thread mapping stays valid before a fresh
	// root is opened; zero = DefaultThreadTTL (7 days).
	ThreadTTL time.Duration
	// Slackifier (issue #595): the opt-in stateless LLM digest for long
	// planner_turn_end replies. SlackLlmEndpoint is an OpenAI-compatible
	// base URL (…/v1; /chat/completions is appended) and SlackLlmModel the
	// model name; SlackLlmToken is a bearer secret (Authorization header;
	// never logged, never quoted in errors). Empty endpoint (or endpoint
	// without model) = feature fully disabled: no outbound calls and the
	// deterministic plannerSlackText render is unchanged.
	SlackLlmEndpoint string
	SlackLlmModel    string
	SlackLlmToken    string
	// SlackLlmTimeout bounds the digest LLM calls (the default client's
	// http.Client.Timeout and both per-call context deadlines); zero =
	// DefaultSlackifierTimeout (issue #652).
	SlackLlmTimeout time.Duration
	// SlackLlmClient overrides the digest LLM client (tests); the default
	// carries the resolved SlackLlmTimeout and is independent of HTTPClient.
	SlackLlmClient *http.Client
	// TaskDrafts is the hub-owned TaskStore view driving the task-backed
	// planner draft fan-out (issue #699): when set, a planner_turn_end for a
	// session with tasks renders one "*Draft i/N*" message per Task row
	// (title + external_depends_on, chat.update'd in place on re-render)
	// instead of parsing the transcript's HTML draft blocks. Nil (or a
	// zero-task session) keeps the transcript-parsing fan-out unchanged.
	TaskDrafts TaskDraftSource
}

// Notifier subscribes to the hub event log and delivers filtered events to
// the configured sink. One Notifier runs exactly one bounded goroutine
// (started by Start); all mutation happens on that goroutine except the
// mutex-guarded dedup map.
type Notifier struct {
	eventLog   events.EventLog
	webhookURL string // incoming-webhook transport (empty when the Bot Token transport won)
	botToken   string // Slack Web API transport (xoxb-…); non-empty = Bot Token transport active
	channel    string // target channel for the Bot Token transport
	apiBase    string // Slack Web API base (chat.update is appended; issue #574)
	apiURL     string // chat.postMessage endpoint derived from SlackAPIBaseURL
	publicURL  string
	client     *http.Client
	filters    map[string]bool
	lock       LeaderLock
	cooldown   time.Duration
	retryDelay time.Duration
	now        func() time.Time
	threads    ThreadStore
	tasks      TaskDraftSource // hub-owned TaskStore view (issue #699); nil = transcript fan-out only
	summaries  *rootSummary    // /plan root live summary state (issue #574)
	// horizon anchors the alert path against the replay (issue #597
	// review): the newest event ID present when this process started
	// ("" = unknown/not captured). Post-cursor Subscribe replays every
	// event above the root-summary cursor, including alert-type events the
	// previous process already alerted on; those at or below the horizon
	// only maintain the root-summary tracker (run → handle) and never
	// re-alert or re-root. Written once in Start before the notifier
	// goroutine starts; read-only afterwards.
	horizon string

	// slackifier state (issue #595): written once in New, read-only after.
	// Empty llmURL = feature disabled (no outbound calls).
	llmURL    string // <endpoint>/chat/completions
	llmModel  string
	llmToken  string // bearer secret: never logged, never quoted in errors
	llmClient *http.Client
	// llmTimeout bounds the digest LLM calls (issue #652): resolved once in
	// New (zero/negative → DefaultSlackifierTimeout), read-only afterwards.
	llmTimeout time.Duration

	// leader state: run-goroutine only (no lock needed).
	heldRelease      func()
	leaderErrLogged  bool
	threadErrLogged  bool
	threadNoTsLogged bool
	rootErrLogged    bool

	dedupMu sync.Mutex
	dedup   map[string]time.Time
}

// New validates the configuration and builds a Notifier. Exactly one Slack
// transport must be configured (issue #531): SlackWebhookURL, or
// SlackBotToken + SlackChannel (a Bot Token requires a channel and vice
// versa; when both transports are set the Bot Token wins and the webhook
// URL is ignored, logged once). It returns an error (never including the
// webhook URL or the bot token) when no valid transport is configured or a
// URL is unusable.
func New(cfg Config) (*Notifier, error) {
	if cfg.EventLog == nil {
		return nil, errors.New("notify: EventLog is required")
	}
	webhook := strings.TrimSpace(cfg.SlackWebhookURL)
	botToken := strings.TrimSpace(cfg.SlackBotToken)
	channel := strings.TrimSpace(cfg.SlackChannel)
	var apiURL, apiBase string
	switch {
	case botToken != "":
		if webhook != "" {
			// Both transports configured (issue #531): the Bot Token wins
			// and the webhook URL is ignored. Logged once at startup;
			// the URL/token themselves are never quoted.
			log.Printf("notify: both SlackWebhookURL and SlackBotToken configured; using the Slack Bot Token transport (webhook ignored)")
		}
		if channel == "" {
			return nil, errors.New("notify: SlackChannel is required with SlackBotToken")
		}
		base := strings.TrimSpace(cfg.SlackAPIBaseURL)
		if base == "" {
			base = DefaultSlackAPIBaseURL
		}
		bu, berr := url.Parse(base)
		if berr != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
			return nil, errors.New("notify: SlackAPIBaseURL must be an absolute http(s) URL")
		}
		apiBase = strings.TrimRight(base, "/")
		apiURL = apiBase + "/chat.postMessage"
	case channel != "":
		return nil, errors.New("notify: SlackChannel requires SlackBotToken")
	case webhook == "":
		return nil, errors.New("notify: one of SlackWebhookURL or SlackBotToken + SlackChannel is required (empty = feature inert)")
	default:
		// webhook-only transport (pre-#531 behavior).
		u, err := url.Parse(webhook)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			// Deliberately does not quote the URL: it is a secret.
			return nil, errors.New("notify: SlackWebhookURL must be an absolute http(s) URL")
		}
	}
	cooldown := cfg.DedupCooldown
	if cooldown <= 0 {
		cooldown = DefaultDedupCooldown
	}
	retryDelay := cfg.RetryBaseDelay
	if retryDelay <= 0 {
		retryDelay = DefaultRetryBaseDelay
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: DefaultDeliverTimeout}
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	threadTTL := cfg.ThreadTTL
	if threadTTL <= 0 {
		threadTTL = DefaultThreadTTL
	}
	threads := cfg.ThreadStore
	if threads == nil {
		threads = newMemoryThreadStore(threadTTL, now)
	}
	// Slackifier (issue #595): opt-in and inert unless both an endpoint and
	// a model are configured. The endpoint itself is not a secret (only
	// SlackLlmToken is), so the URL shape may be quoted in the degradation
	// log line.
	var llmURL, llmModel, llmToken string
	var llmClient *http.Client
	llmTimeout := cfg.SlackLlmTimeout
	if llmTimeout <= 0 {
		llmTimeout = DefaultSlackifierTimeout
	}
	if endpoint := strings.TrimSpace(cfg.SlackLlmEndpoint); endpoint != "" {
		if model := strings.TrimSpace(cfg.SlackLlmModel); model != "" {
			bu, berr := url.Parse(endpoint)
			if berr != nil || (bu.Scheme != "http" && bu.Scheme != "https") || bu.Host == "" {
				// Degrade, do not abort (issue #595 review): the Slackifier is an
				// opt-in add-on, so one bad endpoint typo must not silence every
				// outbound alert — disable just the digest, like the
				// endpoint-without-model case below. The endpoint itself is not a
				// secret, so its shape may be quoted in the log line.
				log.Printf("notify: WARNING: SlackLlmEndpoint %q is not an absolute http(s) URL; slackifier disabled", endpoint)
			} else {
				llmURL = strings.TrimRight(endpoint, "/") + "/chat/completions"
				llmModel = model
				llmToken = strings.TrimSpace(cfg.SlackLlmToken)
				llmClient = cfg.SlackLlmClient
				if llmClient == nil {
					llmClient = &http.Client{Timeout: llmTimeout}
				}
			}
		} else {
			log.Printf("notify: SlackLlmEndpoint set without SlackLlmModel; slackifier disabled")
		}
	}
	return &Notifier{
		eventLog:   cfg.EventLog,
		webhookURL: webhook,
		botToken:   botToken,
		channel:    channel,
		apiBase:    apiBase,
		apiURL:     apiURL,
		publicURL:  strings.TrimRight(strings.TrimSpace(cfg.PublicURL), "/"),
		client:     client,
		filters:    parseFilters(cfg.Filters),
		lock:       cfg.LeaderLock,
		cooldown:   cooldown,
		retryDelay: retryDelay,
		now:        now,
		threads:    threads,
		tasks:      cfg.TaskDrafts,
		summaries:  newRootSummary(),
		llmURL:     llmURL,
		llmModel:   llmModel,
		llmToken:   llmToken,
		llmClient:  llmClient,
		llmTimeout: llmTimeout,
		dedup:      map[string]time.Time{},
	}, nil
}

// parseFilters turns the comma-separated configuration into the active
// filter set. An empty configuration enables every recognized filter;
// unrecognized tokens are ignored with a startup log line (never fatal).
func parseFilters(raw string) map[string]bool {
	f := map[string]bool{}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		for _, tok := range DefaultFilterTokens {
			f[tok] = true
		}
		return f
	}
	for _, tok := range strings.Split(raw, ",") {
		tok = strings.ToLower(strings.TrimSpace(tok))
		if tok == "" {
			continue
		}
		switch tok {
		case FilterNeedsAttention, FilterClosed, FilterEgressDenied, FilterDeploymentUpdated, FilterPROpened, FilterPRReview, FilterPRMerged, FilterIssueCreated, FilterSolveStarted, FilterPlannerTurnEnd, FilterReleaseCreated, FilterWaveWrapUp:
			f[tok] = true
		default:
			log.Printf("notify: ignoring unrecognized filter %q", tok)
		}
	}
	return f
}

// Start captures the replay horizon, rehydrates the /plan root summary from
// the persisted event log (issue #597; Bot Token transport only — the
// tracker is inert without the Web API transport), subscribes to the event
// log from the replay cursor, and spawns the single bounded notifier
// goroutine, which first pushes each rebuilt root once (a no-op without a
// thread mapping — fresh installs and non-Slack sessions) and then streams.
// The rehydrate reads run under a bounded deadline and the rebuild pushes on
// the notifier goroutine, so a broken event store or unreachable Slack can
// never stall hub startup (issue #597 review). A subscribe failure is logged
// and leaves the hub untouched (the notifier stays inert for this process);
// a rehydrate failure is logged once and falls back to the pre-#597 live-only
// behavior (never fatal).
func (n *Notifier) Start(ctx context.Context) {
	cursor := ""
	var pushKeys []string
	if n.botToken != "" {
		// Bounded rehydrate phase (issue #597 review): the horizon capture
		// and the per-type Lists are indexed O(limit) reads; the deadline
		// only bites on a broken event store, which must not block the hub
		// listener for the whole retention window.
		rctx, cancel := context.WithTimeout(ctx, rootRehydrateTimeout)
		// Capture the replay horizon before any read: events at or below
		// the tail this process observed were already published (and
		// alerted on by the previous process), so the post-cursor replay
		// maintains the tracker for them but never re-alerts them. On a
		// capture failure the horizon stays "" and the replay degrades to
		// the pre-fix alert behavior (logged, never fatal).
		var err error
		if n.horizon, err = n.liveTailCursor(rctx); err != nil {
			log.Printf("notify: replay horizon capture failed (replayed events may re-alert once): %v", err)
			n.horizon = ""
		}
		// Rehydrate before going live (issue #597): replay the persisted
		// root-summary events so a rollout does not strand the /plan root.
		// Everything after the replay cursor streams through the Subscribe
		// below, so no event between the List and the Subscribe is lost or
		// applied twice.
		if cursor, err = n.rehydrateRootSummaries(rctx); err != nil {
			n.logRootErr("root summary rehydrate", err)
			cursor = "" // best-effort: fall back to live-only
		}
		pushKeys = n.summaries.keysWithBullets()
		cancel()
	}
	// Subscribe from the lower anchor (issue #597 review): the per-type
	// rehydrate Lists run after the horizon capture, so on a shared
	// multi-writer event log (e.g. role=web replicas publishing
	// session_updated while only the ingestor runs the notifier) another
	// writer's root-summary event can land between the two reads and
	// advance the rehydrate cursor past an alert-type event published after
	// this process captured its horizon — Subscribe(cursor) would then skip
	// it and nobody would ever alert on it. Subscribing from min(cursor,
	// horizon) guarantees nothing in (horizon, cursor] is lost: those
	// events re-apply to the tracker idempotently and alert normally (they
	// are above the horizon, so they are not suppressed as replays).
	subCursor := cursor
	if n.horizon != "" && (subCursor == "" || n.horizon < subCursor) {
		subCursor = n.horizon
	}
	ch, err := n.eventLog.Subscribe(ctx, subCursor)
	if err != nil {
		log.Printf("notify: event log subscribe failed (notifier inert): %v", err)
		return
	}
	go func() {
		// Rebuild pushes on the notifier goroutine under the same bounded
		// deadline (issue #597 review): every rebuilt root costs a threads
		// lookup plus a chat.update, so an unreachable Slack must never
		// serialize N of those before the HTTP listener binds. Roots missed
		// under the deadline re-render as changed on their next event and
		// self-heal. Events buffered during the pushes stream through run
		// once it starts.
		if len(pushKeys) > 0 {
			pctx, pcancel := context.WithTimeout(ctx, rootRehydrateTimeout)
			for _, key := range pushKeys {
				n.updateRoot(pctx, key)
			}
			pcancel()
		}
		n.run(ctx, ch)
	}()
}

// liveTailCursor returns the ID of the newest event currently in the log
// ("" when the log is empty): the replay horizon (issue #597 review) that
// separates events the previous process was already live for from genuinely
// unseen ones.
func (n *Notifier) liveTailCursor(ctx context.Context) (string, error) {
	evs, err := n.eventLog.List(ctx, events.EventFilter{Newest: true, Limit: 1})
	if err != nil {
		return "", err
	}
	if len(evs) == 0 {
		return "", nil
	}
	return evs[len(evs)-1].ID, nil
}

// run is the single notifier goroutine: filter, leader-gate, dedup, deliver.
// Events at or below the replay horizon (published before this process
// started, streamed in by the post-cursor Subscribe replay) are marked
// replayed: they maintain the root-summary tracker but skip the alert and
// planner-root paths (issue #597 review).
func (n *Notifier) run(ctx context.Context, ch <-chan events.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			n.handle(ctx, ev, n.horizon != "" && ev.ID != "" && ev.ID <= n.horizon)
		}
	}
}

// fields are the parsed event details rendered into the Slack message and
// the dedup key.
type fields struct {
	sessionID       string
	sessionName     string // human-friendly session name (session_updated)
	kind            string // session kind (session_updated)
	branch          string
	repo            string
	status          string // session status (session_updated) or deployment status
	prNumber        int    // linked pull request number (session_updated)
	issueNumber     int    // linked issue number (session_updated): first of issue_numbers, else legacy issue_number
	endReason       string // why the session ended (session_updated)
	sessionErr      string // session failure detail (session_updated)
	host            string // egress denial host
	reason          string // egress denial reason code
	deployment      string // deployment tag/environment summary (dedup discriminator)
	deployTag       string // deployment tag (deployment_updated; issue #666 thread key)
	deployEnv       string // deployment environment (deployment_updated; issue #666 root line)
	link            string // hub session deep link (empty when no PublicURL/session)
	taskLink        string // hub board task deep link (empty when no PublicURL/repo/PR/issue)
	prTitle         string // PR title (pr_opened/pr_review/pr_merged)
	prURL           string // PR html_url (pr_opened/pr_review/pr_merged)
	reviewer        string // review submitter login (pr_review)
	changed         int    // changed files (pr_merged)
	additions       int    // added lines (pr_merged)
	deletions       int    // deleted lines (pr_merged)
	automerge       string // merge-gate verdict (pr_* events; issue #785): eligible/blocked/unknown
	automergeReason string // blocked-verdict cause (pr_* events; issue #785)
	// automergeReasons is the full ordered gate trail behind a blocked
	// verdict (pr_* events; issue #988): same list the board policy modal
	// renders. The leading entry matches automergeReason; empty on events
	// from hubs older than the field, which render the single-reason chip.
	automergeReasons []string
	// automergeFastPath names the passing gate behind an "eligible" verdict
	// (issue #967): "maintainer-approval" or "policy". Empty on events from
	// older hubs, which render the bare pass chip.
	automergeFastPath string
	mention           string // controlled "<@USERID>" token for a human-loop trigger (issue #786); empty = no mention. Already pattern-validated at resolve time — never runs through slackEscape (the escape would kill the mention); the token is built only from IDs matching slackUserIDPattern.
	linkedIssue       int    // issue number stitched from pr_opened's head branch bot/issue-<N> (issue #553; 0 = none)
	summary           string // final-assistant-message excerpt (planner_turn_end, issue #554)
	fullText          string // full latest assistant message, when the hub enriched the event (planner_turn_end, issue #641; empty = summary only)
	digest            string // sanitized LLM digest replacing the summary render (planner_turn_end, issue #595; empty = deterministic render)
	verdict           string // audit verdict (READY/HOLD) parsed from the payload (planner_turn_end, issue #639; empty = not an audit turn)

	// issue_created fields (issue #550)
	issueTitle string // issue title
	issueURL   string // issue html_url
	solve      bool   // /solve was requested with the submission
	queueSolve bool   // queued-solve was requested with the submission

	// release_created fields (issue #685)
	releaseTag string // release tag_name
	releaseURL string // release html_url

	// wave_wrapup fields (issue #845)
	waveTasks []waveTaskFact // terminal tasks of the wrapped-up wave (status + repo-qualified ref)
}

// waveTaskFact is one terminal task fact of a wave_wrapup payload
// (issue #845): the task's terminal status and its repo-qualified ref as
// stamped by the hub.
type waveTaskFact struct {
	status string
	ref    string
}

// handle processes one event: the leader gate first, then root-summary
// maintenance (issue #574, every event — it is not alert filtering), then
// the alert filter, then dedup, then delivery. replayed marks an event the
// post-cursor Subscribe replay delivered that was published before this
// process captured its replay horizon (issue #597 review): the previous
// process was already live for it and already alerted on it (or rooted it),
// so only the tracker maintenance above runs — the alert and planner-root
// paths are skipped to keep a rollout from re-posting the replay backlog.
func (n *Notifier) handle(ctx context.Context, ev events.Event, replayed bool) {
	if !n.ensureLeader(ctx) {
		return
	}
	// Root-summary maintenance (issue #574) runs after the leader gate but
	// independent of the alert filter allowlist and dedup: root accuracy is
	// not alert filtering. chat.update is idempotent and only fires when the
	// rendered body changed; failures are logged best-effort (one-shot) and
	// never drop or delay the alert path below.
	n.maintainRootSummary(ctx, ev)
	if replayed {
		return // covered pre-restart: tracker maintenance only, never re-alert
	}
	if ev.Type == "planner_session_started" {
		// A freshly created planner session (issues #586/#589): root it in
		// Slack instead of letting the first per-key event scatter detached
		// roots. Not an alert: no filter token, and the root is best-effort.
		n.rootPlannerSession(ctx, ev)
		return
	}
	f, ok := n.evaluate(ev)
	if !ok {
		return
	}
	key := strings.Join([]string{dedupIdentity(ev, f), ev.Type, f.status, f.host, f.reason, f.deployment, prDedupIdentity(ev, f)}, "|")
	if n.suppressed(key) {
		return
	}
	// Record the dedup key only after a successful post: a failed delivery
	// must not burn the cooldown, or a Slack outage would silently swallow
	// the alert until the cooldown expires.
	if n.deliver(ctx, ev, f, threadKey(ev, f)) {
		n.markDelivered(key)
	}
}

// auditSessionNamePrefix is the canonical marker of a pre-release audit
// session name: slackbot.runAudit creates "Pre-release audit (<tag>..HEAD)"
// / "Pre-release audit (HEAD)" and the UI keys isAuditSessionMeta on the
// same prefix (ui/static/app.js). A planner session whose name carries it
// gets the /audit-shaped root (issue #589).
const auditSessionNamePrefix = "Pre-release audit"

// slackPlanNamePrefix is the session-name marker slackbot.runPlan uses
// ("Slack /plan: <prompt>"): a deliberately loose secondary origin guard
// for the /plan path (a Slack-originated session is never rooted by the
// notifier — slackbot owns its root message; a loose match only fails safe).
// Rendering paths key on the stricter isSlackPlanName (delimiter required).
const slackPlanNamePrefix = "Slack /plan"

// SlackPlanPromptCap caps the prompt line in a Slack /plan root header
// (200 runes — the existing cap for the paths this replaces) and in the
// prompt slackbot.runPlan embeds in the stored session name
// ("Slack /plan: " + oneLine(prompt, SlackPlanPromptCap)). The two caps
// must match: the root-summary tracker re-derives the header prompt from
// the stored name, so a larger cap on the posted header would make the
// first chat.update visibly rewrite the root (issue #664).
const SlackPlanPromptCap = 200

// isSlackPlanName reports whether a session name is a genuine Slack /plan
// stored name: the exact prefix or "Slack /plan: <prompt>". The delimiter
// is required so a UI-created session named e.g. "Slack /planetarium"
// renders through the generic name branch instead of having the first 11
// runes stripped as the internal token (issue #664 review).
func isSlackPlanName(name string) bool {
	return name == slackPlanNamePrefix || strings.HasPrefix(name, slackPlanNamePrefix+":")
}

// SlackPlanRootHeader renders the top-of-thread header for a Slack /plan
// planner root (issue #664), shared by slackbot.runPlan's initial post and
// the root-summary tracker's chat.update refresh — both feed it the same
// one-line, SlackPlanPromptCap-capped prompt and stored-name-accurate repo,
// so the two cannot drift: "*Issue Planning* — <prompt> — <repo>". The
// internal session-name token ("Slack /plan") never appears; "Issue
// Planning" replaces it in bold and the prompt and repo follow unbolded.
// Empty segments are omitted (the " — <repo>" segment when the repo is
// empty). The prompt is flattened and capped (SlackPlanPromptCap) before
// escaping; the repo is escaped before its 256-rune cap — the existing
// rules for the paths this replaces — before the controlled mrkdwn markers
// are inserted.
func SlackPlanRootHeader(prompt, repo string) string {
	promptEsc := slackEscape(oneLine(strings.TrimSpace(prompt), SlackPlanPromptCap))
	repoEsc := oneLine(slackEscape(strings.TrimSpace(repo)), 256)
	h := "*Issue Planning*"
	if promptEsc != "" {
		h += " \u2014 " + promptEsc
	}
	if repoEsc != "" {
		h += " \u2014 " + repoEsc
	}
	return h
}

// slackOriginMarker is the create-origin marker the slackbot dispatch path
// sets on /plan and /audit session creates (hub.DispatchOriginSlack, spelled
// out to avoid a notify → hub import): a planner_session_started payload
// carrying it is Slack-originated and never rooted by the notifier — the
// deterministic origin-skip (the name guards above stay as defense-in-depth).
const slackOriginMarker = "slack"

// rootPlannerSession auto-roots a UI-created planner session (issues
// #586/#589): planner_session_started carries the session id, name, and
// repo, and the notifier posts one root message — the /audit-shaped
// AuditRootText header for audit sessions (session-name
// prefix match, issue #589), the generic "Planning …" text otherwise — and
// records it via recordThread under the session id, the same key
// threadKey maps session_updated/planner_turn_end/issue_created to. Every
// later notification for the session (turn summaries, HOLD issue drafts)
// then threads under that one root, and the root-summary tracker (#574)
// picks it up for free: noteIssueCreated/noteSessionUpdated key on the
// session id and updateRoot chat.updates the recorded root.
//
// Origin skip: Slack-originated sessions (/plan, /audit) carry an explicit
// origin marker on the create request (DispatchCreateRequest.Origin,
// DispatchOriginSlack), surfaced in this event payload — a Slack-originated
// session is never rooted by the notifier regardless of scheduling: the
// slackbot thread record is written strictly after the event is published,
// so its presence is a racy signal and the marker is the deterministic one
// (the /plan name prefix stays as defense-in-depth). An existing thread
// mapping under the session id is a secondary guard for the same skip, and
// a thread-store Lookup error fails closed (posting anyway would
// deterministically duplicate slackbot's root on a transient store hiccup).
// Dedup is per session id: a repeat event within the cooldown posts nothing.
// Best-effort: a root-post failure logs and drops (matching the alert path's
// drop-after semantics) — session creation in the hub never depends on it.
func (n *Notifier) rootPlannerSession(ctx context.Context, ev events.Event) {
	var p struct {
		SessionID   string `json:"session_id"`
		SessionName string `json:"session_name"`
		Repo        string `json:"repo"`
		Origin      string `json:"origin"`
	}
	if json.Unmarshal(ev.Payload, &p) != nil {
		return
	}
	sessionID := firstNonEmpty(p.SessionID, ev.SessionID)
	if sessionID == "" {
		return
	}
	key := sessionID + "|planner_session_started"
	if n.suppressed(key) {
		return
	}
	name := strings.TrimSpace(p.SessionName)
	if strings.TrimSpace(p.Origin) == slackOriginMarker {
		return // Slack-originated (/plan, /audit): slackbot owns the root
	}
	if strings.HasPrefix(name, slackPlanNamePrefix) {
		return // /plan-originated (name guard): slackbot owns the root
	}
	if _, ts, _, ok, err := n.threads.Lookup(ctx, sessionID); err != nil {
		// Fail closed: the origin is undeterminable while the store is
		// erroring; posting a root anyway would guarantee a duplicate for a
		// Slack-originated session that slackbot has not mapped yet.
		n.logThreadErr("thread lookup", err)
		return
	} else if ok && ts != "" {
		return // already rooted (slackbot mapping): skip
	}
	text := plannerSessionRootText(name, firstNonEmpty(p.Repo, ev.Repo))
	payload := map[string]any{
		"text":         text,
		"unfurl_links": false,
		"unfurl_media": false,
	}
	if n.botToken != "" {
		payload["channel"] = n.channel
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("notify: marshal planner_session_started root for %s: %v", sessionID, err)
		return
	}
	res, err := n.post(ctx, body)
	if err != nil {
		log.Printf("notify: dropping planner_session_started root for %s: %v", sessionID, err)
		return
	}
	n.recordThread(ctx, sessionID, res, "") // the notifier owns no human creator here
	n.markDelivered(key)
}

// plannerSessionRootText renders the root message text for a freshly
// started planner session. Audit sessions (session-name prefix "Pre-release
// audit") get the /audit twin's shape via the shared AuditRootText helper
// ("*Pre-release audit* — <repo> (<version range>)", issue #665) — the
// same root slackbot.runAudit posts, with the " — <repo>" segment omitted
// when the repo is empty rather than printing a dangling separator
// (issue #589). Generic planner sessions get "Planning *<repo>* — <name>"
// (mirroring slackbot.runPlan's root); empty segments are omitted. All
// dynamic values are escape-then-capped (256 runes for the repo, mirroring
// the rootsummary tracker's seed cap; 200 for the name) before any
// controlled mrkdwn marker is inserted (mirroring plannerSlackText's
// escape-first rule): the repo is client-supplied and unvalidated upstream
// (handleCreateSession bounds it only by the request body cap), so an
// uncapped value could push the root past Slack's payload limits.
func plannerSessionRootText(sessionName, repo string) string {
	name := strings.TrimSpace(sessionName)
	nameEsc := slackEscape(oneLine(name, 200))
	repoEsc := oneLine(slackEscape(strings.TrimSpace(repo)), 256)
	if strings.HasPrefix(name, auditSessionNamePrefix) {
		return AuditRootText(name, repo)
	}
	head := "Planning"
	if repoEsc != "" {
		head += " *" + repoEsc + "*"
	}
	if name != "" {
		head += " — " + nameEsc
	}
	return head
}

// AuditRootText renders the top-of-thread root text for a pre-release
// audit session (issue #665): only "Pre-release audit" is bold, and the
// repo and the session's version range render as plain text with no
// duplicated "Pre-release audit" token:
//
//	*Pre-release audit* — o/r (v1.2.3..HEAD)
//
// The version range is derived from the session name for display only
// ("Pre-release audit (v1.2.3..HEAD)" → "v1.2.3..HEAD"); the stored
// session name never changes — the UI keys isAuditSessionMeta on it
// (ui/static/app.js) and auditSessionNamePrefix is an origin/routing
// guard. The " — <repo>" segment is omitted when the repo is empty and
// the " (<version range>)" segment when the name carries no suffix, so
// the shapes degrade to "*Pre-release audit*" alone. Dynamic values are
// escape-then-capped (200 runes for the name suffix, 256 for the repo,
// mirroring plannerSessionRootText) before the controlled mrkdwn
// markers are inserted. All three audit-root rendering paths share this
// helper: the initial root post in slackbot.runAudit, the
// plannerSessionRootText audit branch (UI-created audit sessions), and
// the chat.update root refresh in plannerRoot.header.
func AuditRootText(sessionName, repo string) string {
	version := auditVersionDisplay(strings.TrimSpace(sessionName))
	repoEsc := oneLine(slackEscape(strings.TrimSpace(repo)), 256)
	var b strings.Builder
	b.WriteString("*Pre-release audit*")
	if repoEsc != "" {
		b.WriteString(" \u2014 " + repoEsc)
	}
	if version != "" {
		b.WriteString(" (" + version + ")")
	}
	return b.String()
}

// auditVersionDisplay extracts the display-only version range from an
// audit session name: "Pre-release audit (v1.2.3..HEAD)" →
// "v1.2.3..HEAD", "Pre-release audit (HEAD)" → "HEAD". The parenthesized
// suffix is unwrapped; a name carrying no parentheses renders its
// suffix (after the prefix) as-is. Returns "" for the bare prefix, and
// the value is escape-then-capped (200 runes, mirroring
// plannerSessionRootText's name handling) before it reaches a payload.
func auditVersionDisplay(sessionName string) string {
	rest := strings.TrimSpace(strings.TrimPrefix(sessionName, auditSessionNamePrefix))
	if len(rest) >= 2 && strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
		rest = strings.TrimSpace(rest[1 : len(rest)-1])
	}
	return slackEscape(oneLine(rest, 200))
}

// threadKey returns the Slack thread correlation key for an event (issue
// #505): session-scoped events (session_updated, egress_denied) map to the
// session id, so their notifications thread into one root message per
// session. PR lifecycle events (issue #511) thread under one root per
// repo#N, so a PR's opened/review/merged notifications share a conversation.
// issue_created (issue #550) also maps to the session key so the alert roots
// in the planner's thread; a sessionless issue_created falls through to ""
// and roots as a top-level message. solve_started (issue #551) maps to the
// issue key "issue:<repo>#<N>", the same key mirrorIssueThread records on
// every issue_created delivery (issue #553): a solve for an issue whose
// creation was reported through the notifier threads into that conversation
// (the planner's /plan thread when the issue came from a planner session);
// an unmapped key roots the post and recordThread stores its root under the
// same key, so subsequent solves for that issue thread beneath it. Deployment
// events (issue #666) map to "deployment:<repo>#<tag>" — one root per
// (repo, version), the environment deliberately excluded — so a rollout's
// deploying → verified/failed/rolled_back transitions share one conversation.
// Hub-global events without session or PR context (board_updated) return "":
// they always post as roots. PR lifecycle keys additionally carry the
// self-healing planner-thread
// alias (issue #553): a pr_opened whose head branch stitches to a planned
// issue threads into the issue's /plan thread when the alias exists (see
// aliasIssueThread).
func threadKey(ev events.Event, f fields) string {
	switch ev.Type {
	case "session_updated", "egress_denied":
		if f.sessionID != "" {
			return f.sessionID
		}
	case "pr_opened", "pr_review", "pr_merged":
		if repo := firstNonEmpty(f.repo, ev.Repo); repo != "" && f.prNumber > 0 {
			return "pr:" + repo + "#" + strconv.Itoa(f.prNumber)
		}
	case "deployment_updated":
		// Thread under one root per (repo, tag) (issue #666): a rollout's
		// status transitions share a single conversation. The environment is
		// deliberately NOT part of the key; ingest validation requires repo
		// and tag, so both are non-empty for any delivered event.
		if tag := f.deployTag; tag != "" {
			if repo := firstNonEmpty(f.repo, ev.Repo); repo != "" {
				return "deployment:" + repo + "#" + tag
			}
		}
	case "issue_created":
		// Map to the session key so the alert replies into the planner's
		// /plan thread (issue #550); without a session it roots.
		if f.sessionID != "" {
			return f.sessionID
		}
	case "release_created":
		// Thread onto the audit session's root (issue #685): a release cut
		// from an audit session announces into the thread the listener
		// recorded for it; a sessionless cut falls through to "" and roots
		// as a top-level message.
		if f.sessionID != "" {
			return f.sessionID
		}
	case "solve_started":
		// Thread under the issue key (issue #551): mirrorIssueThread records
		// "issue:<repo>#<N>" when the issue_created was delivered, so the
		// solve replies into the issue's conversation; unmapped, it roots and
		// recordThread stores the root under the same key for later solves.
		if f.issueNumber > 0 {
			if repo := firstNonEmpty(f.repo, ev.Repo); repo != "" {
				return "issue:" + repo + "#" + strconv.Itoa(f.issueNumber)
			}
		}
	case "planner_turn_end":
		// Thread under the planner session key (issue #554): the /plan root
		// slackbot.runPlan records for the session, so every turn summary
		// replies into the conversation the /plan started; unmapped (no root
		// recorded), it roots like the other session keys.
		if f.sessionID != "" {
			return f.sessionID
		}
	case "wave_wrapup":
		// Thread under the planner session key (issue #845): the close-out
		// replies into the /plan thread the wave belongs to. On the
		// closed-fork delivery path the envelope session id is the ORIGINAL
		// planner id, which already carries the thread mapping (issue #780
		// fork thread inheritance), so both paths land in the same thread.
		if f.sessionID != "" {
			return f.sessionID
		}
	}
	return ""
}

// prDedupIdentity returns the repo#N identity of PR lifecycle and issue
// creation events (issues #511, #550; "" for every other event) so distinct
// PRs (or distinct issues from the same session) never suppress each other
// within the dedup cooldown. The reviewer is appended
// for pr_review so that two different reviewers submitting the same state
// on the same PR (a common multi-reviewer flow) do not collapse onto one
// dedup key; webhook and poll paths agree on the driver's login, so their
// double-detection collapse is preserved. pr_opened/pr_merged are
// unaffected (the reviewer is empty and at most one such event exists per
// PR). issue_created carries the issue number under an "#i" suffix so a
// planner session submitting two issues within the cooldown delivers both
// (the bare session-id identity would swallow the second) while re-delivery
// of the same issue still dedups.
func prDedupIdentity(ev events.Event, f fields) string {
	switch ev.Type {
	case "pr_opened", "pr_review", "pr_merged":
		if id := firstNonEmpty(f.repo, ev.Repo); id != "" && f.prNumber > 0 {
			return id + "#" + strconv.Itoa(f.prNumber) + "|" + f.reviewer
		}
	case "issue_created":
		if id := firstNonEmpty(f.repo, ev.Repo); id != "" && f.issueNumber > 0 {
			return id + "#i" + strconv.Itoa(f.issueNumber)
		}
	case "solve_started":
		// Same per-issue identity as issue_created: a session that starts
		// solving two issues within the dedup cooldown delivers both.
		if id := firstNonEmpty(f.repo, ev.Repo); id != "" && f.issueNumber > 0 {
			return id + "#i" + strconv.Itoa(f.issueNumber)
		}
	case "release_created":
		// Issue #685: repo#tag identity so a second release cut within the
		// dedup cooldown delivers (the bare session/repo identity would
		// swallow it) while a repeat of the same tag still dedups.
		if id := firstNonEmpty(f.repo, ev.Repo); id != "" && f.releaseTag != "" {
			return id + "#" + f.releaseTag
		}
	case "planner_turn_end":
		// Issue #554: a short summary discriminator keeps two consecutive
		// planner turns (distinct final messages) from collapsing onto one
		// dedup key within the cooldown; identical repeats still dedup.
		return turnSummaryDiscriminator(f.summary)
	}
	return ""
}

// turnSummaryDiscriminator hashes the turn summary into a short hex token for
// the dedup key (issue #554).
func turnSummaryDiscriminator(summary string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(summary))
	return strconv.FormatUint(h.Sum64(), 16)
}

// dedupIdentity prefers the session id, falling back to the issue number
// (issue #550: distinct session-less issue_created events in the same repo
// must not suppress each other), then the repo so session-less events
// (deployment_updated) dedup per repo.
func dedupIdentity(ev events.Event, f fields) string {
	if id := f.sessionID; id != "" {
		return id
	}
	if ev.SessionID != "" {
		return ev.SessionID
	}
	if f.issueNumber > 0 && ev.Repo != "" {
		return ev.Repo + "#i" + strconv.Itoa(f.issueNumber)
	}
	return ev.Repo
}

// evaluate applies the filter allowlist and extracts the message fields.
func (n *Notifier) evaluate(ev events.Event) (fields, bool) {
	switch ev.Type {
	case "session_updated":
		var p struct {
			Session struct {
				SessionID    string `json:"session_id"`
				SessionName  string `json:"session_name"`
				Status       string `json:"status"`
				Repo         string `json:"repo"`
				Branch       string `json:"branch"`
				Kind         string `json:"session_kind"`
				PRNumber     int    `json:"pr_number"`
				IssueNumber  int    `json:"issue_number"`
				IssueNumbers []int  `json:"issue_numbers"`
				EndReason    string `json:"end_reason"`
				Error        string `json:"error"`
			} `json:"session"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		var want string
		switch p.Session.Status {
		case "needs-attention":
			want = FilterNeedsAttention
		case "closed":
			want = FilterClosed
		default:
			return fields{}, false
		}
		if !n.filters[want] {
			return fields{}, false
		}
		f := fields{
			sessionID:   firstNonEmpty(p.Session.SessionID, ev.SessionID),
			sessionName: p.Session.SessionName,
			kind:        p.Session.Kind,
			branch:      p.Session.Branch,
			repo:        firstNonEmpty(p.Session.Repo, ev.Repo),
			status:      p.Session.Status,
			prNumber:    p.Session.PRNumber,
			endReason:   p.Session.EndReason,
			sessionErr:  p.Session.Error,
		}
		// Prefer the first entry of issue_numbers, but fall back to the
		// legacy singular issue_number field: the board groups cards by
		// IssueNumber and the ingest/archive merges preserve it
		// independently of IssueNumbers, so sessions linked only via the
		// old "Link Issue" flow (e.g. legacy planners) still have a card.
		if len(p.Session.IssueNumbers) > 0 {
			f.issueNumber = p.Session.IssueNumbers[0]
		} else {
			f.issueNumber = p.Session.IssueNumber
		}
		f.link = n.sessionLink(f.sessionID)
		f.taskLink = n.taskLink(f.repo, f.prNumber, f.issueNumber)
		return f, true
	case "egress_denied":
		if !n.filters[FilterEgressDenied] {
			return fields{}, false
		}
		var p struct {
			SessionID  string `json:"session_id"`
			Host       string `json:"host"`
			ReasonCode string `json:"reason_code"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		f := fields{
			sessionID: firstNonEmpty(p.SessionID, ev.SessionID),
			repo:      ev.Repo,
			host:      p.Host,
			reason:    p.ReasonCode,
		}
		f.link = n.sessionLink(f.sessionID)
		return f, true
	case "deployment_updated":
		if !n.filters[FilterDeploymentUpdated] {
			return fields{}, false
		}
		var p struct {
			Deployment struct {
				Repo        string `json:"repo"`
				Tag         string `json:"tag"`
				Environment string `json:"environment"`
				Status      string `json:"status"`
			} `json:"deployment"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		d := p.Deployment
		f := fields{
			repo:       firstNonEmpty(d.Repo, ev.Repo),
			status:     d.Status,
			deployment: strings.TrimSpace(strings.Join(nonEmpty([]string{d.Tag, d.Environment}), " ")),
			deployTag:  strings.TrimSpace(d.Tag),
			deployEnv:  strings.TrimSpace(d.Environment),
		}
		return f, true
	case "pr_opened", "pr_review", "pr_merged":
		var filter string
		switch ev.Type {
		case "pr_opened":
			filter = FilterPROpened
		case "pr_review":
			filter = FilterPRReview
		case "pr_merged":
			filter = FilterPRMerged
		}
		if !n.filters[filter] {
			return fields{}, false
		}
		var p struct {
			Repo              string   `json:"repo"`
			PRNumber          int      `json:"pr_number"`
			Title             string   `json:"title"`
			HTMLURL           string   `json:"html_url"`
			Action            string   `json:"action"`
			Head              string   `json:"head"`
			Base              string   `json:"base"`
			Reviewer          string   `json:"reviewer"`
			ChangedFiles      int      `json:"changed_files"`
			Additions         int      `json:"additions"`
			Deletions         int      `json:"deletions"`
			Automerge         string   `json:"automerge"`
			AutomergeReason   string   `json:"automerge_reason"`
			AutomergeReasons  []string `json:"automerge_reasons"`
			AutomergeFastPath string   `json:"automerge_fast_path"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		f := fields{
			repo:              firstNonEmpty(p.Repo, ev.Repo),
			prNumber:          p.PRNumber,
			prTitle:           p.Title,
			prURL:             p.HTMLURL,
			status:            p.Action,
			reviewer:          p.Reviewer,
			changed:           p.ChangedFiles,
			additions:         p.Additions,
			deletions:         p.Deletions,
			automerge:         p.Automerge,
			automergeReason:   p.AutomergeReason,
			automergeReasons:  p.AutomergeReasons,
			automergeFastPath: p.AutomergeFastPath,
		}
		if ev.Type == "pr_opened" {
			// Only pr_opened derives the stitched issue number (issue #553):
			// pr_review/pr_merged benefit from the alias pr_opened records,
			// so re-deriving on every lifecycle event is unnecessary.
			if m := prHeadIssueRegex.FindStringSubmatch(strings.TrimSpace(p.Head)); m != nil {
				if num, err := strconv.Atoi(m[1]); err == nil && num > 0 {
					f.linkedIssue = num
				}
			}
		}
		return f, true
	case "issue_created":
		if !n.filters[FilterIssueCreated] {
			return fields{}, false
		}
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			HTMLURL     string `json:"html_url"`
			Title       string `json:"title"`
			SessionID   string `json:"session_id"`
			Solve       bool   `json:"solve"`
			QueueSolve  bool   `json:"queue_solve"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		f := fields{
			repo:        firstNonEmpty(p.Repo, ev.Repo),
			issueNumber: p.IssueNumber,
			issueURL:    p.HTMLURL,
			issueTitle:  p.Title,
			sessionID:   firstNonEmpty(p.SessionID, ev.SessionID),
			solve:       p.Solve,
			queueSolve:  p.QueueSolve,
		}
		// Issue #784: mirror solve_started so the compact issue_created line
		// can end with the <link|Open session> deep link (the raw *Session:*
		// uuid line it replaces is dropped). The session_id here is client
		// controlled (POST /api/board/issues, TrimSpace-only), so sessionLink
		// validates it and renders no link for anything but safe ids.
		f.link = n.sessionLink(f.sessionID)
		return f, true
	case "release_created":
		if !n.filters[FilterReleaseCreated] {
			return fields{}, false
		}
		var p struct {
			Repo      string `json:"repo"`
			Tag       string `json:"tag"`
			HTMLURL   string `json:"html_url"`
			SessionID string `json:"session_id"`
			Origin    string `json:"origin"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		if strings.TrimSpace(p.Origin) == slackOriginMarker {
			// Issue #685: a Slack-sourced cut (!release) is already confirmed
			// in-thread; the notifier never re-posts it (mirrors the
			// DispatchOriginSlack skip for planner_session_started).
			return fields{}, false
		}
		f := fields{
			repo:       firstNonEmpty(p.Repo, ev.Repo),
			sessionID:  firstNonEmpty(p.SessionID, ev.SessionID),
			releaseTag: strings.TrimSpace(p.Tag),
			releaseURL: strings.TrimSpace(p.HTMLURL),
		}
		return f, true
	case "solve_started":
		if !n.filters[FilterSolveStarted] {
			return fields{}, false
		}
		var p struct {
			Repo        string `json:"repo"`
			IssueNumber int    `json:"issue_number"`
			SessionID   string `json:"session_id"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		f := fields{
			repo:        firstNonEmpty(p.Repo, ev.Repo),
			issueNumber: p.IssueNumber,
			sessionID:   firstNonEmpty(p.SessionID, ev.SessionID),
		}
		f.link = n.sessionLink(f.sessionID)
		return f, true
	case "planner_turn_end":
		if !n.filters[FilterPlannerTurnEnd] {
			return fields{}, false
		}
		var p struct {
			Repo      string `json:"repo"`
			SessionID string `json:"session_id"`
			Summary   string `json:"summary"`
			FullText  string `json:"full_text"` // issue #641: hub-enriched full latest assistant text
			// Verdict is the structured audit verdict (READY/HOLD) the hub
			// publishes for /audit turns (issue #639); empty on /plan turns.
			Verdict string `json:"verdict"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		f := fields{
			repo:      firstNonEmpty(p.Repo, ev.Repo),
			sessionID: firstNonEmpty(p.SessionID, ev.SessionID),
			summary:   p.Summary,
			fullText:  p.FullText,
			verdict:   strings.TrimSpace(p.Verdict),
		}
		f.link = n.sessionLink(f.sessionID)
		return f, true
	case "wave_wrapup":
		if !n.filters[FilterWaveWrapUp] {
			return fields{}, false
		}
		var p struct {
			SessionID string `json:"session_id"`
			Repo      string `json:"repo"`
			Tasks     []struct {
				Status string `json:"status"`
				Ref    string `json:"ref"`
			} `json:"tasks"`
		}
		if json.Unmarshal(ev.Payload, &p) != nil {
			return fields{}, false
		}
		// The hub-owned wave close-out (issue #845): the session id is the
		// ORIGINAL planner id on both delivery paths (the fork inherits the
		// thread mapping), and the refs are already repo-qualified and
		// length-bounded by the publisher; they still get the escape-then-
		// cap treatment at render time like every other dynamic segment.
		f := fields{
			repo:      firstNonEmpty(p.Repo, ev.Repo),
			sessionID: firstNonEmpty(p.SessionID, ev.SessionID),
		}
		for _, t := range p.Tasks {
			f.waveTasks = append(f.waveTasks, waveTaskFact{
				status: strings.TrimSpace(t.Status),
				ref:    strings.TrimSpace(t.Ref),
			})
		}
		f.link = n.sessionLink(f.sessionID)
		return f, true
	default:
		return fields{}, false
	}
}

// sessionIDPattern restricts session ids embedded in mrkdwn deep links to
// the hub/daemon-generated shape (uuids, short slug-style ids): URL-safe
// characters only and length-capped. Client-controlled ids (e.g. the
// POST /api/board/issues session_id, which is only TrimSpace'd) could
// otherwise inject mrkdwn-breaking characters (`>`, spaces) into the
// <link|label> or push the section past Slack's 3000-char limit; an invalid
// id fails closed to no link instead of rendering a forged/broken one.
var sessionIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// sessionLink builds the hub deep link to a session view when a public URL
// is configured (the SPA opens sessions at <publicURL>/#s/<id>). The id is
// validated first: garbage never reaches the mrkdwn URL unescaped.
func (n *Notifier) sessionLink(sessionID string) string {
	if n.publicURL == "" || !sessionIDPattern.MatchString(sessionID) {
		return ""
	}
	return n.publicURL + "/#s/" + sessionID
}

// sessionDraftLink builds the hub deep link to a session view with the
// issue-drafts panel selecting one draft ("#s/<id>?draft=<taskID>", the URL
// form the sessions-view draft panel resolves — issue #815). Same PublicURL
// gating and URL-safe id validation as sessionLink: the task id is
// hub-generated, but garbage still fails closed to no link rather than
// rendering a forged/broken mrkdwn URL.
func (n *Notifier) sessionDraftLink(sessionID, taskID string) string {
	base := n.sessionLink(sessionID)
	if base == "" || !sessionIDPattern.MatchString(taskID) {
		return ""
	}
	return base + "?draft=" + taskID
}

// taskLink builds the hub deep link to a board task card (the SPA opens
// tasks at <publicURL>/#task/<repo>/pr:<N> or .../issue:<N>) when a public
// URL is configured and the session carries a PR or issue anchor. PR wins
// over issue for the common case (it is the canonical cardKey() anchor in
// ui/static/board.js); findBoardCardByHash() is deliberately tolerant, also
// matching an issue:<N> anchor against a PR-keyed card whose issue_number
// is N, so a session anchored on the issue still resolves the card. The repo is validated before it reaches the URL. Note: the
// #task/ hash is only honored on the factory/flow views (bootView routes a
// boot-time hash there); a hashchange landing elsewhere toasts
// (warnTaskHashUnsupported) and switching views opens the card.
func (n *Notifier) taskLink(repo string, prNumber, issueNumber int) string {
	if n.publicURL == "" || !validRepoSlug(repo) {
		return ""
	}
	if prNumber > 0 {
		return fmt.Sprintf("%s/#task/%s/pr:%d", n.publicURL, repo, prNumber)
	}
	if issueNumber > 0 {
		return fmt.Sprintf("%s/#task/%s/issue:%d", n.publicURL, repo, issueNumber)
	}
	return ""
}

// ensureLeader reports whether this replica may post. No lock = always the
// leader. With a lock the claim is sticky (the first successful TryClaim is
// held across events and re-confirmed on every event, mirroring the board
// watcher); claim errors fail open — a duplicate poster only duplicates a
// chat message, while a stuck follower silences the channel entirely.
func (n *Notifier) ensureLeader(ctx context.Context) bool {
	if n.lock == nil {
		return true
	}
	rel, claimed, err := n.lock.TryClaim(ctx)
	if err != nil {
		if !n.leaderErrLogged {
			n.leaderErrLogged = true
			log.Printf("notify: leader liveness check failed (fail-open, still posting): %v", err)
		}
		return true
	}
	if !claimed {
		// Leadership lost: release the held claim before dropping the
		// reference (mirrors taskwatcher.go). The release func returns the
		// pinned pool connection; it is idempotent via sync.Once.
		if n.heldRelease != nil {
			n.heldRelease()
			n.heldRelease = nil
		}
		return false
	}
	n.leaderErrLogged = false
	// Always adopt the freshest release closure: the lock is sticky with
	// generation-based re-claims, and after a lost/re-acquired leadership
	// transition TryClaim hands out a NEW closure bound to the new pinned
	// conn. Keeping a stale (possibly already-executed) one would both leak
	// that fresh connection and turn the next release into a no-op
	// (mirrors taskwatcher.go, which re-assigns its release every tick).
	n.heldRelease = rel
	return true
}

// suppressed reports whether the key was already delivered within the
// cooldown. Expired entries are pruned when the map grows past its bound so
// a busy hub cannot leak keys. The key is recorded (markDelivered) only
// after a successful post, so failed deliveries can retry on the next event.
func (n *Notifier) suppressed(key string) bool {
	now := n.now()
	n.dedupMu.Lock()
	defer n.dedupMu.Unlock()
	if len(n.dedup) > maxDedupKeys {
		for k, last := range n.dedup {
			if now.Sub(last) >= n.cooldown {
				delete(n.dedup, k)
			}
		}
	}
	last, ok := n.dedup[key]
	return ok && now.Sub(last) < n.cooldown
}

// markDelivered records a successfully delivered key so repeats within the
// cooldown are suppressed. Called only after deliver reports success.
func (n *Notifier) markDelivered(key string) {
	n.dedupMu.Lock()
	defer n.dedupMu.Unlock()
	n.dedup[key] = n.now()
}

// deliver POSTs the Slack payload with a bounded per-attempt timeout and
// bounded retries (maxDeliverAttempts with exponential backoff), then drops
// the event. When key is non-empty and a thread mapping exists, the post
// carries thread_ts so the event replies into the session's root message
// (issue #505); a stale-ts rejection from Slack (see isStaleThreadError)
// re-roots exactly once with a fresh root message — the re-root gets its own
// attempt, never consuming the retry budget — whose ts then refreshes the
// mapping. On success the response's channel/ts are recorded (when present)
// so later events for the same key thread in. It reports whether delivery succeeded
// so the caller records the dedup key only on success. It only ever runs on
// the notifier goroutine and never surfaces an error to hub request handling.
// The webhook URL never appears in logs.
func (n *Notifier) deliver(ctx context.Context, ev events.Event, f fields, key string) bool {
	var drafts []slackifierDraftFact
	var taskDrafts []state.Task
	draftCount := 0
	if ev.Type == "planner_turn_end" {
		// Draft fan-out (issue #647): once the overview posts, one compact
		// message per drafted issue follows as thread replies. Zero drafts
		// keeps today's single-message behavior byte-for-byte. Computed
		// BEFORE the digest (both derive from the same fullText/summary) so
		// slackifyPlannerTurn can skip the deterministic draft-fact block
		// when the per-draft replies own the title rendering (issue #672
		// review: the Slackifier digest must not re-list what the fan-out
		// already renders).
		// Task-backed fan-out (issue #699): the durable TaskStore rows win
		// over the transcript's HTML draft blocks when the session has any —
		// same one-message-per-draft shape, keyed on the task id instead of
		// the fragile draftseam ordinal/fingerprint seam. Zero tasks (or no
		// store wired) keeps the transcript-parsing fallback.
		taskDrafts = n.taskList(ctx, f.sessionID)
		if len(taskDrafts) == 0 {
			drafts = plannerDraftFanOut(f)
		}
		if len(taskDrafts) > 0 {
			draftCount = len(taskDrafts)
		} else {
			draftCount = len(drafts)
		}
		// Opt-in stateless LLM digest (issue #595): fail-open, deterministic
		// render unchanged when disabled or on any LLM failure.
		f = n.slackifyPlannerTurn(ctx, f, draftCount > 0)
	}
	// Resolve the threaded state BEFORE rendering (issue #672): deliver is
	// the single place that knows whether this message replies into an
	// existing thread, and the render drops the redundant planner-turn
	// chrome exactly when it does.
	threaded := false
	var threadChannel, threadTS, creator string
	// deadThreadCh/deadThreadTS record the (channel, thread_ts) this
	// delivery's stale-thread recovery re-rooted away from (review on #893):
	// once the fresh root lands, every OTHER live ThreadStore row still
	// mapped to the dead thread is migrated onto it (migrateThreadSiblings).
	// ThreadStore is the persisted source of truth, so the migration must
	// happen here rather than in an in-memory root-summary redirect map
	// (which cannot survive a hub restart).
	var deadThreadCh, deadThreadTS string
	if key != "" {
		// The stored channel is informational (an incoming webhook always
		// posts to its bound channel); thread_ts drives the reply. createdBy
		// rides the same row (issue #786): the invoking Slack member the
		// listeners recorded when they rooted the thread.
		var ok bool
		var err error
		threadChannel, threadTS, creator, ok, err = n.threads.Lookup(ctx, key)
		switch {
		case err != nil:
			n.logThreadErr("thread lookup", err)
		case ok && threadTS != "":
			threaded = true
		}
		if !threaded {
			// Self-healing planner-thread alias (issue #553): a solve PR
			// whose head stitches to a planned issue threads its whole
			// lifecycle into the issue's /plan thread instead of a fresh PR
			// root. The alias is recorded under the PR key so pr_review and
			// pr_merged for the same PR find it directly (and a restart with
			// a Postgres-backed store keeps it); a miss falls through to
			// today's behavior — the PR roots under its own key.
			// The aliased channel rides along too (review on #894): a
			// stale rejection of this first threaded post records it as
			// deadThreadCh, and migrateThreadSiblings early-returns on an
			// empty channel — dropping it would strand every sibling row
			// of the aliased thread on the dead root.
			if ch, ts, ac, aok := n.aliasIssueThread(ctx, key, ev, f); aok {
				threaded = true
				threadChannel = ch
				threadTS = ts
				creator = ac
			}
		}
	}
	// Mention resolution (issue #786): when this delivery is a human-loop
	// trigger (an APPROVE'd PR the hub cannot automerge, or a session that
	// stalled awaiting a human turn), @-mention the thread's original author
	// so the moment is not a silent line in a busy channel. The creator
	// rides the thread row already resolved above (or the alias hit); no
	// creator, an expired row, a store error, or an ID outside the strict
	// Slack pattern renders the message as before — the mention is purely
	// additive and never gates delivery.
	if mentionTriggered(ev.Type, f) && slackUserIDPattern.MatchString(creator) {
		f.mention = "<@" + creator + ">"
	}
	payload := n.slackPayloadFor(ev, f, draftCount, threaded)
	if threaded {
		payload["thread_ts"] = threadTS
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("notify: marshal slack payload for %s: %v", ev.Type, err)
		return false
	}
	var lastErr error
	for attempt := 1; attempt <= maxDeliverAttempts; attempt++ {
		if attempt > 1 {
			backoff := n.retryDelay * time.Duration(1<<(attempt-2))
			select {
			case <-ctx.Done():
				return false
			case <-time.After(backoff):
			}
		}
		res, err := n.post(ctx, body)
		lastErr = err
		if err == nil {
			// Only a root post refreshes the mapping: the response ts of a
			// threaded reply is the reply's ts, not the root's, and the
			// root's TTL must not be perpetually extended by activity.
			if !threaded {
				// creator rides along on re-roots (issue #786): a stale-thread
				// rejection leaves the previously resolved creator in scope, and
				// the fresh root must not clobber the row's mention target — a
				// plain fresh root simply passes "" (creator is already empty).
				n.recordThread(ctx, key, res, creator)
				if deadThreadTS != "" {
					// Stale-thread re-root landed (review on #893): the fork
					// siblings' and issue:/pr: alias rows still point at the
					// dead thread — migrate them onto the fresh root now.
					n.migrateThreadSiblings(ctx, deadThreadCh, deadThreadTS, res.Channel, res.TS)
					// Migrate the in-memory root-summary bucket alongside the
					// ThreadStore rows (review on #894): solve_started,
					// pr_merged, and solve-side session_updated return the
					// bullet's recorded owner directly (no canonicalRootKey),
					// so a bucket left under the dead (ch, ts) would keep
					// chat.update'ing the dead root and stranding the
					// re-rooted root without a summary.
					n.migrateRootSummary(deadThreadCh, deadThreadTS, res.Channel, res.TS)
					if n.botToken != "" && res.Channel != "" && res.TS != "" {
						// Push the summary onto the freshly re-rooted root
						// immediately: no planner-side event may ever follow
						// (only solve-side events), and mergeKey's rendered
						// reset only re-renders on the NEXT event.
						n.updateRoot(ctx, threadRootKey(res.Channel, res.TS))
					}
				}
				n.mirrorIssueThread(ctx, ev, f, res.Channel, res.TS, creator)
			} else {
				// A threaded post replies into the root the existing mapping
				// points at; mirror the issue alias onto that same root,
				// propagating the source row's creator so the issue:/pr:
				// keys inherit it (issue #786).
				n.mirrorIssueThread(ctx, ev, f, threadChannel, threadTS, creator)
			}
			if len(drafts) > 0 {
				// Fan-out only after the overview landed: the per-draft
				// messages are "N drafts below" the overview (issue #647).
				n.postDraftMessages(ctx, key, f, drafts)
			}
			if len(taskDrafts) > 0 {
				// Task-backed fan-out (issue #699): same "after the overview
				// landed" ordering, rendered from the durable task rows.
				n.postTaskDraftMessages(ctx, key, f.sessionID, taskDrafts)
			}
			return true
		}
		if threaded && errors.Is(err, errStaleThread) {
			// The stored thread_ts is stale (message deleted / too old):
			// re-root exactly once with a fresh root message; the success
			// path below then refreshes the mapping. The re-root gets its
			// own attempt: don't consume the retry budget for it, and a
			// stale rejection on the last attempt must not drop the event.
			log.Printf("notify: slack rejected stored thread_ts for %s; re-rooting", key)
			deadThreadCh, deadThreadTS = threadChannel, threadTS
			delete(payload, "thread_ts")
			threaded = false
			attempt-- // loop post-statement restores the counter (safe: threaded is false now, so this branch cannot fire twice)
			// The re-root posts top-level, so a threaded planner turn gets its
			// header/footer chrome back (issue #672): re-render unthreaded.
			payload = n.slackPayloadFor(ev, f, draftCount, false)
			if body, err = json.Marshal(payload); err != nil {
				log.Printf("notify: marshal slack payload for %s: %v", ev.Type, err)
				return false
			}
		}
	}
	log.Printf("notify: dropping %s event after %d attempts: %v", ev.Type, maxDeliverAttempts, lastErr)
	return false
}

// slackPayloadFor assembles the Block Kit body for one delivery: the base
// event render (slackPayload) plus the draft fan-out overview hint when the
// fan-out is active (issue #647), the transport flags, and — for a threaded
// planner_turn_end — the chrome trim (issue #672). threaded and the draft
// count are the two states only deliver knows, so both are passed in rather
// than re-derived.
func (n *Notifier) slackPayloadFor(ev events.Event, f fields, drafts int, threaded bool) map[string]any {
	payload := slackPayload(ev.Type, f, drafts > 0, threaded)
	if drafts > 0 {
		addDraftOverviewHint(payload, drafts)
	}
	if n.botToken != "" {
		// Web API transport (issue #531): chat.postMessage requires an
		// explicit channel (a plain incoming webhook posts to its bound
		// channel instead). Validation guarantees channel is set here.
		payload["channel"] = n.channel
	}
	// Disable link unfurling on both transports (issue #540): session links
	// sit behind OAuth-gated hub auth and unfurl as giant billboards.
	// chat.postMessage and incoming webhooks both accept these flags.
	payload["unfurl_links"] = false
	payload["unfurl_media"] = false
	return payload
}

// aliasIssueThread resolves the planner-thread alias for a pr_opened event
// (issue #553): when the thread key is a pr:<repo>#<N> key and the head
// branch stitched to issue <M>, look up the issue's thread mapping
// ("issue:<repo>#<M>") and, on a hit, copy it under the PR key so later
// lifecycle events (pr_review/pr_merged) thread into the same /plan thread
// without re-deriving. The issue mapping is written by mirrorIssueThread on
// every issue_created delivery. The aliased creator (issue #786) rides
// along: the PR key inherits the issue row's creator, so a pr_review
// approved-not-automergeable trigger resolves the /plan session's Slack
// author through the pr:→issue: alias chain. Returns the aliased
// (channel, ts, creator) on a hit; on a miss (the issue was never planned
// via a mapped session, or the alias entry expired) nothing is recorded and
// the caller falls through to its own root.
func (n *Notifier) aliasIssueThread(ctx context.Context, key string, ev events.Event, f fields) (string, string, string, bool) {
	if ev.Type != "pr_opened" || f.linkedIssue <= 0 || !strings.HasPrefix(key, "pr:") {
		return "", "", "", false
	}
	repo := firstNonEmpty(f.repo, ev.Repo)
	if repo == "" {
		return "", "", "", false
	}
	issueKey := "issue:" + repo + "#" + strconv.Itoa(f.linkedIssue)
	ch, ts, creator, ok, err := n.threads.Lookup(ctx, issueKey)
	if err != nil {
		n.logThreadErr("thread lookup", err)
		return "", "", "", false
	}
	if !ok || ts == "" {
		// Alias miss: root the PR normally; never record a bogus alias.
		return "", "", "", false
	}
	if err := n.threads.Put(ctx, key, ch, ts, creator); err != nil {
		n.logThreadErr("thread record", err)
	}
	return ch, ts, creator, true
}

// mirrorIssueThread records the planner-thread alias for issue_created
// events (issue #553): under "issue:<repo>#<N>", the same (channel,
// thread_ts) the event just established — its fresh root when it rooted (a
// sessionless issue_created, or a session without a prior mapping), or the
// root it threaded into when it replied into the planner's /plan thread.
// This is the production writer of the issue key both aliasIssueThread (a
// pr_opened stitched to a planned issue) and the solve_started thread key
// (issue #551) read: without it neither could ever thread into the issue's
// /plan thread. The entry deliberately duplicates the forward
// mapping for the same thread_ts; the reverse lookup (LookupByThread, in
// both the memory and Postgres stores) deterministically prefers non-"#"
// session keys, so slackbot.forwardThreadReply never resolves a
// planner-thread reply to a dropped "#" key (the #555 review invariant).
// createdBy (issue #786) is the source row's creator: "" when the event
// rooted fresh (the notifier knows no human), or the Slack member ID of the
// thread it replied into, so the issue key inherits the /plan session's
// author for the pr:→issue: mention chain.
func (n *Notifier) mirrorIssueThread(ctx context.Context, ev events.Event, f fields, channel, ts, createdBy string) {
	if ev.Type != "issue_created" || channel == "" || ts == "" || f.issueNumber <= 0 {
		return
	}
	repo := firstNonEmpty(f.repo, ev.Repo)
	if repo == "" {
		return
	}
	if err := n.threads.Put(ctx, "issue:"+repo+"#"+strconv.Itoa(f.issueNumber), channel, ts, createdBy); err != nil {
		n.logThreadErr("thread record", err)
	}
}

// recordThread persists the root mapping after a successful ROOT post: when
// the response carries {ok, channel, ts}, later events for the same
// key reply into ts. The Web API transport (chat.postMessage) always
// answers with a ts, so thread correlation is active there; a plain Slack
// incoming webhook replies with text/plain "ok" and no ts. Keys without
// thread context and threaded replies leave the mapping
// untouched. A 2xx response without a ts (a plain Slack incoming webhook;
// only some gateway/sink shapes include it) leaves the mapping unset: the
// feature degrades to one root per event (the pre-#505 behavior), and the
// missing ts is logged once so silent no-op threading is observable in
// production instead of failing silently.
//
// createdBy (issue #786) rides the row: "" for a plain fresh root, or the
// previously resolved creator on a stale-thread re-root so the mention
// target survives the root refresh.
func (n *Notifier) recordThread(ctx context.Context, key string, res slackPostResult, createdBy string) {
	if key == "" {
		return
	}
	if res.TS == "" {
		if !n.threadNoTsLogged {
			n.threadNoTsLogged = true
			log.Printf("notify: slack response for %s root post carried no ts (plain incoming webhooks reply 'ok'); thread correlation inactive until the sink returns a ts", key)
		}
		return
	}
	if err := n.threads.Put(ctx, key, res.Channel, res.TS, createdBy); err != nil {
		n.logThreadErr("thread record", err)
	}
}

// migrateThreadSiblings migrates every live ThreadStore row still mapped to
// the (channel, thread_ts) a stale-thread re-root just abandoned onto the
// fresh root (review on #893): the re-root's recordThread re-Puts only the
// re-rooting key's own row, so fork siblings (forkSession copies the
// mapping, issue #780) and the issue:/pr: alias keys keep resolving to the
// dead thread — their next events would re-root individually (each
// splitting the lineage onto a third ts) or re-seed under the dead root.
// ThreadStore is the persisted source of truth, so migrating its rows here
// makes both the Postgres and memory stores — and any post-restart
// rehydrate — converge on the single re-rooted thread, with no in-memory
// redirect state. Each row keeps its own creator (pass-through Lookup;
// even an empty one cannot clobber a stored non-empty creator, per the
// ThreadStore contract). Best-effort like every thread write: a failed
// migration only means the sibling re-roots on its next event (the
// pre-#893 behavior). The re-rooting key's own row is skipped by the
// dead-ts check — recordThread already re-Put it onto the fresh root.
func (n *Notifier) migrateThreadSiblings(ctx context.Context, deadChannel, deadTS, channel, ts string) {
	if deadChannel == "" || deadTS == "" || channel == "" || ts == "" || deadTS == ts {
		return
	}
	keys, err := n.threads.LookupAllByThread(ctx, deadChannel, deadTS)
	if err != nil {
		n.logThreadErr("thread sibling lookup", err)
		return
	}
	for _, k := range keys {
		// Re-check the row before migrating: it may already point
		// elsewhere (concurrent writer) or have expired since the reverse
		// lookup.
		if _, curTS, createdBy, ok, err := n.threads.Lookup(ctx, k); err != nil {
			n.logThreadErr("thread sibling lookup", err)
			continue
		} else if !ok || curTS != deadTS {
			continue
		} else if err := n.threads.Put(ctx, k, channel, ts, createdBy); err != nil {
			n.logThreadErr("thread sibling migrate", err)
		}
	}
}

// logThreadErr logs the first thread-store failure only: a broken store
// degrades threading (every event re-roots) but must never spam the log or
// fail delivery.
func (n *Notifier) logThreadErr(what string, err error) {
	if !n.threadErrLogged {
		n.threadErrLogged = true
		log.Printf("notify: %s failed (continuing unthreaded): %v", what, err)
	}
}

// migrateRootSummary folds the in-memory root-summary bucket accumulated
// under the (channel, thread_ts) a stale-thread re-root just abandoned onto
// the fresh root's canonical bucket key, and re-homes the canonical
// registrations still pointing at the dead key (review on #894): the
// ThreadStore migration (migrateThreadSiblings/recordThread) only covers
// the persisted rows — solve_started, pr_merged, and solve-side
// session_updated return the bullet's recorded owner directly (no
// canonicalRootKey), so without this fold updateRoot would keep pushing to
// the dead (ch, ts), hit errStaleThread, and markRendered the dead bucket,
// leaving the re-rooted root without a summary whenever only solve-side
// events follow a re-root. mergeKey resets the bucket's rendered body, so
// the caller's follow-up updateRoot (or the next event) re-pushes. No-op on
// empty or unchanged coordinates (mirrors migrateThreadSiblings' guard).
func (n *Notifier) migrateRootSummary(deadChannel, deadTS, channel, ts string) {
	if deadChannel == "" || deadTS == "" || channel == "" || ts == "" || (deadChannel == channel && deadTS == ts) {
		return
	}
	oldKey, newKey := threadRootKey(deadChannel, deadTS), threadRootKey(channel, ts)
	n.summaries.mergeKey(oldKey, newKey)
	// Re-home the session registrations so a later fold (canonicalRootKey /
	// rehomeDeadCanonical) sees prev == newKey instead of the dead key.
	for _, sid := range n.summaries.canonicalSessions(oldKey) {
		n.summaries.recordCanonical(sid, newKey)
	}
}

// slackPostResult is the parsed Slack webhook response. A JSON reply is
// {"ok":true,"channel":...,"ts":...}; a plain incoming webhook replies with
// text/plain "ok" and no ts (Channel/TS stay empty — thread correlation is
// inert, delivery still succeeds).
type slackPostResult struct {
	Channel string
	TS      string
}

// errStaleThread marks a Slack rejection of the stored thread_ts: the
// caller re-roots with a fresh root message.
var errStaleThread = errors.New("notify: slack rejected the stored thread_ts")

// isStaleThreadError reports whether a Slack error string means the stored
// thread_ts is unusable (deleted / aged out / not visible). The vocabulary
// differs by transport: incoming webhooks historically reported msg_ts /
// not_in_channel, while the Web API (chat.postMessage, issue #531) reports
// thread_not_found / cant_see_thread for the same conditions; chat.update
// on a deleted message (root summary, issue #574) reports message_not_found.
func isStaleThreadError(slackErr string) bool {
	return strings.Contains(slackErr, "msg_ts") ||
		strings.Contains(slackErr, "not_in_channel") ||
		strings.Contains(slackErr, "thread_not_found") ||
		strings.Contains(slackErr, "cant_see_thread") ||
		strings.Contains(slackErr, "message_not_found")
}

// post performs one bounded delivery attempt against the configured
// transport: the Slack Web API (chat.postMessage with
// Authorization: Bearer <token>, issue #531) when a Bot Token is set, else
// the incoming webhook. Non-2xx counts as a failure; a 2xx response carrying
// ok:false is a failure too (webhook and Web API errors can both arrive with
// 200). A body naming a stale-thread error code maps to errStaleThread
// regardless of status. An empty or unparseable body (e.g. the plain
// incoming webhook's text/plain "ok") is treated as success without a
// recorded ts — delivery succeeds, threading stays inactive. Neither the
// webhook URL nor the bot token appears in errors or logs.
func (n *Notifier) post(ctx context.Context, body []byte) (slackPostResult, error) {
	rctx, cancel := context.WithTimeout(ctx, DefaultDeliverTimeout)
	defer cancel()
	target, sink := n.webhookURL, "slack webhook"
	if n.botToken != "" {
		target, sink = n.apiURL, "slack api"
	}
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			return slackPostResult{}, uerr.Err
		}
		return slackPostResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if n.botToken != "" {
		req.Header.Set("Authorization", "Bearer "+n.botToken)
	}
	resp, err := n.client.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			// url.Error embeds the full request URL (the secret webhook);
			// unwrap it so failure logs never carry the secret.
			return slackPostResult{}, uerr.Err
		}
		return slackPostResult{}, err
	}
	var raw []byte
	if resp.Body != nil {
		raw, _ = io.ReadAll(io.LimitReader(resp.Body, maxLoggedBodyBytes))
		_ = resp.Body.Close()
	}
	var parsed struct {
		OK      *bool  `json:"ok"`
		Channel string `json:"channel"`
		TS      string `json:"ts"`
		Error   string `json:"error"`
	}
	_ = json.Unmarshal(raw, &parsed) // best effort: tolerate non-JSON bodies
	res := slackPostResult{Channel: parsed.Channel, TS: parsed.TS}
	if isStaleThreadError(parsed.Error) {
		return res, errStaleThread
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return res, fmt.Errorf("%s returned status %d", sink, resp.StatusCode)
	}
	if parsed.OK != nil && !*parsed.OK {
		return res, fmt.Errorf("%s rejected payload: %s", sink, parsed.Error)
	}
	return res, nil
}

// slackEscape escapes Slack's mrkdwn control characters (& -> &amp;,
// < -> &lt;, > -> &gt;) so user-influenced values (repo, egress host/reason,
// deployment tag, session id) cannot inject live links or mentions like
// <!channel> or <@U123> into the ops channel. Applied to every dynamic
// value; the constructed <link|label> URL is left unescaped on purpose.
func slackEscape(s string) string {
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")
	return strings.ReplaceAll(s, ">", "&gt;")
}

// slackPayload builds the JSON Block Kit body for one event. The compact
// status events (session_updated, egress_denied, pr_opened/pr_review/
// pr_merged, issue_created, release_created, solve_started) render as a
// single scannable mrkdwn line via compactStatusLine (issue #784) and never
// reach the shared tail below. hideDraftTitles and threaded adjust ONLY the
// planner_turn_end render (issues #672/#647):
// hideDraftTitles (the draft fan-out is posting per-draft messages) omits the
// overview's draft title bullets — the "*Draft i/N*" replies are the
// canonical title rendering; threaded (the message replies into the session's
// root) omits the redundant "Planner turn complete" header block and the
// *Session:*/ *Repo:* / Open session tail lines the root already carries.
// A threaded turn with no body text at all (empty digest/verdict/summary)
// falls back to one minimal line so the section is never empty — Slack
// rejects empty mrkdwn sections with invalid_blocks. Every other event type
// and the unthreaded turn render is unchanged.
func slackPayload(eventType string, f fields, hideDraftTitles, threaded bool) map[string]any {
	// Compact status render (issue #784): one mrkdwn line "*Label:* <body>"
	// with inline links — no header block, no *Session:*/*Repo:* field
	// lines. Everything else (deployment_updated, planner_turn_end, unknown
	// types) keeps the header-block-plus-field-list render below.
	if line, ok := compactStatusLine(eventType, f); ok {
		return map[string]any{
			"text": line,
			"blocks": []map[string]any{
				{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": line}},
			},
		}
	}
	var title string
	var lines []string
	switch eventType {
	case "deployment_updated":
		// Issue #666: no header/title block — the body's first line IS the
		// root: bold "Deployment" followed by the unbolded version and
		// environment ("*Deployment* v1.2.3 production"). All events for the
		// (repo, tag) key thread under one root, so the status line keeps the
		// deploying/verified/failed/rolled_back transitions visible in the
		// conversation.
		if head := strings.TrimSpace(slackEscape(f.deployTag) + " " + slackEscape(f.deployEnv)); head != "" {
			lines = append(lines, "*Deployment* "+head)
		}
		if f.status != "" {
			lines = append(lines, fmt.Sprintf("*Status:* %s", slackEscape(f.status)))
		}
	case "planner_turn_end":
		// A threaded turn replies into the session's root, where every bot
		// reply is a turn by construction (issue #672): no header block,
		// no title line in the fallback text (applied below).
		if !threaded {
			title = "Planner turn complete"
		}
		// The turn summary is the final assistant message excerpt: daemon-
		// capped at 2 KB and hub-capped again, but still user/model-
		// controlled. Rendered readably (issue #569): plannerSlackText
		// keeps the line structure, collapses issue-draft blocks to title
		// bullets, converts minimal GFM to mrkdwn, and escapes dynamic
		// text before any controlled mrkdwn marker is inserted (no line
		// forgery, no forged links/mentions), capped well under Slack's
		// 3000-char section limit. The shared tail adds the *Session:*/
		// *Repo:* lines and the session deep link — except on threaded
		// turns, which drop it (issue #672; applied below).
		if d := strings.TrimSpace(f.digest); d != "" {
			// Slackifier digest (issue #595): model output, already run through
			// the escape-then-convert path (plannerMarkdown) and capped below,
			// so it is posted verbatim like the deterministic render. Audit
			// digests (issue #639) lead with the verdict themselves.
			lines = append(lines, d)
		} else {
			// Verdict-first fallback (issue #639): when the Slackifier is off
			// or failed open and the event carries an audit verdict, the plain
			// verdict line leads before the summary body so the verdict is
			// never lost to the 2000-rune cap or buried prose.
			if v := auditVerdictLine(f.verdict); v != "" {
				lines = append(lines, v)
			}
			// Source selection (issue #653): prefer the hub-enriched fullText
			// when present, falling back to the summary tail only when the
			// hub's transcript read failed. f.summary is the TAIL 2 KB of the
			// final message: a turn ending mid-draft leaves the opening
			// "BEGIN issue-draft" marker outside the excerpt, so the sliced
			// draft body (## Problem / ## Requested Changes / marker
			// fragments) would dump verbatim into Slack. fullText carries the
			// intact markers, letting plannerSlackText collapse complete
			// draft blocks to their title bullets.
			s := strings.TrimSpace(f.fullText)
			if s == "" {
				s = strings.TrimSpace(f.summary)
			}
			if s != "" {
				// With the draft fan-out active the per-draft "*Draft i/N*"
				// replies are the canonical title/depends rendering, so the
				// overview skips the title bullets (issue #672); the zero-draft
				// and summary-fallback renders keep them byte-for-byte.
				lines = append(lines, plannerSlackText(s, f.verdict != "", !hideDraftTitles))
			}
		}
	default:
		title = eventType
	}
	// threadedTurn (issue #672): a planner_turn_end delivered as a thread
	// reply drops the shared tail — the root and the initial Session: reply
	// already carry it. Every other event type's tail is unchanged.
	threadedTurn := eventType == "planner_turn_end" && threaded
	if !threadedTurn && f.sessionID != "" {
		// session_id can arrive client-controlled (e.g. the board
		// create-issue request body), so cap/flatten it like the other
		// dynamic section lines to prevent mrkdwn line forgery or Slack
		// invalid_blocks rejections.
		lines = append(lines, fmt.Sprintf("*Session:* %s", oneLine(slackEscape(f.sessionID), 256)))
	}
	if !threadedTurn && f.repo != "" {
		// repo arrives from the create request (handleCreateSession) or
		// daemon state without a length cap (only the request body limit
		// applies), so cap it like the other dynamic section lines.
		lines = append(lines, fmt.Sprintf("*Repo:* %s", oneLine(slackEscape(f.repo), 256)))
	}
	if f.taskLink != "" {
		label := "Open task"
		if f.prNumber <= 0 && f.issueNumber > 0 {
			label = fmt.Sprintf("Open issue #%d", f.issueNumber)
		} else if f.prNumber > 0 {
			label = fmt.Sprintf("Open task #%d", f.prNumber)
		}
		lines = append(lines, fmt.Sprintf("<%s|%s>", f.taskLink, label))
	}
	if !threadedTurn && f.link != "" {
		lines = append(lines, fmt.Sprintf("<%s|Open session>", f.link))
	}
	if strings.TrimSpace(strings.Join(lines, "\n")) == "" {
		// Empty-body fallback (issue #672 review): key on the trimmed body,
		// not len(lines) == 0 — plannerSlackText can return an
		// all-whitespace string (e.g. a summary consisting solely of
		// untitled issue-draft blocks yields only inter-block whitespace),
		// which would slip past a length check and still leave the section
		// empty; Slack rejects the payload with invalid_blocks, failing
		// every retry. The threaded turn drops the shared tail above, and
		// an unthreaded turn without session id or repo renders the same
		// empty body, so the gate covers both. Keep one minimal line so the
		// body is never empty: the *Session:* line when a session id exists,
		// else a bare placeholder.
		if f.sessionID != "" {
			lines = append(lines, fmt.Sprintf("*Session:* %s", oneLine(slackEscape(f.sessionID), 256)))
		} else {
			lines = append(lines, "Planner turn ended")
		}
	}
	body := strings.Join(lines, "\n")
	text := body
	blocks := []map[string]any{
		{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": body}},
	}
	if threadedTurn {
		// Threaded turn (issue #672): the header block and the plain-text
		// title line are root chrome — the threaded reply is body only.
	} else if title != "" {
		text = title + "\n" + body
		blocks = append([]map[string]any{
			{"type": "header", "text": map[string]any{"type": "plain_text", "text": title}},
		}, blocks...)
	}
	return map[string]any{
		"text":   text,
		"blocks": blocks,
	}
}

// compactStatusLine renders a status event as a single scannable mrkdwn line
// (issue #784): "*Label:* <inline body>" with inline <url|label> links and
// parenthesized suffixes — no header block, no *Session:*/*Repo:*/
// *Issue:*/ *PR:* field lines. Safety invariants carried over from the old
// field-list render: dynamic text (session name/branch/host/reason, issue/PR
// titles, reviewer) is slackEscape'd BEFORE the oneLine caps so escaper-dense
// values cannot forge mrkdwn lines or push the section past Slack's limits;
// URL values only reach the mrkdwn unescaped when they pass the strict
// pattern gates (issueURLPattern/prURLPattern/releaseURLPattern/
// validRepoSlug), else plain escaped text; deep links (task card, then the
// session view) append inline. Returns ok=false for event types that keep
// the content/threaded render (deployment_updated, planner_turn_end, and
// unknown types).
func compactStatusLine(eventType string, f fields) (string, bool) {
	var label string
	var parts []string
	switch eventType {
	case "session_updated":
		// The label conveys the outcome, not just the state change
		// (issue #510): a closed run reads as a result (with its PR when
		// there is one), and a needs-attention run surfaces the end reason
		// inline.
		switch f.status {
		case "closed":
			label = "Session closed"
		case "needs-attention":
			label = "Session needs-attention"
		default:
			label = "Session " + slackEscape(f.status)
		}
		name := strings.TrimSpace(f.sessionName)
		if name == "" && f.sessionID != "" {
			name = shortSessionID(f.sessionID)
		}
		if name != "" {
			// session_name is user-controlled (UI rename / set_session_name)
			// and arrives uncapped from daemon state; Slack rejects mrkdwn
			// section text over 3000 chars (invalid_blocks), silently
			// dropping the alert. Escape BEFORE truncating so the line stays
			// bounded for any content (oneLine flattens whitespace;
			// truncation may split an entity, harmless in mrkdwn).
			parts = append(parts, oneLine(slackEscape(name), 256))
		}
		if f.kind != "" && f.kind != "interactive" {
			parts = append(parts, slackEscape(f.kind))
		}
		if f.branch != "" {
			// branch is daemon-reported (git rev-parse) and merged on
			// ingest with no length cap; same escape-then-cap treatment as
			// the name so a giant branch name cannot push the section past
			// Slack's 3000-char limit (invalid_blocks).
			parts = append(parts, oneLine(slackEscape(f.branch), 256))
		}
		if why := oneLine(slackEscape(firstNonEmpty(strings.TrimSpace(f.endReason), f.sessionErr)), 124); why != "" {
			// The end reason is daemon-controlled and possibly escaper-dense
			// (common in daemon errors); escape BEFORE the rune cap so the
			// line stays bounded regardless of content.
			parts = append(parts, "\u2014 "+why)
		}
		if f.issueNumber > 0 {
			parts = append(parts, fmt.Sprintf("(#%d)", f.issueNumber))
		}
		if f.prNumber > 0 {
			parts = append(parts, fmt.Sprintf("(%s ready for review)", prLine(f.repo, f.prNumber)))
		}
	case "egress_denied":
		label = "Egress denied"
		// host and reason derive from egressdetect over the ingested
		// transcript (sandbox-agent-controlled, unbounded regex matches);
		// a multi-KB single token would push the section past Slack's
		// 3000-char limit (invalid_blocks) and drop the alert, so apply
		// the same escape-then-cap treatment as the session name/branch.
		if f.host != "" {
			parts = append(parts, oneLine(slackEscape(f.host), 256))
		}
		if f.reason != "" {
			parts = append(parts, oneLine(slackEscape(f.reason), 256))
		}
	case "pr_opened", "pr_review", "pr_merged":
		switch eventType {
		case "pr_opened":
			label = "PR opened"
		case "pr_review":
			if f.status == "changes_requested" {
				label = "PR changes requested"
			} else {
				label = "PR approved"
			}
		default:
			label = "PR merged"
		}
		// PR identity: a live <url|title (#N)> link (or plain "PR #N" text
		// when no safe URL is available), exactly as the old render's first
		// line. Diff stats land on opened/merged (issue #784): the payload
		// carries changed_files/additions/deletions for every action.
		parts = append(parts, prEventLine(f))
		switch eventType {
		case "pr_opened":
			if f.status == "ready_for_review" {
				parts = append(parts, "(Draft \u2192 ready for review)")
			}
			if stats := prDiffStats(f); stats != "" {
				parts = append(parts, "\u2014 "+stats)
			}
		case "pr_review":
			if f.reviewer != "" {
				parts = append(parts, "\u2014 by @"+slackEscape(f.reviewer))
			}
		case "pr_merged":
			if stats := prDiffStats(f); stats != "" {
				parts = append(parts, "\u2014 "+stats)
			}
		}
		// Merge-gate verdict chip (issue #785): "\u2014 automerge" when the PR
		// can ride the hub's automerge track, "\u2014 no automerge (trail)"
		// when it definitively cannot, and the neutral "\u2014 automerge:
		// verdict pending" statement when the verdict inputs were not cached
		// at publish time — never silence, which readers reasonably read as
		// "fine" (issue #988).
		if chip := prAutomergeChip(f, eventType); chip != "" {
			parts = append(parts, chip)
		}
	case "issue_created":
		label = "Issue created"
		// repo#N identity: a live <url|repo#N> link when the html_url
		// matches the strict issue pattern (or is constructible from a
		// validated repo slug), else plain text (mirrors prEventLine).
		ref := fmt.Sprintf("Issue #%d", f.issueNumber)
		if validRepoSlug(f.repo) {
			ref = fmt.Sprintf("%s#%d", f.repo, f.issueNumber)
		}
		if issueURLPattern.MatchString(f.issueURL) {
			parts = append(parts, fmt.Sprintf("<%s|%s>", f.issueURL, ref))
		} else if validRepoSlug(f.repo) {
			parts = append(parts, fmt.Sprintf("<https://github.com/%s/issues/%d|%s>", f.repo, f.issueNumber, ref))
		} else {
			parts = append(parts, ref)
		}
		if t := oneLine(slackEscape(strings.TrimSpace(f.issueTitle)), 256); t != "" {
			parts = append(parts, t)
		}
		switch {
		case f.solve:
			parts = append(parts, "(solve queued)")
		case f.queueSolve:
			parts = append(parts, "(solve queue requested)")
		}
	case "release_created":
		label = "Release created"
		// repo#tag identity: a live <html_url|repo#tag> link when the
		// event's html_url matches the strict release-tag pattern, else
		// plain escaped tag text (nothing dynamic reaches the mrkdwn
		// unescaped — mirrors the issue_created fallback, without a
		// constructed URL since tags may contain slashes and the release
		// URL is not always constructible from repo+tag alone).
		ref := slackEscape(strings.TrimSpace(f.releaseTag))
		if ref != "" && validRepoSlug(f.repo) {
			ref = slackEscape(f.repo) + "#" + ref
		}
		if releaseURLPattern.MatchString(f.releaseURL) {
			if ref != "" {
				parts = append(parts, fmt.Sprintf("<%s|%s>", f.releaseURL, ref))
			} else {
				parts = append(parts, fmt.Sprintf("<%s|release>", f.releaseURL))
			}
		} else if ref != "" {
			parts = append(parts, ref)
		}
	case "solve_started":
		label = "Solve started"
		// repo#N identity: a live link constructed from the validated repo
		// slug (mirrors the issue_created fallback), else plain text.
		if f.issueNumber > 0 {
			if validRepoSlug(f.repo) {
				parts = append(parts, fmt.Sprintf("<https://github.com/%s/issues/%d|%s#%d>", f.repo, f.issueNumber, f.repo, f.issueNumber))
			} else {
				parts = append(parts, fmt.Sprintf("Issue #%d", f.issueNumber))
			}
		}
	case "wave_wrapup":
		// Hub-owned wave close-out (issue #845): a deterministic tally
		// line — terminal counts plus repo-qualified task/PR refs — with
		// the trailing <link|Open session> deep link appended by the
		// shared tail below. One message per wave: no LLM digest, no
		// draft fan-out.
		label = "Wave wrap-up"
		done, abandoned := 0, 0
		var refs []string
		for _, t := range f.waveTasks {
			switch t.status {
			case "done":
				done++
			case "abandoned":
				abandoned++
			}
			// Refs are hub-constructed but travel through the event log
			// (and a future hub version could enrich them); the same
			// escape-then-cap treatment as every other dynamic segment
			// keeps an escaper-dense or oversized value from forging
			// mrkdwn or pushing the section past Slack's limits.
			if r := oneLine(slackEscape(t.ref), 64); r != "" {
				refs = append(refs, r)
			}
		}
		noun := "tasks"
		if len(f.waveTasks) == 1 {
			noun = "task"
		}
		parts = append(parts, fmt.Sprintf("\u2705 all %d %s landed (%d done, %d abandoned)", len(f.waveTasks), noun, done, abandoned))
		// Cap the ref list so a large wave stays bounded; the "+N more"
		// suffix keeps the hidden count visible rather than silent.
		const maxWaveRefs = 10
		if more := len(refs) - maxWaveRefs; more > 0 {
			refs = refs[:maxWaveRefs]
			parts = append(parts, fmt.Sprintf("(+%d more)", more))
		}
		parts = append(parts, refs...)
	default:
		return "", false
	}
	// Mention lead-in (issue #786): a human-loop trigger (approved-but-
	// blocked PR, needs-attention stall) @-mentions the thread's original
	// author as the first body segment. The token is built ONLY from a
	// creator that matched slackUserIDPattern (deliver's resolver), so it
	// deliberately bypasses slackEscape — escaping would render the
	// mention inert — exactly the way the validated session/task link
	// tokens below bypass it (TestSessionLinkNotEscaped).
	if f.mention != "" {
		parts = append([]string{f.mention}, parts...)
	}
	// Deep links close the line inline: the board task card (when the event
	// carries one) then the session view, matching the old render's trailing
	// link lines.
	if f.taskLink != "" {
		linkLabel := "Open task"
		if f.prNumber <= 0 && f.issueNumber > 0 {
			linkLabel = fmt.Sprintf("Open issue #%d", f.issueNumber)
		} else if f.prNumber > 0 {
			linkLabel = fmt.Sprintf("Open task #%d", f.prNumber)
		}
		parts = append(parts, fmt.Sprintf("<%s|%s>", f.taskLink, linkLabel))
	}
	if f.link != "" {
		parts = append(parts, fmt.Sprintf("<%s|Open session>", f.link))
	}
	line := "*" + label + ":*"
	if body := strings.Join(parts, " "); strings.TrimSpace(body) != "" {
		line += " " + body
	}
	return line, true
}

// prDiffStats renders the PR diff stats ("10 files, +1151/−13") for the
// compact PR lines (issue #784); empty when the event carries no stats.
func prDiffStats(f fields) string {
	if f.changed <= 0 && f.additions <= 0 && f.deletions <= 0 {
		return ""
	}
	return fmt.Sprintf("%d files, +%d/\u2212%d", f.changed, f.additions, f.deletions)
}

// prAutomergeChip renders the merge-gate verdict chip (issue #785,
// detail-parity since issue #967, full gate trail since issue #988):
// "\u2014 automerge" for an eligible PR — "\u2014 automerge (maintainer
// approved)" when the verdict names the gar v0.15.0 fast path as the
// passing gate — and "\u2014 no automerge (trail)" for a blocked one, the
// trail exposing the ordered failing gates (see automergeReasonTrail) so a
// label-lead reason never implies a label-only fix when policy gates also
// fail. The trail names repo-controlled policy content (glob patterns,
// label names, cap numbers), so it gets the same escape-then-cap treatment
// as the other dynamic segments. Any other value ("unknown", a merged event
// with no determinable outcome, or an event from a hub older than the
// field) renders the neutral "\u2014 automerge: verdict pending" statement
// instead of silence (issue #988): readers must never read "no chip" as
// "automergeable".
func prAutomergeChip(f fields, eventType string) string {
	switch f.automerge {
	case "eligible":
		if eventType == "pr_merged" && f.automergeFastPath != "" {
			// A merged PR tells the outcome, not a stale prediction (#967):
			// the hub only stamps "eligible" on a merged event when the
			// outcome was determinable (fast-path approval on the merge SHA
			// or the opt-in label).
			if f.automergeFastPath == "maintainer-approval" {
				return "\u2014 automerge (maintainer approved)"
			}
			return "\u2014 automerge (policy)"
		}
		if f.automergeFastPath == "maintainer-approval" {
			return "\u2014 automerge (maintainer approved)"
		}
		return "\u2014 automerge"
	case "blocked":
		trail := automergeReasonTrail(f)
		if trail == "" {
			return "\u2014 no automerge"
		}
		return "\u2014 no automerge (" + trail + ")"
	default:
		// Unknown verdict (inputs not cached at publish time, an undeterminable
		// merge, or an event from an older hub): an explicit neutral statement,
		// never silence (issue #988). "verdictFromCache" stays the single
		// verdict source — unknown is a rendered state, not a new verdict.
		return "\u2014 automerge: verdict pending"
	}
}

// maxChipReasons bounds the number of failing gates a blocked chip names
// before the "+N more" wrap (issue #988; wave-wrap-up precedent).
const maxChipReasons = 3

// automergeReasonTrail renders the ordered gate trail behind a blocked
// verdict (issue #988): the leading reason plus the remaining failing gates
// joined with "; ", capped at maxChipReasons with a "(+N more)" wrap —
// matching the full trail the board badge's policy modal exposes
// (BoardPolicy.AutomergeReasons), so the chip never implies a label-only
// fix while policy gates also fail. Events from hubs older than the trail
// field fall back to the single legacy automergeReason. Each reason names
// repo-controlled policy content, so it is escaped-then-capped like the
// other dynamic segments, and the joined trail gets a final bound (Slack
// rejects sections over 3000 chars).
func automergeReasonTrail(f fields) string {
	reasons := f.automergeReasons
	if len(reasons) == 0 && strings.TrimSpace(f.automergeReason) != "" {
		reasons = []string{f.automergeReason}
	}
	if len(reasons) == 0 {
		return ""
	}
	shown := reasons
	if len(shown) > maxChipReasons {
		shown = shown[:maxChipReasons]
	}
	parts := make([]string, 0, len(shown)+1)
	for _, r := range shown {
		if r = oneLine(slackEscape(strings.TrimSpace(r)), 120); r != "" {
			parts = append(parts, r)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	trail := strings.Join(parts, "; ")
	if more := len(reasons) - len(shown); more > 0 {
		trail += fmt.Sprintf(" (+%d more)", more)
	}
	return oneLine(trail, 480)
}

// slackUserIDPattern is the strict Slack user-ID pattern a stored thread
// creator must match before it becomes a live <@USERID> mention (issue
// #786): a user/bot/workspace-app ID starts with U/W and is followed by at
// least 5 uppercase-alphanumeric characters, anchored end-to-end so no
// mrkdwn-breaking tail can ride along. Anchoring matters because the token
// bypasses slackEscape (the escape would kill the mention): an injected or
// corrupted stored value that fails the pattern renders as nothing at all
// (fail open — the message renders as before), never as escaped text or a
// forged mention. Same bypass-by-validation posture as the session/task
// deep links (sessionIDPattern, TestSessionLinkNotEscaped).
var slackUserIDPattern = regexp.MustCompile(`^[USW][A-Z0-9]{5,}$`)

// mentionTriggered reports whether an event is a human-loop trigger whose
// delivery should @-mention the thread's original author (issue #786): a
// pr_review whose derived state is "approved" while the automerge verdict
// (issue #785) is "blocked" — the PR needs a human to merge it — and a
// session_updated needs-attention stall awaiting a human turn. Future
// human-loop signals (e.g. the board's needs-human label) reuse the same
// predicate plus the creator resolver in deliver.
func mentionTriggered(eventType string, f fields) bool {
	switch eventType {
	case "session_updated":
		return f.status == "needs-attention"
	case "pr_review":
		return f.status == "approved" && f.automerge == "blocked"
	}
	return false
}

// issueURLPattern mirrors prURLPattern for issues: the strict github.com
// issue URL an event's html_url must match to reach the mrkdwn unescaped.
var issueURLPattern = regexp.MustCompile(`^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/issues/[0-9]+$`)

// releaseURLPattern is the strict github.com release-tag URL a release_created
// event's html_url must match to reach the mrkdwn unescaped (issue #685). The
// tag segment admits the full tag charset (letters, digits, '.', '_', '-',
// '/', and '+'; the hub validates tags up front as whitespace/control-free).
var releaseURLPattern = regexp.MustCompile(`^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/releases/tag/[A-Za-z0-9_./+-]+$`)

// prEventLine renders the PR identity line for pr_opened/pr_review/
// pr_merged events (issue #511): a live <url|title (#N)> link, falling back
// to plain "PR #N" text when no safe URL is available. The link URL comes
// from the event's html_url only when it matches the strict github.com PR
// pattern below, else it is constructed from the validated repo slug and PR
// number — nothing dynamic reaches the mrkdwn unescaped (the title is
// escaped and capped).
var prURLPattern = regexp.MustCompile(`^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[0-9]+$`)

func prEventLine(f fields) string {
	label := fmt.Sprintf("PR #%d", f.prNumber)
	if t := oneLine(slackEscape(strings.TrimSpace(f.prTitle)), 120); t != "" {
		label = fmt.Sprintf("%s (#%d)", t, f.prNumber)
	}
	if prURLPattern.MatchString(f.prURL) {
		return fmt.Sprintf("<%s|%s>", f.prURL, label)
	}
	if validRepoSlug(f.repo) {
		return fmt.Sprintf("<https://github.com/%s/pull/%d|%s>", f.repo, f.prNumber, label)
	}
	return label
}

// prLine renders the linked pull request: a live <url|label> link when the
// repo is an "owner/name" slug (the board is GitHub-only), otherwise plain
// "PR #n" text. The URL is constructed only from a validated slug and an
// int, so nothing dynamic reaches the mrkdwn unescaped.
func prLine(repo string, prNumber int) string {
	if validRepoSlug(repo) {
		return fmt.Sprintf("<https://github.com/%s/pull/%d|PR #%d>", repo, prNumber, prNumber)
	}
	return fmt.Sprintf("PR #%d", prNumber)
}

// validRepoSlug reports whether repo is an "owner/name" slug (mirrors
// pkg/hub validBoardRepo; duplicated because pkg/hub imports pkg/hub/notify
// and cannot be imported back).
func validRepoSlug(repo string) bool {
	// repo arrives unvalidated from the create request / daemon flush, so
	// cap it at the longest possible GitHub owner/name slug (39 + 1 + 100
	// bytes); a giant charset-valid slug would otherwise push the mrkdwn
	// section past Slack's 3000-char limit (invalid_blocks drops the alert).
	if len(repo) > 140 {
		return false
	}
	if !notifyRepoPattern.MatchString(repo) {
		return false
	}
	for _, part := range strings.Split(repo, "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	return true
}

// shortSessionID abbreviates a long session id for the Session line: full
// ids stay readable, ids over 12 runes get a trailing ellipsis.
func shortSessionID(id string) string {
	r := []rune(id)
	if len(r) <= 12 {
		return id
	}
	return string(r[:12]) + "\u2026"
}

// issue-draft block markers: the same HTML-comment markers the planner
// prompt (agents/planner.md) and the UI draft extractor (ui/static/board.js
// extractMarkedDrafts) use for Submit-as-Issue drafts.
const (
	issueDraftBegin = "<!-- BEGIN issue-draft -->"
	issueDraftEnd   = "<!-- END issue-draft -->"
)

var (
	// issueDraftTitleRe extracts the "Title:" line of an issue-draft block
	// (mirrors board.js extractIssueDraft's title match, which also allows
	// spacing around the colon).
	issueDraftTitleRe = regexp.MustCompile(`(?im)^[ \t]*Title[ \t]*:[ \t]*(.+?)[ \t]*$`)
	// headingLineRe matches a GFM heading line (## heading); Slack mrkdwn
	// has no heading syntax.
	headingLineRe = regexp.MustCompile(`^\s*#{1,6}\s+(.*)$`)
	// doubleBoldRe matches GFM **bold** spans (Slack mrkdwn bold is a
	// single asterisk; single-asterisk bold needs no conversion).
	doubleBoldRe = regexp.MustCompile(`\*\*(.+?)\*\*`)
)

// plannerSlackText renders the planner_turn_end summary for a Slack mrkdwn
// section (issue #569), replacing the old oneLine flattening while keeping
// its escaping guarantees:
//   - issue-draft blocks (BEGIN/END issue-draft marker pairs) are collapsed
//     to one bullet per block's "Title:" line — the raw Problem/Requested
//     Changes/Verification bodies are never emitted — with any non-draft
//     prose (converted below) kept above the bullet list; audit turns
//     (audit=true, issue #639) additionally mark each bullet !submit-ready
//     (a hint that replying !submit creates the issue), the full drafts and
//     report staying in the hub session transcript;
//   - newline structure is preserved (Slack mrkdwn sections support
//     newlines);
//   - dynamic text is escaped via slackEscape BEFORE the controlled mrkdwn
//     markers (*bold*, headings) are inserted, so forged asterisks, angle
//     brackets, or mention syntax cannot inject live links/mentions, and no
//     url-pipe-label link can reach Slack from summary text;
//   - the result is capped at 2000 runes (escape-then-cap, matching the
//     header-fix pattern), well under Slack's 3000-char mrkdwn limit.
//     The bullet list gets budget reserved BEFORE the cap runs (bullets are
//     appended after the prose, so a naive cap would drop them entirely on
//     long turns), and prose is capped by keeping its TAIL — the turn's
//     concluding lines — with a leading ellipsis, not its head (issue #653
//     review: fullText inputs are up to 24 KB, so head-keeping lost the
//     draft bullets AND the conclusion).
//   - draft-marker scanning is fence-aware: BEGIN/END issue-draft markers
//     inside fenced code blocks are ignored and their bodies stay in the
//     prose, mirroring extractSlackifierDraftFacts' maskSlackifierFencedRegions
//     scan, so a fenced example of the draft format cannot masquerade as a
//     real draft (issue #653 review).
//
// draftBullets (issue #672) gates the title-bullet list: when the draft
// fan-out is posting per-draft messages the "*Draft i/N*" replies are the
// canonical title/depends rendering and the overview passes false — the
// blocks are still scanned out of the prose (their bodies never leak), but
// no bullets (and therefore no audit !submit suffixes) render. The audit
// flag only annotates the bullets, so it has no effect when draftBullets is
// false.
func plannerSlackText(summary string, audit bool, draftBullets bool) string {
	const (
		maxRunes      = 2000
		minProseRunes = 200 // floor kept for the prose when the bullet block alone is huge
		ellipsis      = "\u2026"
	)
	var prose, bullets []string
	// Fence-aware marker scan: masking blanks fenced regions byte-for-byte
	// (preserving offsets), so markers found in the masked text exist at the
	// same offset in the original and block bodies are sliced from raw.
	masked := maskSlackifierFencedRegions(summary)
	rest, raw := masked, summary
	for {
		b := strings.Index(rest, issueDraftBegin)
		if b < 0 {
			break
		}
		begin := b + len(issueDraftBegin)
		tail := rest[begin:]
		e := strings.Index(tail, issueDraftEnd)
		if e < 0 {
			// Unterminated block (mirrors board.js: ignored as a draft):
			// keep the remaining text as ordinary prose — including the
			// prose before the dangling marker (issue #653 review: an
			// earlier fix appended only raw[b:], silently dropping the
			// text between the last complete draft and the marker).
			prose = append(prose, raw)
			raw = ""
			break
		}
		prose = append(prose, raw[:b])
		if draftBullets {
			if m := issueDraftTitleRe.FindStringSubmatch(raw[begin : begin+e]); m != nil {
				if t := strings.TrimSpace(m[1]); t != "" {
					bullet := "\u2022 " + plannerMarkdownLine(t)
					if audit {
						// Audit follow-ups (issue #639): flagged !submit-ready —
						// replying `!submit` in the thread creates the issue.
						bullet += " \u2014 reply `!submit` to create this issue"
					}
					bullets = append(bullets, bullet)
				}
			}
		}
		rest = tail[e+len(issueDraftEnd):]
		raw = raw[begin+e+len(issueDraftEnd):]
	}
	prose = append(prose, raw)
	out := plannerMarkdown(strings.Join(prose, ""))
	if len(bullets) > 0 {
		bulletBlock := strings.Join(bullets, "\n")
		// Reserve budget for the bullet list before capping: a single
		// payload-controlled Title: line could otherwise consume the whole
		// cap, so head-cap the bullet block (keeping the earliest bullets)
		// and cap the prose to what remains, tail-keeping.
		if r := []rune(bulletBlock); len(r) > maxRunes-minProseRunes {
			bulletBlock = string(r[:maxRunes-minProseRunes-1]) + ellipsis
		}
		budget := maxRunes - len([]rune(bulletBlock)) - 1 // the separating newline
		out = strings.TrimRight(out, " \t\n")
		if r := []rune(out); len(r) > budget {
			if budget <= 1 {
				out = ellipsis
			} else {
				out = ellipsis + string(r[len(r)-(budget-1):])
			}
		}
		if out != "" {
			out += "\n"
		}
		out += bulletBlock
	} else {
		// Escape-then-cap: bound the final text regardless of entity-heavy
		// content (slackEscape may expand the length); truncation may split an
		// entity, which is harmless in mrkdwn (mirrors oneLine's cap). Keep
		// the TAIL (the turn's conclusion) with a leading ellipsis.
		if r := []rune(out); len(r) > maxRunes {
			out = ellipsis + string(r[len(r)-maxRunes+1:])
		}
	}
	return out
}

// auditVerdictLine renders the verdict-first fallback line (issue #639):
// "*Verdict:* READY" / "*Verdict:* HOLD" for audit turns, "" when the event
// carries no verdict (non-audit planner turns render byte-for-byte as
// before). The verdict is payload-controlled, so it is uppercased, escaped,
// and capped like the other controlled section lines before the controlled
// *Verdict:* marker is inserted.
func auditVerdictLine(verdict string) string {
	v := oneLine(slackEscape(strings.ToUpper(strings.TrimSpace(verdict))), 64)
	if v == "" {
		return ""
	}
	return "*Verdict:* " + v
}

// plannerMarkdown converts GFM-flavored planner prose to Slack mrkdwn with
// minimal, safe conversions (see plannerSlackText): per-line, "## heading"
// becomes a bold all-caps line and **bold** becomes *bold*; bullets pass
// through untouched. Newlines are preserved.
func plannerMarkdown(s string) string {
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		lines[i] = plannerMarkdownLine(line)
	}
	return strings.Join(lines, "\n")
}

// plannerMarkdownLine applies the minimal GFM → mrkdwn conversion to one
// line: slackEscape runs FIRST on the dynamic text, and only the controlled
// markers (*bold*, heading lines) are inserted afterwards.
func plannerMarkdownLine(line string) string {
	if m := headingLineRe.FindStringSubmatch(line); m != nil {
		// Slack mrkdwn has no heading syntax: render as a bold all-caps
		// line. Uppercase and escape the raw heading text, then wrap in the
		// controlled *bold* markers.
		return "*" + slackEscape(strings.ToUpper(strings.TrimSpace(m[1]))) + "*"
	}
	// Escape first (so <, >, & are inert), then collapse GFM **bold** to
	// mrkdwn *bold*. Single-asterisk spans are already mrkdwn bold.
	return doubleBoldRe.ReplaceAllString(slackEscape(line), "*$1*")
}

// oneLine flattens s to a single truncated line (newlines/extra whitespace
// collapsed, capped at max runes with an ellipsis) so an end reason or
// error string cannot blow up the title.
func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > max {
		return string(r[:max-1]) + "\u2026"
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func nonEmpty(vals []string) []string {
	var out []string
	for _, v := range vals {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}
