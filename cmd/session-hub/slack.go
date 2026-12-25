// Slack surface of session-hub (issues #504/#505/#533/#584/#595), extracted
// from main.go verbatim (issue #606, step 2/3 of the cmd/session-hub
// refactor): the notify thread-store construction, the outbound notifier
// credential resolution, the inbound Socket Mode listener wiring, and the
// Slack-only helper functions. Pure move: no flag, env var, default, log
// message, or emission-order change.
package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/slackbot"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// buildNotifyThreads builds the Slack thread correlation store (issue
// #505): Postgres-backed when --database-url is configured, so a session's
// Slack thread survives hub restarts and is shared across replicas. Nil
// without Postgres: the notifier falls back to its in-memory per-replica map
// (threads may re-root on replica change — documented known limitation).
func buildNotifyThreads(pgStore *state.PostgresStateStore, hubRole string, appToken, channel *string) notify.ThreadStore {
	var notifyThreads notify.ThreadStore
	if pgStore != nil {
		notifyThreads = state.NewPostgresNotifyThreadStore(pgStore, notify.DefaultThreadTTL)
	} else if slackSocketEnabled(hubRole, *appToken, *channel) {
		// Share one in-memory store between the notifier and the inbound
		// listener (issue #533): /plan roots recorded by the listener must be
		// visible to the notifier's thread correlation (and vice versa).
		notifyThreads = notify.NewMemoryThreadStore(notify.DefaultThreadTTL)
	}
	return notifyThreads
}

// resolveNotifySlackCredentials resolves the outbound notifier credentials.
// Slack notifier (issue #504): web replicas run no notifier (issue #520) —
// only the single ingestor writer (role=ingestor) or the single-process hub
// (role=all) does, and the writer runs it unconditionally (no leader lock,
// issue #520).
func resolveNotifySlackCredentials(hubRole string, webhookURL, botToken, channel *string) (notifySlackURL, notifyBotToken, notifyChannel string) {
	notifySlackURL = strings.TrimSpace(*webhookURL)
	notifyBotToken = strings.TrimSpace(*botToken)
	notifyChannel = strings.TrimSpace(*channel)
	if hubRole == "web" {
		notifySlackURL = ""
		notifyBotToken = ""
		notifyChannel = ""
	}
	return notifySlackURL, notifyBotToken, notifyChannel
}

// logOutboundNotifierEnabled logs the outbound notifier startup line once
// its credentials are resolved (issue #504).
func logOutboundNotifierEnabled(notifySlackURL, notifyBotToken string, notifyFilters *string) {
	if notifySlackURL != "" || notifyBotToken != "" {
		log.Printf("hub outbound notifier enabled (Slack %s, filters=%q)", map[bool]string{true: "bot token", false: "webhook"}[notifyBotToken != ""], strings.TrimSpace(*notifyFilters))
	}
}

// startSlackSocketListener wires the Slack Socket Mode inbound listener
// (issue #533): opt-in and fail-closed.
// Runs only on role=all or role=ingestor — the single-replica tier, so
// zero duplicate command deliveries — and never on web. Socket Mode is an
// outbound WebSocket dialed via apps.connections.open, so no Ingress /
// oauth2-proxy changes are needed and the sandbox no-new-egress invariant
// is untouched (the hub itself, not a sandbox, dials Slack's API host).
func startSlackSocketListener(hubRole string, appToken, botToken, channel, allowedUsers, userMap, reactionActions, publicURL, llmEndpoint, llmModel, llmToken *string, autoResume *bool, repoScopeAuthorizer hub.RepoAuthorizer, srv *hub.Server, notifyThreads notify.ThreadStore, notifySlackURL, notifyBotToken, notifyChannel string, githubAppTokenProvider hub.TokenProvider, userStore state.UserStore) {
	if !slackSocketEnabled(hubRole, *appToken, *channel) {
		return
	}
	// Repo-scope enforcement (issue #584): the shared authorizer built
	// above (nil when --auth-repo-scope is off) leaves the listener's
	// allowlist-only behavior untouched.
	// The inbound listener roots /plan threads in --slack-channel while
	// the outbound notifier posts session events with its own transport:
	// mismatched channels (or a webhook-only notifier, which cannot reply
	// in-thread at all) make the notifier re-root /plan threads and
	// overwrite the shared thread mapping — warn loudly at startup.
	if warn := slackThreadRoutingWarning(*channel, notifySlackURL, notifyBotToken, notifyChannel); warn != "" {
		log.Printf("WARNING: %s", warn)
	}
	dispatch := srv.Dispatch()
	l, lerr := slackbot.New(slackbot.Config{
		AppToken:           *appToken,
		BotToken:           *botToken,
		Channel:            *channel,
		AllowedUsers:       *allowedUsers,
		UserMap:            *userMap,
		ReactionActions:    *reactionActions,
		Authorizer:         repoScopeAuthorizer,
		SessionRepo:        srv.SessionRepo,
		AuditReleaseTarget: srv.AuditReleaseTarget,
		PublicURL:          strings.TrimSpace(*publicURL),
		Threads:            notifyThreads,
		Dispatch:           dispatch,
		AutoResume:         *autoResume,
		Tokens:             githubAppTokenProvider,
		DraftSubmitter:     dispatch,
		LLMEndpoint:        strings.TrimSpace(*llmEndpoint),
		LLMModel:           strings.TrimSpace(*llmModel),
		LLMToken:           strings.TrimSpace(*llmToken),
		DraftRegistry:      dispatch,
		DraftSelector:      dispatch,
		// Unified Slack→GitHub identity (issue #870): senders without a
		// static --slack-user-map entry resolve their GitHub login through
		// the hub UserStore (nil in DirStore/dev mode = static map only).
		Users: userStore,
		// Task-backed reaction resolution + submit (issue #699): the same
		// DispatchClient surfaces the notifier's task_notifications receipts
		// (in-process or web-tier HTTP).
		TaskNotifications: dispatch,
		TaskSubmitter:     dispatch,
		ReleaseCreator:    srv.CreateRelease,
		// Dispatch-aware cut (issues #723, #755): runs the repo's release
		// workflow when it has one, else the tag-first default cut, else
		// CreateRelease with the explicit --release opt-in.
		ReleaseDispatcher: srv.CutRelease,
		TagExists:         srv.TagExists,
		ReleaseExists:     srv.ReleaseExists,
		ReleasePublisher:  srv.PublishReleaseCreated,
		// Tag-first cuts (issue #961) publish no release_created event,
		// so they arm the release watch (issue #850) through this seam.
		ReleaseWatchArmer: srv.ArmReleaseWatchForCut,
		LatestTag:         func(repo string) (string, bool) { return srv.LatestTag(repo) },
	})
	if lerr != nil {
		log.Printf("slackbot disabled (config: %v)", lerr)
	} else if l != nil {
		l.Start(context.Background())
		if slackLLMEnabled(*llmEndpoint, *llmModel) {
			log.Printf("slack LLM features enabled (slackifier + submit-intent routing, model=%s)", strings.TrimSpace(*llmModel))
		}
		log.Printf("slack socket-mode listener enabled (commands /plan /solve /fix /create /audit; in-thread !solve/!fix/!create/!submit/!close/!release; draft-message reactions; auto-resume=%t)", *autoResume)
	}
}

// parseSlackUserMap parses the static --slack-user-map value into a Slack
// member-ID → GitHub login map for UserStore bootstrap seeding (issue
// #870). Malformed entries (missing colon or an empty side) are skipped
// with a warning: seeding is best-effort and must never fail startup —
// the listener (slackbot.New) parses the same value strictly and reports
// the misconfiguration at its own layer.
func parseSlackUserMap(raw string) map[string]string {
	out := map[string]string{}
	for _, entry := range strings.Split(raw, ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		uid, login, found := strings.Cut(entry, ":")
		uid, login = strings.TrimSpace(uid), strings.TrimSpace(login)
		if !found || uid == "" || login == "" {
			log.Printf("WARNING: ignoring malformed --slack-user-map entry %q (want slackMemberId:githubLogin pairs)", entry)
			continue
		}
		out[uid] = login
	}
	return out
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
