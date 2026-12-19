// GitHub App / repo-scope / auth startup wiring of session-hub, extracted
// from main.go verbatim (issue #607, step 3/3 of the cmd/session-hub
// refactor): the GitHub App token-provider construction, repo-scope
// fail-fast validation and shared authorizer, the admin/allowed-user list
// parsing, the repo-cache TTL sentinel, and the signing-key startup guard.
// Pure move: no flag, env var, default, log message, or emission-order
// change; the moved strings are byte-identical.
package main

import (
	"errors"
	"log"
	"net/url"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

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

// resolveSigningKey applies the startup length guard to
// resolveTokenSigningKey: the raw bytes are used as-is (no decoding);
// non-empty but too short is a misconfiguration that must not silently
// degrade to per-process tokens. Whitespace-only values are treated as
// unset (nil key) so the guard and the key actually handed to hub.Config
// always agree — otherwise a short, predictable whitespace key would
// silently enable key mode.
func resolveSigningKey(raw string) []byte {
	signingKey := resolveTokenSigningKey(raw)
	if len(signingKey) > 0 && len(signingKey) < 32 {
		log.Fatalf("invalid --token-signing-key: must be at least 32 bytes (raw bytes, no decoding) or empty")
	}
	return signingKey
}

// validateAuthStartupFlags checks the --auth-mode and --public-url values at
// startup (moved verbatim from main(); messages byte-identical): an
// unrecognized auth mode fails fast, and an explicit --public-url must be an
// absolute http(s) URL with a host.
func validateAuthStartupFlags(authMode, publicURL string) {
	if mode := strings.ToLower(strings.TrimSpace(authMode)); mode != "" && mode != "none" && mode != "proxy-headers" {
		log.Fatalf("invalid --auth-mode=%q (want none or proxy-headers)", authMode)
	}
	if p := strings.TrimSpace(publicURL); p != "" {
		u, err := url.Parse(p)
		if err != nil || u.Scheme == "" || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			log.Fatalf("invalid --public-url=%q (want an absolute http(s) URL like https://agents.example.com)", publicURL)
		}
	}
}

// buildRepoScopeAuth runs the repo-scope fail-fast validation and
// constructs the shared repo-scope authorizer (moved verbatim from main()).
// Returns nil (AllowAll in the hub, allowlist-only in Slack) when
// --auth-repo-scope is off.
//
// The authorizer also gets the persisted-grant seam (issue #721): the
// Postgres authz_grants table when --database-url is set (grants survive
// restarts and replicas), the in-memory fallback otherwise. On a
// rate-limited collaborator lookup a cold process may then serve a
// recently confirmed positive grant within its stale-grace window instead
// of failing closed.
func buildRepoScopeAuth(tokenProvider hub.TokenProvider, authRepoScope bool, hubRole string, authMode string, repoCacheTTL time.Duration, pgStore *state.PostgresStateStore) hub.RepoAuthorizer {
	// Repo-scope fail-fast (issues #583/#584): refuse to boot misconfigured
	// rather than run unenforced.
	if err := validateRepoScopeFlags(authRepoScope, hubRole, authMode, tokenProvider != nil); err != nil {
		log.Fatalf("%v", err)
	}

	// Repo-scope authorizer (issue #583/#584): one shared GitHub-backed
	// authorizer for the hub HTTP/SSE gates and the Slack listener, or nil
	// (AllowAll in the hub, allowlist-only in Slack) when the flag is off.
	var repoScopeAuthorizer hub.RepoAuthorizer
	if authRepoScope {
		authorizer := hub.NewGitHubRepoAuthorizer(tokenProvider, "", repoCacheTTL, 0)
		if pgStore != nil {
			authorizer.SetAuthzGrants(state.NewPostgresAuthzGrantStore(pgStore))
		} else {
			authorizer.SetAuthzGrants(state.NewMemoryAuthzGrantStore())
		}
		repoScopeAuthorizer = authorizer
	}
	return repoScopeAuthorizer
}

// parseUserList parses a comma-separated allowlist flag value (moved
// verbatim from main()): entries are trimmed and empty entries dropped; an
// all-empty value yields nil (unchanged nil-ness semantics).
func parseUserList(raw string) []string {
	var users []string
	for _, u := range strings.Split(raw, ",") {
		if u = strings.TrimSpace(u); u != "" {
			users = append(users, u)
		}
	}
	return users
}

// resolveRepoCacheTTL maps the --repo-cache-ttl flag value to the
// hub.Config.RepoListCacheTTL sentinel (moved verbatim from main()).
func resolveRepoCacheTTL(flagTTL time.Duration) time.Duration {
	// Explicit 0 disables caching; a zero hub value defaults to 5m, so the
	// disabled state is passed as an explicit negative sentinel.
	if flagTTL != 0 {
		return flagTTL
	}
	return -time.Nanosecond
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
//
// The proxy-headers requirement is exempted for hubRole == "ingestor" (issue
// #627): the ingestor serves no browser traffic (its HTTP surface is the
// webhook receiver plus probes), so there is no authenticated-HTTP-identity
// path to protect — its repo-scope identities come from SLACK_USER_MAP, not
// proxy headers. The GitHub App token-provider requirement stays for every
// role (the Slack-side authorizer mints installation tokens regardless).
func validateRepoScopeFlags(repoScope bool, hubRole string, authMode string, hasTokenProvider bool) error {
	if !repoScope {
		return nil
	}
	if hubRole != "ingestor" && !strings.EqualFold(strings.TrimSpace(authMode), "proxy-headers") {
		return errors.New("--auth-repo-scope=true requires --auth-mode=proxy-headers (no authenticated identities to enforce repo scope against)")
	}
	if !hasTokenProvider {
		return errors.New("--auth-repo-scope=true requires the GitHub App installation token provider (--github-app-id, --github-app-installation-id and --github-app-private-key-path)")
	}
	return nil
}
