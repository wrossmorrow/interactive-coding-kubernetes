package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// RepoPermission is an ordered GitHub repository permission level. Levels are
// ordered so a permission grant satisfies any check at or below it:
// PermNone < PermRead < PermWrite < PermAdmin. A PermAdmin grant therefore
// satisfies a PermWrite+ check.
type RepoPermission int

const (
	// PermNone means no access: not a collaborator, the repository is not
	// visible, or the permission could not be determined (fail-closed).
	PermNone RepoPermission = iota
	// PermRead covers GitHub "read"/"triage" collaboration.
	PermRead
	// PermWrite covers GitHub "write" collaboration.
	PermWrite
	// PermAdmin covers GitHub "admin" collaboration ("maintain" maps to
	// PermWrite: maintainers hold every write capability but not admin
	// capabilities such as deleting the repository).
	PermAdmin
)

// String renders the permission for logs and tests.
func (p RepoPermission) String() string {
	switch p {
	case PermRead:
		return "read"
	case PermWrite:
		return "write"
	case PermAdmin:
		return "admin"
	default:
		return "none"
	}
}

// RepoAuthorizer answers which GitHub repository permission a user holds on a
// repository, for opt-in per-user scoping of multi-user hubs.
//
// The bool result reports a *positive, authoritative* grant: true only when
// the permission was determined with confidence and is at least PermRead.
// Definitive denials (e.g. a 200 "none" permission response) and transient
// failures (upstream error, timeout) are indistinguishable to callers and
// both resolve to (PermNone, false). Every implementation is fail-closed:
// any doubt (upstream error, unknown permission, missing configuration) must
// resolve to (PermNone, false) — an error is never read as a grant.
type RepoAuthorizer interface {
	AuthorizeRepo(ctx context.Context, username, owner, repo string) (RepoPermission, bool)
}

// AllowAllAuthorizer is the default, opt-out authorizer: it grants
// PermAdmin/true for every user and repository and makes zero GitHub API
// calls. Hubs that do not configure per-user scoping (auth.mode=none,
// auth.mode=proxy-headers, `just dev`) use it, so their behavior is
// unchanged.
type AllowAllAuthorizer struct{}

var _ RepoAuthorizer = AllowAllAuthorizer{}

// AuthorizeRepo always returns (PermAdmin, true).
func (AllowAllAuthorizer) AuthorizeRepo(context.Context, string, string, string) (RepoPermission, bool) {
	return PermAdmin, true
}

// Default TTLs for GitHubRepoAuthorizer results. Negative results
// (PermNone) cache for NegativeTTL so a permission *grant* propagates
// quickly while denials stay cheap.
const (
	// DefaultAuthzTTL is the positive-result cache TTL.
	DefaultAuthzTTL = 5 * time.Minute
	// DefaultAuthzNegativeTTL is the PermNone (deny) cache TTL.
	DefaultAuthzNegativeTTL = time.Minute
	// defaultAuthzStaleGrace bounds how long a previously granted positive
	// permission may be served when GitHub returns a rate-limit error.
	defaultAuthzStaleGrace = time.Hour
)

// GitHubRepoAuthorizer resolves repository permissions against the GitHub
// collaborator-permission endpoint:
//
//	GET {baseURL}/repos/{owner}/{repo}/collaborators/{username}/permission
//
// using the hub's existing TokenProvider / GitHubAppTokenProvider
// installation-token mechanism (the same one the board fetcher and wake
// watcher use). No user OAuth tokens are stored or forwarded.
//
// The GitHub App must hold the "Members: read" repository permission for
// this endpoint to answer 200 for installation tokens. A misconfigured App
// fails closed: 403 responses resolve to PermNone (deny-all), which is safe.
//
// Fail-closed rules: HTTP 404 (no repository access / not a collaborator),
// HTTP 403 (App lacks Members: read), any other non-200 status (including
// 5xx), network errors, token errors, a nil TokenProvider, or an
// empty/unknown permission string all resolve to (PermNone, false). An
// upstream error never grants access.
//
// Results are cached in memory per (username, owner, repo) with TTL for
// positive results and a shorter TTL for denials. Concurrent cache misses
// for the same key coalesce into a single upstream call (singleflight).
// Denials caused by the leader caller's own context cancellation are not
// cached (they say nothing about GitHub's answer), though the result is
// still published to concurrent followers.
type GitHubRepoAuthorizer struct {
	tokens  TokenProvider
	baseURL string
	client  *http.Client
	ttl     time.Duration
	negTTL  time.Duration

	mu       sync.Mutex
	cache    map[string]*authzEntry
	stale    map[string]*authzEntry
	inflight map[string]*authzCall
}

type authzEntry struct {
	perm       RepoPermission
	allow      bool
	expiresAt  time.Time
	staleUntil time.Time
}

// authzCall is one in-flight upstream lookup that concurrent callers wait on.
type authzCall struct {
	done  chan struct{}
	perm  RepoPermission
	allow bool
}

// NewGitHubRepoAuthorizer returns an authorizer backed by the GitHub
// collaborator-permission endpoint. tokens mints installation tokens (nil →
// deny-all, fail-closed); baseURL is the GitHub API root ("" →
// https://api.github.com); ttl and negTTL are the positive/negative cache
// TTLs (zero → DefaultAuthzTTL / DefaultAuthzNegativeTTL).
func NewGitHubRepoAuthorizer(tokens TokenProvider, baseURL string, ttl, negTTL time.Duration) *GitHubRepoAuthorizer {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = "https://api.github.com"
	}
	if ttl <= 0 {
		ttl = DefaultAuthzTTL
	}
	if negTTL <= 0 {
		negTTL = DefaultAuthzNegativeTTL
	}
	return &GitHubRepoAuthorizer{
		tokens:   tokens,
		baseURL:  strings.TrimRight(baseURL, "/"),
		client:   &http.Client{Timeout: 15 * time.Second},
		ttl:      ttl,
		negTTL:   negTTL,
		cache:    make(map[string]*authzEntry),
		stale:    make(map[string]*authzEntry),
		inflight: make(map[string]*authzCall),
	}
}

var _ RepoAuthorizer = (*GitHubRepoAuthorizer)(nil)

// AuthorizeRepo returns the user's permission on owner/repo. Every failure
// mode (nil token provider, token error, 404/403/5xx, network error,
// unknown permission string, caller context cancellation while waiting on
// a concurrent lookup) resolves to (PermNone, false).
func (a *GitHubRepoAuthorizer) AuthorizeRepo(ctx context.Context, username, owner, repo string) (RepoPermission, bool) {
	username = strings.TrimSpace(username)
	owner = strings.TrimSpace(owner)
	repo = strings.TrimSpace(repo)
	if username == "" || owner == "" || repo == "" {
		return PermNone, false
	}
	key := username + "|" + owner + "/" + repo

	a.mu.Lock()
	if e, ok := a.cache[key]; ok && time.Now().Before(e.expiresAt) {
		a.mu.Unlock()
		return e.perm, e.allow
	}
	if c, ok := a.inflight[key]; ok {
		// Another goroutine is already fetching this key; wait on it
		// instead of stampeding the upstream API — but honor our own
		// context so a cancelled caller (e.g. a disconnected HTTP client)
		// is not held for the leader's upstream round-trip. Fail closed.
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return PermNone, false
		case <-c.done:
			return c.perm, c.allow
		}
	}
	c := &authzCall{done: make(chan struct{})}
	a.inflight[key] = c
	a.mu.Unlock()

	perm, allow, rateLimited := a.fetch(ctx, username, owner, repo)

	a.mu.Lock()
	now := time.Now()
	a.pruneAuthzCacheLocked(now)
	if rateLimited {
		if s, ok := a.stale[key]; ok && now.Before(s.staleUntil) {
			log.Printf("authz: GitHub rate limited for %s/%s; serving stale cached permission for %s", owner, repo, username)
			perm, allow = s.perm, true
			a.cache[key] = &authzEntry{perm: s.perm, allow: true, expiresAt: now.Add(a.negTTL)}
		} else if ctx.Err() == nil {
			a.cache[key] = &authzEntry{perm: PermNone, allow: false, expiresAt: now.Add(a.negTTL)}
		}
	} else if ctx.Err() == nil {
		// The leader's context was cancelled mid-fetch (e.g. an HTTP
		// client disconnected). The resulting PermNone says nothing about
		// GitHub's answer, so do not cache the denial — but still publish
		// it to concurrent followers below (fail-closed either way).
		ttl := a.ttl
		if allow {
			a.stale[key] = &authzEntry{perm: perm, allow: true, staleUntil: now.Add(defaultAuthzStaleGrace)}
		} else {
			delete(a.stale, key)
		}
		if perm == PermNone {
			ttl = a.negTTL
		}
		a.cache[key] = &authzEntry{perm: perm, allow: allow, expiresAt: now.Add(ttl)}
	}
	delete(a.inflight, key)
	a.mu.Unlock()

	c.perm, c.allow = perm, allow
	close(c.done)
	return perm, allow
}

// maxAuthzCacheEntries bounds the in-memory cache so a long-lived hub
// serving many distinct (user, repo) keys cannot grow it without limit.
const maxAuthzCacheEntries = 4096

// pruneAuthzCacheLocked drops expired cache entries so one-off keys (e.g.
// typo'd or inaccessible repos) do not accumulate, and hard-clears the map
// if entry churn exceeds maxAuthzCacheEntries. Clearing is safe: the cache
// is purely an optimization and every lookup path is fail-closed. Caller
// holds a.mu.
func (a *GitHubRepoAuthorizer) pruneAuthzCacheLocked(now time.Time) {
	for k, e := range a.cache {
		if !now.Before(e.expiresAt) {
			delete(a.cache, k)
		}
	}
	if len(a.cache) > maxAuthzCacheEntries {
		clear(a.cache)
	}
	for k, e := range a.stale {
		if !now.Before(e.staleUntil) {
			delete(a.stale, k)
		}
	}
	if len(a.stale) > maxAuthzCacheEntries {
		clear(a.stale)
	}
}

// fetch performs the upstream collaborator-permission lookup. It never
// returns an error: every failure resolves to (PermNone, false). The third
// return value reports whether GitHub responded with a rate-limit error.
func (a *GitHubRepoAuthorizer) fetch(ctx context.Context, username, owner, repo string) (RepoPermission, bool, bool) {
	if a.tokens == nil {
		// Fail closed when no token provider is configured (matching the
		// slackbot.Config.Tokens nil-provider precedent).
		return PermNone, false, false
	}
	tok, err := a.tokens.Token(ctx)
	if err != nil || strings.TrimSpace(tok) == "" {
		return PermNone, false, false
	}
	u := fmt.Sprintf("%s/repos/%s/%s/collaborators/%s/permission",
		a.baseURL, url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(username))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return PermNone, false, false
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := a.client.Do(req)
	if err != nil {
		return PermNone, false, false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		rateLimited := resp.StatusCode == http.StatusTooManyRequests ||
			(resp.StatusCode == http.StatusForbidden &&
				(resp.Header.Get("X-RateLimit-Remaining") == "0" ||
					strings.Contains(strings.ToLower(string(body)), "rate limit")))
		// 404 (no repo access / not a collaborator), 403 (App missing
		// Members: read), 5xx, and anything else: fail closed.
		return PermNone, false, rateLimited
	}
	var out struct {
		Permission string `json:"permission"`
	}
	// A malformed body leaves Permission empty, which maps to PermNone.
	_ = json.Unmarshal(body, &out)
	perm := mapGitHubRepoPermission(out.Permission)
	return perm, perm != PermNone, false
}

// mapGitHubRepoPermission maps GitHub's permission strings:
// admin → PermAdmin, maintain/write → PermWrite, triage/read → PermRead,
// none/empty/unknown → PermNone. "maintain" is the second-highest tier:
// maintainers hold every write capability but cannot delete the repo,
// change visibility, or perform admin actions, so it maps to PermWrite
// (least privilege) rather than PermAdmin.
func mapGitHubRepoPermission(s string) RepoPermission {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "admin":
		return PermAdmin
	case "maintain", "write":
		return PermWrite
	case "triage", "read":
		return PermRead
	default:
		return PermNone
	}
}
