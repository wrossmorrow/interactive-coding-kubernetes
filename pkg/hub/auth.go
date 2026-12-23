package hub

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// Trusted-proxy identity header modes.
const (
	AuthModeNone         = "none"
	AuthModeProxyHeaders = "proxy-headers"
)

// DefaultHeader names are the conventional oauth2-proxy / ingress-gateway
// header names; they are conservative defaults, not coupling to a specific IdP.
const (
	DefaultUserHeader        = "X-Forwarded-User"
	DefaultEmailHeader       = "X-Forwarded-Email"
	DefaultAccessTokenHeader = "X-Forwarded-Access-Token"
)

// AuthConfig configures the trusted-proxy identity header contract.
//
// When Mode is AuthModeProxyHeaders, every public route (UI, API, WebSocket/SSE)
// requires a non-empty UserHeader (or EmailHeader fallback) value, and the
// optional AllowedUsers list is enforced as a defense-in-depth allowlist
// matching the resolved user or email (case-insensitive).
//
// /internal/*, /mcp, and the health endpoints are deliberately NOT gated by
// this config: they authenticate with their own bearer tokens / are unauthenticated.
type AuthConfig struct {
	Mode              string   // "none" (default) | "proxy-headers"
	UserHeader        string   // header carrying the authenticated user (default X-Forwarded-User)
	EmailHeader       string   // fallback email header (default X-Forwarded-Email)
	AccessTokenHeader string   // header carrying the logged-in user's GitHub access token (default X-Forwarded-Access-Token)
	AllowedUsers      []string // optional allowlist matching resolved user or email
	LogoutURL         string   // optional sign-out URL surfaced to the UI
}

// Identity is the authenticated principal resolved from trusted proxy headers.
type Identity struct {
	User  string // resolved user: UserHeader value, falling back to EmailHeader value
	Email string // resolved email: EmailHeader value (may be empty)
	// AccessToken is the trusted-proxy-injected bearer token for the logged-in
	// user. It is populated ONLY when auth mode is proxy-headers and is never
	// logged, persisted, or returned in API responses.
	AccessToken string `json:"-"`
	// Role is the hub-level UserRole resolved via the configured UserStore
	// (issue #870): empty when no UserStore is wired (DirStore/dev mode),
	// when the caller is not a known user, or in "none" mode. Note this is
	// the hub identity role (admin/member/readonly), distinct from the
	// process --role flag (all/web/ingestor).
	Role state.UserRole
	// DisplayName and SlackUserID carry the UserStore profile of the
	// resolved user (issue #871): populated from the same LookupByGitHub
	// hit as Role, empty when no UserStore is wired or the caller is not a
	// known user. Surfaced via GET /api/me; never a token or secret.
	DisplayName string
	SlackUserID string
}

// identityContextKey is the unexported context key for the Identity resolved by
// the auth middleware.
type identityContextKey struct{}

// IdentityFromContext returns the Identity attached by the auth middleware.
// The boolean reports whether the request carried one (i.e. auth mode is
// proxy-headers and the request passed the gate).
func IdentityFromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityContextKey{}).(Identity)
	if !ok || (id.User == "" && id.Email == "") {
		return Identity{}, false
	}
	return id, true
}

// ActorFromContext returns the authenticated user attached to ctx, or "" when
// the request carries no identity (auth mode none / missing middleware).
func ActorFromContext(ctx context.Context) string {
	id, ok := IdentityFromContext(ctx)
	if !ok {
		return ""
	}
	return id.User
}

// normalizeAuthConfig coerces cfg into its effective form. Empty/"none" modes
// yield AuthModeNone (local/dev behavior, unchanged). Unknown non-empty modes
// fail closed by being treated as proxy-headers.
func normalizeAuthConfig(cfg AuthConfig) AuthConfig {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = AuthModeNone
	}
	if mode != AuthModeNone && mode != AuthModeProxyHeaders {
		mode = AuthModeProxyHeaders
	}
	cfg.Mode = mode
	cfg.UserHeader = strings.TrimSpace(cfg.UserHeader)
	if cfg.UserHeader == "" {
		cfg.UserHeader = DefaultUserHeader
	}
	cfg.EmailHeader = strings.TrimSpace(cfg.EmailHeader)
	if cfg.EmailHeader == "" {
		cfg.EmailHeader = DefaultEmailHeader
	}
	cfg.AccessTokenHeader = strings.TrimSpace(cfg.AccessTokenHeader)
	if cfg.AccessTokenHeader == "" {
		cfg.AccessTokenHeader = DefaultAccessTokenHeader
	}
	cfg.LogoutURL = strings.TrimSpace(cfg.LogoutURL)
	allowed := make([]string, 0, len(cfg.AllowedUsers))
	for _, u := range cfg.AllowedUsers {
		if u = strings.ToLower(strings.TrimSpace(u)); u != "" {
			allowed = append(allowed, u)
		}
	}
	cfg.AllowedUsers = allowed
	return cfg
}

// resolveIdentity extracts the authenticated principal from the request headers.
// The user is the UserHeader value, falling back to the EmailHeader value.
// The access token is populated only in proxy-headers mode so a stray token
// header in "none" mode is never picked up.
func resolveIdentity(r *http.Request, cfg AuthConfig) Identity {
	user := strings.TrimSpace(r.Header.Get(cfg.UserHeader))
	email := strings.TrimSpace(r.Header.Get(cfg.EmailHeader))
	if user == "" {
		user = email
	}
	id := Identity{User: user, Email: email}
	if cfg.Mode == AuthModeProxyHeaders {
		id.AccessToken = strings.TrimSpace(r.Header.Get(cfg.AccessTokenHeader))
	}
	return id
}

// allowed reports whether the resolved identity matches the allowlist
// (case-insensitive match on user or email). An empty allowlist allows any
// authenticated principal.
func (cfg AuthConfig) allowed(id Identity) bool {
	if len(cfg.AllowedUsers) == 0 {
		return true
	}
	user := strings.ToLower(strings.TrimSpace(id.User))
	email := strings.ToLower(strings.TrimSpace(id.Email))
	for _, a := range cfg.AllowedUsers {
		if a == user || (email != "" && a == email) {
			return true
		}
	}
	return false
}

// authMiddleware enforces the trusted-proxy identity contract on public routes.
// It is a no-op in "none" mode. It runs ahead of the host/origin guard so a
// failing request never reaches the public handler.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	if s.auth.Mode != AuthModeProxyHeaders {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := resolveIdentity(r, s.auth)
		if id.User == "" {
			log.Printf("auth: rejected %s %s (no identity header, remote=%s)", r.Method, r.URL.Path, r.RemoteAddr)
			writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
			return
		}
		if !s.auth.allowed(id) {
			log.Printf("auth: rejected %s %s (user=%q not in allowlist, remote=%s)", r.Method, r.URL.Path, id.User, r.RemoteAddr)
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "forbidden"})
			return
		}
		// Role resolution (issue #870): with a UserStore configured, resolve
		// the caller's hub-level role alongside the static allowlist and
		// record the login time (throttled). Backward compatible: a nil
		// store (DirStore/dev mode) or an unknown user leaves the role
		// empty and the request exactly as it was before.
		if s.users != nil {
			if u, err := s.users.LookupByGitHub(r.Context(), id.User); err == nil && u != nil {
				id.Role = u.Role
				id.DisplayName = u.DisplayName
				id.SlackUserID = u.SlackUserID
				s.touchUserLastLogin(r.Context(), u)
			} else if err != nil && !errors.Is(err, state.ErrUserNotFound) {
				// A store error (e.g. a Postgres blip) leaves the role empty,
				// which lets the request through un-gated: log it so a silently
				// disabled readonly gate is at least observable.
				log.Printf("auth: resolve role for %q: %v", id.User, err)
			}
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityContextKey{}, id)))
	})
}

// authLoginTouchThrottle bounds how often the auth middleware fires
// TouchLastLogin per user, so high-frequency authenticated reads do not
// amplify into per-request writes (the memory store applies a matching
// internal throttle; this guard also covers the Postgres store, which is
// an unthrottled plain update).
const authLoginTouchThrottle = 5 * time.Minute

// touchUserLastLogin records u's login time at most once per
// authLoginTouchThrottle per user id. Best-effort: an ErrUserNotFound or a
// store error is logged, never propagated — login tracking must not fail
// an otherwise-authenticated request.
func (s *Server) touchUserLastLogin(ctx context.Context, u *state.User) {
	if s.users == nil {
		return
	}
	now := time.Now()
	s.loginTouchMu.Lock()
	if last, ok := s.loginTouch[u.ID]; ok && now.Sub(last) < authLoginTouchThrottle {
		s.loginTouchMu.Unlock()
		return
	}
	s.loginTouch[u.ID] = now
	s.loginTouchMu.Unlock()
	if err := s.users.TouchLastLogin(ctx, u.ID, now.UTC()); err != nil && !errors.Is(err, state.ErrUserNotFound) {
		log.Printf("auth: record last login for %q: %v", u.GitHubLogin, err)
	}
}

// handleMe serves GET /api/me: the authenticated principal plus the
// configured logout URL, whether the caller may perform GitHub write
// actions, and (issue #871) the caller's hub role, display name, and linked
// Slack user id resolved via the UserStore — empty when no UserStore is
// wired or the caller is unknown. The access token itself is never returned.
// In "none" mode it returns { "authMode": "none", "canWriteGitHub": false }.
func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	if s.auth.Mode != AuthModeProxyHeaders {
		writeJSON(w, http.StatusOK, map[string]any{"authMode": "none", "canWriteGitHub": false})
		return
	}
	id, _ := IdentityFromContext(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"user":           id.User,
		"email":          id.Email,
		"displayName":    id.DisplayName,
		"role":           string(id.Role),
		"slackUserId":    id.SlackUserID,
		"logoutUrl":      s.auth.LogoutURL,
		"canWriteGitHub": id.AccessToken != "",
	})
}
