package hub

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"
)

// rpcTokenTTL bounds how long a cached daemon-RPC bearer may be served
// without re-reading the durable source. In the hub.replicas>1 topology only
// the replica handling a rejoin calls Reconcile, so this TTL is what lets the
// other replicas converge on a rotated bearer within one window.
const rpcTokenTTL = 60 * time.Second

// rpcTokenEntry is a cached daemon-RPC bearer plus the time the durable
// lookup that produced it started. fetchedAt orders concurrent fills so a
// lookup that read a pre-rotation secret can never clobber a fresher entry.
type rpcTokenEntry struct {
	token     string
	fetchedAt time.Time
}

// TokenManager issues and verifies per-session scoped bearer tokens so each
// pi-sessiond sandbox can only access its own session's objects on session-hub.
// It also manages separate read-only analyst tokens for /internal/analyst/*.
//
// TokenManager operates in one of two modes:
//   - Legacy (default): tokens are random 32-byte hex values held in an
//     in-memory map; cross-process recovery relies on the optional durable
//     lookups (SetLookup/SetAnalystLookup).
//   - Signing-key (stateless): built via NewTokenManagerWithSigningKey with a
//     shared HMAC-SHA256 key; per-session tokens are derived deterministically
//     so every hub replica holding the key can verify any sandbox pod's token
//     with zero DB/Secret lookup. Analyst tokens remain random in both modes.
type TokenManager struct {
	mu            sync.RWMutex
	tokens        map[string]string        // sessionID -> write-scoped session token
	analystTokens map[string]string        // sessionID -> read-only analyst token
	rpcTokens     map[string]rpcTokenEntry // sessionID -> cached daemon-RPC bearer (resolved via rpcLookup)
	lookup        func(sessionID string) (string, bool)
	analystLookup func(sessionID string) (string, bool)
	rpcLookup     func(sessionID string) (string, bool) // sessionID -> daemon-RPC bearer (durable)
	signingKey    []byte                                // non-nil enables stateless deterministic token derivation
	rpcTokenTTL   time.Duration                         // cache freshness bound (defaults to rpcTokenTTL)
}

// tokenSigningKeyPrefix is domain-separated so derived session tokens can
// never collide with tokens derived for other purposes from the same key.
const tokenSigningKeyPrefix = "pi-session-token:"

// mcpTokenSigningKeyPrefix is domain-separated from tokenSigningKeyPrefix so
// a derived session upload token can never authenticate on POST /mcp and a
// derived MCP token can never authenticate ingest/uploads, even though both
// are HMAC-SHA256 over the same signing key (issue #682).
const mcpTokenSigningKeyPrefix = "pi-mcp-token:"

// mcpTokenPrefix is the self-describing wire prefix of a derived per-session
// MCP token. The full format is
// "pmcp_<sessionID>.<b64url(repo)>.<mac>" where mac is
// base64url(HMAC-SHA256(key, "pi-mcp-token:"+sessionID+"\x00"+repo)), so any
// replica holding the signing key recovers the sessionID and the signed
// repo claim and verifies the MAC with zero lookups. The repo is part of the
// signed material (issue #682 review): authorization scope is pinned at
// issuance time and can never be re-homed by later metadata flushes, whose
// meta.Repo is daemon-writable when --auth-repo-scope is off.
const mcpTokenPrefix = "pmcp_"

func NewTokenManager() *TokenManager {
	return &TokenManager{
		tokens:        map[string]string{},
		analystTokens: map[string]string{},
		rpcTokens:     map[string]rpcTokenEntry{},
		rpcTokenTTL:   rpcTokenTTL,
	}
}

// minSigningKeyLen is the minimum accepted length (in bytes) for the shared
// HMAC signing key.
const minSigningKeyLen = 32

// NewTokenManagerWithSigningKey returns a stateless TokenManager that derives
// per-session tokens as HMAC-SHA256(key, "pi-session-token:"+sessionID), so
// any hub replica holding the same key verifies tokens issued by any other
// replica without durable lookups. The key must be at least 32 bytes.
func NewTokenManagerWithSigningKey(key []byte) (*TokenManager, error) {
	if len(key) < minSigningKeyLen {
		return nil, errors.New("token signing key must be at least 32 bytes")
	}
	m := NewTokenManager()
	m.signingKey = key
	return m, nil
}

// deriveToken returns the deterministic session token for sessionID in
// signing-key mode: base64.RawURLEncoding (no padding) of
// HMAC-SHA256(key, "pi-session-token:"+sessionID).
func deriveToken(key []byte, sessionID string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(tokenSigningKeyPrefix + sessionID))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// deriveMCPToken returns the deterministic read-only MCP token for
// sessionID/repo in signing-key mode (issue #682): "pmcp_<sessionID>." +
// base64url(repo) + "." + base64url of HMAC-SHA256(key,
// "pi-mcp-token:"+sessionID+"\x00"+repo). Structurally parallel to
// deriveToken but domain-separated by mcpTokenSigningKeyPrefix. The repo
// claim is signed into the MAC, so the authorization scope is immutable
// after issuance.
func deriveMCPToken(key []byte, sessionID, repo string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(mcpTokenSigningKeyPrefix + sessionID))
	mac.Write([]byte{0})
	mac.Write([]byte(repo))
	return mcpTokenPrefix + sessionID + "." +
		base64.RawURLEncoding.EncodeToString([]byte(repo)) + "." +
		base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// IssueMCPToken returns the derived read-only MCP token for sessionID scoped
// to repo (wire format "pmcp_<sessionID>.<b64url(repo)>.<mac>") for
// authenticating POST /mcp. The repo claim is signed into the token, so the
// scope is pinned at issuance: callers must pass the hub-side, immutable repo
// of the session (never a daemon-reported value read back later). repo is
// lowercased/trimmed; an empty repo or the reserved wildcard "*" is
// refused. The sessionID is trimmed and refused if empty or containing '.'
// (the wire-format segment separator), so an issued token always verifies.
// Signing-key mode only (NewTokenManagerWithSigningKey /
// SESSION_TOKEN_SIGNING_KEY): legacy random-token mode has no shared secret
// to derive from, so issuance is disabled there and this returns ("", false).
// No durable state is stored — any replica holding the key can verify the
// token with zero lookups.
func (m *TokenManager) IssueMCPToken(sessionID, repo string) (string, bool) {
	repo = strings.ToLower(strings.TrimSpace(repo))
	sessionID = strings.TrimSpace(sessionID)
	// Fail closed on sessionIDs that cannot round-trip through the wire
	// format: parseMCPToken rejects an empty sessionID and '.' in it
	// (it is the segment separator).
	if sessionID == "" || strings.Contains(sessionID, ".") {
		return "", false
	}
	// Fail closed on the reserved wildcard repo: derived tokens must be
	// strictly single-repo and not wildcard-capable, so "*" must never be
	// signed into a token.
	if repo == "" || repo == "*" {
		return "", false
	}
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key == nil {
		return "", false
	}
	return deriveMCPToken(key, sessionID, repo), true
}

// parseMCPToken splits a derived MCP token into its sessionID, base64url
// repo claim, and MAC segments, decoding the repo; ok is false for anything
// that is not in the "pmcp_<id>.<b64url(repo)>.<mac>" wire format
// (malformed, truncated, or not a derived MCP token at all).
func parseMCPToken(token string) (sessionID, repo, mac string, ok bool) {
	rest, ok := strings.CutPrefix(token, mcpTokenPrefix)
	if !ok {
		return "", "", "", false
	}
	sessionID, rest, ok = strings.Cut(rest, ".")
	if !ok || sessionID == "" {
		return "", "", "", false
	}
	repoB64, mac, ok := strings.Cut(rest, ".")
	if !ok || mac == "" {
		return "", "", "", false
	}
	repoBytes, err := base64.RawURLEncoding.DecodeString(repoB64)
	if err != nil || len(repoBytes) == 0 {
		return "", "", "", false
	}
	return sessionID, string(repoBytes), mac, true
}

// VerifyMCPToken reports whether token is a well-formed derived MCP token
// with a valid MAC under the signing key, returning the recovered sessionID
// and signed repo claim. The MAC is compared in constant time against the
// recomputed value, so both the sessionID and the repo scope are pinned by
// the signature. Signing-key mode only: in legacy random-token mode there is
// nothing to derive against and every token is rejected.
func (m *TokenManager) VerifyMCPToken(token string) (sessionID, repo string, ok bool) {
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key == nil {
		return "", "", false
	}
	sessionID, repo, mac, ok := parseMCPToken(token)
	if !ok {
		return "", "", false
	}
	mac2 := hmac.New(sha256.New, key)
	mac2.Write([]byte(mcpTokenSigningKeyPrefix + sessionID))
	mac2.Write([]byte{0})
	mac2.Write([]byte(repo))
	expected := base64.RawURLEncoding.EncodeToString(mac2.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(expected), []byte(mac)) != 1 {
		return "", "", false
	}
	return sessionID, repo, true
}

// SetLookup configures an optional durable fallback (e.g. reading a per-session
// Kubernetes Secret) so session-hub restarts seamlessly recover tokens for
// already-running sandbox pods.
func (m *TokenManager) SetLookup(fn func(sessionID string) (string, bool)) {
	m.mu.Lock()
	m.lookup = fn
	m.mu.Unlock()
}

// SetAnalystLookup configures an optional durable fallback (e.g. direct Get of
// the per-session Kubernetes Secret by sessionID) for verifying read-only
// analyst tokens after a session-hub restart without requiring Secret list RBAC.
func (m *TokenManager) SetAnalystLookup(fn func(sessionID string) (string, bool)) {
	m.mu.Lock()
	m.analystLookup = fn
	m.mu.Unlock()
}

// SetRPCLookup configures the durable source of the daemon-RPC bearer (e.g.
// the per-session Kubernetes Secret's rpc-token key, EGR-14a issue #407).
// When set, daemonToken presents it to pi-sessiond instead of the session
// token: on the envoy credential-proxy backend the upload bearer never rides
// the agent container, so it can no longer authenticate daemon RPC.
func (m *TokenManager) SetRPCLookup(fn func(sessionID string) (string, bool)) {
	m.mu.Lock()
	m.rpcLookup = fn
	m.mu.Unlock()
}

// daemonToken returns the bearer the hub presents when it calls into a
// session's pi-sessiond: the durable RPC token when an RPC lookup is
// configured and holds one, else the session token (legacy fallback —
// LocalSpawner and pre-EGR-14a sessions still derive the daemon's RPC bearer
// from SESSION_HUB_TOKEN). The resolved RPC bearer is cached per session so
// proxy/wakeup hot paths do not pay a durable Secrets.Get on every call;
// Revoke clears the cache and Reconcile refreshes it from the durable source.
// Cache entries are freshness-bounded (rpcTokenTTL): a replica that never sees
// the rejoin's Reconcile re-resolves from the durable source within one TTL
// window instead of serving a stale bearer indefinitely.
func (m *TokenManager) daemonToken(sessionID string) (string, bool) {
	m.mu.RLock()
	entry, ok := m.rpcTokens[sessionID]
	lookup := m.rpcLookup
	ttl := m.rpcTokenTTL
	m.mu.RUnlock()
	if ok && entry.token != "" && time.Now().Before(entry.fetchedAt.Add(ttl)) {
		return entry.token, true
	}
	if lookup != nil {
		// Stamp fetchedAt before the lookup so a fill that observed a
		// pre-rotation secret sorts before any fresher fill (see setRPCToken).
		fetchedAt := time.Now()
		if tok, ok := lookup(sessionID); ok && tok != "" {
			m.setRPCToken(sessionID, tok, fetchedAt)
			return tok, true
		}
	}
	return m.Get(sessionID)
}

// setRPCToken installs a resolved bearer into the cache unless a fill from a
// fresher lookup is already present. This closes the same-replica TOCTOU where
// a slow daemonToken lookup that read a pre-rotation secret would otherwise
// resume after Reconcile/refreshRPCToken and clobber the newer bearer.
func (m *TokenManager) setRPCToken(sessionID, token string, fetchedAt time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.rpcTokens[sessionID]; ok && !fetchedAt.After(existing.fetchedAt) {
		return
	}
	m.rpcTokens[sessionID] = rpcTokenEntry{token: token, fetchedAt: fetchedAt}
}

// refreshRPCToken re-resolves the cached daemon-RPC bearer for sessionID from
// the durable lookup, dropping any stale cached value. Called by Reconcile so
// a Secret rotation (or deletion) is picked up without waiting for session
// teardown.
func (m *TokenManager) refreshRPCToken(sessionID string) {
	m.mu.Lock()
	lookup := m.rpcLookup
	m.mu.Unlock()
	if lookup == nil {
		return
	}
	m.mu.Lock()
	delete(m.rpcTokens, sessionID)
	m.mu.Unlock()
	// Stamp fetchedAt after the cache drop so this refresh outranks any
	// concurrent daemonToken fill that started before the rotation landed.
	fetchedAt := time.Now()
	if tok, ok := lookup(sessionID); ok && tok != "" {
		m.setRPCToken(sessionID, tok, fetchedAt)
	}
}

// IssueAnalyst returns a freshly generated read-only bearer token for an
// analyst session in the format "an_<sessionID>.<hex>". This token is distinct
// from the per-session write token and is accepted only on /internal/analyst/*
// read endpoints.
func (m *TokenManager) IssueAnalyst(sessionID string) string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	tok := "an_" + sessionID + "." + hex.EncodeToString(b)
	m.mu.Lock()
	m.analystTokens[sessionID] = tok
	m.mu.Unlock()
	return tok
}

func parseAnalystTokenSessionID(token string) (string, bool) {
	rest, ok := strings.CutPrefix(token, "an_")
	if !ok {
		return "", false
	}
	sessionID, secret, ok := strings.Cut(rest, ".")
	if !ok || sessionID == "" || secret == "" {
		return "", false
	}
	return sessionID, true
}

// VerifyAnalyst reports whether token is a valid read-only analyst token.
func (m *TokenManager) VerifyAnalyst(token string) bool {
	if token == "" {
		return false
	}
	m.mu.RLock()
	for _, want := range m.analystTokens {
		if subtle.ConstantTimeCompare([]byte(want), []byte(token)) == 1 {
			m.mu.RUnlock()
			return true
		}
	}
	lookup := m.analystLookup
	m.mu.RUnlock()
	if lookup != nil {
		if sessionID, ok := parseAnalystTokenSessionID(token); ok {
			if recovered, found := lookup(sessionID); found && recovered != "" {
				if subtle.ConstantTimeCompare([]byte(recovered), []byte(token)) == 1 {
					m.mu.Lock()
					m.analystTokens[sessionID] = recovered
					m.mu.Unlock()
					return true
				}
			}
		}
	}
	return false
}

// Issue returns a bearer token bound exclusively to sessionID. In signing-key
// mode the token is derived deterministically (the same input always yields
// the same token) and is still cached so Get behaves identically; in legacy
// mode a fresh random token is generated and stored.
func (m *TokenManager) Issue(sessionID string) string {
	var tok string
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key != nil {
		tok = deriveToken(key, sessionID)
	} else {
		b := make([]byte, 32)
		_, _ = rand.Read(b)
		tok = hex.EncodeToString(b)
	}
	m.mu.Lock()
	m.tokens[sessionID] = tok
	m.mu.Unlock()
	return tok
}

// Get returns the current token for sessionID. In signing-key mode it returns
// the derived token (authoritative, no lookup needed); in legacy mode it falls
// back to the durable lookup (if configured) on cache miss.
func (m *TokenManager) Get(sessionID string) (string, bool) {
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key != nil {
		return deriveToken(key, sessionID), true
	}
	m.mu.RLock()
	tok, ok := m.tokens[sessionID]
	lookup := m.lookup
	m.mu.RUnlock()
	if ok && tok != "" {
		return tok, true
	}
	if lookup != nil {
		if recovered, found := lookup(sessionID); found && recovered != "" {
			m.mu.Lock()
			m.tokens[sessionID] = recovered
			m.mu.Unlock()
			return recovered, true
		}
	}
	return "", false
}

// Verify checks whether token is valid for sessionID. In signing-key mode it
// recomputes the expected derived token and compares in constant time, so no
// map or durable-lookup access is needed — any replica holding the key
// verifies any pod's token with zero DB lookup. Legacy mode behaves as before.
func (m *TokenManager) Verify(sessionID, token string) bool {
	if token == "" {
		return false
	}
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key != nil {
		return subtle.ConstantTimeCompare([]byte(deriveToken(key, sessionID)), []byte(token)) == 1
	}
	want, ok := m.Get(sessionID)
	if !ok || want == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(want), []byte(token)) == 1
}

// Reconcile syncs the in-memory token for sessionID to whatever the durable
// lookup (e.g. the per-session Kubernetes Secret) currently holds, so that
// after a concurrent Spawn reused or re-created the shared token secret,
// the hub verifies against the token the sandbox pod was actually started
// with. It returns false when no durable lookup is configured or holds a
// token. In signing-key mode the session token is derived and there is
// nothing to sync, so it still returns false — but the cached daemon-RPC
// bearer is refreshed in both modes, since each Spawn may rotate the
// per-session RPC secret independently of the signing key.
func (m *TokenManager) Reconcile(sessionID string) bool {
	m.refreshRPCToken(sessionID)
	m.mu.RLock()
	key := m.signingKey
	m.mu.RUnlock()
	if key != nil {
		return false
	}
	m.mu.RLock()
	lookup := m.lookup
	m.mu.RUnlock()
	if lookup == nil {
		return false
	}
	recovered, found := lookup(sessionID)
	if !found || recovered == "" {
		return false
	}
	m.mu.Lock()
	m.tokens[sessionID] = recovered
	m.mu.Unlock()
	return true
}

// Revoke removes the active tokens for sessionID (called by NotifyExit and
// handleCloseSession). In legacy mode this invalidates the session's token,
// so subsequent ingest/status requests for that session fail with 401.
// In signing-key mode Revoke cannot invalidate the derived token: it remains
// verifiable on every replica holding the key until the key is rotated. In
// particular, closed/paused sessions are NOT fully cut off — the internal
// ingest path (pkg/hub/ingest.go handleInternalPutObject) has no session
// status guard, so parts/workspace/metrics/metadata uploads for a closed
// session still succeed in key mode; mergeHubMetadata only preserves the
// closed status in the merged metadata. This is the accepted stateless
// trade-off; a shared deny-list or a closed-session check in the ingest path
// is explicitly out of scope (follow-up candidate).
func (m *TokenManager) Revoke(sessionID string) {
	m.mu.Lock()
	delete(m.tokens, sessionID)
	delete(m.analystTokens, sessionID)
	delete(m.rpcTokens, sessionID)
	m.mu.Unlock()
}
