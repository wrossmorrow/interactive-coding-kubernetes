package hub

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTokenManagerReconcileSyncsToDurableToken(t *testing.T) {
	t.Parallel()
	m := NewTokenManager()
	m.SetLookup(func(sessionID string) (string, bool) {
		if sessionID == "s1" {
			return "durable-token", true
		}
		return "", false
	})
	issued := m.Issue("s1")
	if issued == "durable-token" {
		t.Fatal("test setup: issued token equals the durable token")
	}
	// Before Reconcile only the issued (in-memory) token verifies.
	if !m.Verify("s1", issued) {
		t.Fatal("issued token does not verify before Reconcile")
	}
	if m.Verify("s1", "durable-token") {
		t.Fatal("durable token verifies before Reconcile, want only the issued token valid")
	}

	if !m.Reconcile("s1") {
		t.Fatal("Reconcile returned false, want true (durable token present)")
	}
	if !m.Verify("s1", "durable-token") {
		t.Fatal("durable token does not verify after Reconcile")
	}
	if m.Verify("s1", issued) {
		t.Fatal("stale issued token still verifies after Reconcile")
	}

	if m.Reconcile("unknown") {
		t.Fatal("Reconcile for a session without a durable token returned true")
	}

	noLookup := NewTokenManager()
	noLookup.Issue("s1")
	if noLookup.Reconcile("s1") {
		t.Fatal("Reconcile without a durable lookup returned true")
	}
}

// expectedDerivedToken pins the documented derivation independently of the
// implementation: base64.RawURLEncoding(HMAC-SHA256(key, "pi-session-token:"+id)).
func expectedDerivedToken(key []byte, sessionID string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pi-session-token:" + sessionID))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestTokenManagerSigningKeyCrossVerifies(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("k", 32))
	a, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	b, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	tokA := a.Issue("s1")
	tokB := b.Issue("s2")
	// Cross-verification with zero state transfer, in both directions.
	if !b.Verify("s1", tokA) {
		t.Fatal("B did not verify A's token for s1")
	}
	if !a.Verify("s2", tokB) {
		t.Fatal("A did not verify B's token for s2")
	}
	// Repeated Issue for the same ID is deterministic.
	if again := a.Issue("s1"); again != tokA {
		t.Fatal("Issue is not deterministic for the same session ID in key mode")
	}
}

func TestTokenManagerSigningKeyDerivationPin(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("secret-key-material!", 3)) // 60 bytes
	m, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	issued := m.Issue("s1")
	want := expectedDerivedToken(key, "s1")
	if issued != want {
		t.Fatalf("issued token = %q, want HMAC-derived %q", issued, want)
	}
	// Get (used by proxy/postDaemon forwarding) returns the derived token.
	got, ok := m.Get("s1")
	if !ok || got != want {
		t.Fatalf("Get = (%q, %t), want (%q, true)", got, ok, want)
	}
}

func TestTokenManagerSigningKeyWrongKeyOrSession(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("k", 32))
	m, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	tok := m.Issue("s1")

	other, err := NewTokenManagerWithSigningKey([]byte(strings.Repeat("x", 32)))
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	if other.Verify("s1", tok) {
		t.Fatal("token verified with the wrong signing key")
	}
	if m.Verify("s2", tok) {
		t.Fatal("token for s1 verified for session s2")
	}
	if m.Verify("s1", "garbage") {
		t.Fatal("garbage token verified")
	}
	if m.Verify("s1", "") {
		t.Fatal("empty token verified")
	}
}

func TestTokenManagerEmptyKeyKeepsLegacyRandomBehavior(t *testing.T) {
	t.Parallel()
	a := NewTokenManager()
	b := NewTokenManager()
	tokA := a.Issue("s1")
	if tokA == "" {
		t.Fatal("Issue returned empty token")
	}
	if b.Verify("s1", tokA) {
		t.Fatal("independent legacy instances cross-verified, want per-process tokens")
	}
	if !a.Verify("s1", tokA) {
		t.Fatal("issuing instance did not verify its own token")
	}
	tokB := b.Issue("s1")
	if tokA == tokB {
		t.Fatal("legacy Issue produced identical tokens on two instances")
	}
	if !b.Verify("s1", tokB) {
		t.Fatal("legacy Verify failed on the issuing instance")
	}
	// Revoke invalidates locally in legacy mode.
	b.Revoke("s1")
	if b.Verify("s1", tokB) {
		t.Fatal("revoked legacy token still verifies locally")
	}
	if !a.Verify("s1", tokA) {
		t.Fatal("revoking on instance B invalidated instance A's token")
	}
}

func TestTokenManagerSigningKeyRevokeAndReconcile(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("k", 32))
	m, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey: %v", err)
	}
	tok := m.Issue("s1")
	m.Revoke("s1")
	// Documented stateless semantics: the derived token remains verifiable on
	// every replica holding the key even after Revoke.
	if !m.Verify("s1", tok) {
		t.Fatal("derived token does not verify after Revoke (key mode)")
	}
	// Reconcile returns false in key mode (the derived session token is
	// authoritative), but must still refresh the cached daemon-RPC bearer,
	// since each Spawn can rotate the per-session RPC secret.
	var rpcCalls int
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		rpcCalls++
		return "fresh-rpc-bearer", true
	})
	m.mu.Lock()
	m.rpcTokens["s1"] = rpcTokenEntry{token: "stale-bearer", fetchedAt: time.Now()}
	m.mu.Unlock()
	if m.Reconcile("s1") {
		t.Fatal("Reconcile returned true in signing-key mode, want false")
	}
	if rpcCalls != 1 {
		t.Fatalf("rpcLookup called %d times during Reconcile in key mode, want 1", rpcCalls)
	}
	m.mu.RLock()
	cached := m.rpcTokens["s1"]
	m.mu.RUnlock()
	if cached.token != "fresh-rpc-bearer" {
		t.Fatalf("Reconcile left cached RPC bearer %q in key mode, want fresh-rpc-bearer", cached.token)
	}
}

func TestTokenManagerDaemonTokenCachesRPCLookup(t *testing.T) {
	t.Parallel()
	m := NewTokenManager()

	calls := 0
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		calls++
		if sessionID != "s1" {
			return "", false
		}
		return "rpc-bearer-1", true
	})

	for range 5 {
		got, ok := m.daemonToken("s1")
		if !ok || got != "rpc-bearer-1" {
			t.Fatalf("daemonToken = (%q, %v), want (rpc-bearer-1, true)", got, ok)
		}
	}
	if calls != 1 {
		t.Fatalf("rpcLookup called %d times, want 1 (cached)", calls)
	}

	// Revoke clears the cached RPC bearer so it never outlives the session.
	m.Revoke("s1")
	m.mu.RLock()
	_, cached := m.rpcTokens["s1"]
	m.mu.RUnlock()
	if cached {
		t.Fatal("rpcTokens cache entry survived Revoke")
	}
	// Re-resolving after Revoke hits the lookup again.
	if got, ok := m.daemonToken("s1"); !ok || got != "rpc-bearer-1" {
		t.Fatalf("daemonToken after Revoke = (%q, %v), want (rpc-bearer-1, true)", got, ok)
	}
	if calls != 2 {
		t.Fatalf("rpcLookup called %d times after Revoke, want 2", calls)
	}

	// Reconcile refreshes the cached bearer from the durable lookup.
	calls = 0
	m.SetLookup(func(sessionID string) (string, bool) { return "session-tok", true })
	m.mu.Lock()
	m.rpcTokens["s1"] = rpcTokenEntry{token: "stale-bearer", fetchedAt: time.Now()}
	m.mu.Unlock()
	if !m.Reconcile("s1") {
		t.Fatal("Reconcile returned false, want true")
	}
	m.mu.RLock()
	cachedEntry := m.rpcTokens["s1"]
	m.mu.RUnlock()
	if cachedEntry.token != "rpc-bearer-1" {
		t.Fatalf("Reconcile left cached RPC bearer %q, want rpc-bearer-1", cachedEntry.token)
	}
	if got, ok := m.daemonToken("s1"); !ok || got != "rpc-bearer-1" {
		t.Fatalf("daemonToken after Reconcile = (%q, %v), want (rpc-bearer-1, true)", got, ok)
	}
	if calls != 1 {
		t.Fatalf("rpcLookup called %d times during Reconcile, want 1", calls)
	}
}

func TestTokenManagerDaemonTokenFallsBackToSessionToken(t *testing.T) {
	t.Parallel()
	m := NewTokenManager()
	tok := m.Issue("s1")

	calls := 0
	// Missing key: the lookup reports nothing for the session.
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		calls++
		return "", false
	})
	got, ok := m.daemonToken("s1")
	if !ok || got != tok {
		t.Fatalf("daemonToken = (%q, %v), want session token (%q, true)", got, ok, tok)
	}

	// Empty-string value must also fall through to the session token.
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		calls++
		return "", true
	})
	got, ok = m.daemonToken("s1")
	if !ok || got != tok {
		t.Fatalf("daemonToken (empty rpc value) = (%q, %v), want session token (%q, true)", got, ok, tok)
	}

	// No RPC lookup configured at all: pure fallback.
	bare := NewTokenManager()
	btok := bare.Issue("s2")
	if got, ok := bare.daemonToken("s2"); !ok || got != btok {
		t.Fatalf("daemonToken without lookup = (%q, %v), want session token (%q, true)", got, ok, btok)
	}
}

// TestTokenManagerDaemonTokenRPCTTL verifies that a cached daemon-RPC bearer
// expires after rpcTokenTTL so a replica that never sees the rejoin's
// Reconcile (hub.replicas>1 topology) re-resolves from the durable source
// within one window instead of serving a stale bearer indefinitely.
func TestTokenManagerDaemonTokenRPCTTL(t *testing.T) {
	t.Parallel()
	m := NewTokenManager()
	m.rpcTokenTTL = 50 * time.Millisecond

	bearer := "pre-rotation"
	calls := 0
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		calls++
		return bearer, true
	})

	if got, ok := m.daemonToken("s1"); !ok || got != "pre-rotation" || calls != 1 {
		t.Fatalf("first daemonToken = (%q, %v, calls=%d), want (pre-rotation, true, 1)", got, ok, calls)
	}
	// Within the TTL the cached value is served without a lookup.
	if got, _ := m.daemonToken("s1"); got != "pre-rotation" || calls != 1 {
		t.Fatalf("cached bearer re-resolved within TTL (calls=%d), want cached (calls=1)", calls)
	}
	// After the TTL the entry is stale: rotate the durable value and confirm
	// the next daemonToken picks it up.
	time.Sleep(80 * time.Millisecond)
	bearer = "post-rotation"
	if got, ok := m.daemonToken("s1"); !ok || got != "post-rotation" || calls != 2 {
		t.Fatalf("daemonToken after TTL = (%q, %v, calls=%d), want (post-rotation, true, 2)", got, ok, calls)
	}
}

// TestTokenManagerDaemonTokenStaleFillDoesNotClobberFresher verifies the
// same-replica TOCTOU fix: a daemonToken lookup that started before the Secret
// rotation (and read the old bearer) must not overwrite the cache entry that
// refreshRPCToken installed from the post-rotation value.
func TestTokenManagerDaemonTokenStaleFillDoesNotClobberFresher(t *testing.T) {
	t.Parallel()
	m := NewTokenManager()

	var mu sync.Mutex
	phase := "pre" // pre-rotation: block the lookup; post: return the new bearer
	started := make(chan struct{})
	release := make(chan struct{})
	m.SetRPCLookup(func(sessionID string) (string, bool) {
		mu.Lock()
		p := phase
		mu.Unlock()
		if p == "pre" {
			close(started)
			<-release
			return "old-bearer", true
		}
		return "new-bearer", true
	})

	result := make(chan string, 1)
	go func() {
		tok, _ := m.daemonToken("s1")
		result <- tok
	}()
	<-started // daemonToken's lookup is in flight with the pre-rotation fetch stamp
	// Let refreshRPCToken install the post-rotation bearer while the stale
	// lookup is still blocked.
	mu.Lock()
	phase = "post"
	mu.Unlock()
	time.Sleep(20 * time.Millisecond) // ensure refresh's fetchedAt sorts after the stale fill
	m.refreshRPCToken("s1")
	close(release)

	if got := <-result; got != "old-bearer" {
		t.Fatalf("in-flight daemonToken returned %q, want its own pre-rotation value old-bearer", got)
	}
	m.mu.RLock()
	cached := m.rpcTokens["s1"]
	m.mu.RUnlock()
	if cached.token != "new-bearer" {
		t.Fatalf("stale fill clobbered the cache: token = %q, want new-bearer", cached.token)
	}
	// Subsequent calls serve the fresher bearer from the cache.
	if got, ok := m.daemonToken("s1"); !ok || got != "new-bearer" {
		t.Fatalf("daemonToken after stale fill = (%q, %v), want (new-bearer, true)", got, ok)
	}
}

func TestTokenManagerSigningKeyTooShort(t *testing.T) {
	t.Parallel()
	if _, err := NewTokenManagerWithSigningKey([]byte(strings.Repeat("k", 31))); err == nil {
		t.Fatal("NewTokenManagerWithSigningKey accepted a 31-byte key, want error")
	}
	if _, err := NewTokenManagerWithSigningKey(nil); err == nil {
		t.Fatal("NewTokenManagerWithSigningKey accepted a nil key, want error")
	}
	if _, err := NewTokenManagerWithSigningKey([]byte(strings.Repeat("k", 32))); err != nil {
		t.Fatalf("NewTokenManagerWithSigningKey rejected a 32-byte key: %v", err)
	}
}

// expectedDerivedMCPToken pins the derived-MCP-token wire format
// independently of the implementation: "pmcp_<id>." +
// base64url(repo) + "." +
// base64url(HMAC-SHA256(key, "pi-mcp-token:"+id+"\x00"+repo)) (issue #682).
func expectedDerivedMCPToken(key []byte, sessionID, repo string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pi-mcp-token:" + sessionID))
	mac.Write([]byte{0})
	mac.Write([]byte(repo))
	return "pmcp_" + sessionID + "." +
		base64.RawURLEncoding.EncodeToString([]byte(repo)) + "." +
		base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestDeriveMCPTokenDeterministicAndDomainSeparated(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("mcp-key-material", 3)[:32])

	a := deriveMCPToken(key, "sess-1", "acme/widgets")
	b := deriveMCPToken(key, "sess-1", "acme/widgets")
	if a != b {
		t.Fatalf("deriveMCPToken not deterministic: %q != %q", a, b)
	}
	if want := expectedDerivedMCPToken(key, "sess-1", "acme/widgets"); a != want {
		t.Fatalf("deriveMCPToken = %q, want pinned format %q", a, want)
	}
	if deriveMCPToken(key, "sess-1", "acme/widgets") == deriveMCPToken(key, "sess-2", "acme/widgets") {
		t.Fatal("distinct sessions derived the same MCP token")
	}
	// The repo claim is signed: the same session scoped to a different repo
	// must derive a different token.
	if deriveMCPToken(key, "sess-1", "acme/widgets") == deriveMCPToken(key, "sess-1", "victim/private-repo") {
		t.Fatal("same session derived the same MCP token under different repo scopes")
	}

	// Domain separation: the session-upload token for the same session must
	// never equal (or be a substring of) the derived MCP token, and vice
	// versa — the prefixes guarantee a token minted for one surface can never
	// authenticate on the other.
	sessTok := deriveToken(key, "sess-1")
	if strings.Contains(a, sessTok) || sessTok == a {
		t.Fatalf("session token %q leaks into derived MCP token %q", sessTok, a)
	}
	// Cross-domain verification on the TokenManager: each derived token is
	// rejected by the other surface's verifier.
	m, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if m.Verify("sess-1", a) {
		t.Fatal("derived MCP token verifies as a session upload token")
	}
	if sid, _, ok := m.VerifyMCPToken(sessTok); ok {
		t.Fatalf("session upload token %q verifies as an MCP token (session %q)", sessTok, sid)
	}
}

func TestTokenManagerIssueMCPTokenSigningKeyOnly(t *testing.T) {
	t.Parallel()
	key := []byte(strings.Repeat("q", 32))

	// Legacy random-token mode: derived MCP issuance is disabled.
	legacy := NewTokenManager()
	if tok, ok := legacy.IssueMCPToken("s1", "acme/widgets"); ok || tok != "" {
		t.Fatalf("legacy IssueMCPToken = (%q, %v), want (\"\", false)", tok, ok)
	}
	if _, _, ok := legacy.VerifyMCPToken(deriveMCPToken(key, "s1", "acme/widgets")); ok {
		t.Fatal("legacy VerifyMCPToken accepted a derived token, want rejection")
	}

	m, err := NewTokenManagerWithSigningKey(key)
	if err != nil {
		t.Fatal(err)
	}
	// An empty (or whitespace) repo cannot be pinned into the token, so
	// issuance fails closed.
	if tok, ok := m.IssueMCPToken("sess-1", "  "); ok || tok != "" {
		t.Fatalf("IssueMCPToken with empty repo = (%q, %v), want (\"\", false)", tok, ok)
	}
	// The reserved wildcard repo must never be signed into a token:
	// derived tokens are strictly single-repo and not wildcard-capable,
	// and a "*" repo would satisfy mcpTokenAllowsRepo for every repo.
	// (Whitespace-padded "*" is lowercased/trimmed to "*" before the check.)
	for _, wild := range []string{"*", " * "} {
		if tok, ok := m.IssueMCPToken("sess-1", wild); ok || tok != "" {
			t.Fatalf("IssueMCPToken with wildcard repo %q = (%q, %v), want (\"\", false)", wild, tok, ok)
		}
	}
	// A repo containing '*' as part of a longer slug is not the wildcard
	// sentinel and still issues (mcpTokenAllowsRepo compares exactly).
	if tok, ok := m.IssueMCPToken("sess-1", "acme/*"); !ok || tok != deriveMCPToken(key, "sess-1", "acme/*") {
		t.Fatalf("IssueMCPToken with %q = (%q, %v), want derived token", "acme/*", tok, ok)
	}
	// SessionIDs that cannot round-trip through the wire format (empty or
	// containing '.', the segment separator) must fail closed instead of
	// returning a token that VerifyMCPToken would always reject.
	for _, bad := range []string{"", "  ", "sess.with.dots", ".lead", "trail."} {
		if tok, ok := m.IssueMCPToken(bad, "acme/widgets"); ok || tok != "" {
			t.Fatalf("IssueMCPToken with bad sessionID %q = (%q, %v), want (\"\", false)", bad, tok, ok)
		}
	}
	// A padded sessionID is trimmed and issues a token that verifies.
	if tok, ok := m.IssueMCPToken("  sess-1  ", "acme/widgets"); !ok || tok != deriveMCPToken(key, "sess-1", "acme/widgets") {
		t.Fatalf("IssueMCPToken with padded sessionID = (%q, %v), want derived token for sess-1", tok, ok)
	}
	tok, ok := m.IssueMCPToken("sess-1", "Acme/Widgets")
	if !ok || tok != deriveMCPToken(key, "sess-1", "acme/widgets") {
		t.Fatalf("IssueMCPToken = (%q, %v), want derived token %q", tok, ok, expectedDerivedMCPToken(key, "sess-1", "acme/widgets"))
	}
	if sid, repo, ok := m.VerifyMCPToken(tok); !ok || sid != "sess-1" || repo != "acme/widgets" {
		t.Fatalf("VerifyMCPToken(valid) = (%q, %q, %v), want (sess-1, acme/widgets, true)", sid, repo, ok)
	}

	// Bad MAC: flip the last character of the MAC segment.
	bad := tok[:len(tok)-1] + string(map[byte]byte{'A': 'B', 'B': 'A'}[tok[len(tok)-1]])
	if sid, _, ok := m.VerifyMCPToken(bad); ok {
		t.Fatalf("VerifyMCPToken(tampered mac) = (%q, true), want rejection", sid)
	}
	// Session-ID swap: valid MAC material copied onto another sessionID must
	// not verify (the MAC covers the sessionID too).
	_, macSeg, _ := strings.Cut(strings.TrimPrefix(tok, "pmcp_sess-1."), ".")
	swapped := "pmcp_sess-2." + macSeg
	if _, _, ok := m.VerifyMCPToken(swapped); ok {
		t.Fatal("VerifyMCPToken accepted a MAC copied onto another sessionID")
	}
	// Repo-claim swap: the signed repo must not be re-homed by rewriting the
	// plaintext claim (the MAC covers it).
	tokRepoSwap := "pmcp_sess-1." +
		base64.RawURLEncoding.EncodeToString([]byte("victim/private-repo")) + "." +
		strings.TrimPrefix(strings.TrimPrefix(tok, "pmcp_sess-1."), base64.RawURLEncoding.EncodeToString([]byte("acme/widgets"))+".")
	if _, _, ok := m.VerifyMCPToken(tokRepoSwap); ok {
		t.Fatal("VerifyMCPToken accepted a rewritten repo claim")
	}
	// Wrong signing key rejects.
	other, err := NewTokenManagerWithSigningKey([]byte(strings.Repeat("z", 32)))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := other.VerifyMCPToken(tok); ok {
		t.Fatal("VerifyMCPToken accepted a token minted under a different key")
	}

	// Malformed / truncated inputs are rejected without panics.
	for _, bad := range []string{
		"",
		"pmcp_",
		"pmcp_sess-1",                        // missing "." segments
		"pmcp_.abcdef",                       // empty sessionID
		"pmcp_sess-1..abcdef",                // empty repo claim
		"pmcp_sess-1.abcdef",                 // missing MAC segment
		"pmcp_sess-1.abcdef.",                // empty MAC
		"pmcp_sess-1.!!invalid-b64!!.abcdef", // invalid base64url repo claim
		"not-a-derived-token",                // no pmcp_ prefix
		expectedDerivedToken(key, "sess-1"),  // session token in another format
	} {
		if sid, _, ok := m.VerifyMCPToken(bad); ok {
			t.Fatalf("VerifyMCPToken(%q) = (%q, true), want rejection", bad, sid)
		}
	}
}
