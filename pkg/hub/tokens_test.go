package hub

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"testing"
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
	// Reconcile is a no-op in key mode.
	if m.Reconcile("s1") {
		t.Fatal("Reconcile returned true in signing-key mode, want false")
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
