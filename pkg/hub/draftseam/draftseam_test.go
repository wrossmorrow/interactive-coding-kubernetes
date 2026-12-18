package draftseam

import (
	"strings"
	"testing"
)

// TestNormalizeTitle: trimmed, internal whitespace runs collapsed to one
// space (tabs/newlines included) — the canonicalization both sides of the
// seam fingerprint through.
func TestNormalizeTitle(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"  Fix   widget\t race \n", "Fix widget race"},
		{"no-change", "no-change"},
		{"   ", ""},
		{"", ""},
	} {
		if got := NormalizeTitle(tc.in); got != tc.want {
			t.Fatalf("NormalizeTitle(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestTitleFingerprint: stable, whitespace-insensitive, and distinct for
// distinct titles (the drift signal the reaction handler compares).
func TestTitleFingerprint(t *testing.T) {
	a := TitleFingerprint("Fix   widget race")
	if b := TitleFingerprint("  Fix widget race "); a != b {
		t.Fatalf("fingerprint not whitespace-insensitive: %q != %q", a, b)
	}
	if a == TitleFingerprint("Fix widget races") {
		t.Fatal("distinct titles collided")
	}
	if len(a) != fingerprintLen {
		t.Fatalf("fingerprint %q length = %d, want %d", a, len(a), fingerprintLen)
	}
}

// TestKeyParseRoundTrip: Key → Parse returns the same parts; Parse is the
// only key-shape gate the reaction handler trusts.
func TestKeyParseRoundTrip(t *testing.T) {
	key := Key("sess-9", 12, TitleFingerprint("Fix widget race"))
	id, ordinal, fp, ok := Parse(key)
	if !ok || id != "sess-9" || ordinal != 12 || fp != TitleFingerprint("Fix widget race") {
		t.Fatalf("Parse(%q) = (%q, %d, %q, %v), round trip lost parts", key, id, ordinal, fp, ok)
	}
}

// TestParseRejects pins the fail-closed shapes: the pre-fingerprint legacy
// key, session/notification roots, non-canonical ordinals, and malformed
// fingerprints all report ok=false so the caller stays inert.
func TestParseRejects(t *testing.T) {
	fp := TitleFingerprint("t")
	for _, tc := range []struct {
		name, key string
	}{
		{"legacy no fingerprint", "sess-9#draft:1"},
		{"session root", "sess-9"},
		{"pr root", "pr:o/r#7"},
		{"issue root", "issue:o/r#3"},
		{"empty rest", "sess-9#draft:"},
		{"negative ordinal", "sess-9#draft:-1#" + fp},
		{"leading-zero ordinal", "sess-9#draft:01#" + fp},
		{"float ordinal", "sess-9#draft:1.0#" + fp},
		{"no marker", "#draft:1#" + fp},
		{"missing fingerprint", "sess-9#draft:1#"},
		{"short fingerprint", "sess-9#draft:1#abc"},
		{"long fingerprint", "sess-9#draft:1#" + fp + "ab"},
		{"uppercase fingerprint", "sess-9#draft:1#" + strings.ToUpper(fp)},
		{"non-hex fingerprint", "sess-9#draft:1#zzzz01234567"},
		{"empty ordinal", "sess-9#draft:#" + fp},
	} {
		if _, _, _, ok := Parse(tc.key); ok {
			t.Fatalf("Parse(%q) [%s] = ok, want reject", tc.key, tc.name)
		}
	}
}
