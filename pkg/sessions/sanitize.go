package sessions

import "strings"

// MaxHTTPHeaderValueRunes caps the length of HTTP header values produced by
// SanitizeHTTPHeaderValue so a user-influenced name can never inflate a
// per-request header beyond a small bound.
const MaxHTTPHeaderValueRunes = 120

// SanitizeHTTPHeaderValue converts s into a value that is safe to embed in an
// HTTP header (e.g. x-session-name). Session names are free-form/Unicode for
// display purposes (UI, Slack, metadata), but JS fetch rejects header values
// containing codepoints > 0xFF (ByteString TypeError), so anything stamped
// onto provider request headers must pass through here first.
//
// The transform is deliberately lossy-but-safe (no transliteration):
//   - all control characters and anything outside printable ASCII
//     (0x20–0x7E) are dropped;
//   - runs of whitespace collapse to single spaces and the result is trimmed;
//   - the result is capped at MaxHTTPHeaderValueRunes runes.
//
// The return value may be empty (e.g. for an all-non-ASCII name); callers
// should omit the header entirely in that case rather than emit an empty one.
func SanitizeHTTPHeaderValue(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	prevSpace := true // so leading whitespace is trimmed
	for _, r := range s {
		if r < 0x20 || r > 0x7E {
			continue // drop control chars and non-ASCII codepoints
		}
		if r == ' ' || r == '\t' {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	out := strings.TrimRight(b.String(), " ")
	if runes := []rune(out); len(runes) > MaxHTTPHeaderValueRunes {
		out = strings.TrimRight(string(runes[:MaxHTTPHeaderValueRunes]), " ")
	}
	return out
}
