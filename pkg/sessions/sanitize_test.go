package sessions

import (
	"strings"
	"testing"
)

func TestSanitizeHTTPHeaderValue(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "smart quotes and ellipsis are dropped",
			in:   "fix \u201csmart\u201d issue \u2026",
			want: "fix smart issue",
		},
		{
			name: "em dash and ellipsis chars are dropped",
			in:   "run \u2014 then \u2026 done",
			want: "run then done",
		},
		{
			name: "CJK-only input sanitizes to empty",
			in:   "\u65e5\u672c\u8a9e\u30bf\u30b9\u30af",
			want: "",
		},
		{
			name: "mixed CJK keeps ASCII parts",
			in:   "\u4fee\u30d0\u30b0 fix-bug \u30bf\u30b9\u30af",
			want: "fix-bug",
		},
		{
			name: "newlines and CR/LF are dropped",
			in:   "line1\nline2\r\nline3",
			want: "line1line2line3",
		},
		{
			name: "control bytes are dropped",
			in:   "a\x00b\x07c\x1bd\x7f",
			want: "abcd",
		},
		{
			name: "whitespace runs collapse and trim",
			in:   "  lots   of \t tabs \t and \n newlines  ",
			want: "lots of tabs and newlines",
		},
		{
			name: "empty string stays empty",
			in:   "",
			want: "",
		},
		{
			name: "plain ASCII passes through",
			in:   "fix-bug-123",
			want: "fix-bug-123",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeHTTPHeaderValue(tc.in)
			if got != tc.want {
				t.Fatalf("SanitizeHTTPHeaderValue(%q) = %q, want %q", tc.in, got, tc.want)
			}
			for i := 0; i < len(got); i++ {
				if got[i] < 0x20 || got[i] > 0x7E {
					t.Fatalf("output contains non-printable-ASCII byte %d in %q", got[i], got)
				}
			}
		})
	}
}

func TestSanitizeHTTPHeaderValueCapsLength(t *testing.T) {
	in := strings.Repeat("a", MaxHTTPHeaderValueRunes+50)
	got := SanitizeHTTPHeaderValue(in)
	if len([]rune(got)) != MaxHTTPHeaderValueRunes {
		t.Fatalf("len = %d runes, want %d", len([]rune(got)), MaxHTTPHeaderValueRunes)
	}
	// Truncation must not leave a trailing space.
	if strings.HasSuffix(got, " ") {
		t.Fatalf("capped value ends with a space: %q", got)
	}
	// Cap applies after whitespace collapsing too.
	in = strings.Repeat("a ", MaxHTTPHeaderValueRunes) // 240 chars -> 120 runes after collapse
	got = SanitizeHTTPHeaderValue(in)
	if len([]rune(got)) > MaxHTTPHeaderValueRunes {
		t.Fatalf("len after collapse+cap = %d runes, want <= %d", len([]rune(got)), MaxHTTPHeaderValueRunes)
	}
}
