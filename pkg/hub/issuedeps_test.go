package hub

import (
	"reflect"
	"testing"
)

// TestParseIssueDependencies is the parser table test for the "Depends on" /
// "Blocked by" body lines: fenced-code exclusion, cross-repo exclusion, list
// forms, case-insensitivity, bullet prefixes, dedupe, and order preservation.
func TestParseIssueDependencies(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		want []int
	}{
		{"empty body", "", nil},
		{"whitespace body", "   \n\t ", nil},
		{"no dependency lines", "Just a plain issue body.", nil},
		{"simple", "Depends on #5", []int{5}},
		{"colon form", "Depends on: #5", []int{5}},
		{"comma and list", "Depends on #5, #6 and #7", []int{5, 6, 7}},
		{"blocked by trailing period", "Blocked by #9.", []int{9}},
		{"case insensitive lowercase", "blocked by #10", []int{10}},
		{"case insensitive upper", "DEPENDS ON #11", []int{11}},
		{"mixed case", "Depends On #12", []int{12}},
		{"dash bullet", "- Depends on #13", []int{13}},
		{"star bullet", "* Blocked by #14", []int{14}},
		{"plus bullet with colon", "+ blocked by: #15", []int{15}},
		{"multiline both markers", "Depends on #4\nBlocked by #5", []int{4, 5}},
		{"dedupe preserves order", "Depends on #2, #2 and #3, #2", []int{2, 3}},
		{"order preserved", "Depends on #9, #1", []int{9, 1}},
		{"backtick fence excluded", "Real text.\n```\nDepends on #3\n```\n", nil},
		{"tilde fence excluded", "~~~\nBlocked by #7\n~~~", nil},
		{"dependency outside fence survives", "Depends on #8\n```\nDepends on #3\n```\n", []int{8}},
		{"fence with language tag", "```yaml\nBlocked by #6\n```", nil},
		{"cross-repo excluded", "Depends on other/repo#7", nil},
		{"cross-repo mixed with same-repo", "Blocked by own/repo#8 and #9", []int{9}},
		{"same-repo unaffected by hash chars", "Depends on #16 (see https://example.com/issues/17)", []int{16}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseIssueDependencies(tc.body)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parseIssueDependencies(%q) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}
