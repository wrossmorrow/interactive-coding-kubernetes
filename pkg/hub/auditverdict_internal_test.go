package hub

import "testing"

// TestAuditVerdictFromText pins the Go port of the UI's auditVerdictFromText
// (ui/static/audit.js, issue #638) against the same normalization cases the
// UI implements: bare verdicts, heading/label/emphasis stripping to a fixed
// point, trailing notes, and the case-sensitive word-boundary requirement
// (READINESS must not match).
func TestAuditVerdictFromText(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		text string
		want string
	}{
		{"bare READY on last line", "Audit complete.\nREADY", "READY"},
		{"bare HOLD on last line", "Audit complete.\nHOLD", "HOLD"},
		{"final verdict label with backticks", "The audit is done.\nFinal verdict: `HOLD`", "HOLD"},
		{"verdict label with dash", "verdict - HOLD", "HOLD"},
		{"heading + bold emphasis", "## Verdict: **READY**", "READY"},
		{"heading-prefixed verdict line", "### HOLD", "HOLD"},
		{"heading with many markers", "###### READY", "READY"},
		{"underscore emphasis + label", "Final Verdict: _hold_", ""},
		{"underscore emphasis", "Verdict: __READY__", "READY"},
		{"mixed emphasis and backticks", "# **Verdict:** `READY`", "READY"},
		{"trailing note stays READY", "READY - all clear", "READY"},
		{"trailing note after label", "Final verdict: **HOLD** — tag detached", "HOLD"},
		{"READINESS is not READY", "READINESS review complete", ""},
		{"lowercase ready does not match", "ready to cut", ""},
		{"no verdict line", "some prose\nmore prose", ""},
		{"earlier verdict superseded by later prose", "READY\nthen I noticed a regression", ""},
		{"blank trailing lines are skipped", "Audit done.\nHOLD\n\n", "HOLD"},
		{"empty text", "", ""},
		{"whitespace-only text", "  \n\n", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := auditVerdictFromText(tc.text); got != tc.want {
				t.Fatalf("auditVerdictFromText(%q) = %q, want %q", tc.text, got, tc.want)
			}
		})
	}
}
