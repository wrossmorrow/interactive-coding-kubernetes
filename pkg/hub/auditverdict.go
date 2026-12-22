package hub

import (
	"regexp"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// auditSessionNamePrefix is the canonical marker of a pre-release audit
// planner session: the same prefix slackbot.runAudit stamps on the session
// name and that notify.auditSessionNamePrefix keys on. Kept as a
// package-local copy because the notify-side constant is unexported.
const auditSessionNamePrefix = "Pre-release audit"

// isAuditSessionMeta reports whether a session is a pre-release audit
// session: the same "Pre-release audit" name-prefix guard AuditReleaseTarget
// (server.go, issue #684) and the ingest verdict-parsing path key on.
func isAuditSessionMeta(meta *sessions.Metadata) bool {
	return meta != nil && strings.HasPrefix(strings.TrimSpace(meta.SessionName), auditSessionNamePrefix)
}

// auditVerdictFromText ports the UI's auditVerdictFromText
// (ui/static/audit.js) to Go so the hub can parse the pre-release audit
// verdict without downstream consumers re-parsing untrusted prose
// (issue #638). TestAuditVerdictFromText pins it against the same
// normalization cases the UI implements.
var (
	auditHeadingRE  = regexp.MustCompile(`^#{1,6}\s+`)
	auditLabelRE    = regexp.MustCompile(`(?i)^(?:final\s+verdict|verdict)\s*[:\-]?\s*`)
	auditEmphasisRE = regexp.MustCompile("^[* `_]+|[* `_]+$")
	auditReadyRE    = regexp.MustCompile(`^READY\b`)
	auditHoldRE     = regexp.MustCompile(`^HOLD\b`)
)

// auditVerdictFromText extracts the audit verdict from text: it normalizes
// the last non-empty line and requires a case-sensitive READY or HOLD at the
// start of the normalized line (word boundary, so a trailing note like
// "READY - all clear" is fine but "READINESS" is not). Normalization
// (repeated to a fixed point): strip a leading markdown heading marker
// (# through ######), a leading case-insensitive "verdict"/"final verdict"
// label with an optional ":" or "-", and surrounding markdown emphasis or
// backticks (*, **, _, __, `). Returns "READY", "HOLD", or "" when the text
// carries no verdict.
func auditVerdictFromText(text string) string {
	lines := strings.Split(text, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		for prev := ""; prev != line; prev, line = line, normalizeAuditVerdictLine(line) {
		}
		if auditReadyRE.MatchString(line) {
			return "READY"
		}
		if auditHoldRE.MatchString(line) {
			return "HOLD"
		}
		return ""
	}
	return ""
}

// normalizeAuditVerdictLine applies one normalization pass (heading marker,
// verdict label, emphasis/backticks) to a verdict candidate line; callers
// repeat it to a fixed point.
func normalizeAuditVerdictLine(line string) string {
	line = auditHeadingRE.ReplaceAllString(line, "")
	line = auditLabelRE.ReplaceAllString(line, "")
	line = auditEmphasisRE.ReplaceAllString(line, "")
	return strings.TrimSpace(line)
}
