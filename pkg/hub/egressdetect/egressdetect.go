// Package egressdetect heuristically detects sandbox egress denials in
// transcript text (tool output streamed through the hub ingest path).
//
// It recognizes two denial contracts:
//
//   - the envoy backend contract (wrossmorrow/github-agent-runner
//     docs/ARCHITECTURE.md
//     "Egress denial convention"): the x-agentrunner-egress-reason/-host/
//     -escalation/-guidance response headers and a DenyBody line of the form
//     "REASON: <EGRESS_* code>: <host>. <guidance>"; the escalation header
//     carries the pending EgressGrant CR ref (namespace/name) when the
//     decision point recorded an escalation for the denial. The header
//     contract requires the FULL envelope — reason and host headers — before
//     any denial (and its escalation ref) is emitted, so a lone escalation
//     header an agent echoes into tool output never fabricates a denial or
//     pins an escalation ref (PR #467 review).
//   - historical Squid sidecar (retired under EGR-00, retained for transcripts
//     written before the migration): CONNECT 403 / "Access Denied" /
//     "Forbidden" proxy responses. Best-effort and marker-based only.
//
// Detection is deliberately conservative and fail-open: the scan is bounded
// (MaxScanBytes), a per-line substring prefilter gates every regexp, and
// nothing Detect does can fail the caller's ingest path. A plain "403
// Forbidden" from an *allowed* origin (an ordinary curl error) must NOT
// match — the historical Squid heuristic requires a proxy-specific marker.
package egressdetect

import (
	"encoding/json"
	"regexp"
	"strings"
)

// MaxScanBytes bounds how much transcript text is scanned per call. Text
// beyond the cap is silently not scanned (fail-open); ingest callers pass
// one chunk/part, far below the cap.
const MaxScanBytes = 8 << 20

// MaxDenials bounds the number of denials returned per call so a pathological
// transcript cannot balloon the event stream.
const MaxDenials = 20

// Denial is one detected egress denial.
type Denial struct {
	Source     string // "envoy" or historical "squid"
	Host       string // denied host (may be empty for historical Squid heuristics)
	ReasonCode string // EGRESS_* code (envoy contract only; empty when unknown)
	Guidance   string // envoy guidance text (may be empty)
	Tool       string // toolName of the transcript line carrying the denial (may be empty)
	// EscalationRef is the x-agentrunner-egress-escalation header value: the
	// pending EgressGrant CR ref ("namespace/name") the decision point
	// recorded for this denial. Only ever set on a full envoy denial envelope
	// (reason + host headers present); empty on plain (non-escalated)
	// denials, on partial header suites, and on historical Squid detections.
	EscalationRef string
}

var (
	// envoyDenyBodyRE matches the DenyBody line shape
	// "REASON: <EGRESS_* code>: <host>. <guidance>".
	envoyDenyBodyRE = regexp.MustCompile(`(?i)REASON:\s*(EGRESS_[A-Z0-9_]+):\s*([A-Za-z0-9][A-Za-z0-9._-]*)\.\s*(.*)$`)
	reasonHdrRE     = regexp.MustCompile(`(?i)x-agentrunner-egress-reason:\s*"?([A-Z][A-Z0-9_]*)`)
	hostHdrRE       = regexp.MustCompile(`(?i)x-agentrunner-egress-host:\s*"?([A-Za-z0-9][A-Za-z0-9._-]*)`)
	escalationHdrRE = regexp.MustCompile(`(?i)x-agentrunner-egress-escalation:\s*"?([a-z0-9]([-a-z0-9.]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?)`)
	guidanceHdrRE   = regexp.MustCompile(`(?i)x-agentrunner-egress-guidance:\s*(.*)$`)
	connectRE       = regexp.MustCompile(`(?i)connect\s+([A-Za-z0-9][A-Za-z0-9._-]*):[0-9]{1,5}\b`)
	schemeRE        = regexp.MustCompile(`https?://([A-Za-z0-9][A-Za-z0-9._-]*)`)
)

// Detect scans transcript text and returns the egress denials it contains,
// deduplicated by (source, reason code, host) and capped at MaxDenials. It
// never returns an error: parse problems simply yield fewer detections.
func Detect(text string) []Denial {
	if len(text) > MaxScanBytes {
		text = text[:MaxScanBytes]
	}
	lowAll := strings.ToLower(text)
	// Squid error pages span multiple lines (a <TITLE>Access Denied</TITLE>
	// line and a "Generated … by squid" line are separate), so the Squid
	// heuristic is a whole-text prefilter; per-line attribution below still
	// requires a proxy-denial marker on the line itself.
	squidLikely := strings.Contains(lowAll, "tunnel connection failed") ||
		strings.Contains(lowAll, "err_access_denied") ||
		(strings.Contains(lowAll, "access denied") &&
			(strings.Contains(lowAll, "403") || strings.Contains(lowAll, "squid") || strings.Contains(lowAll, "proxy")))

	var out []Denial
	seen := map[string]bool{}
	// The x-agentrunner-egress-* header suite spans several header lines, so
	// it is parsed once over the whole (bounded) text, before the per-line
	// DenyBody pass.
	if d, ok := envoyHeaderSuite(text); ok {
		seen[d.Source+"|"+d.ReasonCode+"|"+d.Host] = true
		out = append(out, d)
	}
	rest := text
	for rest != "" {
		var line string
		if i := strings.IndexByte(rest, '\n'); i >= 0 {
			line, rest = rest[:i], rest[i+1:]
		} else {
			line, rest = rest, ""
		}
		d, ok := detectLine(line, squidLikely)
		if !ok {
			continue
		}
		if d.Tool == "" {
			d.Tool = toolNameOf(line)
		}
		key := d.Source + "|" + d.ReasonCode + "|" + d.Host
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, d)
		if len(out) >= MaxDenials {
			break
		}
	}
	return out
}

// envoyHeaderSuite parses the x-agentrunner-egress-reason/-host/-guidance/
// -escalation header suite (which may span several header lines) once over
// the whole text. A denial is only emitted when the suite carries BOTH the
// reason and the host header — the full envoy denial envelope: a bare
// escalation or guidance header (e.g. a mention of the convention docs, or
// a line an agent echoes into tool output) must not fabricate a denial, and
// the escalation ref only ever travels with a full envelope. This is the
// provenance binding recordEgressDenials relies on to pin
// EgressEscalationRef (PR #467 review); it raises the forgery bar but is
// still a transcript heuristic, not a verified attestation.
func envoyHeaderSuite(text string) (Denial, bool) {
	d := Denial{Source: "envoy"}
	if m := reasonHdrRE.FindStringSubmatch(text); m != nil {
		d.ReasonCode = m[1]
	}
	if m := hostHdrRE.FindStringSubmatch(text); m != nil {
		d.Host = m[1]
	}
	if d.ReasonCode == "" || d.Host == "" {
		// Incomplete envelope (e.g. a lone x-agentrunner-egress-escalation
		// line): not a denial, and never a source of an escalation ref.
		return Denial{}, false
	}
	if m := guidanceHdrRE.FindStringSubmatch(text); m != nil {
		d.Guidance = strings.Trim(m[1], "\"} \r\n")
	}
	if m := escalationHdrRE.FindStringSubmatch(text); m != nil {
		d.EscalationRef = m[1]
	}
	return d, true
}

// detectLine reports whether one transcript line carries a denial and what
// it says. The substring prefilters gate every regexp so scanning a large
// chunk stays cheap.
func detectLine(line string, squidLikely bool) (Denial, bool) {
	low := strings.ToLower(line)
	if strings.Contains(low, "reason: egress_") {
		d := Denial{Source: "envoy"}
		if m := envoyDenyBodyRE.FindStringSubmatch(line); m != nil {
			d.ReasonCode = m[1]
			d.Host = m[2]
			d.Guidance = strings.Trim(m[3], `"} `)
			return d, true
		}
		return Denial{}, false
	}
	if squidLikely && (strings.Contains(low, "access denied") || strings.Contains(low, "tunnel connection failed") || strings.Contains(low, "err_access_denied")) {
		d := Denial{Source: "squid"}
		// Best-effort host attribution: a CONNECT line, else the first URL
		// scheme host on the denial line.
		if m := connectRE.FindStringSubmatch(line); m != nil {
			d.Host = m[1]
		} else if m := schemeRE.FindStringSubmatch(line); m != nil {
			d.Host = m[1]
		}
		return d, true
	}
	return Denial{}, false
}

// toolNameOf attributes a denial to the tool of the transcript JSONL line
// that carries it (toolResult records carry toolName; bashExecution records
// are attributed to "bash"). Only called on lines that already matched a
// denial, so the unmarshal cost is negligible.
func toolNameOf(line string) string {
	line = strings.TrimSpace(line)
	if len(line) < 2 || line[0] != '{' {
		return ""
	}
	var rec struct {
		Role     string `json:"role"`
		ToolName string `json:"toolName"`
	}
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		return ""
	}
	switch rec.Role {
	case "toolResult":
		return rec.ToolName
	case "bashExecution":
		return "bash"
	default:
		return rec.ToolName
	}
}
