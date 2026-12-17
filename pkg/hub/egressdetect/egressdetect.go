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
//
// Detection is additionally bound to record provenance (issue #571): real
// denials arrive inside tool-output transcript records (role toolResult or
// bashExecution), so a DenyBody match, a Squid marker line, or the
// x-agentrunner-egress header envelope is only counted when it appears on a
// tool-output record. Text in assistant/user records — the model merely
// echoing the convention — never produces a denial or an escalation ref.
// Lines that are not parseable JSONL records keep the historical
// whole-chunk behavior so real denials are never lost on non-JSONL shapes.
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
	// Bind detection to denial-carrying records (issue #571): transcript
	// records whose role is not a tool-output role (assistant, user, ...) are
	// stripped before the header-suite scan, the Squid whole-text prefilter,
	// and the per-line pass run, so echoed convention text cannot fabricate
	// a denial. Non-JSONL lines and unparseable lines are kept untouched
	// (fail-open).
	text = filterNonToolRecords(text)

	lowAll := strings.ToLower(text)
	// Squid error pages span multiple lines (a <TITLE>Access Denied</TITLE>
	// line and a "Generated … by squid" line are separate), so the Squid
	// heuristic is a whole-text prefilter over the provenance-filtered text;
	// per-line attribution below still requires a proxy-denial marker on the
	// line itself. Genuine Squid deny pages carry their own markers inside
	// the tool-output record, so filtering first never hides a real denial.
	squidLikely := strings.Contains(lowAll, "tunnel connection failed") ||
		strings.Contains(lowAll, "err_access_denied") ||
		(strings.Contains(lowAll, "access denied") &&
			(strings.Contains(lowAll, "403") || strings.Contains(lowAll, "squid") || strings.Contains(lowAll, "proxy")))

	var out []Denial
	seen := map[string]bool{}
	// The x-agentrunner-egress-* header suite spans several header lines, so
	// it is parsed once over the whole (bounded, provenance-filtered) text,
	// before the per-line DenyBody pass.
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

// carriesDenialMarker reports whether a line contains any substring that
// detectLine or the header-suite regexes could ever match. It gates the
// whole-chunk filter work so chunks whose lines could not carry a denial
// anyway skip the per-line JSON provenance parse (the markers are strict
// supersets of the prefilter conditions used below).
//
// Note this gate is per-CHUNK only. Within a filtered chunk, EVERY
// parseable non-tool JSON record is stripped, even one carrying no marker
// itself: corroboration-only echo text ("the proxy gave a 403 earlier")
// must not qualify a bare tool-output "Access Denied" line via the Squid
// whole-text prefilter either.
func carriesDenialMarker(low string) bool {
	return strings.Contains(low, "reason: egress_") ||
		strings.Contains(low, "x-agentrunner-egress-") ||
		strings.Contains(low, "access denied") ||
		strings.Contains(low, "tunnel connection failed") ||
		strings.Contains(low, "err_access_denied")
}

// filterNonToolRecords strips transcript JSONL records that are not
// tool-output records from text: a line that parses as a JSON object with a
// role other than toolResult/bashExecution cannot carry a real denial (it is
// the model or a user echoing text), so it is dropped. Lines that are not
// JSONL records — or that fail to parse as JSON — are kept unchanged so the
// historical whole-chunk matching still applies (fail-open).
func filterNonToolRecords(text string) string {
	if !carriesDenialMarker(strings.ToLower(text)) {
		return text // nothing in the chunk could match anyway
	}
	var b strings.Builder
	b.Grow(len(text))
	rest := text
	for rest != "" {
		var line string
		if i := strings.IndexByte(rest, '\n'); i >= 0 {
			line, rest = rest[:i], rest[i+1:]
		} else {
			line, rest = rest, ""
		}
		if !isNonToolRecord(line) {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// isNonToolRecord reports whether line is a transcript JSONL record whose
// role is not a tool-output role. The role may sit at the top level (flat
// bashExecution/toolResult records) or inside the message envelope
// ({"type":"message","message":{"role":...}} transcript records). Non-JSON
// lines, unparseable lines, and records without a denial-shaped marker all
// report false (kept: the provenance binding only ever removes matches, never
// adds them, and fail-open behavior must be preserved).
func isNonToolRecord(line string) bool {
	s := strings.TrimSpace(line)
	if len(s) < 2 || s[0] != '{' {
		return false
	}
	var rec struct {
		Role    string `json:"role"`
		Message struct {
			Role string `json:"role"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(s), &rec); err != nil {
		return false
	}
	role := rec.Role
	if role == "" {
		role = rec.Message.Role
	}
	switch role {
	case "toolResult", "bashExecution":
		return false
	default:
		// Deliberate asymmetry with the fail-open parse-error branch above:
		// a parseable JSON record with no role at either level is a
		// well-formed transcript record that is not a tool-output record, so
		// it is stripped. Only unparseable/non-JSON lines (where we cannot
		// tell) fail open; pi's transcript shapes always carry a role on
		// tool output, so this never hides a real denial.
		return true
	}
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
