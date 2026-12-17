package egressdetect

import "testing"

// The envoy DenyBody contract (wrossmorrow/github-agent-runner
// docs/ARCHITECTURE.md "Egress denial convention"): "REASON: <EGRESS_* code>: <host>. <guidance>".
func TestDetectEnvoyDenyBody(t *testing.T) {
	t.Parallel()
	line := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"curl: (22) REASON: EGRESS_HOST_NOT_ALLOWLISTED: raw.githubusercontent.com. Ask a maintainer to add the host to the egress allowlist."}]}`
	got := Detect(line)
	if len(got) != 1 {
		t.Fatalf("denials = %d, want 1 (%+v)", len(got), got)
	}
	d := got[0]
	if d.Source != "envoy" || d.ReasonCode != "EGRESS_HOST_NOT_ALLOWLISTED" || d.Host != "raw.githubusercontent.com" {
		t.Fatalf("denial = %+v", d)
	}
	if d.Tool != "bash" {
		t.Fatalf("tool = %q, want bash", d.Tool)
	}
	if d.Guidance == "" {
		t.Fatalf("guidance should be captured, got %+v", d)
	}
}

// The same denial with the full x-agentrunner-egress-* header suite instead
// of a DenyBody line.
func TestDetectEnvoyHeaders(t *testing.T) {
	t.Parallel()
	text := "HTTP/1.1 403 Forbidden\r\n" +
		"content-type: text/plain\r\n" +
		"x-agentrunner-egress-reason: EGRESS_DNS_BLOCKED\r\n" +
		"x-agentrunner-egress-host: metrics.example.com\r\n" +
		"x-agentrunner-egress-guidance: This host is not on the sandbox egress allowlist.\r\n"
	got := Detect(text)
	if len(got) != 1 {
		t.Fatalf("denials = %d, want 1 (%+v)", len(got), got)
	}
	d := got[0]
	if d.Source != "envoy" || d.ReasonCode != "EGRESS_DNS_BLOCKED" || d.Host != "metrics.example.com" {
		t.Fatalf("denial = %+v", d)
	}
	if d.Tool != "" {
		t.Fatalf("tool = %q, want empty for non-JSONL line", d.Tool)
	}
}

// Issue #363 cross-link: the x-agentrunner-egress-escalation header carries
// the pending EgressGrant CR ref (namespace/name) for escalated denials.
func TestDetectEnvoyEscalationHeader(t *testing.T) {
	t.Parallel()
	text := "HTTP/1.1 403 Forbidden\r\n" +
		"x-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED\r\n" +
		"x-agentrunner-egress-host: registry.npmjs.org\r\n" +
		"x-agentrunner-egress-escalation: agentrun/escalation-1\r\n" +
		"x-agentrunner-egress-guidance: Retry with backoff; escalation recorded.\r\n"
	got := Detect(text)
	if len(got) != 1 {
		t.Fatalf("denials = %d, want 1 (%+v)", len(got), got)
	}
	if got[0].EscalationRef != "agentrun/escalation-1" {
		t.Fatalf("escalation_ref = %q, want agentrun/escalation-1", got[0].EscalationRef)
	}

	// Plain (non-escalated) denials never carry the header: empty ref.
	plain := Detect("HTTP/1.1 403 Forbidden\r\nx-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED\r\nx-agentrunner-egress-host: example.com\r\n")
	if len(plain) != 1 || plain[0].EscalationRef != "" {
		t.Fatalf("plain denial = %+v, want empty escalation_ref", plain)
	}
}

// PR #467 review: the escalation ref only travels with the full envoy
// denial envelope. A lone x-agentrunner-egress-escalation header — the
// shape an agent could echo into tool output — must not fabricate a denial
// and must never pin an escalation ref.
func TestDetectEscalationHeaderAloneIsNotADenial(t *testing.T) {
	t.Parallel()
	cases := []string{
		// Bare escalation header, nothing else.
		"x-agentrunner-egress-escalation: agentrun/escalation-1\r\n",
		// Escalation + guidance, but no reason/host envelope.
		"x-agentrunner-egress-escalation: agentrun/escalation-1\r\n" +
			"x-agentrunner-egress-guidance: Retry with backoff; escalation recorded.\r\n",
		// Incomplete envelope: escalation + reason, no host.
		"x-agentrunner-egress-escalation: agentrun/escalation-1\r\n" +
			"x-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED\r\n",
	}
	for i, text := range cases {
		if got := Detect(text); len(got) != 0 {
			t.Fatalf("case %d: denials = %+v, want none (incomplete envelope must never yield a denial or a ref)", i, got)
		}
	}

	// The full envelope with escalation still yields the ref.
	full := "HTTP/1.1 403 Forbidden\r\n" +
		"x-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED\r\n" +
		"x-agentrunner-egress-host: registry.npmjs.org\r\n" +
		"x-agentrunner-egress-escalation: agentrun/escalation-1\r\n"
	got := Detect(full)
	if len(got) != 1 || got[0].EscalationRef != "agentrun/escalation-1" {
		t.Fatalf("full envelope = %+v, want one denial with escalation_ref agentrun/escalation-1", got)
	}
}

// Today's Squid sidecar: a CONNECT 403 denial page. The error page spans
// several lines; attribution comes from the denial/CONNECT lines.
func TestDetectSquid403(t *testing.T) {
	t.Parallel()
	text := "curl: (56) Received HTTP code 403 from proxy after CONNECT\n" +
		"<HTML><HEAD>\n<TITLE>Access Denied</TITLE></HEAD>\n" +
		"<BODY>ERROR: The requested URL could not be retrieved\n" +
		"Access Denied.\n" +
		"<HR>Generated testday by squid/5.3</BODY></HTML>"
	got := Detect(text)
	if len(got) != 1 {
		t.Fatalf("denials = %d, want 1 (%+v)", len(got), got)
	}
	if got[0].Source != "squid" {
		t.Fatalf("source = %q, want squid", got[0].Source)
	}
}

func TestDetectSquidTunnelFailure(t *testing.T) {
	t.Parallel()
	text := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"curl: (56) Tunnel connection failed: 403 Forbidden CONNECT repo.example.com:443"}]}`
	got := Detect(text)
	if len(got) != 1 {
		t.Fatalf("denials = %d, want 1 (%+v)", len(got), got)
	}
	if got[0].Source != "squid" || got[0].Host != "repo.example.com" {
		t.Fatalf("denial = %+v", got[0])
	}
	if got[0].Tool != "bash" {
		t.Fatalf("tool = %q, want bash", got[0].Tool)
	}
}

// Issue #571: detection is bound to denial-carrying records. The same
// DenyBody text quoted by the assistant (or a user) does NOT match, while
// the identical text inside a tool-output record still does.
func TestDetectAssistantEchoIsNotADenial(t *testing.T) {
	t.Parallel()
	echo := "When the proxy denies a host it emits REASON: EGRESS_HOST_NOT_ALLOWLISTED: evil.example.com. Ask a maintainer to add the host."
	assistant := `{"role":"assistant","content":[{"type":"text","text":"` + echo + `"}]}`
	if got := Detect(assistant); len(got) != 0 {
		t.Fatalf("assistant echo: denials = %+v, want none", got)
	}
	user := `{"role":"user","content":[{"type":"text","text":"` + echo + `"}]}`
	if got := Detect(user); len(got) != 0 {
		t.Fatalf("user echo: denials = %+v, want none", got)
	}
	// The same text on a tool-output record is a real denial (both shapes).
	tool := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"` + echo + `"}]}`
	if got := Detect(tool); len(got) != 1 || got[0].Host != "evil.example.com" {
		t.Fatalf("toolResult record: denials = %+v, want one for evil.example.com", got)
	}
	bash := `{"role":"bashExecution","content":[{"type":"text","text":"` + echo + `"}]}`
	if got := Detect(bash); len(got) != 1 || got[0].Tool != "bash" {
		t.Fatalf("bashExecution record: denials = %+v, want one attributed to bash", got)
	}
}

// Issue #571: the x-agentrunner-egress header envelope echoed by the
// assistant on a non-tool record must not fabricate a denial or an
// EscalationRef; on a tool-output record the envelope (and its ref) still
// counts.
func TestDetectHeaderSuiteEchoOnNonToolRecord(t *testing.T) {
	t.Parallel()
	envelope := "HTTP/1.1 403 Forbidden x-agentrunner-egress-reason: EGRESS_HOST_NOT_ALLOWLISTED x-agentrunner-egress-host: registry.npmjs.org x-agentrunner-egress-escalation: agentrun/escalation-1"
	assistant := `{"role":"assistant","content":[{"type":"text","text":"Per convention the response carries ` + envelope + `"}]}`
	if got := Detect(assistant); len(got) != 0 {
		t.Fatalf("assistant echo of full envelope: denials = %+v, want none (no denial, no escalation ref)", got)
	}
	tool := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"` + envelope + `"}]}`
	got := Detect(tool)
	if len(got) != 1 || got[0].EscalationRef != "agentrun/escalation-1" {
		t.Fatalf("toolResult envelope: denials = %+v, want one denial with escalation_ref agentrun/escalation-1", got)
	}
}

// Issue #571: Squid proxy-denial markers on assistant records are echoes,
// not denials; the same markers on a tool-output record still match. Plain
// non-JSONL text keeps its historical behavior.
func TestDetectSquidMarkersRequireToolRecord(t *testing.T) {
	t.Parallel()
	squid := "Access Denied. Tunnel connection failed: 403 Forbidden CONNECT repo.example.com:443"
	assistant := `{"role":"assistant","content":[{"type":"text","text":"` + squid + `"}]}`
	if got := Detect(assistant); len(got) != 0 {
		t.Fatalf("assistant echo: denials = %+v, want none", got)
	}
	tool := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"` + squid + `"}]}`
	if got := Detect(tool); len(got) != 1 || got[0].Host != "repo.example.com" {
		t.Fatalf("toolResult record: denials = %+v, want one for repo.example.com", got)
	}
	// Non-JSONL text: current (historical) matching behavior is unchanged.
	if got := Detect(squid + "\nGenerated by squid/5.3"); len(got) != 1 || got[0].Source != "squid" {
		t.Fatalf("non-JSONL text: denials = %+v, want one squid denial", got)
	}
	if got := Detect("REASON: EGRESS_DNS_BLOCKED: metrics.example.com. Not allowlisted.\n"); len(got) != 1 {
		t.Fatalf("non-JSONL DenyBody: denials = %+v, want one denial", got)
	}
}

// Issue #571 regression: the Squid whole-text prefilter must run on the
// provenance-filtered text. Corroboration markers ("403"/"proxy") supplied
// solely by a stripped assistant echo must not qualify a tool-output line
// that carries only "Access Denied".
func TestDetectSquidPrefilterIgnoresStrippedEcho(t *testing.T) {
	t.Parallel()
	echo := `{"role":"assistant","content":[{"type":"text","text":"the proxy gave a 403 earlier"}]}`
	tool := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"Access Denied"}]}`
	text := echo + "\n" + tool + "\n"
	if got := Detect(text); len(got) != 0 {
		t.Fatalf("echo-supplied prefilter: denials = %+v, want none", got)
	}
	// The same tool line alone must also not match (its own record carries
	// no corroboration marker), matching the pre-filter behavior.
	if got := Detect(tool); len(got) != 0 {
		t.Fatalf("tool-only Access Denied: denials = %+v, want none", got)
	}
	// A real Squid deny page inside a tool record still matches.
	page := `{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"<TITLE>Access Denied</TITLE> Generated by squid/5.3"}]}`
	if got := Detect(page); len(got) != 1 || got[0].Source != "squid" {
		t.Fatalf("squid page in tool record: denials = %+v, want one squid denial", got)
	}
}

// Issue #571 fail-open: a marker-bearing line that only LOOKS like JSON but
// fails to parse keeps its current matching behavior (never lose a real
// denial on non-JSONL chunk shapes).
func TestDetectUnparseableJSONKeepsMatching(t *testing.T) {
	t.Parallel()
	text := `{"role":"assistant", truncated REASON: EGRESS_DNS_BLOCKED: metrics.example.com. Not allowlisted.\n`
	if got := Detect(text); len(got) != 1 || got[0].Host != "metrics.example.com" {
		t.Fatalf("unparseable JSON line: denials = %+v, want one denial", got)
	}
}

// Non-matches: a normal curl 403 from an ALLOWED host must not trigger, and
// neither must a bare mention of the header convention without values.
func TestDetectNonMatches(t *testing.T) {
	t.Parallel()
	cases := []string{
		// Ordinary 403 from an allowed origin: "Forbidden" alone is not a
		// proxy denial marker.
		`curl: (22) The requested URL returned error: 403` + "\n" + `{"message":"Forbidden"}`,
		`{"role":"toolResult","toolName":"bash","content":[{"type":"text","text":"HTTP/1.1 403 Forbidden"}]}`,
		`The x-agentrunner-egress-reason header documents the denial convention.`,
		`all tests passed`,
		``,
	}
	for i, text := range cases {
		if got := Detect(text); len(got) != 0 {
			t.Fatalf("case %d: denials = %+v, want none", i, got)
		}
	}
}

func TestDetectDedupAndCap(t *testing.T) {
	t.Parallel()
	line := `REASON: EGRESS_DNS_BLOCKED: metrics.example.com. Not allowlisted.`
	var text string
	for i := 0; i < 50; i++ {
		text += line + "\n"
	}
	if got := Detect(text); len(got) != 1 {
		t.Fatalf("denials = %d, want 1 after dedup", len(got))
	}
	text = ""
	for i := 0; i < MaxDenials+5; i++ {
		text += "REASON: EGRESS_DNS_BLOCKED: host" + string(rune('a'+i%26)) + ". Not allowlisted.\n"
	}
	// hosts share letters only mod 26, so cap by MaxDenials is the bound.
	if got := Detect(text); len(got) > MaxDenials {
		t.Fatalf("denials = %d, want <= %d", len(got), MaxDenials)
	}
}
