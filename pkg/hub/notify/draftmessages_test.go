package notify

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// Draft message fan-out (issue #647): a planner_turn_end carrying draft
// blocks posts one overview message plus one compact thread reply per
// draft; zero drafts keeps the single-message behavior.

// draftChainSummary builds a planner summary carrying n issue-draft blocks
// titled "Draft issue <d>" (even drafts carry a Depends-on line).
func draftChainSummary(n int) string {
	var b strings.Builder
	b.WriteString("Planned a follow-up chain:\n")
	for d := 1; d <= n; d++ {
		b.WriteString("\n<!-- BEGIN issue-draft -->\nTitle: Draft issue " + strconv.Itoa(d))
		if d%2 == 0 {
			b.WriteString("\nDepends on: Draft issue " + strconv.Itoa(d-1))
		}
		b.WriteString("\n## Problem\nbody text stays out of the drafts\n<!-- END issue-draft -->\n")
	}
	return b.String()
}

// plannerTurnEndFullPayload builds a planner_turn_end payload carrying text
// in BOTH summary and full_text: the hub enriches planner_turn_end with the
// full latest assistant text (issue #641) and the draft fan-out reads
// full_text only (plannerDraftFanOut fails closed on the summary tail).
func plannerTurnEndFullPayload(sessionID, text string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    text,
		"full_text":  text,
	})
	return b
}

// draftSectionText decodes a posted body's mrkdwn section text.
func draftSectionText(t *testing.T, body string) string {
	t.Helper()
	var p struct {
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, body)
	}
	for _, b := range p.Blocks {
		if b.Type == "section" {
			return b.Text.Text
		}
	}
	t.Fatalf("no section block in payload: %s", body)
	return ""
}

// draftStubBody returns the i-th recorded stub request body.
func draftStubBody(t *testing.T, stub *slackStub, i int) string {
	t.Helper()
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if i >= len(stub.bodies) {
		t.Fatalf("only %d posts recorded, want > %d", len(stub.bodies), i)
	}
	b, _ := json.Marshal(stub.bodies[i])
	return string(b)
}

// draftStubNotifier wires a slackStub sink + memory ThreadStore.
func draftStubNotifier(t *testing.T, evtLog events.EventLog, filters string, mut ...func(*Config)) (*slackStub, ThreadStore) {
	t.Helper()
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	newTestNotifier(t, evtLog, srv.URL, filters, append([]func(*Config){
		func(c *Config) { c.ThreadStore = threads },
	}, mut...)...).Start(context.Background())
	return stub, threads
}

// TestDraftFanOutOverviewPlusOneMessagePerDraft: a 3-draft turn posts 4
// messages in order — the overview (with the reaction-aware fan-out hint) and
// three numbered draft replies carrying the exact titles and Depends-on
// lines, all threaded under the session's mapped root. The threaded overview
// carries no header block, no *Session:*/ *Repo:* / Open session tail, and
// no draft title bullets — the "*Draft i/N*" replies are the canonical
// title rendering (issue #672).
func TestDraftFanOutOverviewPlusOneMessagePerDraft(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, threads := draftStubNotifier(t, evtLog, "planner_turn_end")
	ctx := context.Background()
	if err := threads.Put(ctx, "s1", "C1", tsAt(99), ""); err != nil {
		t.Fatal(err)
	}
	mustPublish(t, ctx, evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(3))})
	stub.waitForPosts(t, 4)
	overview := draftStubBody(t, stub, 0)
	if s := draftSectionText(t, overview); !strings.Contains(s, "3 drafts below \u2014 reply `!submit [solve|queue]` or add reactions to create/solve them") {
		t.Errorf("overview missing the fan-out hint: %q", s)
	}
	// Issue #672: the threaded overview drops the root chrome — no header
	// block, no plain-text title line, no *Session:*/ *Repo:* / Open session
	// tail — and no draft title bullets (the Draft i/N replies own them).
	var p struct {
		Text   string `json:"text"`
		Blocks []struct {
			Type string `json:"type"`
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(overview), &p); err != nil {
		t.Fatalf("overview is not a Block Kit payload: %v", err)
	}
	for _, b := range p.Blocks {
		if b.Type == "header" {
			t.Errorf("threaded overview kept a header block: %q", b.Text.Text)
		}
	}
	if strings.Contains(overview, "Planner turn complete") {
		t.Errorf("threaded overview kept the plain-text title line: %q", p.Text)
	}
	for _, chrome := range []string{"*Session:*", "*Repo:*", "Open session"} {
		if strings.Contains(p.Text, chrome) {
			t.Errorf("threaded overview kept the %q tail line: %q", chrome, p.Text)
		}
	}
	for i := 1; i <= 3; i++ {
		if strings.Contains(p.Text, "Draft issue "+strconv.Itoa(i)) {
			t.Errorf("overview still lists the draft %d title bullet (fan-out owns it): %q", i, p.Text)
		}
	}
	for i := 1; i <= 3; i++ {
		text := draftSectionText(t, draftStubBody(t, stub, i))
		title := "Draft issue " + strconv.Itoa(i)
		if !strings.Contains(text, "*Draft "+strconv.Itoa(i)+"/3*") || !strings.Contains(text, title) {
			t.Errorf("draft message %d missing its label/title: %q", i, text)
		}
		if strings.Contains(text, "body text stays out") || strings.Contains(text, "issue-draft") {
			t.Errorf("draft message %d leaked raw draft body: %q", i, text)
		}
		if i%2 == 0 && !strings.Contains(text, "Depends on: Draft issue "+strconv.Itoa(i-1)) {
			t.Errorf("draft message %d missing its Depends-on line: %q", i, text)
		}
		if ts, ok := stub.threadTSOf(t, i); !ok || ts != tsAt(99) {
			t.Errorf("draft message %d thread_ts = (%q, %v), want (%q, true)", i, ts, ok, tsAt(99))
		}
	}
	// The overview itself replies into the same mapped root.
	if ts, ok := stub.threadTSOf(t, 0); !ok || ts != tsAt(99) {
		t.Errorf("overview thread_ts = (%q, %v), want (%q, true)", ts, ok, tsAt(99))
	}
}

// TestDraftFanOutZeroDraftsUnchanged: a planner turn without draft blocks
// posts exactly one message with no fan-out hint (today's behavior).
func TestDraftFanOutZeroDraftsUnchanged(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", "Short turn, nothing to draft.")})
	stub.waitForPosts(t, 1)
	stub.mu.Lock()
	n := len(stub.bodies)
	stub.mu.Unlock()
	if n != 1 {
		t.Fatalf("posts = %d, want exactly 1 (zero drafts must not fan out)", n)
	}
	s := draftSectionText(t, draftStubBody(t, stub, 0))
	if strings.Contains(s, "drafts below") {
		t.Errorf("zero-draft turn gained a fan-out hint: %q", s)
	}
	// The unthreaded root render keeps the shared tail and the title
	// (issue #672 trims chrome only on threaded turns).
	if !strings.Contains(s, "*Session:* s1") || !strings.Contains(s, "*Repo:* o/r") {
		t.Errorf("zero-draft root render lost the shared tail: %q", s)
	}
	if body := draftStubBody(t, stub, 0); !strings.Contains(body, "Planner turn complete") {
		t.Errorf("zero-draft root render lost the title: %q", body)
	}
}

// TestDraftFanOutCapFoldsOverflow: a 13-draft turn posts the overview, 10
// draft messages, and one trailing overflow note — never 14 messages.
func TestDraftFanOutCapFoldsOverflow(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(13))})
	stub.waitForPosts(t, 12)
	time.Sleep(150 * time.Millisecond) // no further posts allowed
	stub.mu.Lock()
	n := len(stub.bodies)
	stub.mu.Unlock()
	if n != 12 {
		t.Fatalf("posts = %d, want 12 (1 overview + 10 drafts + 1 note)", n)
	}
	if s := draftSectionText(t, draftStubBody(t, stub, 11)); !strings.Contains(s, "\u2026and 3 more drafts") {
		t.Errorf("overflow note missing the folded count: %q", s)
	}
	if s := draftSectionText(t, draftStubBody(t, stub, 10)); !strings.Contains(s, "*Draft 10/13*") {
		t.Errorf("last draft message missing its label: %q", s)
	}
}

// TestDraftFanOutTitleOnlyWithoutLLM: with no LLM configured, draft
// messages still post — title and Depends-on lines only.
func TestDraftFanOutTitleOnlyWithoutLLM(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(1))})
	stub.waitForPosts(t, 2)
	s := draftSectionText(t, draftStubBody(t, stub, 1))
	if !strings.Contains(s, "*Draft 1/1*") || !strings.Contains(s, "Draft issue 1") {
		t.Errorf("draft message missing the deterministic facts: %q", s)
	}
	// The singular fan-out hint names both creation surfaces (issue #672).
	if ov := draftSectionText(t, draftStubBody(t, stub, 0)); !strings.Contains(ov, "1 draft below \u2014 reply `!submit [solve|queue]` or add reactions to create/solve it") {
		t.Errorf("overview missing the singular fan-out hint: %q", ov)
	}
}

// TestDraftFanOutLLMGlossPerIndex: with the LLM configured, the per-index
// gloss lands under the right draft message; out-of-range and malformed
// lines are discarded (a malformed gloss fails open to title-only).
func TestDraftFanOutLLMGlossPerIndex(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "1: First draft detail\n2: Second draft detail wraps\nto a second line\n" +
		"9: out of range\nnot an indexed line\n"
	f.mu.Unlock()
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end", llmConfig(llm.URL, "m"))
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(3))})
	stub.waitForPosts(t, 4)
	one := draftSectionText(t, draftStubBody(t, stub, 1))
	two := draftSectionText(t, draftStubBody(t, stub, 2))
	three := draftSectionText(t, draftStubBody(t, stub, 3))
	if !strings.Contains(one, "First draft detail") || strings.Contains(one, "Second draft") {
		t.Errorf("gloss 1 did not land under draft 1: %q", one)
	}
	if !strings.Contains(two, "Second draft detail wraps") || !strings.Contains(two, "to a second line") {
		t.Errorf("gloss 2 (two lines) did not land under draft 2: %q", two)
	}
	if strings.Contains(three, "draft detail") || strings.Contains(three, "not an indexed line") {
		t.Errorf("draft 3 gained a malformed/out-of-range gloss: %q", three)
	}
	if !strings.Contains(three, "Draft issue 3") {
		t.Errorf("draft 3 lost its deterministic title: %q", three)
	}
}

// TestDraftFanOutSeamKeysRecorded: each posted draft message records its
// (channel, ts) under "<sessionID>#draft:<i>#<fp>" (0-based hub ordinal,
// matching SubmitPlannerDraftsSelected's indices; the title fingerprint
// guards against a re-drafted chain, issue #656 review; the "#" separator
// keeps the key in the notification-root namespace slackbot's session-key
// guards reject) — the reaction seam (issue #647).
func TestDraftFanOutSeamKeysRecorded(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, threads := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(2))})
	stub.waitForPosts(t, 3)
	// Requests in order: overview root (tsAt(1)), draft 0 (tsAt(2)),
	// draft 1 (tsAt(3)); the seam entries point at the draft messages' own
	// ts (the Put lands after the Slack response is read).
	for i, wantTS := range []string{tsAt(2), tsAt(3)} {
		key := draftseam.Key("s1", i, draftseam.TitleFingerprint("Draft issue "+strconv.Itoa(i+1)))
		waitForMapping(t, threads, key, "C1", wantTS)
	}
	// The reverse lookup resolves a reacted draft message back to its
	// seam key (the follow-up reaction handler's first step).
	key, ok, err := threads.LookupByThread(context.Background(), "C1", tsAt(2))
	if err != nil || !ok || key != draftseam.Key("s1", 0, draftseam.TitleFingerprint("Draft issue 1")) {
		t.Fatalf("LookupByThread(draft 0 ts) = (%q, %v, %v), want (s1 draft-0 seam key, true, nil)", key, ok, err)
	}
}

// TestDraftFanOutSeamKeysFollowHubOrdinals: a title-less marked block is
// not rendered but the hub still counts it as a draft, so the following
// drafts' seam keys skip hub index 0 (issue #647 review: render position
// would point one slot too early at SubmitPlannerDraftsSelected).
func TestDraftFanOutSeamKeysFollowHubOrdinals(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, threads := draftStubNotifier(t, evtLog, "planner_turn_end")
	text := "planned:\n" +
		"\n<!-- BEGIN issue-draft -->\nDepends on: nothing, untitled\n<!-- END issue-draft -->\n" +
		"\n<!-- BEGIN issue-draft -->\nTitle: First titled\n<!-- END issue-draft -->\n" +
		"\n<!-- BEGIN issue-draft -->\nTitle: Second titled\n<!-- END issue-draft -->"
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", text)})
	// Overview + the two titled drafts; the untitled block never renders.
	stub.waitForPosts(t, 3)
	if s := draftSectionText(t, draftStubBody(t, stub, 1)); !strings.Contains(s, "First titled") {
		t.Errorf("draft message 1 missing its title: %q", s)
	}
	// Seam keys use the hub ordinals 1 and 2 — NOT 0 and 1: the untitled
	// block's hub index 0 has no rendered draft and no seam entry.
	for i, wantTS := range []string{tsAt(2), tsAt(3)} {
		title := "First titled"
		if i == 1 {
			title = "Second titled"
		}
		waitForMapping(t, threads, draftseam.Key("s1", i+1, draftseam.TitleFingerprint(title)), "C1", wantTS)
	}
	if _, _, _, ok, err := threads.Lookup(context.Background(), draftseam.Key("s1", 0, draftseam.TitleFingerprint("untitled"))); ok || err != nil {
		t.Fatalf("untitled block gained a seam entry: ok=%v err=%v", ok, err)
	}
}

// TestPostDraftMessagesHonorsDeadline: a cancelled context (the fan-out's
// total budget elapsing) drops every remaining draft post instead of
// blocking the notifier goroutine through the full retry budget.
func TestPostDraftMessagesHonorsDeadline(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, srv := newSlackStub(t)
	threads := newMemoryThreadStore(DefaultThreadTTL, time.Now)
	n := newTestNotifier(t, evtLog, srv.URL, "planner_turn_end", func(c *Config) { c.ThreadStore = threads })
	drafts := plannerDraftFanOut(fields{fullText: draftChainSummary(3)})
	if len(drafts) != 3 {
		t.Fatalf("fan-out drafts = %d, want 3", len(drafts))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n.postDraftMessages(ctx, "s1", fields{sessionID: "s1"}, drafts)
	stub.expectQuiet(t)
}

// TestDraftFanOutSummaryOnlyFailsClosed: a planner_turn_end whose full_text
// is missing (the hub's transcript read failed at turn-end — the logged,
// fail-open path) must NOT fan out from the 2KB summary tail: ordinals on a
// tail excerpt restart at the first visible block, so seam keys would point
// at the wrong SubmitPlannerDraftsSelected slots (PR #651 review). The event
// degrades to the single summary message with no fan-out hint and no
// "#draft:" seam entries.
func TestDraftFanOutSummaryOnlyFailsClosed(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, threads := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndPayload("s1", draftChainSummary(3))}) // summary only, no full_text
	stub.waitForPosts(t, 1)
	time.Sleep(150 * time.Millisecond) // no fan-out posts allowed
	stub.mu.Lock()
	n := len(stub.bodies)
	stub.mu.Unlock()
	if n != 1 {
		t.Fatalf("posts = %d, want exactly 1 (summary-only turns must not fan out)", n)
	}
	if s := draftSectionText(t, draftStubBody(t, stub, 0)); strings.Contains(s, "drafts below") {
		t.Errorf("summary-only turn gained a fan-out hint: %q", s)
	}
	for i := 0; i < 3; i++ {
		key := draftseam.Key("s1", i, draftseam.TitleFingerprint("Draft issue "+strconv.Itoa(i+1)))
		if _, _, _, ok, err := threads.Lookup(context.Background(), key); ok || err != nil {
			t.Fatalf("summary-only turn recorded a seam entry: ok=%v err=%v", ok, err)
		}
	}
}

// TestTranscriptDraftFanOutSessionLevelLinks (issue #816): on the
// transcript fallback (zero tasks) the draft messages link the PLAIN
// session view — never a fabricated per-draft param — and the overflow
// note links the session view too.
func TestTranscriptDraftFanOutSessionLevelLinks(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end", func(c *Config) {
		c.PublicURL = "https://hub.example/"
	})
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(13))})
	stub.waitForPosts(t, 12)
	for i := 1; i <= 10; i++ {
		text := draftSectionText(t, draftStubBody(t, stub, i))
		if !strings.Contains(text, "<https://hub.example/#s/s1|View drafts>") {
			t.Errorf("transcript draft %d missing the session-view link: %q", i, text)
		}
		if strings.Contains(text, "?draft=") {
			t.Errorf("transcript draft %d fabricated a per-draft param: %q", i, text)
		}
	}
	if s := draftSectionText(t, draftStubBody(t, stub, 11)); !strings.Contains(s, "<https://hub.example/#s/s1|View all drafts>") {
		t.Errorf("overflow note missing the session-view link: %q", s)
	}
}

// TestTranscriptDraftFanOutNoLinkWithoutPublicURL (issue #816): without a
// PublicURL the transcript draft messages keep the pre-#816 compact render.
func TestTranscriptDraftFanOutNoLinkWithoutPublicURL(t *testing.T) {
	evtLog := events.NewMemoryEventLog(64)
	stub, _ := draftStubNotifier(t, evtLog, "planner_turn_end")
	mustPublish(t, context.Background(), evtLog, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1",
		Payload: plannerTurnEndFullPayload("s1", draftChainSummary(2))})
	stub.waitForPosts(t, 3)
	text := draftSectionText(t, draftStubBody(t, stub, 1))
	if strings.Contains(text, "View drafts") || strings.Contains(text, "https://") {
		t.Errorf("transcript draft gained a deep link without a PublicURL: %q", text)
	}
}

// TestSessionDraftLinkUnit pins the link builder (issue #816): PublicURL
// gating, the trailing-slash trim, the ?draft= param form, and fail-closed
// validation of both ids.
func TestSessionDraftLinkUnit(t *testing.T) {
	n := newTestNotifier(t, events.NewMemoryEventLog(8), "https://hooks.example/x", "planner_turn_end",
		func(c *Config) { c.PublicURL = "https://hub.example/" })
	got := n.sessionDraftLink("s1", "01a0-0000-7000-8000-0000000000aa")
	if got != "https://hub.example/#s/s1?draft=01a0-0000-7000-8000-0000000000aa" {
		t.Errorf("sessionDraftLink = %q", got)
	}
	for name, link := range map[string]string{
		"no public url":      (&Notifier{publicURL: ""}).sessionDraftLink("s1", "t1"),
		"bad session id":     n.sessionDraftLink("s1>", "t1"),
		"empty session id":   n.sessionDraftLink("", "t1"),
		"bad task id":        n.sessionDraftLink("s1", "t 1>x"),
		"empty task id":      n.sessionDraftLink("s1", ""),
		"mrkdwn-breaking id": n.sessionDraftLink("s1", "s1|x") + n.sessionDraftLink("s1", "a>b"),
		"oversized task id":  n.sessionDraftLink("s1", strings.Repeat("a", 129)),
	} {
		if link != "" {
			t.Errorf("%s: sessionDraftLink = %q, want empty (fail closed)", name, link)
		}
	}
}

// TestAppendDraftLinkUnit pins the budget-preserving link append (issue
// #816): empty link is a no-op; the link line always survives and the
// total stays inside draftMessageMaxRunes (over-budget bodies truncate).
func TestAppendDraftLinkUnit(t *testing.T) {
	link := "https://hub.example/#s/s1?draft=t1"
	if got := appendDraftLink("body", "", "View full draft"); got != "body" {
		t.Errorf("empty link changed the text: %q", got)
	}
	got := appendDraftLink("*Draft 1/1*\nTitle", link, "View full draft")
	want := "*Draft 1/1*\nTitle\n<" + link + "|View full draft>"
	if got != want {
		t.Errorf("appendDraftLink = %q, want %q", got, want)
	}
	huge := appendDraftLink(strings.Repeat("a", draftMessageMaxRunes*2), link, "View full draft")
	if r := []rune(huge); len(r) > draftMessageMaxRunes {
		t.Errorf("appended message over cap: %d runes", len(r))
	}
	if linkLine := "\n<" + link + "|View full draft>"; !strings.HasSuffix(huge, linkLine) {
		t.Errorf("over-budget append lost the link line: %q", huge)
	} else if !strings.Contains(huge, "\u2026"+linkLine) {
		t.Errorf("over-budget body not truncated with the ellipsis: %q", huge)
	}
	// Issue #829: a link line alone that exceeds the cap (only reachable via
	// an absurd PublicURL) must not panic — the link is skipped and the body
	// returns unchanged, staying inside draftMessageMaxRunes.
	hugeLink := "https://hub.example/#s/" + strings.Repeat("x", draftMessageMaxRunes+2)
	body := renderDraftMessage(1, 1, slackifierDraftFact{title: "t"}, "")
	skipped := appendDraftLink(body, hugeLink, "View full draft")
	if skipped != body {
		t.Errorf("over-budget link line mutated the text: %q", skipped)
	}
	if r := []rune(skipped); len(r) > draftMessageMaxRunes {
		t.Errorf("over-budget link render over cap: %d runes", len(r))
	}
}

// TestRenderDraftMessageUnit pins the pure render: label, exact title
// (escaped), verbatim Depends-on sub-bullets, sanitized gloss, and the
// escape-then-cap bound.
func TestRenderDraftMessageUnit(t *testing.T) {
	fact := slackifierDraftFact{
		title: "Fix <@U1> & the **widget**",
		deps:  []string{"Depends on: Draft issue 1", "Blocked by: the CI bump"},
	}
	got := renderDraftMessage(2, 3, fact, "hello <https://evil.example|click> there")
	if !strings.HasPrefix(got, "*Draft 2/3*\n") {
		t.Errorf("missing the Draft i/N label: %q", got)
	}
	for _, want := range []string{
		"Fix &lt;@U1&gt; &amp; the *widget*",
		"\u2002\u2022 Depends on: Draft issue 1",
		"\u2002\u2022 Blocked by: the CI bump",
		"hello &lt;https://evil.example|click&gt; there",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("render missing %q: %q", want, got)
		}
	}
	if bare := renderDraftMessage(1, 1, fact, ""); strings.Count(bare, "\n") != 3 {
		t.Errorf("title-only render line count changed: %q", bare)
	}
	if huge := renderDraftMessage(1, 1, slackifierDraftFact{title: strings.Repeat("a&", 2000)}, ""); len([]rune(huge)) > draftMessageMaxRunes {
		t.Errorf("draft message over cap: %d runes", len([]rune(huge)))
	}
}

// TestParseDraftGlossLinesUnit pins the gloss parser: only in-range
// per-index lines survive; continuation lines append up to the line budget.
func TestParseDraftGlossLinesUnit(t *testing.T) {
	out := parseDraftGlossLines("1: alpha\ncontinues here\ndropped (over budget)\n2) beta\n99: gamma\ngarbage\n3. ", 3)
	if len(out) != 2 || out[1] != "alpha\ncontinues here" || out[2] != "beta" {
		t.Fatalf("gloss parse = %+v, want {1:alpha+continuation, 2:beta}", out)
	}
	if parseDraftGlossLines("nothing indexed", 2) != nil || parseDraftGlossLines("", 2) != nil {
		t.Error("malformed/empty gloss must fail open to nil")
	}
}

// TestDraftGlossPromptsForbidTitleEcho (issue #672): the gloss renders under
// the draft's own "*Draft i/N*" message, so both prompts instruct the model
// to summarize what the draft adds beyond its title and never restate the
// title (or dependency lines) verbatim.
func TestDraftGlossPromptsForbidTitleEcho(t *testing.T) {
	for name, prompt := range map[string]string{
		"system": draftGlossSystemPrompt,
		"user":   draftGlossUserPromptPrefix,
	} {
		if !strings.Contains(strings.ToLower(prompt), "beyond") {
			t.Errorf("%s prompt missing the beyond-the-title instruction: %q", name, prompt)
		}
		if !strings.Contains(strings.ToLower(prompt), "never restate") {
			t.Errorf("%s prompt missing the never-restate-the-title instruction: %q", name, prompt)
		}
	}
}
