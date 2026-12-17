package pirpc

import (
	"strings"
	"testing"
)

func TestSlimEventDropsSnapshotsKeepsToolBlock(t *testing.T) {
	ev := Event{
		"type":    "message_update",
		"message": map[string]any{"role": "assistant"},
		"assistantMessageEvent": map[string]any{
			"type":         "toolcall_start",
			"contentIndex": float64(1),
			"partial": map[string]any{"content": []any{
				map[string]any{"type": "text", "text": "hi"},
				map[string]any{"type": "toolCall", "id": "call_1", "name": "bash"},
			}},
		},
	}
	out := SlimEvent(ev)
	if _, ok := out["message"]; ok {
		t.Fatal("message snapshot not dropped")
	}
	ame := out["assistantMessageEvent"].(map[string]any)
	if _, ok := ame["partial"]; ok {
		t.Fatal("partial snapshot not dropped")
	}
	block, ok := ame["block"].(map[string]any)
	if !ok || block["id"] != "call_1" {
		t.Fatalf("tool block not kept: %v", ame["block"])
	}

	other := Event{"type": "tool_execution_update", "partialResult": map[string]any{}}
	if _, ok := SlimEvent(other)["partialResult"]; !ok {
		t.Fatal("non message_update events must pass through untouched")
	}
}

func TestRememberReplaysOpenDialogsAndStatus(t *testing.T) {
	c := NewClient("", nil, nil, "")
	c.broadcast(Event{"type": "extension_ui_request", "id": "s", "method": "setStatus", "statusKey": "k", "statusText": "v"})
	c.broadcast(Event{"type": "extension_ui_request", "id": "d1", "method": "confirm", "title": "ok?"})
	c.broadcast(Event{"type": "extension_ui_request", "id": "d2", "method": "select", "options": []any{"a"}})
	c.forgetDialog("d1")

	ch, unsub := c.Subscribe()
	defer unsub()
	var got []string
	for len(ch) > 0 {
		ev := <-ch
		got = append(got, ev["id"].(string))
	}
	if strings.Join(got, ",") != "s,d2" {
		t.Fatalf("replay = %v, want [s d2]", got)
	}

	c.broadcast(Event{"type": "extension_ui_request", "id": "s2", "method": "setStatus", "statusKey": "k"})
	ch2, unsub2 := c.Subscribe()
	defer unsub2()
	if n := len(ch2); n != 1 {
		t.Fatalf("after clearing status, replay has %d events, want 1", n)
	}
}

func TestRememberReplaysQueueUpdate(t *testing.T) {
	c := NewClient("", nil, nil, "")
	c.broadcast(Event{"type": "queue_update", "steering": []any{"steer"}, "followUp": []any{"next"}})
	ch, unsub := c.Subscribe()
	defer unsub()
	ev := <-ch
	if ev["type"] != "queue_update" {
		t.Fatalf("replayed event = %v, want queue_update", ev)
	}
}

func TestHandleExitClosesSubscribersWithoutClosingSession(t *testing.T) {
	c := NewClient("", nil, nil, "")
	ch, unsub := c.Subscribe()
	defer unsub()
	c.handleExit(nil)
	if _, ok := <-ch; ok {
		t.Fatal("expected subscriber channel to be closed on handleExit")
	}
	if !c.IsDead() {
		t.Fatal("expected client to be marked dead")
	}
}

// TestAgentEndHook table-driven coverage (issue #554): the hook fires only on
// agent_end (not agent_start/agent_settled), carries the last assistant text
// extracted from the event's messages, and tolerates events without assistant
// text.
func TestAgentEndHook(t *testing.T) {
	assistantMsg := func(text string) map[string]any {
		return map[string]any{
			"role":    "assistant",
			"content": []any{map[string]any{"type": "text", "text": text}},
		}
	}
	cases := []struct {
		name string
		ev   Event
		want bool // hook fired
		text string
	}{
		{"agent_start does not fire", Event{"type": "agent_start"}, false, ""},
		{"agent_settled does not fire", Event{"type": "agent_settled"}, false, ""},
		{"agent_end without messages fires empty", Event{"type": "agent_end", "messages": []any{}}, true, ""},
		{"agent_end without messages key fires empty", Event{"type": "agent_end"}, true, ""},
		{
			"agent_end extracts last assistant text",
			Event{"type": "agent_end", "messages": []any{
				map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hi"}}},
				assistantMsg("first"),
				assistantMsg("final answer"),
			}},
			true, "final answer",
		},
		{
			"agent_end skips assistant messages without text",
			Event{"type": "agent_end", "messages": []any{
				assistantMsg("earlier"),
				map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "toolCall", "name": "bash"}}},
			}},
			true, "earlier",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewClient("", nil, nil, "")
			var fired bool
			var got string
			c.SetAgentEndHook(func(lastText string) {
				fired = true
				got = lastText
			})
			c.trackStreaming(tc.ev)
			if fired != tc.want {
				t.Fatalf("hook fired = %v, want %v", fired, tc.want)
			}
			if got != tc.text {
				t.Fatalf("hook text = %q, want %q", got, tc.text)
			}
		})
	}

	// No hook registered: agent_end must be a safe no-op.
	c := NewClient("", nil, nil, "")
	c.trackStreaming(Event{"type": "agent_end"})

	// trackStreaming also flips the streaming state on agent_end.
	c2 := NewClient("", nil, nil, "")
	c2.trackStreaming(Event{"type": "agent_start"})
	if !c2.IsStreaming() {
		t.Fatal("agent_start must set streaming")
	}
	c2.trackStreaming(Event{"type": "agent_end"})
	if c2.IsStreaming() {
		t.Fatal("agent_end must clear streaming")
	}
}
