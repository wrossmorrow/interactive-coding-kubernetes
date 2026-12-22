// Task-backed draft fan-out (issue #699): when the planner session has
// hub-owned TaskStore tasks (issues #696/#698), the planner_turn_end
// fan-out renders one "*Draft i/N*" message per task from the durable
// Task rows instead of parsing the transcript's HTML draft blocks — the
// task's own title and external_depends_on are the deterministic facts, so
// a re-draft never desynchronizes the messages from what the submit
// pipeline would create. Each posted draft message records its
// (channel, ts) twice: in the shared ThreadStore under the seam key
// "<sessionID>#task:<taskID>" (pkg/hub/draftseam, for the reaction
// handler) and as a TaskStore notification receipt via
// RecordNotification (for LookupByNotification resolution). A later
// re-render of the same task chat.update's the existing message in place
// (resolved through the receipt) instead of posting a duplicate; the
// transcript-parsing fan-out (plannerDraftFanOut + postDraftMessages)
// remains the fallback for sessions with zero tasks.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// taskNotifyProvider is the provider tag task notifications are recorded
// under (TaskStore.RecordNotification): "slack", shared with the reaction
// handler's LookupByNotification resolution (issue #699).
const taskNotifyProvider = "slack"

// TaskDraftSource is the notifier's view of the hub's TaskStore (issue
// #699): the task listing behind the deterministic draft fan-out plus the
// notification receipts that resolve a reacted/updated draft message back
// to its task. *state.MemoryTaskStore and *state.PostgresTaskStore satisfy
// it directly (state.TaskStore is a superset).
type TaskDraftSource interface {
	// ListTasks returns copies of every task for plannerSessionID,
	// ordered created_at ASC — the hub's deterministic task ordering.
	ListTasks(ctx context.Context, plannerSessionID string) ([]state.Task, error)
	// RecordNotification stores the receipt of an outbound notification
	// for taskID (an unknown taskID is an error).
	RecordNotification(ctx context.Context, taskID, provider, targetID, messageID string) error
	// LookupByNotification resolves an inbound notification back to its
	// task, or returns an error (state.ErrTaskNotFound) when no receipt
	// matches.
	LookupByNotification(ctx context.Context, provider, targetID, messageID string) (*state.Task, error)
}

// taskList fetches a session's tasks for the fan-out; it returns nil on
// any failure (the transcript fallback then applies, same as a zero-task
// session — the fan-out must never lose the planner turn over a store
// hiccup).
func (n *Notifier) taskList(ctx context.Context, sessionID string) []state.Task {
	if n.tasks == nil || sessionID == "" {
		return nil
	}
	tasks, err := n.tasks.ListTasks(ctx, sessionID)
	if err != nil {
		log.Printf("notify: list session %s tasks (%v); falling back to transcript draft parsing", sessionID, err)
		return nil
	}
	return tasks
}

// postTaskDraftMessages posts one compact message per task as thread
// replies into key's Slack thread (issue #699), mirroring
// postDraftMessages' shape: the same "*Draft i/N*" render (renderDraftMessage
// over a fact built from the task's own title + external_depends_on), the
// same maxDraftMessages cap with a folded overflow note, and one total
// bounded deadline. Unlike the transcript path there is no LLM gloss (the
// task rows carry no body text to summarize here) and no title fingerprint
// in the seam key: the task id is durable.
//
// Re-render discipline: when the seam key "<sessionID>#task:<taskID>"
// already maps to a message whose notification receipt resolves back to
// THIS task, the render is chat.update'd onto the existing message in place
// — a re-drafted planner turn updates the chain instead of stacking
// duplicates. A stale receipt (message gone: errStaleThread) or a receipt
// pointing at a different task falls through to a fresh post, whose new ts
// replaces both mappings.
func (n *Notifier) postTaskDraftMessages(ctx context.Context, key, sessionID string, tasks []state.Task) {
	// One total deadline for the whole fan-out, like the transcript path
	// (issue #647 review): a Slack brownout must not hold the notifier
	// goroutine for the full retry budget of every draft message.
	ctx, cancel := context.WithTimeout(ctx, maxDraftFanOutDuration)
	defer cancel()
	var threadChannel, threadTS string
	if key != "" {
		ch, ts, _, ok, err := n.threads.Lookup(ctx, key)
		switch {
		case err != nil:
			n.logThreadErr("thread lookup", err)
		case ok && ts != "":
			threadChannel, threadTS = ch, ts
		}
	}
	for i, task := range tasks {
		if i >= maxDraftMessages {
			break
		}
		fact := slackifierDraftFact{ordinal: i, title: task.Title, deps: task.ExternalDependsOn}
		text := renderDraftMessage(i+1, len(tasks), fact, "")
		// Issue #816: deep-link the compact message to the hub session view
		// with THIS task's draft selected ("#s/<sessionID>?draft=<taskID>",
		// the form the sessions-view draft panel resolves). The link rides
		// inside the draftMessageMaxRunes budget (appendDraftLink) and is
		// empty without a PublicURL or on an invalid id — then the render is
		// byte-for-byte the pre-#816 compact shape. It survives re-renders
		// for free: taskDraftUpdate re-renders from the same task facts.
		text = appendDraftLink(text, n.sessionDraftLink(sessionID, task.ID), "View full draft")
		n.deliverTaskDraft(ctx, sessionID, task, text, threadChannel, threadTS)
	}
	if len(tasks) > maxDraftMessages {
		// Overflow note links to the plain session view (issue #816).
		note := appendDraftLink(
			fmt.Sprintf("\u2026and %d more drafts \u2014 full chain lives in the session transcript", len(tasks)-maxDraftMessages),
			n.sessionLink(sessionID), "View all drafts")
		n.deliverTaskDraft(ctx, sessionID, state.Task{}, note, threadChannel, threadTS)
	}
}

// deliverTaskDraft lands one task draft message: update-in-place when the
// seam key resolves to a live message owned by this task, otherwise a fresh
// post (bounded retries) that records the seam key and the task
// notification receipt. seamKey "" (the overflow note) always posts.
func (n *Notifier) deliverTaskDraft(ctx context.Context, sessionID string, task state.Task, text, threadChannel, threadTS string) {
	seamKey := ""
	if sessionID != "" && task.ID != "" {
		seamKey = draftseam.TaskKey(sessionID, task.ID)
	}
	if seamKey != "" && n.taskDraftUpdatable(ctx, seamKey, task) {
		ch, ts, _, _, _ := n.threads.Lookup(ctx, seamKey) // guaranteed present by the check above
		if uerr := n.taskDraftUpdate(ctx, ch, ts, text); uerr == nil {
			return
		} else if !errors.Is(uerr, errStaleThread) {
			// Persistent chat.update failure on a message the receipt says is
			// ours: post fresh rather than silently dropping the re-render
			// (the fresh post replaces both mappings below).
			log.Printf("notify: chat.update for task %s draft failed (%v); posting a fresh message", task.ID, uerr)
		}
	}
	n.postTaskDraft(ctx, text, seamKey, task, threadChannel, threadTS)
}

// taskDraftUpdatable reports whether the seam key maps to a live message
// whose notification receipt resolves back to THIS task (issue #699's
// update-in-place precondition): the ThreadStore entry exists, and the
// task_notifications receipt for that (channel, ts) names the same task.
// Any miss (no entry, no receipt, receipt of another task, store error)
// reports false and the caller posts fresh.
func (n *Notifier) taskDraftUpdatable(ctx context.Context, seamKey string, task state.Task) bool {
	if n.tasks == nil {
		return false
	}
	ch, ts, _, ok, err := n.threads.Lookup(ctx, seamKey)
	if err != nil || !ok || ts == "" || ch == "" {
		return false
	}
	resolved, lerr := n.tasks.LookupByNotification(ctx, taskNotifyProvider, ch, ts)
	if lerr != nil {
		n.logThreadErr("task notification lookup", lerr)
		return false
	}
	return resolved != nil && resolved.ID == task.ID
}

// taskDraftUpdate re-renders an existing task draft message in place via
// chat.update (the same bounded Web API transport as the /plan root summary
// update, issue #574): one bounded attempt chain like post, a stale rejection
// (message deleted / too old) maps to errStaleThread for the caller to fall
// through to a fresh post.
func (n *Notifier) taskDraftUpdate(ctx context.Context, channel, ts, text string) error {
	payload := map[string]any{
		"channel":      channel,
		"ts":           ts,
		"text":         text,
		"unfurl_links": false,
		"unfurl_media": false,
		"blocks": []map[string]any{
			{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": text}},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal task draft update: %w", err)
	}
	var lastErr error
	for attempt := 1; attempt <= maxDeliverAttempts; attempt++ {
		if attempt > 1 {
			backoff := n.retryDelay * time.Duration(1<<(attempt-2))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}
		lastErr = n.chatUpdate(ctx, body)
		if lastErr == nil {
			return nil
		}
		if errors.Is(lastErr, errStaleThread) {
			return lastErr
		}
	}
	return lastErr
}

// postTaskDraft posts one fresh task draft message through the bounded post
// retry path (mirroring postDraftMessages' post closure), then records the
// seam key and — when a ts came back — the task notification receipt so the
// reaction handler and the next re-render can resolve this message back to
// its task.
func (n *Notifier) postTaskDraft(ctx context.Context, text, seamKey string, task state.Task, threadChannel, threadTS string) {
	payload := map[string]any{
		"text":         text,
		"unfurl_links": false,
		"unfurl_media": false,
		"blocks": []map[string]any{
			{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": text}},
		},
	}
	if n.botToken != "" {
		payload["channel"] = n.channel
	}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("notify: marshal task draft message: %v", err)
		return
	}
	var lastErr error
	for attempt := 1; attempt <= maxDeliverAttempts; attempt++ {
		if attempt > 1 {
			backoff := n.retryDelay * time.Duration(1<<(attempt-2))
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
		}
		res, err := n.post(ctx, body)
		lastErr = err
		if err == nil {
			if seamKey != "" && res.TS != "" {
				ch := firstNonEmpty(res.Channel, threadChannel)
				if perr := n.threads.Put(ctx, seamKey, ch, res.TS, ""); perr != nil {
					n.logThreadErr("thread record", perr)
				}
				if n.tasks != nil && task.ID != "" {
					// Task notification receipt (issue #699): this is the
					// record the reaction handler resolves through. A
					// duplicate receipt (same provider/target/message) is an
					// error and a lost write is logged, never fatal — the
					// reaction path degrades to the seam-key fallback.
					if rerr := n.tasks.RecordNotification(ctx, task.ID, taskNotifyProvider, ch, res.TS); rerr != nil {
						log.Printf("notify: record task %s slack notification (%s %s): %v", task.ID, ch, res.TS, rerr)
					}
				}
			}
			return
		}
		if errors.Is(err, errStaleThread) && threadTS != "" {
			// The stored root is unusable: drop thread_ts and let the
			// remaining attempts post top-level (mirrors deliver).
			log.Printf("notify: slack rejected stored thread_ts for a task draft message; posting it unthreaded")
			threadTS = ""
			delete(payload, "thread_ts")
			body, err = json.Marshal(payload)
			if err != nil {
				log.Printf("notify: marshal task draft message: %v", err)
				return
			}
		}
	}
	log.Printf("notify: dropping task draft message after %d attempts: %v", maxDeliverAttempts, lastErr)
}
