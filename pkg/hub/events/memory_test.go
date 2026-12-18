package events

import (
	"context"
	"testing"
	"time"
)

func mustPublish(t *testing.T, l *MemoryEventLog) string {
	t.Helper()
	id, err := l.Publish(context.Background(), Event{Type: "t", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func recv(t *testing.T, ch <-chan Event, want string) {
	t.Helper()
	select {
	case ev := <-ch:
		if ev.ID != want {
			t.Fatalf("got event %s, want %s", ev.ID, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for event %s", want)
	}
}

func publish5(t *testing.T, l *MemoryEventLog) []string {
	t.Helper()
	var ids []string
	for i := 0; i < 5; i++ {
		ids = append(ids, mustPublish(t, l))
	}
	return ids
}

func TestMemoryEventLogRingBufferCap(t *testing.T) {
	t.Parallel()
	l := NewMemoryEventLog(3)
	ids := publish5(t, l)
	got, err := l.List(context.Background(), EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].ID != ids[2] || got[2].ID != ids[4] {
		t.Fatalf("List kept %v, want newest 3 %v (oldest evicted)", ids, ids[2:])
	}
}

func TestMemoryEventLogSubscribeReplay(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := NewMemoryEventLog(DefaultCapacity)
	ids := publish5(t, l)
	// Valid cursor: replays events after it, then streams live.
	ch, err := l.Subscribe(ctx, ids[2])
	if err != nil {
		t.Fatal(err)
	}
	recv(t, ch, ids[3])
	recv(t, ch, ids[4])
	live, err := l.Publish(ctx, Event{Type: "live", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, ch, live)
	// Empty cursor: live-only, no replay of buffered events.
	ch2, err := l.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	live2, err := l.Publish(ctx, Event{Type: "live2", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, ch2, live2)
	// Garbage cursor: error, caller decides the fallback.
	if _, err := l.Subscribe(ctx, "not-a-cursor!"); err == nil {
		t.Fatal("Subscribe with garbage cursor succeeded, want error")
	}
}

func TestMemoryEventLogReplayGapLargerThanFixedBuffer(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Replay gap far beyond the old fixed 64-slot subscriber channel: every
	// buffered event after the cursor must arrive, in order, then live.
	const n = 500
	l := NewMemoryEventLog(DefaultCapacity)
	var ids []string
	for i := 0; i < n; i++ {
		ids = append(ids, mustPublish(t, l))
	}
	cursor := ids[n-201] // 200 buffered events after the cursor
	ch, err := l.Subscribe(ctx, cursor)
	if err != nil {
		t.Fatal(err)
	}
	for i := n - 200; i < n; i++ {
		recv(t, ch, ids[i])
	}
	live, err := l.Publish(ctx, Event{Type: "live", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, ch, live)
}

func TestMemoryEventLogEvictedCursorReplaysFromOldest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := NewMemoryEventLog(2)
	ids := publish5(t, l) // ids[0..2] evicted
	ch, err := l.Subscribe(ctx, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	recv(t, ch, ids[3])
	recv(t, ch, ids[4])
}

func TestMemoryEventLogPublishNonBlockingWithSlowSubscriber(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := NewMemoryEventLog(DefaultCapacity)
	if _, err := l.Subscribe(ctx, ""); err != nil { // never drained
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < DefaultCapacity*2; i++ {
			mustPublish(t, l)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Publish blocked on a slow subscriber")
	}
}

func TestMemoryEventLogListFiltering(t *testing.T) {
	t.Parallel()
	l := NewMemoryEventLog(DefaultCapacity)
	id, err := l.Publish(context.Background(), Event{Type: "session_updated", SessionID: "s1", Repo: "r1", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Publish(context.Background(), Event{Type: "board_updated", Payload: []byte(`{}`)}); err != nil { // id +1
		t.Fatal(err)
	}
	if _, err := l.Publish(context.Background(), Event{Type: "session_updated", SessionID: "s2", Repo: "r1", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		f    EventFilter
		want []string
	}{
		{EventFilter{Type: "board_updated"}, []string{"00000000000000000002"}},
		{EventFilter{SessionID: "s1"}, []string{id}},
		{EventFilter{Repo: "r1", Type: "session_updated"}, []string{id, "00000000000000000003"}},
		{EventFilter{After: id}, []string{"00000000000000000002", "00000000000000000003"}},
		{EventFilter{Type: "session_updated", Limit: 1}, []string{id}},
		// Newest flips the Limit window to the tail of the matching set,
		// still ascending (issue #597 review: the root-summary rehydrate
		// reads the newest window without paging the whole history).
		{EventFilter{Type: "session_updated", Limit: 1, Newest: true}, []string{"00000000000000000003"}},
		{EventFilter{Type: "session_updated", Limit: 10, Newest: true}, []string{id, "00000000000000000003"}},
		{EventFilter{Repo: "r1", Newest: true, Limit: 2}, []string{id, "00000000000000000003"}},
		// Newest without a Limit is inert (all matches, ascending).
		{EventFilter{Repo: "r1", Newest: true}, []string{id, "00000000000000000003"}},
	}
	for _, c := range cases {
		got, err := l.List(context.Background(), c.f)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(c.want) {
			t.Fatalf("List(%+v) len = %d, want %d", c.f, len(got), len(c.want))
		}
		for i := range got {
			if got[i].ID != c.want[i] {
				t.Fatalf("List(%+v)[%d].ID = %s, want %s", c.f, i, got[i].ID, c.want[i])
			}
		}
	}
}

func TestMemoryEventLogSubscribeCleanupOnCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	l := NewMemoryEventLog(DefaultCapacity)
	ch, err := l.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := l.Subscribers(); got != 1 {
		t.Fatalf("Subscribers = %d, want 1", got)
	}
	cancel()
	if _, ok := <-ch; ok {
		t.Fatal("channel not closed (or delivered an event) after ctx cancel")
	}
	deadline := time.Now().Add(2 * time.Second)
	for l.Subscribers() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("subscriber not cleaned up after cancel")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
