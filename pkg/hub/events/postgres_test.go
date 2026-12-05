package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// --- Zero-infra unit tests (CI-enforced; no database required) ---

func TestPartitionSpecsYearBoundary(t *testing.T) {
	// December must roll the "next month" partition over the year boundary.
	specs := partitionSpecs(time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC))
	if len(specs) != 2 {
		t.Fatalf("partitionSpecs returned %d specs, want 2", len(specs))
	}
	want := []partitionSpec{
		{name: "hub_events_2026_12", from: "2026-12-01", to: "2027-01-01"},
		{name: "hub_events_2027_01", from: "2027-01-01", to: "2027-02-01"},
	}
	for i, w := range want {
		if specs[i] != w {
			t.Errorf("specs[%d] = %+v, want %+v", i, specs[i], w)
		}
	}
	// January rolls into February of the same year.
	specs = partitionSpecs(time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC))
	if specs[0].name != "hub_events_2027_01" || specs[1].name != "hub_events_2027_02" {
		t.Errorf("January specs = %q/%q, want hub_events_2027_01/hub_events_2027_02", specs[0].name, specs[1].name)
	}
}

func TestPartitionSpecsUseUTCMonth(t *testing.T) {
	// 2027-01-01 00:30 at UTC+05:00 is still 2026-12-31 19:30 UTC. created_at
	// is stamped by the DB server's now() (UTC), so the partition must cover
	// the UTC month, not the container's local wall-clock.
	tz := time.FixedZone("UTC+5", 5*60*60)
	specs := partitionSpecs(time.Date(2027, time.January, 1, 0, 30, 0, 0, tz))
	if specs[0].name != "hub_events_2026_12" || specs[1].name != "hub_events_2027_01" {
		t.Errorf("specs = %q/%q, want hub_events_2026_12/hub_events_2027_01 (UTC month)", specs[0].name, specs[1].name)
	}
	// Symmetrically: 2026-12-31 23:00 at UTC-08:00 is 2027-01-01 07:00 UTC.
	neg := time.FixedZone("UTC-8", -8*60*60)
	specs = partitionSpecs(time.Date(2026, time.December, 31, 23, 0, 0, 0, neg))
	if specs[0].name != "hub_events_2027_01" || specs[1].name != "hub_events_2027_02" {
		t.Errorf("specs = %q/%q, want hub_events_2027_01/hub_events_2027_02 (UTC month)", specs[0].name, specs[1].name)
	}
}

func TestPartitionDDL(t *testing.T) {
	ddl := partitionDDL(partitionSpec{name: "hub_events_2026_12", from: "2026-12-01", to: "2027-01-01"})
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS hub_events_2026_12",
		"PARTITION OF hub_events",
		"FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("partitionDDL missing %q: %s", want, ddl)
		}
	}
}

func TestParseCursorRoundTrip(t *testing.T) {
	for _, id := range []int64{0, 1, 42, 999999999999} {
		c := formatCursor(uint64(id))
		got, err := parseCursor(c)
		if err != nil || got != id {
			t.Errorf("parseCursor(formatCursor(%d)) = %d, %v, want %d, nil", id, got, err, id)
		}
		// The MemoryEventLog zero-padded form must parse identically.
		got, err = parseCursor(fmt.Sprintf("%0*d", cursorWidth, id))
		if err != nil || got != id {
			t.Errorf("parseCursor(padded %d) = %d, %v, want %d, nil", id, got, err, id)
		}
	}
	for _, bad := range []string{"abc", "-1", "12x", strings.Repeat("9", 25)} {
		if _, err := parseCursor(bad); !errors.Is(err, ErrBadCursor) {
			t.Errorf("parseCursor(%q) err = %v, want ErrBadCursor", bad, err)
		}
	}
}

func TestSubscribeRejectsBadCursor(t *testing.T) {
	// Zero-value log: Subscribe must reject an unparseable cursor before it
	// ever touches the pool.
	l := &PostgresEventLog{}
	if _, err := l.Subscribe(context.Background(), "not-a-cursor"); !errors.Is(err, ErrBadCursor) {
		t.Fatalf("Subscribe(bad cursor) err = %v, want ErrBadCursor", err)
	}
}

func TestNewPostgresEventLogRejectsBadDSN(t *testing.T) {
	ctx := context.Background()
	if l, err := NewPostgresEventLog(ctx, ""); err == nil {
		l.Close() //nolint:errcheck // test cleanup
		t.Error("expected error for empty DSN")
	}
	// Invalid sslmode fails config parsing without ever dialing.
	if l, err := NewPostgresEventLog(ctx, "sslmode=bogus host=127.0.0.1 port=1"); err == nil {
		l.Close() //nolint:errcheck // test cleanup
		t.Error("expected error for invalid sslmode DSN")
	}
}

func TestSubscriberOfferDedup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &subscriber{ctx: ctx, ch: make(chan Event, 8)}
	mk := func(id int64) Event { return Event{ID: formatCursor(uint64(id))} }
	// Out-of-order and duplicate offers: only strictly-advancing ids are
	// delivered, in the order they were first accepted.
	s.offer(3, mk(3))
	s.offer(2, mk(2)) // stale: dropped
	s.offer(3, mk(3)) // duplicate (NOTIFY + poll overlap): dropped
	s.offer(1, mk(1)) // stale: dropped
	s.offer(4, mk(4))
	if s.cursor() != 4 {
		t.Fatalf("lastSeen = %d, want 4", s.cursor())
	}
	var got []int64
	for len(s.ch) > 0 {
		ev := <-s.ch
		id, err := parseCursor(ev.ID)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("delivered = %v, want [3 4]", got)
	}
}

// TestSubscriberOfferConcurrentOrdering hammers offer from many goroutines
// (simulating the concurrent NOTIFY-fetch and fallback-poll fetch paths) and
// proves deliveries reach the channel strictly in id order: dedup and send
// happen under one lock, so an older row can never be sent after a newer one.
func TestSubscriberOfferConcurrentOrdering(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const n = 256
	s := &subscriber{ctx: ctx, ch: make(chan Event, 4)}
	var wg sync.WaitGroup
	for i := int64(1); i <= n; i++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			s.offer(id, Event{ID: formatCursor(uint64(id))})
		}(i)
	}
	go func() { wg.Wait(); close(s.ch) }()
	var last int64
	for ev := range s.ch {
		id, err := parseCursor(ev.ID)
		if err != nil {
			t.Fatal(err)
		}
		if id <= last {
			t.Fatalf("out-of-order delivery: id %d after %d", id, last)
		}
		last = id
	}
	if last != n {
		t.Fatalf("last delivered id = %d, want %d", last, n)
	}
}

// TestInitialFetchEmptyCursorIsLiveOnly pins the EventLog contract: a
// Subscribe without a cursor must not replay the backlog — no query may be
// issued at all — while a cursor-bearing Subscribe drains it in batches.
func TestInitialFetchEmptyCursorIsLiveOnly(t *testing.T) {
	ctx := context.Background()
	q := &fakeQuerier{}
	s := &subscriber{ctx: ctx, ch: make(chan Event, 8)}
	s.initialFetch(ctx, q, "")
	if len(q.sqls) != 0 {
		t.Fatalf("live-only Subscribe issued %d queries: %v", len(q.sqls), q.sqls)
	}
	if s.cursor() != 0 {
		t.Fatalf("lastSeen = %d, want 0", s.cursor())
	}
}

func TestInitialFetchReplaysBacklogInBatches(t *testing.T) {
	ctx := context.Background()
	// First batch exactly hits fetchBatchLimit (keep draining), second is
	// short (done).
	full := make([][]any, 0, fetchBatchLimit)
	for i := int64(1); i <= fetchBatchLimit; i++ {
		full = append(full, eventRow(i, "session_updated", nil, ""))
	}
	q := &fakeQuerier{batches: []*fakeRows{
		{rows: full},
		{rows: [][]any{eventRow(fetchBatchLimit+1, "session_updated", nil, "")}},
	}}
	s := &subscriber{ctx: ctx, ch: make(chan Event, 4*fetchBatchLimit)}
	s.initialFetch(ctx, q, formatCursor(0))
	if len(q.sqls) != 2 {
		t.Fatalf("replay issued %d queries, want 2 (full batch then short batch)", len(q.sqls))
	}
	if s.cursor() != fetchBatchLimit+1 {
		t.Fatalf("lastSeen = %d, want %d", s.cursor(), fetchBatchLimit+1)
	}
	// The backlog is bounded by the query, not the loop: a third (empty)
	// batch would only run if a full one came back.
	if n := s.fetch(ctx, q, 0); n != 0 {
		t.Fatalf("drained fetch read %d rows, want 0", n)
	}
}

// fakeRows is an in-memory pgx.Rows for the fetch/List scan paths (same
// zero-infra fake pattern as pkg/hub/state's fakeTx/fakeRow). Row values are
// the six hub_events columns: id int64, created_at time.Time, type string,
// repo *string (nil = NULL), session_id *string, payload []byte.
type fakeRows struct {
	rows [][]any
	idx  int
	scan bool // when false, Scan returns an error
}

func (f *fakeRows) Next() bool {
	if f.idx >= len(f.rows) {
		return false
	}
	f.idx++
	return true
}
func (f *fakeRows) Close()                        {}
func (f *fakeRows) Err() error                    { return nil }
func (f *fakeRows) CommandTag() pgconn.CommandTag { return pgconn.NewCommandTag("SELECT 1") }
func (f *fakeRows) FieldDescriptions() []pgconn.FieldDescription {
	return nil
}
func (f *fakeRows) RawValues() [][]byte { return nil }
func (f *fakeRows) Values() ([]any, error) {
	return f.rows[f.idx-1], nil
}
func (f *fakeRows) Conn() *pgx.Conn { return nil }
func (f *fakeRows) TypeMap() *pgtype.Map {
	return nil
}

func (f *fakeRows) Scan(dest ...any) error {
	if f.scan {
		return errors.New("fake scan error")
	}
	row := f.rows[f.idx-1]
	for j, d := range dest {
		switch dv := d.(type) {
		case *int64:
			*dv = row[j].(int64)
		case *time.Time:
			*dv = row[j].(time.Time)
		case *string:
			if row[j] == nil {
				// pgx scans NULL into *string as the empty string.
				*dv = ""
			} else {
				*dv = row[j].(string)
			}
		case **string:
			// pgx scans NULL into **string as nil.
			if row[j] != nil {
				s := row[j].(string)
				*dv = &s
			}
		case *[]byte:
			if row[j] != nil {
				*dv = row[j].([]byte)
			}
		default:
			return fmt.Errorf("fakeRows: unsupported dest %T", d)
		}
	}
	return nil
}

// fakeQuerier records the queries it receives and replays canned rows.
type fakeQuerier struct {
	sqls    []string
	args    [][]any
	batches []*fakeRows // one entry per Query call
	err     error
}

func (q *fakeQuerier) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	q.sqls = append(q.sqls, sql)
	q.args = append(q.args, args)
	if q.err != nil {
		return nil, q.err
	}
	if len(q.batches) == 0 {
		return &fakeRows{}, nil
	}
	b := q.batches[0]
	q.batches = q.batches[1:]
	return b, nil
}

func eventRow(id int64, typ string, repo any, payload string) []any {
	var pl []byte
	if payload != "" {
		pl = []byte(payload)
	}
	return []any{id, time.Date(2026, time.December, 5, 1, 0, 0, 0, time.UTC), typ, repo, nil, pl}
}

func TestFetchScansAndAdvancesCursor(t *testing.T) {
	ctx := context.Background()
	q := &fakeQuerier{batches: []*fakeRows{
		{rows: [][]any{
			eventRow(3, "session_updated", "repo-a", `{"n":3}`),
			eventRow(4, "board_updated", nil, `{"n":4}`), // NULL repo
		}},
		{rows: [][]any{}}, // drained on the second call
	}}
	s := &subscriber{ctx: ctx, ch: make(chan Event, 8), lastSeen: 2}
	n := s.fetch(ctx, q, 0)
	if n != 2 {
		t.Fatalf("fetch read %d rows, want 2", n)
	}
	if s.cursor() != 4 {
		t.Fatalf("lastSeen = %d, want 4", s.cursor())
	}
	if len(q.sqls) != 1 || !strings.Contains(q.sqls[0], "id > $1") {
		t.Fatalf("query = %q, want the id > $1 replay SQL", q.sqls)
	}
	if len(q.args[0]) != 1 || q.args[0][0].(int64) != 2 {
		t.Fatalf("fetch args = %v, want [2]", q.args[0])
	}
	var got []string
	for len(s.ch) > 0 {
		got = append(got, (<-s.ch).Type)
	}
	if len(got) != 2 || got[0] != "session_updated" || got[1] != "board_updated" {
		t.Fatalf("delivered types = %v, want [session_updated board_updated]", got)
	}
	// A drained batch ends the replay loop (fetchBatchLimit not reached).
	if again := s.fetch(ctx, q, 0); again != 0 {
		t.Fatalf("second fetch read %d rows, want 0", again)
	}
}

func TestFetchUpToUsesNotifyBound(t *testing.T) {
	ctx := context.Background()
	q := &fakeQuerier{batches: []*fakeRows{
		{rows: [][]any{eventRow(7, "session_updated", nil, ``)}},
	}}
	s := &subscriber{ctx: ctx, ch: make(chan Event, 8), lastSeen: 5}
	if n := s.fetch(ctx, q, 7); n != 1 {
		t.Fatalf("fetch read %d rows, want 1", n)
	}
	if !strings.Contains(q.sqls[0], "id > $1 AND id <= $2") {
		t.Fatalf("notify fetch SQL = %q, want the id > $1 AND id <= $2 bound", q.sqls[0])
	}
	if len(q.args[0]) != 2 || q.args[0][0].(int64) != 5 || q.args[0][1].(int64) != 7 {
		t.Fatalf("notify fetch args = %v, want [5 7]", q.args[0])
	}
}

func TestListBuildsFilteredQuery(t *testing.T) {
	ctx := context.Background()
	l := &PostgresEventLog{}
	q := &fakeQuerier{batches: []*fakeRows{
		{rows: [][]any{eventRow(9, "session_updated", "repo-a", `{}`)}},
	}}
	out, err := l.list(ctx, q, EventFilter{Type: "session_updated", Repo: "repo-a", SessionID: "s1", After: formatCursor(8), Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].ID != formatCursor(9) {
		t.Fatalf("list = %+v, want one event with cursor %s", out, formatCursor(9))
	}
	sql := q.sqls[0]
	for _, want := range []string{"type = $1", "repo = $2", "session_id = $3", "id > $4", "ORDER BY id ASC", "LIMIT $5"} {
		if !strings.Contains(sql, want) {
			t.Errorf("list SQL missing %q: %s", want, sql)
		}
	}
	args := q.args[0]
	if len(args) != 5 {
		t.Fatalf("list args = %v, want 5 params", args)
	}
	if args[3].(int64) != 8 || args[4].(int) != 50 {
		t.Fatalf("list args = %v, want after=8 limit=50", args)
	}
}

func TestListRejectsBadAfterCursor(t *testing.T) {
	l := &PostgresEventLog{}
	if _, err := l.list(context.Background(), &fakeQuerier{}, EventFilter{After: "junk"}); !errors.Is(err, ErrBadCursor) {
		t.Fatalf("list(bad after) err = %v, want ErrBadCursor", err)
	}
}

// --- Integration tests (gated on TEST_DATABASE_URL; skipped by just check) ---
//
// NOTE: CI does not set TEST_DATABASE_URL, so these never run there — the
// skip convention matches pkg/hub/state/postgres_test.go. Run locally with
// `TEST_DATABASE_URL=postgres://... go test -race -v -run TestPostgresEventLog ./pkg/hub/events/`.

// newTestEventLog returns a PostgresEventLog against TEST_DATABASE_URL. The
// events package does not own migrations (the hub applies 004_hub_events.sql
// via state.NewPostgresStateStore before constructing the event log), so the
// test does the same — which also proves the migration applies cleanly.
func newTestEventLog(t *testing.T) *PostgresEventLog {
	t.Helper()
	url := testDatabaseURL(t)
	ctx := context.Background()
	st, err := state.NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("apply migrations via state store: %v", err)
	}
	st.Close() //nolint:errcheck // migrations applied
	l, err := NewPostgresEventLog(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Drop this run's rows (repo prefix itest-); partitions persist.
		if _, err := l.pool.Exec(ctx, `DELETE FROM hub_events WHERE repo LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup hub_events: %v", err)
		}
		l.Close() //nolint:errcheck // test cleanup
	})
	return l
}

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres integration test")
	}
	return url
}

// itestEvent is a canonical test event: the itest- repo prefix keeps
// per-test cleanup scoped.
func itestEvent(n int) Event {
	return Event{
		Type:    "itest_event",
		Repo:    fmt.Sprintf("itest-%d", n),
		Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, n)),
	}
}

// recvEvent waits up to d for the next event on ch, failing the test on
// timeout.
func recvEvent(t *testing.T, ch <-chan Event, d time.Duration) Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("event channel closed unexpectedly")
		}
		return ev
	case <-time.After(d):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}

// TestPostgresEventLogCrossInstanceFanOut proves the multi-replica property:
// two PostgresEventLog instances against the same database — the stand-ins
// for hub replicas A and B — and an event published on A reaches a subscriber
// on B (NOTIFY is instant; the fallback poll bounds the worst case ~2s).
func TestPostgresEventLogCrossInstanceFanOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := newTestEventLog(t)
	b := newTestEventLog(t)

	chA, err := a.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	chB, err := b.Subscribe(ctx, "")
	if err != nil {
		t.Fatal(err)
	}

	cursor, err := a.Publish(ctx, itestEvent(1))
	if err != nil {
		t.Fatal(err)
	}
	wantID, _ := parseCursor(cursor)

	for name, ch := range map[string]<-chan Event{"instance A": chA, "instance B": chB} {
		ev := recvEvent(t, ch, 5*time.Second)
		if ev.ID != cursor {
			t.Errorf("%s received cursor %q, want %q", name, ev.ID, cursor)
		}
		id, _ := parseCursor(ev.ID)
		if id != wantID {
			t.Errorf("%s received id %d, want %d", name, id, wantID)
		}
		if ev.Type != "itest_event" || ev.Repo != "itest-1" {
			t.Errorf("%s received %+v, want itest_event/itest-1", name, ev)
		}
		if string(ev.Payload) != `{"n":1}` {
			t.Errorf("%s payload = %s, want {\"n\":1}", name, ev.Payload)
		}
	}
}

// TestPostgresEventLogReplayAfterCursor proves the SSE Last-Event-ID
// contract: after publishing N events, subscribing at the cursor of event k
// replays exactly events k+1..N in id order, with no duplicates.
func TestPostgresEventLogReplayAfterCursor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	l := newTestEventLog(t)

	const n = 5
	cursors := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		c, err := l.Publish(ctx, itestEvent(i))
		if err != nil {
			t.Fatal(err)
		}
		cursors = append(cursors, c)
	}

	k := 1 // replay strictly after event #2: events 3..5
	ch, err := l.Subscribe(ctx, cursors[k])
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for i := k + 1; i < n; i++ {
		ev := recvEvent(t, ch, 5*time.Second)
		got = append(got, ev.ID)
		if ev.ID != cursors[i] {
			t.Fatalf("replay event %d = %q, want %q", i+1, ev.ID, cursors[i])
		}
	}
	// Nothing beyond the backlog may arrive (the live sources re-read
	// against lastSeen and must dedup away the replayed tail). The fallback
	// poll runs every ~2s; wait one full poll cycle plus margin.
	time.Sleep(3 * time.Second)
	select {
	case ev := <-ch:
		t.Fatalf("unexpected post-replay event %q", ev.ID)
	default:
	}
	if len(got) != n-k-1 {
		t.Fatalf("replayed %d events, want %d", len(got), n-k-1)
	}
}

// TestPostgresEventLogPartitionsExist proves NewPostgresEventLog created the
// current and next month's partitions of hub_events.
func TestPostgresEventLogPartitionsExist(t *testing.T) {
	l := newTestEventLog(t)
	ctx := context.Background()
	rows, err := l.pool.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.relname = 'hub_events'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, p := range partitionSpecs(time.Now()) {
		if !have[p.name] {
			t.Errorf("partition %s missing (have %v)", p.name, have)
		}
	}
}
