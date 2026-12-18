package events

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// notifyChannel is the Postgres LISTEN/NOTIFY channel every hub_events write
// signals on; the payload is the new row id (decimal text), so listeners know
// exactly which cursor to fetch up to.
const notifyChannel = "hub_events"

const (
	// subscribeChannelBuffer buffers delivered events; a full channel blocks
	// the delivery goroutine until space frees or ctx is done (Postgres
	// remains the source of truth: a fresh Subscribe picks up from the
	// persisted cursor, so nothing is lost while a subscriber is slow).
	subscribeChannelBuffer = 64
	// fetchBatchLimit bounds each replay/poll query batch.
	fetchBatchLimit = 500
	// fallbackPollInterval is the periodic re-read of hub_events. NOTIFY is
	// instant, but PgBouncer in transaction-pooling mode can silently drop
	// LISTEN state when it rebalances sessions; the poll bounds the worst-case
	// delivery gap at ~2s.
	fallbackPollInterval = 2 * time.Second
	// listenBackoffInitial/Max bound the reconnect backoff for the LISTEN
	// connection.
	listenBackoffInitial = 1 * time.Second
	listenBackoffMax     = 30 * time.Second
	// notifyFanoutBuffer buffers per-subscriber notification ids between
	// the shared LISTEN loop and each subscriber's fetch goroutine. It is
	// intentionally small: a full channel means the subscriber is already
	// behind, and the fallback poll covers the gap (delivery is never lost,
	// only paced by the poll).
	notifyFanoutBuffer = 8
	// partitionTickInterval re-runs ensurePartitions so the next month's
	// partition always exists before it can receive rows.
	partitionTickInterval = 1 * time.Hour
)

// compile-time proof that PostgresEventLog implements EventLog.
var _ EventLog = (*PostgresEventLog)(nil)

// PostgresEventLog is a durable EventLog backed by the partitioned hub_events
// table (migration 004_hub_events.sql, applied by state.runMigrations): every
// Publish is one transaction (INSERT RETURNING id, created_at + NOTIFY on
// commit), and every subscriber receives replay-then-live delivery (when no
// cursor is supplied the stream is anchored to the tail id at Subscribe time,
// so it is live-only in the true sense, matching the EventLog contract) fed by
// LISTEN/NOTIFY plus a fallback poll, deduplicated structurally against a
// monotonically advancing last-seen cursor. Cursors are the row id rendered
// in the same zero-padded format as MemoryEventLog, so a cursor stays opaque,
// lexicographically orderable, and interchangeable across backends.
//
// The caller must have applied the hub_events migration first (main.go
// constructs state.NewPostgresStateStore — which runs runMigrations — before
// NewPostgresEventLog).
type PostgresEventLog struct {
	pool *pgxpool.Pool
	// connString backs the single shared LISTEN connection (see
	// notifyLoop): one dedicated pgx.Connect connection for the whole event
	// log, fanned out in-process to every subscriber, so Postgres
	// connection count does not scale with viewer count.
	connString string
	// subs holds one notification fan-out channel per live subscriber
	// (keyed by pointer); guarded by subsMu.
	subsMu sync.Mutex
	subs   map[*subscriber]chan int64
	// notifyCtx/notifyCancel bound the shared LISTEN loop's lifetime; Close
	// cancels them.
	notifyCtx    context.Context
	notifyCancel context.CancelFunc
	// pruner, when non-nil, archives and drops expired monthly partitions
	// (see WithRetention); nil means retention is disabled.
	pruner   *partitionPruner
	stopOnce sync.Once
	stopPart chan struct{}
}

// NewPostgresEventLog opens its own pgx pool for connString (same parse +
// ping-fail-fast pattern as state.NewPostgresStateStore), creates the current
// and next month's partitions (fail-open: a failure is logged and retried by
// the hourly ticker, never fatal), and starts the partition-creation ticker.
// Options (see WithRetention) are applied before the background loops start;
// with no options the event log runs exactly as before.
func NewPostgresEventLog(ctx context.Context, connString string, opts ...Option) (*PostgresEventLog, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("events: parse postgres config: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("events: connect postgres: %w", err)
	}
	l := &PostgresEventLog{
		pool:       pool,
		connString: connString,
		stopPart:   make(chan struct{}),
		subs:       map[*subscriber]chan int64{},
	}
	for _, opt := range opts {
		opt(l)
	}
	if err := l.ensurePartitions(ctx); err != nil {
		// Fail-open: the hourly ticker retries; inserts only fail if a
		// partition for the current month is genuinely missing.
		log.Printf("events: initial hub_events partition creation failed (will retry hourly): %v", err)
	}
	l.notifyCtx, l.notifyCancel = context.WithCancel(context.Background())
	go l.partitionLoop()
	go l.notifyLoop(l.notifyCtx)
	l.startPruner()
	return l, nil
}

// Close stops the partition and retention-pruner tickers (both listen on
// stopPart), stops the shared LISTEN loop, and closes the pool. Subscriber
// streams end on their own contexts, not here.
func (l *PostgresEventLog) Close() error {
	l.stopOnce.Do(func() {
		close(l.stopPart)
		if l.notifyCancel != nil {
			l.notifyCancel()
		}
	})
	l.pool.Close()
	return nil
}

// publishSQL inserts one event; NOTIFY carries the new row id. NOTIFY is
// delivered only on commit, so listeners can never observe an uncommitted row.
const publishSQL = `INSERT INTO hub_events (type, repo, session_id, payload)
VALUES ($1, $2, $3, $4) RETURNING id, created_at`

// Publish implements EventLog: one transaction inserting the row and issuing
// pg_notify, then returning the row id as the opaque cursor. Empty repo/
// session_id are stored as NULL (the columns are nullable); an empty payload
// is stored as the JSONB default {}.
func (l *PostgresEventLog) Publish(ctx context.Context, ev Event) (string, error) {
	payload := ev.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	var id int64
	var createdAt time.Time
	if err := tx.QueryRow(ctx, publishSQL,
		ev.Type, nullIfEmpty(ev.Repo), nullIfEmpty(ev.SessionID), []byte(payload),
	).Scan(&id, &createdAt); err != nil {
		return "", fmt.Errorf("events: insert hub_event: %w", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, notifyChannel, strconv.FormatInt(id, 10)); err != nil {
		return "", fmt.Errorf("events: notify hub_events: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("events: commit hub_event: %w", err)
	}
	return formatCursor(uint64(id)), nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// parseCursor decodes an opaque cursor into the numeric row id. Cursors that
// MemoryEventLog and PostgresEventLog both produce are zero-padded decimals,
// so ParseInt accepts either width; anything else is ErrBadCursor (the SSE
// handler decides the live-only fallback).
func parseCursor(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %q", ErrBadCursor, s)
	}
	return n, nil
}

// eventColumns is the shared projection for every read of hub_events.
const eventColumns = `id, created_at, type, repo, session_id, payload`

// eventQuerier is the narrow query surface the fetch/List paths need;
// *pgxpool.Pool satisfies it, and unit tests drive the scan/dedup discipline
// against a fake without a live database.
type eventQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// subscriber is one live Subscribe stream: replay-then-live delivery against
// a single dedup gate. Every source (initial replay, NOTIFY-triggered fetch,
// fallback poll) delivers through offer, which only accepts ids strictly
// above the mutex-guarded lastSeen, so an event can never be delivered twice
// regardless of source overlap.
type subscriber struct {
	ctx      context.Context
	ch       chan Event
	mu       sync.Mutex
	lastSeen int64
}

// offer delivers ev if its id advances the cursor. The dedup check and the
// channel send happen under the same lock, so concurrent fetch paths (the
// NOTIFY-triggered fetch and the fallback poll) can never interleave offers:
// an older row that reaches offer after a newer one is dropped, and deliveries
// reach the subscriber strictly in id order (matching MemoryEventLog). A full
// channel blocks the caller until space frees or ctx is done (the channel
// itself is closed by the stream goroutine only after all delivery loops have
// exited, so sends here can never race a close).
func (s *subscriber) offer(id int64, ev Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id <= s.lastSeen {
		return
	}
	s.lastSeen = id
	select {
	case s.ch <- ev:
	case <-s.ctx.Done():
	}
}

func (s *subscriber) cursor() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSeen
}

// scanEventRow reads one hub_events row into an Event (repo/session_id are
// nullable columns).
func scanEventRow(rows pgx.Rows) (Event, int64, error) {
	var (
		id        int64
		ev        Event
		createdAt time.Time
		typ       string
		repo      *string
		sid       *string
		payload   []byte
	)
	if err := rows.Scan(&id, &createdAt, &typ, &repo, &sid, &payload); err != nil {
		return Event{}, 0, err
	}
	ev.ID = formatCursor(uint64(id))
	ev.CreatedAt = createdAt
	ev.Type = typ
	ev.Payload = payload
	if repo != nil {
		ev.Repo = *repo
	}
	if sid != nil {
		ev.SessionID = *sid
	}
	return ev, id, nil
}

// fetch reads every row with id > lastSeen (and, when upTo > 0, id <= upTo)
// in id order, capped at fetchBatchLimit, and offers each one. upTo > 0 is the
// NOTIFY path: only fetch up to the id the notification carried. Returns the
// number of rows read (fetchBatchLimit means "maybe more: keep fetching").
func (s *subscriber) fetch(ctx context.Context, q eventQuerier, upTo int64) int {
	s.mu.Lock()
	after := s.lastSeen
	s.mu.Unlock()
	var (
		rows pgx.Rows
		err  error
	)
	if upTo > 0 {
		rows, err = q.Query(ctx,
			`SELECT `+eventColumns+` FROM hub_events WHERE id > $1 AND id <= $2 ORDER BY id LIMIT `+strconv.Itoa(fetchBatchLimit),
			after, upTo)
	} else {
		rows, err = q.Query(ctx,
			`SELECT `+eventColumns+` FROM hub_events WHERE id > $1 ORDER BY id LIMIT `+strconv.Itoa(fetchBatchLimit),
			after)
	}
	if err != nil {
		log.Printf("events: hub_events fetch (after=%d upTo=%d): %v", after, upTo, err)
		return 0
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		ev, id, err := scanEventRow(rows)
		if err != nil {
			log.Printf("events: hub_events scan (after=%d): %v", after, err)
			return n
		}
		n++
		s.offer(id, ev)
	}
	if err := rows.Err(); err != nil {
		log.Printf("events: hub_events rows error (after=%d): %v", after, err)
	}
	return n
}

// initialFetch performs the startup read of a Subscribe: a full backlog
// replay in batches when an afterCursor was supplied (events published during
// replay are picked up by the first LISTEN/poll fetch; nothing is skipped
// because every source reads against lastSeen), and nothing at all when the
// cursor is empty — live-only, matching the EventLog contract and
// MemoryEventLog. Replaying the backlog for a cursor-less Subscribe would
// stream the entire hub_events history to every fresh SSE connection.
func (s *subscriber) initialFetch(ctx context.Context, q eventQuerier, afterCursor string) {
	if afterCursor == "" {
		return
	}
	for ctx.Err() == nil && s.fetch(ctx, q, 0) == fetchBatchLimit {
	}
}

// Subscribe implements EventLog: when afterCursor is supplied, replay
// everything with id > afterCursor (in batches, bounded by what still exists
// in Postgres — pruned history is not replayed); when it is empty, start
// live-only. Either way, live delivery is fed by the shared LISTEN/NOTIFY
// fan-out plus the fallback poll. The returned channel is closed when ctx is
// done. An unparseable afterCursor returns ErrBadCursor for the caller to
// handle (the SSE handler falls back to live-only).
func (l *PostgresEventLog) Subscribe(ctx context.Context, afterCursor string) (<-chan Event, error) {
	var lastSeen int64
	if afterCursor != "" {
		n, err := parseCursor(afterCursor)
		if err != nil {
			return nil, err
		}
		lastSeen = n
	} else {
		// Live-only: anchor to the current tail id so every live source
		// (fallback poll, NOTIFY-triggered fetch) reads id > tail and can
		// never stream the pre-subscribe hub_events backlog. Fail-open: a
		// failed tail read logs and leaves lastSeen at 0 — the stream still
		// delivers, at worst replaying whatever backlog exists.
		lastSeen = anchorLiveTail(ctx, l.pool)
	}
	ch := make(chan Event, subscribeChannelBuffer)
	s := &subscriber{ctx: ctx, ch: ch, lastSeen: lastSeen}
	notifyCh := make(chan int64, notifyFanoutBuffer)
	l.addSubscriber(s, notifyCh)
	go func() {
		defer close(ch)
		defer l.removeSubscriber(s)
		s.initialFetch(ctx, l.pool, afterCursor)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			serveNotify(ctx, l.pool, s, notifyCh)
		}()
		l.pollLoop(ctx, s)
		wg.Wait()
	}()
	return ch, nil
}

// addSubscriber registers s's notification fan-out channel so the shared
// LISTEN loop dispatches notifications to it (see dispatchNotify).
func (l *PostgresEventLog) addSubscriber(s *subscriber, notifyCh chan int64) {
	l.subsMu.Lock()
	defer l.subsMu.Unlock()
	l.subs[s] = notifyCh
}

// removeSubscriber unregisters s and closes its fan-out channel, so
// dispatchNotify stops targeting it and serveNotify drains and exits.
func (l *PostgresEventLog) removeSubscriber(s *subscriber) {
	l.subsMu.Lock()
	defer l.subsMu.Unlock()
	if ch, ok := l.subs[s]; ok {
		delete(l.subs, s)
		close(ch)
	}
}

// anchorLiveTail reads the current hub_events tail (COALESCE(MAX(id), 0))
// for a cursor-less Subscribe: every live source reads id > lastSeen, so
// anchoring lastSeen here makes the stream genuinely live-only (no backlog
// replay) instead of merely skipping the initial fetch. Fail-open: an error
// is logged and 0 returned, which reproduces the old skip-only behavior
// rather than breaking the stream.
func anchorLiveTail(ctx context.Context, q eventQuerier) int64 {
	rows, err := q.Query(ctx, `SELECT COALESCE(MAX(id), 0) FROM hub_events`)
	if err != nil {
		log.Printf("events: live-only tail anchor query: %v", err)
		return 0
	}
	defer rows.Close()
	if rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			log.Printf("events: live-only tail anchor scan: %v", err)
			return 0
		}
		return id
	}
	if err := rows.Err(); err != nil {
		log.Printf("events: live-only tail anchor rows: %v", err)
	}
	return 0
}

// notifyLoop keeps the single shared connection LISTENing on hub_events for
// the life of the event log (not per subscriber). The connection comes from
// pgx.Connect — outside the shared pool — so LISTEN state never depends on a
// pooled connection being pinned, and the subscriber count never scales
// Postgres connection count: notifications are fanned out in-process via
// dispatchNotify to each subscriber's own fetch goroutine (see serveNotify),
// which reads against that subscriber's lastSeen. Connection loss (or PgBouncer
// silently dropping LISTEN state) reconnects with backoff; resumption is free
// because every fetch reads against lastSeen and the fallback poll bounds the
// worst-case gap.
func (l *PostgresEventLog) notifyLoop(ctx context.Context) {
	backoff := listenBackoffInitial
	for ctx.Err() == nil {
		conn, err := pgx.Connect(ctx, l.connString)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("events: event-log listen connect: %v", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		if _, err := conn.Exec(ctx, `LISTEN `+notifyChannel); err != nil {
			conn.Close(ctx)
			if ctx.Err() != nil {
				return
			}
			log.Printf("events: event-log LISTEN: %v", err)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = listenBackoffInitial
		for ctx.Err() == nil {
			n, err := conn.WaitForNotification(ctx)
			if err != nil {
				break // connection lost or ctx done: fall out to reconnect/return
			}
			l.dispatchNotify(n.Payload)
		}
		conn.Close(ctx) //nolint:errcheck // reconnect path: ctx may be done
		if ctx.Err() != nil {
			return
		}
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

// dispatchNotify fans one notification payload out to every live subscriber's
// fan-out channel. The payload is the new row id (decimal text); a malformed
// payload fans out 0, which each subscriber's fetch interprets as "catch up
// without a bound". Sends are non-blocking: a subscriber whose channel is
// full is already behind, and the fallback poll reads against lastSeen and
// picks up whatever the dropped notification would have carried — so dropping
// here delays delivery at most one poll interval, never loses it.
func (l *PostgresEventLog) dispatchNotify(payload string) {
	upTo := int64(0)
	if id, err := strconv.ParseInt(payload, 10, 64); err == nil {
		upTo = id
	}
	l.subsMu.Lock()
	defer l.subsMu.Unlock()
	for _, ch := range l.subs {
		select {
		case ch <- upTo:
		default:
			// Subscriber behind: fallback poll covers the gap.
		}
	}
}

// serveNotify is one subscriber's NOTIFY consumer: each dispatched id becomes
// a fetch bounded at that id. Fetches for a subscriber are strictly
// serialized here (never concurrent), preserving the single-fetcher id-order
// guarantee offer's dedup gate relies on; the channel closes when the stream
// ends (removeSubscriber) or ctx is done.
func serveNotify(ctx context.Context, q eventQuerier, s *subscriber, notifyCh <-chan int64) {
	for {
		select {
		case <-ctx.Done():
			return
		case upTo, ok := <-notifyCh:
			if !ok {
				return
			}
			s.fetch(ctx, q, upTo)
		}
	}
}

// pollLoop is the fallback source: the same id > lastSeen query every ~2s,
// bounding the worst-case delivery gap when LISTEN state is lost (e.g.
// transaction-pooling PgBouncer rebalancing sessions).
func (l *PostgresEventLog) pollLoop(ctx context.Context, s *subscriber) {
	t := time.NewTicker(fallbackPollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.fetch(ctx, l.pool, 0)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextBackoff(d time.Duration) time.Duration {
	if d *= 2; d > listenBackoffMax {
		return listenBackoffMax
	}
	return d
}

// List implements EventLog: filtered read of hub_events in ascending id
// order; f.Newest with a positive Limit selects the most recent matches
// (ORDER BY id DESC LIMIT n, reversed back to ascending). An unparseable
// After cursor returns ErrBadCursor.
func (l *PostgresEventLog) List(ctx context.Context, f EventFilter) ([]Event, error) {
	return l.list(ctx, l.pool, f)
}

func (l *PostgresEventLog) list(ctx context.Context, q eventQuerier, f EventFilter) ([]Event, error) {
	var (
		where []string
		args  []any
	)
	add := func(clause string, arg any) {
		args = append(args, arg)
		where = append(where, fmt.Sprintf("%s $%d", clause, len(args)))
	}
	where = append(where, "true")
	if f.Type != "" {
		add("type =", f.Type)
	}
	if f.Repo != "" {
		add("repo =", f.Repo)
	}
	if f.SessionID != "" {
		add("session_id =", f.SessionID)
	}
	if f.After != "" {
		n, err := parseCursor(f.After)
		if err != nil {
			return nil, err
		}
		add("id >", n)
	}
	// Newest-first selection reads the tail of the matching set directly
	// (id DESC LIMIT n, served by idx_hub_events_id) instead of paging
	// forward through the entire retained history.
	desc := f.Newest && f.Limit > 0
	order := "ASC"
	if desc {
		order = "DESC"
	}
	sql := `SELECT ` + eventColumns + ` FROM hub_events WHERE ` + joinClauses(where) + ` ORDER BY id ` + order
	if f.Limit > 0 {
		args = append(args, f.Limit)
		sql += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		ev, _, err := scanEventRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if desc {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out, nil
}

func joinClauses(clauses []string) string {
	out := ""
	for i, c := range clauses {
		if i > 0 {
			out += " AND "
		}
		out += c
	}
	return out
}

// partitionSpec is one monthly partition to create: name + half-open [from,
// to) range bounds.
type partitionSpec struct {
	name string
	from string
	to   string
}

// partitionDDL renders the CREATE TABLE for one spec. Names and bounds are
// generated from time formatting (digits and dashes only), never user input.
func partitionDDL(p partitionSpec) string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s PARTITION OF hub_events FOR VALUES FROM ('%s') TO ('%s')", p.name, p.from, p.to)
}

// partitionSpecs returns the current and next month's partition specs: the
// next month is created ahead of time so a write at a month boundary always
// has a home partition. The month is taken from now's UTC wall-clock, not its
// local wall-clock: created_at is stamped by the DB server's now() (UTC in
// GCP), so a non-UTC container TZ would otherwise derive bounds that miss the
// current UTC month and fail every insert near a boundary.
func partitionSpecs(now time.Time) []partitionSpec {
	utc := now.UTC()
	cur := time.Date(utc.Year(), utc.Month(), 1, 0, 0, 0, 0, time.UTC)
	next := cur.AddDate(0, 1, 0)
	return []partitionSpec{
		{name: "hub_events_" + cur.Format("2006_01"), from: cur.Format("2006-01-02"), to: next.Format("2006-01-02")},
		{name: "hub_events_" + next.Format("2006_01"), from: next.Format("2006-01-02"), to: next.AddDate(0, 1, 0).Format("2006-01-02")},
	}
}

// ensurePartitions creates the current and next month's partitions
// (CREATE TABLE IF NOT EXISTS: idempotent across replicas and reruns). A
// failure is the caller's to log — this must never fail hub startup.
func (l *PostgresEventLog) ensurePartitions(ctx context.Context) error {
	for _, p := range partitionSpecs(time.Now()) {
		if _, err := l.pool.Exec(ctx, partitionDDL(p)); err != nil {
			return fmt.Errorf("events: create partition %s: %w", p.name, err)
		}
	}
	return nil
}

// partitionLoop re-creates partitions hourly so the next month always exists.
func (l *PostgresEventLog) partitionLoop() {
	t := time.NewTicker(partitionTickInterval)
	defer t.Stop()
	for {
		select {
		case <-l.stopPart:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			if err := l.ensurePartitions(ctx); err != nil {
				log.Printf("events: hub_events partition refresh: %v", err)
			}
			cancel()
		}
	}
}
