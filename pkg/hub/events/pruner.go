package events

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const (
	// DefaultRetentionTTL is the hub_events retention default: a monthly
	// partition whose range upper bound is at least this old is archived to
	// the session blob store and dropped.
	DefaultRetentionTTL = 30 * 24 * time.Hour
	// prunerStartupDelay is how long the first retention sweep waits after
	// hub startup (the event log must be fully live before the pruner starts
	// touching partitions).
	prunerStartupDelay = 1 * time.Minute
	// prunerInterval is the steady-state cadence of retention sweeps.
	prunerInterval = 1 * time.Hour
	// prunerSweepTimeout bounds one sweep (archive Put + DETACH/DROP DDL).
	prunerSweepTimeout = 5 * time.Minute
	// archiveKeyPrefix is the blob-store key namespace: events/YYYY-MM.jsonl.gz.
	archiveKeyPrefix = "events/"
)

// Option customizes NewPostgresEventLog. Options are applied before the
// constructor starts its background loops, so a retention option's pruner
// begins its first sweep prunerStartupDelay after startup.
type Option func(*PostgresEventLog)

// WithRetention enables the TTL-based hub_events retention pruner: expired
// monthly partitions (range upper bound <= now-ttl) are archived to the
// store as events/YYYY-MM.jsonl.gz (gzip JSONL, same convention as
// sessions/<id>/metrics.jsonl.gz) and only dropped after a successful Put.
// A nil store or ttl <= 0 disables the pruner entirely (no goroutine).
func WithRetention(store sessions.Store, ttl time.Duration) Option {
	return func(l *PostgresEventLog) {
		if store == nil || ttl <= 0 {
			return
		}
		l.pruner = &partitionPruner{pool: l.pool, store: store, ttl: ttl}
	}
}

// partitionPruner archives expired monthly hub_events partitions to the blob
// store and drops them. Every failure is fail-open: logged, the partition is
// kept, and the next sweep retries — the pruner must never fail the hub.
type partitionPruner struct {
	pool  pgxpoolLike
	store sessions.Store
	ttl   time.Duration
}

// pgxpoolLike is the narrow pool surface the pruner needs (*pgxpool.Pool
// satisfies it), letting unit tests and future callers inject fakes.
type pgxpoolLike interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// loop runs the first sweep after prunerStartupDelay, then every
// prunerInterval, until stop is closed.
func (p *partitionPruner) loop(stop <-chan struct{}) {
	timer := time.NewTimer(prunerStartupDelay)
	defer timer.Stop()
	for {
		select {
		case <-stop:
			return
		case <-timer.C:
			ctx, cancel := context.WithTimeout(context.Background(), prunerSweepTimeout)
			p.sweep(ctx)
			cancel()
			timer.Reset(prunerInterval)
		}
	}
}

// sweep enumerates hub_events partitions and prunes every expired one. Each
// partition is independent: an error archives, uploads, or drops one leaves
// the others untouched and is retried next cycle.
func (p *partitionPruner) sweep(ctx context.Context) {
	parts, err := p.listPartitions(ctx)
	if err != nil {
		log.Printf("events: pruner partition enumeration: %v", err)
		return
	}
	now := time.Now()
	for _, part := range parts {
		expired, err := partitionExpired(part.upper, now, p.ttl)
		if err != nil {
			log.Printf("events: pruner: %s: %v (keeping partition)", part.name, err)
			continue
		}
		if !expired {
			continue
		}
		if err := p.prunePartition(ctx, part); err != nil {
			log.Printf("events: pruner: %s: %v (keeping partition, will retry)", part.name, err)
			continue
		}
		log.Printf("events: pruner: archived and dropped partition %s (ttl=%s)", part.name, p.ttl)
	}
}

// partitionRef is one enumerated hub_events child partition with its parsed
// range upper bound (the exclusive created_at boundary).
type partitionRef struct {
	name  string
	upper time.Time
}

// listPartitionSQL enumerates the current hub_events partitions with their
// range bounds rendered as text. Names come from pg_catalog (never user
// input); the only interpolated identifier downstream is the validated
// partition name in the archive query/DDL.
const listPartitionSQL = `
SELECT c.relname, pg_get_expr(c.relpartbound, c.oid, true)
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
JOIN pg_class p ON p.oid = i.inhparent
WHERE p.relname = 'hub_events'`

func (p *partitionPruner) listPartitions(ctx context.Context) ([]partitionRef, error) {
	rows, err := p.pool.Query(ctx, listPartitionSQL)
	if err != nil {
		return nil, fmt.Errorf("events: list hub_events partitions: %w", err)
	}
	defer rows.Close()
	var out []partitionRef
	for rows.Next() {
		var (
			name  string
			bound string
		)
		if err := rows.Scan(&name, &bound); err != nil {
			return nil, fmt.Errorf("events: scan hub_events partition: %w", err)
		}
		upper, ok, err := parsePartitionUpperBound(bound)
		if err != nil {
			return nil, fmt.Errorf("events: parse bound of %s: %w", name, err)
		}
		if !ok {
			// Unbounded (MINVALUE/MAXVALUE) partitions are never expired.
			continue
		}
		out = append(out, partitionRef{name: name, upper: upper})
	}
	return out, rows.Err()
}

// boundTimestampLayouts are the time formats pg_get_expr renders range bounds
// with across PostgreSQL versions (date literal, timestamp without tz,
// timestamptz with/without fraction, RFC3339). Bounds without a zone are
// read as UTC, matching created_at's DB-server UTC semantics.
var boundTimestampLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999-07:00",
	"2006-01-02 15:04:05.999999-07",
	"2006-01-02 15:04:05-07:00",
	"2006-01-02 15:04:05-07",
	"2006-01-02 15:04:05.999999",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// parsePartitionUpperBound extracts the TO bound of a pg_get_expr(relpartbound)
// rendering like `FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')`. The
// boolean reports whether the bound is a real timestamp (false for
// UNBOUNDED/MINVALUE/MAXVALUE, which are never expired).
func parsePartitionUpperBound(expr string) (time.Time, bool, error) {
	to := strings.LastIndex(expr, "TO (")
	if to < 0 {
		return time.Time{}, false, fmt.Errorf("no TO bound in %q", expr)
	}
	rest := strings.TrimSpace(expr[to+len("TO ("):])
	start := strings.Index(rest, "'")
	if start < 0 {
		switch strings.ToUpper(strings.TrimSpace(strings.TrimRight(rest, ")"))) {
		case "MINVALUE", "MAXVALUE", "UNBOUNDED":
			return time.Time{}, false, nil
		}
		return time.Time{}, false, fmt.Errorf("unrecognized bound %q", rest)
	}
	end := strings.Index(rest[start+1:], "'")
	if end < 0 {
		return time.Time{}, false, fmt.Errorf("unterminated bound in %q", expr)
	}
	val := rest[start+1 : start+1+end]
	for _, layout := range boundTimestampLayouts {
		t, err := time.Parse(layout, val)
		if err == nil {
			return t.UTC(), true, nil
		}
	}
	return time.Time{}, false, fmt.Errorf("unparseable bound %q", val)
}

// partitionExpired reports whether a partition whose range upper bound is
// upper is entirely older than ttl at now: expired iff upper <= now-ttl. The
// exact-equal case counts as expired (the whole partition is then at least
// ttl old, since its range is half-open below upper).
func partitionExpired(upper, now time.Time, ttl time.Duration) (bool, error) {
	if upper.IsZero() {
		return false, errors.New("zero upper bound")
	}
	if ttl <= 0 {
		return false, fmt.Errorf("non-positive ttl %s", ttl)
	}
	return !upper.After(now.Add(-ttl)), nil
}

// partitionNameRE matches the hub_events_YYYY_MM partition names generated by
// partitionSpecs; only names this pruner understands are ever archived or
// dropped, keeping the interpolated DDL strictly under our control.
var partitionNameRE = regexp.MustCompile(`^hub_events_(\d{4})_(0[1-9]|1[0-2])$`)

// archiveKey maps a validated partition name to its blob-store key:
// hub_events_2026_12 → events/2026-12.jsonl.gz.
func archiveKey(name string) (string, error) {
	m := partitionNameRE.FindStringSubmatch(name)
	if m == nil {
		return "", fmt.Errorf("events: refusing to archive non-monthly partition %q", name)
	}
	return archiveKeyPrefix + m[1] + "-" + m[2] + ".jsonl.gz", nil
}

// prunePartition archives one expired partition to the blob store and, only
// after a successful Put, detaches and drops it. Any error keeps the
// partition for the next sweep's retry (Put overwrites in both DirStore and
// GCSStore, so re-archiving is idempotent).
func (p *partitionPruner) prunePartition(ctx context.Context, part partitionRef) error {
	key, err := archiveKey(part.name)
	if err != nil {
		return err
	}
	data, err := p.archivePartition(ctx, part.name)
	if err != nil {
		return fmt.Errorf("archive: %w", err)
	}
	if err := p.store.Put(ctx, key, data, sessions.PartContentType); err != nil {
		return fmt.Errorf("put archive %s: %w", key, err)
	}
	// DETACH first so a crash between the two statements leaves a detached
	// table (re-archived idempotently next sweep) rather than a child that
	// silently keeps receiving nothing; DROP alone on an attached partition
	// would also work, but DETACH-then-DROP is the documented idiom.
	if _, err := p.pool.Exec(ctx, `ALTER TABLE hub_events DETACH PARTITION `+part.name); err != nil {
		return fmt.Errorf("detach %s: %w", part.name, err)
	}
	if _, err := p.pool.Exec(ctx, `DROP TABLE `+part.name); err != nil {
		return fmt.Errorf("drop %s: %w", part.name, err)
	}
	return nil
}

// archivePartition reads one partition in id order and encodes every row as a
// JSON line of Event, gzip-compressed — the events/YYYY-MM.jsonl.gz blob
// format (same convention as sessions/<id>/metrics.jsonl.gz).
func (p *partitionPruner) archivePartition(ctx context.Context, name string) ([]byte, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+eventColumns+` FROM `+name+` ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", name, err)
	}
	defer rows.Close()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	enc := bufio.NewWriter(gz)
	for rows.Next() {
		ev, _, err := scanEventRow(rows)
		if err != nil {
			return nil, fmt.Errorf("scan %s: %w", name, err)
		}
		line, err := encodeEventLine(ev)
		if err != nil {
			return nil, fmt.Errorf("encode %s: %w", name, err)
		}
		if _, err := enc.Write(line); err != nil {
			return nil, fmt.Errorf("write %s: %w", name, err)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows %s: %w", name, err)
	}
	if err := enc.Flush(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// encodeEventLine renders one Event as a single JSON object plus newline.
func encodeEventLine(ev Event) ([]byte, error) {
	line, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}
	return append(line, '\n'), nil
}

// decodeArchive decodes a gzip JSONL archive blob back into Events (used by
// round-trip tests and any future restore tooling).
func decodeArchive(data []byte) ([]Event, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("events: open archive gzip: %w", err)
	}
	defer gz.Close() //nolint:errcheck // read-only
	var out []Event
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024) // archive lines may hold large payloads
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return nil, fmt.Errorf("events: decode archive line: %w", err)
		}
		out = append(out, ev)
	}
	return out, sc.Err()
}

// startPruner launches the retention loop if a pruner is configured. Called
// by NewPostgresEventLog after options are applied.
func (l *PostgresEventLog) startPruner() {
	if l.pruner == nil {
		return
	}
	log.Printf("events: hub_events retention pruner enabled (ttl=%s, archive key events/YYYY-MM.jsonl.gz, first sweep in %s)", l.pruner.ttl, prunerStartupDelay)
	go l.pruner.loop(l.stopPart)
}
