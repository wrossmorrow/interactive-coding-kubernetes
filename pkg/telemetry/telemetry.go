// Package telemetry implements a consumer-agnostic, container-scoped resource
// metrics collector for pi-sessiond and other per-session daemons.
//
// A Collector samples a Provider on a tick, appends each record as one JSON
// line to an append-only metrics.jsonl file supplied by the caller, and
// mirrors records into a bounded in-memory ring buffer for live subscribers.
// It is deliberately decoupled from pirpc, sessiond, hub, and session types
// so it can later drop into other services (e.g. agentrunner).
package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

// SchemaVersion is the version stamp written into every record's v field.
const SchemaVersion = 1

const (
	DefaultInterval = 5 * time.Second
	DefaultRingSize = 300
	DefaultTopN     = 5
)

// ProcStat is a flat per-process entry in a record's top_procs list. CPUUsec
// is the CPU time consumed by the process since the previous sample (cumulative
// since the first sample).
type ProcStat struct {
	Name     string `json:"name"`
	CPUUsec  int64  `json:"cpu_usec"`
	MemBytes int64  `json:"mem_bytes"`
}

// Record is one flat, versioned sample of resource usage. Cumulative counters
// (CPUUsec, ThrottledUsec) are monotonic cgroup totals across the whole
// lifetime — consumers take deltas between samples. TS is the RFC3339 UTC
// sample timestamp.
type Record struct {
	V             int        `json:"v"`
	TS            string     `json:"ts"`
	CPUUsec       int64      `json:"cpu_usec"`
	ThrottledUsec int64      `json:"throttled_usec"`
	MemBytes      int64      `json:"mem_bytes"`
	MemLimit      int64      `json:"mem_limit"`
	MemPeak       int64      `json:"mem_peak"`
	DiskUsed      int64      `json:"disk_used"`
	DiskLimit     int64      `json:"disk_limit"`
	Pids          int        `json:"pids"`
	Threads       int        `json:"threads"`
	TopProcs      []ProcStat `json:"top_procs,omitempty"`
}

// Line marshals the record to a single JSON line (no trailing newline).
func (r Record) Line() ([]byte, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Sampler produces one Record from the current state of the system. It must
// never panic or block indefinitely; unreadable data yields zeroed fields.
type Sampler interface {
	Sample(ts time.Time) Record
}

// Options configures a Collector.
type Options struct {
	// Path is the append-only metrics.jsonl file; created on Start. Required.
	Path string
	// Interval between samples. Defaults to DefaultInterval.
	Interval time.Duration
	// RingSize bounds the in-memory ring buffer. Defaults to DefaultRingSize.
	RingSize int
	// TopN is the maximum number of top_procs entries per record. Defaults to DefaultTopN.
	TopN int
	// Provider samples the container. Defaults to a Linux cgroup/proc provider
	// scoped to the calling container with TopN.
	Provider Sampler
}

// Collector samples a provider on a tick and records every sample both to an
// append-only JSONL file and a bounded in-memory ring buffer.
type Collector struct {
	path     string
	interval time.Duration
	ringSize int
	provider Sampler

	mu     sync.Mutex
	ring   []Record
	file   *os.File
	cancel context.CancelFunc
	done   chan struct{}
	closed bool
}

// NewCollector builds a Collector. The file is opened (created) on Start.
func NewCollector(opts Options) (*Collector, error) {
	if opts.Path == "" {
		return nil, fmt.Errorf("telemetry: Path is required")
	}
	if opts.Interval <= 0 {
		opts.Interval = DefaultInterval
	}
	if opts.RingSize <= 0 {
		opts.RingSize = DefaultRingSize
	}
	if opts.TopN <= 0 {
		opts.TopN = DefaultTopN
	}
	if opts.Provider == nil {
		opts.Provider = NewLinuxProvider(LinuxOptions{TopN: opts.TopN})
	}
	return &Collector{
		path:     opts.Path,
		interval: opts.Interval,
		ringSize: opts.RingSize,
		provider: opts.Provider,
	}, nil
}

// Start opens the metrics file and begins the ticker loop. It is safe to call
// once; subsequent calls are no-ops.
func (c *Collector) Start(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done != nil {
		return
	}
	f, err := os.OpenFile(c.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		// Never crash on a missing file; the ring still works without it.
		log.Printf("telemetry: open %s: %v (ring-only)", c.path, err)
		f = nil
	}
	c.file = f
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	done := make(chan struct{})
	c.done = done
	// Pass the channel in explicitly: loop must never read the c.done field,
	// which Stop() resets to nil concurrently (data race / close(nil) panic).
	go c.loop(ctx, cancel, done)
}

func (c *Collector) loop(ctx context.Context, cancel context.CancelFunc, done chan struct{}) {
	defer close(done)
	defer cancel()
	t := time.NewTicker(c.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.append(c.provider.Sample(time.Now().UTC()))
		}
	}
}

// SampleOnce appends one record immediately (file + ring) and returns it.
// It is used by consumers that need a deterministic final sample before
// finalizing (e.g. pi-sessiond before pause/close uploads).
func (c *Collector) SampleOnce() Record {
	rec := c.provider.Sample(time.Now().UTC())
	c.append(rec)
	return rec
}

// Stop halts the ticker, writes one final sample, and closes the file. It is
// safe to call multiple times.
func (c *Collector) Stop() {
	c.mu.Lock()
	if c.cancel == nil || c.closed {
		c.mu.Unlock()
		return
	}
	cancel := c.cancel
	done := c.done
	c.cancel = nil
	c.done = nil
	c.mu.Unlock()

	cancel()
	<-done

	c.append(c.provider.Sample(time.Now().UTC()))

	c.mu.Lock()
	if c.file != nil {
		_ = c.file.Close()
		c.file = nil
	}
	c.closed = true
	c.mu.Unlock()
}

// append writes the record to the file (when open) and mirrors it into the ring.
func (c *Collector) append(rec Record) {
	if rec.V == 0 {
		rec.V = SchemaVersion
	}
	if rec.TS == "" {
		rec.TS = time.Now().UTC().Format(time.RFC3339)
	}
	b, err := rec.Line()
	if err != nil {
		log.Printf("telemetry: marshal record: %v", err)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.file != nil {
		if _, err := c.file.Write(append(b, '\n')); err != nil {
			log.Printf("telemetry: write %s: %v", c.path, err)
		}
	}
	c.ring = append(c.ring, rec)
	if len(c.ring) > c.ringSize {
		c.ring = append([]Record(nil), c.ring[len(c.ring)-c.ringSize:]...)
	}
}

// Snapshot returns a copy of the records in the ring buffer (oldest first).
func (c *Collector) Snapshot() []Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Record(nil), c.ring...)
}
