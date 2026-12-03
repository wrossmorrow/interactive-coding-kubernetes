package sessions

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// maxMetricSamples caps the per-session resource-sample object. Over budget
// the oldest samples are thinned evenly across the whole buffer so the object
// stays ~4 KB gzipped (the archive target) without dropping the newest points.
const maxMetricSamples = 128

// ResourceProcStat is one flat per-process entry mirrored from telemetry.ProcStat.
type ResourceProcStat struct {
	Name     string `json:"name"`
	CPUUsec  int64  `json:"cpu_usec"`
	MemBytes int64  `json:"mem_bytes"`
}

// ResourceSample is one flat JSONL record in sessions/<id>/metrics.jsonl.gz.
// cpu_usec / throttled_usec are cumulative monotonic cgroup counters over the
// whole lifetime — consumers take deltas between samples. V is the schema
// version stamp (telemetry.SchemaVersion). tags are copied from Metadata at
// write time.
type ResourceSample struct {
	V             int                `json:"v,omitempty"`
	TS            string             `json:"ts,omitempty"`
	CPUUsec       int64              `json:"cpu_usec,omitempty"`
	ThrottledUsec int64              `json:"throttled_usec,omitempty"`
	MemBytes      int64              `json:"mem_bytes,omitempty"`
	MemLimit      int64              `json:"mem_limit,omitempty"`
	MemPeak       int64              `json:"mem_peak,omitempty"`
	DiskUsed      int64              `json:"disk_used,omitempty"`
	DiskLimit     int64              `json:"disk_limit,omitempty"`
	Pids          int64              `json:"pids,omitempty"`
	Threads       int64              `json:"threads,omitempty"`
	TopProcs      []ResourceProcStat `json:"top_procs,omitempty"`
	SessionID     string             `json:"session_id,omitempty"`
	Toolchain     string             `json:"toolchain,omitempty"`
	Size          string             `json:"size,omitempty"`
}

// ResourceSummary is the rolled-up per-session resource profile persisted into
// metadata.json so list endpoints expose it without reading the time series.
type ResourceSummary struct {
	CPUSec        float64 `json:"cpu_sec,omitempty"`
	ThrottledSec  float64 `json:"throttled_sec,omitempty"`
	PeakMemBytes  int64   `json:"peak_mem_bytes,omitempty"`
	PeakDiskBytes int64   `json:"peak_disk_bytes,omitempty"`
	PeakPids      int64   `json:"peak_pids,omitempty"`
	PeakThreads   int64   `json:"peak_threads,omitempty"`
}

// IsZero reports whether the summary carries no resource values at all. An
// all-zero summary is treated as absent (the sender provided no roll-up), so
// callers preserve an existing roll-up rather than wiping it.
func (r *ResourceSummary) IsZero() bool {
	if r == nil {
		return true
	}
	return r.CPUSec == 0 && r.ThrottledSec == 0 && r.PeakMemBytes == 0 && r.PeakDiskBytes == 0 && r.PeakPids == 0 && r.PeakThreads == 0
}

// cumulativeDelta returns the per-interval delta for a monotonic cumulative
// counter: cur - prev when the counter increased, or cur itself when it reset
// (e.g. a new container after pause/rejoin started a fresh monotonic segment).
// A missing prev (the very first sample of a session) is treated as zero.
func cumulativeDelta(prev, cur int64, hasPrev bool) int64 {
	if !hasPrev {
		return cur
	}
	if cur >= prev {
		return cur - prev
	}
	return cur
}

// foldSampleInto accumulates one cumulative-counter sample into sum: cpu and
// throttled are delta-folded against prev (the cumulative counter of the
// preceding sample in history, the last folded counter in State, or zero for
// the session's very first sample); peaks are maxima of mem_bytes/mem_peak,
// disk_used, pids, and threads. The sample's V/tags are ignored.
func foldSampleInto(sum *ResourceSummary, s ResourceSample, prevCPU, prevThr int64, prevHas bool) {
	sum.CPUSec += float64(cumulativeDelta(prevCPU, s.CPUUsec, prevHas)) / 1e6
	sum.ThrottledSec += float64(cumulativeDelta(prevThr, s.ThrottledUsec, prevHas)) / 1e6
	mem := s.MemBytes
	if s.MemPeak > mem {
		mem = s.MemPeak
	}
	if mem > sum.PeakMemBytes {
		sum.PeakMemBytes = mem
	}
	if s.DiskUsed > sum.PeakDiskBytes {
		sum.PeakDiskBytes = s.DiskUsed
	}
	if s.Pids > sum.PeakPids {
		sum.PeakPids = s.Pids
	}
	if s.Threads > sum.PeakThreads {
		sum.PeakThreads = s.Threads
	}
}

// SummarizeResourceSamples rolls samples into a ResourceSummary: cpu_sec and
// throttled_sec are the cumulative counter deltas divided by 1e6 (never the
// raw cumulative totals, which would overlap between samples); peaks are the
// max of max(mem_bytes, mem_peak), disk_used, pids, and threads. Returns nil
// for empty input.
func SummarizeResourceSamples(samples []ResourceSample) *ResourceSummary {
	if len(samples) == 0 {
		return nil
	}
	sum := &ResourceSummary{}
	for i, s := range samples {
		var prevCPU, prevThr int64
		prevHas := i > 0
		if i > 0 {
			prevCPU, prevThr = samples[i-1].CPUUsec, samples[i-1].ThrottledUsec
		}
		foldSampleInto(sum, s, prevCPU, prevThr, prevHas)
	}
	return sum
}

// foldResourceSamples accumulates samples into a cumulative resource roll-up.
// The base summary is never mutated: the returned summary is a fresh copy so
// the persisted Metadata.ResourceSummary can be kept independently of the
// display buffer. prevCPU/prevThr are the cumulative counters of the sample
// immediately before samples[0] (hasPrev=false for the session's first
// sample). CPU/throttled are delta-folded; peaks are the maxima of the base
// and the samples.
func foldResourceSamples(base *ResourceSummary, samples []ResourceSample, prevCPU, prevThr int64, hasPrev bool) *ResourceSummary {
	if base == nil && len(samples) == 0 {
		return nil
	}
	out := &ResourceSummary{}
	if base != nil {
		*out = *base
	}
	for i, s := range samples {
		pCPU, pThr, has := prevCPU, prevThr, hasPrev
		if i > 0 {
			pCPU, pThr = samples[i-1].CPUUsec, samples[i-1].ThrottledUsec
			has = true
		}
		foldSampleInto(out, s, pCPU, pThr, has)
	}
	return out
}

// thinMetricSamples keeps at most max samples by evenly stride-selecting across
// the buffer (first and newest samples retained), so the oldest granularity is
// dropped first while the newest points survive the cap.
func thinMetricSamples(samples []ResourceSample, max int) []ResourceSample {
	if len(samples) <= max {
		return samples
	}
	out := make([]ResourceSample, 0, max)
	last := len(samples) - 1
	for i := 0; i < max; i++ {
		idx := i * last / (max - 1)
		out = append(out, samples[idx])
	}
	return out
}

// ReadMetrics loads the decompressed resource samples for sessionID from the
// store. Missing object returns (nil, nil); malformed lines are skipped.
func ReadMetrics(ctx context.Context, store Store, sessionID string) ([]ResourceSample, error) {
	if store == nil {
		return nil, nil
	}
	data, err := store.Get(ctx, MetricsKey(sessionID))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	raw, err := GunzipBytes(data, 32<<20)
	if err != nil {
		return nil, fmt.Errorf("gunzip metrics for %s: %w", sessionID, err)
	}
	samples := make([]ResourceSample, 0)
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var s ResourceSample
		if err := json.Unmarshal(line, &s); err != nil {
			continue
		}
		samples = append(samples, s)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("parse metrics for %s: %w", sessionID, err)
	}
	return samples, nil
}

// WriteMetrics gzips samples as JSONL and stores them at the canonical key.
// An empty sample set stores nothing (the object may then be left untouched).
func WriteMetrics(ctx context.Context, store Store, sessionID string, samples []ResourceSample) error {
	if store == nil || len(samples) == 0 {
		return nil
	}
	var buf bytes.Buffer
	for _, s := range samples {
		line, err := json.Marshal(s)
		if err != nil {
			return fmt.Errorf("marshal resource sample: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	gz, err := GzipBytes(buf.Bytes())
	if err != nil {
		return fmt.Errorf("gzip metrics for %s: %w", sessionID, err)
	}
	if err := store.Put(ctx, MetricsKey(sessionID), gz, PartContentType); err != nil {
		return fmt.Errorf("write metrics %s: %w", MetricsKey(sessionID), err)
	}
	return nil
}

// bufferContainsSample reports whether buf already holds the identical sample
// (full-field comparison, after tag merge). Keeps re-folded refs idempotent.
func bufferContainsSample(buf []ResourceSample, target ResourceSample) bool {
	targetJSON, err := json.Marshal(target)
	if err != nil {
		return false
	}
	for _, s := range buf {
		bufJSON, err := json.Marshal(s)
		if err != nil {
			continue
		}
		if bytes.Equal(bufJSON, targetJSON) {
			return true
		}
	}
	return false
}

// mergeMetricTags tags an incoming sample with session/toolchain/size from the
// live metadata when the sampler left them blank.
func mergeMetricTags(s *ResourceSample, meta *Metadata) {
	if meta == nil || s == nil {
		return
	}
	if s.SessionID == "" {
		s.SessionID = meta.SessionID
	}
	if s.Toolchain == "" {
		s.Toolchain = meta.Toolchain
	}
	if s.Size == "" {
		s.Size = meta.Size
	}
}
