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

// ResourceSample is one flat JSONL record in sessions/<id>/metrics.jsonl.gz.
// cpu_usec / throttled_usec are cumulative over the whole sample interval;
// tags are copied from Metadata at write time.
type ResourceSample struct {
	TS            string   `json:"ts,omitempty"`
	CPUUsec       int64    `json:"cpu_usec,omitempty"`
	ThrottledUsec int64    `json:"throttled_usec,omitempty"`
	MemBytes      int64    `json:"mem_bytes,omitempty"`
	MemLimit      int64    `json:"mem_limit,omitempty"`
	MemPeak       int64    `json:"mem_peak,omitempty"`
	DiskUsed      int64    `json:"disk_used,omitempty"`
	DiskLimit     int64    `json:"disk_limit,omitempty"`
	Pids          int64    `json:"pids,omitempty"`
	Threads       int64    `json:"threads,omitempty"`
	TopProcs      []string `json:"top_procs,omitempty"`
	SessionID     string   `json:"session_id,omitempty"`
	Toolchain     string   `json:"toolchain,omitempty"`
	Size          string   `json:"size,omitempty"`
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

// SummarizeResourceSamples rolls samples into a ResourceSummary: cpu_sec and
// throttled_sec are the µs sums divided by 1e6; peaks are the max of mem_bytes
// (falling back to mem_peak when present), disk_used, pids, and threads.
// Returns nil for empty input.
func SummarizeResourceSamples(samples []ResourceSample) *ResourceSummary {
	if len(samples) == 0 {
		return nil
	}
	sum := &ResourceSummary{}
	for _, s := range samples {
		sum.CPUSec += float64(s.CPUUsec) / 1e6
		sum.ThrottledSec += float64(s.ThrottledUsec) / 1e6
		mem := s.MemBytes
		if mem == 0 && s.MemPeak > 0 {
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
	return sum
}

// foldResourceSamples accumulates samples into a cumulative resource roll-up.
// A nil/empty sample set with a nil base returns nil. The base is never
// mutated: the returned summary is a fresh copy so the persisted
// Metadata.ResourceSummary can be kept independently of the display buffer.
// CPU/throttled are sums; peaks are the maxima of the base and the samples.
func foldResourceSamples(base *ResourceSummary, samples []ResourceSample) *ResourceSummary {
	if base == nil && len(samples) == 0 {
		return nil
	}
	out := &ResourceSummary{}
	if base != nil {
		*out = *base
	}
	for _, s := range samples {
		out.CPUSec += float64(s.CPUUsec) / 1e6
		out.ThrottledSec += float64(s.ThrottledUsec) / 1e6
		mem := s.MemBytes
		if mem == 0 && s.MemPeak > 0 {
			mem = s.MemPeak
		}
		if mem > out.PeakMemBytes {
			out.PeakMemBytes = mem
		}
		if s.DiskUsed > out.PeakDiskBytes {
			out.PeakDiskBytes = s.DiskUsed
		}
		if s.Pids > out.PeakPids {
			out.PeakPids = s.Pids
		}
		if s.Threads > out.PeakThreads {
			out.PeakThreads = s.Threads
		}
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
