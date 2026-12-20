package telemetry

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func writeFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func fixtureCgroup(t *testing.T, root string) {
	t.Helper()
	writeFixture(t, filepath.Join(root, "cpu.stat"),
		"usage_usec 123456\nuser_usec 100000\nsystem_usec 23456\nnr_throttled 2\nthrottled_usec 789\n")
	writeFixture(t, filepath.Join(root, "memory.current"), "314159\n")
	writeFixture(t, filepath.Join(root, "memory.max"), "2147483648\n")
	writeFixture(t, filepath.Join(root, "memory.peak"), "400000\n")
	writeFixture(t, filepath.Join(root, "pids.current"), "7\n")
}

func fixtureProc(t *testing.T, root string, procs map[string]struct{ stat, status, comm string }) {
	t.Helper()
	for pid, p := range procs {
		dir := filepath.Join(root, pid)
		writeFixture(t, filepath.Join(dir, "stat"), p.stat)
		writeFixture(t, filepath.Join(dir, "status"), p.status)
		if p.comm != "" {
			writeFixture(t, filepath.Join(dir, "comm"), p.comm)
		}
	}
	// Fake self/task so threadCount returns >0.
	for _, thread := range []string{"11", "12", "13"} {
		if err := os.MkdirAll(filepath.Join(root, "self", "task", thread), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func statLine(comm string, utime, stime uint64) string {
	// state ppid pgrp session tty_nr tpgid flags minflt cminflt majflt cmajflt utime stime
	return "(" + comm + ") R " +
		strings.Repeat("0 ", 10) +
		strconv.FormatUint(utime, 10) + " " + strconv.FormatUint(stime, 10) + " 0 0"
}

func TestLinuxProviderFixtureSample(t *testing.T) {
	cgroupRoot := t.TempDir()
	fixtureCgroup(t, cgroupRoot)
	procRoot := t.TempDir()
	fixtureProc(t, procRoot, map[string]struct{ stat, status, comm string }{
		"1": {statLine("bash", 100, 50), "VmRSS:   2048 kB\n", "bash"},
		"2": {statLine("node", 40, 10), "VmRSS:   4096 kB\n", "node"},
		"3": {statLine("vim", 10, 1), "VmRSS:   1024 kB\n", "vim"},
	})
	workDir := t.TempDir()

	prov := NewLinuxProvider(LinuxOptions{
		CgroupRoot: cgroupRoot,
		ProcRoot:   procRoot,
		WorkDir:    workDir,
		TopN:       2,
	})
	rec := prov.Sample(time.Now().UTC())

	if rec.V != SchemaVersion {
		t.Errorf("v = %d, want %d", rec.V, SchemaVersion)
	}
	if rec.TS == "" {
		t.Errorf("ts empty")
	}
	if _, err := time.Parse(time.RFC3339, rec.TS); err != nil {
		t.Errorf("ts %q not RFC3339: %v", rec.TS, err)
	}
	if rec.CPUUsec != 123456 {
		t.Errorf("cpu_usec = %d, want 123456", rec.CPUUsec)
	}
	if rec.ThrottledUsec != 789 {
		t.Errorf("throttled_usec = %d, want 789", rec.ThrottledUsec)
	}
	if rec.MemBytes != 314159 {
		t.Errorf("mem_bytes = %d, want 314159", rec.MemBytes)
	}
	if rec.MemLimit != 2147483648 {
		t.Errorf("mem_limit = %d, want 2147483648", rec.MemLimit)
	}
	if rec.MemPeak != 400000 {
		t.Errorf("mem_peak = %d, want 400000", rec.MemPeak)
	}
	if rec.Pids != 7 {
		t.Errorf("pids = %d, want 7", rec.Pids)
	}
	// Threads come from /proc/self/task fixture (we made 2+1 entries).
	if rec.Threads < 1 {
		t.Errorf("threads = %d, want >= 1", rec.Threads)
	}
	if rec.DiskLimit == 0 || rec.DiskUsed == 0 {
		t.Errorf("disk = %d/%d, want non-zero", rec.DiskUsed, rec.DiskLimit)
	}
	if len(rec.TopProcs) != 2 {
		t.Fatalf("top_procs = %d, want 2", len(rec.TopProcs))
	}
	// Sorted by delta desc: bash (150 ticks -> 150*10000=1.5e6) then node (50*10000=5e5).
	if rec.TopProcs[0].Name != "bash" || rec.TopProcs[1].Name != "node" {
		t.Errorf("top_procs order = %s,%s", rec.TopProcs[0].Name, rec.TopProcs[1].Name)
	}
	if rec.TopProcs[0].CPUUsec != 150*10000 {
		t.Errorf("bash cpu_usec = %d", rec.TopProcs[0].CPUUsec)
	}
	if rec.TopProcs[0].MemBytes != 2048*1024 {
		t.Errorf("bash mem_bytes = %d", rec.TopProcs[0].MemBytes)
	}
	// Disk used / limit ordering: used <= limit.
	if rec.DiskUsed > rec.DiskLimit {
		t.Errorf("disk used %d > limit %d", rec.DiskUsed, rec.DiskLimit)
	}
}

func TestLinuxProviderDeltaAcrossSamples(t *testing.T) {
	cgroupRoot := t.TempDir()
	fixtureCgroup(t, cgroupRoot)
	procRoot := t.TempDir()
	stat := func(utime int) string {
		return statLine("bash", uint64(utime), 0)
	}
	writeFixture(t, filepath.Join(procRoot, "1", "stat"), stat(100))
	writeFixture(t, filepath.Join(procRoot, "1", "status"), "VmRSS:   100 kB\n")
	writeFixture(t, filepath.Join(procRoot, "1", "comm"), "bash\n")

	prov := NewLinuxProvider(LinuxOptions{
		CgroupRoot: cgroupRoot,
		ProcRoot:   procRoot,
		WorkDir:    t.TempDir(),
		TopN:       5,
	})

	first := prov.Sample(time.Now().UTC())
	if len(first.TopProcs) != 1 || first.TopProcs[0].CPUUsec != 100*10000 {
		t.Fatalf("first sample: %+v", first.TopProcs)
	}

	// Advance the process counter, then sample again.
	writeFixture(t, filepath.Join(procRoot, "1", "stat"), stat(250))
	second := prov.Sample(time.Now().UTC())
	if len(second.TopProcs) != 1 {
		t.Fatalf("second sample: %+v", second.TopProcs)
	}
	if second.TopProcs[0].CPUUsec != 150*10000 {
		t.Errorf("delta = %d, want %d", second.TopProcs[0].CPUUsec, 150*10000)
	}
}

func TestLinuxProviderUnreadableFilesYieldZeros(t *testing.T) {
	prov := NewLinuxProvider(LinuxOptions{
		CgroupRoot: filepath.Join(t.TempDir(), "nonexistent"),
		ProcRoot:   filepath.Join(t.TempDir(), "nonexistent"),
		WorkDir:    filepath.Join(t.TempDir(), "nonexistent"),
		TopN:       5,
	})
	rec := prov.Sample(time.Now().UTC())
	if rec.CPUUsec != 0 || rec.ThrottledUsec != 0 || rec.MemBytes != 0 ||
		rec.MemLimit != 0 || rec.MemPeak != 0 || rec.Pids != 0 ||
		rec.Threads != 0 || len(rec.TopProcs) != 0 {
		t.Errorf("expected zeroed record, got %+v", rec)
	}
	if rec.DiskUsed != 0 || rec.DiskLimit != 0 {
		t.Errorf("disk should be zeroed: %+v", rec)
	}
	if rec.V != SchemaVersion || rec.TS == "" {
		t.Errorf("v/ts must still be set: %+v", rec)
	}
}

func TestLinuxProviderMemPeakInProcessFallback(t *testing.T) {
	cgroupRoot := t.TempDir()
	// cpu.stat + memory.current, no memory.peak → in-process running max.
	writeFixture(t, filepath.Join(cgroupRoot, "memory.current"), "1000000\n")
	prov := NewLinuxProvider(LinuxOptions{
		CgroupRoot: cgroupRoot,
		ProcRoot:   t.TempDir(),
		WorkDir:    t.TempDir(),
	})
	first := prov.Sample(time.Now().UTC())
	if first.MemPeak != 1000000 {
		t.Errorf("peak = %d, want 1000000", first.MemPeak)
	}
	writeFixture(t, filepath.Join(cgroupRoot, "memory.current"), "500000\n")
	second := prov.Sample(time.Now().UTC())
	if second.MemPeak != 1000000 {
		t.Errorf("peak = %d, want 1000000 (running max)", second.MemPeak)
	}
	writeFixture(t, filepath.Join(cgroupRoot, "memory.current"), "2000000\n")
	third := prov.Sample(time.Now().UTC())
	if third.MemPeak != 2000000 {
		t.Errorf("peak = %d, want 2000000", third.MemPeak)
	}
}

func TestCollectorAppendsOneLinePerSampleAndRetainsRing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metrics.jsonl")
	col, err := NewCollector(Options{
		Path:     path,
		Interval: 5 * time.Millisecond,
		RingSize: 3,
		Provider: NewLinuxProvider(LinuxOptions{
			CgroupRoot: filepath.Join(dir, "cgroup"),
			ProcRoot:   filepath.Join(dir, "proc"),
			WorkDir:    dir,
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	col.Start(ctx)
	defer col.Stop()

	deadline := time.Now().Add(5 * time.Second)
	for len(col.Snapshot()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// Drain a bit more, then snapshot.
	time.Sleep(20 * time.Millisecond)
	snap := col.Snapshot()
	if len(snap) < 2 {
		t.Fatalf("snapshot = %d records, want >= 2", len(snap))
	}
	if len(snap) > 3 {
		t.Fatalf("snapshot = %d records, want <= 3 (ring size)", len(snap))
	}

	// File content: every line parses as JSON with v set.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read metrics.jsonl: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		t.Fatalf("metrics.jsonl lines = %d, want >= 2", len(lines))
	}
	for _, ln := range lines {
		var decoded map[string]any
		if err := json.Unmarshal([]byte(ln), &decoded); err != nil {
			t.Fatalf("line %q not valid JSON: %v", ln, err)
		}
		if decoded["v"] == nil {
			t.Errorf("line missing v: %s", ln)
		}
		if _, ok := decoded["ts"].(string); !ok {
			t.Errorf("line missing ts: %s", ln)
		}
	}

	// A record marshals to a single JSON line.
	rec := snap[0]
	b, err := rec.Line()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "\n") {
		t.Errorf("record line contains newline")
	}
}

func TestCollectorStopWritesFinalSample(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metrics.jsonl")
	col, err := NewCollector(Options{
		Path:     path,
		Interval: 50 * time.Millisecond,
		RingSize: 5,
		Provider: NewLinuxProvider(LinuxOptions{
			CgroupRoot: filepath.Join(dir, "cgroup"),
			ProcRoot:   filepath.Join(dir, "proc"),
			WorkDir:    dir,
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	col.Start(context.Background())
	time.Sleep(70 * time.Millisecond)
	col.Stop()
	col.Stop() // idempotent

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		t.Fatalf("metrics.jsonl lines = %d, want >= 2 (incl. final sample)", len(lines))
	}
	for _, ln := range lines {
		var decoded map[string]any
		if err := json.Unmarshal([]byte(ln), &decoded); err != nil {
			t.Fatalf("line %q not valid JSON: %v", ln, err)
		}
	}
}

// TestCollectorStartStopCycles exercises the done-channel lifecycle under
// -race: loop must close the channel it captured at spawn, never the c.done
// field (Stop resets it to nil concurrently). Regression test for the data
// race / close(nil) panic fixed by passing done into loop as a parameter.
func TestCollectorStartStopCycles(t *testing.T) {
	for i := 0; i < 20; i++ {
		dir := t.TempDir()
		col, err := NewCollector(Options{
			Path:     filepath.Join(dir, "metrics.jsonl"),
			Interval: time.Millisecond,
			RingSize: 8,
			Provider: NewLinuxProvider(LinuxOptions{
				CgroupRoot: filepath.Join(dir, "cgroup"),
				ProcRoot:   filepath.Join(dir, "proc"),
				WorkDir:    dir,
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		col.Start(ctx)
		time.Sleep(5 * time.Millisecond)
		// Stop must not deadlock on <-done: loop closes the captured channel.
		done := make(chan struct{})
		go func() {
			col.Stop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: Stop deadlocked waiting for loop to close done", i)
		}
		cancel()
	}
}

func TestRecordLineIsSingleLine(t *testing.T) {
	rec := Record{V: SchemaVersion, TS: time.Now().UTC().Format(time.RFC3339), CPUUsec: 1}
	b, err := rec.Line()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(string(b), '\n') {
		t.Errorf("record line contains newline")
	}
}
