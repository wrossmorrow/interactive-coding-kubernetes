package telemetry

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// userHZ is the Linux clock ticks-per-second rate used by /proc/<pid>/stat.
const userHZ = 100

// LinuxOptions configures a LinuxProvider. The paths are only fixed so tests
// can substitute fixtures; on a real host the defaults apply.
type LinuxOptions struct {
	// CgroupRoot is the cgroup v2 mount root (default /sys/fs/cgroup).
	CgroupRoot string
	// ProcRoot is the /proc mount root (default /proc).
	ProcRoot string
	// WorkDir is the statfs target (default ".").
	WorkDir string
	// TopN caps the top_procs entries per sample (default DefaultTopN).
	TopN int
	// MemPeakOverride forces a fixed memory peak; used by tests.
	// Zero means "read memory.peak, else fall back to in-process max".
	MemPeakOverride int64
}

// LinuxProvider samples the calling container's cgroup and pid namespace.
// It never returns an error from Sample: missing/unparseable files yield
// zero-valued fields so records are always emitted.
type LinuxProvider struct {
	cfg LinuxOptions

	mu      sync.Mutex
	prev    map[uint32]int64 // pid -> accumulated cpu usec
	relpeak int64            // in-process running max mem_bytes
}

// NewLinuxProvider builds a LinuxProvider with the given options.
func NewLinuxProvider(o LinuxOptions) *LinuxProvider {
	if o.CgroupRoot == "" {
		o.CgroupRoot = "/sys/fs/cgroup"
	}
	if o.ProcRoot == "" {
		o.ProcRoot = "/proc"
	}
	if o.WorkDir == "" {
		o.WorkDir = "."
	}
	if o.TopN <= 0 {
		o.TopN = DefaultTopN
	}
	return &LinuxProvider{
		cfg:  o,
		prev: map[uint32]int64{},
	}
}

// Sample reads every available source and returns one flat Record. Missing
// files do not fail the sample — the affected field is zeroed (or omitted
// for top_procs).
func (l *LinuxProvider) Sample(ts time.Time) Record {
	rec := Record{V: SchemaVersion, TS: ts.UTC().Format(time.RFC3339)}

	root := l.cfg.CgroupRoot
	// cgroup v2: cpu.stat / memory.current / memory.max / pids.current live at
	// the root. Fall back to cgroup v1 layout (<kind>/<file>) when the v2
	// root files are unreadable.
	cpus := readStatMap(filepath.Join(root, "cpu.stat"))
	if len(cpus) == 0 {
		// cgroup v1 fallback
		cpus = readStatMap(filepath.Join(root, "cpu", "cpu.stat"))
	}
	if u := cpus["usage_usec"]; u > 0 {
		rec.CPUUsec = u
	}
	if t := cpus["throttled_usec"]; t > 0 {
		rec.ThrottledUsec = t
	}

	rec.MemBytes = readIntFile(filepath.Join(root, "memory.current"))
	if rec.MemBytes == 0 {
		rec.MemBytes = readIntFile(filepath.Join(root, "memory", "memory.usage_in_bytes"))
	}
	max := strings.TrimSpace(readFile(filepath.Join(root, "memory.max")))
	if max == "" {
		max = strings.TrimSpace(readFile(filepath.Join(root, "memory", "memory.limit_in_bytes")))
	}
	if len(max) > 0 && max != "max" {
		if n, err := strconv.ParseInt(max, 10, 64); err == nil && n < (1<<60) {
			// v1 "unlimited" sentinel (~9.2e18) is treated as unknown.
			rec.MemLimit = n
		}
	}
	peak := readIntFile(filepath.Join(root, "memory.peak"))
	if l.cfg.MemPeakOverride != 0 {
		peak = l.cfg.MemPeakOverride
	}
	if peak == 0 {
		l.mu.Lock()
		if rec.MemBytes > l.relpeak {
			l.relpeak = rec.MemBytes
		}
		peak = l.relpeak
		l.mu.Unlock()
	}
	rec.MemPeak = peak

	rec.Pids = int(readIntFile(filepath.Join(root, "pids.current")))
	if rec.Pids == 0 {
		rec.Pids = int(readIntFile(filepath.Join(root, "pids", "pids.current")))
	}

	rec.Threads = l.threadCount()

	rec.DiskUsed, rec.DiskLimit = statfsDisk(l.cfg.WorkDir)

	rec.TopProcs = l.topProcs()

	return rec
}

type procSample struct {
	name string
	cpu  int64
	mem  int64
}

// threadCount counts the entries in /proc/self/task (own threads).
func (l *LinuxProvider) threadCount() int {
	entries, err := os.ReadDir(filepath.Join(l.cfg.ProcRoot, "self", "task"))
	if err != nil {
		return 0
	}
	return len(entries)
}

// topProcs walks /proc for numeric pids, computes CPU time deltas since the
// previous sample, and returns the top-N by delta (most-recent first,
// ties broken by pid).
func (l *LinuxProvider) topProcs() []ProcStat {
	entries, err := os.ReadDir(l.cfg.ProcRoot)
	if err != nil {
		return nil
	}
	cur := map[uint32]procSample{}
	for _, e := range entries {
		if !e.IsDir() || !isAllDigits(e.Name()) {
			continue
		}
		pid, err := strconv.ParseUint(e.Name(), 10, 32)
		if err != nil {
			continue
		}
		dir := filepath.Join(l.cfg.ProcRoot, e.Name())
		name, ticks, ok := parseProcStat(readFile(filepath.Join(dir, "stat")))
		if !ok {
			continue
		}
		if name == "" {
			name = strings.TrimSpace(readFile(filepath.Join(dir, "comm")))
		}
		cur[uint32(pid)] = procSample{name, int64(ticks) * (1_000_000 / userHZ), parseVmRSS(readFile(filepath.Join(dir, "status")))}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	type entry struct {
		id    uint32
		delta int64
		name  string
		mem   int64
	}
	out := make([]entry, 0, len(cur))
	// First sample: delta equals cumulative total since the provider started.
	for pid, s := range cur {
		prev, seen := l.prev[pid]
		var delta int64
		if seen {
			delta = s.cpu - prev
			if delta < 0 {
				delta = 0 // counter wrapped or pid reused — report zero delta
			}
		} else {
			delta = s.cpu
		}
		if delta > 0 || !seen {
			out = append(out, entry{pid, delta, s.name, s.mem})
		}
		l.prev[pid] = s.cpu
	}
	// Drop pids that disappeared and keep the map bounded.
	for pid := range l.prev {
		if _, ok := cur[pid]; !ok {
			delete(l.prev, pid)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].delta != out[j].delta {
			return out[i].delta > out[j].delta
		}
		return out[i].id < out[j].id
	})
	res := make([]ProcStat, 0, len(out))
	for _, e := range out {
		if len(res) >= l.cfg.TopN {
			break
		}
		res = append(res, ProcStat{Name: e.name, CPUUsec: e.delta, MemBytes: e.mem})
	}
	return res
}

func readFile(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(b)
}

func readIntFile(path string) int64 {
	s := strings.TrimSpace(readFile(path))
	if s == "" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// readStatMap parses a "key value" file (cpu.stat) into a map.
func readStatMap(path string) map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(readFile(path), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		kv := strings.Fields(line)
		if len(kv) != 2 {
			continue
		}
		n, err := strconv.ParseInt(kv[1], 10, 64)
		if err != nil {
			continue
		}
		out[kv[0]] = n
	}
	return out
}

func statfsDisk(path string) (used, total int64) {
	if path == "" {
		return 0, 0
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0
	}
	bsize := int64(st.Bsize)
	total = int64(st.Blocks) * bsize
	used = (int64(st.Blocks) - int64(st.Bfree)) * bsize
	return used, total
}

func parseVmRSS(status string) int64 {
	for _, line := range strings.Split(status, "\n") {
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		f := strings.Fields(line)
		if len(f) >= 2 {
			kb, err := strconv.ParseInt(f[1], 10, 64)
			if err == nil {
				return kb * 1024
			}
		}
	}
	return 0
}

// parseProcStat extracts the command name and total clock ticks (utime+stime)
// from a /proc/<pid>/stat line. ok=false means the line is unusable.
func parseProcStat(data string) (name string, ticks uint64, ok bool) {
	start := strings.Index(data, "(")
	// comm may contain spaces/parens; split at the final ')'.
	i := strings.LastIndex(data, ")")
	if start < 0 || i <= start {
		return "", 0, false
	}
	name = data[start+1 : i]
	rest := strings.TrimSpace(data[i+1:])
	fields := strings.Fields(rest)
	if len(fields) < 13 {
		return name, 0, false
	}
	u, err1 := strconv.ParseUint(fields[11], 10, 32) // utime
	s, err2 := strconv.ParseUint(fields[12], 10, 32) // stime
	if err1 != nil || err2 != nil {
		return name, 0, false
	}
	return name, u + s, true
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
