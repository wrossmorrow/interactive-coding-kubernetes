package sessions

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"log"
	"os"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/workspace"
)

const (
	DefaultFlushInterval = 30 * time.Second
	DefaultMaxPartBytes  = 5 * 1024 * 1024
)

// Ref is the live pi session snapshot passed to Uploader operations.
type Ref struct {
	SessionID        string
	SessionKind      Kind
	Path             string
	State            map[string]any
	Stats            map[string]any
	Git              workspace.GitState
	Toolchain        string
	AgentEnvironment map[string]any
	AgentIdentity    string
	ClientHost       string
	// Metrics carries the flat resource samples collected by the caller (the
	// companion sampler) for this session. The samples are the full, stable
	// in-order history for the session (not just the delta since the last
	// flush): the uploader persists a folded-through sample index
	// (Metadata.MetricSamplesFolded) so the leading samples already folded
	// into ResourceSummary are skipped on re-fold, which stays idempotent
	// even across a re-join where the metrics object is thinned to at most
	// maxMetricSamples samples. Empty slice = no-op; the archive keeps
	// whatever was already on disk.
	Metrics []ResourceSample
	// PodGeneration is the hub-stamped sandbox generation the daemon
	// received via its spawn environment (SESSION_POD_GENERATION, issue
	// #923). The uploader echoes it onto the metadata flush so ingest can
	// identify flushes from a dead pod generation. 0 = unset/legacy.
	PodGeneration int64
}

// State is the per-session upload bookkeeping.
type State struct {
	SessionKey string
	Path       string
	LastOffset int64
	PartCount  int64
	HashHex    string
	Shipped    bool
	Status     Status
	Metadata   *Metadata
	// MetricSamples is the in-memory resource-sample buffer for this session,
	// re-seeded from the (thinned) sessions/<id>/metrics.jsonl.gz on hydrate
	// so pause/rejoin appends instead of replacing. Samples are retained
	// in full (dedupe is against the whole buffer); the stored object is
	// thinned separately (see writeMetricsLocked) so Metadata.ResourceSummary
	// stays cumulative even after the cap is exceeded. The buffer is a
	// display/dedupe view only; fold correctness across the hydrate boundary
	// is guaranteed by Metadata.MetricSamplesFolded, not by this buffer.
	MetricSamples []ResourceSample
	// LastFoldedCPUUsec / LastFoldedThrottledUsec are the cumulative resource
	// counters of the last sample folded into Metadata.ResourceSummary. They
	// are kept in State (not derived from the thinned display buffer) so
	// repeated flushes never double-count and never lose CPU time.
	LastFoldedCPUUsec       int64
	LastFoldedThrottledUsec int64
	HasFolded               bool
	hash                    hash.Hash
}

// Uploader ships pi session JSONL parts to a Store, tracking per-session byte
// offsets across pause/rejoin cycles and separating Pause (resumable, no
// _closed marker) from Close (finalized _closed marker + Compose).
type Uploader struct {
	store         Store
	flushInterval time.Duration
	maxPartBytes  int64
	source        func(context.Context) (*Ref, error)
	workDir       string // when set, flushes re-read git state live from this dir

	mu       sync.Mutex
	sessions map[string]*State

	cancel   context.CancelFunc
	loopDone chan struct{}
}

func NewUploader(store Store, flushInterval time.Duration, maxPartBytes int64, source func(context.Context) (*Ref, error)) *Uploader {
	if flushInterval <= 0 {
		flushInterval = DefaultFlushInterval
	}
	if maxPartBytes <= 0 {
		maxPartBytes = DefaultMaxPartBytes
	}
	return &Uploader{
		store:         store,
		flushInterval: flushInterval,
		maxPartBytes:  maxPartBytes,
		source:        source,
		sessions:      map[string]*State{},
	}
}

func (u *Uploader) Enabled() bool { return u.store != nil }

func (u *Uploader) SetSource(fn func(context.Context) (*Ref, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.source = fn
}

// SetWorkDir configures the directory the live git state (repo, branch, HEAD
// SHA) is re-read from on each flush. Callers pass the session's workDir so
// flushes do not rely solely on Ref-carried git state captured once at flush
// time. Empty disables the refresh.
func (u *Uploader) SetWorkDir(dir string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.workDir = dir
}

// StatusOf reports the current lifecycle status tracked for sessionKey.
func (u *Uploader) StatusOf(sessionKey string) Status {
	u.mu.Lock()
	defer u.mu.Unlock()
	if st, ok := u.sessions[sessionKey]; ok {
		return st.Status
	}
	return StatusActive
}

// IsClosed reports whether sessionKey has been explicitly closed.
func (u *Uploader) IsClosed(sessionKey string) bool {
	return u.StatusOf(sessionKey) == StatusClosed
}

// Hydrate initializes upload state for a resumed session from existing store
// metadata so LastOffset and PartCount resume where the previous run stopped
// instead of resetting to 0. If the session was paused or needs-attention, it
// transitions to active; closed sessions remain closed.
func (u *Uploader) Hydrate(ctx context.Context, sessionKey, localPath string) (*State, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.store == nil {
		return &State{SessionKey: sessionKey, Path: localPath, Status: StatusActive}, nil
	}
	st, err := u.ensureStateLocked(ctx, sessionKey, localPath, nil)
	if err != nil {
		return nil, err
	}
	if st.Status != StatusClosed {
		st.Status = StatusActive
		st.Metadata.Status = StatusActive
	}
	return cloneState(st), nil
}

// AdjustOffset updates the tracked byte offset for sessionKey after a local
// rehydration rewrite (e.g. RewriteSessionHeaderCWD) changes the prefix length,
// and re-seeds the running SHA-256 over the rewritten prefix.
func (u *Uploader) AdjustOffset(sessionKey string, offset int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if st, ok := u.sessions[sessionKey]; ok && offset >= 0 {
		st.LastOffset = offset
		st.Metadata.LastOffset = offset
		if st.Path != "" {
			if data, err := os.ReadFile(st.Path); err == nil && int64(len(data)) >= offset {
				st.hash = sha256.New()
				st.hash.Write(data[:offset])
				st.HashHex = hex.EncodeToString(st.hash.Sum(nil))
				st.Metadata.Hash = st.HashHex
			}
		}
	}
}

// RebaseResumedPrefix repairs the store's canonical stream after a resumed
// session's rehydration rewrite changed the local prefix length (the
// RewriteSessionHeaderCWD + AdjustOffset resume path; root cause of the
// stale-resumed-turn transcripts, issue #823). When the store already holds
// a compacted.jsonl.gz base LONGER than the rehydrated local prefix, every
// part the resumed run ships starts at a byte offset below the base length,
// and ReadRawJSONL's "part offsets below the compacted length are shadowed
// by the base" filter drops them — ReadTranscript then legitimately misses
// the resumed run's new turns (the hub-side turn-end staleness guard of
// issue #818 sees pre-resume text). Rebasing replaces the compacted base
// with the rehydrated local prefix — the authoritative transcript from this
// point on — deletes every stored part whose offset lands at/above the
// rebased base length (its bytes are already inside the prefix; leaving it
// would make ReadRawJSONL append them a second time), and re-seeds the
// tracked offset/hash state to the prefix length, so subsequent parts always
// start at offsets >= the new base length and are always fetched. No-op (and no writes) when no compacted
// object exists or the prefix is not shorter than it, because then the
// resumed run's part offsets cannot collide with the stored stream. Errors
// are returned to the caller, which logs and fails open (the resume must
// never die on a repair failure).
func (u *Uploader) RebaseResumedPrefix(ctx context.Context, sessionKey string) error {
	if !u.Enabled() {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	st, ok := u.sessions[sessionKey]
	if !ok || st.Path == "" {
		return nil
	}
	compacted, err := u.store.Get(ctx, CompactedKey(sessionKey))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil // no compacted base: offset collision is impossible
		}
		return fmt.Errorf("read compacted base for %s: %w", sessionKey, err)
	}
	base, err := gunzipAll(compacted)
	if err != nil {
		return fmt.Errorf("gunzip compacted base for %s: %w", sessionKey, err)
	}
	data, err := os.ReadFile(st.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read session file %s: %w", st.Path, err)
	}
	if len(data) == 0 {
		// A zero-byte local session file would satisfy "shorter than the
		// base" and rebase the canonical stream to empty, stranding every
		// part's bytes. Nothing to rebase: skip.
		return nil
	}
	if int64(len(data)) >= int64(len(base)) {
		return nil // prefix not shorter than the base: no offset collision
	}
	gz, err := GzipBytes(data)
	if err != nil {
		return fmt.Errorf("gzip rehydrated prefix for %s: %w", sessionKey, err)
	}
	// The rehydrated prefix (data) already contains the bytes of every stored
	// part (the local file was read back via ReadRawJSONL, which folds the
	// old base plus all at/above-base parts before the header rewrite). Parts
	// whose offset lands at/above the rebased base length are not shadowed by
	// ReadRawJSONL's "offset < baseLen" filter and would be appended a second
	// time (duplicating their lines in ReadTranscript), and a later hub-side
	// ComposeSession would fold them behind the base and bake the duplicates
	// into compacted.jsonl.gz permanently — so they must be dropped, mirroring
	// compactClosedStream's compose-then-delete discipline.
	if rb, ok := u.store.(Rebaser); ok {
		// Real deployment: pi-sessiond talks to the hub via HTTPStore, and the
		// hub exposes no DELETE route for objects, so the fallback Put +
		// per-part-Delete sequence would leave every shadowed part in place
		// (each delete fails and is only logged). Use the store's Rebaser
		// capability instead: HTTPStore hands the new base to the hub's
		// /internal/sessions/{id}/rebase endpoint, which swaps the base and
		// deletes the shadowed parts atomically under the same state lock
		// that serializes the hub-side compose paths, so no compose can
		// observe (and bake in) the intermediate state.
		if err := rb.RebaseBase(ctx, CompactedKey(sessionKey), gz); err != nil {
			return fmt.Errorf("rebase compacted base for %s: %w", sessionKey, err)
		}
	} else {
		// Local stores without a Rebaser (DirStore/GCSStore: tests, local
		// dev) get the explicit sequence. The base Put deliberately precedes
		// the delete loop: a failure in between leaves transiently duplicated
		// lines for concurrent readers (visible and logged), while the reverse
		// order could strand the tail bytes inside the parts the loop deletes
		// before the new base lands. Deleting the parts cannot strand their
		// bytes: the base written above already carries them, and
		// ComposeSession folds an existing compacted base as its first compose
		// source, so every close/finalize recompose preserves them.
		// Failures are logged (a leftover shadowed part would duplicate lines
		// on every subsequent read and a later compose could bake it in), but
		// the resume still fails open: like the rest of the resume path this
		// cleanup is best-effort.
		if err := u.store.Put(ctx, CompactedKey(sessionKey), gz, PartContentType); err != nil {
			return fmt.Errorf("rebase compacted base for %s: %w", sessionKey, err)
		}
		keys, listErr := u.store.List(ctx, PartsPrefix(sessionKey))
		if listErr != nil {
			log.Printf("session %s: rebase could not list parts to drop shadowed tails: %v", sessionKey, listErr)
		} else {
			for _, k := range keys {
				if off, ok := ParsePartOffset(k); ok && off >= int64(len(data)) {
					if err := u.store.Delete(ctx, k); err != nil {
						log.Printf("session %s: rebase delete of shadowed part %s failed (duplicate transcript lines possible): %v", sessionKey, k, err)
					}
				}
			}
		}
	}
	st.LastOffset = int64(len(data))
	st.hash = sha256.New()
	st.hash.Write(data)
	st.HashHex = hex.EncodeToString(st.hash.Sum(nil))
	if st.Metadata != nil {
		st.Metadata.LastOffset = st.LastOffset
		st.Metadata.Hash = st.HashHex
	}
	return nil
}

// Start begins the periodic flush loop and returns a stop function.
func (u *Uploader) Start(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	u.cancel = cancel
	u.loopDone = make(chan struct{})
	go func() {
		defer close(u.loopDone)
		t := time.NewTicker(u.flushInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				u.tick(ctx)
			}
		}
	}()
	return func() { cancel(); <-u.loopDone }
}

// Stop halts the periodic flush loop.
func (u *Uploader) Stop() {
	if u.cancel != nil {
		u.cancel()
	}
	if u.loopDone != nil {
		<-u.loopDone
	}
}

// Flush ships any new complete JSONL lines for ref since LastOffset.
func (u *Uploader) Flush(ctx context.Context, ref *Ref) (*State, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	key := sessionKeyFromRef(ref)
	if u.store == nil {
		return &State{SessionKey: key, Path: ref.Path, Status: StatusActive}, nil
	}
	st, err := u.ensureStateLocked(ctx, key, ref.Path, ref)
	if err != nil {
		return cloneState(st), err
	}
	st.Path = ref.Path
	if err := u.flushLocked(ctx, st); err != nil {
		return cloneState(st), err
	}
	u.updateMetaFromRef(ctx, st, ref)
	st.Metadata.LastOffset = st.LastOffset
	st.Metadata.PartCount = st.PartCount
	st.Metadata.Hash = st.HashHex
	st.Metadata.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	// Re-assert active from any in-flight state, but preserve paused: a
	// concurrent Pause writes status=paused and stops the ticker, and a
	// flush that interleaves with it (e.g. the turn-end pre-flush, issue
	// #629) must not clobber it back to active. This guard lives under u.mu
	// so there is no check-then-act gap. Resuming from paused stays the
	// job of Hydrate on the rejoined daemon.
	if st.Status != StatusClosed && st.Status != StatusPaused {
		st.Status = StatusActive
		st.Metadata.Status = StatusActive
	}
	if err := u.writeMetricsLocked(ctx, st, ref); err != nil {
		return cloneState(st), err
	}
	if err := u.putMetadataLocked(ctx, st); err != nil {
		return cloneState(st), err
	}
	return cloneState(st), nil
}

// Pause flushes pending JSONL lines and writes status="paused" to metadata.json
// without writing _closed, so the session can be browsed at $0 and rejoined later.
func (u *Uploader) Pause(ctx context.Context, ref *Ref) (*State, error) {
	u.Stop()
	u.mu.Lock()
	defer u.mu.Unlock()
	key := sessionKeyFromRef(ref)
	if u.store == nil {
		return &State{SessionKey: key, Path: ref.Path, Status: StatusPaused}, nil
	}
	st, err := u.ensureStateLocked(ctx, key, ref.Path, ref)
	if err != nil {
		return cloneState(st), err
	}
	if st.Status == StatusClosed {
		return cloneState(st), nil
	}
	st.Path = ref.Path
	flushErr := u.flushLocked(ctx, st)
	u.updateMetaFromRef(ctx, st, ref)
	st.Status = StatusPaused
	st.Metadata.Status = StatusPaused
	st.Metadata.LastOffset = st.LastOffset
	st.Metadata.PartCount = st.PartCount
	st.Metadata.Hash = st.HashHex
	st.Metadata.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	if err := u.writeMetricsLocked(ctx, st, ref); err != nil {
		return cloneState(st), err
	}
	if err := u.putMetadataLocked(ctx, st); err != nil {
		return cloneState(st), err
	}
	return cloneState(st), flushErr
}

// CloseSession finalizes a session: flushes pending lines, writes metadata.json
// with status="closed", writes _closed, and runs Store.Compose into compacted.jsonl.gz.
func (u *Uploader) CloseSession(ctx context.Context, ref *Ref, endReason string) (*State, error) {
	u.Stop()
	u.mu.Lock()
	defer u.mu.Unlock()
	key := sessionKeyFromRef(ref)
	if u.store == nil {
		return &State{SessionKey: key, Path: ref.Path, Status: StatusClosed}, nil
	}
	st, err := u.ensureStateLocked(ctx, key, ref.Path, ref)
	if err != nil {
		return cloneState(st), err
	}
	st.Path = ref.Path
	flushErr := u.flushLocked(ctx, st)
	u.updateMetaFromRef(ctx, st, ref)

	now := time.Now().UTC().Format(time.RFC3339)
	st.Status = StatusClosed
	st.Metadata.Status = StatusClosed
	st.Metadata.LastOffset = st.LastOffset
	st.Metadata.PartCount = st.PartCount
	st.Metadata.Hash = st.HashHex
	st.Metadata.UpdatedAt = now
	st.Metadata.EndedAt = now
	st.Metadata.EndReason = endReason
	if err := u.writeMetricsLocked(ctx, st, ref); err != nil {
		return cloneState(st), err
	}
	if err := u.putMetadataLocked(ctx, st); err != nil {
		return cloneState(st), err
	}

	rep := ClosedReport{
		Status:      "ok",
		FinalOffset: st.LastOffset,
		PartCount:   st.PartCount,
		Hash:        st.HashHex,
	}
	if flushErr != nil {
		rep.Status = "error"
		rep.Error = flushErr.Error()
	}
	cb, err := json.Marshal(rep)
	if err != nil {
		return cloneState(st), err
	}
	if err := u.store.Put(ctx, ClosedKey(key), cb, JSONContentType); err != nil {
		return cloneState(st), fmt.Errorf("write _closed for %s: %w", key, err)
	}
	if err := ComposeSession(ctx, u.store, key); err != nil {
		log.Printf("session %s compose warning: %v", key, err)
	}
	return cloneState(st), flushErr
}

func (u *Uploader) ensureStateLocked(ctx context.Context, key, path string, ref *Ref) (*State, error) {
	if st, ok := u.sessions[key]; ok {
		return st, nil
	}
	st := &State{
		SessionKey: key,
		Path:       path,
		Status:     StatusActive,
		hash:       sha256.New(),
		Metadata: &Metadata{
			SessionID:   key,
			SessionKind: KindInteractive,
			Status:      StatusActive,
			StartedAt:   time.Now().UTC().Format(time.RFC3339),
		},
	}

	if existing, err := u.store.Get(ctx, MetadataKey(key)); err == nil {
		var meta Metadata
		if err := json.Unmarshal(existing, &meta); err == nil {
			if meta.SessionID == "" {
				meta.SessionID = key
			}
			if meta.SessionKind == "" {
				meta.SessionKind = KindInteractive
			}
			st.Metadata = &meta
			st.LastOffset = meta.LastOffset
			st.PartCount = meta.PartCount
			st.HashHex = meta.Hash
			if meta.Status != "" {
				st.Status = meta.Status
			}
		}
	}

	if existing, err := u.store.Get(ctx, ClosedKey(key)); err == nil {
		var cr ClosedReport
		if err := json.Unmarshal(existing, &cr); err == nil {
			st.Status = StatusClosed
			st.Metadata.Status = StatusClosed
		}
	}

	// Re-seed the resource-sample buffer from the archived metrics object so
	// pause/rejoin and hub re-attach append, never truncate. A corrupt or
	// unreadable metrics object is non-fatal; the buffer starts empty.
	if buffered, err := ReadMetrics(ctx, u.store, key); err != nil {
		log.Printf("session %s: ignoring unreadable metrics object: %v", key, err)
	} else {
		st.MetricSamples = buffered
	}
	// A hydrate that seeds a display buffer but carries no persisted roll-up
	// (legacy metadata) backfills the summary from the buffer; a persisted
	// cumulative roll-up is authoritative and is never overwritten.
	if st.Metadata != nil && st.Metadata.ResourceSummary == nil && len(st.MetricSamples) > 0 {
		st.Metadata.ResourceSummary = SummarizeResourceSamples(st.MetricSamples)
	}

	// Re-seed running sha256 over the already-shipped prefix of localPath if present
	// so HashHex stays accurate across pause/rejoin cycles.
	if path != "" && st.LastOffset > 0 {
		if data, err := os.ReadFile(path); err == nil && int64(len(data)) >= st.LastOffset {
			st.hash.Write(data[:st.LastOffset])
			st.HashHex = hex.EncodeToString(st.hash.Sum(nil))
		}
	}

	if ref != nil {
		u.updateMetaFromRef(ctx, st, ref)
	}
	u.sessions[key] = st
	return st, nil
}

// refreshGitState re-reads repo/branch/HEAD SHA live from the configured work
// directory and overwrites the corresponding metadata fields. Analyst sessions
// are skipped (zero repo access). Detached HEAD is ignored for the branch
// (the previous branch is retained) while the sha still updates. Returns true
// when the live state was applied.
func (u *Uploader) refreshGitState(ctx context.Context, st *State, ref *Ref) bool {
	if u.workDir == "" || ref == nil || st == nil || st.Metadata == nil {
		return false
	}
	if ref.SessionKind == KindAnalyst {
		return false
	}
	gs := workspace.Inspect(ctx, u.workDir)
	if gs.Repo == "" && gs.Branch == "" && gs.HeadSHA == "" {
		return false
	}
	if gs.Repo != "" {
		st.Metadata.Repo = gs.Repo
	}
	if gs.Branch != "" {
		st.Metadata.Branch = gs.Branch
	}
	if gs.HeadSHA != "" {
		st.Metadata.HeadSHA = gs.HeadSHA
	}
	return true
}

func (u *Uploader) updateMetaFromRef(ctx context.Context, st *State, ref *Ref) {
	if ref == nil || st.Metadata == nil {
		return
	}
	gitRefreshed := u.refreshGitState(ctx, st, ref)
	m := st.Metadata
	if ref.SessionKind != "" {
		m.SessionKind = ref.SessionKind
	}
	if name := SessionNameFromState(ref.State); name != "" {
		m.SessionName = name
	}
	if !gitRefreshed {
		if ref.Git.Repo != "" {
			m.Repo = ref.Git.Repo
		}
		if ref.Git.Branch != "" {
			m.Branch = ref.Git.Branch
		}
		if ref.Git.HeadSHA != "" {
			m.HeadSHA = ref.Git.HeadSHA
		}
	}
	if ref.Toolchain != "" {
		m.Toolchain = ref.Toolchain
	}
	// Echo the hub-stamped pod generation (issue #923) so the hub can tell
	// which sandbox generation a flush describes. 0 (unset/legacy) never
	// overwrites a generation hydrated from the persisted metadata.
	if ref.PodGeneration > 0 {
		m.PodGeneration = ref.PodGeneration
	}
	if len(ref.AgentEnvironment) > 0 {
		m.AgentEnvironment = ref.AgentEnvironment
	}
	if mc := ModelConfigFromState(ref.State); len(mc) > 0 {
		m.ModelConfig = mc
	}
	if ref.AgentIdentity != "" {
		m.AgentIdentity = ref.AgentIdentity
	}
	if ref.ClientHost != "" {
		m.ClientHost = ref.ClientHost
	}
	if ref.Stats != nil {
		if tk := TokensFromStats(ref.Stats); len(tk) > 0 {
			m.Tokens = tk
		}
		if tc := ToolCallsFromStats(ref.Stats); tc > 0 {
			m.ToolCalls = tc
		}
		if mc := MessageCountsFromStats(ref.Stats); len(mc) > 0 {
			m.MessageCounts = mc
		}
	}
}

// writeMetricsLocked folds ref.Metrics into the session's sample buffer,
// rewrites sessions/<id>/metrics.jsonl.gz with the thinned display buffer, and
// accumulates Metadata.ResourceSummary before metadata.json is persisted. The
// cumulative roll-up is accumulated from the newly folded samples only and is
// never derived from the thinned object, so it cannot regress when the cap is
// exceeded.
//
// ref.Metrics carries the full in-order sample history for the session, so
// the leading Metadata.MetricSamplesFolded samples have already been folded
// and are skipped (identity dedupe against the in-memory buffer remains as a
// second guard for retained samples). This keeps the cumulative roll-up from
// double-counting samples that were thinned out of the stored object across a
// re-join.
//
// Samples carry monotonic cumulative cpu_usec / throttled_usec counters, so
// the roll-up delta-folds each sample against the cumulative counter of the
// sample preceding it (the last folded counter tracked on State for the
// first sample of a fold batch). A counter reset (e.g. new container after a
// pause/rejoin) contributes the current sample's full value as a new
// monotonic segment.
func (u *Uploader) writeMetricsLocked(ctx context.Context, st *State, ref *Ref) error {
	if ref == nil || len(ref.Metrics) == 0 {
		return nil
	}
	start := 0
	if st.Metadata != nil && st.Metadata.MetricSamplesFolded > 0 && st.Metadata.MetricSamplesFolded <= len(ref.Metrics) {
		start = st.Metadata.MetricSamplesFolded
	}
	// Track each newly folded sample alongside the cumulative counter of the
	// sample immediately preceding it in history so each batch stays correct
	// across repeated flushes and thinning.
	type foldTask struct {
		sample    ResourceSample
		prevCPU   int64
		prevThr   int64
		prevValid bool
	}
	var tasks []foldTask
	for i := start; i < len(ref.Metrics); i++ {
		sample := ref.Metrics[i]
		mergeMetricTags(&sample, st.Metadata)
		if bufferContainsSample(st.MetricSamples, sample) {
			continue // identical sample already folded (e.g. Flush then CloseSession on the same ref)
		}
		st.MetricSamples = append(st.MetricSamples, sample)
		t := foldTask{sample: sample}
		if i > 0 {
			t.prevCPU, t.prevThr = ref.Metrics[i-1].CPUUsec, ref.Metrics[i-1].ThrottledUsec
			t.prevValid = true
		} else if st.HasFolded {
			t.prevCPU, t.prevThr = st.LastFoldedCPUUsec, st.LastFoldedThrottledUsec
			t.prevValid = true
		}
		tasks = append(tasks, t)
	}
	if st.Metadata != nil {
		st.Metadata.MetricSamplesFolded = len(ref.Metrics)
	}
	if len(tasks) > 0 && st.Metadata != nil {
		folded := make([]ResourceSample, 0, len(tasks))
		for _, t := range tasks {
			folded = append(folded, t.sample)
		}
		baseline := tasks[0]
		st.Metadata.ResourceSummary = foldResourceSamples(st.Metadata.ResourceSummary, folded, baseline.prevCPU, baseline.prevThr, baseline.prevValid)
		last := tasks[len(tasks)-1].sample
		st.LastFoldedCPUUsec = last.CPUUsec
		st.LastFoldedThrottledUsec = last.ThrottledUsec
		st.HasFolded = true
	}
	if err := WriteMetrics(ctx, u.store, st.SessionKey, thinMetricSamples(st.MetricSamples, maxMetricSamples)); err != nil {
		return err
	}
	return nil
}

func (u *Uploader) putMetadataLocked(ctx context.Context, st *State) error {
	b, err := json.MarshalIndent(st.Metadata, "", "  ")
	if err != nil {
		return err
	}
	if err := u.store.Put(ctx, MetadataKey(st.SessionKey), append(b, '\n'), JSONContentType); err != nil {
		return fmt.Errorf("write metadata %s: %w", MetadataKey(st.SessionKey), err)
	}
	return nil
}

func (u *Uploader) tick(ctx context.Context) {
	if !u.Enabled() {
		return
	}
	u.mu.Lock()
	src := u.source
	u.mu.Unlock()
	if src == nil {
		return
	}
	ref, err := src(ctx)
	if err != nil || ref == nil || ref.Path == "" {
		return
	}
	if _, err := u.Flush(ctx, ref); err != nil {
		log.Printf("session upload flush failed for %s: %v", ref.Path, err)
	}
}

func (u *Uploader) flushLocked(ctx context.Context, st *State) error {
	st.Shipped = false
	if st.Path == "" {
		return nil
	}
	data, err := os.ReadFile(st.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read session file %s: %w", st.Path, err)
	}
	if int64(len(data)) < st.LastOffset {
		return fmt.Errorf("session file shrank from offset %d to %d", st.LastOffset, len(data))
	}
	end := endOffset(data, st.LastOffset)
	if end <= st.LastOffset {
		return nil
	}
	content := data[st.LastOffset:end]
	rest := content
	partStart := st.LastOffset
	var part []byte
	shippedAny := false
	for len(rest) > 0 {
		var line []byte
		if idx := bytes.IndexByte(rest, '\n'); idx >= 0 {
			line = rest[:idx+1]
			rest = rest[idx+1:]
		} else {
			line = rest
			rest = nil
		}
		if len(part) > 0 && int64(len(part))+int64(len(line)) > u.maxPartBytes {
			if err := u.ship(ctx, st, part, partStart); err != nil {
				return err
			}
			shippedAny = true
			part = nil
			partStart = st.LastOffset
		}
		if len(part) == 0 && int64(len(line)) > u.maxPartBytes {
			if err := u.ship(ctx, st, line, partStart); err != nil {
				return err
			}
			shippedAny = true
			partStart = st.LastOffset
			continue
		}
		part = append(part, line...)
	}
	if len(part) > 0 {
		if err := u.ship(ctx, st, part, partStart); err != nil {
			return err
		}
		shippedAny = true
	}
	st.Shipped = shippedAny
	return nil
}

func (u *Uploader) ship(ctx context.Context, st *State, part []byte, partStart int64) error {
	key := PartKey(st.SessionKey, partStart)
	gz, err := GzipBytes(part)
	if err != nil {
		return fmt.Errorf("gzip part %s: %w", key, err)
	}
	if err := u.store.Put(ctx, key, gz, PartContentType); err != nil {
		return fmt.Errorf("upload part %s: %w", key, err)
	}
	st.hash.Write(part)
	st.HashHex = hex.EncodeToString(st.hash.Sum(nil))
	st.PartCount++
	st.LastOffset = partStart + int64(len(part))
	st.Shipped = true
	return nil
}

func endOffset(data []byte, from int64) int64 {
	start := int(from)
	if start > len(data) {
		return from
	}
	idx := bytes.LastIndexByte(data[start:], '\n')
	if idx < 0 {
		return from
	}
	return int64(start + idx + 1)
}

func sessionKeyFromRef(ref *Ref) string {
	if ref == nil {
		return ""
	}
	if ref.SessionID != "" {
		return ref.SessionID
	}
	return SessionIDFromFile(ref.Path)
}

func cloneState(st *State) *State {
	if st == nil {
		return nil
	}
	cp := *st
	if st.Metadata != nil {
		m := *st.Metadata
		if st.Metadata.ResourceSummary != nil {
			rs := *st.Metadata.ResourceSummary
			m.ResourceSummary = &rs
		}
		cp.Metadata = &m
	}
	if len(st.MetricSamples) > 0 {
		cp.MetricSamples = make([]ResourceSample, len(st.MetricSamples))
		copy(cp.MetricSamples, st.MetricSamples)
	}
	cp.LastFoldedCPUUsec = st.LastFoldedCPUUsec
	cp.LastFoldedThrottledUsec = st.LastFoldedThrottledUsec
	cp.HasFolded = st.HasFolded
	return &cp
}

// GzipBytes compresses b using standard RFC 1952 gzip framing.
func GzipBytes(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// SessionNameFromState reads the human-readable session name from get_state.
func SessionNameFromState(state map[string]any) string {
	if state == nil {
		return ""
	}
	if v, ok := state["sessionName"].(string); ok {
		return v
	}
	if v, ok := state["name"].(string); ok {
		return v
	}
	return ""
}

// ModelConfigFromState reads provider/model settings out of get_state.
func ModelConfigFromState(state map[string]any) map[string]any {
	mc := map[string]any{}
	if state == nil {
		return mc
	}
	if v, ok := state["model"].(map[string]any); ok {
		if provider, ok := v["provider"].(string); ok {
			mc["provider"] = provider
		}
		if id, ok := v["modelId"].(string); ok {
			mc["modelId"] = id
		}
		if id, ok := v["id"].(string); ok {
			mc["modelId"] = id
		}
		for _, k := range []string{"contextWindow", "maxTokens", "baseUrl"} {
			if val, ok := v[k]; ok {
				mc[k] = val
			}
		}
	}
	// get_state (and fake-pi) report the live thinking level at the top level;
	// carrying it keeps daemon flushes from dropping a hub-written
	// thinkingLevel and reflects mid-session set_thinking_level changes.
	if lvl, ok := state["thinkingLevel"].(string); ok && lvl != "" {
		mc["thinkingLevel"] = lvl
	}
	return mc
}

// TokensFromStats extracts token totals from get_session_stats.
func TokensFromStats(stats map[string]any) map[string]any {
	tokens := map[string]any{}
	if stats == nil {
		return tokens
	}
	if v, ok := stats["tokens"].(map[string]any); ok {
		for k, val := range v {
			tokens[k] = val
		}
	}
	return tokens
}

// ToolCallsFromStats extracts the tool-call total from get_session_stats.
func ToolCallsFromStats(stats map[string]any) int64 {
	if stats == nil {
		return 0
	}
	switch v := stats["toolCalls"].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
	}
	return 0
}

// MessageCountsFromStats extracts per-role message counts from get_session_stats.
func MessageCountsFromStats(stats map[string]any) map[string]any {
	counts := map[string]any{}
	if stats == nil {
		return counts
	}
	for _, k := range []string{"userMessages", "assistantMessages", "toolCalls", "toolResults", "totalMessages"} {
		switch v := stats[k].(type) {
		case float64:
			counts[k] = int64(v)
		case int64:
			counts[k] = v
		case json.Number:
			if i, err := v.Int64(); err == nil {
				counts[k] = i
			}
		}
	}
	return counts
}
