// jobs.go holds the hub-owned Job model and JobStore (issue #793, Phase 1.1
// of docs/notes/job-store.md): the execution ledger that completes the hub's
// three-entity core alongside Task (TaskStore, what work is requested) and
// sessions (transcripts + telemetry). A Job is one provider-agnostic
// execution attempt — its lifecycle status (strictly monotonic
// queued → running → succeeded|failed|cancelled), verdict (Conclusion/
// Summary), and provider-specific coordinates (ExternalRef, mirrored in the
// promoted provider/external_id/attempt columns keyed by the partial unique
// index). This file lays down the model, the MemoryJobStore, and the
// PostgresJobStore with full behavioral parity. Storage only: the webhook
// and archive ingestion that writes the store lives in pkg/hub (issue
// #794), and a nil JobStore stays the fail-open unconfigured path.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// JobStatus is a monotonic execution lifecycle stage:
// queued → running → succeeded|failed|cancelled. The terminal states are
// succeeded, failed, and cancelled; stores reject any transition that moves
// backwards in that order (see checkJobStatusTransition).
type JobStatus string

// The Job lifecycle statuses.
const (
	JobStatusQueued    JobStatus = "queued"
	JobStatusRunning   JobStatus = "running"
	JobStatusSucceeded JobStatus = "succeeded"
	JobStatusFailed    JobStatus = "failed"
	JobStatusCancelled JobStatus = "cancelled"
)

// JobKind classifies what the execution did.
type JobKind string

// The Job kinds.
const (
	JobKindSolve   JobKind = "solve"
	JobKindReview  JobKind = "review"
	JobKindFix     JobKind = "fix"
	JobKindCI      JobKind = "ci"
	JobKindAudit   JobKind = "audit"
	JobKindRelease JobKind = "release"
	JobKindDeploy  JobKind = "deploy"
	JobKindOther   JobKind = "other"
)

// JobProvider identifies the execution backend.
type JobProvider string

// The known execution backends.
const (
	JobProviderGitHubActions JobProvider = "github_actions"
	JobProviderTekton        JobProvider = "tekton"
	JobProviderK8s           JobProvider = "k8s"
	JobProviderLocal         JobProvider = "local"
)

// JobExternalRef holds provider-specific execution coordinates (stored as
// JSONB, mirroring TaskExternalRef). RunID is the provider execution id (a
// numeric GitHub Actions run id, a Tekton PipelineRun name, a K8s Job UID);
// Attempt is the 1-based attempt (always >= 1 — GitHub Actions re-runs
// reuse the run id while incrementing run_attempt, while Tekton/K8s get a
// distinct id per retry; the (provider, repo, RunID, Attempt) key gives
// every backend the same immutable-row-per-attempt model).
type JobExternalRef struct {
	Provider string `json:"provider"`           // e.g. "github_actions"
	RunID    string `json:"run_id"`             // numeric GitHub run ID or Tekton/K8s UID
	Attempt  int    `json:"attempt"`            // 1-based attempt (always >= 1)
	Workflow string `json:"workflow,omitempty"` // workflow path/name or Pipeline name
	URL      string `json:"url,omitempty"`
	HeadSHA  string `json:"head_sha,omitempty"`
	// Ref is the git ref the execution ran on: the version-style tag name on
	// tag-triggered runs (workflow_run head_branch carries the tag), the
	// dispatch ref on a hub-dispatched ledger row, or the branch name
	// otherwise. Workflow-dispatch ledger rows carry no RunID (GitHub
	// answers 204 with no run object), so without Ref a dispatched run's
	// ref is recorded nowhere the ingestion path can read (issue
	// #926); empty when the ref is unknown. Ref keeps its git-ref meaning
	// and is never overloaded with the release tag (issue #933) — a
	// dispatch cut rides the tag in Tag instead.
	Ref string `json:"ref,omitempty"`
	// Tag is the release tag the execution was dispatched to cut: the
	// hub's dispatch-mode CutRelease stamps req.TagName here while Ref
	// carries the dispatch ref (TargetCommitish or the default branch),
	// so dispatch-cut releases are tag-attributable without overloading
	// Ref (issue #933). The webhook's fill-if-empty merge and the release
	// watch's tag correlation read it like Ref (Ref is the fallback for
	// rows written before this field); empty on every non-dispatch-cut
	// row and on Tag-less dispatch rows.
	Tag     string `json:"tag,omitempty"`
	TreeSHA string `json:"tree_sha,omitempty"` // optional test-proof git tree SHA
	// AdoptedAt is the RFC3339 timestamp of the workflow_run delivery that
	// adopted this run-id-less dispatch placeholder (its RunID is the
	// adopting run): the provenance of the run-id link (issue #945), so a
	// mis-attributed adoption is diagnosable after the fact instead of
	// looking like a clean cut. Empty on every row that was never adopted
	// (a re-run row, a rerun-ledger row, or a webhook-created row).
	AdoptedAt string `json:"adopted_at,omitempty"`
}

// Job is one hub-owned immutable-per-attempt execution record. ID is a
// UUIDv7 assigned by CreateJob/UpsertByExternalRef when empty. TaskID and
// SessionID are optional links (denormalized so ListJobsByTask never joins
// through sessions, and so non-session jobs — ci, release, deploy — can
// exist). Telemetry never lives here: token/CPU/memory fields stay
// exclusively on sessions, linked via SessionID.
type Job struct {
	ID          string          `json:"id"`                   // UUIDv7
	Repo        string          `json:"repo"`                 // owner/name
	TaskID      string          `json:"task_id,omitempty"`    // optional link to TaskStore
	SessionID   string          `json:"session_id,omitempty"` // optional link to sessions.Metadata
	Kind        JobKind         `json:"kind"`
	Status      JobStatus       `json:"status"`
	Conclusion  string          `json:"conclusion,omitempty"` // bottom-line verdict/outcome
	Summary     string          `json:"summary,omitempty"`    // short human-readable outcome summary
	Error       string          `json:"error,omitempty"`      // failure reason (machine detail)
	ExternalRef *JobExternalRef `json:"external_ref,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	EndedAt     *time.Time      `json:"ended_at,omitempty"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// ErrJobNotFound is returned by JobStore reads when no job exists for the
// given id or external ref (the Job analogue of ErrTaskNotFound).
var ErrJobNotFound = errors.New("state: job not found")

// ErrJobStatusRegression is returned by UpdateJob and UpsertByExternalRef
// when a mutation would move a job backwards in the lifecycle (errors wrap
// it with the from/to statuses; a repeated identical status is an allowed
// no-op).
var ErrJobStatusRegression = errors.New("state: job status regression")

// ErrJobConflict is returned when an insert collides on the natural key
// (provider, repo, external_id, attempt) enforced by the partial unique
// index from migrations/013_jobs.sql: Postgres maps that index's 23505
// violation to this error (a duplicate job id remains a raw primary-key
// error, per the CreateJob contract), and MemoryJobStore enforces the
// same key.
var ErrJobConflict = errors.New("state: job external ref conflict")

// ErrJobCreateVetoed is returned by UpsertByExternalRef when no row owns
// the natural key yet and the merge callback vetoes the insert on the
// create path (the one called with a nil existing) by returning this
// error: the store writes nothing and propagates it unchanged. It lets a
// caller drop a delivery that must never create a row (e.g. a gated no-op
// skipped workflow_run completion, issue #822) based on state observed
// inside the upsert's serialization section instead of a racy
// lookup-then-upsert.
var ErrJobCreateVetoed = errors.New("state: job create vetoed by merge")

// jobStatusRank is the monotonic lifecycle rank of s (queued 0, running 1,
// any terminal 2; -1 for a status outside the closed enum).
func jobStatusRank(s JobStatus) int {
	switch s {
	case JobStatusQueued:
		return 0
	case JobStatusRunning:
		return 1
	case JobStatusSucceeded, JobStatusFailed, JobStatusCancelled:
		return 2
	default:
		return -1
	}
}

// JobConclusionStaleQueued is the provisional conclusion the hub's
// stale-queued reaper (ReapStaleQueuedJobs, issue #831) stamps on queued
// rows it cancels when the run's real outcome was never delivered. Unlike
// a webhook/archive terminal conclusion it is not an observation of the
// run: a later lifecycle delivery may re-open such a row (see
// checkJobUpsertStatusTransition), so it never permanently records the
// run's outcome.
const JobConclusionStaleQueued = "stale_queued"

// JobIsStaleReaped reports whether j is a stale-queued reaper
// cancellation (ReapStaleQueuedJobs, issue #831): a provisional close
// with no terminal observation behind it, which the next lifecycle
// delivery for the run may re-open (the hub's mergeWorkflowRunJob
// re-open path and this guard's exemption in checkJobUpsertStatusTransition).
//
// The JobConclusionStaleQueued marker is the sole provenance of
// provisionalness — reaper cancellations are never inferred from the
// conclusion vocabulary. The reaper cancels a row in two shapes: it
// stamps the marker when the row's conclusion was empty or a provisional
// session outcome, but it preserves an existing verdict conclusion (a
// review session's verdict is authoritative and must survive). A
// cancelled verdict row is deliberately indistinguishable from a genuine
// webhook terminal delivery that advanced a verdict-bearing row to
// cancelled (enrichment stamps a verdict on a running row without
// touching the status, and the merge keeps the stored verdict over the
// delivery's "cancelled" conclusion), so verdict-preserved terminal rows
// are treated as immutable terminal observations like every other one —
// re-openable only while the explicit marker is on the row.
func JobIsStaleReaped(j *Job) bool {
	return j != nil && j.Status == JobStatusCancelled && j.Conclusion == JobConclusionStaleQueued
}

// checkJobUpsertStatusTransition guards the upsert merge path. Normally
// the merged status may not regress (checkJobStatusTransition), but a
// stale-queued reaper cancellation (see JobIsStaleReaped) is provisional
// — its real outcome was never observed — so the delivery's observed
// status is allowed to replace it.
func checkJobUpsertStatusTransition(existing, merged *Job) error {
	if JobIsStaleReaped(existing) {
		if jobStatusRank(merged.Status) < 0 {
			return fmt.Errorf("state: unknown job status %q", merged.Status)
		}
		return nil
	}
	return checkJobStatusTransition(existing.Status, merged.Status)
}

// checkJobStatusTransition reports whether moving a job from → to is a legal
// lifecycle step: strictly forward, or an identical repeated status (an
// idempotent webhook redelivery). Terminal → terminal with a different
// status (succeeded → failed) and any regression are ErrJobStatusRegression.
func checkJobStatusTransition(from, to JobStatus) error {
	if jobStatusRank(from) < 0 || jobStatusRank(to) < 0 {
		if jobStatusRank(to) < 0 {
			return fmt.Errorf("state: unknown job status %q", to)
		}
		return fmt.Errorf("state: unknown current job status %q", from)
	}
	if jobStatusRank(to) > jobStatusRank(from) || from == to {
		return nil
	}
	return fmt.Errorf("state: job status %q → %q is not monotonic: %w", from, to, ErrJobStatusRegression)
}

// JobStore is the hub-owned execution ledger (issue #793): CRUD over the
// Job entity keyed both by UUID id and by the provider natural key
// (provider, repo, external_id, attempt). Implementations hand out copies;
// callers may freely mutate what they get back.
//
// Implementations: MemoryJobStore (map-backed; tests and future non-
// Postgres deployments) and PostgresJobStore (shared --database-url pool;
// durable and multi-replica). A nil JobStore is the fail-open unconfigured
// path — no hub behavior changes while it is nil.
type JobStore interface {
	// CreateJob persists job. An empty job.ID is assigned a UUIDv7, and
	// empty timestamps are stamped with the current time (both written back
	// to job and returned). An id or an external-ref natural key that
	// already exists is an error (ErrJobConflict for the natural key, the
	// raw primary-key error for the id).
	CreateJob(ctx context.Context, job *Job) (*Job, error)
	// UpsertByExternalRef atomically insert-or-merges job keyed on
	// (provider, repo, external_id, attempt) — the idempotent webhook/
	// archive-ingest entry point. merge receives copies of the stored job
	// and the incoming job and returns the job to persist (nil is an
	// error). When no row owns the key yet, merge runs on the create path
	// with a nil existing, and the job it returns is inserted (id/
	// timestamps stamped like CreateJob); merge vetoes that insert by
	// returning ErrJobCreateVetoed, and the store writes nothing and
	// propagates the error. The merge result's ID must be empty or equal to
	// the stored id (or to the incoming id on the create path), and its
	// status must not regress (ErrJobStatusRegression otherwise). Concurrent
	// upserts on the same key serialize; a lost natural-key race surfaces
	// ErrJobConflict (a caller-supplied id colliding with another row is an
	// error, raw rather than ErrJobConflict, in both stores).
	UpsertByExternalRef(ctx context.Context, job *Job, merge func(existing, incoming *Job) (*Job, error)) (*Job, error)
	// GetJob returns a copy of the job for id, or ErrJobNotFound.
	GetJob(ctx context.Context, id string) (*Job, error)
	// LookupByExternalRef resolves the natural key back to its job. An
	// attempt >= 1 matches that exact attempt; attempt <= 0 falls back to
	// the latest attempt of (provider, repo, runID). ErrJobNotFound when no
	// job matches.
	LookupByExternalRef(ctx context.Context, provider, repo, runID string, attempt int) (*Job, error)
	// ListJobsByTask returns copies of every job for taskID, ordered
	// created_at ASC (ties by id).
	ListJobsByTask(ctx context.Context, taskID string) ([]Job, error)
	// ListJobsByRun returns copies of every job carrying the
	// (provider, repo, runID) natural key, ordered created_at ASC (ties by
	// id). Unlike ListJobsByRepo the query is run-scoped and unbounded by a
	// window, so callers never miss old attempts of a run on a busy repo.
	ListJobsByRun(ctx context.Context, provider, repo, runID string) ([]Job, error)
	// ListJobsByRepo returns copies of up to limit jobs of repo, ordered
	// created_at DESC (ties by id DESC). limit must be positive (the list
	// is bounded by design); a non-positive limit is an error.
	ListJobsByRepo(ctx context.Context, repo string, limit int) ([]Job, error)
	// ListJobsByRepoKinds returns copies of up to limit jobs of repo whose
	// kind is one of kinds, ordered created_at DESC (ties by id DESC),
	// further narrowed to created_at >= since when since is non-zero.
	// Unlike ListJobsByRepo the limit is applied AFTER the kind (and
	// cutoff) filters, so kind-scoped audit callers are never starved of
	// their rows by newer rows of other kinds in a busy repo. kinds must be
	// non-empty and limit must be positive; either violation is an error.
	ListJobsByRepoKinds(ctx context.Context, repo string, kinds []JobKind, since time.Time, limit int) ([]Job, error)
	// ListJobsQueuedOlderThan returns copies of up to limit jobs still in
	// JobStatusQueued whose updated_at is strictly before cutoff, ordered
	// updated_at ASC (ties by id ASC) — stalest first. It is the scan the
	// hub's stale-queued reaper (issue #831) uses to find rows a provider
	// never advanced past queued (e.g. an out-of-order webhook delivery
	// consumed the run's terminal observation before the queued placeholder
	// landed, so no future delivery will ever terminate the row). limit
	// must be positive (the scan is bounded by design); a non-positive
	// limit is an error.
	ListJobsQueuedOlderThan(ctx context.Context, cutoff time.Time, limit int) ([]Job, error)
	// UpdateJob atomically loads the job for id, runs fn under a
	// single serialization lock, and persists the job fn returns when it is
	// non-nil:
	//   - ErrJobNotFound when the job is absent (fn is not called);
	//   - an fn error → returned without persisting;
	//   - fn returning (nil, nil) → no persist, UpdateJob returns (nil, nil).
	// The returned job's ID must be empty or equal to id. The store stamps
	// UpdatedAt with the current time and preserves CreatedAt from the
	// stored row; the persisted status must not regress
	// (ErrJobStatusRegression).
	UpdateJob(ctx context.Context, id string, fn func(*Job) (*Job, error)) (*Job, error)
	// Close releases any resources held by the store.
	Close() error
}

// compile-time proof that both stores implement the interface.
var _ JobStore = (*MemoryJobStore)(nil)
var _ JobStore = (*PostgresJobStore)(nil)

// copyJob returns an independent copy of j (deep-copying the external-ref
// struct and the started/ended timestamps), so store internals can never be
// mutated through a handed-out value.
func copyJob(j Job) Job {
	out := j
	if j.ExternalRef != nil {
		ref := *j.ExternalRef
		out.ExternalRef = &ref
	}
	if j.StartedAt != nil {
		started := *j.StartedAt
		out.StartedAt = &started
	}
	if j.EndedAt != nil {
		ended := *j.EndedAt
		out.EndedAt = &ended
	}
	return out
}

// stampJob fills in the fields a persisted job must have (UUIDv7 id when
// empty, current time for zero timestamps, a 1-attempt floor on the
// external-ref attempt); both store implementations share this discipline.
func stampJob(job *Job) error {
	if job.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("state: generate job id: %w", err)
		}
		job.ID = id.String()
	}
	now := time.Now().UTC()
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	if job.UpdatedAt.IsZero() {
		job.UpdatedAt = now
	}
	if job.ExternalRef != nil && job.ExternalRef.Attempt < 1 {
		job.ExternalRef.Attempt = 1
	}
	return nil
}

// jobExternalKey is the natural-key identity of a job's external ref, the
// memory-store analogue of the (provider, repo, external_id, attempt)
// partial unique index. NUL-separated so no repo/run-id string can forge
// another key.
func jobExternalKey(provider, repo, runID string, attempt int) string {
	return provider + "\x00" + repo + "\x00" + runID + "\x00" + strconv.Itoa(attempt)
}

// jobRefKey projects a job's promoted external-ref columns into its natural
// key (an empty provider/runID yields the empty key — jobs without an
// external ref never collide).
func jobRefKey(j *Job) string {
	if j.ExternalRef == nil || j.ExternalRef.Provider == "" || j.ExternalRef.RunID == "" {
		return ""
	}
	return jobExternalKey(j.ExternalRef.Provider, j.Repo, j.ExternalRef.RunID, j.ExternalRef.Attempt)
}

// sortJobsByCreated orders jobs by created_at ASC, ties by id, matching the
// ORDER BY of ListJobsByTask.
func sortJobsByCreated(jobs []Job) {
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CreatedAt.Equal(jobs[j].CreatedAt) {
			return jobs[i].ID < jobs[j].ID
		}
		return jobs[i].CreatedAt.Before(jobs[j].CreatedAt)
	})
}

// sortJobsByCreatedDesc orders jobs by created_at DESC, ties by id DESC,
// matching the ORDER BY of ListJobsByRepo.
func sortJobsByCreatedDesc(jobs []Job) {
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CreatedAt.Equal(jobs[j].CreatedAt) {
			return jobs[i].ID > jobs[j].ID
		}
		return jobs[i].CreatedAt.After(jobs[j].CreatedAt)
	})
}

// sortJobsByUpdatedAsc orders jobs by updated_at ASC, ties by id, matching
// the ORDER BY of ListJobsQueuedOlderThan.
func sortJobsByUpdatedAsc(jobs []Job) {
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].UpdatedAt.Equal(jobs[j].UpdatedAt) {
			return jobs[i].ID < jobs[j].ID
		}
		return jobs[i].UpdatedAt.Before(jobs[j].UpdatedAt)
	})
}

// --- MemoryJobStore ---

// MemoryJobStore is the map-backed JobStore: mutex-guarded, copy-in/copy-
// out (callers never alias store internals), ErrJobNotFound for missing
// jobs, and the natural-key uniqueness the Postgres partial unique index
// enforces. It is the test double for the Postgres implementation and the
// no-database in-process path.
type MemoryJobStore struct {
	mu   sync.Mutex
	jobs map[string]Job
}

// NewMemoryJobStore creates an empty in-memory job store.
func NewMemoryJobStore() *MemoryJobStore {
	return &MemoryJobStore{jobs: map[string]Job{}}
}

// Close implements JobStore: no-op. MemoryJobStore runs no goroutines and
// holds no open handles.
func (s *MemoryJobStore) Close() error { return nil }

// CreateJob implements JobStore: assigns an id and timestamps when empty,
// stores a deep copy, and rejects a duplicate id or natural key.
func (s *MemoryJobStore) CreateJob(_ context.Context, job *Job) (*Job, error) {
	if job == nil {
		return nil, errors.New("state: CreateJob requires non-nil job")
	}
	if jobStatusRank(job.Status) < 0 {
		return nil, fmt.Errorf("state: unknown job status %q", job.Status)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[job.ID]; ok && job.ID != "" {
		return nil, fmt.Errorf("state: job %s already exists", job.ID)
	}
	if err := stampJob(job); err != nil {
		return nil, err
	}
	if key := jobRefKey(job); key != "" {
		for id := range s.jobs {
			stored := s.jobs[id]
			if jobRefKey(&stored) == key {
				return nil, fmt.Errorf("state: job %s/%s attempt %d: %w",
					job.ExternalRef.Provider, job.ExternalRef.RunID, job.ExternalRef.Attempt, ErrJobConflict)
			}
		}
	}
	s.jobs[job.ID] = copyJob(*job)
	cp := copyJob(*job)
	return &cp, nil
}

// UpsertByExternalRef implements JobStore: under the store mutex, an
// existing row for the natural key is loaded and merged via merge (the
// in-memory analogue of the Postgres store's advisory-lock transaction);
// an absent key runs merge on the create path with a nil existing and
// inserts the job merge returns (a merge returning ErrJobCreateVetoed
// drops the delivery with no row written). The merged status normally may
// not regress, except on a stale-queued reaper cancellation (see
// JobIsStaleReaped) whose provisional close may be re-opened to the
// delivery's observation.
func (s *MemoryJobStore) UpsertByExternalRef(_ context.Context, job *Job, merge func(existing, incoming *Job) (*Job, error)) (*Job, error) {
	if job == nil {
		return nil, errors.New("state: UpsertByExternalRef requires non-nil job")
	}
	if job.ExternalRef == nil || job.ExternalRef.Provider == "" || job.ExternalRef.RunID == "" {
		return nil, errors.New("state: UpsertByExternalRef requires an external_ref with provider and run_id")
	}
	if jobStatusRank(job.Status) < 0 {
		return nil, fmt.Errorf("state: unknown job status %q", job.Status)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if job.ExternalRef.Attempt < 1 {
		job.ExternalRef.Attempt = 1 // clamp like stampJob; the index stores >= 1
	}
	key := jobRefKey(job)
	var existing *Job
	for id := range s.jobs {
		stored := s.jobs[id]
		if jobRefKey(&stored) == key {
			cp := copyJob(stored)
			existing = &cp
			break
		}
	}
	if existing == nil {
		// Create path: merge runs with a nil existing inside this critical
		// section, so the caller's decision to insert — or veto the insert
		// with ErrJobCreateVetoed — is atomic with the upsert.
		incoming := copyJob(*job)
		merged, err := merge(nil, &incoming)
		if err != nil {
			return nil, err
		}
		if merged == nil {
			return nil, errors.New("state: job merge returned nil")
		}
		if merged.ID != "" && merged.ID != incoming.ID {
			return nil, fmt.Errorf("state: create result job id %q does not match %q", merged.ID, incoming.ID)
		}
		if jobStatusRank(merged.Status) < 0 {
			return nil, fmt.Errorf("state: unknown job status %q", merged.Status)
		}
		merged.ID = incoming.ID
		// A caller-supplied id that already belongs to another row is an
		// error (the memory analogue of Postgres' primary-key violation on
		// the insert path): never silently overwrite the unrelated job.
		if merged.ID != "" {
			if _, ok := s.jobs[merged.ID]; ok {
				return nil, fmt.Errorf("state: job %s already exists", merged.ID)
			}
		}
		if err := stampJob(merged); err != nil {
			return nil, err
		}
		s.jobs[merged.ID] = copyJob(*merged)
		cp := copyJob(*merged)
		return &cp, nil
	}
	incoming := copyJob(*job)
	merged, err := merge(existing, &incoming)
	if err != nil {
		return nil, err
	}
	if merged == nil {
		return nil, errors.New("state: job merge returned nil")
	}
	if merged.ID != "" && merged.ID != existing.ID {
		return nil, fmt.Errorf("state: merge result job id %q does not match %q", merged.ID, existing.ID)
	}
	if err := checkJobUpsertStatusTransition(existing, merged); err != nil {
		return nil, err
	}
	out := *merged
	out.ID = existing.ID
	out.CreatedAt = existing.CreatedAt // created_at is immutable
	out.UpdatedAt = time.Now().UTC()
	s.jobs[existing.ID] = copyJob(out)
	cp := copyJob(out)
	return &cp, nil
}

// GetJob implements JobStore: returns ErrJobNotFound for a missing id.
func (s *MemoryJobStore) GetJob(_ context.Context, id string) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil, ErrJobNotFound
	}
	cp := copyJob(j)
	return &cp, nil
}

// LookupByExternalRef implements JobStore: an exact-attempt match for
// attempt >= 1, the latest attempt otherwise; planner-scale job counts make
// the scan the memory analogue of the unique-index lookup.
func (s *MemoryJobStore) LookupByExternalRef(_ context.Context, provider, repo, runID string, attempt int) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best *Job
	for id := range s.jobs {
		j := s.jobs[id]
		if j.ExternalRef == nil || j.ExternalRef.Provider != provider || j.Repo != repo || j.ExternalRef.RunID != runID {
			continue
		}
		if attempt > 0 {
			if j.ExternalRef.Attempt == attempt {
				cp := copyJob(j)
				return &cp, nil
			}
			continue
		}
		if best == nil || j.ExternalRef.Attempt > best.ExternalRef.Attempt {
			cp := copyJob(j)
			best = &cp
		}
	}
	if best == nil {
		return nil, ErrJobNotFound
	}
	return best, nil
}

// ListJobsByTask implements JobStore: created_at ASC (ties by id), as copies.
func (s *MemoryJobStore) ListJobsByTask(_ context.Context, taskID string) ([]Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if j.TaskID == taskID {
			out = append(out, copyJob(j))
		}
	}
	sortJobsByCreated(out)
	return out, nil
}

// ListJobsByRun implements JobStore: every attempt of the
// (provider, repo, runID) run, created_at ASC (ties by id), as copies.
func (s *MemoryJobStore) ListJobsByRun(_ context.Context, provider, repo, runID string) ([]Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if j.ExternalRef == nil ||
			j.ExternalRef.Provider != provider ||
			j.Repo != repo ||
			j.ExternalRef.RunID != runID {
			continue
		}
		out = append(out, copyJob(j))
	}
	sortJobsByCreated(out)
	return out, nil
}

// ListJobsByRepo implements JobStore: created_at DESC (ties by id DESC),
// bounded to the first limit entries.
func (s *MemoryJobStore) ListJobsByRepo(_ context.Context, repo string, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsByRepo requires a positive limit, got %d", limit)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if j.Repo == repo {
			out = append(out, copyJob(j))
		}
	}
	sortJobsByCreatedDesc(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ListJobsByRepoKinds implements JobStore: repo+kind scoped, bounded by
// limit AFTER the filters (see the interface doc), created_at DESC (ties by
// id DESC).
func (s *MemoryJobStore) ListJobsByRepoKinds(_ context.Context, repo string, kinds []JobKind, since time.Time, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsByRepoKinds requires a positive limit, got %d", limit)
	}
	if len(kinds) == 0 {
		return nil, errors.New("state: ListJobsByRepoKinds requires at least one kind")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if j.Repo != repo || !slices.Contains(kinds, j.Kind) {
			continue
		}
		if !since.IsZero() && j.CreatedAt.Before(since) {
			continue
		}
		out = append(out, copyJob(j))
	}
	sortJobsByCreatedDesc(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ListJobsQueuedOlderThan implements JobStore: queued rows last touched
// before cutoff, updated_at ASC (ties by id), bounded to the first limit
// entries (stalest first, as the memory analogue of the reaper scan).
func (s *MemoryJobStore) ListJobsQueuedOlderThan(_ context.Context, cutoff time.Time, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsQueuedOlderThan requires a positive limit, got %d", limit)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.jobs))
	for _, j := range s.jobs {
		if j.Status == JobStatusQueued && j.UpdatedAt.Before(cutoff) {
			out = append(out, copyJob(j))
		}
	}
	sortJobsByUpdatedAsc(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// UpdateJob implements JobStore: the whole load → fn → save sequence runs
// under the store mutex (one critical section per process). fn is never
// called for an absent job (ErrJobNotFound — unlike TaskStore.UpdateTask,
// jobs have no create-if-absent path); fn returning (nil, nil) is a no-op,
// a regressed status is rejected, CreatedAt is preserved, and UpdatedAt is
// stamped with the current time.
func (s *MemoryJobStore) UpdateJob(_ context.Context, id string, fn func(*Job) (*Job, error)) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored, ok := s.jobs[id]
	if !ok {
		return nil, ErrJobNotFound
	}
	existing := copyJob(stored)
	out, err := fn(&existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: update result job id %q does not match %q", out.ID, id)
	}
	if err := checkJobStatusTransition(stored.Status, out.Status); err != nil {
		return nil, err
	}
	job := *out
	job.ID = id
	job.CreatedAt = stored.CreatedAt // created_at is immutable
	job.UpdatedAt = time.Now().UTC()
	s.jobs[id] = copyJob(job)
	cp := copyJob(job)
	return &cp, nil
}

// --- PostgresJobStore ---

// PostgresJobStore is the Postgres implementation of JobStore: the jobs
// table created by migrations/013_jobs.sql. It runs on the pool shared with
// an existing PostgresStateStore built from the same --database-url
// (NewPostgresJobStore; no second pool, mirroring NewPostgresTaskStore).
type PostgresJobStore struct {
	pool *pgxpool.Pool
}

// NewPostgresJobStore builds a job store sharing the pool of the given
// PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool; Close is a no-op.
// Callers that query the store from inside a session-state Update
// transaction should open a dedicated pgxpool against the same
// --database-url instead (the pgxpool default maxConns makes a shared-pool
// second acquisition inside a transaction holder prone to pool starvation).
func NewPostgresJobStore(s *PostgresStateStore) *PostgresJobStore {
	return &PostgresJobStore{pool: s.pool}
}

// Close implements JobStore: no-op — NewPostgresJobStore shares the pool
// with the PostgresStateStore that owns it and must never close it here.
func (s *PostgresJobStore) Close() error { return nil }

// jobSelectCols is the shared column list of every job read.
const jobSelectCols = `id, repo, task_id, session_id, kind, status, conclusion, summary, error,
	provider, external_id, attempt, external_ref, created_at, started_at, ended_at, updated_at`

// jobRow is one scanned jobs row: the shared decode target of every job
// read (plain and RETURNING queries project the same columns in the same
// order).
type jobRow struct {
	id, repo, taskID, sessionID, kind, status, conclusion, summary, failureReason string
	provider, externalID                                                          string
	attempt                                                                       int
	externalRef                                                                   []byte
	createdAt, updatedAt                                                          time.Time
	startedAt, endedAt                                                            *time.Time
}

// scanJobDest returns the scan destinations for one row, in jobSelectCols
// order:
//
//	var r jobRow
//	err := row.Scan(scanJobDest(&r)...)
func scanJobDest(r *jobRow) []any {
	return []any{&r.id, &r.repo, &r.taskID, &r.sessionID, &r.kind, &r.status,
		&r.conclusion, &r.summary, &r.failureReason, &r.provider, &r.externalID, &r.attempt,
		&r.externalRef, &r.createdAt, &r.startedAt, &r.endedAt, &r.updatedAt}
}

// job assembles the scanned row into a Job: the JSONB external_ref column
// decodes into ExternalRef (NULL → nil).
func (r *jobRow) job() (*Job, error) {
	j := Job{
		ID:         r.id,
		Repo:       r.repo,
		TaskID:     r.taskID,
		SessionID:  r.sessionID,
		Kind:       JobKind(r.kind),
		Status:     JobStatus(r.status),
		Conclusion: r.conclusion,
		Summary:    r.summary,
		Error:      r.failureReason,
		CreatedAt:  r.createdAt,
		StartedAt:  r.startedAt,
		EndedAt:    r.endedAt,
		UpdatedAt:  r.updatedAt,
	}
	if len(r.externalRef) > 0 {
		var ref JobExternalRef
		if err := json.Unmarshal(r.externalRef, &ref); err != nil {
			return nil, fmt.Errorf("state: decode job %s external_ref: %w", r.id, err)
		}
		j.ExternalRef = &ref
	}
	return &j, nil
}

// scanJobRow scans one job row and maps a missing row to ErrJobNotFound.
func scanJobRow(row pgx.Row) (*Job, error) {
	var r jobRow
	err := row.Scan(scanJobDest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.job()
}

// scanJobs collects a multi-row job read.
func scanJobs(rows pgx.Rows) ([]Job, error) {
	out := []Job{}
	for rows.Next() {
		var r jobRow
		if err := rows.Scan(scanJobDest(&r)...); err != nil {
			return nil, err
		}
		j, err := r.job()
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// mapJobUniqueViolation maps a Postgres unique violation (SQLSTATE 23505)
// on the jobs natural key (the idx_jobs_external_ref partial unique index)
// to ErrJobConflict, so callers can use errors.Is portably across the
// Memory and Postgres stores. Any other error is returned unchanged — in
// particular, a jobs_pkey (duplicate id) violation stays a raw error, per
// the CreateJob contract (ErrJobConflict for the natural key, the raw
// primary-key error for the id).
func mapJobUniqueViolation(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "idx_jobs_external_ref" {
		return fmt.Errorf("state: job external ref (%s): %w", pgErr.ConstraintName, ErrJobConflict)
	}
	return err
}

// getJobSQL is the single-row read (GetJob and the Update's SELECT ... FOR UPDATE).
const getJobSQL = `SELECT ` + jobSelectCols + ` FROM jobs WHERE id = $1`

// getJobForUpdateSQL locks the row for the Update read-modify-write.
const getJobForUpdateSQL = `SELECT ` + jobSelectCols + ` FROM jobs WHERE id = $1 FOR UPDATE`

// GetJob implements JobStore: returns ErrJobNotFound for a missing id.
func (s *PostgresJobStore) GetJob(ctx context.Context, id string) (*Job, error) {
	return scanJobRow(s.pool.QueryRow(ctx, getJobSQL, id))
}

// jobRowArgs projects job onto the 17-parameter insert statement. The
// promoted provider/external_id/attempt columns are derived from
// job.ExternalRef (empty strings and attempt 1 when the ref is nil), the
// same projection the update statement keeps in sync.
func jobRowArgs(job *Job) ([]any, error) {
	var externalRef any // nil interface → SQL NULL when there is no external ref
	if job.ExternalRef != nil {
		data, err := json.Marshal(job.ExternalRef)
		if err != nil {
			return nil, fmt.Errorf("state: marshal job external_ref: %w", err)
		}
		externalRef = data
	}
	var startedAt, endedAt any
	if job.StartedAt != nil {
		startedAt = job.StartedAt
	}
	if job.EndedAt != nil {
		endedAt = job.EndedAt
	}
	provider, externalID := "", ""
	attempt := 1
	if job.ExternalRef != nil {
		provider, externalID = job.ExternalRef.Provider, job.ExternalRef.RunID
		attempt = job.ExternalRef.Attempt
		if attempt < 1 {
			attempt = 1
		}
	}
	return []any{
		job.ID, job.Repo, job.TaskID, job.SessionID, string(job.Kind), string(job.Status),
		job.Conclusion, job.Summary, job.Error, provider, externalID, attempt, externalRef,
		job.CreatedAt, startedAt, endedAt, job.UpdatedAt,
	}, nil
}

// jobInsertSQL is the plain insert used by CreateJob and the absent-row
// create path of UpsertByExternalRef; the partial unique index from
// 013_jobs.sql rejects a second row for the same natural key (mapped to
// ErrJobConflict), while a duplicate id fails on the jobs_pkey primary key
// and surfaces as the raw error.
const jobInsertSQL = `INSERT INTO jobs (` + jobSelectCols + `)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`

// CreateJob implements JobStore: assigns an id and timestamps when empty
// (both written back to job), then inserts. A duplicate id fails on the
// primary key; a duplicate natural key fails on the partial unique index
// (mapped to ErrJobConflict).
func (s *PostgresJobStore) CreateJob(ctx context.Context, job *Job) (*Job, error) {
	if job == nil {
		return nil, errors.New("state: CreateJob requires non-nil job")
	}
	if jobStatusRank(job.Status) < 0 {
		return nil, fmt.Errorf("state: unknown job status %q", job.Status)
	}
	if err := stampJob(job); err != nil {
		return nil, err
	}
	args, err := jobRowArgs(job)
	if err != nil {
		return nil, err
	}
	if _, err := s.pool.Exec(ctx, jobInsertSQL, args...); err != nil {
		return nil, mapJobUniqueViolation(err)
	}
	cp := copyJob(*job)
	return &cp, nil
}

// jobUpdateArgs projects job onto the update parameters $2..$15 (id is
// $1). updated_at is stamped by the store (now()), never by the caller, so
// it is not among the args.
func jobUpdateArgs(job *Job) ([]any, error) {
	args, err := jobRowArgs(job)
	if err != nil {
		return nil, err
	}
	// args = [id, repo, task_id, session_id, kind, status, conclusion,
	// summary, error, provider, external_id, attempt, external_ref,
	// created_at, started_at, ended_at, updated_at]; the update writes
	// every field except id and created_at (immutable), skipping the
	// stamped created_at/updated_at slots.
	return []any{args[1], args[2], args[3], args[4], args[5], args[6], args[7],
		args[8], args[9], args[10], args[11], args[12], args[14], args[15]}, nil
}

// updateJobSQL persists fn's result under the row lock; the store stamps
// updated_at = now() and the RETURNING clause hands back the committed row.
// The promoted provider/external_id/attempt columns are rewritten from the
// merged external_ref so the JSONB column and the unique-index columns can
// never drift apart.
const updateJobSQL = `UPDATE jobs SET
	repo = $2, task_id = $3, session_id = $4, kind = $5, status = $6,
	conclusion = $7, summary = $8, error = $9, provider = $10, external_id = $11,
	attempt = $12, external_ref = $13, started_at = $14, ended_at = $15, updated_at = now()
WHERE id = $1
RETURNING ` + jobSelectCols

// UpsertByExternalRef implements JobStore: atomic insert-or-merge in one
// transaction keyed on (provider, repo, external_id, attempt). A
// transaction-scoped advisory lock keyed on the natural key serializes
// concurrent upserts across replicas (the memory analogue of
// MemoryJobStore's mutex); the existing row is then selected FOR UPDATE,
// merge produces the persisted job under the monotonic-status guard, and
// the row is updated — or, when the key is absent, merge runs on the
// create path with a nil existing and the job it returns is inserted (a
// merge returning ErrJobCreateVetoed drops the delivery with no row
// written; a lost unique race still maps to ErrJobConflict). The merged
// status normally may not regress, except on a stale-queued reaper
// cancellation (see JobIsStaleReaped) whose provisional close may be
// re-opened to the delivery's observation.
func (s *PostgresJobStore) UpsertByExternalRef(ctx context.Context, job *Job, merge func(existing, incoming *Job) (*Job, error)) (*Job, error) {
	if job == nil {
		return nil, errors.New("state: UpsertByExternalRef requires non-nil job")
	}
	if job.ExternalRef == nil || job.ExternalRef.Provider == "" || job.ExternalRef.RunID == "" {
		return nil, errors.New("state: UpsertByExternalRef requires an external_ref with provider and run_id")
	}
	if jobStatusRank(job.Status) < 0 {
		return nil, fmt.Errorf("state: unknown job status %q", job.Status)
	}
	if job.ExternalRef.Attempt < 1 {
		job.ExternalRef.Attempt = 1 // clamp like stampJob; the index stores >= 1
	}
	provider, repo, runID, attempt := job.ExternalRef.Provider, job.Repo, job.ExternalRef.RunID, job.ExternalRef.Attempt

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	// The advisory lock is held until commit/rollback and serializes every
	// upsert of the same natural key across transactions; FOR UPDATE alone
	// locks zero rows for an absent key (the insert race it also prevents
	// is backstopped by the unique index → ErrJobConflict). The key is
	// hashed through advisoryLockKey (variadic int64 domain).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`,
		advisoryLockKey("jobs", provider, repo, runID, strconv.Itoa(attempt))); err != nil {
		return nil, fmt.Errorf("state: advisory lock job %s/%s: %w", provider, runID, err)
	}
	existing, err := lookupJobByRefTx(ctx, tx, provider, repo, runID, attempt)
	if err != nil && !errors.Is(err, ErrJobNotFound) {
		return nil, err
	}
	if existing == nil {
		// Create path: merge runs with a nil existing while the advisory lock
		// is held, so the caller's decision to insert — or veto the insert
		// with ErrJobCreateVetoed — is atomic with the upsert.
		incoming := copyJob(*job)
		merged, err := merge(nil, &incoming)
		if err != nil {
			return nil, err
		}
		if merged == nil {
			return nil, errors.New("state: job merge returned nil")
		}
		if merged.ID != "" && merged.ID != incoming.ID {
			return nil, fmt.Errorf("state: create result job id %q does not match %q", merged.ID, incoming.ID)
		}
		if jobStatusRank(merged.Status) < 0 {
			return nil, fmt.Errorf("state: unknown job status %q", merged.Status)
		}
		merged.ID = incoming.ID
		if err := stampJob(merged); err != nil {
			return nil, err
		}
		args, err := jobRowArgs(merged)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, jobInsertSQL, args...); err != nil {
			return nil, mapJobUniqueViolation(err)
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("state: commit upsert job %s/%s: %w", provider, runID, err)
		}
		cp := copyJob(*merged)
		return &cp, nil
	}
	incoming := copyJob(*job)
	merged, err := merge(existing, &incoming)
	if err != nil {
		return nil, err
	}
	if merged == nil {
		return nil, errors.New("state: job merge returned nil")
	}
	if merged.ID != "" && merged.ID != existing.ID {
		return nil, fmt.Errorf("state: merge result job id %q does not match %q", merged.ID, existing.ID)
	}
	if err := checkJobUpsertStatusTransition(existing, merged); err != nil {
		return nil, err
	}
	m := *merged
	m.ID = existing.ID
	m.CreatedAt = existing.CreatedAt // created_at is immutable
	args, err := jobUpdateArgs(&m)
	if err != nil {
		return nil, err
	}
	result, err := scanJobRow(tx.QueryRow(ctx, updateJobSQL, append([]any{existing.ID}, args...)...))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("state: commit upsert job %s/%s: %w", provider, runID, err)
	}
	return result, nil
}

// lookupJobByExternalRefSQL is the exact-attempt natural-key read; served
// by the idx_jobs_external_ref partial unique index.
const lookupJobByExternalRefSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE provider = $1 AND repo = $2 AND external_id = $3 AND attempt = $4`

// lookupJobLatestAttemptSQL is the attempt <= 0 fallback: the highest
// attempt of the (provider, repo, runID) run.
const lookupJobLatestAttemptSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE provider = $1 AND repo = $2 AND external_id = $3
ORDER BY attempt DESC LIMIT 1`

// lookupJobByRefTx runs the natural-key read inside the upsert
// transaction, taking the row lock (FOR UPDATE) so the upsert's merge /
// UPDATE runs against the committed snapshot and serializes against a
// concurrent UpdateJob; ErrJobNotFound when the key is absent.
func lookupJobByRefTx(ctx context.Context, tx pgx.Tx, provider, repo, runID string, attempt int) (*Job, error) {
	return scanJobRow(tx.QueryRow(ctx, lookupJobByExternalRefSQL+" FOR UPDATE", provider, repo, runID, attempt))
}

// LookupByExternalRef implements JobStore: exact attempt for attempt >= 1,
// latest attempt otherwise; ErrJobNotFound when no job matches.
func (s *PostgresJobStore) LookupByExternalRef(ctx context.Context, provider, repo, runID string, attempt int) (*Job, error) {
	if attempt > 0 {
		return scanJobRow(s.pool.QueryRow(ctx, lookupJobByExternalRefSQL, provider, repo, runID, attempt))
	}
	return scanJobRow(s.pool.QueryRow(ctx, lookupJobLatestAttemptSQL, provider, repo, runID))
}

// listJobsByTaskSQL serves ListJobsByTask: created_at ASC (ties by id),
// served by the idx_jobs_task_created partial index.
const listJobsByTaskSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE task_id = $1
ORDER BY created_at ASC, id ASC`

// ListJobsByTask implements JobStore.
func (s *PostgresJobStore) ListJobsByTask(ctx context.Context, taskID string) ([]Job, error) {
	rows, err := s.pool.Query(ctx, listJobsByTaskSQL, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(rows)
}

// listJobsByRunSQL serves ListJobsByRun: every attempt of one run,
// created_at ASC (ties by id); served by the idx_jobs_external_ref
// partial unique index prefix (provider, repo, external_id).
const listJobsByRunSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE provider = $1 AND repo = $2 AND external_id = $3
ORDER BY created_at ASC, id ASC`

// ListJobsByRun implements JobStore.
func (s *PostgresJobStore) ListJobsByRun(ctx context.Context, provider, repo, runID string) ([]Job, error) {
	rows, err := s.pool.Query(ctx, listJobsByRunSQL, provider, repo, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(rows)
}

// listJobsByRepoSQL serves ListJobsByRepo: created_at DESC (ties by id
// DESC), bounded by limit; served by the idx_jobs_repo_created index.
const listJobsByRepoSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE repo = $1
ORDER BY created_at DESC, id DESC
LIMIT $2`

// ListJobsByRepo implements JobStore.
func (s *PostgresJobStore) ListJobsByRepo(ctx context.Context, repo string, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsByRepo requires a positive limit, got %d", limit)
	}
	rows, err := s.pool.Query(ctx, listJobsByRepoSQL, repo, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(rows)
}

// listJobsByRepoKindsSQL serves ListJobsByRepoKinds without a cutoff:
// repo+kind scoped, created_at DESC (ties by id DESC), bounded by limit
// AFTER the filters; served by the idx_jobs_repo_created index.
const listJobsByRepoKindsSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE repo = $1 AND kind = ANY($2)
ORDER BY created_at DESC, id DESC
LIMIT $3`

// listJobsByRepoKindsSinceSQL is the cutoff variant of
// listJobsByRepoKindsSQL: only rows with created_at >= $3.
const listJobsByRepoKindsSinceSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE repo = $1 AND kind = ANY($2) AND created_at >= $3
ORDER BY created_at DESC, id DESC
LIMIT $4`

// ListJobsByRepoKinds implements JobStore: the kind/cutoff variant of
// ListJobsByRepo whose limit applies after the filters (the memory store
// mirrors the same semantics).
func (s *PostgresJobStore) ListJobsByRepoKinds(ctx context.Context, repo string, kinds []JobKind, since time.Time, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsByRepoKinds requires a positive limit, got %d", limit)
	}
	if len(kinds) == 0 {
		return nil, errors.New("state: ListJobsByRepoKinds requires at least one kind")
	}
	kindsArgs := make([]string, len(kinds))
	for i, k := range kinds {
		kindsArgs[i] = string(k)
	}
	if since.IsZero() {
		rows, err := s.pool.Query(ctx, listJobsByRepoKindsSQL, repo, kindsArgs, limit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanJobs(rows)
	}
	rows, err := s.pool.Query(ctx, listJobsByRepoKindsSinceSQL, repo, kindsArgs, since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(rows)
}

// listJobsQueuedOlderThanSQL serves ListJobsQueuedOlderThan: queued rows
// last touched before cutoff, stalest first, bounded by limit. No dedicated
// index: the reaper sweep is rare (one bounded pass per interval) and the
// queued subset of the jobs table stays small.
const listJobsQueuedOlderThanSQL = `SELECT ` + jobSelectCols + ` FROM jobs
WHERE status = 'queued' AND updated_at < $1
ORDER BY updated_at ASC, id ASC
LIMIT $2`

// ListJobsQueuedOlderThan implements JobStore.
func (s *PostgresJobStore) ListJobsQueuedOlderThan(ctx context.Context, cutoff time.Time, limit int) ([]Job, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("state: ListJobsQueuedOlderThan requires a positive limit, got %d", limit)
	}
	rows, err := s.pool.Query(ctx, listJobsQueuedOlderThanSQL, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(rows)
}

// UpdateJob implements PostgresJobStore: atomic read-modify-write in one
// transaction. A transaction-scoped advisory lock keyed on the job id
// serializes concurrent Updates (the memory analogue of MemoryJobStore's
// mutex); the row is then selected FOR UPDATE (absent → ErrJobNotFound,
// fn is not called), fn's non-nil result is written under the row lock, an
// fn error aborts with no write, and a nil result is a no-op returning
// (nil, nil). The persisted status must not regress
// (ErrJobStatusRegression); created_at is preserved and updated_at is
// stamped by the store.
func (s *PostgresJobStore) UpdateJob(ctx context.Context, id string, fn func(*Job) (*Job, error)) (*Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	// The advisory lock is held until commit/rollback and serializes every
	// Update of the same job across transactions. The key is computed in Go
	// and passed as an int64, never a text parameter (advisoryLockKey doc).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(id)); err != nil {
		return nil, fmt.Errorf("state: advisory lock job %s: %w", id, err)
	}
	existing, err := scanJobRow(tx.QueryRow(ctx, getJobForUpdateSQL, id))
	if err != nil {
		return nil, err // ErrJobNotFound or a load error: fn is never called
	}
	out, err := fn(existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: update result job id %q does not match %q", out.ID, id)
	}
	if err := checkJobStatusTransition(existing.Status, out.Status); err != nil {
		return nil, err
	}
	job := *out
	job.ID = id
	job.CreatedAt = existing.CreatedAt // created_at is immutable
	args, err := jobUpdateArgs(&job)
	if err != nil {
		return nil, err
	}
	result, err := scanJobRow(tx.QueryRow(ctx, updateJobSQL, append([]any{id}, args...)...))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("state: commit update job %s: %w", id, err)
	}
	return result, nil
}
