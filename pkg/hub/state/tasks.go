// tasks.go holds the hub-owned Task model and TaskStore (issue #696):
// the storage groundwork for planner drafts. A Task is a first-class
// entity for an issue draft — its lifecycle status, dependency graph, and
// linkage to a created GitHub issue/PR — replacing re-parsing of the
// HTML-comment draft blocks in transcript text. The submit pipeline
// (pkg/hub/tasksubmit.go, issue #698) consumes the store: task-backed
// sessions submit through it, transcript-only sessions fall back to the
// legacy HTML-marker path. This file lays down the model, the
// MemoryTaskStore, and the PostgresTaskStore.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TaskStatus is a Task's lifecycle stage. The submit pipeline drives
// draft → submitted → queued → solving → in_review → done (or abandoned).
type TaskStatus string

// The Task lifecycle statuses.
const (
	TaskStatusDraft     TaskStatus = "draft"
	TaskStatusSubmitted TaskStatus = "submitted"
	TaskStatusQueued    TaskStatus = "queued"
	TaskStatusSolving   TaskStatus = "solving"
	TaskStatusInReview  TaskStatus = "in_review"
	TaskStatusDone      TaskStatus = "done"
	TaskStatusAbandoned TaskStatus = "abandoned"
)

// TaskExternalRef links a submitted Task to the GitHub issue/PR it became.
// PRNumber is 0 until a PR exists: the pr_opened task lifecycle transition
// (pkg/hub/tasklifecycle.go, issue #729, widened by #763) records it on the
// task when the PR of its linked issue opens, which is also the transition
// that advances a submitted/queued/solving task to TaskStatusInReview.
type TaskExternalRef struct {
	Provider string `json:"provider"` // e.g. "github"
	Number   int    `json:"number"`
	URL      string `json:"url"`
	PRNumber int    `json:"pr_number,omitempty"`
}

// Task is one hub-owned planner-draft entity. ID is a UUIDv7
// (uuid.NewV7, same pattern as sessions.Metadata's session ids) assigned by
// CreateTask when empty. ExternalRef is nil until the draft is submitted.
type Task struct {
	ID     string     `json:"id"`
	Repo   string     `json:"repo"`
	Title  string     `json:"title"`
	Body   string     `json:"body"`
	Status TaskStatus `json:"status"`
	// PlannerSessionID is the planner session that authored the task. The
	// empty string is a sentinel — not a session id — for tasks with no
	// planner origin: externally-filed issues and session-sourced PRs whose
	// Task rows the legacy backfill (pkg/hub/taskbackfill.go, issue #742)
	// created from session/board-cache linkage. ListTasks("") enumerates
	// exactly those rows.
	PlannerSessionID string `json:"planner_session_id"`
	// CreatedBy is the GitHub login of the human whose creation path minted
	// the task (issue #873, Users & Settings Phase 4): browser task APIs
	// stamp the proxy-headers principal, Slack-initiated submissions stamp
	// the LookupBySlack/static-map-resolved login — the same resolved identity
	// the session Author carries — so browser-created tasks and Slack task
	// submissions share one attribution field. The empty string is a
	// sentinel for no resolvable creator (legacy rows pre-#873 — no backfill
	// runs — and drafts whose creation path resolved no user), mirroring the
	// PlannerSessionID sentinel.
	CreatedBy         string           `json:"created_by"`
	ExternalDependsOn []string         `json:"external_depends_on"` // "Depends on: <title>" lines lifted out of the body
	ExternalRef       *TaskExternalRef `json:"external_ref,omitempty"`
	CreatedAt         time.Time        `json:"created_at"`
	UpdatedAt         time.Time        `json:"updated_at"`
}

// ErrTaskNotFound is returned by TaskStore reads when no task exists for
// the given id (the Task analogue of ErrDeploymentNotFound).
var ErrTaskNotFound = errors.New("state: task not found")

// ErrDependencyCycle is returned by SetDependenciesChecked when the
// proposed replacement dependency set would close a cycle in the task
// dependency graph (errors may wrap it with the offending task ids).
var ErrDependencyCycle = errors.New("state: dependency cycle")

// taskDepWalkMaxVisits bounds the reverse-edge walk SetDependenciesChecked
// runs for cycle detection: planner sessions hold few tasks, so this is far
// above any real graph; exhausting it fails closed rather than accepting an
// unvalidated dependency set.
const taskDepWalkMaxVisits = 512

// taskGraphAdvisoryLockKey is the lock-name part of the graph-wide advisory
// lock SetDependenciesChecked holds: every dependency check-and-replace on
// every task serializes on this one key, so the cycle walk plus the join-
// table replace commit as a single unit across processes (the Postgres
// analogue of MemoryTaskStore's mutex). It lives in the same int64 key
// domain as the per-task locks (advisoryLockKey), keyed on a fixed string
// no task id can collide with.
const taskGraphAdvisoryLockKey = "task_dependencies_graph"

// TaskStore is the hub-owned planner-draft task layer (issue #696):
// CRUD over the Task entity, a first-class dependency graph, and outbound
// notification receipts. Implementations hand out copies; callers may
// freely mutate what they get back.
//
// Implementations: MemoryTaskStore (map-backed; the no-database path and
// tests) and PostgresTaskStore (shared --database-url pool; durable and
// multi-replica).
type TaskStore interface {
	// CreateTask persists t. An empty t.ID is assigned a UUIDv7 and empty
	// timestamps are stamped with the current time (both written back to
	// t). An id that already exists is an error.
	CreateTask(ctx context.Context, t *Task) error
	// CreateTaskIfAbsent persists t only when no task with t.ID exists yet:
	// it returns (true, nil) when the row was created and (false, nil) when
	// an existing row was left untouched (the insert discipline the legacy
	// task backfill relies on — backfillInsertSQL's ON CONFLICT DO NOTHING
	// for tasks, so a re-run never overwrites a row a human or the lifecycle
	// transitions have since edited). Empty t.ID / timestamps are stamped
	// like CreateTask (written back to t). Only a duplicate id is silent;
	// real errors are returned.
	CreateTaskIfAbsent(ctx context.Context, t *Task) (bool, error)
	// GetTask returns a copy of the task for id, or ErrTaskNotFound.
	GetTask(ctx context.Context, id string) (*Task, error)
	// UpdateTask atomically loads the task for id (or nil when absent),
	// runs fn under a single serialization lock, and persists the task fn
	// returns when it is non-nil:
	//   - ErrTaskNotFound on load → fn(nil);
	//   - any other load error → returned without calling fn;
	//   - an fn error → returned without persisting;
	//   - fn returning (nil, nil) → no persist, UpdateTask returns (nil, nil).
	// The returned task's ID must be empty or equal to id (an fn result
	// with a different ID is an error). The store stamps UpdatedAt with
	// the current time on every persisted write. CreatedAt is preserved
	// from the stored row on update (Postgres never overwrites
	// created_at) and stamped with the current time when the create-if-
	// absent path leaves it zero.
	UpdateTask(ctx context.Context, id string, fn func(*Task) (*Task, error)) (*Task, error)
	// ListTasks returns copies of every task for plannerSessionID,
	// ordered created_at ASC (ties by id). The empty-string plannerSessionID
	// is a sentinel enumerating the tasks with no planner origin —
	// externally-filed issues and session-sourced PRs backfilled from legacy
	// session linkage (Task.PlannerSessionID's doc) — never a real session.
	ListTasks(ctx context.Context, plannerSessionID string) ([]Task, error)
	// SetDependencies replaces the task's dependency set: taskID ends up
	// depending on exactly dependsOnTaskIDs (duplicates collapsed).
	// Concurrent replaces of the same task serialize last-writer-wins.
	// Unknown ids (task or dependency) are ErrTaskNotFound in both
	// stores: Postgres enforces them via the join table's foreign keys,
	// whose 23503 violations the store maps to ErrTaskNotFound.
	SetDependencies(ctx context.Context, taskID string, dependsOnTaskIDs []string) error
	// SetDependenciesChecked atomically validates and replaces the task's
	// dependency set: the existence checks (task and every dependency), a
	// bounded reverse-edge cycle walk, and the join-table replace all run
	// in one critical section — MemoryTaskStore under its mutex,
	// PostgresTaskStore inside one transaction holding a graph-wide
	// advisory lock — so concurrent multi-replica writers can never jointly
	// close a cycle between the check and the commit. The replace outcome
	// otherwise matches SetDependencies (duplicates collapsed, unknown ids
	// ErrTaskNotFound). A replacement that would create a dependency cycle
	// returns an error wrapping ErrDependencyCycle; exhausting the walk
	// budget fails closed with an error.
	SetDependenciesChecked(ctx context.Context, taskID string, dependsOnTaskIDs []string) error
	// ListDependencies returns copies of every task taskID depends on
	// (the forward lookup via the join table), ordered created_at ASC.
	ListDependencies(ctx context.Context, taskID string) ([]Task, error)
	// ListDependents returns copies of every task that depends on taskID
	// (the reverse lookup via the join table), ordered created_at ASC.
	ListDependents(ctx context.Context, taskID string) ([]Task, error)
	// RecordNotification stores the receipt of an outbound notification
	// for taskID; an unknown taskID is ErrTaskNotFound. A duplicate
	// (provider, targetID, messageID) is an error (unique natural key:
	// MemoryTaskStore returns a generic error, PostgresTaskStore the raw
	// unique-violation driver error).
	RecordNotification(ctx context.Context, taskID, provider, targetID, messageID string) error
	// LookupByNotification resolves an inbound notification back to its
	// task via the (provider, targetID, messageID) receipt, or returns
	// ErrTaskNotFound when no receipt matches.
	LookupByNotification(ctx context.Context, provider, targetID, messageID string) (*Task, error)
	// LookupByIssueRef is the reverse lookup from a linked issue back to
	// its task: a task of repo whose ExternalRef matches provider and
	// issueNumber. A resubmitted issue can own more than one task (an
	// earlier one abandoned or done), so the lookup prefers a non-terminal
	// (submitted/queued/solving/in_review) task; within a preference class
	// the earliest-created task (created_at ASC, ties by id) wins. Returns
	// ErrTaskNotFound when no task matches (unsubmitted drafts have no
	// ExternalRef and never match).
	LookupByIssueRef(ctx context.Context, repo, provider string, issueNumber int) (*Task, error)
	// Close releases any resources held by the store.
	Close() error
}

// compile-time proof that both stores implement the interface.
var _ TaskStore = (*MemoryTaskStore)(nil)
var _ TaskStore = (*PostgresTaskStore)(nil)

// taskNotification is one outbound notification receipt (the
// RecordNotification arguments, grouped).
type taskNotification struct {
	taskID    string
	provider  string
	targetID  string
	messageID string
}

// copyTask returns an independent copy of t (deep-copying the slice and the
// external-ref struct), so store internals can never be mutated through a
// handed-out value.
func copyTask(t Task) Task {
	out := t
	if t.ExternalDependsOn != nil {
		out.ExternalDependsOn = append([]string(nil), t.ExternalDependsOn...)
	}
	if t.ExternalRef != nil {
		ref := *t.ExternalRef
		out.ExternalRef = &ref
	}
	return out
}

// sortTasksByCreated orders tasks by created_at ASC, ties by id, matching
// the ORDER BY of the Postgres list reads.
func sortTasksByCreated(tasks []Task) {
	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].CreatedAt.Equal(tasks[j].CreatedAt) {
			return tasks[i].ID < tasks[j].ID
		}
		return tasks[i].CreatedAt.Before(tasks[j].CreatedAt)
	})
}

// --- MemoryTaskStore ---

// MemoryTaskStore is the map-backed TaskStore: mutex-guarded,
// copy-in/copy-out (callers never alias store internals), ErrTaskNotFound
// for missing tasks. It is the no-database path (just dev / single-process
// hubs) and the test double for the Postgres implementation.
type MemoryTaskStore struct {
	mu            sync.Mutex
	tasks         map[string]Task
	deps          map[string]map[string]struct{} // taskID → dependsOn taskIDs
	notifications []taskNotification
}

// NewMemoryTaskStore creates an empty in-memory task store.
func NewMemoryTaskStore() *MemoryTaskStore {
	return &MemoryTaskStore{
		tasks: map[string]Task{},
		deps:  map[string]map[string]struct{}{},
	}
}

// Close implements TaskStore: no-op. MemoryTaskStore runs no goroutines and
// holds no open handles.
func (s *MemoryTaskStore) Close() error { return nil }

// CreateTask implements TaskStore: assigns an id and timestamps when empty,
// stores a deep copy, and errors on a duplicate id.
func (s *MemoryTaskStore) CreateTask(_ context.Context, t *Task) error {
	if t == nil {
		return errors.New("state: CreateTask requires non-nil task")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("state: generate task id: %w", err)
		}
		t.ID = id.String()
	}
	if _, ok := s.tasks[t.ID]; ok {
		return fmt.Errorf("state: task %s already exists", t.ID)
	}
	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if t.UpdatedAt.IsZero() {
		t.UpdatedAt = now
	}
	s.tasks[t.ID] = copyTask(*t)
	return nil
}

// CreateTaskIfAbsent implements TaskStore: stores t like CreateTask when no
// task with t.ID exists yet; an existing id leaves the stored row untouched
// and reports (false, nil) (the in-memory analogue of the Postgres store's
// ON CONFLICT (id) DO NOTHING insert).
func (s *MemoryTaskStore) CreateTaskIfAbsent(_ context.Context, t *Task) (bool, error) {
	if t == nil {
		return false, errors.New("state: CreateTaskIfAbsent requires non-nil task")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return false, fmt.Errorf("state: generate task id: %w", err)
		}
		t.ID = id.String()
	}
	if _, ok := s.tasks[t.ID]; ok {
		return false, nil // DO NOTHING: the existing row is never overwritten
	}
	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if t.UpdatedAt.IsZero() {
		t.UpdatedAt = now
	}
	s.tasks[t.ID] = copyTask(*t)
	return true, nil
}

// GetTask implements TaskStore: returns ErrTaskNotFound for a missing id.
func (s *MemoryTaskStore) GetTask(_ context.Context, id string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, ErrTaskNotFound
	}
	cp := copyTask(t)
	return &cp, nil
}

// UpdateTask implements TaskStore: the whole load → fn → save sequence runs
// under the store mutex (one critical section per process, mirroring
// BlobStateStore.Update). The persisted task's UpdatedAt is stamped with
// the current time; fn returning (nil, nil) is a no-op.
func (s *MemoryTaskStore) UpdateTask(_ context.Context, id string, fn func(*Task) (*Task, error)) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var existing *Task
	if t, ok := s.tasks[id]; ok {
		cp := copyTask(t)
		existing = &cp
	}
	out, err := fn(existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: Update result task id %q does not match %q", out.ID, id)
	}
	out.ID = id
	if existing != nil {
		// created_at is immutable on update, matching PostgresTaskStore
		// (taskUpdateSQL never touches created_at): fn cannot drop or
		// overwrite the original creation time.
		out.CreatedAt = existing.CreatedAt
	}
	if out.CreatedAt.IsZero() {
		// Create-if-absent path: stamp like CreateTask so the store never
		// holds a zero created_at (which would poison ListTasks' ordering).
		out.CreatedAt = time.Now().UTC()
	}
	out.UpdatedAt = time.Now().UTC()
	s.tasks[id] = copyTask(*out)
	cp := copyTask(*out)
	return &cp, nil
}

// ListTasks implements TaskStore: every task for plannerSessionID,
// created_at ASC (ties by id), as copies.
func (s *MemoryTaskStore) ListTasks(_ context.Context, plannerSessionID string) ([]Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		if t.PlannerSessionID == plannerSessionID {
			out = append(out, copyTask(t))
		}
	}
	sortTasksByCreated(out)
	return out, nil
}

// dedupeTaskDeps collapses duplicate dependency ids (first occurrence
// wins), returning the ordered list for the insert loop and the set for
// membership tests.
func dedupeTaskDeps(dependsOnTaskIDs []string) ([]string, map[string]struct{}) {
	cleaned := make([]string, 0, len(dependsOnTaskIDs))
	seen := make(map[string]struct{}, len(dependsOnTaskIDs))
	for _, dep := range dependsOnTaskIDs {
		if _, dup := seen[dep]; dup {
			continue
		}
		seen[dep] = struct{}{}
		cleaned = append(cleaned, dep)
	}
	return cleaned, seen
}

// SetDependencies implements TaskStore: replaces the dependency set.
func (s *MemoryTaskStore) SetDependencies(_ context.Context, taskID string, dependsOnTaskIDs []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[taskID]; !ok {
		return ErrTaskNotFound
	}
	seen := make(map[string]struct{}, len(dependsOnTaskIDs))
	for _, dep := range dependsOnTaskIDs {
		if _, ok := s.tasks[dep]; !ok {
			// Mirror the join table's foreign key: unknown ids are errors.
			return ErrTaskNotFound
		}
		seen[dep] = struct{}{}
	}
	s.deps[taskID] = seen
	return nil
}

// SetDependenciesChecked implements TaskStore: existence checks, bounded
// reverse-edge cycle walk, and the dependency replace all run under the
// store mutex — one critical section per process, the in-memory analogue
// of PostgresTaskStore's graph-wide advisory-lock transaction.
func (s *MemoryTaskStore) SetDependenciesChecked(_ context.Context, taskID string, dependsOnTaskIDs []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[taskID]; !ok {
		return ErrTaskNotFound
	}
	cleaned, seen := dedupeTaskDeps(dependsOnTaskIDs)
	for _, dep := range cleaned {
		if _, ok := s.tasks[dep]; !ok {
			return fmt.Errorf("state: unknown dependency task %q: %w", dep, ErrTaskNotFound)
		}
		if dep == taskID {
			return fmt.Errorf("state: task %q cannot depend on itself: %w", taskID, ErrDependencyCycle)
		}
	}
	// Cycle detection: the new edge taskID -> dep closes a cycle only when
	// dep already (transitively) depends on taskID — equivalently, when
	// some dep is reachable from taskID along the reverse (dependent)
	// edges. Bounded walk; exhausting the budget fails closed instead of
	// accepting an unvalidated edge set.
	if len(cleaned) > 0 {
		visited := map[string]struct{}{taskID: {}}
		queue := []string{taskID}
		visits := 0
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			visits++
			if visits > taskDepWalkMaxVisits {
				return errors.New("state: dependency graph too large to validate for cycles")
			}
			for id := range s.deps {
				if _, depends := s.deps[id][cur]; !depends {
					continue
				}
				if _, isDep := seen[id]; isDep {
					return fmt.Errorf("state: dependency cycle: task %q would depend on %q, which already (transitively) depends on it: %w", taskID, id, ErrDependencyCycle)
				}
				if _, done := visited[id]; !done {
					visited[id] = struct{}{}
					queue = append(queue, id)
				}
			}
		}
	}
	s.deps[taskID] = seen
	return nil
}

// ListDependencies implements TaskStore: the forward lookup over the
// dependency set (the tasks taskID depends on), created_at ASC (ties by
// id), as copies.
func (s *MemoryTaskStore) ListDependencies(_ context.Context, taskID string) ([]Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Task, 0, len(s.deps[taskID]))
	for dep := range s.deps[taskID] {
		if t, ok := s.tasks[dep]; ok {
			out = append(out, copyTask(t))
		}
	}
	sortTasksByCreated(out)
	return out, nil
}

// ListDependents implements TaskStore: the reverse lookup over the
// dependency set, created_at ASC (ties by id), as copies.
func (s *MemoryTaskStore) ListDependents(_ context.Context, taskID string) ([]Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Task, 0)
	for id, t := range s.tasks {
		for dep := range s.deps[id] {
			if dep == taskID {
				out = append(out, copyTask(t))
				break
			}
		}
	}
	sortTasksByCreated(out)
	return out, nil
}

// RecordNotification implements TaskStore: appends the receipt, rejecting a
// duplicate (provider, targetID, messageID) key.
func (s *MemoryTaskStore) RecordNotification(_ context.Context, taskID, provider, targetID, messageID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[taskID]; !ok {
		return ErrTaskNotFound
	}
	for _, n := range s.notifications {
		if n.provider == provider && n.targetID == targetID && n.messageID == messageID {
			return fmt.Errorf("state: notification %s/%s/%s already recorded", provider, targetID, messageID)
		}
	}
	s.notifications = append(s.notifications, taskNotification{taskID: taskID, provider: provider, targetID: targetID, messageID: messageID})
	return nil
}

// taskStatusTerminal reports whether s is a terminal lifecycle stage
// (done or abandoned): a lookup preferring live tasks skips these.
func taskStatusTerminal(s TaskStatus) bool {
	return s == TaskStatusDone || s == TaskStatusAbandoned
}

// LookupByIssueRef implements TaskStore: scans the tasks for the repo's
// matching ExternalRef and prefers a non-terminal match (a resubmitted
// issue can own an earlier done/abandoned task), earliest-created first
// within a preference class (planner task sets are small; the scan mirrors
// the store's read cost).
func (s *MemoryTaskStore) LookupByIssueRef(_ context.Context, repo, provider string, issueNumber int) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	live := make([]Task, 0)
	terminal := make([]Task, 0)
	for _, t := range s.tasks {
		if t.Repo != repo || t.ExternalRef == nil ||
			t.ExternalRef.Provider != provider || t.ExternalRef.Number != issueNumber {
			continue
		}
		if taskStatusTerminal(t.Status) {
			terminal = append(terminal, copyTask(t))
		} else {
			live = append(live, copyTask(t))
		}
	}
	sortTasksByCreated(live)
	if len(live) > 0 {
		return &live[0], nil
	}
	sortTasksByCreated(terminal)
	if len(terminal) == 0 {
		return nil, ErrTaskNotFound
	}
	return &terminal[0], nil
}

// LookupByNotification implements TaskStore: resolves the receipt back to
// its task, or ErrTaskNotFound when no receipt matches.
func (s *MemoryTaskStore) LookupByNotification(_ context.Context, provider, targetID, messageID string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.notifications {
		if n.provider == provider && n.targetID == targetID && n.messageID == messageID {
			t := copyTask(s.tasks[n.taskID])
			return &t, nil
		}
	}
	return nil, ErrTaskNotFound
}

// --- PostgresTaskStore ---

// PostgresTaskStore is the Postgres implementation of TaskStore: the
// tasks / task_dependencies / task_notifications tables created by
// migrations/009_tasks.sql. It runs on one of two pools: a pool shared with
// an existing PostgresStateStore built from the same --database-url
// (NewPostgresTaskStore, no second pool), or a dedicated pgxpool
// (NewDedicatedPostgresTaskStore, for task lookups that run inside a
// session-state Update transaction).
type PostgresTaskStore struct {
	pool    *pgxpool.Pool
	ownPool bool
}

// NewPostgresTaskStore builds a task store sharing the pool of the given
// PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool. Callers that query
// the store from inside a session-state Update transaction (which holds a
// connection of the shared pool) must use NewDedicatedPostgresTaskStore
// instead, or concurrent updates can starve the shared pool.
func NewPostgresTaskStore(s *PostgresStateStore) *PostgresTaskStore {
	return &PostgresTaskStore{pool: s.pool}
}

// NewDedicatedPostgresTaskStore opens its own pgxpool against the same
// --database-url and returns a task store that owns the pool (Close closes
// it), mirroring events.NewPostgresEventLog's dedicated-pool approach. Use
// it when task lookups run inside a session-state Update transaction: the
// transaction holds one connection of the shared pool, and a lookup sharing
// that pool acquires a second one — under concurrent callers (pgxpool
// default maxConns = max(4, NumCPU)) each transaction holder waits for a
// connection only another blocked transaction holder can release, starving
// the pool. The tasks tables themselves come from the state store's
// migrations on the same database, so no extra migration run is needed.
func NewDedicatedPostgresTaskStore(ctx context.Context, connString string) (*PostgresTaskStore, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("state: parse postgres config: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("state: connect postgres: %w", err)
	}
	return &PostgresTaskStore{pool: pool, ownPool: true}, nil
}

// Close implements TaskStore: closes the pgxpool only when this store owns
// it (NewDedicatedPostgresTaskStore). The pool of NewPostgresTaskStore is
// shared with the PostgresStateStore that owns it and must never be closed
// here.
func (s *PostgresTaskStore) Close() error {
	if s.ownPool {
		s.pool.Close()
	}
	return nil
}

// taskSelectCols is the shared column list of every task read.
const taskSelectCols = `id, repo, title, body, status, planner_session_id,
	created_by, external_depends_on, external_ref, created_at, updated_at`

// taskRow is one scanned tasks row: the shared decode target of every
// task read (plain, joined, and UPDATE ... RETURNING queries all project
// the same columns in the same order).
type taskRow struct {
	id, repo, title, body, status, plannerSessionID, createdBy string
	dependsOn, externalRef                                     []byte
	createdAt, updatedAt                                       time.Time
}

// scanTaskDest returns the scan destinations for one row, in
// taskSelectCols order:
//
//	var r taskRow
//	err := row.Scan(scanTaskDest(&r)...)
func scanTaskDest(r *taskRow) []any {
	return []any{&r.id, &r.repo, &r.title, &r.body, &r.status, &r.plannerSessionID,
		&r.createdBy, &r.dependsOn, &r.externalRef, &r.createdAt, &r.updatedAt}
}

// task assembles the scanned row into a Task: the JSONB columns decode
// into ExternalDependsOn (NULL/empty → nil) and ExternalRef (NULL → nil).
func (r *taskRow) task() (*Task, error) {
	t := Task{
		ID:               r.id,
		Repo:             r.repo,
		Title:            r.title,
		Body:             r.body,
		Status:           TaskStatus(r.status),
		PlannerSessionID: r.plannerSessionID,
		CreatedBy:        r.createdBy,
		CreatedAt:        r.createdAt,
		UpdatedAt:        r.updatedAt,
	}
	if len(r.dependsOn) > 0 {
		if err := json.Unmarshal(r.dependsOn, &t.ExternalDependsOn); err != nil {
			return nil, fmt.Errorf("state: decode task %s external_depends_on: %w", r.id, err)
		}
	}
	if len(r.externalRef) > 0 {
		var ref TaskExternalRef
		if err := json.Unmarshal(r.externalRef, &ref); err != nil {
			return nil, fmt.Errorf("state: decode task %s external_ref: %w", r.id, err)
		}
		t.ExternalRef = &ref
	}
	return &t, nil
}

// scanTaskRow scans one task row and maps a missing row to ErrTaskNotFound.
func scanTaskRow(row pgx.Row) (*Task, error) {
	var r taskRow
	err := row.Scan(scanTaskDest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.task()
}

// getTaskSQL is the single-row read (GetTask and the Update's SELECT ... FOR UPDATE).
const getTaskSQL = `SELECT ` + taskSelectCols + ` FROM tasks WHERE id = $1`

// getTaskForUpdateSQL locks the row for the Update read-modify-write.
const getTaskForUpdateSQL = `SELECT ` + taskSelectCols + ` FROM tasks WHERE id = $1 FOR UPDATE`

// GetTask implements TaskStore: returns ErrTaskNotFound for a missing id.
func (s *PostgresTaskStore) GetTask(ctx context.Context, id string) (*Task, error) {
	return scanTaskRow(s.pool.QueryRow(ctx, getTaskSQL, id))
}

// taskInsertSQL is the plain insert used by CreateTask and the absent-row
// create path of UpdateTask: it never overwrites an existing id (a
// duplicate id is a primary-key error, matching MemoryTaskStore).
const taskInsertSQL = `INSERT INTO tasks (` + taskSelectCols + `)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`

// taskRowArgs projects t onto the insert parameter list. The update
// statement (taskUpdateSQL) uses the first 9 args only (created_at and
// updated_at are stamped by the store, never by the caller).
func taskRowArgs(t *Task) ([]any, error) {
	dependsOn, err := json.Marshal(t.ExternalDependsOn)
	if err != nil {
		return nil, fmt.Errorf("state: marshal task external_depends_on: %w", err)
	}
	if t.ExternalDependsOn == nil {
		dependsOn = []byte("[]")
	}
	var externalRef any // nil interface → SQL NULL while the draft is unsubmitted
	if t.ExternalRef != nil {
		data, err := json.Marshal(t.ExternalRef)
		if err != nil {
			return nil, fmt.Errorf("state: marshal task external_ref: %w", err)
		}
		externalRef = data
	}
	return []any{
		t.ID, t.Repo, t.Title, t.Body, string(t.Status), t.PlannerSessionID,
		t.CreatedBy, dependsOn, externalRef, t.CreatedAt, t.UpdatedAt,
	}, nil
}

// stampTaskIDs fills in the id/timestamps a persisted task must have
// (uuid.NewV7 id when empty, current time when the timestamps are), both
// implementations of which share this discipline with CreateTask.
func stampTaskIDs(t *Task) error {
	if t.ID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("state: generate task id: %w", err)
		}
		t.ID = id.String()
	}
	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if t.UpdatedAt.IsZero() {
		t.UpdatedAt = now
	}
	return nil
}

// CreateTask implements TaskStore: assigns an id and timestamps when empty
// (both written back to t), then inserts. A duplicate id fails on the
// primary key.
func (s *PostgresTaskStore) CreateTask(ctx context.Context, t *Task) error {
	if t == nil {
		return errors.New("state: CreateTask requires non-nil task")
	}
	if err := stampTaskIDs(t); err != nil {
		return err
	}
	args, err := taskRowArgs(t)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, taskInsertSQL, args...)
	return err
}

// taskInsertIfAbsentSQL is taskInsertSQL's DO NOTHING variant: the legacy
// task backfill (pkg/hub/taskbackfill.go, issue #742) inserts with this
// statement so a re-run is a no-op for ids already present and an existing
// row is never overwritten (the backfillInsertSQL discipline for sessions).
const taskInsertIfAbsentSQL = `INSERT INTO tasks (` + taskSelectCols + `)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (id) DO NOTHING`

// CreateTaskIfAbsent implements TaskStore: stamps id/timestamps like
// CreateTask, then inserts with ON CONFLICT (id) DO NOTHING — (false, nil)
// reports an existing id left untouched, (true, nil) a created row.
func (s *PostgresTaskStore) CreateTaskIfAbsent(ctx context.Context, t *Task) (bool, error) {
	if t == nil {
		return false, errors.New("state: CreateTaskIfAbsent requires non-nil task")
	}
	if err := stampTaskIDs(t); err != nil {
		return false, err
	}
	args, err := taskRowArgs(t)
	if err != nil {
		return false, err
	}
	tag, err := s.pool.Exec(ctx, taskInsertIfAbsentSQL, args...)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// taskUpdateSQL persists fn's result under the row lock; the store stamps
// updated_at = now() (the Task field is overwritten, matching
// MemoryTaskStore and the PostgresStateStore convention), and the RETURNING
// clause hands back the committed row.
const taskUpdateSQL = `UPDATE tasks SET
	repo = $2, title = $3, body = $4, status = $5, planner_session_id = $6,
	created_by = $7, external_depends_on = $8, external_ref = $9, updated_at = now()
WHERE id = $1
RETURNING ` + taskSelectCols

// UpdateTask implements TaskStore: atomic read-modify-write in one
// transaction. A transaction-scoped advisory lock keyed on id serializes
// concurrent Updates of the same task (including the absent-row path,
// which FOR UPDATE alone cannot lock); the existing row is then selected
// FOR UPDATE (fn receives nil when absent), fn's non-nil result is written
// under the row lock (UPDATE when the row exists, INSERT when fn created
// it), an fn error aborts with no write, and a nil result is a no-op
// returning (nil, nil).
func (s *PostgresTaskStore) UpdateTask(ctx context.Context, id string, fn func(*Task) (*Task, error)) (*Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	// The advisory lock is held until commit/rollback and serializes every
	// Update of the same id across transactions; FOR UPDATE alone locks
	// zero rows for an absent task. The key is computed in Go and passed as
	// an int64, never a text parameter (issue #527 / advisoryLockKey doc).
	// No transitional legacy double-lock: tasks are new, so no pre-existing
	// replica holds any lock in this key domain.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(id)); err != nil {
		return nil, fmt.Errorf("state: advisory lock task %s: %w", id, err)
	}
	existing, rowErr := scanTaskRow(tx.QueryRow(ctx, getTaskForUpdateSQL, id))
	if rowErr != nil && !errors.Is(rowErr, ErrTaskNotFound) {
		return nil, rowErr
	}
	out, err := fn(existing) // nil when absent: fn decides whether to create it
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if out.ID != "" && out.ID != id {
		return nil, fmt.Errorf("state: Update result task id %q does not match %q", out.ID, id)
	}
	t := *out
	t.ID = id
	args, err := taskRowArgs(&t)
	if err != nil {
		return nil, err
	}
	var result *Task
	if existing == nil {
		// Absent row with a create intent: insert it, stamping the
		// timestamps like CreateTask does. UpdatedAt is force-stamped
		// (not just filled when zero) so a fn result carrying a stale
		// timestamp never persists verbatim — matching taskUpdateSQL's
		// updated_at = now() and MemoryTaskStore.UpdateTask.
		if err := stampTaskIDs(&t); err != nil {
			return nil, err
		}
		t.UpdatedAt = time.Now().UTC()
		args, err = taskRowArgs(&t)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, taskInsertSQL, args...); err != nil {
			return nil, err
		}
		result, err = scanTaskRow(tx.QueryRow(ctx, getTaskSQL, id))
	} else {
		// Rewrite the existing row; updated_at is stamped by the store.
		result, err = scanTaskRow(tx.QueryRow(ctx, taskUpdateSQL, args[:9]...))
	}
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("state: commit update task %s: %w", id, err)
	}
	return result, nil
}

// listTasksSQL serves ListTasks: every task for a planner session,
// created_at ASC (ties by id) — matching MemoryTaskStore.ListTasks. The
// planner_session_id index from 009_tasks.sql serves the filter.
const listTasksSQL = `SELECT ` + taskSelectCols + ` FROM tasks
WHERE planner_session_id = $1
ORDER BY created_at ASC, id ASC`

// scanTasks collects a multi-row task read (plain or joined; the scan
// order is taskSelectCols in both cases).
func scanTasks(rows pgx.Rows) ([]Task, error) {
	out := []Task{}
	for rows.Next() {
		var r taskRow
		if err := rows.Scan(scanTaskDest(&r)...); err != nil {
			return nil, err
		}
		t, err := r.task()
		if err != nil {
			return nil, err
		}
		out = append(out, *t)
	}
	return out, rows.Err()
}

// ListTasks implements TaskStore.
func (s *PostgresTaskStore) ListTasks(ctx context.Context, plannerSessionID string) ([]Task, error) {
	rows, err := s.pool.Query(ctx, listTasksSQL, plannerSessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// setDependenciesDeleteSQL clears the task's previous dependency set before
// the replacement rows are inserted (SetDependencies is a set replace).
const setDependenciesDeleteSQL = `DELETE FROM task_dependencies WHERE task_id = $1`

// setDependenciesInsertSQL adds one replacement dependency row; the
// foreign keys reject unknown ids in both directions (mapped to
// ErrTaskNotFound by mapFKViolation; the primary key plus the pre-insert
// dedupe keep the rows unique).
const setDependenciesInsertSQL = `INSERT INTO task_dependencies (task_id, depends_on_task_id)
VALUES ($1, $2)`

// taskExistsSQL is the existence probe SetDependencies runs before it
// replaces a dependency set: an unknown task is ErrTaskNotFound even when
// dependsOnTaskIDs is empty, where the DELETE alone would silently
// succeed (matching MemoryTaskStore).
const taskExistsSQL = `SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1)`

// mapFKViolation maps a Postgres foreign-key violation (SQLSTATE 23503) to
// ErrTaskNotFound, so callers can use errors.Is portably across the Memory
// and Postgres stores. Any other error is returned unchanged.
func mapFKViolation(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		return fmt.Errorf("state: unknown task: %w (%s)", ErrTaskNotFound, pgErr.Message)
	}
	return err
}

// SetDependencies implements TaskStore: the delete + re-insert runs in one
// transaction so a mid-flight failure can never leave a half-replaced
// dependency set.
func (s *PostgresTaskStore) SetDependencies(ctx context.Context, taskID string, dependsOnTaskIDs []string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	return setDependenciesTx(ctx, tx, taskID, dependsOnTaskIDs)
}

// replaceTaskDepsTx runs the delete + re-insert body of a dependency
// replacement inside the given transaction (the caller holds the
// appropriate serialization lock). Duplicates in deps are inserted once;
// an unknown dep id surfaces the join table's foreign-key violation
// (mapped to ErrTaskNotFound by mapFKViolation).
func replaceTaskDepsTx(ctx context.Context, tx pgx.Tx, taskID string, deps []string) error {
	if _, err := tx.Exec(ctx, setDependenciesDeleteSQL, taskID); err != nil {
		return err
	}
	for _, dep := range deps {
		if _, err := tx.Exec(ctx, setDependenciesInsertSQL, taskID, dep); err != nil {
			return mapFKViolation(err) // unknown dep id → ErrTaskNotFound
		}
	}
	return nil
}

// setDependenciesTx runs the replace inside the given transaction: a
// transaction-scoped advisory lock keyed on taskID (the same key domain as
// UpdateTask) serializes concurrent replaces of the same task, matching
// MemoryTaskStore's mutex and guaranteeing last-writer-wins — without it,
// interleaved transactions under READ COMMITTED can merge two replacement
// sets into a union or fail with a raw 23505 unique violation.
func setDependenciesTx(ctx context.Context, tx pgx.Tx, taskID string, dependsOnTaskIDs []string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(taskID)); err != nil {
		return fmt.Errorf("state: advisory lock task %s: %w", taskID, err)
	}
	// Existence check first: an unknown taskID is ErrTaskNotFound even
	// for an empty replacement set, where the DELETE alone would commit
	// as a silent no-op success (unlike MemoryTaskStore).
	var exists bool
	if err := tx.QueryRow(ctx, taskExistsSQL, taskID).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrTaskNotFound
	}
	cleaned, _ := dedupeTaskDeps(dependsOnTaskIDs)
	if err := replaceTaskDepsTx(ctx, tx, taskID, cleaned); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// taskExistenceAndDepsSQL is the existence probe SetDependenciesChecked
// runs before its cycle walk: the first column reports whether taskID
// itself exists, the second counts how many of the proposed (deduped)
// dependency ids resolve to tasks — a count below the list length means at
// least one unknown dependency.
const taskExistenceAndDepsSQL = `SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1),
	(SELECT COUNT(*) FROM unnest($2::text[]) AS d(id)
		 WHERE EXISTS(SELECT 1 FROM tasks WHERE id = d.id))`

// taskDepCycleSQL walks the reverse (dependent) edges from taskID — every
// task that (transitively) depends on it — bounded at $2 hops, and reports
// whether any proposed dependency id (a text[] in $3) is reachable from
// taskID (i.e. already depends on taskID, so the new edge would close a
// cycle) and whether the walk hit the hop budget (fail-closed signal).
// UNION (not UNION ALL) dedupes (id, depth) rows so a pre-existing cycle
// in the stored graph terminates the walk.
const taskDepCycleSQL = `WITH RECURSIVE walk(id, depth) AS (
	SELECT $1::text, 0
	UNION
	SELECT d.task_id, w.depth + 1
	FROM task_dependencies d JOIN walk w ON d.depends_on_task_id = w.id
	WHERE w.depth < $2::int
)
SELECT (SELECT COUNT(*) > 0 FROM walk WHERE id = ANY($3::text[])),
	(SELECT COUNT(*) > 0 FROM walk WHERE depth >= $2::int)`

// SetDependenciesChecked implements TaskStore: existence checks, bounded
// reverse-edge cycle walk, and the join-table replace all run in one
// transaction holding the graph-wide advisory lock (taskGraphAdvisoryLockKey
// in advisoryLockKey's int64 key domain), so a cycle check-and-replace on
// one replica serializes against every other check-and-replace on every
// replica — two concurrent replaces can never jointly commit a cycle.
func (s *PostgresTaskStore) SetDependenciesChecked(ctx context.Context, taskID string, dependsOnTaskIDs []string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	return setDependenciesCheckedTx(ctx, tx, taskID, dependsOnTaskIDs)
}

// setDependenciesCheckedTx is the transaction body of
// PostgresTaskStore.SetDependenciesChecked: graph-wide advisory lock,
// existence probe, bounded cycle walk, replace, commit. Cycles return an
// error wrapping ErrDependencyCycle; an exhausted walk budget fails closed.
func setDependenciesCheckedTx(ctx context.Context, tx pgx.Tx, taskID string, dependsOnTaskIDs []string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(taskGraphAdvisoryLockKey)); err != nil {
		return fmt.Errorf("state: advisory lock task dependency graph: %w", err)
	}
	cleaned, _ := dedupeTaskDeps(dependsOnTaskIDs)
	var taskExists bool
	var depsFound int
	if err := tx.QueryRow(ctx, taskExistenceAndDepsSQL, taskID, cleaned).Scan(&taskExists, &depsFound); err != nil {
		return err
	}
	if !taskExists {
		return ErrTaskNotFound
	}
	if depsFound != len(cleaned) {
		return fmt.Errorf("state: unknown dependency task: %w", ErrTaskNotFound)
	}
	for _, dep := range cleaned {
		if dep == taskID {
			return fmt.Errorf("state: task %q cannot depend on itself: %w", taskID, ErrDependencyCycle)
		}
	}
	var cycle, exhausted bool
	if err := tx.QueryRow(ctx, taskDepCycleSQL, taskID, taskDepWalkMaxVisits, cleaned).Scan(&cycle, &exhausted); err != nil {
		return err
	}
	if exhausted {
		return errors.New("state: dependency graph too large to validate for cycles")
	}
	if cycle {
		return fmt.Errorf("state: dependency cycle: task %q would depend on a task that already (transitively) depends on it: %w", taskID, ErrDependencyCycle)
	}
	if err := replaceTaskDepsTx(ctx, tx, taskID, cleaned); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// listDependenciesSQL is the forward lookup: every task taskID depends on,
// joined back to tasks for the full rows. Served by the task_id index from
// 009_tasks.sql.
const listDependenciesSQL = `SELECT t.` + taskSelectCols + `
FROM task_dependencies d JOIN tasks t ON t.id = d.depends_on_task_id
WHERE d.task_id = $1
ORDER BY t.created_at ASC, t.id ASC`

// ListDependencies implements TaskStore.
func (s *PostgresTaskStore) ListDependencies(ctx context.Context, taskID string) ([]Task, error) {
	rows, err := s.pool.Query(ctx, listDependenciesSQL, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// listDependentsSQL is the reverse lookup: every task whose dependency set
// contains taskID, joined back to tasks for the full rows. Served by the
// depends_on_task_id index from 009_tasks.sql.
const listDependentsSQL = `SELECT t.` + taskSelectCols + `
FROM task_dependencies d JOIN tasks t ON t.id = d.task_id
WHERE d.depends_on_task_id = $1
ORDER BY t.created_at ASC, t.id ASC`

// ListDependents implements TaskStore.
func (s *PostgresTaskStore) ListDependents(ctx context.Context, taskID string) ([]Task, error) {
	rows, err := s.pool.Query(ctx, listDependentsSQL, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTasks(rows)
}

// recordNotificationSQL appends one outbound notification receipt; the
// unique index on (provider, target_id, message_id) rejects a duplicate
// delivery of the same message (SQLSTATE 23505).
const recordNotificationSQL = `INSERT INTO task_notifications (task_id, provider, target_id, message_id)
VALUES ($1, $2, $3, $4)`

// RecordNotification implements TaskStore: an unknown taskID surfaces the
// receipt's foreign-key violation, mapped to ErrTaskNotFound (matching
// MemoryTaskStore); a duplicate receipt keeps the raw unique-violation
// error.
func (s *PostgresTaskStore) RecordNotification(ctx context.Context, taskID, provider, targetID, messageID string) error {
	_, err := s.pool.Exec(ctx, recordNotificationSQL, taskID, provider, targetID, messageID)
	return mapFKViolation(err)
}

// lookupByNotificationSQL resolves an inbound notification back to its
// task via the unique (provider, target_id, message_id) index.
const lookupByNotificationSQL = `SELECT t.` + taskSelectCols + `
FROM task_notifications n JOIN tasks t ON t.id = n.task_id
WHERE n.provider = $1 AND n.target_id = $2 AND n.message_id = $3`

// LookupByNotification implements TaskStore: returns ErrTaskNotFound when
// no receipt matches the key.
func (s *PostgresTaskStore) LookupByNotification(ctx context.Context, provider, targetID, messageID string) (*Task, error) {
	var r taskRow
	row := s.pool.QueryRow(ctx, lookupByNotificationSQL, provider, targetID, messageID)
	err := row.Scan(scanTaskDest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	return r.task()
}

// lookupByIssueRefSQL resolves a linked issue back to its task: the
// JSONB external_ref's provider and number fields are compared as text
// (json.Marshal of the Go int never emits a non-integer number, so the
// text form is canonical). The expression index from
// migrations/011_task_issue_lookup.sql serves the lookup; the ordering
// matches MemoryTaskStore.LookupByIssueRef — a non-terminal (live) task is
// preferred over a terminal done/abandoned one (a resubmitted issue can own
// both), earliest-created first within each class.
const lookupByIssueRefSQL = `SELECT ` + taskSelectCols + ` FROM tasks
WHERE repo = $1 AND external_ref->>'provider' = $2 AND external_ref->>'number' = $3
ORDER BY (status IN ('done', 'abandoned')) ASC, created_at ASC, id ASC
LIMIT 1`

// LookupByIssueRef implements TaskStore: returns ErrTaskNotFound when no
// task of the repo owns the issue number under the provider.
func (s *PostgresTaskStore) LookupByIssueRef(ctx context.Context, repo, provider string, issueNumber int) (*Task, error) {
	return scanTaskRow(s.pool.QueryRow(ctx, lookupByIssueRefSQL, repo, provider, strconv.Itoa(issueNumber)))
}
