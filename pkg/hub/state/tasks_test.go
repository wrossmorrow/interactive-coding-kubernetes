package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// --- JSON serialization ---

func TestTaskJSONRoundTrip(t *testing.T) {
	// All Task fields must use snake_case json tags matching DB column
	// names, including external_ref (the one field that was untagged).
	task := &Task{
		ID:                "t1",
		Repo:              "org/repo",
		Title:             "title",
		Body:              "body",
		Status:            TaskStatusSubmitted,
		PlannerSessionID:  "ps1",
		CreatedBy:         "octocat",
		ExternalDependsOn: []string{"other"},
		ExternalRef:       &TaskExternalRef{Provider: "github", Number: 7, URL: "u", PRNumber: 8},
		CreatedAt:         time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		UpdatedAt:         time.Date(2026, 1, 3, 3, 4, 5, 0, time.UTC),
	}
	blob, err := json.Marshal(task)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"planner_session_id"`,
		`"created_by"`,
		`"external_depends_on"`,
		`"external_ref"`,
		`"pr_number":8`,
		`"created_at"`,
		`"updated_at"`,
	} {
		if !strings.Contains(string(blob), want) {
			t.Errorf("marshaled Task missing %q: %s", want, blob)
		}
	}
	var got Task
	if err := json.Unmarshal(blob, &got); err != nil {
		t.Fatal(err)
	}
	if got.CreatedBy != "octocat" {
		t.Errorf("round-trip CreatedBy = %q, want %q", got.CreatedBy, "octocat")
	}
	if got.ExternalRef == nil || *got.ExternalRef != *task.ExternalRef {
		t.Fatalf("round-trip ExternalRef = %+v, want %+v", got.ExternalRef, task.ExternalRef)
	}
	got.ExternalRef = nil
	blob, err = json.Marshal(&got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(blob), "external_ref") {
		t.Errorf("nil ExternalRef should be omitted: %s", blob)
	}
}

// TestMemoryTaskStoreCreatedByRoundTrip: CreatedBy survives CreateTask /
// GetTask / UpdateTask / ListTasks (issue #873, Memory/Postgres parity:
// the Postgres side is covered by the same column list in taskSelectCols —
// TestTaskSQLColumnArgParity — and the TEST_DATABASE_URL-gated integration
// suite).
func TestMemoryTaskStoreCreatedByRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()
	t1 := &Task{Repo: "org/repo", Title: "attributed", Body: "b", Status: TaskStatusDraft, CreatedBy: "octocat"}
	if err := s.CreateTask(ctx, t1); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTask(ctx, t1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.CreatedBy != "octocat" {
		t.Fatalf("GetTask CreatedBy = %q, want %q", got.CreatedBy, "octocat")
	}
	// UpdateTask persists a revised creator (and preserves it on no-op
	// fn results): attribution is a plain field, not create-immutable.
	up, err := s.UpdateTask(ctx, t1.ID, func(t *Task) (*Task, error) {
		t.CreatedBy = "hubot"
		return t, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if up.CreatedBy != "hubot" {
		t.Fatalf("UpdateTask CreatedBy = %q, want %q", up.CreatedBy, "hubot")
	}
	// The "" sentinel (legacy rows, unresolved creators) round-trips too.
	t2 := &Task{Repo: "org/repo", Title: "legacy", Body: "b", Status: TaskStatusDraft}
	if err := s.CreateTask(ctx, t2); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetTask(ctx, t2.ID); err != nil || got.CreatedBy != "" {
		t.Fatalf("sentinel CreatedBy = %q (err %v), want %q", got.CreatedBy, err, "")
	}
	// CreateTaskIfAbsent carries CreatedBy like CreateTask.
	t3 := &Task{ID: "t-absent", Repo: "org/repo", Title: "x", Body: "b", Status: TaskStatusDraft, CreatedBy: "alice"}
	created, err := s.CreateTaskIfAbsent(ctx, t3)
	if err != nil || !created {
		t.Fatalf("CreateTaskIfAbsent = %v, %v", created, err)
	}
	if got, err := s.GetTask(ctx, "t-absent"); err != nil || got.CreatedBy != "alice" {
		t.Fatalf("CreateTaskIfAbsent CreatedBy = %q (err %v), want %q", got.CreatedBy, err, "alice")
	}
}

// --- Migration 009 integrity (zero-infra: embedded FS) ---

func TestTaskMigrationIntegrity(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 18 {
		t.Fatalf("embedded migration count = %d, want 18", len(migrations))
	}
	m := migrations[8]
	if m.version != 9 || m.name != "009_tasks.sql" {
		t.Fatalf("ninth migration = %d/%q, want 9/009_tasks.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS tasks",
		"CREATE TABLE IF NOT EXISTS task_dependencies",
		"CREATE TABLE IF NOT EXISTS task_notifications",
		"CREATE INDEX IF NOT EXISTS idx_tasks_planner_session ON tasks (planner_session_id)",
		"REFERENCES tasks(id) ON DELETE CASCADE",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_task_notifications_key ON task_notifications (provider, target_id, message_id)",
		"CREATE INDEX IF NOT EXISTS idx_task_dependencies_depends_on ON task_dependencies (depends_on_task_id)",
		"CREATE INDEX IF NOT EXISTS idx_task_notifications_task ON task_notifications (task_id)",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("009_tasks.sql missing %q", want)
		}
	}
	// 011_task_issue_lookup.sql: the reverse-lookup expression index
	// (LookupByIssueRef, issue #728).
	m = migrations[10]
	if m.version != 11 || m.name != "011_task_issue_lookup.sql" {
		t.Fatalf("eleventh migration = %d/%q, want 11/011_task_issue_lookup.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE INDEX IF NOT EXISTS idx_tasks_external_ref_issue",
		"(external_ref->>'provider')",
		"(external_ref->>'number')",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("011_task_issue_lookup.sql missing %q", want)
		}
	}
}

// --- Migration 017 integrity (zero-infra: embedded FS) ---

func TestTaskCreatedByMigrationIntegrity(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	var m *migration
	for i := range migrations {
		if migrations[i].version == 17 {
			m = &migrations[i]
			break
		}
	}
	if m == nil {
		t.Fatal("migration version 17 missing from the embedded set")
	}
	if m.name != "017_tasks_created_by.sql" {
		t.Fatalf("migration 17 = %q, want 017_tasks_created_by.sql", m.name)
	}
	for _, want := range []string{
		"ALTER TABLE tasks ADD COLUMN IF NOT EXISTS created_by TEXT NOT NULL DEFAULT ''",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("017_tasks_created_by.sql missing %q", want)
		}
	}
}

// TestTaskSQLColumnArgParity guards the taskSelectCols insert/update
// parameter lists against column drift: the insert must carry one placeholder
// per column (one per taskRowArgs entry), and the update statement one
// placeholder per column minus created_at/updated_at (store-stamped) — the
// exact count taskUpdateSQL's args[:9] slice in UpdateTask relies on.
func TestTaskSQLColumnArgParity(t *testing.T) {
	cols := strings.Split(taskSelectCols, ",")
	if len(cols) != 11 {
		t.Fatalf("taskSelectCols has %d columns (%v), want 11", len(cols), cols)
	}
	for name, sql := range map[string]string{
		"taskInsertSQL":         taskInsertSQL,
		"taskInsertIfAbsentSQL": taskInsertIfAbsentSQL,
	} {
		for i := 1; i <= len(cols); i++ {
			if !strings.Contains(sql, fmt.Sprintf("$%d", i)) {
				t.Errorf("%s missing placeholder $%d", name, i)
			}
		}
		if strings.Contains(taskInsertIfAbsentSQL, "DO UPDATE") {
			t.Errorf("taskInsertIfAbsentSQL must be a DO NOTHING insert")
		}
	}
	// Update: every column except created_at/updated_at is a parameter.
	for i := 1; i <= 9; i++ {
		if !strings.Contains(taskUpdateSQL, fmt.Sprintf("$%d", i)) {
			t.Errorf("taskUpdateSQL missing placeholder $%d", i)
		}
	}
	if !strings.Contains(taskUpdateSQL, "created_by = $7") {
		t.Errorf("taskUpdateSQL must persist created_by: %s", taskUpdateSQL)
	}
	// taskRowArgs must hand out exactly one arg per insert column, with
	// created_by at the column position (index 6) the update SQL references.
	args, err := taskRowArgs(&Task{ID: "t1", Repo: "o/r", CreatedBy: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != len(cols) {
		t.Fatalf("taskRowArgs = %d args, want %d (one per column)", len(args), len(cols))
	}
	if args[6] != "alice" {
		t.Errorf("taskRowArgs created_by slot = %v, want %q", args[6], "alice")
	}
}

// --- MemoryTaskStore ---

func TestMemoryTaskStoreCRUD(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()

	// Missing task → ErrTaskNotFound (never a nil-pointer read).
	if _, err := s.GetTask(ctx, "nope"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("GetTask(missing) = %v, want ErrTaskNotFound", err)
	}

	// Create assigns a UUIDv7 id when empty and stamps timestamps.
	task := &Task{
		Repo:              "org/repo",
		Title:             "add widget support",
		Body:              "draft body\n\nDepends on: thing one",
		Status:            TaskStatusDraft,
		PlannerSessionID:  "sess-1",
		ExternalDependsOn: []string{"thing one"},
	}
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(task.ID); err != nil {
		t.Fatalf("assigned id %q is not a UUID: %v", task.ID, err)
	}
	if task.CreatedAt.IsZero() || task.UpdatedAt.IsZero() {
		t.Fatalf("timestamps not stamped: %+v", task)
	}

	// Duplicate id is rejected.
	dup := *task
	if err := s.CreateTask(ctx, &dup); err == nil {
		t.Fatal("duplicate id must fail")
	}
	if err := s.CreateTask(ctx, nil); err == nil {
		t.Fatal("nil task must fail")
	}

	// Get hands out a copy: mutating it (including the slice and the
	// external-ref struct) never touches store internals.
	got, err := s.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	got.Title = "mutated"
	got.ExternalDependsOn[0] = "mutated"
	got2, err := s.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got2.Title != "add widget support" || got2.ExternalDependsOn[0] != "thing one" {
		t.Fatalf("store internals mutated through handed-out copy: %+v", got2)
	}
	if got2.ExternalRef != nil {
		t.Fatal("ExternalRef must stay nil for an unsubmitted draft")
	}
}

func TestMemoryTaskStoreUpdateTransitions(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()

	task := &Task{Repo: "org/repo", Title: "t", Status: TaskStatusDraft, PlannerSessionID: "sess-1"}
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}

	// Status transitions draft → submitted → solving → done, with the
	// external ref set at submission time.
	steps := []struct {
		from TaskStatus
		to   TaskStatus
	}{{TaskStatusDraft, TaskStatusSubmitted}, {TaskStatusSubmitted, TaskStatusSolving}, {TaskStatusSolving, TaskStatusDone}}
	for _, step := range steps {
		out, err := s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
			if cur == nil || cur.Status != step.from {
				return nil, fmt.Errorf("unexpected current state %+v", cur)
			}
			cur.Status = step.to
			if step.to == TaskStatusSubmitted {
				cur.ExternalRef = &TaskExternalRef{Provider: "github", Number: 42, URL: "https://github.com/org/repo/issues/42"}
			}
			return cur, nil
		})
		if err != nil {
			t.Fatalf("transition %s → %s: %v", step.from, step.to, err)
		}
		if out.Status != step.to {
			t.Fatalf("after transition: status = %q, want %q", out.Status, step.to)
		}
	}
	got, err := s.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TaskStatusDone || got.ExternalRef == nil || got.ExternalRef.Number != 42 {
		t.Fatalf("final state wrong: %+v", got)
	}

	// Mutating the returned copy must not touch the store.
	got.Title = "mutated"
	got2, _ := s.GetTask(ctx, task.ID)
	if got2.Title != "t" {
		t.Fatal("Update handed out an aliased task")
	}

	// Absent task: fn receives nil.
	var sawNil bool
	out, err := s.UpdateTask(ctx, "missing", func(cur *Task) (*Task, error) {
		sawNil = cur == nil
		return nil, nil // (nil, nil): drop, no persist
	})
	if err != nil || out != nil || !sawNil {
		t.Fatalf("absent Update = (%v, %v), want (nil, nil) with fn(nil)", out, err)
	}

	// Existing task: fn receives the current copy, never nil.
	out, err = s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
		if cur == nil {
			t.Error("fn received nil for an existing task")
		}
		return nil, nil
	})
	if err != nil || out != nil {
		t.Fatalf("(nil, nil) Update on existing task = (%v, %v)", out, err)
	}
	if _, err := s.GetTask(ctx, task.ID); err != nil {
		t.Fatal("a (nil, nil) Update must not persist or drop the task")
	}

	// fn error aborts with no write.
	boom := errors.New("boom")
	if _, err := s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatalf("fn error = %v, want boom", err)
	}

	// An fn result with a mismatched id is rejected.
	_, err = s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
		cur.ID = "other"
		return cur, nil
	})
	if err == nil {
		t.Fatal("mismatched id Update must fail")
	}

	// The store stamps UpdatedAt on every persisted write.
	stale := time.Now().Add(-time.Hour).UTC()
	out, err = s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
		cur.UpdatedAt = stale
		return cur, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !out.UpdatedAt.After(stale) {
		t.Fatalf("UpdatedAt = %v, want a fresh store-stamped time", out.UpdatedAt)
	}

	// created_at discipline (mirroring PostgresTaskStore): an update
	// preserves the stored CreatedAt even when fn returns a fresh task
	// with a zero one, and the create-if-absent path stamps a zero
	// CreatedAt (a stored zero would poison ListTasks' ordering).
	created := time.Unix(1700000000, 0).UTC()
	ctask := &Task{ID: "task-ts", Repo: "org/repo", Title: "t", Status: TaskStatusDraft, PlannerSessionID: "sess-ts", CreatedAt: created}
	if err := s.CreateTask(ctx, ctask); err != nil {
		t.Fatal(err)
	}
	out, err = s.UpdateTask(ctx, ctask.ID, func(*Task) (*Task, error) {
		return &Task{Repo: "org/repo", Title: "fresh", Status: TaskStatusDraft, PlannerSessionID: "sess-ts"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !out.CreatedAt.Equal(created) {
		t.Fatalf("update overwrote CreatedAt = %v, want the stored %v", out.CreatedAt, created)
	}
	fresh := &Task{ID: "task-ts-fresh", Repo: "org/repo", Title: "t", Status: TaskStatusDraft, PlannerSessionID: "sess-ts"}
	if _, err := s.UpdateTask(ctx, fresh.ID, func(*Task) (*Task, error) { return fresh, nil }); err != nil {
		t.Fatal(err)
	}
	gotFresh, err := s.GetTask(ctx, fresh.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotFresh.CreatedAt.IsZero() {
		t.Fatal("create-if-absent Update stored a zero CreatedAt")
	}
}

func TestMemoryTaskStoreListAndDependencies(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()

	mk := func(id, session, title string) *Task {
		task := &Task{ID: id, Repo: "org/repo", Title: title, Status: TaskStatusDraft, PlannerSessionID: session, CreatedAt: time.Unix(1700000000, 0).UTC()}
		if err := s.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		return task
	}
	mk("task-a", "sess-1", "a")
	mk("task-b", "sess-1", "b")
	mk("task-c", "sess-2", "c")

	list, err := s.ListTasks(ctx, "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].ID != "task-a" || list[1].ID != "task-b" {
		t.Fatalf("ListTasks(sess-1) = %+v", list)
	}
	if list, err = s.ListTasks(ctx, "sess-2"); err != nil || len(list) != 1 || list[0].ID != "task-c" {
		t.Fatalf("ListTasks(sess-2) = (%+v, %v)", list, err)
	}

	// Dependency graph: a and b depend on c; ListDependents(c) is the
	// reverse lookup.
	if err := s.SetDependencies(ctx, "task-a", []string{"task-c"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDependencies(ctx, "task-b", []string{"task-c", "task-c"}); err != nil {
		t.Fatal(err) // duplicates collapse
	}
	deps, err := s.ListDependents(ctx, "task-c")
	if err != nil {
		t.Fatal(err)
	}
	if len(deps) != 2 || deps[0].ID != "task-a" || deps[1].ID != "task-b" {
		t.Fatalf("ListDependents(task-c) = %+v", deps)
	}

	// FK discipline: unknown ids are rejected in both directions.
	if err := s.SetDependencies(ctx, "task-a", []string{"ghost"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown dependency = %v, want ErrTaskNotFound", err)
	}
	if err := s.SetDependencies(ctx, "ghost", nil); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task id = %v, want ErrTaskNotFound", err)
	}
	// A rejected replace leaves the previous set untouched.
	deps, _ = s.ListDependents(ctx, "task-c")
	if len(deps) != 2 {
		t.Fatalf("rejected replace mutated the dependency set: %+v", deps)
	}

	// SetDependencies replaces (not appends): a now depends on b only.
	if err := s.SetDependencies(ctx, "task-a", []string{"task-b"}); err != nil {
		t.Fatal(err)
	}
	deps, _ = s.ListDependents(ctx, "task-c")
	if len(deps) != 1 || deps[0].ID != "task-b" {
		t.Fatalf("after replace ListDependents(task-c) = %+v", deps)
	}

	// Forward lookup: ListDependencies(a) is the tasks a depends on.
	if deps, err = s.ListDependencies(ctx, "task-a"); err != nil || len(deps) != 1 || deps[0].ID != "task-b" {
		t.Fatalf("ListDependencies(task-a) = (%+v, %v), want [task-b]", deps, err)
	}
	if deps, err = s.ListDependencies(ctx, "task-c"); err != nil || len(deps) != 0 {
		t.Fatalf("ListDependencies(task-c) = (%+v, %v), want empty", deps, err)
	}
	if deps, err = s.ListDependencies(ctx, "ghost"); err != nil || len(deps) != 0 {
		t.Fatalf("ListDependencies(ghost) = (%+v, %v), want empty", deps, err)
	}
}

func TestMemoryTaskStoreNotifications(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()

	task := &Task{ID: "task-n", Repo: "org/repo", Title: "t", Status: TaskStatusSubmitted, PlannerSessionID: "sess-1"}
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}

	if err := s.RecordNotification(ctx, "task-n", "slack", "C123", "1700000000.000100"); err != nil {
		t.Fatal(err)
	}
	// Reverse lookup resolves the receipt back to its task.
	got, err := s.LookupByNotification(ctx, "slack", "C123", "1700000000.000100")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "task-n" {
		t.Fatalf("LookupByNotification = %+v, want task-n", got)
	}
	// The unique (provider, target, message) key rejects duplicates.
	if err := s.RecordNotification(ctx, "task-n", "slack", "C123", "1700000000.000100"); err == nil {
		t.Fatal("duplicate notification must be rejected")
	}
	// Unknown keys → ErrTaskNotFound.
	if _, err := s.LookupByNotification(ctx, "slack", "C999", "x"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown notification = %v, want ErrTaskNotFound", err)
	}
	// Unknown task id violates the receipt's foreign key.
	if err := s.RecordNotification(ctx, "ghost", "slack", "C1", "m1"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("receipt for unknown task = %v, want ErrTaskNotFound", err)
	}
}

func TestMemoryTaskStoreConcurrentSmoke(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()

	const writers = 8
	const perWriter = 25
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				task := &Task{Repo: "org/repo", Title: fmt.Sprintf("task-%d-%d", w, i), Status: TaskStatusDraft, PlannerSessionID: "sess-race"}
				if err := s.CreateTask(ctx, task); err != nil {
					t.Errorf("create: %v", err)
					return
				}
				if _, err := s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
					cur.Status = TaskStatusSubmitted
					return cur, nil
				}); err != nil {
					t.Errorf("update: %v", err)
					return
				}
			}
		}(w)
	}
	// Concurrent readers/listers must never observe torn state.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < perWriter; i++ {
			list, err := s.ListTasks(ctx, "sess-race")
			if err != nil {
				t.Errorf("list: %v", err)
				return
			}
			for _, task := range list {
				if task.Status != TaskStatusDraft && task.Status != TaskStatusSubmitted {
					t.Errorf("torn status %q on task %s", task.Status, task.ID)
				}
			}
		}
	}()
	wg.Wait()

	list, err := s.ListTasks(ctx, "sess-race")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != writers*perWriter {
		t.Fatalf("final count = %d, want %d", len(list), writers*perWriter)
	}
}

// --- PostgresTaskStore (gated on TEST_DATABASE_URL; skipped by just check) ---

func taskTestStore(t *testing.T) *PostgresTaskStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres task store integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Clean up this run's rows (the interface has no Delete); the
		// join tables' ON DELETE CASCADE prunes their rows with the tasks.
		if _, err := s.pool.Exec(ctx, `DELETE FROM tasks WHERE planner_session_id LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return NewPostgresTaskStore(s)
}

func itestTask(title string) *Task {
	return &Task{
		Repo:              "org/repo",
		Title:             title,
		Body:              "itest body\n\nDepends on: thing one",
		Status:            TaskStatusDraft,
		PlannerSessionID:  "itest-" + uuid.NewString(),
		ExternalDependsOn: []string{"thing one"},
	}
}

func TestPostgresTaskStoreRoundTrip(t *testing.T) {
	s := taskTestStore(t)
	ctx := context.Background()

	task := itestTask("add widget support")
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(task.ID); err != nil {
		t.Fatalf("assigned id %q is not a UUID: %v", task.ID, err)
	}

	// Duplicate id is rejected (primary key).
	if err := s.CreateTask(ctx, &Task{ID: task.ID}); err == nil {
		t.Fatal("duplicate id must fail")
	}

	if _, err := s.GetTask(ctx, uuid.NewString()); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("GetTask(missing) = %v, want ErrTaskNotFound", err)
	}

	got, err := s.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Repo != "org/repo" || got.Title != "add widget support" || got.Status != TaskStatusDraft ||
		got.PlannerSessionID != task.PlannerSessionID || got.Body != task.Body {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	if len(got.ExternalDependsOn) != 1 || got.ExternalDependsOn[0] != "thing one" {
		t.Fatalf("external_depends_on round trip = %+v", got.ExternalDependsOn)
	}
	if got.ExternalRef != nil {
		t.Fatalf("external_ref must be NULL pre-submission: %+v", got.ExternalRef)
	}

	// Status transition + external ref through UpdateTask.
	out, err := s.UpdateTask(ctx, task.ID, func(cur *Task) (*Task, error) {
		cur.Status = TaskStatusSubmitted
		cur.ExternalRef = &TaskExternalRef{Provider: "github", Number: 42, URL: "https://github.com/org/repo/issues/42", PRNumber: 43}
		return cur, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != TaskStatusSubmitted || out.ExternalRef == nil || out.ExternalRef.Number != 42 || out.ExternalRef.PRNumber != 43 {
		t.Fatalf("update result wrong: %+v", out)
	}
	got, err = s.GetTask(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != TaskStatusSubmitted || got.ExternalRef == nil || got.ExternalRef.PRNumber != 43 {
		t.Fatalf("persisted update wrong: %+v", got)
	}

	// (nil, nil) drop and fn error abort.
	drop, err := s.UpdateTask(ctx, task.ID, func(*Task) (*Task, error) { return nil, nil })
	if drop != nil || err != nil {
		t.Fatalf("drop Update = (%v, %v)", drop, err)
	}
	boom := errors.New("boom")
	if _, err := s.UpdateTask(ctx, task.ID, func(*Task) (*Task, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatalf("fn error = %v, want boom", err)
	}
	// Absent task: fn(nil), drop.
	var sawNil bool
	drop, err = s.UpdateTask(ctx, uuid.NewString(), func(cur *Task) (*Task, error) {
		sawNil = cur == nil
		return nil, nil
	})
	if drop != nil || err != nil || !sawNil {
		t.Fatalf("absent Update = (%v, %v, sawNil=%v)", drop, err, sawNil)
	}

	// Absent task with a create intent: the store force-stamps UpdatedAt,
	// so a stale timestamp carried by fn's new task is not persisted
	// verbatim (matches taskUpdateSQL's updated_at = now() and
	// MemoryTaskStore).
	stale := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	created, err := s.UpdateTask(ctx, uuid.NewString(), func(*Task) (*Task, error) {
		t := itestTask("created via UpdateTask")
		t.UpdatedAt = stale
		return t, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if created == nil || !created.UpdatedAt.After(stale) {
		t.Fatalf("create-if-absent must stamp updated_at now, got %+v", created)
	}
	got2, err := s.GetTask(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got2.UpdatedAt.After(stale) {
		t.Fatalf("persisted updated_at = %v, want after stale %v", got2.UpdatedAt, stale)
	}
	if got2.CreatedAt.IsZero() {
		t.Fatal("create-if-absent must stamp created_at")
	}

	// ListTasks scoping and ordering.
	list, err := s.ListTasks(ctx, task.PlannerSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].ID != task.ID {
		t.Fatalf("ListTasks = %+v", list)
	}
	other := itestTask("another planner's task")
	other.PlannerSessionID = task.PlannerSessionID
	if err := s.CreateTask(ctx, other); err != nil {
		t.Fatal(err)
	}
	list, err = s.ListTasks(ctx, task.PlannerSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("ListTasks after second create = %+v", list)
	}
	list, err = s.ListTasks(ctx, "itest-no-such-session")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 0 {
		t.Fatalf("ListTasks(unknown) = %+v", list)
	}
}

func TestPostgresTaskStoreDependencies(t *testing.T) {
	s := taskTestStore(t)
	ctx := context.Background()

	a, b, blocker := itestTask("task a"), itestTask("task b"), itestTask("blocker")
	for _, task := range []*Task{a, b, blocker} {
		if err := s.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}

	if err := s.SetDependencies(ctx, a.ID, []string{blocker.ID}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDependencies(ctx, b.ID, []string{blocker.ID, blocker.ID}); err != nil {
		t.Fatal(err) // duplicates collapse
	}
	deps, err := s.ListDependents(ctx, blocker.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(deps) != 2 {
		t.Fatalf("ListDependents = %+v, want a and b", deps)
	}

	// Unknown ids are ErrTaskNotFound in both directions (the FK 23503
	// is mapped by the store; the empty-set case fails the pre-check).
	if err := s.SetDependencies(ctx, a.ID, []string{uuid.NewString()}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown dependency = %v, want ErrTaskNotFound", err)
	}
	if err := s.SetDependencies(ctx, uuid.NewString(), nil); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task id = %v, want ErrTaskNotFound", err)
	}
	// The rejected replace left the previous set untouched.
	deps, _ = s.ListDependents(ctx, blocker.ID)
	if len(deps) != 2 {
		t.Fatalf("rejected replace mutated the dependency set: %+v", deps)
	}

	// Replace semantics: a now depends on b only.
	if err := s.SetDependencies(ctx, a.ID, []string{b.ID}); err != nil {
		t.Fatal(err)
	}
	deps, err = s.ListDependents(ctx, blocker.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(deps) != 1 || deps[0].ID != b.ID {
		t.Fatalf("after replace ListDependents(blocker) = %+v", deps)
	}

	// Forward lookup: ListDependencies mirrors ListDependents.
	aDeps, err := s.ListDependencies(ctx, a.ID)
	if err != nil || len(aDeps) != 1 || aDeps[0].ID != b.ID {
		t.Fatalf("ListDependencies(a) = (%+v, %v), want [b]", aDeps, err)
	}
	blockerDeps, err := s.ListDependencies(ctx, blocker.ID)
	if err != nil || len(blockerDeps) != 0 {
		t.Fatalf("ListDependencies(blocker) = (%+v, %v), want empty", blockerDeps, err)
	}
}

// TestPostgresTaskStoreConcurrentSetDependencies is the integration-level
// regression for the advisory-lock serialization: N concurrent replaces of
// the SAME task with disjoint sets must all succeed and leave exactly one
// caller's set (last-writer-wins). Without the lock, interleaved READ
// COMMITTED transactions can merge the sets into a union.
func TestPostgresTaskStoreConcurrentSetDependencies(t *testing.T) {
	s := taskTestStore(t)
	ctx := context.Background()

	task := itestTask("concurrent replaces")
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	depX, depY := itestTask("dep x"), itestTask("dep y")
	for _, dep := range []*Task{depX, depY} {
		if err := s.CreateTask(ctx, dep); err != nil {
			t.Fatal(err)
		}
	}

	const writers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for i := range writers {
		dep := depX.ID
		if i%2 == 1 {
			dep = depY.ID
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			errCh <- s.SetDependencies(ctx, task.ID, []string{dep})
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent SetDependencies: %v", err)
		}
	}

	// Last-writer-wins: exactly one dependency remains — never the union.
	depsX, err := s.ListDependents(ctx, depX.ID)
	if err != nil {
		t.Fatal(err)
	}
	depsY, err := s.ListDependents(ctx, depY.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(depsX)+len(depsY) != 1 {
		t.Fatalf("final dependency state must be exactly one caller's set, got depsX=%d depsY=%d (union?)", len(depsX), len(depsY))
	}
}

func TestPostgresTaskStoreNotifications(t *testing.T) {
	s := taskTestStore(t)
	ctx := context.Background()

	task := itestTask("notify me")
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}

	if err := s.RecordNotification(ctx, task.ID, "slack", "C123", "1700000000.000100"); err != nil {
		t.Fatal(err)
	}
	// Reverse lookup resolves the receipt back to its task.
	got, err := s.LookupByNotification(ctx, "slack", "C123", "1700000000.000100")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != task.ID {
		t.Fatalf("LookupByNotification = %+v, want %s", got, task.ID)
	}
	// The unique (provider, target, message) index rejects duplicates.
	var pgErr *pgconn.PgError
	err = s.RecordNotification(ctx, task.ID, "slack", "C123", "1700000000.000100")
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("duplicate notification = %v, want unique violation 23505", err)
	}
	// Unknown keys → ErrTaskNotFound.
	if _, err := s.LookupByNotification(ctx, "slack", "C999", "x"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown notification = %v, want ErrTaskNotFound", err)
	}
	// Unknown task id → ErrTaskNotFound (the FK 23503 is mapped by the
	// store, matching MemoryTaskStore).
	if err := s.RecordNotification(ctx, uuid.NewString(), "slack", "C1", "m1"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("receipt for unknown task = %v, want ErrTaskNotFound", err)
	}
}

// TestMapFKViolation is the zero-infra unit test for the 23503 →
// ErrTaskNotFound mapping the Postgres store applies to unknown task and
// dependency ids.
func TestMapFKViolation(t *testing.T) {
	if mapFKViolation(nil) != nil {
		t.Fatal("nil must map to nil")
	}
	fk := &pgconn.PgError{Code: "23503", Message: "insert or update on table \"task_dependencies\" violates foreign key constraint"}
	if err := mapFKViolation(fk); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("23503 = %v, want ErrTaskNotFound", err)
	}
	uniq := &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"}
	if err := mapFKViolation(uniq); err != uniq {
		t.Fatalf("23505 = %v, want the raw driver error", err)
	}
	other := &pgconn.PgError{Code: "42P01", Message: "relation does not exist"}
	if err := mapFKViolation(other); err != other {
		t.Fatalf("other SQLSTATE = %v, want the raw driver error", err)
	}
}

// --- PostgresTaskStore.SetDependencies transaction discipline (zero-infra:
// fake pgx.Tx) ---

// TestSetDependenciesTxAcquiresAdvisoryLock pins the serialization contract:
// the very first statement of a replace is the transaction-scoped advisory
// lock keyed on taskID (same key domain as UpdateTask, int64 arg per issue
// #527), so concurrent replaces of the same task serialize last-writer-wins
// instead of merging sets or surfacing a raw 23505 (the MemoryTaskStore
// holds a mutex around the whole replace).
func TestSetDependenciesTxAcquiresAdvisoryLock(t *testing.T) {
	tx := &fakeTx{row: &fakeExistsRow{exists: true}}
	if err := setDependenciesTx(context.Background(), tx, "task-1", []string{"task-2", "task-2"}); err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) == 0 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
		t.Fatalf("first statement must be the advisory lock, got %v", tx.stmts)
	}
	if len(tx.args) == 0 || len(tx.args[0]) != 1 {
		t.Fatalf("advisory lock must take exactly one argument, got %v", tx.args)
	}
	key, ok := tx.args[0][0].(int64)
	if !ok {
		t.Fatalf("advisory lock arg must be int64, got %T (%v)", tx.args[0][0], tx.args[0][0])
	}
	if key != advisoryLockKey("task-1") {
		t.Fatalf("advisory lock key = %d, want advisoryLockKey(%q) = %d", key, "task-1", advisoryLockKey("task-1"))
	}
	// The replace body follows the lock: delete, then one insert (the
	// duplicate dep is deduped before the insert).
	if len(tx.stmts) != 3 ||
		!strings.HasPrefix(tx.stmts[1], "DELETE FROM task_dependencies") ||
		!strings.HasPrefix(tx.stmts[2], "INSERT INTO task_dependencies") {
		t.Fatalf("unexpected statement order: %v", tx.stmts)
	}
	if tx.commits != 1 {
		t.Fatalf("commits = %d, want 1", tx.commits)
	}
}

func TestSetDependenciesTxUnknownTask(t *testing.T) {
	// Failed exists probe: no delete/insert, no commit.
	tx := &fakeTx{row: &fakeExistsRow{exists: false}}
	if err := setDependenciesTx(context.Background(), tx, "ghost", []string{"task-2"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task = %v, want ErrTaskNotFound", err)
	}
	if len(tx.stmts) != 1 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
		t.Fatalf("only the advisory lock may run for an unknown task, got %v", tx.stmts)
	}
	if tx.commits != 0 {
		t.Fatalf("commits = %d, want 0", tx.commits)
	}

	// Advisory-lock failure aborts before the probe: no commit.
	lockTx := &lockErrTx{err: errors.New("lock boom")}
	if err := setDependenciesTx(context.Background(), lockTx, "task-1", nil); err == nil || !strings.Contains(err.Error(), "advisory lock") {
		t.Fatalf("expected advisory-lock error, got %v", err)
	}
	if lockTx.commits != 0 {
		t.Fatalf("commits = %d, want 0", tx.commits)
	}
}

// --- TaskStore.SetDependenciesChecked ---
//
// The checked replace is the cross-replica-safe dependency commit path
// (create_draft/update_draft): existence check + bounded cycle walk +
// join-table replace in one atomic critical section. These tests pin the
// MemoryTaskStore behavior and the PostgresTaskStore transaction
// discipline (fake pgx.Tx, zero-infra).

func TestMemoryTaskStoreSetDependenciesChecked(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	defer s.Close()
	mk := func(id string) {
		task := &Task{ID: id, Repo: "o/r", Title: id, Body: "b", Status: TaskStatusDraft, PlannerSessionID: "p"}
		if err := s.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	mk("a")
	mk("b")
	mk("c")
	mk("d")

	// Existence discipline (both directions), matching SetDependencies.
	if err := s.SetDependenciesChecked(ctx, "ghost", nil); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task = %v, want ErrTaskNotFound", err)
	}
	if err := s.SetDependenciesChecked(ctx, "a", []string{"ghost"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown dependency = %v, want ErrTaskNotFound", err)
	}
	// A rejected replace leaves the previous set untouched.
	if err := s.SetDependenciesChecked(ctx, "a", []string{"b"}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDependenciesChecked(ctx, "a", []string{"ghost"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("second unknown dependency = %v, want ErrTaskNotFound", err)
	}
	if deps, err := s.ListDependencies(ctx, "a"); err != nil || len(deps) != 1 || deps[0].ID != "b" {
		t.Fatalf("rejected replace mutated the set: %+v (%v)", deps, err)
	}

	// Self-dependency is a cycle.
	if err := s.SetDependenciesChecked(ctx, "a", []string{"a"}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("self-dependency = %v, want ErrDependencyCycle", err)
	}

	// Direct back-edge rejection: b depends on c would close a cycle once
	// c also depends on b. First commit a -> b -> c, then b -> c must be
	// allowed only if c does not (transitively) depend on b.
	if err := s.SetDependenciesChecked(ctx, "b", []string{"c"}); err != nil {
		t.Fatalf("b -> c rejected on an acyclic graph: %v", err)
	}
	// Transitive walk: c must not depend on a (a -> b -> c already exists).
	if err := s.SetDependenciesChecked(ctx, "c", []string{"a"}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("transitive back-edge c -> a = %v, want ErrDependencyCycle", err)
	}
	// Direct back-edge: c -> b closes the a -> b -> c triangle.
	if err := s.SetDependenciesChecked(ctx, "c", []string{"b"}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("direct back-edge c -> b = %v, want ErrDependencyCycle", err)
	}

	// A diamond (d -> b and d -> c, with b -> c) is NOT a cycle and stays
	// accepted, including duplicate ids in the replacement set.
	if err := s.SetDependenciesChecked(ctx, "d", []string{"b", "c", "b"}); err != nil {
		t.Fatalf("diamond d -> {b, c} rejected: %v", err)
	}
	deps, err := s.ListDependencies(ctx, "d")
	if err != nil || len(deps) != 2 {
		t.Fatalf("ListDependencies(d) = %+v (%v), want the deduped 2-edge set", deps, err)
	}

	// Empty replacement clears the set (replace semantics preserved).
	if err := s.SetDependenciesChecked(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	if deps, err := s.ListDependencies(ctx, "a"); err != nil || len(deps) != 0 {
		t.Fatalf("after clearing ListDependencies(a) = %+v (%v), want empty", deps, err)
	}
}

// checkedDepsTx is the fake pgx.Tx for setDependenciesCheckedTx: the same
// Exec recording as fakeTx, plus a QueryRow that dispatches to a scripted
// checkedDepsRow (the existence probe answers first, the recursive cycle
// walk second) and records the query statements/args.
type checkedDepsTx struct {
	fakeTx
	row    *checkedDepsRow
	qstmts []string
	qargs  [][]any
}

func (c *checkedDepsTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	c.qstmts = append(c.qstmts, sql)
	c.qargs = append(c.qargs, args)
	return c.row
}

// checkedDepsRow scripts the two scalar reads of setDependenciesCheckedTx.
type checkedDepsRow struct {
	calls                int
	exists, depsMismatch bool
	depsFound            int
	cycle, exhausted     bool
}

func (r *checkedDepsRow) Scan(dest ...any) error {
	r.calls++
	switch r.calls {
	case 1: // existence probe: task exists + count of resolvable deps
		*(dest[0].(*bool)) = r.exists
		if r.exists && !r.depsMismatch {
			*(dest[1].(*int)) = 1 // one resolvable dep, matching the 1-id arg
		} else {
			*(dest[1].(*int)) = 0
		}
		return nil
	case 2: // cycle walk: cycle hit + budget exhaustion
		*(dest[0].(*bool)) = r.cycle
		*(dest[1].(*bool)) = r.exhausted
		return nil
	default:
		return fmt.Errorf("unexpected QueryRow #%d", r.calls)
	}
}

// TestSetDependenciesCheckedTxLockDiscipline pins the multi-replica
// serialization contract: the very first statement of a checked replace is
// the graph-wide advisory lock (one fixed key for every task, int64 arg per
// issue #527), held for the whole check-and-replace transaction — the
// Postgres analogue of MemoryTaskStore's mutex, so two replicas can never
// jointly commit a cycle.
func TestSetDependenciesCheckedTxLockDiscipline(t *testing.T) {
	tx := &checkedDepsTx{row: &checkedDepsRow{exists: true}}
	if err := setDependenciesCheckedTx(context.Background(), tx, "task-1", []string{"task-2", "task-2"}); err != nil {
		t.Fatal(err)
	}
	if len(tx.stmts) == 0 || !strings.HasPrefix(tx.stmts[0], "SELECT pg_advisory_xact_lock") {
		t.Fatalf("first statement must be the advisory lock, got %v", tx.stmts)
	}
	if len(tx.args) == 0 || len(tx.args[0]) != 1 {
		t.Fatalf("advisory lock must take exactly one argument, got %v", tx.args)
	}
	key, ok := tx.args[0][0].(int64)
	if !ok {
		t.Fatalf("advisory lock arg must be int64, got %T (%v)", tx.args[0][0], tx.args[0][0])
	}
	if key != advisoryLockKey(taskGraphAdvisoryLockKey) {
		t.Fatalf("advisory lock key = %d, want the graph-wide advisoryLockKey(%q) = %d", key, taskGraphAdvisoryLockKey, advisoryLockKey(taskGraphAdvisoryLockKey))
	}
	// Query order: existence probe, then the recursive cycle walk. The
	// walk is bounded and receives the deduped dependency list.
	if len(tx.qstmts) != 2 ||
		!strings.Contains(tx.qstmts[0], "EXISTS(SELECT 1 FROM tasks") ||
		!strings.Contains(tx.qstmts[1], "RECURSIVE walk") {
		t.Fatalf("unexpected query order: %v", tx.qstmts)
	}
	if len(tx.qargs[1]) != 3 || tx.qargs[1][1] != taskDepWalkMaxVisits {
		t.Fatalf("cycle walk must be bounded by taskDepWalkMaxVisits, got args %v", tx.qargs[1])
	}
	if deps, ok := tx.qargs[1][2].([]string); !ok || len(deps) != 1 || deps[0] != "task-2" {
		t.Fatalf("cycle walk dependency list must be deduped, got %v", tx.qargs[1][2])
	}
	// The replace body follows both checks: delete, then one insert (the
	// duplicate dep is collapsed), then commit.
	if len(tx.stmts) != 3 ||
		!strings.HasPrefix(tx.stmts[1], "DELETE FROM task_dependencies") ||
		!strings.HasPrefix(tx.stmts[2], "INSERT INTO task_dependencies") {
		t.Fatalf("unexpected statement order: %v", tx.stmts)
	}
	if tx.commits != 1 {
		t.Fatalf("commits = %d, want 1", tx.commits)
	}
}

func TestSetDependenciesCheckedTxRejections(t *testing.T) {
	// Unknown task: existence probe fails, no walk, no replace, no commit.
	unkTx := &checkedDepsTx{row: &checkedDepsRow{exists: false}}
	if err := setDependenciesCheckedTx(context.Background(), unkTx, "ghost", []string{"task-2"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown task = %v, want ErrTaskNotFound", err)
	}
	if len(unkTx.stmts) != 1 || unkTx.commits != 0 {
		t.Fatalf("unknown task must abort after the lock, got stmts=%v commits=%d", unkTx.stmts, unkTx.commits)
	}

	// Unknown dependency: existence probe count mismatch → ErrTaskNotFound,
	// no cycle walk, no replace.
	depTx := &checkedDepsTx{row: &checkedDepsRow{exists: true, depsMismatch: true}}
	if err := setDependenciesCheckedTx(context.Background(), depTx, "task-1", []string{"ghost"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown dependency = %v, want ErrTaskNotFound", err)
	}
	if len(depTx.qstmts) != 1 || depTx.commits != 0 {
		t.Fatalf("unknown dependency must abort before the cycle walk, got queries=%v commits=%d", depTx.qstmts, depTx.commits)
	}

	// Self-dependency: rejected as a cycle before the walk; no replace.
	selfTx := &checkedDepsTx{row: &checkedDepsRow{exists: true}}
	if err := setDependenciesCheckedTx(context.Background(), selfTx, "task-1", []string{"task-1"}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("self-dependency = %v, want ErrDependencyCycle", err)
	}
	if len(selfTx.qstmts) != 1 || len(selfTx.stmts) != 1 || selfTx.commits != 0 {
		t.Fatalf("self-dependency must abort before the walk/replace, got queries=%v stmts=%v commits=%d", selfTx.qstmts, selfTx.stmts, selfTx.commits)
	}

	// Cycle hit: the walk reports a reachable dependency → ErrDependencyCycle,
	// no replace, no commit.
	cycTx := &checkedDepsTx{row: &checkedDepsRow{exists: true, cycle: true}}
	if err := setDependenciesCheckedTx(context.Background(), cycTx, "task-1", []string{"task-2"}); !errors.Is(err, ErrDependencyCycle) {
		t.Fatalf("cycle = %v, want ErrDependencyCycle", err)
	}
	if len(cycTx.stmts) != 1 || cycTx.commits != 0 {
		t.Fatalf("a cycle must abort before the replace, got stmts=%v commits=%d", cycTx.stmts, cycTx.commits)
	}

	// Exhausted walk budget fails closed: no replace, no commit.
	heatTx := &checkedDepsTx{row: &checkedDepsRow{exists: true, exhausted: true}}
	if err := setDependenciesCheckedTx(context.Background(), heatTx, "task-1", []string{"task-2"}); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("exhausted walk = %v, want a too-large error", err)
	}
	if len(heatTx.stmts) != 1 || heatTx.commits != 0 {
		t.Fatalf("an exhausted walk must abort before the replace, got stmts=%v commits=%d", heatTx.stmts, heatTx.commits)
	}

	// Advisory-lock failure aborts before any check: no commit.
	lockTx := &lockErrTx{err: errors.New("lock boom")}
	if err := setDependenciesCheckedTx(context.Background(), lockTx, "task-1", []string{"task-2"}); err == nil || !strings.Contains(err.Error(), "advisory lock") {
		t.Fatalf("expected advisory-lock error, got %v", err)
	}
	if lockTx.commits != 0 {
		t.Fatalf("commits = %d, want 0", lockTx.commits)
	}
}

// --- Issue-close lifecycle: reverse lookup + CAS done transition ---

// taskLifecycleDone applies the issue-close transition (the CAS-guarded
// closure of hub.markTaskDoneForIssue, issue #728) to st: queued/solving/
// in_review advance to done; every other status (terminal done, abandoned,
// pre-dispatch) is a no-op.
func taskLifecycleDone(ctx context.Context, st TaskStore, id string) error {
	_, err := st.UpdateTask(ctx, id, func(t *Task) (*Task, error) {
		if t == nil {
			return nil, nil
		}
		switch t.Status {
		case TaskStatusQueued, TaskStatusSolving, TaskStatusInReview:
			t.Status = TaskStatusDone
			return t, nil
		default:
			return nil, nil
		}
	})
	return err
}

// TestTaskLifecycleDoneTransitionCAS is the table-driven CAS semantics
// check (issue #728): the issue-close transition advances dispatched tasks
// to done and is a no-op everywhere else — abandoned is never resurrected
// and a repeat close signal (second apply) changes nothing. Run against
// MemoryTaskStore always and PostgresTaskStore when TEST_DATABASE_URL is
// set (the paths the suite covers).
func TestTaskLifecycleDoneTransitionCAS(t *testing.T) {
	cases := []struct {
		name     string
		from     TaskStatus
		wantDone bool
	}{
		{"queued advances", TaskStatusQueued, true},
		{"solving advances", TaskStatusSolving, true},
		{"in_review advances", TaskStatusInReview, true},
		{"done is terminal", TaskStatusDone, false},
		{"abandoned is never resurrected", TaskStatusAbandoned, false},
		{"draft is untouched", TaskStatusDraft, false},
		{"submitted is untouched", TaskStatusSubmitted, false},
	}
	backends := []struct {
		name  string
		store func(t *testing.T) TaskStore
	}{
		{"memory", func(t *testing.T) TaskStore {
			s := NewMemoryTaskStore()
			t.Cleanup(func() { _ = s.Close() })
			return s
		}},
		{"postgres", func(t *testing.T) TaskStore {
			s := taskTestStore(t) // skips without TEST_DATABASE_URL
			return s
		}},
	}
	for _, be := range backends {
		for _, tc := range cases {
			t.Run(be.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				st := be.store(t)
				task := itestTask("lifecycle cas " + string(tc.from))
				task.Status = tc.from
				task.ExternalRef = &TaskExternalRef{Provider: "github", Number: 4242, URL: "https://github.com/org/repo/issues/4242"}
				if err := st.CreateTask(ctx, task); err != nil {
					t.Fatal(err)
				}
				if err := taskLifecycleDone(ctx, st, task.ID); err != nil {
					t.Fatal(err)
				}
				got, err := st.GetTask(ctx, task.ID)
				if err != nil {
					t.Fatal(err)
				}
				want := tc.from
				if tc.wantDone {
					want = TaskStatusDone
				}
				if got.Status != want {
					t.Fatalf("status after close transition = %q, want %q", got.Status, want)
				}
				// Repeat close signal: a no-op in both directions (done
				// stays done; a rejected status stays rejected).
				if err := taskLifecycleDone(ctx, st, task.ID); err != nil {
					t.Fatalf("repeat transition: %v", err)
				}
				again, err := st.GetTask(ctx, task.ID)
				if err != nil {
					t.Fatal(err)
				}
				if again.Status != want {
					t.Fatalf("status after repeat transition = %q, want %q", again.Status, want)
				}
			})
		}
	}
}

// TestTaskLookupByIssueRef covers the reverse lookup on MemoryTaskStore:
// exact (repo, provider, number) match wins; every mismatch (repo,
// provider, number, unsubmitted draft) is ErrTaskNotFound; a live task is
// preferred over a terminal one when an issue was resubmitted; the
// earliest-created task wins a same-class duplicate.
func TestTaskLookupByIssueRef(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryTaskStore()
	t.Cleanup(func() { _ = s.Close() })

	seed := func(id string, ref *TaskExternalRef, repo string, createdAt time.Time, status TaskStatus) {
		t.Helper()
		task := &Task{
			ID: id, Repo: repo, Title: "t " + id, Status: status,
			PlannerSessionID: "sess-" + id, ExternalRef: ref, CreatedAt: createdAt,
		}
		if err := s.CreateTask(ctx, task); err != nil {
			t.Fatal(err)
		}
	}
	ghRef := &TaskExternalRef{Provider: "github", Number: 7, URL: "https://github.com/o/r/issues/7"}
	seed("owner", ghRef, "o/r", time.Unix(1700000000, 0).UTC(), TaskStatusSolving)

	got, err := s.LookupByIssueRef(ctx, "o/r", "github", 7)
	if err != nil || got.ID != "owner" {
		t.Fatalf("exact match = (%+v, %v), want the owner task", got, err)
	}

	misses := []struct {
		name     string
		repo     string
		provider string
		number   int
	}{
		{"unknown number", "o/r", "github", 8},
		{"unknown provider", "o/r", "jira", 7},
		{"unknown repo", "other/r", "github", 7},
	}
	for _, m := range misses {
		if _, err := s.LookupByIssueRef(ctx, m.repo, m.provider, m.number); !errors.Is(err, ErrTaskNotFound) {
			t.Errorf("%s = %v, want ErrTaskNotFound", m.name, err)
		}
	}

	// Unsubmitted draft (nil ExternalRef) never matches.
	seed("draft", nil, "o/r", time.Unix(1700000100, 0).UTC(), TaskStatusSolving)
	if _, err := s.LookupByIssueRef(ctx, "o/r", "github", 7); err != nil {
		// The draft must not shadow the owner; the owner still matches.
		t.Fatalf("unsubmitted draft broke the lookup: %v", err)
	}

	// Pathological duplicate (same class, both live): the earliest-created
	// task wins.
	seed("dup", ghRef, "o/r", time.Unix(1700000200, 0).UTC(), TaskStatusSolving)
	got, err = s.LookupByIssueRef(ctx, "o/r", "github", 7)
	if err != nil || got.ID != "owner" {
		t.Fatalf("duplicate match = (%+v, %v), want the earliest-created task", got, err)
	}

	// Resubmitted issue: a terminal task for the issue (done or abandoned)
	// does not shadow a live one — the live task wins even when it is
	// younger (review feedback on #739).
	for _, terminal := range []TaskStatus{TaskStatusDone, TaskStatusAbandoned} {
		seed("dead-"+string(terminal), ghRef, "o/r", time.Unix(1699999900, 0).UTC(), terminal)
		got, err = s.LookupByIssueRef(ctx, "o/r", "github", 7)
		if err != nil || got.ID != "owner" {
			t.Fatalf("after seeding a %q match = (%+v, %v), want the live task to win", terminal, got, err)
		}
	}

	// Only-terminal matches still resolve, earliest-created first (the
	// issue-close path shares this lookup).
	for _, stale := range []string{"owner", "dup", "dead-done", "dead-abandoned"} {
		if _, err := s.UpdateTask(ctx, stale, func(cur *Task) (*Task, error) {
			cur.Status = TaskStatusDone
			return cur, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	got, err = s.LookupByIssueRef(ctx, "o/r", "github", 7)
	if err != nil || got.ID != "dead-abandoned" {
		t.Fatalf("all-terminal match = (%+v, %v), want the earliest-created terminal task", got, err)
	}
}

// TestTaskLookupByIssueRefPostgres runs the same lookup against
// PostgresTaskStore (gated on TEST_DATABASE_URL; skipped by just check).
func TestTaskLookupByIssueRefPostgres(t *testing.T) {
	s := taskTestStore(t)
	ctx := context.Background()

	task := itestTask("issue lookup owner")
	task.ExternalRef = &TaskExternalRef{Provider: "github", Number: 4243, URL: "https://github.com/org/repo/issues/4243"}
	if err := s.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	got, err := s.LookupByIssueRef(ctx, "org/repo", "github", 4243)
	if err != nil || got.ID != task.ID {
		t.Fatalf("exact match = (%+v, %v), want the owner task", got, err)
	}
	if _, err := s.LookupByIssueRef(ctx, "org/repo", "github", 4244); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown number = %v, want ErrTaskNotFound", err)
	}
	if _, err := s.LookupByIssueRef(ctx, "org/repo", "jira", 4243); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown provider = %v, want ErrTaskNotFound", err)
	}
	if _, err := s.LookupByIssueRef(ctx, "other/repo", "github", 4243); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("unknown repo = %v, want ErrTaskNotFound", err)
	}

	// Resubmitted issue (review feedback on #739): an abandoned task of the
	// issue does not shadow a live one — the ORDER BY prefers the live task
	// even though the abandoned one is older.
	abandoned := itestTask("issue lookup abandoned")
	abandoned.Status = TaskStatusAbandoned
	abandoned.CreatedAt = time.Now().Add(-time.Hour).UTC()
	abandoned.ExternalRef = &TaskExternalRef{Provider: "github", Number: 4245, URL: "https://github.com/org/repo/issues/4245"}
	if err := s.CreateTask(ctx, abandoned); err != nil {
		t.Fatal(err)
	}
	live := itestTask("issue lookup live")
	live.ExternalRef = &TaskExternalRef{Provider: "github", Number: 4245, URL: "https://github.com/org/repo/issues/4245"}
	if err := s.CreateTask(ctx, live); err != nil {
		t.Fatal(err)
	}
	// The abandoned task was created first; the live task must still win.
	if got, err := s.LookupByIssueRef(ctx, "org/repo", "github", 4245); err != nil || got.ID != live.ID {
		t.Fatalf("resubmitted issue match = (%+v, %v), want the live task to win", got, err)
	}
}

func TestCreateTaskIfAbsent(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryTaskStore()
	t.Cleanup(func() { _ = store.Close() })

	// Fresh id: creates the row and reports true; empty timestamps are
	// stamped like CreateTask.
	t1 := &Task{ID: "t1", Repo: "o/r", Title: "one", Status: TaskStatusDone}
	created, err := store.CreateTaskIfAbsent(ctx, t1)
	if err != nil {
		t.Fatal(err)
	}
	if !created {
		t.Fatal("CreateTaskIfAbsent on a fresh id reported not created")
	}
	if t1.CreatedAt.IsZero() || t1.UpdatedAt.IsZero() {
		t.Error("CreateTaskIfAbsent did not stamp timestamps")
	}

	// Existing id: DO NOTHING — the stored row is never overwritten, even
	// when the incoming task carries different field values (the property
	// the legacy task backfill's re-runnable inserts rely on).
	t1again := &Task{ID: "t1", Repo: "o/other", Title: "edited", Status: TaskStatusInReview}
	created, err = store.CreateTaskIfAbsent(ctx, t1again)
	if err != nil {
		t.Fatal(err)
	}
	if created {
		t.Error("CreateTaskIfAbsent on an existing id reported created")
	}
	got, err := store.GetTask(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Title != "one" || got.Repo != "o/r" || got.Status != TaskStatusDone {
		t.Errorf("existing row was overwritten: %+v", got)
	}

	// Empty id: a fresh UUIDv7 is assigned (not the DO-NOTHING path).
	t2 := &Task{Repo: "o/r", Title: "two", Status: TaskStatusDone}
	if created, err = store.CreateTaskIfAbsent(ctx, t2); err != nil || !created {
		t.Fatalf("CreateTaskIfAbsent with empty id: created=%v err=%v", created, err)
	}
	if t2.ID == "" {
		t.Error("CreateTaskIfAbsent did not assign an id")
	}

	// Nil task is an error, not a panic.
	if _, err := store.CreateTaskIfAbsent(ctx, nil); err == nil {
		t.Error("expected an error for a nil task")
	}
}
