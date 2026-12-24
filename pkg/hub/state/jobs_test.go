// jobs_test.go exercises the JobStore implementations (issue #793,
// Phase 1.1). The parity suite runs the same behavioral assertions
// against MemoryJobStore always and PostgresJobStore when TEST_DATABASE_URL
// is set, mirroring how tasks_test.go exercises TaskStore. Postgres
// integration is skipped by `just check` (CI does not set
// TEST_DATABASE_URL); run it locally via
// `TEST_DATABASE_URL=postgres://... go test ./pkg/hub/state/`.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

// --- Job JSON serialization ---

func TestJobJSONRoundTrip(t *testing.T) {
	// All Job fields must use snake_case json tags matching the DB column
	// names, including the nested external_ref fields (run_id, head_sha...).
	started := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ended := started.Add(time.Hour)
	job := &Job{
		ID:         "j1",
		Repo:       "org/repo",
		TaskID:     "t1",
		SessionID:  "s1",
		Kind:       JobKindSolve,
		Status:     JobStatusSucceeded,
		Conclusion: "success",
		Summary:    "all green",
		Error:      "boom: step failed",
		ExternalRef: &JobExternalRef{
			Provider: "github_actions", RunID: "42", Attempt: 2,
			Workflow: "ci.yml", URL: "https://example.invalid/run/42",
			HeadSHA: "abc123", TreeSHA: "tree456", Ref: "v1.2.3",
		},
		CreatedAt: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC),
		StartedAt: &started,
		EndedAt:   &ended,
		UpdatedAt: time.Date(2026, 1, 2, 4, 0, 0, 0, time.UTC),
	}
	blob, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"task_id":"t1"`,
		`"session_id":"s1"`,
		`"conclusion":"success"`,
		`"summary":"all green"`,
		`"error":"boom: step failed"`,
		`"external_ref"`,
		`"run_id":"42"`,
		`"head_sha":"abc123"`,
		`"tree_sha":"tree456"`,
		`"ref":"v1.2.3"`,
		`"started_at"`,
		`"ended_at"`,
		`"created_at"`,
		`"updated_at"`,
	} {
		if !strings.Contains(string(blob), want) {
			t.Errorf("marshaled Job missing %q: %s", want, blob)
		}
	}
	var got Job
	if err := json.Unmarshal(blob, &got); err != nil {
		t.Fatal(err)
	}
	if got.ExternalRef == nil || *got.ExternalRef != *job.ExternalRef {
		t.Fatalf("round-trip ExternalRef = %+v, want %+v", got.ExternalRef, job.ExternalRef)
	}
	// Nil external ref and unset timestamps are omitted.
	job.ExternalRef, job.StartedAt, job.EndedAt = nil, nil, nil
	blob, err = json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(blob), "external_ref") || strings.Contains(string(blob), "started_at") {
		t.Errorf("nil ref/timestamps should be omitted: %s", blob)
	}
}

// --- Migration 013 integrity (zero-infra: embedded FS) ---

func TestJobMigrationIntegrity(t *testing.T) {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) != 18 {
		t.Fatalf("embedded migration count = %d, want 18", len(migrations))
	}
	m := migrations[12]
	if m.version != 13 || m.name != "013_jobs.sql" {
		t.Fatalf("thirteenth migration = %d/%q, want 13/013_jobs.sql", m.version, m.name)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS jobs",
		"provider     TEXT NOT NULL DEFAULT ''",
		"external_id  TEXT NOT NULL DEFAULT ''",
		"attempt      INT  NOT NULL DEFAULT 1",
		"external_ref JSONB",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_external_ref",
		"ON jobs (provider, repo, external_id, attempt)",
		"WHERE provider <> '' AND external_id <> ''",
		"CREATE INDEX IF NOT EXISTS idx_jobs_task_created",
		"CREATE INDEX IF NOT EXISTS idx_jobs_repo_created",
		"CREATE INDEX IF NOT EXISTS idx_jobs_session",
	} {
		if !strings.Contains(m.sql, want) {
			t.Errorf("013_jobs.sql missing %q", want)
		}
	}
	// 014 (issue #825): the additive jobs.error column splits the failure
	// reason out of summary; the ALTER must stay idempotent and non-null.
	m14 := migrations[13]
	if m14.version != 14 || m14.name != "014_jobs_error.sql" {
		t.Fatalf("fourteenth migration = %d/%q, want 14/014_jobs_error.sql", m14.version, m14.name)
	}
	for _, want := range []string{
		"ALTER TABLE jobs ADD COLUMN IF NOT EXISTS error TEXT NOT NULL DEFAULT '';",
	} {
		if !strings.Contains(m14.sql, want) {
			t.Errorf("014_jobs_error.sql missing %q", want)
		}
	}
}

// --- Job status guard (pure function; both stores share it) ---

func TestCheckJobStatusTransition(t *testing.T) {
	cases := []struct {
		from, to JobStatus
		ok       bool
	}{
		{JobStatusQueued, JobStatusRunning, true},
		{JobStatusQueued, JobStatusSucceeded, true}, // skip running: still forward
		{JobStatusRunning, JobStatusFailed, true},
		{JobStatusRunning, JobStatusCancelled, true},
		{JobStatusQueued, JobStatusQueued, true}, // idempotent redelivery
		{JobStatusSucceeded, JobStatusSucceeded, true},
		{JobStatusRunning, JobStatusQueued, false}, // regression
		{JobStatusSucceeded, JobStatusRunning, false},
		{JobStatusSucceeded, JobStatusFailed, false}, // terminal is terminal
		{JobStatusFailed, JobStatusCancelled, false}, // terminal is terminal
		{JobStatusCancelled, JobStatusQueued, false}, // regression
		{JobStatus("bogus"), JobStatusRunning, false},
		{JobStatusQueued, JobStatus("bogus"), false},
	}
	for _, tc := range cases {
		err := checkJobStatusTransition(tc.from, tc.to)
		if tc.ok && err != nil {
			t.Errorf("%s → %s: unexpected error %v", tc.from, tc.to, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("%s → %s: expected error, got nil", tc.from, tc.to)
		}
	}
}

// --- Parity suite: MemoryJobStore always, PostgresJobStore when
// TEST_DATABASE_URL is set (skipped by just check). ---

// jobTestStore opens the Postgres job store against TEST_DATABASE_URL,
// skipping the test when the variable is unset (mirroring taskTestStore).
func jobTestStore(t *testing.T) JobStore {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres job store integration test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		// Clean up this run's rows (the interface has no Delete).
		if _, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE repo LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		s.Close()
	})
	return NewPostgresJobStore(s)
}

// jobStoreBackends lists the stores the parity suite runs against; each
// open func builds a fresh store (and skips inside its own subtest when
// its backend is unavailable).
func jobStoreBackends() []struct {
	name string
	open func(t *testing.T) JobStore
} {
	return []struct {
		name string
		open func(t *testing.T) JobStore
	}{
		{"memory", func(t *testing.T) JobStore {
			s := NewMemoryJobStore()
			t.Cleanup(func() { _ = s.Close() })
			return s
		}},
		{"postgres", func(t *testing.T) JobStore {
			return jobTestStore(t)
		}},
	}
}

// runJobStoreParity runs fn against every backend as its own subtest.
func runJobStoreParity(t *testing.T, fn func(t *testing.T, st JobStore)) {
	t.Helper()
	for _, be := range jobStoreBackends() {
		t.Run(be.name, func(t *testing.T) {
			fn(t, be.open(t))
		})
	}
}

// itestJob builds a fresh job row for the itest repo (cleaned up by
// jobTestStore's DELETE).
func itestJob(kind JobKind, status JobStatus) *Job {
	return &Job{
		Repo:      "itest/jobs",
		TaskID:    "itest-task-" + uuid.NewString(),
		Kind:      kind,
		Status:    status,
		CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func TestJobStoreCreateGetParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()

		job := itestJob(JobKindSolve, JobStatusQueued)
		job.Error = "runner exited 137"
		job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
		created, err := st.CreateJob(ctx, job)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := uuid.Parse(created.ID); err != nil {
			t.Fatalf("assigned id %q is not a UUIDv7: %v", created.ID, err)
		}
		if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
			t.Fatalf("timestamps not stamped: %+v", created)
		}

		if _, err := st.GetJob(ctx, uuid.NewString()); !errors.Is(err, ErrJobNotFound) {
			t.Fatalf("GetJob(missing) = %v, want ErrJobNotFound", err)
		}
		got, err := st.GetJob(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Repo != job.Repo || got.Kind != job.Kind || got.Status != job.Status ||
			got.TaskID != job.TaskID || got.Error != job.Error || !got.CreatedAt.Equal(job.CreatedAt) {
			t.Fatalf("round trip mismatch: %+v", got)
		}
		if got.ExternalRef == nil || got.ExternalRef.RunID != job.ExternalRef.RunID || got.ExternalRef.Attempt != 1 {
			t.Fatalf("external_ref round trip = %+v", got.ExternalRef)
		}

		// Handing out a copy: mutating the returned job must not touch the store.
		got.ExternalRef.Provider = "tampered"
		again, err := st.GetJob(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if again.ExternalRef.Provider != "github_actions" {
			t.Fatalf("store aliased a handed-out copy: %+v", again.ExternalRef)
		}

		// Duplicate id is rejected.
		dup := itestJob(JobKindCI, JobStatusQueued)
		dup.ID = created.ID
		if _, err := st.CreateJob(ctx, dup); err == nil {
			t.Fatal("duplicate id must fail")
		}

		// Duplicate natural key is ErrJobConflict.
		conflict := itestJob(JobKindCI, JobStatusQueued)
		conflict.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: job.ExternalRef.RunID, Attempt: 1}
		if _, err := st.CreateJob(ctx, conflict); !errors.Is(err, ErrJobConflict) {
			t.Fatalf("duplicate external ref = %v, want ErrJobConflict", err)
		}

		// Unknown status is rejected at create.
		bad := itestJob(JobKindCI, JobStatus("bogus"))
		if _, err := st.CreateJob(ctx, bad); err == nil {
			t.Fatal("unknown status must fail at create")
		}

		// Attempt is clamped to >= 1 on create.
		clamped := itestJob(JobKindCI, JobStatusQueued)
		clamped.ExternalRef = &JobExternalRef{Provider: "tekton", RunID: uuid.NewString(), Attempt: 0}
		created, err = st.CreateJob(ctx, clamped)
		if err != nil {
			t.Fatal(err)
		}
		if created.ExternalRef.Attempt != 1 {
			t.Fatalf("attempt not clamped: %+v", created.ExternalRef)
		}
	})
}

func TestJobStoreUpsertByExternalRefParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		runID := uuid.NewString()

		// Absent key: merge runs on the create path with a nil existing and
		// the job it returns is inserted.
		job := itestJob(JobKindSolve, JobStatusQueued)
		job.Error = "webhook delivery failure"
		job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: 1, Ref: "v1.2.3"}
		first, err := st.UpsertByExternalRef(ctx, job, func(existing, incoming *Job) (*Job, error) {
			if existing != nil {
				t.Fatalf("create-path merge must see nil existing, got %+v", existing)
			}
			return incoming, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if first.Error != job.Error {
			t.Fatalf("upsert insert dropped error: %q, want %q", first.Error, job.Error)
		}
		// Issue #926: the dispatch/trigger ref survives the store round-trip.
		if first.ExternalRef == nil || first.ExternalRef.Ref != "v1.2.3" {
			t.Fatalf("upsert round-trip dropped ref: %+v", first.ExternalRef)
		}
		if _, err := uuid.Parse(first.ID); err != nil {
			t.Fatalf("assigned id %q is not a UUID: %v", first.ID, err)
		}

		// Idempotent re-delivery of the same key: merge runs, one row.
		var sawExisting, sawIncoming bool
		second, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:        job.Repo,
			Kind:        JobKindSolve,
			Status:      JobStatusRunning,
			ExternalRef: &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: 1},
		}, func(existing, incoming *Job) (*Job, error) {
			sawExisting, sawIncoming = existing.ID == first.ID, incoming.Status == JobStatusRunning
			merged := copyJob(*existing)
			merged.Status = JobStatusRunning
			merged.StartedAt = incoming.StartedAt
			return &merged, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !sawExisting || !sawIncoming {
			t.Fatalf("merge args wrong: sawExisting=%v sawIncoming=%v", sawExisting, sawIncoming)
		}
		if second.ID != first.ID || second.Status != JobStatusRunning ||
			!second.CreatedAt.Equal(first.CreatedAt) {
			t.Fatalf("upsert merge result wrong: %+v (first %+v)", second, first)
		}
		list, err := st.ListJobsByRepo(ctx, job.Repo, 100)
		if err != nil {
			t.Fatal(err)
		}
		if n := countJobsWithRef(list, runID); n != 1 {
			t.Fatalf("idempotent upsert left %d rows for run %s, want 1", n, runID)
		}

		// Distinct attempts are distinct rows (immutable row per attempt).
		third, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:        job.Repo,
			Kind:        JobKindSolve,
			Status:      JobStatusQueued,
			ExternalRef: &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: 2},
		}, func(existing, incoming *Job) (*Job, error) {
			if existing != nil {
				t.Fatalf("attempt 2 is a new row; create-path merge must see nil existing, got %+v", existing)
			}
			return incoming, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if third.ID == first.ID {
			t.Fatal("attempt 2 must be a distinct row")
		}

		// Merge status regression is rejected (ErrJobStatusRegression).
		if _, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:        job.Repo,
			Status:      JobStatusQueued,
			ExternalRef: &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: 1},
		}, func(existing, _ *Job) (*Job, error) {
			merged := copyJob(*existing)
			merged.Status = JobStatusQueued // running → queued: regression
			return &merged, nil
		}); !errors.Is(err, ErrJobStatusRegression) {
			t.Fatalf("merge regression = %v, want ErrJobStatusRegression", err)
		}

		// Missing external ref is an error.
		if _, err := st.UpsertByExternalRef(ctx, itestJob(JobKindCI, JobStatusQueued),
			func(existing, _ *Job) (*Job, error) { return existing, nil }); err == nil {
			t.Fatal("upsert without external_ref must fail")
		}

		// Merge error propagates without persisting.
		boom := errors.New("boom")
		if _, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:        job.Repo,
			Status:      JobStatusQueued,
			ExternalRef: &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: 1},
		}, func(existing, _ *Job) (*Job, error) { return nil, boom }); !errors.Is(err, boom) {
			t.Fatalf("merge error = %v, want boom", err)
		}

		// A caller-supplied id colliding with an existing row (different
		// natural key) is rejected on the insert path in both stores — and
		// must not be ErrJobConflict (that error is reserved for the natural
		// key; a duplicate id is a raw primary-key-style error).
		victim := itestJob(JobKindCI, JobStatusQueued)
		createdVictim, err := st.CreateJob(ctx, victim)
		if err != nil {
			t.Fatal(err)
		}
		collide := itestJob(JobKindSolve, JobStatusQueued)
		collide.ID = createdVictim.ID
		collide.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
		if _, err := st.UpsertByExternalRef(ctx, collide, func(existing, incoming *Job) (*Job, error) {
			return incoming, nil // create path: the store rejects the colliding id
		}); err == nil || errors.Is(err, ErrJobConflict) {
			t.Fatalf("colliding upsert id = %v, want a raw (non-ErrJobConflict) error", err)
		}
		// The unrelated job under the colliding id is untouched.
		untouched, err := st.GetJob(ctx, createdVictim.ID)
		if err != nil {
			t.Fatal(err)
		}
		if untouched.Kind != JobKindCI || untouched.ExternalRef != nil {
			t.Fatalf("colliding upsert overwrote the existing job: %+v", untouched)
		}
	})
}

// TestJobStoreUpsertCreateVeto covers the create-path merge contract
// (issue #822 review): a merge returning ErrJobCreateVetoed on the
// create path (nil existing) drops the delivery — the error propagates
// and no row is written — while any other create-path result inserts the
// job merge returns, with the incoming id adopted when empty.
func TestJobStoreUpsertCreateVeto(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		repo := "itest/veto"

		// Vetoed create: error propagates, nothing persisted.
		vetoed := itestJob(JobKindCI, JobStatusCancelled)
		vetoed.Repo = repo
		vetoed.Conclusion = "skipped"
		vetoed.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
		_, err := st.UpsertByExternalRef(ctx, vetoed, func(existing, incoming *Job) (*Job, error) {
			if existing != nil {
				t.Fatalf("create-path merge must see nil existing, got %+v", existing)
			}
			return nil, ErrJobCreateVetoed
		})
		if !errors.Is(err, ErrJobCreateVetoed) {
			t.Fatalf("vetoed create = %v, want ErrJobCreateVetoed", err)
		}
		if list, err := st.ListJobsByRepo(ctx, repo, 100); err != nil || len(list) != 0 {
			t.Fatalf("vetoed create left %d jobs (err %v), want 0", len(list), err)
		}

		// Non-vetoed create: the job merge returns is inserted (id/timestamps
		// stamped when the merge result carries no id).
		created := itestJob(JobKindCI, JobStatusQueued)
		created.Repo = repo
		created.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: "veto-run", Attempt: 1}
		row, err := st.UpsertByExternalRef(ctx, created, func(existing, incoming *Job) (*Job, error) {
			if existing != nil {
				t.Fatalf("create-path merge must see nil existing, got %+v", existing)
			}
			incoming.Status = JobStatusRunning // the merge result is what persists
			return incoming, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if row.Status != JobStatusRunning {
			t.Fatalf("created row status = %q, want running (the merge result)", row.Status)
		}
		if _, err := uuid.Parse(row.ID); err != nil {
			t.Fatalf("assigned id %q is not a UUID: %v", row.ID, err)
		}

		// A merge error on the merge path (existing row present) propagates
		// unchanged and leaves the stored row untouched — the veto sentinel
		// is only *produced* by callers on the create path, but any error is
		// equally propagated on both paths.
		mergeErr := errors.New("merge boom")
		if _, err := st.UpsertByExternalRef(ctx, created, func(existing, _ *Job) (*Job, error) {
			return nil, mergeErr
		}); !errors.Is(err, mergeErr) {
			t.Fatalf("merge-path error = %v, want merge boom", err)
		}
		stored, err := st.LookupByExternalRef(ctx, "github_actions", repo, "veto-run", 1)
		if err != nil || stored.Status != JobStatusRunning {
			t.Fatalf("row after merge-path veto = %+v (err %v), want untouched running", stored, err)
		}
	})
}

// TestMapJobUniqueViolation checks the 23505 mapping: only the natural-key
// partial unique index maps to ErrJobConflict; a jobs_pkey (duplicate id)
// violation and non-unique violations stay raw, per the JobStore contract.
func TestMapJobUniqueViolation(t *testing.T) {
	wrapped := func(constraint string) error {
		return fmt.Errorf("insert: %w", &pgconn.PgError{Code: "23505", ConstraintName: constraint})
	}
	if err := mapJobUniqueViolation(wrapped("idx_jobs_external_ref")); !errors.Is(err, ErrJobConflict) {
		t.Errorf("natural-key violation = %v, want ErrJobConflict", err)
	}
	err := wrapped("jobs_pkey")
	if got := mapJobUniqueViolation(err); errors.Is(got, ErrJobConflict) || !errors.Is(got, err) {
		t.Errorf("primary-key violation = %v, want the raw error", got)
	}
	other := errors.New("boom")
	if got := mapJobUniqueViolation(other); !errors.Is(got, other) {
		t.Errorf("non-unique error = %v, want it unchanged", got)
	}
	if err := mapJobUniqueViolation(nil); err != nil {
		t.Errorf("mapJobUniqueViolation(nil) = %v, want nil", err)
	}
}

// TestJobUpsertHoldsRowLockDuringMerge is a Postgres-only regression test
// for the upsert's SELECT ... FOR UPDATE: while the upsert transaction is
// parked inside its merge callback it must hold the row lock, so a
// concurrent UpdateJob blocks until the upsert commits (a stale-snapshot
// upsert merge can then never overwrite a committed terminal status).
// Skipped unless TEST_DATABASE_URL is set.
func TestJobUpsertHoldsRowLockDuringMerge(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL unset; skipping Postgres job row-lock regression test")
	}
	ctx := context.Background()
	s, err := NewPostgresStateStore(ctx, url)
	if err != nil {
		t.Fatalf("connect TEST_DATABASE_URL: %v", err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE repo LIKE 'itest-%'`); err != nil {
			t.Errorf("cleanup: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	st := NewPostgresJobStore(s)

	job := itestJob(JobKindCI, JobStatusRunning)
	job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
	created, err := st.CreateJob(ctx, job)
	if err != nil {
		t.Fatal(err)
	}

	// The upsert parks inside merge while holding the row lock.
	mergedStarted := make(chan struct{})
	release := make(chan struct{})
	upsertErrs := make(chan error, 1)
	go func() {
		_, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:        job.Repo,
			Status:      JobStatusRunning,
			ExternalRef: &JobExternalRef{Provider: "github_actions", RunID: job.ExternalRef.RunID, Attempt: 1},
		}, func(existing, _ *Job) (*Job, error) {
			close(mergedStarted)
			<-release
			return existing, nil // no-op merge; keeps the stored status
		})
		upsertErrs <- err
	}()
	<-mergedStarted

	// A concurrent UpdateJob must block on the row lock while the upsert
	// transaction is open.
	updateDone := make(chan error, 1)
	go func() {
		_, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.Status = JobStatusSucceeded
			return cur, nil
		})
		updateDone <- err
	}()
	select {
	case err := <-updateDone:
		t.Fatalf("UpdateJob completed while the upsert held the row lock (no FOR UPDATE?): %v", err)
	case <-time.After(250 * time.Millisecond):
	}

	// Release the upsert; UpdateJob must then complete and win the row.
	close(release)
	if err := <-upsertErrs; err != nil {
		t.Fatalf("upsert: %v", err)
	}
	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("UpdateJob after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("UpdateJob did not complete after the upsert released the row lock")
	}
	got, err := st.GetJob(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != JobStatusSucceeded {
		t.Fatalf("final status = %q, want succeeded (upsert clobbered a committed terminal status)", got.Status)
	}
}

func TestJobStoreLookupByExternalRefParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		runID := uuid.NewString()
		seed := func(attempt int, status JobStatus) *Job {
			t.Helper()
			job := itestJob(JobKindCI, status)
			job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: runID, Attempt: attempt}
			created, err := st.CreateJob(ctx, job)
			if err != nil {
				t.Fatal(err)
			}
			return created
		}
		a1 := seed(1, JobStatusFailed)
		a2 := seed(2, JobStatusRunning)

		// Exact attempt match.
		got, err := st.LookupByExternalRef(ctx, "github_actions", "itest/jobs", runID, 1)
		if err != nil || got.ID != a1.ID {
			t.Fatalf("exact attempt lookup = (%+v, %v), want attempt 1 job", got, err)
		}
		// attempt <= 0 falls back to the latest attempt.
		got, err = st.LookupByExternalRef(ctx, "github_actions", "itest/jobs", runID, 0)
		if err != nil || got.ID != a2.ID {
			t.Fatalf("latest-attempt lookup = (%+v, %v), want attempt 2 job", got, err)
		}
		got, err = st.LookupByExternalRef(ctx, "github_actions", "itest/jobs", runID, -3)
		if err != nil || got.ID != a2.ID {
			t.Fatalf("negative-attempt lookup = (%+v, %v), want latest job", got, err)
		}
		// Mismatches are ErrJobNotFound.
		for _, miss := range []struct {
			provider, repo, runID string
			attempt               int
		}{
			{"tekton", "itest/jobs", runID, 1},
			{"github_actions", "other/repo", runID, 1},
			{"github_actions", "itest/jobs", "no-such-run", 1},
			{"github_actions", "itest/jobs", runID, 3},
		} {
			if _, err := st.LookupByExternalRef(ctx, miss.provider, miss.repo, miss.runID, miss.attempt); !errors.Is(err, ErrJobNotFound) {
				t.Fatalf("LookupByExternalRef(%+v) = %v, want ErrJobNotFound", miss, err)
			}
		}
	})
}

func TestJobStoreUpdateJobParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		job := itestJob(JobKindReview, JobStatusQueued)
		job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
		created, err := st.CreateJob(ctx, job)
		if err != nil {
			t.Fatal(err)
		}

		// Absent job: ErrJobNotFound, fn never called.
		if _, err := st.UpdateJob(ctx, uuid.NewString(), func(*Job) (*Job, error) {
			t.Fatal("fn must not run for an absent job")
			return nil, nil
		}); !errors.Is(err, ErrJobNotFound) {
			t.Fatalf("UpdateJob(missing) = %v, want ErrJobNotFound", err)
		}

		// Transition queued → running with timestamps.
		started := time.Now().UTC().Truncate(time.Millisecond)
		out, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.Status = JobStatusRunning
			cur.StartedAt = &started
			return cur, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != JobStatusRunning || out.StartedAt == nil ||
			!out.CreatedAt.Equal(created.CreatedAt) {
			t.Fatalf("update result wrong: %+v", out)
		}

		// Monotonic guard: running → queued is rejected.
		if _, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.Status = JobStatusQueued
			return cur, nil
		}); !errors.Is(err, ErrJobStatusRegression) {
			t.Fatalf("regressing update = %v, want ErrJobStatusRegression", err)
		}
		// ... and nothing was persisted.
		got, err := st.GetJob(ctx, created.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != JobStatusRunning {
			t.Fatalf("rejected update persisted: %+v", got)
		}

		// Terminal → different terminal is rejected; identical status is an
		// allowed idempotent write.
		finish := func(status JobStatus) {
			if _, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
				cur.Status = status
				return cur, nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		finish(JobStatusSucceeded)
		if _, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.Status = JobStatusFailed
			return cur, nil
		}); !errors.Is(err, ErrJobStatusRegression) {
			t.Fatalf("succeeded → failed = %v, want ErrJobStatusRegression", err)
		}
		// Idempotent same-status write with a new conclusion and error.
		out, err = st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.Conclusion = "flaky"
			cur.Error = "retry exhausted"
			return cur, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != JobStatusSucceeded || out.Conclusion != "flaky" || out.Error != "retry exhausted" {
			t.Fatalf("idempotent update wrong: %+v", out)
		}

		// fn error aborts with no write; (nil, nil) is a no-op.
		boom := errors.New("boom")
		if _, err := st.UpdateJob(ctx, created.ID, func(*Job) (*Job, error) { return nil, boom }); !errors.Is(err, boom) {
			t.Fatalf("fn error = %v, want boom", err)
		}
		drop, err := st.UpdateJob(ctx, created.ID, func(*Job) (*Job, error) { return nil, nil })
		if drop != nil || err != nil {
			t.Fatalf("drop update = (%v, %v)", drop, err)
		}

		// fn returning a mismatched id is an error.
		if _, err := st.UpdateJob(ctx, created.ID, func(cur *Job) (*Job, error) {
			cur.ID = uuid.NewString()
			return cur, nil
		}); err == nil {
			t.Fatal("mismatched id must fail")
		}
	})
}

func TestJobStoreListParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		taskID := "itest-task-" + uuid.NewString()
		// ListJobsByTask ordering: created_at ASC regardless of insert order.
		newest := itestJob(JobKindCI, JobStatusQueued)
		newest.TaskID, newest.CreatedAt = taskID, time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
		middle := itestJob(JobKindCI, JobStatusQueued)
		middle.TaskID, middle.CreatedAt = taskID, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		oldest := itestJob(JobKindCI, JobStatusQueued)
		oldest.TaskID, oldest.CreatedAt = taskID, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		other := itestJob(JobKindCI, JobStatusQueued)
		other.CreatedAt = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		for _, j := range []*Job{newest, other, oldest, middle} {
			if _, err := st.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
		}
		list, err := st.ListJobsByTask(ctx, taskID)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 3 || list[0].ID != oldest.ID || list[1].ID != middle.ID || list[2].ID != newest.ID {
			t.Fatalf("ListJobsByTask order = %v, want oldest/middle/newest", jobIDs(list))
		}
		if empty, err := st.ListJobsByTask(ctx, "itest-no-such-task"); err != nil || len(empty) != 0 {
			t.Fatalf("ListJobsByTask(unknown) = (%v, %v)", empty, err)
		}

		// ListJobsByRepo ordering: created_at DESC, bounded limit.
		repo := "itest/jobs-" + uuid.NewString()
		a := itestJob(JobKindCI, JobStatusQueued)
		b := itestJob(JobKindCI, JobStatusQueued)
		c := itestJob(JobKindCI, JobStatusQueued)
		a.Repo, b.Repo, c.Repo = repo, repo, repo
		a.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		b.CreatedAt = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
		c.CreatedAt = time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
		for _, j := range []*Job{a, b, c} {
			if _, err := st.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
		}
		list, err = st.ListJobsByRepo(ctx, repo, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].ID != c.ID || list[1].ID != b.ID {
			t.Fatalf("ListJobsByRepo(limit=2) = %v, want newest two DESC", jobIDs(list))
		}
		if _, err := st.ListJobsByRepo(ctx, repo, 0); err == nil {
			t.Fatal("limit 0 must fail")
		}
		if _, err := st.ListJobsByRepo(ctx, repo, -1); err == nil {
			t.Fatal("negative limit must fail")
		}

		// ListJobsByRun: run-scoped, window-free, created_at ASC regardless of
		// insert order; rows of other runs/repos stay out.
		runID := "itest-run-" + uuid.NewString()
		mkRunJob := func(day int, run string, attempt int) *Job {
			j := itestJob(JobKindCI, JobStatusQueued)
			j.Repo = repo
			j.CreatedAt = time.Date(2026, 1, day, 0, 0, 0, 0, time.UTC)
			j.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: run, Attempt: attempt}
			return j
		}
		first := mkRunJob(1, runID, 1)
		third := mkRunJob(3, runID, 3)
		second := mkRunJob(2, runID, 2)
		otherRun := mkRunJob(2, "itest-run-other", 1)
		otherRunRepo := mkRunJob(2, runID, 1)
		otherRunRepo.Repo = "itest/jobs-" + uuid.NewString()
		for _, j := range []*Job{third, otherRun, otherRunRepo, first, second} {
			if _, err := st.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
		}
		list, err = st.ListJobsByRun(ctx, "github_actions", repo, runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 3 || list[0].ID != first.ID || list[1].ID != second.ID || list[2].ID != third.ID {
			t.Fatalf("ListJobsByRun order = %v, want attempts 1/2/3 of the run, created_at ASC", jobIDs(list))
		}
		if empty, err := st.ListJobsByRun(ctx, "github_actions", repo, "itest-run-no-such"); err != nil || len(empty) != 0 {
			t.Fatalf("ListJobsByRun(unknown run) = (%v, %v)", empty, err)
		}
	})
}

func countJobsWithRef(jobs []Job, runID string) int {
	n := 0
	for _, j := range jobs {
		if j.ExternalRef != nil && j.ExternalRef.RunID == runID {
			n++
		}
	}
	return n
}

// TestJobStoreListByRepoKindsParity pins ListJobsByRepoKinds (review
// feedback on #851): the kind (and optional since cutoff) filters apply
// BEFORE the row limit, so release/deploy/ci rows in a busy repo are never
// starved out by newer rows of other kinds.
func TestJobStoreListByRepoKindsParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		repo := "itest/jobs-" + uuid.NewString()
		day := func(n int) time.Time { return time.Date(2026, 1, n, 0, 0, 0, 0, time.UTC) }
		mk := func(kind JobKind, when time.Time) *Job {
			j := itestJob(kind, JobStatusSucceeded)
			j.Repo, j.CreatedAt = repo, when
			return j
		}
		release := mk(JobKindRelease, day(1))
		deploy := mk(JobKindDeploy, day(2))
		ci := mk(JobKindCI, day(3))
		solve := mk(JobKindSolve, day(4))
		fix := mk(JobKindFix, day(5))
		// Newest row overall, and a release-kind row of another repo.
		otherRepo := mk(JobKindRelease, day(6))
		otherRepo.Repo = "itest/jobs-" + uuid.NewString()
		for _, j := range []*Job{solve, fix, release, deploy, ci, otherRepo} {
			if _, err := st.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
		}

		// Kind filter applies before the limit: with a limit of 2 and the
		// two newest rows overall being solve/fix, the newest release/deploy
		// rows still make it into the window (created_at DESC).
		list, err := st.ListJobsByRepoKinds(ctx, repo, []JobKind{JobKindRelease, JobKindDeploy, JobKindCI}, time.Time{}, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].ID != ci.ID || list[1].ID != deploy.ID {
			t.Fatalf("ListJobsByRepoKinds(limit=2) = %v, want the two newest release/deploy/ci rows DESC", jobIDs(list))
		}

		// The since cutoff narrows to created_at >= since (the day-1 release
		// row falls out; solve/fix stay excluded by kind).
		list, err = st.ListJobsByRepoKinds(ctx, repo, []JobKind{JobKindRelease, JobKindDeploy, JobKindCI}, day(2), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].ID != ci.ID || list[1].ID != deploy.ID {
			t.Fatalf("ListJobsByRepoKinds(since=day2) = %v, want the two rows at/after the cutoff DESC", jobIDs(list))
		}

		// Input validation: empty kinds and non-positive limits are errors.
		if _, err := st.ListJobsByRepoKinds(ctx, repo, nil, time.Time{}, 10); err == nil {
			t.Fatal("empty kinds must fail")
		}
		if _, err := st.ListJobsByRepoKinds(ctx, repo, []JobKind{JobKindCI}, time.Time{}, 0); err == nil {
			t.Fatal("limit 0 must fail")
		}
	})
}

func jobIDs(jobs []Job) []string {
	out := make([]string, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, j.ID)
	}
	return out
}

// TestJobStoreConcurrentUpsertSmoke hammers one natural key from
// concurrent goroutines: every delivery either inserts the row or merges
// into it, and exactly one row exists at the end (memory: mutex;
// Postgres: advisory lock + unique index backstop).
func TestJobStoreConcurrentUpsertSmoke(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		runID := uuid.NewString()
		const n = 8
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			go func() {
				_, err := st.UpsertByExternalRef(ctx, &Job{
					Repo:   "itest/jobs",
					Kind:   JobKindCI,
					Status: JobStatusQueued,
					ExternalRef: &JobExternalRef{
						Provider: "github_actions", RunID: runID, Attempt: 1,
					},
				}, func(existing, incoming *Job) (*Job, error) {
					if existing == nil {
						return incoming, nil // create path: the placeholder joins as-is
					}
					// Only ever move queued → running: monotonic for every
					// interleaving of the concurrent deliveries.
					merged := copyJob(*existing)
					if existing.Status == JobStatusQueued {
						merged.Status = JobStatusRunning
					}
					return &merged, nil
				})
				errs <- err
			}()
		}
		for i := 0; i < n; i++ {
			if err := <-errs; err != nil {
				t.Errorf("concurrent upsert: %v", err)
			}
		}
		list, err := st.ListJobsByRepo(ctx, "itest/jobs", 100)
		if err != nil {
			t.Fatal(err)
		}
		if n := countJobsWithRef(list, runID); n != 1 {
			t.Fatalf("concurrent upserts left %d rows for run %s, want 1", n, runID)
		}
	})
}

// TestJobStoreListJobsQueuedOlderThanParity covers the stale-queued reaper
// scan (issue #831): only rows still queued and updated strictly before the
// cutoff, ordered updated_at ASC (stalest first), bounded by the limit; a
// non-positive limit is an error in both stores.
func TestJobStoreListJobsQueuedOlderThanParity(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		now := time.Now().UTC()
		repo := "itest/jobs-" + uuid.NewString()
		mk := func(status JobStatus, updated time.Time) *Job {
			j := itestJob(JobKindCI, status)
			j.Repo = repo
			j.CreatedAt = updated.Add(-time.Hour)
			j.UpdatedAt = updated
			j.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: uuid.NewString(), Attempt: 1}
			return j
		}
		// Two stale queued rows, one queued row inside the grace window, and
		// one old row already past queued: only the first two may be listed.
		stale1 := mk(JobStatusQueued, now.Add(-2*time.Hour))
		stale2 := mk(JobStatusQueued, now.Add(-time.Hour))
		fresh := mk(JobStatusQueued, now)
		oldRunning := mk(JobStatusRunning, now.Add(-2*time.Hour))
		for _, j := range []*Job{stale2, fresh, oldRunning, stale1} {
			if _, err := st.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
		}
		list, err := st.ListJobsQueuedOlderThan(ctx, now, 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].ID != stale1.ID || list[1].ID != stale2.ID {
			t.Fatalf("ListJobsQueuedOlderThan = %v, want [%s %s] (stalest queued rows, updated_at ASC)",
				jobIDs(list), stale1.ID, stale2.ID)
		}
		// The limit bounds the scan to the stalest rows.
		bounded, err := st.ListJobsQueuedOlderThan(ctx, now, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(bounded) != 1 || bounded[0].ID != stale1.ID {
			t.Fatalf("ListJobsQueuedOlderThan(limit=1) = %v, want just %s", jobIDs(bounded), stale1.ID)
		}
		// A non-positive limit is an error (the scan is bounded by design).
		if _, err := st.ListJobsQueuedOlderThan(ctx, now, 0); err == nil {
			t.Fatal("limit 0 must fail")
		}
		if _, err := st.ListJobsQueuedOlderThan(ctx, now, -1); err == nil {
			t.Fatal("negative limit must fail")
		}
	})
}

// TestJobStoreUpsertStaleQueuedReopen covers the reaper-cancellation re-open
// path (issue #831 review): a reaper-cancelled row carrying the explicit
// stale_queued marker is a provisional close with no terminal observation
// behind it, so a later lifecycle delivery may re-open it to any known
// status via the upsert merge — while plain terminal rows stay immutable:
// a genuine cancelled terminal observation (conclusion inside the webhook
// vocabulary) and a verdict-preserved cancellation (byte-identical to a
// genuine webhook terminal delivery on a verdict-bearing row, so never
// inferred as reaped) both reject status regression.
func TestJobStoreUpsertStaleQueuedReopen(t *testing.T) {
	runJobStoreParity(t, func(t *testing.T, st JobStore) {
		ctx := context.Background()
		runID := uuid.NewString()

		seed := func(status JobStatus, conclusion string) string {
			job := itestJob(JobKindReview, status)
			job.Conclusion = conclusion
			job.ExternalRef = &JobExternalRef{Provider: "github_actions", RunID: runID + job.TaskID, Attempt: 1}
			created, err := st.UpsertByExternalRef(ctx, job, func(_, in *Job) (*Job, error) { return in, nil })
			if err != nil {
				t.Fatal(err)
			}
			return created.ID
		}

		// Reaper-cancelled row: provisional stale_queued close.
		reapedID := seed(JobStatusQueued, "")
		reaped, err := st.UpdateJob(ctx, reapedID, func(j *Job) (*Job, error) {
			j.Status = JobStatusCancelled
			j.Conclusion = JobConclusionStaleQueued
			return j, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if reaped.Status != JobStatusCancelled || reaped.Conclusion != JobConclusionStaleQueued {
			t.Fatalf("reaped row = status %q conclusion %q", reaped.Status, reaped.Conclusion)
		}

		// A late lifecycle delivery re-opens it: the delivery's terminal
		// status and conclusion replace the provisional close (no
		// regression error on the reaped row).
		reopened, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:       "itest/jobs",
			Kind:       JobKindReview,
			Status:     JobStatusSucceeded,
			Conclusion: "success",
			ExternalRef: &JobExternalRef{
				Provider: "github_actions", RunID: reaped.ExternalRef.RunID, Attempt: 1,
			},
		}, func(existing, incoming *Job) (*Job, error) {
			merged := copyJob(*existing)
			merged.Status = incoming.Status
			merged.Conclusion = incoming.Conclusion
			return &merged, nil
		})
		if err != nil {
			t.Fatalf("re-open upsert on a reaped row must succeed, got %v", err)
		}
		if reopened.ID != reapedID || reopened.Status != JobStatusSucceeded || reopened.Conclusion != "success" {
			t.Fatalf("re-opened row = id %q status %q conclusion %q, want %s/succeeded/success",
				reopened.ID, reopened.Status, reopened.Conclusion, reapedID)
		}

		// A verdict conclusion survives the reaper's cancel (authoritative —
		// the reaper preserves it instead of stamping the marker), and the
		// row is deliberately terminal: a cancelled verdict row is
		// indistinguishable from a genuine webhook terminal delivery that
		// advanced a verdict-bearing row to cancelled (enrichment stamps the
		// verdict on a non-terminal row and the merge keeps it over the
		// delivery's conclusion), so provisionalness is keyed on the marker
		// alone and a late lifecycle delivery may NOT re-open it — the
		// monotonic guard rejects the regression and the verdict stays.
		verdictID := seed(JobStatusQueued, "APPROVE")
		verdict, err := st.UpdateJob(ctx, verdictID, func(j *Job) (*Job, error) {
			j.Status = JobStatusCancelled // reaper shape: verdict conclusion preserved
			return j, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if verdict.Conclusion != "APPROVE" || verdict.Status != JobStatusCancelled {
			t.Fatalf("reaped verdict row = status %q conclusion %q, want cancelled/APPROVE", verdict.Status, verdict.Conclusion)
		}
		if _, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:   "itest/jobs",
			Kind:   JobKindReview,
			Status: JobStatusRunning,
			ExternalRef: &JobExternalRef{
				Provider: "github_actions", RunID: verdict.ExternalRef.RunID, Attempt: 1,
			},
		}, func(existing, incoming *Job) (*Job, error) {
			merged := copyJob(*existing)
			merged.Status = incoming.Status // cancelled → running: regression
			return &merged, nil
		}); !errors.Is(err, ErrJobStatusRegression) {
			t.Fatalf("regression onto a verdict-preserved cancelled row = %v, want ErrJobStatusRegression", err)
		}
		after, err := st.GetJob(ctx, verdictID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Status != JobStatusCancelled || after.Conclusion != "APPROVE" {
			t.Fatalf("verdict row after refused regression = status %q conclusion %q, want unchanged cancelled/APPROVE",
				after.Status, after.Conclusion)
		}

		// Control: a genuine cancelled terminal observation (conclusion
		// inside the webhook vocabulary, not the reaper marker) still
		// rejects regression. The upsert keys on the plain row's own
		// natural key, so the contract exercised is exactly the one it
		// exists to prove.
		plainID := seed(JobStatusCancelled, "neutral")
		plain, err := st.GetJob(ctx, plainID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpsertByExternalRef(ctx, &Job{
			Repo:   "itest/jobs",
			Kind:   JobKindReview,
			Status: JobStatusRunning,
			ExternalRef: &JobExternalRef{
				Provider: "github_actions", RunID: plain.ExternalRef.RunID, Attempt: 1,
			},
		}, func(existing, _ *Job) (*Job, error) {
			merged := copyJob(*existing)
			merged.Status = JobStatusRunning // cancelled → running: regression
			return &merged, nil
		}); !errors.Is(err, ErrJobStatusRegression) {
			t.Fatalf("regression onto a plain cancelled row = %v, want ErrJobStatusRegression", err)
		}
	})
}
