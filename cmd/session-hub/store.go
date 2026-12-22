// store.go holds the session-store / Postgres state / event-log /
// deployment-store construction extracted verbatim from main() (issue #605,
// step 1/3 of the main.go refactor). Behavior is unchanged: the log/Fatal
// messages and their emission order are byte-identical; only the process-exit
// Close() defers move from main()'s scope to the returned closeAll closure.
package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// storeOptions carries the flag/env-derived values buildStores consumes.
// Everything is passed explicitly — no globals.
type storeOptions struct {
	hubRole               string
	gcsBucket             string
	s3Bucket              string
	s3Endpoint            string
	s3ForcePathStyle      bool
	absAccountURL         string
	absContainer          string
	absEndpoint           string
	absInsecureHTTP       bool
	storeDir              string
	databaseURL           string
	backfillFromStore     bool
	backfillTasks         bool
	eventsRetentionTTL    time.Duration
	deploymentIngestToken string
}

// storeBundle carries the values main() consumes after building the session
// store, state store, event log and deployment store. closeAll runs the
// closers the original main() block deferred to process exit (LIFO order,
// matching the original defer chain); main() must defer it.
type storeBundle struct {
	store           sessions.Store
	stateStore      state.SessionStateStore
	pgStore         *state.PostgresStateStore
	eventLog        events.EventLog
	deploymentStore state.DeploymentStore
	taskStore       state.TaskStore
	// jobStore is the hub-owned execution ledger (issue #793, JobStore
	// Phase 1.1): Postgres-backed when --database-url is set, nil
	// otherwise (nil is the fail-open unconfigured path — no hub behavior
	// reads or writes it yet; webhook/archive ingestion lands in the
	// follow-up).
	jobStore state.JobStore
	closeAll func()
}

// buildStores performs the object-store / Postgres / event-log /
// deployment-store construction (moved verbatim from main(), issue #605).
// All initialization failures stay fatal via log.Fatalf exactly as before;
// on success the returned bundle holds the values main() wires downstream.
func buildStores(o storeOptions) storeBundle {
	// closers mirrors the original defer chain (gcs.Close, pgStore.Close,
	// evLog.Close, in that registration order); closeAll runs them LIFO so
	// the process-exit close order is unchanged.
	var closers []func()

	var (
		store     sessions.Store
		blobStore sessions.Store
		err       error
	)
	if verr := validateStoreFlags(o.gcsBucket, o.s3Bucket, o.absContainer, o.absAccountURL, o.absEndpoint, o.absInsecureHTTP); verr != nil {
		log.Fatalf("%v", verr)
	}
	if o.gcsBucket != "" {
		gcs, gerr := sessions.NewGCSStore(context.Background(), o.gcsBucket)
		if gerr != nil {
			log.Fatalf("init gcs store: %v", gerr)
		}
		closers = append(closers, func() { _ = gcs.Close() })
		store = gcs
		blobStore = gcs
	} else if o.s3Bucket != "" {
		var s3Opts []sessions.S3StoreOption
		if o.s3Endpoint != "" {
			s3Opts = append(s3Opts, sessions.WithS3Endpoint(o.s3Endpoint))
		}
		if o.s3ForcePathStyle {
			s3Opts = append(s3Opts, sessions.WithS3ForcePathStyle(true))
		}
		s3Store, serr := sessions.NewS3Store(context.Background(), o.s3Bucket, s3Opts...)
		if serr != nil {
			log.Fatalf("init s3 store: %v", serr)
		}
		store = s3Store
		blobStore = s3Store
	} else if o.absContainer != "" {
		if o.absAccountURL == "" && o.absEndpoint == "" {
			log.Fatalf("--abs-container requires --abs-account-url (or --abs-endpoint) to locate the blob storage account")
		}
		accountURL := o.absAccountURL
		var absOpts []sessions.ABSStoreOption
		if o.absEndpoint != "" {
			accountURL = o.absEndpoint
		}
		if o.absInsecureHTTP {
			absOpts = append(absOpts, sessions.WithABSInsecureHTTP(true))
		}
		absStore, aerr := sessions.NewABSStore(context.Background(), accountURL, o.absContainer, absOpts...)
		if aerr != nil {
			log.Fatalf("init abs store: %v", aerr)
		}
		store = absStore
		blobStore = absStore
	} else if o.hubRole == "ingestor" {
		// Fail loud instead of silently attaching an empty local DirStore:
		// in the split topology the web tier owns the object store, so any
		// direct session/transcript read on ingestor must go through
		// DispatchClient.
		store = sessions.NewUnconfiguredStore("role=ingestor has no object store configured; route session/transcript operations through DispatchClient")
	} else {
		store, err = sessions.NewDirStore(o.storeDir)
		if err != nil {
			log.Fatalf("init dir store: %v", err)
		}
		blobStore = store
	}

	// Optional Postgres session-state backing (--database-url / DATABASE_URL).
	// Empty (the default) keeps today's blob-backed state path untouched.
	// When set, Postgres owns session metadata; the object store keeps every
	// non-metadata object and receives a fail-open cold-archive mirror of
	// terminal metadata.json writes. Postgres credentials live only in this
	// process (sandboxes hold none).
	var stateStore state.SessionStateStore
	var pgStore *state.PostgresStateStore
	// localStore records whether the local DirStore is the selected session
	// store (no cloud bucket configured and not a storeless ingestor); the
	// deployment store below only falls back to its file backend in that case.
	localStore := o.gcsBucket == "" && o.s3Bucket == "" && o.absContainer == "" && o.hubRole != "ingestor"
	// eventLog stays nil unless --database-url is set: hub.NewServer then
	// defaults to the in-memory ring buffer (single-replica behavior).
	var eventLog events.EventLog
	dbURL := strings.TrimSpace(o.databaseURL)
	if dbURL != "" {
		var perr error
		pgStore, perr = state.NewPostgresStateStore(context.Background(), dbURL)
		if perr != nil {
			log.Fatalf("init postgres state store: %v", perr)
		}
		closers = append(closers, func() { _ = pgStore.Close() })
		empty, cerr := pgStore.IsEmpty(context.Background())
		if cerr != nil {
			log.Fatalf("check postgres sessions table: %v", cerr)
		}
		if blobStore != nil && (empty || o.backfillFromStore) {
			// Idempotent one-time import: ON CONFLICT DO NOTHING, so re-running
			// (including the forced --backfill-from-store path) is a no-op for
			// already-imported ids and never overwrites existing rows.
			n, berr := pgStore.BackfillFromStore(context.Background(), blobStore)
			if berr != nil {
				log.Fatalf("postgres backfill: %v", berr)
			}
			log.Printf("postgres backfill: imported %d session(s) from store", n)
		}
		if blobStore != nil {
			stateStore = state.NewMirroringStateStore(pgStore, blobStore, log.Printf)
		} else {
			stateStore = pgStore
		}
		log.Printf("postgres session-state backing enabled (empty-table backfill=%t, forced-backfill=%t)", empty, o.backfillFromStore)
		// Durable cross-replica event log on top of the same database. The
		// state store above already ran runMigrations, so the hub_events
		// partitioned table exists before the event log connects.
		evLog, eerr := events.NewPostgresEventLog(context.Background(), dbURL, events.WithRetention(blobStore, o.eventsRetentionTTL))
		if eerr != nil {
			log.Fatalf("init postgres event log: %v", eerr)
		}
		closers = append(closers, func() { _ = evLog.Close() })
		eventLog = evLog
		switch {
		case blobStore != nil && o.eventsRetentionTTL > 0:
			log.Printf("postgres event log enabled (partitioned hub_events, LISTEN/NOTIFY fan-out, retention ttl=%s)", o.eventsRetentionTTL)
		case blobStore == nil && o.eventsRetentionTTL > 0:
			log.Printf("postgres event log enabled (partitioned hub_events, LISTEN/NOTIFY fan-out, retention disabled: no object store configured on this role)")
		default:
			log.Printf("postgres event log enabled (partitioned hub_events, LISTEN/NOTIFY fan-out, retention disabled)")
		}
	}
	// Role requirements (issue #520): web and ingestor replicas both live on
	// the shared Postgres state (session metadata + the board cache store the
	// web board reader loads); without --database-url there is nothing for
	// them to read or write, so fail fast instead of serving an empty board.
	if o.hubRole != "all" && pgStore == nil {
		log.Fatalf("--role=%s requires --database-url (the shared board cache and session state live in Postgres)", o.hubRole)
	}

	// Post-release deployment records (issue #496): Postgres-backed on the
	// shared --database-url pool when configured. Otherwise a JSON-file
	// fallback under the store dir — but only when the local DirStore is the
	// selected session store (just dev / LocalSpawner, no Postgres). With a
	// cloud object store (GCS/S3/ABS) and no --database-url, the file path
	// would be the pod's ephemeral disk (lost on restart, divergent across
	// replicas), so the feature stays soft-disabled and deployment records
	// require --database-url.
	var deploymentStore state.DeploymentStore
	switch {
	case pgStore != nil:
		deploymentStore = state.NewPostgresDeploymentStore(pgStore)
	case localStore:
		if dstore, derr := state.NewFileDeploymentStore(filepath.Join(o.storeDir, "deployments")); derr != nil {
			// Optional feature: a failure here must never block hub startup.
			log.Printf("deployment store disabled (file store init: %v)", derr)
		} else {
			deploymentStore = dstore
		}
	default:
		if strings.TrimSpace(o.deploymentIngestToken) != "" {
			log.Printf("WARNING: deployment ingest token configured but deployment records disabled: cloud object store selected without --database-url (deployment records require --database-url)")
		}
	}

	// Hub-owned planner-draft Task model (issues #696/#698): Postgres on its
	// own --database-url pool when configured (durable, multi-replica);
	// otherwise the in-memory store. The hub's submit pipeline reads it for
	// every planner session (task-backed submission wins over the legacy
	// transcript draft path when a session has tasks).
	var taskStore state.TaskStore
	if dbURL != "" {
		// The task store owns its own pool (mirroring the dedicated pool of
		// events.NewPostgresEventLog): resolveTaskIDForIssue runs inside
		// session-state Update transactions (the archive-ingest and settings
		// link/retarget paths), and those transactions hold one connection of
		// the shared state pool. A task lookup sharing that same pool would
		// acquire a second connection, starving the pool under concurrent
		// traffic — every tx holder waits for a connection only another
		// blocked tx holder can free.
		ts, terr := state.NewDedicatedPostgresTaskStore(context.Background(), dbURL)
		if terr != nil {
			log.Fatalf("init postgres task store: %v", terr)
		}
		closers = append(closers, func() { _ = ts.Close() })
		taskStore = ts
	} else {
		taskStore = state.NewMemoryTaskStore()
	}

	// Hub-owned execution ledger (issue #793, JobStore Phase 1.1):
	// Postgres-backed on the shared --database-url pool when configured
	// (the jobs table ships with the state store's migrations); nil
	// otherwise — nil is the fail-open unconfigured path (local DirStore /
	// dev mode proceed unchanged; ingestion lands in the follow-up).
	var jobStore state.JobStore
	if pgStore != nil {
		jobStore = state.NewPostgresJobStore(pgStore)
	}

	// Legacy task backfill (issue #742): flag-gated one-time idempotent
	// creation of Task rows for issue/PR linkages predating the
	// planner-draft pipeline. Runs after the sessions backfill above (the
	// sessions table is the source) and after the task store exists; requires
	// --database-url (the sessions/board-cache sources are Postgres-only).
	// Failures are logged, never fatal: the routine is re-runnable and must
	// not wedge hub startup.
	if o.backfillTasks {
		if pgStore == nil {
			log.Printf("task backfill: skipped (--backfill-tasks requires --database-url)")
		} else {
			rep, terr := hub.BackfillLegacyTasks(context.Background(), stateStore, state.NewPostgresBoardCacheStore(pgStore), taskStore, time.Now())
			if terr != nil {
				log.Printf("task backfill: %v (re-runnable; fix the cause and re-run --backfill-tasks)", terr)
			} else {
				log.Printf("task backfill: imported %d, skipped %d (already owned), stamped %d session(s), %d title placeholder(s)", rep.Imported, rep.Skipped, rep.Stamped, rep.TitlePlaceholders)
				for _, gap := range rep.Gaps {
					log.Printf("task backfill gap: %s", gap)
				}
			}
		}
	}

	return storeBundle{
		store:           store,
		stateStore:      stateStore,
		pgStore:         pgStore,
		eventLog:        eventLog,
		deploymentStore: deploymentStore,
		taskStore:       taskStore,
		jobStore:        jobStore,
		closeAll: func() {
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
		},
	}
}

// validateStoreFlags validates the session-store flag selection: at most one
// of --gcs-bucket / --s3-bucket / --abs-container may be set (all empty falls
// back to --store-dir), and the auxiliary ABS flags require --abs-container
// so a partial ABS configuration fails fast instead of silently falling back
// to the ephemeral pod-local DirStore (PR #483 review finding).
func validateStoreFlags(gcsBucket, s3Bucket, absContainer, absAccountURL, absEndpoint string, absInsecureHTTP bool) error {
	if (gcsBucket != "" && (s3Bucket != "" || absContainer != "")) ||
		(s3Bucket != "" && absContainer != "") {
		return fmt.Errorf("--gcs-bucket, --s3-bucket and --abs-container are mutually exclusive; set at most one (all empty falls back to --store-dir)")
	}
	if absContainer == "" && (absAccountURL != "" || absEndpoint != "" || absInsecureHTTP) {
		return fmt.Errorf("--abs-account-url, --abs-endpoint and --abs-insecure-http require --abs-container (all empty falls back to --store-dir)")
	}
	return nil
}
