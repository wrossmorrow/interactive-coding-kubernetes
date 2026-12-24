package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// maxMetricsObjectDecompressed caps the decompressed metrics.jsonl.gz object.
const maxMetricsObjectDecompressed = 32 << 20

var allowedPartPath = regexp.MustCompile(`^parts/part-\d{12}\.jsonl\.gz$`)

func isAllowedObjectPath(rel string) bool {
	switch rel {
	case "metadata.json", "_closed", "workspace.bundle", "compacted.jsonl.gz", "metrics.jsonl.gz":
		return true
	default:
		return allowedPartPath.MatchString(rel)
	}
}

func (s *Server) authenticateInternal(w http.ResponseWriter, r *http.Request, sessionID string) bool {
	return s.authenticateInternalFor(w, r, sessionID, "")
}

// authenticateInternalFor authenticates the internal object-upload path. Only
// the metrics.jsonl.gz object may be uploaded with the shared archive sink
// token (agentrunnerd resource telemetry); every other path stays strictly
// locked to per-session daemon tokens.
func (s *Server) authenticateInternalFor(w http.ResponseWriter, r *http.Request, sessionID, rel string) bool {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if s.tokens.Verify(sessionID, tok) {
		return true
	}
	if rel == "metrics.jsonl.gz" && s.archiveSinkToken != "" && safeArchiveSessionID.MatchString(sessionID) &&
		subtle.ConstantTimeCompare([]byte(tok), []byte(s.archiveSinkToken)) == 1 {
		return true
	}
	writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
	return false
}

// publishSolveStarted emits the solve_started hub event (issue #551) the
// first time an automated write-branch session's record is created for an
// issue-linked repo, so the outbound notifier can tell the channel "solve
// started" between the issue link and the eventual pr_opened. The only
// production call site is handleInternalArchive's record-creation branch:
// issue-linked write-branch (CI solve) sessions reach the hub exclusively
// via POST /internal/archive (the sink token is not accepted on the
// metadata.json PUT path), so that is where the announcement must live.
// Payload shape mirrors the other hub events (type/repo/issue_number/session_id).
// Publishing goes through publishEvent (bounded background context,
// fail-open, logged on error) — it never blocks or fails the upload.
func (s *Server) publishSolveStarted(meta *sessions.Metadata) {
	b, err := json.Marshal(map[string]any{
		"type":         "solve_started",
		"repo":         meta.Repo,
		"issue_number": meta.IssueNumber,
		"session_id":   meta.SessionID,
	})
	if err != nil {
		return
	}
	s.publishEvent(events.Event{Type: "solve_started", Repo: meta.Repo, SessionID: meta.SessionID, Payload: json.RawMessage(b)})
}

func (s *Server) handleInternalPutObject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rel := strings.TrimPrefix(r.PathValue("path"), "/")
	if !s.authenticateInternalFor(w, r, id, rel) {
		return
	}
	if !isAllowedObjectPath(rel) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "object path not allowed"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<20))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if rel == "metrics.jsonl.gz" {
		// Bounded decompressed payload; reject invalid gzip with 400.
		if _, err := sessions.GunzipBytes(body, maxMetricsObjectDecompressed); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid metrics.jsonl.gz: " + err.Error()})
			return
		}
	}
	if rel == "compacted.jsonl.gz" {
		// Mirror the metrics.jsonl.gz validation: a corrupt compacted base is
		// reachable via this PUT and would otherwise wedge close-time
		// compaction (ComposeSession gunzips the existing base). ComposeSession
		// degrades to a parts-only compose on a corrupt base, but rejecting
		// invalid gzip at the boundary keeps the corruption from landing at all.
		if _, err := sessions.GunzipBytes(body, maxRebaseBaseDecompressed); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid compacted.jsonl.gz: " + err.Error()})
			return
		}
	}
	key := "sessions/" + id + "/" + rel
	ct := r.Header.Get("Content-Type")
	if rel == "metadata.json" {
		// Merge incoming daemon metadata with hub-owned control-plane fields
		// (PR linkage, wake policy, anti-ping-pong counters, needs-attention) so
		// periodic daemon flushes never clobber hub state.
		var incoming sessions.Metadata
		if err := json.Unmarshal(body, &incoming); err == nil {
			if incoming.SessionID != "" && incoming.SessionID != id {
				writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "metadata session_id does not match URL session id"})
				return
			}
			incoming.SessionID = id
			// The state layer serializes the load and the save under one lock,
			// so the merge below cannot race a concurrent hub write.
			_, err = s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
				if existing != nil {
					// The daemon's raw pre-merge status is what reports the
					// daemon-driven transition out of running: gate on it, not
					// the post-merge status, because mergeHubMetadata preserves
					// needs-attention across an idle-pause flush — gating on
					// the merged status would strand the interval open forever
					// (the daemon is gone after the idle pause, and
					// ReconcileActiveSandboxes only sweeps active sessions).
					rawStatus := incoming.Status
					// Issue #923: a flush from a dead pod generation (its
					// echoed generation is older than the stored one — e.g.
					// a late paused/closed upload that lands after a fast
					// pause→rejoin stamped a fresh generation) describes a
					// pod that is no longer the live one: accept its payload
					// fields per the merge rules below, but skip the
					// daemon-driven status transition and the interval settle
					// so the new generation's open interval survives.
					// A missing echo (generation 0) against a stamped record is
					// also stale: live pods always echo >= 1 once the hub has
					// stamped a generation (adoption never bumps, and every bump
					// implies a fresh pod whose env equals the stored value), so
					// echo 0 can only come from a pre-#923 pod that never saw the
					// env — the exact dead-pod class this guard fences.
					// Legacy rows (stored generation 0) keep the pre-generation
					// behavior exactly.
					staleGeneration := existing.PodGeneration > 0 && incoming.PodGeneration < existing.PodGeneration
					storedStatus := existing.Status
					mergeHubMetadata(&incoming, existing, s.enforceAuthz)
					if staleGeneration {
						// The dead pod's terminal status must not replace the
						// live generation's status (mirror the starting /
						// needs-attention guards in mergeHubMetadata). Same
						// for the terminal markers: the uploader's CloseSession
						// stamps EndedAt/EndReason on a closed flush's payload,
						// so without restoring them here a late closed upload
						// from the dead pod would project ended_at/end_reason
						// onto the live record (mergeHubMetadata preserves
						// Error/ExitCode conditionally but never touches the
						// end markers). Stored values are the right restore
						// source in both windows: empty for live records (the
						// archive active-resync clears EndedAt, and pause
						// flushes never set them) and the hub's own stamp for
						// closed ones (handleCloseSession overwrites them
						// unconditionally, so ordering is preserved).
						incoming.Status = storedStatus
						incoming.EndedAt = existing.EndedAt
						incoming.EndReason = existing.EndReason
					} else if rawStatus == sessions.StatusPaused || rawStatus == sessions.StatusClosed {
						// Daemon-driven transition out of running (idle pause or
						// daemon close) settles the open pod-running interval
						// (issue #913). Idempotent: settleActiveInterval no-ops
						// once ResumedAt is cleared.
						settleActiveInterval(&incoming, time.Now())
					}
				} else {
					// Hub-owned ledger (issue #594): on a first flush with no
					// stored metadata there is no hub record to preserve, so any
					// daemon-supplied submitted_drafts is dropped rather than
					// seeding arbitrary entries into the ledger.
					incoming.SubmittedDrafts = nil
					// Hub-owned task linkage (issue #730): the daemon never
					// legitimately originates task_id, so a first flush must not
					// seed a daemon-supplied stamp (mirrors the SubmittedDrafts
					// drop above and mergeHubMetadata's unconditional overwrite);
					// only the hub's reverse lookup may stamp TaskID.
					incoming.TaskID = ""
					// Same invariant for the hub-owned compute-cost fields
					// (issue #913): a first flush must not seed daemon-supplied
					// pod requests / active lifetime.
					incoming.PodRequests = nil
					incoming.ActiveSec = 0
					incoming.ResumedAt = ""
					// Same invariant for the pod generation (issue #923): only
					// the hub's spawn/rejoin stamp owns it; a first flush must
					// not seed a daemon-supplied generation.
					incoming.PodGeneration = 0
				}
				return &incoming, nil
			})
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
				return
			}
			incoming.Running = s.spawner != nil && s.spawner.Running(id)
			s.broadcastSessionUpdate(&incoming)
			writeJSON(w, http.StatusOK, map[string]any{"success": true, "key": key})
			return
		}
	}
	// Issue #939: extend the stale-generation fence (#923) beyond
	// metadata.json to every other object upload (_closed, workspace.bundle,
	// compacted.jsonl.gz, metrics.jsonl.gz, parts): a late object PUT from a
	// dead pod generation must not overwrite the live generation's
	// transcript/compact/workspace objects or stamp the _closed marker onto a
	// running session. pi-sessiond echoes its SESSION_POD_GENERATION on object
	// PUTs (sessions.PodGenerationHeader); an echoed generation strictly older
	// than the stored one is rejected 409 (echo 0 against a stamped record is
	// stale too — a live pod always echoes >= 1, mirroring the metadata-path
	// echo-0 rule). An absent header (archive-sink metrics uploads, legacy
	// clients) or a legacy record (stored generation 0) keeps today's exact
	// last-writer-wins behavior, mirroring the existing.PodGeneration > 0
	// gate above.
	//
	// The fence runs INSIDE the state layer's Update lock (mirroring
	// handleInternalRebase): the check and the object Put are one atomic
	// step, so a rejoin generation bump (which commits under the same lock)
	// cannot slip between a pre-check and the write the way a lockless
	// check-then-act would allow — a dead pod's in-flight PUT can never
	// land after a rejoin commit and overwrite the live generation's
	// objects. The lock is per-session (issue #948: BlobStateStore shards its
	// Update lock by session id), so holding it across the network store.Put
	// serializes only the same session's other Updates behind object-upload
	// latency — a burst of large workspace.bundle uploads no longer stalls
	// the whole control plane, and PostgresStateStore already serializes
	// per-id the same way. Fail-open on state load errors is preserved: when
	// the Update load fails before the closure runs (BlobStateStore.Update
	// short-circuits non-ErrNotFound read errors), the write falls back to an
	// unguarded Put rather than failing the upload — the fence only
	// tightens, a degraded state read never breaks object uploads.
	var (
		gen        int64
		hasGen     bool
		fenceStale bool
		storedGen  int64
	)
	if hdr := strings.TrimSpace(r.Header.Get(sessions.PodGenerationHeader)); hdr != "" {
		if g, perr := strconv.ParseInt(hdr, 10, 64); perr == nil {
			gen, hasGen = g, true
		}
	}
	if hasGen {
		fnRan := false
		var uerr error
		_, uerr = s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			fnRan = true
			if existing != nil && existing.PodGeneration > 0 && gen < existing.PodGeneration {
				fenceStale, storedGen = true, existing.PodGeneration
				return nil, nil // reject: object-level write only, no metadata change
			}
			if err := s.store.Put(r.Context(), key, body, ct); err != nil {
				return nil, err
			}
			return nil, nil
		})
		if fenceStale {
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": fmt.Sprintf("stale pod generation %d (stored generation %d)", gen, storedGen)})
			return
		}
		if uerr != nil && !fnRan {
			// Fail-open fallback: the state layer failed to load before the
			// fence ran, so put the object unguarded (today's behavior).
			if perr := s.store.Put(r.Context(), key, body, ct); perr != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": perr.Error()})
				return
			}
		} else if uerr != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": uerr.Error()})
			return
		}
	} else if err := s.store.Put(r.Context(), key, body, ct); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if strings.HasPrefix(rel, "parts/") && strings.HasSuffix(rel, ".jsonl.gz") {
		// Issue #362: egress-denial detection on daemon-uploaded transcript
		// parts. Fail-open: an oversized or non-gunzip-able part is simply not
		// scanned, and a detection never affects the upload result.
		if text, gerr := sessions.GunzipBytes(body, maxPartScanDecompressed); gerr == nil {
			s.recordEgressDenials(r.Context(), id, string(text))
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "key": key})
}

// mergeHubMetadata preserves hub-owned control-plane fields on incoming daemon
// metadata flushes. Daemon-driven transitions to paused or closed still win.
// When pinRepo is true (--auth-repo-scope=true), Repo is unconditionally
// hub-owned so a daemon flush cannot re-home a session across authorization
// boundaries; planner sessions pin Repo even when enforcement is off (their
// derived MCP bearer's repo claim is minted from meta.Repo on rejoin).
func mergeHubMetadata(incoming, existing *sessions.Metadata, pinRepo bool) {
	if incoming.SessionID == "" {
		incoming.SessionID = existing.SessionID
	}
	if incoming.ForkedFrom == "" {
		incoming.ForkedFrom = existing.ForkedFrom
	}
	// Accept updated non-empty Branch/HeadSHA from daemon flushes, unless the
	// hub already has an explicitly (user-)linked PR targeting a different
	// branch: the linked PR's head branch wins over a stale daemon-reported
	// branch. Auto-linked PRs are exempt: the live branch wins and the watcher
	// re-links or clears the link. HeadSHA updates freely.
	if incoming.Branch == "" || (existing.PRNumber > 0 && !existing.PRAutoLinked && existing.Branch != "" && existing.Branch != incoming.Branch) {
		incoming.Branch = existing.Branch
	}
	if incoming.HeadSHA == "" {
		incoming.HeadSHA = existing.HeadSHA
	}
	// Same guard for Repo (issue #487): a flush with an empty repo (e.g. one
	// that beat the sandbox clone, so workspace.Inspect had no remote to read)
	// must not wipe the repo recorded at session creation. When --auth-repo-scope
	// is active (pinRepo), Repo is the authorization boundary and stays
	// unconditionally hub-owned so a prompt-injected or buggy daemon cannot
	// re-home a session via git remote set-url (retargeting goes through
	// POST /api/sessions/{id}/settings). Planner sessions pin Repo the same
	// way even with enforcement off (PR #688 review): their derived MCP bearer
	// is minted from meta.Repo on rejoin, so a daemon flush must not re-home
	// the planner across repos; retargeting still goes through
	// POST /api/sessions/{id}/settings. When enforcement is off and the
	// session is not a planner, a non-empty incoming repo still updates it per
	// the Branch semantics above.
	if pinRepo || existing.SessionKind == sessions.KindPlanner || incoming.Repo == "" {
		incoming.Repo = existing.Repo
	}
	// Hub-owned creator metadata (issue #583): Author is stamped from the
	// authenticated identity at session create/fork and must stay the
	// hub's record, mirroring SubmittedDrafts below: a daemon flush must
	// never replace or forge it, even with a non-empty value.
	incoming.Author = existing.Author
	// Hub-owned PR linkage and wake-up bookkeeping are authoritative.
	incoming.PRNumber = existing.PRNumber
	incoming.PRAutoLinked = existing.PRAutoLinked
	incoming.PRExplicitlyUnlinked = existing.PRExplicitlyUnlinked
	// Hub-owned issue linkage is authoritative: a daemon flush never carries
	// issue_number, so an absent (0) incoming value must not detach a
	// submitted session from its issue card.
	if incoming.IssueNumber == 0 && existing.IssueNumber > 0 {
		incoming.IssueNumber = existing.IssueNumber
	}
	// Same invariant for the multi-draft issue_numbers list: a daemon flush
	// carries none, so an empty incoming value must not detach the derived
	// cards a planner session fans out to.
	if len(incoming.IssueNumbers) == 0 && len(existing.IssueNumbers) > 0 {
		incoming.IssueNumbers = existing.IssueNumbers
	}
	// Same invariant for the repo-qualified issue_refs list (issue #399): a
	// daemon flush carries none, so an empty incoming value must not detach
	// the cross-repo draft cards a planner session fans out to.
	if len(incoming.IssueRefs) == 0 && len(existing.IssueRefs) > 0 {
		incoming.IssueRefs = existing.IssueRefs
	}
	// Hub-owned CI run linkage (issue #813): run_id/run_attempt are stamped
	// onto the session by the archive ingest, and exact-attempt JobStore
	// matching (enrichArchivedSessionJob/jobStoreRunState) depends on them, so
	// a daemon flush that omits both must not revert the stored linkage to
	// empty (fail-open to latest-attempt matching silently loses the row).
	// First-wins: a non-empty incoming value still updates it. A changed
	// non-empty incoming run id means the session was re-triggered as a new
	// run: the stored attempt belongs to the old run, so it must not be
	// carried over to pin the new run to an attempt row that never existed
	// (enrichArchivedSessionJob has no latest-attempt fallback on an
	// exact-attempt lookup miss).
	runIDChanged := incoming.RunID != "" && incoming.RunID != existing.RunID
	if incoming.RunID == "" && existing.RunID != "" {
		incoming.RunID = existing.RunID
	}
	if incoming.RunAttempt == 0 && existing.RunAttempt > 0 && !runIDChanged {
		incoming.RunAttempt = existing.RunAttempt
	}
	// Hub-owned task linkage (issue #730): TaskID is stamped solely by the hub
	// (archive ingest / settings link via the (repo, issue) reverse lookup);
	// the daemon never legitimately originates task_id, it only round-trips
	// what the hub persisted. Overwrite unconditionally (like SubmittedDrafts):
	// a conditional preservation would let a stale daemon that hydrated before
	// an explicit unlink resurrect a hub-cleared stamp and silently reattach
	// the session to its task.
	incoming.TaskID = existing.TaskID
	// Hub-owned planner draft-submission ledger (issue #594): written solely by
	// the hub in SubmitPlannerDrafts. Daemon flushes never carry a legitimate
	// ledger, so overwrite unconditionally with the hub's record (nil when the
	// hub has none): a flush with a non-empty submitted_drafts array must not
	// replace or forge the ledger, and an empty one must not wipe it either
	// (which would make a !submit retry duplicate issues).
	incoming.SubmittedDrafts = existing.SubmittedDrafts
	if existing.WakePolicy != "" {
		incoming.WakePolicy = existing.WakePolicy
	}
	if existing.MaxWakeupsPerHumanTurn > 0 {
		incoming.MaxWakeupsPerHumanTurn = existing.MaxWakeupsPerHumanTurn
	}
	// Hub-owned auto-rerun claim (issue #556) is authoritative: daemon
	// flushes never carry it, so an existing claim must survive every flush.
	incoming.AutoRerunAt = existing.AutoRerunAt
	// Hub-owned wave wrap-up stamp (issue #778): stamped exactly once when
	// the hub delivers a planner wave's wrap-up prompt; daemon flushes never
	// carry it, so the at-most-once guard must survive every flush.
	incoming.WaveWrapUpAt = existing.WaveWrapUpAt
	incoming.WakeupsSinceHumanTurn = existing.WakeupsSinceHumanTurn
	incoming.LastProcessedReviewID = existing.LastProcessedReviewID
	incoming.LastReviewSessionID = existing.LastReviewSessionID
	incoming.LastWakeAt = existing.LastWakeAt
	incoming.WakeSummary = existing.WakeSummary
	if incoming.Status == "" {
		incoming.Status = existing.Status
	}
	// The hub-owned in-flight "starting" state survives daemon flushes
	// (issue #355): the uploader's unconditional active re-assertion must
	// not settle a provisioning session out from under the settle guard in
	// provisionSession. Only an explicit daemon close may leave "starting";
	// the settle guard and the startup reconcile own the starting →
	// active/paused transition.
	if existing.Status == sessions.StatusStarting && incoming.Status != sessions.StatusClosed {
		incoming.Status = sessions.StatusStarting
	}
	// Preserve needs-attention across both active flushes and idle-pause to $0;
	// only an explicit close overwrites needs-attention.
	if existing.Status == sessions.StatusNeedsAttention && incoming.Status != sessions.StatusClosed {
		incoming.Status = sessions.StatusNeedsAttention
	}
	// Hub-recorded pre-release audit verdict (issue #638) is authoritative:
	// the daemon never computes it and is seeded from hub metadata on
	// (re)start, so it can round-trip a stale verdict in every later flush.
	// The hub wins unconditionally (mirror SubmittedDrafts/AutoRerunAt).
	incoming.Verdict = existing.Verdict
	// Hub/archive-owned wip-patch linkage is authoritative: a later daemon
	// flush must not drop it off the session record.
	if existing.HasWipPatch {
		incoming.HasWipPatch = true
	}
	// A metadata-only flush carries no resource_summary; the archive's roll-up
	// is authoritative and must survive the flush.
	if incoming.ResourceSummary.IsZero() {
		if existing.ResourceSummary != nil {
			incoming.ResourceSummary = existing.ResourceSummary
		}
	}
	if incoming.WipPatchBaseSHA == "" && existing.WipPatchBaseSHA != "" {
		incoming.WipPatchBaseSHA = existing.WipPatchBaseSHA
	}
	// Archive-reported terminal outcome is hub-owned: a daemon metadata.json
	// flush carries neither field, so empty incoming values must never wipe an
	// outcome recorded by POST /internal/archive.
	if incoming.Error == "" && existing.Error != "" {
		incoming.Error = existing.Error
	}
	if incoming.ExitCode == 0 && existing.ExitCode != 0 {
		incoming.ExitCode = existing.ExitCode
	}
	// Hub-owned egress-denial flags (issue #362) are authoritative: daemon
	// metadata.json flushes never carry them, so empty incoming values must
	// never wipe the sticky badge flag/host set by recordEgressDenials.
	incoming.EgressDenied = existing.EgressDenied
	incoming.EgressDeniedHost = existing.EgressDeniedHost
	incoming.EgressEscalationRef = existing.EgressEscalationRef
	incoming.LastEgressEscalationRef = existing.LastEgressEscalationRef
	// Hub-owned archive flag is authoritative: daemon flushes never carry it.
	incoming.Archived = existing.Archived
	incoming.ArchivedAt = existing.ArchivedAt
	// Hub-owned compute-cost fields (issue #913) are authoritative: the hub
	// stamps PodRequests at spawn/rejoin and accrues ActiveSec / clears
	// ResumedAt on pod-stop transitions, and daemon flushes never carry any of
	// them — a flush must not forge requests nor wipe the lifetime ledger.
	incoming.PodRequests = existing.PodRequests
	incoming.ActiveSec = existing.ActiveSec
	incoming.ResumedAt = existing.ResumedAt
	// Hub-owned pod generation (issue #923): the daemon only echoes the
	// generation it was spawned with, so the stored value stays authoritative
	// across flushes (a stale echo must not regress it, and a legacy 0 echo
	// must not wipe it).
	incoming.PodGeneration = existing.PodGeneration
}

// settleActiveInterval closes the current pod-running interval on meta
// (issue #913): it accrues max(0, now - intervalStart) seconds into ActiveSec
// and clears ResumedAt. intervalStart is ResumedAt, falling back to StartedAt
// for sessions that predate ResumedAt tracking (their only pod-running
// interval began at session creation). Callers invoke it when the session has
// left a running status (active/starting/needs-attention → paused/closed) or
// the hub has stopped the pod; the fallback accrues only once (ActiveSec > 0
// means a fallback already ran), so duplicate pause/close signals from the
// hub handler and the daemon flush are idempotent no-ops.
func settleActiveInterval(meta *sessions.Metadata, now time.Time) {
	if meta == nil {
		return
	}
	var start time.Time
	if meta.ResumedAt != "" {
		t, err := time.Parse(time.RFC3339, meta.ResumedAt)
		if err != nil {
			// Unparseable stamp: drop it without accruing rather than wedge
			// the interval open forever.
			meta.ResumedAt = ""
			return
		}
		start = t
	} else {
		if meta.ActiveSec > 0 || meta.StartedAt == "" {
			return
		}
		t, err := time.Parse(time.RFC3339, meta.StartedAt)
		if err != nil {
			return
		}
		start = t
	}
	if d := now.Sub(start); d > 0 {
		meta.ActiveSec += d.Seconds()
	}
	meta.ResumedAt = ""
}

func (s *Server) handleInternalGetObject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rel := strings.TrimPrefix(r.PathValue("path"), "/")
	if !s.authenticateInternal(w, r, id) {
		return
	}
	if !isAllowedObjectPath(rel) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "object path not allowed"})
		return
	}
	key := "sessions/" + id + "/" + rel
	data, err := s.store.Get(r.Context(), key)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if strings.HasSuffix(rel, ".json") || rel == "_closed" {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "application/gzip")
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleInternalListObjects(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.authenticateInternal(w, r, id) {
		return
	}
	prefix := "sessions/" + id + "/"
	keys, err := s.store.List(r.Context(), prefix)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (s *Server) handleInternalCompose(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.authenticateInternal(w, r, id) {
		return
	}
	if err := s.composeSessionLocked(r.Context(), id); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

// composeSessionLocked runs sessions.ComposeSession under the state layer's
// Update lock, so the daemon-side resume rebase (handleInternalRebase) is
// serialized against the hub's compose paths: a compose can never observe the
// rebase's intermediate state (fresh base already on disk while the shadowed
// at/above-base tail parts still exist, whose bytes the base already
// contains) and permanently bake those duplicate tail bytes into
// compacted.jsonl.gz. Callers must not already be inside an Update fn for
// the same session (the archive-path compaction under Update calls
// sessions.ComposeSession directly).
func (s *Server) composeSessionLocked(ctx context.Context, id string) error {
	_, err := s.state.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		return nil, sessions.ComposeSession(ctx, s.store, id)
	})
	return err
}

// maxRebaseBaseBytes caps the gzipped body of the resume-rebase POST
// (mirrors the 64 MB cap on the object PUT path); maxRebaseBaseDecompressed
// caps the decompressed base to match.
const (
	maxRebaseBaseBytes        = 64 << 20
	maxRebaseBaseDecompressed = 64 << 20
)

// handleInternalRebase atomically applies the daemon-side resume rebase
// (issue #823 follow-up): it swaps sessions/<id>/compacted.jsonl.gz to the
// rehydrated prefix shipped in the request body and deletes every stored
// part whose offset lands at/above the new base length (its bytes are
// already inside the new base, and leaving them would duplicate their lines
// on every ReadRawJSONL read and bake the duplicates into the archive on the
// next compose). Both steps run under the state layer's Update lock — the
// same serialization the close-time compaction uses — with the base Put
// first (a failed Put cannot strand the tail bytes) and the deletes under
// the same lock, so no concurrent hub-side ComposeSession can observe the
// intermediate state. Daemon-token gated like the object PUT/GET paths.
func (s *Server) handleInternalRebase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.authenticateInternal(w, r, id) {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRebaseBaseBytes))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "error": err.Error()})
		return
	}
	base, err := sessions.GunzipBytes(body, maxRebaseBaseDecompressed)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid compacted base gzip: " + err.Error()})
		return
	}
	if len(base) == 0 {
		// GunzipBytes returns nil, nil for an empty body or a gzip-of-empty
		// stream. An empty base would make every stored part look shadowed
		// (off >= 0), so the loop below would write an empty compacted.jsonl.gz
		// and delete the entire transcript. Reject it instead.
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "empty compacted base"})
		return
	}
	baseLen := int64(len(base))
	// Issue #939: extend the stale-generation fence (#923) to the resume
	// rebase: a late rebase from a dead pod generation (echoed generation
	// strictly older than the stored one; echo 0 against a stamped record is
	// stale too, mirroring the object-PUT fence) would swap compacted.jsonl.gz
	// to the stale, shorter base and delete every stored part at/above the
	// stale baseLen — exactly the parts the live generation wrote. The check
	// runs INSIDE the state Update lock (mirroring composeSessionLocked), so
	// a rejoin stamp landing after the handler started cannot slip between a
	// pre-check and the swap. The lock is per-session (issue #948), so this
	// serialization holds only within the session — other sessions' Updates
	// never wait behind a rebase. An absent header (legacy clients) or a
	// legacy record (stored generation 0) keeps today's unfenced behavior.
	var gen int64
	hasGen := false
	if hdr := strings.TrimSpace(r.Header.Get(sessions.PodGenerationHeader)); hdr != "" {
		if g, perr := strconv.ParseInt(hdr, 10, 64); perr == nil {
			gen, hasGen = g, true
		}
	}
	var staleGen bool
	_, uerr := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if hasGen && existing != nil && existing.PodGeneration > 0 && gen < existing.PodGeneration {
			staleGen = true
			return nil, nil
		}
		if err := s.store.Put(r.Context(), sessions.CompactedKey(id), body, sessions.PartContentType); err != nil {
			return nil, err
		}
		keys, err := s.store.List(r.Context(), sessions.PartsPrefix(id))
		if err != nil {
			return nil, err
		}
		// Best-effort delete-all: attempt every shadowed delete even after a
		// failure, then report a combined error. Bailing on the first error
		// would strand the remaining higher-offset parts, and the next
		// ComposeSession would permanently bake their duplicated lines.
		var delErrs []error
		for _, k := range keys {
			if off, ok := sessions.ParsePartOffset(k); ok && off >= baseLen {
				if err := s.store.Delete(r.Context(), k); err != nil {
					log.Printf("session %s: rebase delete of shadowed part %s failed: %v", id, k, err)
					delErrs = append(delErrs, fmt.Errorf("delete shadowed part %s: %w", k, err))
				}
			}
		}
		if len(delErrs) > 0 {
			return nil, errors.Join(delErrs...)
		}
		return nil, nil // object-level repair only: no metadata change
	})
	if uerr != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": uerr.Error()})
		return
	}
	if staleGen {
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": fmt.Sprintf("stale pod generation %d cannot rebase the live generation", gen)})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}

// maxTurnEndBodyBytes caps the turn-end signal body (issue #554): the payload
// is a tiny fixed-shape object plus a ≤2 KB summary, so 8 KB leaves generous
// headroom while keeping the daemon-facing surface from growing unbounded.
const maxTurnEndBodyBytes = 8 << 10

// maxTurnEndSummaryBytes defensively caps the daemon-reported summary before
// it enters the event payload; pi-sessiond caps at the same bound, and the
// notifier caps once more before Slack.
const maxTurnEndSummaryBytes = 2 << 10

// maxTurnEndFullTextBytes caps the hub-enriched full latest assistant text
// in the planner_turn_end payload (issue #641): the 2 KB summary is only an
// excerpt, so downstream consumers (the LLM Slackifier digest) get up to
// 24 KB of the complete final message.
const maxTurnEndFullTextBytes = 24 << 10

// turnEndRequest is the body of POST /internal/sessions/{id}/turn-end
// (issue #554): pi-sessiond's per-turn signal. Summary is the best-effort
// excerpt of the final assistant message (empty when the daemon could not
// capture it).
type turnEndRequest struct {
	Type    string `json:"type"`
	Summary string `json:"summary"`
}

// handleInternalTurnEnd accepts pi-sessiond's turn-end signal
// (POST /internal/sessions/{id}/turn-end, issue #554) and publishes a
// planner_turn_end hub event — but only for planner sessions, so interactive
// sessions never touch the event log. The daemon is the uploader, the hub is
// the sole event-log writer (the ingest invariant). Auth mirrors
// authenticateInternal (per-session daemon token); the endpoint is inert for
// unknown sessions (404, never creating records), and publishing is
// fail-open via publishEvent.
func (s *Server) handleInternalTurnEnd(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.authenticateInternal(w, r, id) {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxTurnEndBodyBytes))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "error": err.Error()})
		return
	}
	var req turnEndRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid json body: " + err.Error()})
		return
	}
	if req.Type != "turn_end" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "unsupported event type"})
		return
	}
	meta, err := s.state.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if meta == nil {
		http.NotFound(w, r)
		return
	}
	if meta.SessionKind != sessions.KindPlanner {
		// The signal is accepted but inert: only planner turns post to Slack.
		writeJSON(w, http.StatusOK, map[string]any{"success": true, "published": false})
		return
	}
	// Issue #638: for pre-release audit sessions, parse the READY/HOLD verdict
	// out of the turn summary and record it on the session metadata (internal
	// tracking only: it rides the existing archive/MCP/analyst projections).
	// Best-effort and fail-open, mirroring publishEvent below.
	var verdict string
	if strings.HasPrefix(meta.SessionName, auditSessionNamePrefix) {
		verdict = auditVerdictFromText(req.Summary)
		if verdict != "" {
			var updated *sessions.Metadata
			if _, uerr := s.state.Update(r.Context(), id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
				if existing == nil {
					return nil, nil
				}
				existing.Verdict = verdict
				existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
				updated = existing
				return existing, nil
			}); uerr != nil {
				log.Printf("WARNING: turn-end audit verdict record failed for session %s: %v", id, uerr)
			} else if updated != nil {
				s.broadcastSessionUpdate(updated)
				// Wave wrap-up gate re-check (issue #779 review): the hook
				// otherwise only re-enters on task done/abandon transitions, so
				// an audit whose follow-ups ALL reach terminal BEFORE this HOLD
				// verdict is recorded would forfeit its close-out forever (no
				// later completion signal fires). Re-evaluating the gate here
				// takes the wrap-up in that completion-before-verdict race;
				// maybeWaveWrapUp is flag-gated and its at-most-once WaveWrapUpAt
				// stamp keeps the re-entry idempotent (a fork's task list is
				// empty — tasks stay keyed to the original — so this is a no-op
				// there).
				if verdict == "HOLD" {
					s.maybeWaveWrapUp(r.Context(), &state.Task{PlannerSessionID: id})
				}
			}
			// Fork propagation (issue #779 review): a closed audit routes its
			// wrap-up through an in-process fork, so the fresh close-out verdict
			// lands on the FORK while the Slack root thread also maps the closed
			// original audit session (slackbot !release resolves either key).
			// Propagate the parsed verdict onto the fork's ForkedFrom source so
			// the thread's audit verdict is never stale. Best-effort: an absent
			// source (already archived) or a failed write logs and skips.
			if srcID := strings.TrimSpace(meta.ForkedFrom); srcID != "" {
				var srcUpdated *sessions.Metadata
				if _, suerr := s.state.Update(r.Context(), srcID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
					if existing == nil || existing.Verdict == verdict {
						return nil, nil
					}
					existing.Verdict = verdict
					existing.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
					srcUpdated = existing
					return existing, nil
				}); suerr != nil {
					log.Printf("WARNING: turn-end audit verdict propagation to fork source %s failed: %v", srcID, suerr)
				} else if srcUpdated != nil {
					s.broadcastSessionUpdate(srcUpdated)
				}
			}
		}
	}
	// Enrichment (issue #641): pi-sessiond flushes the transcript before
	// POSTing the turn-end signal, so the hub reads the complete latest
	// assistant message from the store. Best-effort fail-open: a read error
	// leaves full_text empty (the 2 KB summary still ships) and never fails
	// the 200 response.
	//
	// Staleness guard (issue #818): on resumed planner sessions the daemon's
	// pre-flush can race pi's JSONL write (or the Uploader resume/compaction
	// offset can skip the new turn's lines — the resume-offset mechanism was
	// confirmed and fixed in issue #823 via Uploader.RebaseResumedPrefix, but
	// the guard stays as defense-in-depth), so ReadTranscript may still hold
	// the PREVIOUS turn's assistant message. req.Summary is the live tail of
	// the just-finished message (the daemon's capTurnSummary keeps the tail),
	// so when it is non-empty the uncapped extracted text must end with it;
	// a mismatch means the transcript is stale — log and publish summary-only
	// instead of shipping stale earlier-turn text. An empty summary (the
	// daemon captured nothing) leaves nothing to verify against, so the
	// current behavior stands.
	fullText := ""
	if msgs, err := sessions.ReadTranscript(r.Context(), s.store, id); err != nil {
		log.Printf("hub: turn-end transcript read for session %s failed (%v); publishing summary-only planner_turn_end", id, err)
	} else {
		// Compare against the UNCAPPED text: latestAssistantText's 24 KB
		// head cap would slice the summary (a tail excerpt) off long
		// messages, making HasSuffix fail spuriously. Cap only for the
		// payload.
		text := latestAssistantText(msgs)
		if text != "" && req.Summary != "" && !strings.HasSuffix(text, req.Summary) {
			log.Printf("WARNING: turn-end transcript for session %s is stale (latest assistant text does not end with the live summary); publishing summary-only planner_turn_end", id)
		} else {
			fullText = capOnRuneBoundary(text, maxTurnEndFullTextBytes)
		}
	}
	payload := map[string]any{
		"type":       "planner_turn_end",
		"repo":       meta.Repo,
		"session_id": id,
		"summary":    capTurnEndSummary(req.Summary),
		"full_text":  fullText,
	}
	if verdict != "" {
		// Audit turns only: the verdict key is omitted for every other payload.
		payload["verdict"] = verdict
	}
	b, err := json.Marshal(payload)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	s.publishEvent(events.Event{Type: "planner_turn_end", Repo: meta.Repo, SessionID: id, Payload: json.RawMessage(b)})
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "published": true})
}

// capTurnEndSummary truncates a daemon-reported turn summary to
// maxTurnEndSummaryBytes on a rune boundary.
func capTurnEndSummary(s string) string {
	return capOnRuneBoundary(s, maxTurnEndSummaryBytes)
}

// capOnRuneBoundary truncates s to at most max bytes without splitting a
// UTF-8 rune.
func capOnRuneBoundary(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// latestAssistantText returns the text of the latest non-empty assistant
// message in the transcript (uncapped), or "" when the transcript holds no
// assistant text. Callers cap the payload themselves (issue #818: the
// staleness guard must compare against the uncapped tail).
func latestAssistantText(msgs []map[string]any) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		role, _ := msgs[i]["role"].(string)
		if role != "assistant" {
			continue
		}
		if txt := strings.TrimSpace(extractMessageText(msgs[i])); txt != "" {
			return txt
		}
	}
	return ""
}
