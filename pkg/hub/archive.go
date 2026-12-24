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
	"sort"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

var safeArchiveSessionID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// deletePartStream deletes every parts/part-*.jsonl.gz object for sessionID.
// It is used at close time (and by the /events active compaction path) so
// finalized sessions retain only the single composed transcript object.
func deletePartStream(ctx context.Context, store sessions.Store, sessionID string) error {
	keys, err := store.List(ctx, sessions.PartsPrefix(sessionID))
	if err != nil {
		return err
	}
	for _, k := range keys {
		if _, ok := sessions.ParsePartOffset(k); !ok {
			continue
		}
		if err := store.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// compactClosedStream folds sessionID's part stream into compacted.jsonl.gz
// via sessions.ComposeSession and deletes the consumed parts, reporting
// whether any parts existed. It runs under the state layer's Update lock at
// close time; compose happens before the deletes so a compose failure leaves
// the parts (and the read path) intact.
func compactClosedStream(ctx context.Context, store sessions.Store, sessionID string) (bool, error) {
	keys, err := store.List(ctx, sessions.PartsPrefix(sessionID))
	if err != nil {
		return false, err
	}
	hasParts := false
	for _, k := range keys {
		if _, ok := sessions.ParsePartOffset(k); ok {
			hasParts = true
			break
		}
	}
	if !hasParts {
		return false, nil
	}
	if err := sessions.ComposeSession(ctx, store, sessionID); err != nil {
		return false, err
	}
	if err := deletePartStream(ctx, store, sessionID); err != nil {
		return false, err
	}
	return true, nil
}

// compactPartStream composes sessionID's current part objects into a new base
// part at number baseNumber and deletes the consumed parts, bounding the
// part-stream size of an active /events session. Compose runs before the
// deletes so a compose failure leaves the original parts intact; callers run
// it under the state layer's Update lock and abort the update on error.
func compactPartStream(ctx context.Context, store sessions.Store, sessionID string, baseNumber int64) error {
	keys, err := store.List(ctx, sessions.PartsPrefix(sessionID))
	if err != nil {
		return err
	}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := sessions.ParsePartOffset(k); ok {
			parts = append(parts, k)
		}
	}
	if len(parts) < 2 {
		// Nothing to fold (and a single part already is the base).
		return nil
	}
	sort.Strings(parts)
	if err := store.Compose(ctx, sessions.PartKey(sessionID, baseNumber), parts, sessions.PartContentType); err != nil {
		return err
	}
	for _, k := range parts {
		if err := store.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// errLateActiveClosed aborts an Update fn when a late out-of-order "active"
// archive update arrives for an already-finalized (closed) session: no save
// and no object writes happen, and the handler responds 409.
var errLateActiveClosed = errors.New("session is already closed; ignoring late active update")

// agentrunnerArchiveMetadata mirrors agentrunner/pkg/review.SessionArchiveMetadata.
type agentrunnerArchiveMetadata struct {
	SessionID   string         `json:"session_id"`
	SessionKind string         `json:"session_kind"`
	SessionName string         `json:"session_name"`
	Repo        string         `json:"repo,omitempty"`
	PRNumber    int            `json:"pr_number,omitempty"`
	IssueNumber int            `json:"issue_number,omitempty"`
	RunID       string         `json:"run_id,omitempty"`
	RunAttempt  int            `json:"run_attempt,omitempty"`
	HeadSHA     string         `json:"head_sha,omitempty"`
	BaseRef     string         `json:"base_ref,omitempty"`
	Tag         string         `json:"tag,omitempty"`
	Provider    string         `json:"provider,omitempty"`
	Model       string         `json:"model,omitempty"`
	Mode        string         `json:"mode,omitempty"`
	Output      string         `json:"output,omitempty"`
	Verdict     string         `json:"verdict,omitempty"`
	Findings    int            `json:"findings"`
	Turns       int            `json:"turns"`
	EndReason   string         `json:"end_reason"`
	Error       string         `json:"error,omitempty"`
	ExitCode    int            `json:"exit_code,omitempty"`
	Status      string         `json:"status,omitempty"`
	StartedAt   time.Time      `json:"started_at"`
	EndedAt     time.Time      `json:"ended_at"`
	Stats       map[string]any `json:"stats,omitempty"`
	// PodGeneration is decoded solely so the fresh-path drop below (issue
	// #939) is explicit and testable: the current agentrunner archive schema
	// carries no pod_generation field (json.Unmarshal silently drops unknown
	// keys), but a sink-crafted or future payload value must never seed the
	// hub-owned generation stamp — the fresh path (existing == nil) drops it
	// unconditionally and updates overwrite it from the stored record, so
	// only the hub's spawn/rejoin stamp ever owns the value.
	PodGeneration   int64                     `json:"pod_generation,omitempty"`
	WipPatchBaseSHA string                    `json:"wip_patch_base_sha,omitempty"`
	ResourceSummary *sessions.ResourceSummary `json:"resource_summary,omitempty"`
	// PodRequests optionally carries the sandbox pod's total resource
	// requests (agent + sidecars) for reservation-based compute costing
	// (issue #913): future-proofing for gar Downward API reporting. Absent
	// for archives emitted before the field existed.
	PodRequests *sessions.PodRequests `json:"pod_requests,omitempty"`
}

// WIP patch caps. A rescued write-branch patch is expected to stay small; the
// compressed part is bounded at 5 MiB and its decompressed form at 32 MiB.
const (
	maxWipPatchBytes        = 5 << 20
	maxWipPatchDecompressed = 32 << 20

	// maxArchiveTranscriptUncompressed bounds the decompressed transcript of
	// an active archive resync: the transcript part must be a valid gzip
	// stream (it becomes the part-0 full-snapshot part whose uncompressed
	// byte length is recorded as LastOffset for the /events offset stream),
	// so a decompression cap is required to bound memory on a crafted part.
	maxArchiveTranscriptUncompressed = 256 << 20
)

// handleInternalArchive accepts fail-open multipart/form-data session archives
// posted by agentrunner (`metadata` JSON part + optional `transcript` gzip part
// + optional `patch` gzip part carrying a rescued WIP diff) authenticated with
// the shared SESSION_SINK_TOKEN bearer secret.
func (s *Server) handleInternalArchive(w http.ResponseWriter, r *http.Request) {
	if s.archiveSinkToken == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "archive sink not configured"})
		return
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.archiveSinkToken)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 64<<20)
	if err := r.ParseMultipartForm(16 << 20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid multipart form: " + err.Error()})
		return
	}
	defer func() {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
	}()

	metaFile, _, err := r.FormFile("metadata")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "missing metadata part"})
		return
	}
	defer func() { _ = metaFile.Close() }()
	metaBytes, err := io.ReadAll(io.LimitReader(metaFile, 4<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "read metadata: " + err.Error()})
		return
	}

	var in agentrunnerArchiveMetadata
	if err := json.Unmarshal(metaBytes, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid metadata json: " + err.Error()})
		return
	}
	sessionID := strings.TrimSpace(in.SessionID)
	if sessionID == "" {
		sessionID = strings.TrimSpace(r.Header.Get("X-Session-Id"))
	}
	if !safeArchiveSessionID.MatchString(sessionID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid or missing session_id"})
		return
	}

	kind := sessions.Kind(strings.TrimSpace(in.SessionKind))
	if kind == "" {
		kind = sessions.KindReview
	}

	isActiveUpdate := strings.EqualFold(strings.TrimSpace(in.Status), "active")

	now := time.Now().UTC().Format(time.RFC3339)
	startedAt := now
	if !in.StartedAt.IsZero() {
		startedAt = in.StartedAt.UTC().Format(time.RFC3339)
	}
	endedAt := now
	if !in.EndedAt.IsZero() {
		endedAt = in.EndedAt.UTC().Format(time.RFC3339)
	}
	endReason := in.EndReason
	if endReason == "" {
		endReason = "closed"
	}

	modelCfg := map[string]any{}
	if in.Provider != "" {
		modelCfg["provider"] = in.Provider
	}
	if in.Model != "" {
		modelCfg["modelId"] = in.Model
	}

	var transcriptBytes []byte
	if trFile, _, err := r.FormFile("transcript"); err == nil {
		defer func() { _ = trFile.Close() }()
		transcriptBytes, err = io.ReadAll(io.LimitReader(trFile, 60<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "read transcript: " + err.Error()})
			return
		}
	}

	// Optional rescued WIP diff (wip.patch.gz). The patch is best-effort: if
	// it is missing, unreadable, oversized, or not a valid gzip stream, it is
	// dropped cleanly and the transcript/metadata are still ingested.
	var patchBytes []byte
	var patchWarning string
	if pFile, _, pErr := r.FormFile("patch"); pErr == nil {
		defer func() { _ = pFile.Close() }()
		pBytes, err := io.ReadAll(io.LimitReader(pFile, maxWipPatchBytes+1))
		switch {
		case err != nil:
			patchWarning = "wip patch dropped: read error: " + err.Error()
		case len(pBytes) == 0:
			// Empty part: behave exactly like an absent patch.
		case len(pBytes) > maxWipPatchBytes:
			patchWarning = fmt.Sprintf("wip patch dropped: exceeds %d-byte cap (%d bytes)", maxWipPatchBytes, len(pBytes))
		default:
			if _, err := sessions.GunzipBytes(pBytes, maxWipPatchDecompressed); err != nil {
				patchWarning = "wip patch dropped: " + err.Error()
			} else {
				patchBytes = pBytes
			}
		}
	}

	// A pr_number-echoing issue_number is bogus (a PR can never be its own
	// linked issue); drop it so the bogus number is never persisted. An
	// absent (0) issue number is restored from any existing record below,
	// inside the locked section, before the record is saved.
	issueNumber := in.IssueNumber
	if issueNumber > 0 && issueNumber == in.PRNumber {
		issueNumber = 0
	}

	meta := &sessions.Metadata{
		HasWipPatch:   len(patchBytes) > 0,
		SessionID:     sessionID,
		SessionName:   in.SessionName,
		SessionKind:   kind,
		Status:        sessions.StatusClosed,
		Repo:          in.Repo,
		BaseRef:       in.BaseRef,
		HeadSHA:       in.HeadSHA,
		PRNumber:      in.PRNumber,
		IssueNumber:   issueNumber,
		RunID:         in.RunID,
		RunAttempt:    in.RunAttempt,
		Tag:           in.Tag,
		Mode:          in.Mode,
		Output:        in.Output,
		Verdict:       in.Verdict,
		Findings:      in.Findings,
		Turns:         in.Turns,
		ModelConfig:   modelCfg,
		StartedAt:     startedAt,
		UpdatedAt:     endedAt,
		EndedAt:       endedAt,
		EndReason:     endReason,
		Error:         in.Error,
		ExitCode:      in.ExitCode,
		Tokens:        sessions.TokensFromStats(in.Stats),
		ToolCalls:     sessions.ToolCallsFromStats(in.Stats),
		MessageCounts: sessions.MessageCountsFromStats(in.Stats),
		// Carried from the payload only so the fresh-path drop in the Update
		// closure below has a real value to drop (issue #939); see the field
		// comment on agentrunnerArchiveMetadata.
		PodGeneration: in.PodGeneration,
	}
	if len(patchBytes) > 0 {
		meta.WipPatchBaseSHA = strings.TrimSpace(in.WipPatchBaseSHA)
	}
	meta.ResourceSummary = in.ResourceSummary
	meta.PodRequests = in.PodRequests
	// Issue #913: archived automated sessions never pause — the whole
	// session lifetime is pod-running time. Derive ActiveSec from the
	// archive's StartedAt/EndedAt span on terminal updates when no
	// lifetime signal was recorded (ActiveSec == 0; the payload never
	// carries ActiveSec, and today's pod_requests shape has no lifetime
	// fields, so the derivation fires for every automated terminal
	// archive). Active updates keep their EndedAt unset, so they never
	// derive.
	if !isActiveUpdate && kind.IsAutomated() && meta.ActiveSec == 0 {
		if st, serr := time.Parse(time.RFC3339, startedAt); serr == nil {
			if en, eerr := time.Parse(time.RFC3339, endedAt); eerr == nil && en.After(st) {
				meta.ActiveSec = en.Sub(st).Seconds()
			}
		}
	}
	if isActiveUpdate {
		meta.Status = sessions.StatusActive
		meta.UpdatedAt = now
		meta.EndedAt = ""
		meta.EndReason = ""
		// A late "active" update can never carry a stale terminal outcome (a
		// late active update for a closed session is already rejected 409).
		meta.Error = ""
		meta.ExitCode = 0
	}

	// Board-cache resolution for the lazy Task mint below (issue #768),
	// hoisted OUT of the state.Update closure: on --role=web the lookup
	// loads the shared BoardCacheStore from the Postgres pool, and a board
	// load inside the Update transaction risks pgx pool starvation (the
	// transaction may hold while waiting for a connection every other
	// Update already holds). For a FRESH archive the mint inputs — repo,
	// issue number, PR number, and the #738 gate — are exactly the
	// pre-closure meta: every preservation branch inside the closure is
	// gated on existing != nil, so none of them can run on the fresh path.
	// Resolved only when the gate could fire; a non-fresh record simply
	// ignores it (the mint itself stays fresh-gated inside the closure).
	var lazyTaskCache archivedTaskCache
	if mayLazyStampTask(meta, kind) && (meta.IssueNumber > 0 || meta.PRNumber > 0) {
		lazyTaskCache = s.resolveArchivedTaskCache(r.Context(), meta.Repo, meta.IssueNumber, meta.PRNumber)
	}

	// Serialize the late-active check, the preservation reads, and the
	// transcript/patch writes against the rest of the finalize path (closed
	// archive updates and handleCloseSession) through the state layer's
	// Update lock: fn below runs under it, so a concurrent finalize cannot
	// commit between the check and the writes and leave a session with
	// status=active and a stale _closed key (or a _closed write silently
	// dropped). fn loads the existing record for itself, so the patch-
	// linkage preservation decision is atomic with the save and cannot
	// observe a pre-finalize state that a concurrent patch-bearing update
	// has already committed.
	var lateActive bool
	var badTranscript bool
	var fresh bool
	_, uerr := s.state.Update(r.Context(), sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			fresh = true
		}
		if len(patchBytes) == 0 && existing != nil && existing.HasWipPatch {
			// Preserve hub/archive-owned patch linkage across updates that omit the patch part.
			meta.HasWipPatch = true
			meta.WipPatchBaseSHA = existing.WipPatchBaseSHA
		}
		if meta.ResourceSummary.IsZero() && existing != nil && existing.ResourceSummary != nil {
			// Preserve the earlier roll-up across updates that omit the summary or
			// carry an explicit all-zero one (mirror mergeHubMetadata, which treats
			// an all-zero roll-up as absent).
			meta.ResourceSummary = existing.ResourceSummary
		}
		// Hub-owned issue linkage is authoritative: a bogus issue_number==pr_number
		// was dropped above (or an archive arrived without one), so an absent (0)
		// issue number must not detach a session from its existing issue linkage
		// (mirror mergeHubMetadata).
		if meta.IssueNumber == 0 && existing != nil && existing.IssueNumber > 0 {
			meta.IssueNumber = existing.IssueNumber
		}
		// Same invariant for the multi-draft issue_numbers list (mirror
		// mergeHubMetadata).
		if len(meta.IssueNumbers) == 0 && existing != nil && len(existing.IssueNumbers) > 0 {
			meta.IssueNumbers = existing.IssueNumbers
		}
		// Same invariant for the CI run linkage (issue #813): run_id/run_attempt
		// are stamped onto the session by the first archive that carries them,
		// and a re-archive payload omitting them must not revert the stored run
		// linkage (exact-attempt JobStore matching would silently drop the row).
		// A changed non-empty incoming run id means the session was
		// re-triggered as a new run: the stored attempt belongs to the old
		// run and must not be carried over (mirror mergeHubMetadata).
		runIDChanged := meta.RunID != "" && existing != nil && meta.RunID != existing.RunID
		if meta.RunID == "" && existing != nil && existing.RunID != "" {
			meta.RunID = existing.RunID
		}
		if meta.RunAttempt == 0 && existing != nil && existing.RunAttempt > 0 && !runIDChanged {
			meta.RunAttempt = existing.RunAttempt
		}
		// Same invariant for the repo-qualified issue_refs list (issue #399):
		// the agentrunner archive shape carries no issue_refs, so an archiving
		// planner must not lose its cross-repo draft cards (mirror
		// mergeHubMetadata and the IssueNumbers preservation above).
		if len(meta.IssueRefs) == 0 && existing != nil && len(existing.IssueRefs) > 0 {
			meta.IssueRefs = existing.IssueRefs
		}
		// Issue #913: the pod requests and active-lifetime ledger are
		// hub-owned across archive updates (mirror mergeHubMetadata): the
		// archive payload never carries ActiveSec/ResumedAt, and a re-archive
		// omitting pod_requests must not wipe the stamped requests. Same
		// invariant for PodGeneration (issue #923): the archive payload never
		// carries it, so an archive update must not reset the hub-stamped
		// generation to 0 — a dropped stamp would neuter the stale-generation
		// flush guard in handleInternalPutObject for the record. Issue #939
		// makes the invariant unconditional on the fresh path as well: a
		// first archive (existing == nil) must not seed the stamp from a
		// payload-supplied pod_generation either — mirror the SubmittedDrafts/
		// TaskID first-flush drops in handleInternalFlush — so only the hub's
		// spawn/rejoin stamp ever owns the value.
		if existing == nil {
			meta.PodGeneration = 0
		}
		if existing != nil {
			meta.PodGeneration = existing.PodGeneration
			if meta.PodRequests == nil {
				meta.PodRequests = existing.PodRequests
			}
			if meta.ActiveSec == 0 {
				meta.ActiveSec = existing.ActiveSec
			}
			if isActiveUpdate {
				if meta.ResumedAt == "" {
					meta.ResumedAt = existing.ResumedAt
				}
			} else {
				// Terminal record: the ResumedAt contract requires the open
				// pod interval to close on pause/close, so the preserved
				// interval must not dangle on it. Automated updates already
				// derived the full StartedAt..EndedAt span into ActiveSec
				// above, so the preserved interval is simply dropped; for
				// other kinds (no derivation ran) it is settled at EndedAt
				// first. In both cases a later settle (e.g. handleCloseSession
				// 's finalize branch, which has no already-closed guard) must
				// not accrue (now - ResumedAt) on top of a closed record.
				if !kind.IsAutomated() && existing.ResumedAt != "" {
					meta.ResumedAt = existing.ResumedAt
					if en, eerr := time.Parse(time.RFC3339, endedAt); eerr == nil {
						settleActiveInterval(meta, en)
					}
				}
				meta.ResumedAt = ""
			}
		}
		// Hub-owned planner draft-submission ledger (issue #594): written solely
		// by the hub in SubmitPlannerDrafts, so the ledger must be carried over
		// from the stored record on every archive update (final or active
		// resync) — mirroring mergeHubMetadata. Without this an archive update
		// silently wipes the ledger and a later !submit retry would re-create
		// the whole chain as duplicate issues. Overwrite unconditionally (nil
		// when the hub has none): an archive payload carrying a non-empty
		// submitted_drafts array must never seed or forge the ledger.
		meta.SubmittedDrafts = nil
		if existing != nil {
			meta.SubmittedDrafts = existing.SubmittedDrafts
		}
		// Same invariant for Repo (issue #487), and the repo-scope
		// authorization pin (mirror mergeHubMetadata's pinRepo): an archive
		// payload that carries no repo must not wipe the repo recorded at
		// session creation, and when --auth-repo-scope is active (enforceAuthz)
		// the archive payload must not re-home an existing session either, so
		// keep the hub-recorded repo unconditionally. With enforcement off, a
		// non-empty arriving repo still updates it.
		if (s.enforceAuthz || meta.Repo == "") && existing != nil {
			meta.Repo = existing.Repo
		}
		// Same invariant for hub-owned creator metadata (issue #583): Author
		// is stamped at session create/fork and must remain the hub's record
		// across archive updates (mirror mergeHubMetadata).
		if existing != nil {
			meta.Author = existing.Author
		}
		// A planner archive carrying a bare issue_number must also carry the
		// home-repo ref the board's refs-confirmation gate requires (issue
		// #399): once a session has any IssueRefs, an unconfirmed IssueNumber
		// is zeroed and the planner loses its card/flow edge. Mirrors the
		// settings "Link Issue" fix — append {homeRepo, meta.IssueNumber} when
		// no matching ref exists (only with a non-empty repo). The home repo
		// comes from the archive payload but falls back to the stored record,
		// matching the preservation logic above (the issue-#97 empty/typo'd
		// seed case can leave meta.Repo empty while existing.Repo is known).
		archiveRepo := strings.TrimSpace(meta.Repo)
		if archiveRepo == "" && existing != nil {
			archiveRepo = strings.TrimSpace(existing.Repo)
		}
		if kind == sessions.KindPlanner && meta.IssueNumber > 0 && archiveRepo != "" {
			homeRepo := archiveRepo
			dup := false
			for _, ref := range meta.IssueRefs {
				if ref.Number == meta.IssueNumber && strings.EqualFold(strings.TrimSpace(ref.Repo), homeRepo) {
					dup = true
					break
				}
			}
			if !dup {
				meta.IssueRefs = append(meta.IssueRefs, sessions.IssueRef{Repo: homeRepo, Number: meta.IssueNumber})
			}
		}
		// Fork lineage is hub-owned and must survive archive updates that omit
		// it (the agentrunner metadata shape carries no forked_from; mirror
		// mergeHubMetadata and the IssueNumber preservation above). Without this
		// a fork's lineage is wiped by its own archive update and the board
		// can no longer tell that a source session's WIP patch was consumed by
		// the fork (issue #227).
		if meta.ForkedFrom == "" && existing != nil && existing.ForkedFrom != "" {
			meta.ForkedFrom = existing.ForkedFrom
		}

		// Task linkage (issue #730): the record-creation branch stamps TaskID
		// from the (repo, issue) reverse lookup — the CI runner's archive is
		// the only production path that creates issue-linked solve/review
		// records. Re-archives carry no task linkage of their own: when the
		// payload's (repo, issue) pair differs from the stored record — either
		// issue_number changed, or the repo was re-homed (issue numbers are
		// per-repo, so a re-home invalidates the stamp even with the same
		// issue_number; mirrors the settings path's repoRetargeted handling) —
		// re-derive the stamp; otherwise restore an empty TaskID from the
		// stored record (mirror IssueNumber above) rather than re-deriving on
		// every update.
		if fresh {
			if meta.TaskID == "" {
				// ok=false (transient task-store failure) leaves the stamp empty;
				// there is no stored record to preserve on record creation.
				if id, ok := s.resolveTaskIDForIssue(r.Context(), archiveRepo, meta.IssueNumber); ok {
					meta.TaskID = id
				}
			}
			// Lazy Task creation (issue #768): the CI runner's archive is the
			// only production path that creates externally-filed issue/PR-linked
			// records, and no Task row owns such a pair yet — mint one (issue-
			// keyed solving, or PR-keyed in_review for PR-only work) so the work
			// gets lifecycle tracking, then stamp per the #738 rule (mayLazyStampTask:
			// planner and multi-issue sessions excluded — stamping either would
			// pick an arbitrary child). ensureTaskForPair is fail-closed: a
			// task-store hiccup never fakes a miss and double-creates.
			if mayLazyStampTask(meta, kind) {
				// Attribution (issue #873): the archived session's Author is the
				// resolved creator on every creation path — proxy-headers
				// principal for browser sessions, LookupBySlack/static-map
				// login for Slack — so the minted row carries it even when the
				// session bypasses the planner pipeline. "" keeps the sentinel.
				if id, ok := s.ensureTaskForArchivedSession(r.Context(), archiveRepo, meta.IssueNumber, meta.PRNumber, lazyTaskCache, meta.Author); ok {
					meta.TaskID = id
				}
			}
		} else if existing != nil {
			if meta.IssueNumber != existing.IssueNumber ||
				(archiveRepo != "" && !strings.EqualFold(archiveRepo, strings.TrimSpace(existing.Repo))) {
				if id, ok := s.resolveTaskIDForIssue(r.Context(), archiveRepo, meta.IssueNumber); ok {
					meta.TaskID = id
				} else {
					// Transient task-store failure: keep the stored stamp rather
					// than clear a good value (fail-open only on genuine misses,
					// where ok is true with an empty id — clearing those is the
					// intended retarget semantics).
					meta.TaskID = existing.TaskID
				}
			} else if meta.TaskID == "" {
				meta.TaskID = existing.TaskID
			}
		}

		// The hub-owned auto-rerun claim (issue #556) is sticky: the archive
		// payload never carries it, and a re-finalize must not clear it so a
		// repeated terminal upload cannot re-arm the rerun.
		if existing != nil && existing.AutoRerunAt != "" {
			meta.AutoRerunAt = existing.AutoRerunAt
		}

		// The hub-owned wave wrap-up stamp (issue #778) is sticky the same
		// way: the archive payload never carries it, so a terminal upload
		// must not clear the at-most-once guard.
		if existing != nil && existing.WaveWrapUpAt != "" {
			meta.WaveWrapUpAt = existing.WaveWrapUpAt
		}

		// Hub-owned egress denial/escalation fields (issue #362/#363) are
		// authoritative: recordEgressDenials and clearEgressEscalationRef
		// write them, and the archive payload carries none of them, so the
		// terminal archive upload must not silently drop them (mirror
		// mergeHubMetadata). Without this, the sticky LastEgressEscalationRef
		// stamping a decided "approved — retry now" / "denied" outcome
		// vanishes exactly when the run finishes.
		if existing != nil {
			meta.EgressDenied = existing.EgressDenied
			meta.EgressDeniedHost = existing.EgressDeniedHost
			meta.EgressEscalationRef = existing.EgressEscalationRef
			meta.LastEgressEscalationRef = existing.LastEgressEscalationRef
		}

		// The archive-reported terminal outcome must survive update parts that
		// omit it: an empty error / zero exit code is "not reported here", not
		// "clear the recorded failure" (mirror the ForkedFrom preservation and
		// mergeHubMetadata). Skipped for active updates, which deliberately
		// clear the outcome above.
		if !isActiveUpdate {
			if meta.Error == "" && existing != nil && existing.Error != "" {
				meta.Error = existing.Error
			}
			if meta.ExitCode == 0 && existing != nil && existing.ExitCode != 0 {
				meta.ExitCode = existing.ExitCode
			}
		}

		// Late out-of-order "active" updates must never regress a finalized
		// (closed) session back to active. The check runs under the Update
		// lock so a concurrent finalize cannot commit between the check and
		// the writes below; the fn error aborts the update with no save and
		// no writes.
		if isActiveUpdate && existing != nil && existing.Status == sessions.StatusClosed {
			lateActive = true
			return nil, errLateActiveClosed
		}

		if len(transcriptBytes) > 0 && isActiveUpdate {
			// Active resync: the transcript is the full snapshot of the
			// uncompressed stream, so it becomes the part-0 full-snapshot part
			// (not compacted.jsonl.gz, which ReadRawJSONL prefers and which
			// would shadow/shatter the part stream the /events endpoint keeps
			// appending to). LastOffset is recorded as the uncompressed byte
			// length so subsequent /events chunks line up (mirror the fork
			// path's LastOffset). Stale pre-resync parts and any stale
			// compacted.jsonl.gz are deleted so reads see exactly the snapshot
			// plus later appends, with no duplication.
			raw, err := sessions.GunzipBytes(transcriptBytes, maxArchiveTranscriptUncompressed)
			if err != nil {
				badTranscript = true
				return nil, fmt.Errorf("invalid transcript part: %w", err)
			}
			if err := s.store.Put(r.Context(), sessions.PartKey(sessionID, 0), transcriptBytes, sessions.PartContentType); err != nil {
				return nil, err
			}
			keys, err := s.store.List(r.Context(), sessions.PartsPrefix(sessionID))
			if err != nil {
				return nil, err
			}
			for _, k := range keys {
				if k == sessions.PartKey(sessionID, 0) {
					continue
				}
				if err := s.store.Delete(r.Context(), k); err != nil {
					return nil, err
				}
			}
			if err := s.store.Delete(r.Context(), sessions.CompactedKey(sessionID)); err != nil {
				return nil, err
			}
			meta.LastOffset = int64(len(raw))
			meta.PartCount = 1
		} else if len(transcriptBytes) > 0 {
			// Closed (terminal) update: unchanged compacted write, plus part-
			// stream teardown: the shadowed part objects are deleted so the
			// closed session settles to exactly one transcript object
			// (compacted.jsonl.gz) instead of paying permanent 2x storage.
			if err := s.store.Put(r.Context(), sessions.CompactedKey(sessionID), transcriptBytes, sessions.PartContentType); err != nil {
				return nil, err
			}
			if err := deletePartStream(r.Context(), s.store, sessionID); err != nil {
				return nil, err
			}
			meta.PartCount = 1
		} else if !isActiveUpdate && existing != nil {
			// Closed update without a transcript part: compact the existing
			// part stream into compacted.jsonl.gz once (ComposeSession) and
			// delete the parts, so the O(N)-GET read path does not persist
			// after close. Without this the closed session keeps its N shadowed
			// parts forever and ClosedReport.PartCount (always 1 here) stops
			// reflecting the objects actually retained.
			compactedStream, err := compactClosedStream(r.Context(), s.store, sessionID)
			if err != nil {
				return nil, err
			}
			if compactedStream {
				meta.PartCount = 1
			}
		} else if isActiveUpdate && existing != nil {
			// An active update without a transcript part must not reset the
			// /events offset stream: preserve the recorded stream position.
			meta.LastOffset = existing.LastOffset
			meta.PartCount = existing.PartCount
		}

		if len(patchBytes) > 0 {
			if err := s.store.Put(r.Context(), sessions.WipPatchKey(sessionID), patchBytes, sessions.PartContentType); err != nil {
				log.Printf("archive %s: failed to store wip patch: %v", sessionID, err)
				patchWarning = "wip patch dropped: store error: " + err.Error()
				meta.HasWipPatch = false
				meta.WipPatchBaseSHA = ""
				// The previously stored wip.patch.gz (if any) remains in the store
				// and is still served by the store-direct GET/MCP paths, so preserve
				// the existing linkage rather than clearing it.
				if existing != nil && existing.HasWipPatch {
					meta.HasWipPatch = true
					meta.WipPatchBaseSHA = existing.WipPatchBaseSHA
				}
			}
		}
		return meta, nil
	})
	if uerr != nil {
		if lateActive {
			writeJSON(w, http.StatusConflict, map[string]any{
				"success":   false,
				"error":     "session is already closed; ignoring late active update",
				"sessionId": sessionID,
			})
			return
		}
		if badTranscript {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": uerr.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": uerr.Error()})
		return
	}

	if !isActiveUpdate {
		rep := sessions.ClosedReport{
			Status:    "ok",
			PartCount: meta.PartCount,
		}
		cb, _ := json.Marshal(rep)
		if err := s.store.Put(r.Context(), sessions.ClosedKey(sessionID), cb, sessions.JSONContentType); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
	}

	s.broadcastSessionUpdate(meta)
	// JobStore enrichment (issue #794): stamp the workflow-run job row for
	// this session (session linkage + verdict) when the JobStore is
	// configured. Terminal uploads only — an active resync has no final
	// outcome yet.
	if !isActiveUpdate {
		s.enrichArchivedSessionJob(r.Context(), meta)
	}
	// Solve-started hook (issue #551): /internal/archive is the only
	// production path that creates records for issue-linked write-branch
	// (CI solve) sessions — the sink token is not accepted on the
	// metadata.json PUT path, and no hub-spawned path creates a
	// write-branch record — so the first archive that creates the record
	// (whether an active resync or the final terminal upload) is where
	// "solve started" is announced. Re-archives of a known session never
	// re-emit (fresh is only set when the state layer saw no prior record).
	if fresh && meta.SessionKind == sessions.KindWriteBranch && meta.IssueNumber > 0 {
		s.publishSolveStarted(meta)
	}
	// Auto-rerun hook (issue #556): hand the finalized metadata to the
	// fire-and-forget evaluator. The hook never blocks or fails the archive
	// response, and is a no-op when the feature is disabled or the session is
	// not a configured hard-failed automated kind.
	s.maybeAutoRerun(meta)
	resp := map[string]any{
		"success":   true,
		"sessionId": sessionID,
		"status":    meta.Status,
	}
	if patchWarning != "" {
		resp["warning"] = patchWarning
	}
	writeJSON(w, http.StatusOK, resp)
}
