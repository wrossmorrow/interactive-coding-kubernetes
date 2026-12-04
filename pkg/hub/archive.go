package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

var safeArchiveSessionID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// agentrunnerArchiveMetadata mirrors agentrunner/pkg/review.SessionArchiveMetadata.
type agentrunnerArchiveMetadata struct {
	SessionID       string                    `json:"session_id"`
	SessionKind     string                    `json:"session_kind"`
	SessionName     string                    `json:"session_name"`
	Repo            string                    `json:"repo,omitempty"`
	PRNumber        int                       `json:"pr_number,omitempty"`
	IssueNumber     int                       `json:"issue_number,omitempty"`
	RunID           string                    `json:"run_id,omitempty"`
	HeadSHA         string                    `json:"head_sha,omitempty"`
	BaseRef         string                    `json:"base_ref,omitempty"`
	Tag             string                    `json:"tag,omitempty"`
	Provider        string                    `json:"provider,omitempty"`
	Model           string                    `json:"model,omitempty"`
	Mode            string                    `json:"mode,omitempty"`
	Output          string                    `json:"output,omitempty"`
	Verdict         string                    `json:"verdict,omitempty"`
	Findings        int                       `json:"findings"`
	Turns           int                       `json:"turns"`
	EndReason       string                    `json:"end_reason"`
	Status          string                    `json:"status,omitempty"`
	StartedAt       time.Time                 `json:"started_at"`
	EndedAt         time.Time                 `json:"ended_at"`
	Stats           map[string]any            `json:"stats,omitempty"`
	WipPatchBaseSHA string                    `json:"wip_patch_base_sha,omitempty"`
	ResourceSummary *sessions.ResourceSummary `json:"resource_summary,omitempty"`
}

// WIP patch caps. A rescued write-branch patch is expected to stay small; the
// compressed part is bounded at 5 MiB and its decompressed form at 32 MiB.
const (
	maxWipPatchBytes        = 5 << 20
	maxWipPatchDecompressed = 32 << 20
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
		Tokens:        sessions.TokensFromStats(in.Stats),
		ToolCalls:     sessions.ToolCallsFromStats(in.Stats),
		MessageCounts: sessions.MessageCountsFromStats(in.Stats),
	}
	if len(patchBytes) > 0 {
		meta.WipPatchBaseSHA = strings.TrimSpace(in.WipPatchBaseSHA)
	}
	meta.ResourceSummary = in.ResourceSummary
	if isActiveUpdate {
		meta.Status = sessions.StatusActive
		meta.UpdatedAt = now
		meta.EndedAt = ""
		meta.EndReason = ""
	}

	// Serialize the late-active check, the transcript/metadata/_closed writes
	// and the broadcast against the rest of the finalize path (closed archive
	// updates and handleCloseSession) via the same metaMu used everywhere
	// else in this package. Without it a concurrent finalize can commit
	// between the check and the save, leaving a session with status=active
	// and a stale _closed key (or a _closed write silently dropped).
	s.metaMu.Lock()
	defer s.metaMu.Unlock()

	// Load the existing record inside the locked region (the same pattern
	// mergeHubMetadata uses) so the patch-linkage preservation decision is
	// atomic with the save below and cannot observe a pre-finalize state that
	// a concurrent patch-bearing update has already committed.
	var existingMeta *sessions.Metadata
	if existing, err := s.loadMetadata(r.Context(), sessionID); err == nil && existing != nil {
		existingMeta = existing
	}
	if len(patchBytes) == 0 && existingMeta != nil && existingMeta.HasWipPatch {
		// Preserve hub/archive-owned patch linkage across updates that omit the patch part.
		meta.HasWipPatch = true
		meta.WipPatchBaseSHA = existingMeta.WipPatchBaseSHA
	}
	if meta.ResourceSummary.IsZero() && existingMeta != nil && existingMeta.ResourceSummary != nil {
		// Preserve the earlier roll-up across updates that omit the summary or
		// carry an explicit all-zero one (mirror mergeHubMetadata, which treats
		// an all-zero roll-up as absent).
		meta.ResourceSummary = existingMeta.ResourceSummary
	}
	// Hub-owned issue linkage is authoritative: a bogus issue_number==pr_number
	// was dropped above (or an archive arrived without one), so an absent (0)
	// issue number must not detach a session from its existing issue linkage
	// (mirror mergeHubMetadata).
	if meta.IssueNumber == 0 && existingMeta != nil && existingMeta.IssueNumber > 0 {
		meta.IssueNumber = existingMeta.IssueNumber
	}
	// Same invariant for the multi-draft issue_numbers list (mirror
	// mergeHubMetadata).
	if len(meta.IssueNumbers) == 0 && existingMeta != nil && len(existingMeta.IssueNumbers) > 0 {
		meta.IssueNumbers = existingMeta.IssueNumbers
	}

	// Late out-of-order "active" updates must never regress a finalized
	// (closed) session back to active. The check runs under metaMu so a
	// concurrent finalize cannot commit between the check and the writes
	// below.
	if isActiveUpdate {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		existing, err := s.loadMetadata(ctx, sessionID)
		cancel()
		if err == nil && existing != nil && existing.Status == sessions.StatusClosed {
			writeJSON(w, http.StatusConflict, map[string]any{
				"success":   false,
				"error":     "session is already closed; ignoring late active update",
				"sessionId": sessionID,
			})
			return
		}
	}

	if len(transcriptBytes) > 0 {
		if err := s.store.Put(r.Context(), sessions.CompactedKey(sessionID), transcriptBytes, sessions.PartContentType); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
			return
		}
		meta.PartCount = 1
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
			if existingMeta != nil && existingMeta.HasWipPatch {
				meta.HasWipPatch = true
				meta.WipPatchBaseSHA = existingMeta.WipPatchBaseSHA
			}
		}
	}

	if err := s.saveMetadata(r.Context(), meta); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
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
