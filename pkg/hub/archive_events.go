package hub

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Per-chunk caps for the incremental events ingest endpoint. A single chunk
// delta is far smaller than a full transcript snapshot, so the caps sit well
// below the /internal/archive 64 MiB snapshot budget.
const (
	maxEventsBodyBytes         = 64 << 20
	maxEventsDeltaCompressed   = 8 << 20
	maxEventsDeltaDecompressed = 32 << 20
)

// archiveEventsPayload is the body of POST /internal/sessions/{id}/events. It
// embeds agentrunnerArchiveMetadata so the initial-session fields (carried
// when seq == 0) and the optional turns/stats/resource_summary updates share
// the /internal/archive metadata shape. Seq is the monotonic chunk index
// (>= 0); Offset is an accepted alias for the same ordering value. Delta
// carries the new JSONL transcript lines, raw or gzipped.
type archiveEventsPayload struct {
	agentrunnerArchiveMetadata
	Seq    *int64 `json:"seq,omitempty"`
	Offset *int64 `json:"offset,omitempty"`
	Delta  string `json:"delta,omitempty"`
}

// decodeEventsDelta normalizes a raw events delta: gzip-framed input is
// decompressed (bounded), otherwise the bytes are returned as-is.
func decodeEventsDelta(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > maxEventsDeltaCompressed {
		return nil, fmt.Errorf("delta exceeds %d-byte cap", maxEventsDeltaCompressed)
	}
	if bytes.HasPrefix(raw, []byte{0x1f, 0x8b}) {
		return sessions.GunzipBytes(raw, maxEventsDeltaDecompressed)
	}
	return raw, nil
}

// handleInternalSessionEvents accepts incremental CI transcript chunks posted
// by agentrunnerd: each chunk is stored as an immutable numbered part
// (sessions/<id>/parts/part-<12-digit-seq>.jsonl.gz, idempotent per seq) and
// the metadata is updated atomically under the state layer's Update lock, so
// sessions.ReadRawJSONL stitches chunks in key order without any
// compacted.jsonl.gz. Final status="closed" finalization stays on POST
// /internal/archive (unchanged); a chunk for a closed session is rejected
// 409. Authenticated with the shared SESSION_SINK_TOKEN bearer secret,
// mirroring handleInternalArchive.
func (s *Server) handleInternalSessionEvents(w http.ResponseWriter, r *http.Request) {
	if s.archiveSinkToken == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "archive sink not configured"})
		return
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.archiveSinkToken)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
		return
	}
	sessionID := r.PathValue("id")
	if !safeArchiveSessionID.MatchString(sessionID) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid session id"})
		return
	}

	var in archiveEventsPayload
	var deltaRaw []byte
	r.Body = http.MaxBytesReader(w, r.Body, maxEventsBodyBytes)
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		if err := r.ParseMultipartForm(16 << 20); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid multipart form: " + err.Error()})
			return
		}
		defer func() {
			if r.MultipartForm != nil {
				_ = r.MultipartForm.RemoveAll()
			}
		}()
		for _, name := range []string{"metadata", "meta"} {
			f, _, err := r.FormFile(name)
			if err != nil {
				continue
			}
			metaBytes, _ := io.ReadAll(io.LimitReader(f, 4<<20))
			_ = f.Close()
			if err := json.Unmarshal(metaBytes, &in); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid metadata json: " + err.Error()})
				return
			}
			break
		}
		if f, _, err := r.FormFile("delta"); err == nil {
			deltaRaw, _ = io.ReadAll(io.LimitReader(f, maxEventsDeltaCompressed+1))
			_ = f.Close()
		} else if v := r.FormValue("delta"); v != "" {
			deltaRaw = []byte(v)
		}
	} else {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "read body: " + err.Error()})
			return
		}
		if err := json.Unmarshal(body, &in); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid json body: " + err.Error()})
			return
		}
		deltaRaw = []byte(in.Delta)
	}

	// Ordering value: seq, with offset as an accepted alias. Negative values
	// are rejected so they can never masquerade as a valid part key.
	seq := int64(0)
	if in.Seq != nil {
		seq = *in.Seq
	} else if in.Offset != nil {
		seq = *in.Offset
	}
	if seq < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "seq must be >= 0"})
		return
	}
	delta, err := decodeEventsDelta(deltaRaw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid delta: " + err.Error()})
		return
	}

	now := time.Now().UTC().Format(time.RFC3339)
	startedAt := ""
	if !in.StartedAt.IsZero() {
		startedAt = in.StartedAt.UTC().Format(time.RFC3339)
	}
	kind := sessions.Kind(strings.TrimSpace(in.SessionKind))
	// A pr_number-echoing issue_number is bogus (mirror handleInternalArchive).
	issueNumber := in.IssueNumber
	if issueNumber > 0 && issueNumber == in.PRNumber {
		issueNumber = 0
	}
	// putPart stores one chunk delta as an immutable gzip part; the unique
	// per-seq key makes retries idempotent.
	putPart := func() error {
		if len(delta) == 0 {
			return nil
		}
		gz, err := sessions.GzipBytes(delta)
		if err != nil {
			return err
		}
		return s.store.Put(r.Context(), sessions.PartKey(sessionID, seq), gz, sessions.PartContentType)
	}

	var conflict bool
	meta, uerr := s.state.Update(r.Context(), sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		// A late chunk must never resurrect a finalized session (mirror
		// errLateActiveClosed): reject with 409, no writes.
		if existing != nil && existing.Status == sessions.StatusClosed {
			conflict = true
			return nil, errLateActiveClosed
		}
		created := existing == nil
		meta := existing
		if created {
			// A seq == 0 chunk creates the record when absent.
			meta = &sessions.Metadata{SessionID: sessionID}
		}
		// Monotonicity guard: a chunk whose seq is not past the last recorded
		// one is a replay or out-of-order duplicate; the part write is
		// skipped and LastOffset/PartCount never decrease or duplicate.
		replay := !created && seq <= existing.LastOffset
		if !replay {
			if err := putPart(); err != nil {
				return nil, err
			}
			meta.LastOffset = seq
			meta.PartCount++
		}
		// Initial session fields are carried on the seq == 0 chunk (or the
		// creating chunk); fill absent values without clearing recorded ones
		// (mirror mergeHubMetadata preservation; hub-owned issue/fork linkage
		// is never touched here).
		if created || seq == 0 {
			fill := func(dst *string, v string) {
				if v != "" && *dst == "" {
					*dst = v
				}
			}
			fill(&meta.SessionName, in.SessionName)
			fill(&meta.Repo, in.Repo)
			fill(&meta.BaseRef, in.BaseRef)
			fill(&meta.HeadSHA, in.HeadSHA)
			fill(&meta.RunID, in.RunID)
			fill(&meta.Tag, in.Tag)
			fill(&meta.StartedAt, startedAt)
			if kind != "" && meta.SessionKind == "" {
				meta.SessionKind = kind
			}
			if in.PRNumber > 0 && meta.PRNumber == 0 {
				meta.PRNumber = in.PRNumber
			}
			if issueNumber > 0 {
				meta.IssueNumber = issueNumber
			}
			if in.Provider != "" || in.Model != "" {
				if meta.ModelConfig == nil {
					meta.ModelConfig = map[string]any{}
				}
				if in.Provider != "" {
					meta.ModelConfig["provider"] = in.Provider
				}
				if in.Model != "" {
					meta.ModelConfig["modelId"] = in.Model
				}
			}
		}
		// Optional incremental metadata updates: absent/zero values mean "not
		// reported here" and never clear recorded state (an all-zero
		// resource_summary preserves the prior roll-up, mirror the archive).
		if in.Turns > 0 {
			meta.Turns = in.Turns
		}
		if len(in.Stats) > 0 {
			meta.Tokens = sessions.TokensFromStats(in.Stats)
			meta.ToolCalls = sessions.ToolCallsFromStats(in.Stats)
			meta.MessageCounts = sessions.MessageCountsFromStats(in.Stats)
		}
		if !in.ResourceSummary.IsZero() {
			meta.ResourceSummary = in.ResourceSummary
		}
		// Status transitions are additive, not resets: a late CI chunk (or a
		// replay/fill) must not resurrect hub-owned paused / needs-attention
		// records (mirror mergeHubMetadata's needs-attention preservation;
		// closed is already rejected above). Only creating chunks or records
		// that are already empty/active are set to active.
		if created || meta.Status == "" || meta.Status == sessions.StatusActive {
			meta.Status = sessions.StatusActive
		}
		meta.UpdatedAt = now
		return meta, nil
	})
	if uerr != nil {
		if conflict {
			writeJSON(w, http.StatusConflict, map[string]any{
				"success":   false,
				"error":     "session is already closed; ignoring late events chunk",
				"sessionId": sessionID,
			})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": uerr.Error()})
		return
	}

	s.broadcastSessionUpdate(meta)
	writeJSON(w, http.StatusOK, map[string]any{
		"success":    true,
		"sessionId":  sessionID,
		"seq":        seq,
		"status":     meta.Status,
		"lastOffset": meta.LastOffset,
		"partCount":  meta.PartCount,
	})
}
