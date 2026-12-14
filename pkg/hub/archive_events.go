package hub

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/egressdetect"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Cap for the (decompressed) events request body: one JSONL chunk delta is
// far smaller than a full transcript snapshot, so 8 MiB sits well below the
// /internal/archive snapshot budget.
const maxEventsRequestBytes = 8 << 20

// DefaultEventsMaxTranscriptBytes is the cumulative uncompressed transcript
// cap for POST /internal/sessions/{id}/events when
// Config.EventsMaxTranscriptBytes is unset. It must stay <= the 60 MiB
// /internal/archive transcript-part cap so the 413 -> full archive resync
// fallback is always feasible near the cap.
const DefaultEventsMaxTranscriptBytes = int64(60) << 20

// maxPartScanDecompressed caps the transcript part the hub will egress-scan
// after gunzip (daemon part uploads). Parts above the cap are simply not
// scanned (fail-open); the egress-detection pass never gates an upload.
const maxPartScanDecompressed = int64(8) << 20

// DefaultEventsCompactPartEvery bounds the /events part-stream growth for
// active CI sessions: once the sequential part count reaches a multiple of
// this threshold, the hub composes all existing parts into a new base part
// and deletes the consumed ones (under the state-layer Update lock,
// preserving LastOffset), so read cost stays bounded instead of growing
// linearly with the active session's chunk count. Config.EventsCompactPartEvery
// overrides it; a negative value disables active compaction entirely.
const DefaultEventsCompactPartEvery = 128

// Sentinel errors aborting the state-layer Update fn in
// handleInternalSessionEvents: an fn error means no save and no part writes,
// and the handler maps each sentinel to its wire status.
var (
	errEventsNotFound       = errors.New("session not found")
	errEventsGap            = errors.New("offset gap: client must resync")
	errEventsBadChunk       = errors.New("chunk contains an invalid JSONL line")
	errEventsTranscriptFull = errors.New("cumulative transcript cap reached")
)

// eventsChunkRequest is the body of POST /internal/sessions/{id}/events
// (github-agent-runner v0.2.4 wire contract). Offset is the byte offset of
// the chunk within the uncompressed transcript stream; Chunk holds raw JSONL
// transcript lines. Turns/ResourceSummary are optional forward-only metadata
// bumps.
type eventsChunkRequest struct {
	Offset          int64                     `json:"offset"`
	Turns           int                       `json:"turns,omitempty"`
	ResourceSummary *sessions.ResourceSummary `json:"resource_summary,omitempty"`
	Chunk           string                    `json:"chunk"`
}

// validateEventsJSONL rejects a chunk whose non-empty lines are not all valid
// JSON (JSONL validity). Blank lines (including a single trailing newline)
// are allowed.
func validateEventsJSONL(chunk []byte) error {
	for _, line := range bytes.Split(chunk, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if !json.Valid(line) {
			return errEventsBadChunk
		}
	}
	return nil
}

// handleInternalSessionEvents accepts incremental CI transcript chunks posted
// by agentrunnerd (github-agent-runner v0.2.4 contract): each chunk is
// appended as an immutable numbered part (sessions/<id>/parts/part-<12-digit-
// count>.jsonl.gz, the part number being the sequential part count) and the
// metadata (LastOffset, PartCount, forward-only Turns/ResourceSummary) is
// updated atomically under the state layer's Update lock, so
// sessions.ReadRawJSONL stitches chunks in key order. When the part count
// reaches a multiple of Config.EventsCompactPartEvery, the stream is
// size-triggered-compacted into a single base part (consumed parts deleted,
// LastOffset preserved), so active sessions cannot accumulate unbounded part
// counts. The endpoint never
// creates session records: an unknown id is 404 and the client falls back to
// POST /internal/archive initialization. Chunks for a closed session are an
// idempotent 200 no-op (never reopened); a gap (offset > LastOffset) is 409
// with expected_offset so the client resyncs via /internal/archive; a chunk
// that would push the cumulative transcript past Config.EventsMaxTranscriptBytes
// is 413 for the same fallback. Authenticated with the shared
// SESSION_SINK_TOKEN bearer secret, mirroring handleInternalArchive.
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
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid session id"})
		return
	}

	// Optional Content-Encoding: gzip on the request body; the cap applies to
	// the decompressed body.
	var body io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gr, err := gzip.NewReader(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid gzip body: " + err.Error()})
			return
		}
		defer func() { _ = gr.Close() }()
		body = gr
	}
	raw, err := io.ReadAll(io.LimitReader(body, maxEventsRequestBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read body: " + err.Error()})
		return
	}
	if int64(len(raw)) > maxEventsRequestBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": fmt.Sprintf("body exceeds %d-byte cap", maxEventsRequestBytes)})
		return
	}
	var req eventsChunkRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json body: " + err.Error()})
		return
	}

	now := time.Now().UTC().Format(time.RFC3339)
	maxBytes := s.eventsMaxTranscriptBytes

	var (
		notFound    bool
		gap         bool
		gapExpected int64
		badChunk    bool
		full        bool
		appended    bool
		respOffset  int64
	)
	meta, uerr := s.state.Update(r.Context(), sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			// The endpoint never creates records: the client falls back to
			// POST /internal/archive initialization.
			notFound = true
			return nil, errEventsNotFound
		}
		if existing.Status == sessions.StatusClosed {
			// Idempotent no-op: never reopens a finalized session.
			respOffset = existing.LastOffset
			return nil, nil
		}
		if req.Offset > existing.LastOffset {
			gap = true
			gapExpected = existing.LastOffset
			return nil, errEventsGap
		}
		// Forward-only metadata bumps shared by the replay, tick, and append
		// paths: an absent/zero turns or an all-zero/absent roll-up never
		// clears recorded state (mergeHubMetadata convention).
		bump := func(m *sessions.Metadata) {
			if req.Turns > m.Turns {
				m.Turns = req.Turns
			}
			if req.ResourceSummary != nil && !req.ResourceSummary.IsZero() {
				m.ResourceSummary = req.ResourceSummary
			}
			m.UpdatedAt = now
		}
		if req.Offset < existing.LastOffset {
			// Replay: no part write; LastOffset/PartCount never decrease.
			bump(existing)
			respOffset = existing.LastOffset
			return existing, nil
		}
		// req.Offset == existing.LastOffset.
		if req.Chunk == "" {
			// Metadata-only tick.
			bump(existing)
			respOffset = existing.LastOffset
			return existing, nil
		}
		chunk := []byte(req.Chunk)
		if err := validateEventsJSONL(chunk); err != nil {
			badChunk = true
			return nil, err
		}
		if existing.LastOffset+int64(len(chunk)) > maxBytes {
			full = true
			return nil, errEventsTranscriptFull
		}
		gz, err := sessions.GzipBytes(chunk)
		if err != nil {
			return nil, err
		}
		// Immutable part at the sequential part count (not a byte offset — a
		// distinct numbering domain from the pi-sessiond daemon path, which
		// cannot coexist for the same CI session; ReadRawJSONL stitches by
		// key order regardless). A unique key per chunk makes retries
		// idempotent with no same-key overwrite contention.
		if err := s.store.Put(r.Context(), sessions.PartKey(sessionID, existing.PartCount), gz, sessions.PartContentType); err != nil {
			return nil, err
		}
		existing.LastOffset += int64(len(chunk))
		existing.PartCount++
		appended = true
		if every := s.eventsCompactPartEvery; every > 0 && existing.PartCount%int64(every) == 0 {
			// Size-triggered active compaction: fold the whole part stream into
			// one new base part and delete the consumed parts, so an active CI
			// session cannot accumulate unbounded part counts (and the
			// ReadRawJSONL read cost stays bounded). LastOffset is preserved so
			// the /events offset contract and subsequent appends are unaffected;
			// PartCount continues from the base part's key (the base carries all
			// prior content, so reads stitch it before later appends with no
			// duplication or gap). Compose runs before the deletes; any error
			// aborts the update (no save), mirroring the active-resync path.
			if err := compactPartStream(r.Context(), s.store, sessionID, existing.PartCount); err != nil {
				return nil, err
			}
			existing.PartCount++
		}
		bump(existing)
		respOffset = existing.LastOffset
		return existing, nil
	})
	if uerr != nil {
		switch {
		case notFound:
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "session not found"})
		case gap:
			writeJSON(w, http.StatusConflict, map[string]any{
				"expected_offset": gapExpected,
				"error":           "offset gap; resync via POST /internal/archive",
			})
		case badChunk:
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "chunk contains an invalid JSONL line"})
		case full:
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
				"error": fmt.Sprintf("cumulative transcript would exceed %d-byte cap; resync via POST /internal/archive", maxBytes),
			})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": uerr.Error()})
		}
		return
	}
	if meta != nil {
		s.broadcastSessionUpdate(meta)
	}
	if appended {
		// Issue #362: egress-denial detection on the freshly appended chunk
		// (scan on ingest, fail-open; never affects the offset contract).
		s.recordEgressDenials(r.Context(), sessionID, req.Chunk)
	}
	writeJSON(w, http.StatusOK, map[string]any{"next_offset": respOffset})
}

// recordEgressDenials runs the egress-detection pass (pkg/hub/egressdetect)
// over transcript text and, for each denial, publishes a structured
// "egress_denied" hub event (the SSE / event-log plumbing shared with
// session_updated) and flags the session metadata (hub-owned
// EgressDenied/EgressDeniedHost) so the UI badge survives reloads and daemon
// flushes. Observation only — no approve/request action. Fail-open: a
// detection never blocks or alters the ingest path.
func (s *Server) recordEgressDenials(ctx context.Context, sessionID, text string) {
	if text == "" {
		return
	}
	denials := egressdetect.Detect(text)
	if len(denials) == 0 {
		return
	}
	meta, uerr := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil
		}
		if !existing.EgressDenied {
			existing.EgressDenied = true
			for _, d := range denials {
				if d.Host != "" {
					existing.EgressDeniedHost = d.Host
					break
				}
			}
		}
		// Issue #363 cross-link: keep the first EgressGrant escalation ref
		// (x-agentrunner-egress-escalation, "namespace/name") seen so the
		// hub's egress panel can match the pending grant to this session.
		// egressdetect only emits EscalationRef from a full envoy denial
		// envelope (reason + host headers), so a lone echoed header can never
		// pin a ref here (PR #467 review).
		if existing.EgressEscalationRef == "" {
			for _, d := range denials {
				if d.EscalationRef != "" {
					existing.EgressEscalationRef = d.EscalationRef
					break
				}
			}
		}
		return existing, nil
	})
	if uerr == nil && meta != nil {
		s.broadcastSessionUpdate(meta)
	}
	repo := ""
	if meta != nil {
		repo = meta.Repo
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for _, d := range denials {
		b, err := json.Marshal(map[string]any{
			"type":           "egress_denied",
			"session_id":     sessionID,
			"host":           d.Host,
			"reason_code":    d.ReasonCode,
			"guidance":       d.Guidance,
			"escalation_ref": d.EscalationRef,
			"tool":           d.Tool,
			"source":         d.Source,
			"timestamp":      now,
		})
		if err != nil {
			continue
		}
		s.publishEvent(events.Event{Type: "egress_denied", Repo: repo, SessionID: sessionID, Payload: json.RawMessage(b)})
	}
}
