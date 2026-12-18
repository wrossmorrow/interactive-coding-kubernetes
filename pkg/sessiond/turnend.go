package sessiond

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/pirpc"
)

// maxTurnSummaryBytes caps the final-assistant-message excerpt shipped in the
// turn-end signal (issue #554). The hub caps again defensively before
// publishing; the notifier caps once more before Slack.
const maxTurnSummaryBytes = 2 << 10 // 2 KB

// turnEndTimeout bounds a single turn-end POST.
const turnEndTimeout = 10 * time.Second

// turnEndRequest is the body of POST /internal/sessions/{id}/turn-end: the
// daemon-side signal that a pi RPC turn ended (issue #554). Summary is the
// best-effort excerpt of the final assistant message (omitted when the
// agent_end event carried none); the hub gates the planner_turn_end publish
// on the session kind, so the daemon does not need to.
type turnEndRequest struct {
	Type    string `json:"type"`
	Summary string `json:"summary,omitempty"`
}

// wireAgentEndHook attaches the turn-end reporter to the pi RPC client when
// the hub base URL is configured (issue #554). Called from NewServer only.
func (s *Server) wireAgentEndHook() {
	if s.cfg.TurnReportURL == "" || s.cfg.SessionID == "" || s.rpc == nil {
		return
	}
	s.rpc.SetAgentEndHook(func(lastText string) {
		s.reportTurnEnd(lastText)
	})
}

// reportTurnEnd POSTs the turn-end signal to the hub's internal ingest path.
// It runs on the pirpc read-loop goroutine via the agent_end hook, so the
// actual request is handed to a goroutine (a slow hub must never stall the
// event stream). One attempt only — never retried: an unknown-session or
// auth failure is terminal for this signal, mirroring the fail-open posture
// of the rest of the ingest bridge.
func (s *Server) reportTurnEnd(lastText string) {
	if s.cfg.TurnReportURL == "" || s.cfg.SessionID == "" {
		return
	}
	req := turnEndRequest{Type: "turn_end", Summary: capTurnSummary(strings.TrimSpace(lastText))}
	body, err := json.Marshal(req)
	if err != nil {
		return
	}
	go func() {
		s.flushForTurnEnd()
		s.postTurnEnd(body)
	}()
}

// flushForTurnEnd runs a best-effort transcript flush before the turn-end
// POST (issue #629): in the split topology the ingestor hub acts on the
// turn-end signal immediately and reads session state from the object store,
// so the just-finished turn's JSONL lines must not still be buffered in the
// daemon. Mirrors handleFlush's sequence (Enabled guard, bounded context,
// SessionRef, Uploader.Flush) but fails open on every error — a missing
// store, SessionRef failure, flush failure, or timeout logs once and lets
// the turn-end POST proceed regardless. Never retried, never blocking.
func (s *Server) flushForTurnEnd() {
	if !s.cfg.Uploader.Enabled() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), pirpc.DefaultCommandTimeout)
	defer cancel()
	ref, err := s.SessionRef(ctx)
	if err != nil {
		s.logTurnReportErr("turn-end pre-flush session ref failed", err)
		return
	}
	if _, err := s.cfg.Uploader.Flush(ctx, ref); err != nil {
		s.logTurnReportErr("turn-end pre-flush failed", err)
	}
}

// postTurnEnd performs the single bounded POST of an already-encoded
// turn-end signal.
func (s *Server) postTurnEnd(body []byte) {
	url := strings.TrimRight(s.cfg.TurnReportURL, "/") + "/internal/sessions/" + s.cfg.SessionID + "/turn-end"
	ctx, cancel := context.WithTimeout(context.Background(), turnEndTimeout)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return
	}
	r.Header.Set("Content-Type", "application/json")
	if s.cfg.TurnReportToken != "" {
		r.Header.Set("Authorization", "Bearer "+s.cfg.TurnReportToken)
	}
	client := s.turnHTTPClient
	resp, err := client.Do(r)
	if err != nil {
		s.logTurnReportErr("turn-end post failed", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		s.logTurnReportErr("turn-end post rejected", &turnEndHTTPError{status: resp.StatusCode})
	}
}

// capTurnSummary truncates s to maxTurnSummaryBytes on a rune boundary so a
// multi-KB assistant message cannot bloat the signal body. It keeps the
// TAIL of the message (issue #638): the final assistant message of a
// pre-release audit ends with the READY/HOLD verdict line the hub parses at
// turn-end ingest, so a head cut would slice the verdict off exactly when the
// message is long enough to need capping.
func capTurnSummary(s string) string {
	if len(s) <= maxTurnSummaryBytes {
		return s
	}
	start := len(s) - maxTurnSummaryBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

// turnEndHTTPError marks a non-2xx turn-end reply (the status is enough; the
// error exists only to route through logTurnReportErr).
type turnEndHTTPError struct{ status int }

func (e *turnEndHTTPError) Error() string {
	return "turn-end signal rejected with status " + http.StatusText(e.status)
}

// logTurnReportErr logs the first turn-end failure only: a broken or
// rejecting hub path degrades turn reporting (no planner_turn_end posts) but
// must never spam the log or retry-loop, so subsequent failures stay silent.
func (s *Server) logTurnReportErr(what string, err error) {
	s.turnReportMu.Lock()
	defer s.turnReportMu.Unlock()
	if s.turnReportErrLogged {
		return
	}
	s.turnReportErrLogged = true
	log.Printf("session %s %s (turn-end signal dropped): %v", s.cfg.SessionID, what, err)
}
