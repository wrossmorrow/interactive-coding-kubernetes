// Internal session-dispatch surface (issue #532): bearer-gated
// POST /internal/sessions, POST /internal/sessions/{id}/prompt, POST
// /internal/sessions/{id}/rejoin, POST /internal/sessions/{id}/close
// (issue #632), and POST /internal/sessions/{id}/fork (issue #787) on the
// internal listener, letting the --role=ingestor tier (which owns no
// Spawner and no K8s credentials) ask a --role=web replica's internal
// listener to create, prompt, resume, close, or fork sessions. hub.DispatchClient
// wraps the set with one code path: HTTP
// against the web tier's internal listener when a web URL is configured,
// in-process against this Server otherwise (role=all parity — matching the
// Spawner-parity invariant).
package hub

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// internalDispatchMaxBodyBytes bounds the dispatch request bodies (create +
// prompt): session specs and Slack-sourced prompts are small.
const internalDispatchMaxBodyBytes = 1 << 20

// dispatchCommandTimeout bounds a forwarded prompt: pi RPC prompts run for
// minutes, so this mirrors the daemon's own long-command budget rather than
// the create path (which answers 201 immediately).
const dispatchCommandTimeout = 35 * time.Minute

// authorizeInternalDispatch gates the internal dispatch endpoints with the
// dedicated --internal-dispatch-token bearer secret (issue #532), mirroring
// the --deployment-ingest-token precedent: an empty token leaves the feature
// inert and the routes answer 404 (as if not mounted); a present-but-wrong
// bearer is rejected 401 under the constant-time compare used by the
// archive sink.
func (s *Server) authorizeInternalDispatch(w http.ResponseWriter, r *http.Request) bool {
	if s.internalDispatchToken == "" {
		http.NotFound(w, r)
		return false
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.internalDispatchToken)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
		return false
	}
	return true
}

// handleInternalDispatchCreate creates a session by delegating to the
// existing handleCreateSession core: identical validation, identical
// response (201 + metadata), and the same fail-closed 503 contract when no
// Spawner is wired for this replica.
func (s *Server) handleInternalDispatchCreate(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	// Mark the request as internally dispatched so handleCreateSession
	// honors the body's origin marker (issue #586): only the
	// bearer-gated dispatch path may suppress the notifier's planner root.
	s.handleCreateSession(w, r.WithContext(withInternalDispatchTrust(r.Context())))
}

// handleInternalDispatchPrompt forwards {prompt} to the session's live
// pi-sessiond: it resolves the daemon endpoint via the wired Spawner and the
// per-session RPC bearer (tokens.daemonToken, which prefers the
// RPCTokenLookup secret) and proxies a pi "prompt" command to the daemon's
// POST /api/cmd. Unknown sessions answer 404; paused/closed sessions (or
// any session whose sandbox is not live) answer 409 so the caller can reply
// with the resume link instead.
func (s *Server) handleInternalDispatchPrompt(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	s.promptDaemonSession(w, r)
}

// handleInternalDispatchRejoin resumes a paused session through the
// dispatch surface (issue #631): it delegates to the handleRejoinSession
// core, so a Slack /plan thread reply on a paused session can bring the
// sandbox back without a human clicking Resume. Same failure contract as
// the public rejoin route: 404 unknown, 409 closed/automated/starting, 503
// when no Spawner is wired for this replica (or the paused session's sandbox
// is still in its shutdown window, so the Slack auto-resume path falls back
// to the resume link instead of prompting a dying daemon).
func (s *Server) handleInternalDispatchRejoin(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	s.rejoinDaemonSession(w, r)
}

// handleInternalDispatchClose closes a session through the dispatch surface
// (issue #632): it delegates to the handleCloseSession core, so the Slack
// in-thread !close command can end a /plan session (active or paused) from
// inside its thread. Same failure contract as the public close route: 503
// when no Spawner is wired for this replica, 404 unknown session.
func (s *Server) handleInternalDispatchClose(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	s.handleCloseSession(w, r)
}

// handleInternalDispatchPause pauses a session through the dispatch surface
// (issue #776): it delegates to the handlePauseSession core, so the Slack
// in-thread !pause command can park a /plan session from inside its thread.
// Same failure contract as the public pause route: 404 unknown session, 502
// live-daemon pause failure, 503 when no Spawner is wired for this replica
// (role=web). Already-paused sessions are safe: the pause core only posts to
// the daemon when the endpoint is live, and the daemon/pod shutdown is
// idempotent.
func (s *Server) handleInternalDispatchPause(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	s.handlePauseSession(w, r)
}

// handleInternalDispatchFork forks a session through the dispatch surface
// (issue #787): it delegates to the forkSessionCore core, so the
// --role=ingestor tier can route the closed wave-wrap-up planners
// (issue #780) through the web tier's Spawner instead of hard-skipping.
// Same failure contract as the public fork route: 404 unknown source, 503
// when no Spawner is wired for this replica.
func (s *Server) handleInternalDispatchFork(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	s.forkSessionDispatch(w, r)
}

// forkSessionDispatch is the fork core shared by the internal dispatch HTTP
// handler and the in-process DispatchClient path (mirroring the
// rejoinDaemonSession / promptDaemonSession split): it forks with no
// overrides and the wave-wrap-up author marker, and answers 201 with the
// forked metadata.
func (s *Server) forkSessionDispatch(w http.ResponseWriter, r *http.Request) {
	if s.spawner == nil {
		// Fail closed like every session-mutation surface on a replica
		// without a Spawner (issue #520 contract): a fork must spawn a
		// sandbox.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session fork is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	srcID := r.PathValue("id")
	if srcID == "" {
		// In-process dispatch path: ServeMux never populated the path value
		// (there is no mux hop), so recover the session id from the URL.
		srcID = dispatchPathID(r.URL.Path)
	}
	if srcID == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	forked, err := s.forkSessionCore(r.Context(), srcID, forkOptions{}, "wave-wrap-up")
	if err != nil {
		var fe *forkError
		if errors.As(err, &fe) {
			writeJSON(w, fe.status, map[string]any{"success": false, "error": fe.msg})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, forked)
}

// handleInternalDispatchDrafts returns the latest planner drafts for a session
// so a storeless ingestor replica can drive the Slack intent router through
// the web tier (which owns the object store and Spawner).
func (s *Server) handleInternalDispatchDrafts(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == "" {
		id = dispatchPathID(r.URL.Path)
	}
	drafts, err := s.PlannerDrafts(r.Context(), id)
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if drafts == nil {
		drafts = []IssueDraft{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "drafts": drafts})
}

// handleInternalDispatchSubmitDrafts submits planner drafts for a session
// through the web tier (which owns the object store, Spawner, and GitHub App
// token provider). Non-2xx responses preserve partial submissions so callers
// can report already-created issues across the HTTP hop. Note: the server-side
// submitSessionMutex is per-process; DispatchClient serializes concurrent
// Slack submissions on the single-replica ingestor before dispatch, while
// independent submissions across distinct web replicas remain best-effort.
// When the body carries "fingerprints" (stringified draft index → expected
// title fingerprint, issue #656 review) the submission goes through
// SubmitPlannerDraftsSelectedVerified so the fingerprint-verified seam — and
// its atomic post-flush re-verification — survives the HTTP hop; without
// them the request stays on the unverified SubmitPlannerDrafts(Selected)
// paths reserved for the intent router.
func (s *Server) handleInternalDispatchSubmitDrafts(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeInternalDispatch(w, r) {
		return
	}
	id := r.PathValue("id")
	if id == "" {
		id = dispatchPathID(r.URL.Path)
	}
	var req struct {
		Mode    string `json:"mode"`
		Indices *[]int `json:"indices"`
		// Fingerprints carries the expected title fingerprints keyed by
		// stringified 0-based draft index (JSON object keys must be strings)
		// for the fingerprint-verified submit seam (issue #656 review).
		Fingerprints map[string]string `json:"fingerprints"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	var (
		subs []PlannerDraftSubmission
		err  error
	)
	switch {
	case len(req.Fingerprints) > 0:
		if req.Indices == nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "fingerprints require selected indices"})
			return
		}
		verified := make(map[int]string, len(req.Fingerprints))
		for k, v := range req.Fingerprints {
			i, cerr := strconv.Atoi(k)
			if cerr != nil || i < 0 {
				writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid fingerprint index key " + strconv.Quote(k)})
				return
			}
			verified[i] = v
		}
		subs, err = s.SubmitPlannerDraftsSelectedVerified(r.Context(), id, req.Mode, *req.Indices, verified)
	case req.Indices == nil:
		subs, err = s.SubmitPlannerDrafts(r.Context(), id, req.Mode)
	default:
		subs, err = s.SubmitPlannerDraftsSelected(r.Context(), id, req.Mode, *req.Indices)
	}
	if err != nil {
		writeJSON(w, submitDraftsHTTPStatus(err), map[string]any{"success": false, "error": err.Error(), "submissions": subs})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "submissions": subs})
}

func submitDraftsHTTPStatus(err error) int {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "not found"):
		return http.StatusNotFound
	case strings.Contains(msg, "invalid submit mode"),
		strings.Contains(msg, "invalid draft index"),
		strings.Contains(msg, "duplicate draft index"),
		strings.Contains(msg, "out of range"),
		strings.Contains(msg, "session id is required"),
		strings.Contains(msg, "no issue-draft drafts found"),
		strings.Contains(msg, "no tasks selected for submission"),
		strings.Contains(msg, "no valid repo"):
		return http.StatusBadRequest
	default:
		return http.StatusBadGateway
	}
}

// Dispatch failure classification codes, written as the "code" JSON field
// on non-2xx dispatch responses and surfaced on DispatchError.Code so
// callers (e.g. the Slack /plan daemon-wait loop) can distinguish failure
// kinds beyond the HTTP status alone.
const (
	// DispatchCodeEndpointPending: the Spawner has not resolved a daemon
	// endpoint yet — a transient daemon-startup window failure.
	DispatchCodeEndpointPending = "endpoint_pending"
	// DispatchCodeSessionInactive: the session is paused/closed —
	// terminal for prompting until resumed (retrying would just spin).
	DispatchCodeSessionInactive = "session_inactive"
	// DispatchCodeDaemonAnswered: the daemon itself answered the prompt
	// request with an error; Status is the daemon's own status (502 =
	// its pre-delivery write failure, 504 = a post-delivery ack
	// timeout, 409 = its paused/closed guard), not a hub transport
	// failure.
	DispatchCodeDaemonAnswered = "daemon_answered"
	// DispatchCodeDaemonUnreachable: the hub's transport failure
	// connecting to the daemon (connect refused while the port is not
	// bound yet, or a reset/timeout where the request may already have
	// been delivered).
	DispatchCodeDaemonUnreachable = "daemon_unreachable"
	// DispatchCodeDaemonRejected: the daemon answered 2xx but its
	// pi-sessiond rpc result carries success=false — pi rejected the
	// prompt (e.g. "Agent is streaming" on a busy planner) or died
	// before acking it, so the turn never ran. The hub maps this to 502
	// while the sandbox is still running (a busy rejection can clear on
	// its own) or 409 when it is gone (terminal).
	DispatchCodeDaemonRejected = "daemon_rejected"
)

// StartupTransient reports whether the failure is a startup-window
// transient that a daemon-wait retry loop may retry: 503 (this replica has
// no Spawner wired), 502 (daemon not reachable yet — hub connect failure,
// or the daemon's own pre-delivery write failure), or a hub 409 whose code
// is DispatchCodeEndpointPending (the Spawner has no endpoint yet). A
// daemon-answered error (DispatchCodeDaemonAnswered) or a paused/closed 409
// (DispatchCodeSessionInactive) is NOT transient: the request reached the
// daemon — which may already be processing the prompt — or the session will
// not become active on its own, so retrying risks a duplicated turn or
// spins the whole wait window.
func (e *DispatchError) StartupTransient() bool {
	if e == nil {
		return false
	}
	switch e.Status {
	case http.StatusServiceUnavailable, http.StatusBadGateway:
		return true
	case http.StatusConflict:
		// Empty code keeps older/wire-compat responses ("session is not
		// active") retryable; terminal and daemon-answered codes fail fast.
		return e.Code == "" || e.Code == DispatchCodeEndpointPending
	}
	return false
}

// promptDaemonSession is the prompt core shared by the HTTP handler and the
// in-process DispatchClient path.
func (s *Server) promptDaemonSession(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		// In-process dispatch path: ServeMux never populated the path value
		// (there is no mux hop), so recover the session id from the URL.
		id = dispatchPathID(r.URL.Path)
	}
	if id == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
		return
	}
	if s.spawner == nil {
		// Fail closed like every session-mutation surface on a replica
		// without a Spawner (issue #520 contract): the daemon endpoint is
		// only resolvable through one.
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session prompting is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	var req struct {
		Prompt string `json:"prompt"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, internalDispatchMaxBodyBytes)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "bad request: " + err.Error()})
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "prompt must not be empty"})
		return
	}
	meta, err := s.loadMetadata(r.Context(), id)
	if err != nil {
		if errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if meta.Status == sessions.StatusPaused || meta.Status == sessions.StatusClosed {
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "session is " + string(meta.Status) + "; resume it before prompting", "status": meta.Status, "code": DispatchCodeSessionInactive})
		return
	}
	endpoint, ok := s.spawner.Endpoint(id)
	if !ok {
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "session is not active", "status": meta.Status, "code": DispatchCodeEndpointPending})
		return
	}
	cmd, err := json.Marshal(map[string]any{"type": "prompt", "message": req.Prompt, "streamingBehavior": "followUp"})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": err.Error()})
		return
	}
	daemonReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, endpoint+"/api/cmd", bytes.NewReader(cmd))
	if err != nil {
		// Permanent failure (the endpoint string itself is malformed): a
		// distinct status so callers can tell it apart from the transient
		// connect/daemon statuses below and not retry it.
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"success": false, "error": "invalid daemon endpoint"})
		return
	}
	daemonReq.Header.Set("Content-Type", "application/json")
	if tok, ok := s.tokens.daemonToken(id); ok && tok != "" {
		daemonReq.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := (&http.Client{Timeout: dispatchCommandTimeout}).Do(daemonReq)
	if err != nil {
		// 502 covers the daemon-startup connect failures callers retry
		// (e.g. the pod has its IP but pi-sessiond has not bound its port
		// yet). Caveat: this also covers timeouts/resets where the request
		// may already have been delivered — a retry can duplicate the
		// prompt; callers accepting that trade-off must say so. Daemon-
		// answered post-delivery failures carry the daemon's own 504 and
		// the daemon_answered code instead (see below).
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error(), "code": DispatchCodeDaemonUnreachable})
		return
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, internalDispatchMaxBodyBytes))
	if resp.StatusCode >= 300 {
		// The daemon answered: the request reached it (for statuses like
		// its 504 ack timeout it may even have processed the prompt
		// already), so this is not a retryable connect failure — surface
		// the daemon's own status as-is (e.g. a daemon 409 stays a 409
		// here) with the daemon_answered code so callers can tell it
		// apart from the hub's own transient statuses instead of
		// collapsing it into 502.
		writeJSON(w, resp.StatusCode, map[string]any{"success": false, "error": fmt.Sprintf("daemon returned status %d", resp.StatusCode), "code": DispatchCodeDaemonAnswered})
		return
	}
	// The daemon answered 2xx, but pi-sessiond writes the rpc result
	// verbatim: a 200 with {"success": false} means pi rejected the
	// prompt (e.g. "Agent is streaming" on a busy planner) or died before
	// acking it — the turn never ran. Same delivered-vs-accepted
	// invariant as the 504 path: propagate the rejection (with the
	// daemon's error message) instead of reporting success:
	//   - no Spawner running: terminal — the daemon is gone (e.g. pi died
	//     mid-ack); retrying would spin.
	//   - Spawner still running: 502 with the daemon_rejected code — a
	//     busy-rejection can clear on its own during the daemon-startup
	//     window, so the retry loop may retry it; the prompt was rejected
	//     (not merely lost in transit), so a retry cannot duplicate it.
	var result struct {
		Success bool   `json:"success"`
		Error   string `json:"error"`
	}
	if err := json.Unmarshal(body, &result); err == nil && !result.Success {
		msg := strings.TrimSpace(result.Error)
		if msg == "" {
			msg = "prompt was rejected by the session"
		}
		if s.spawner.Running(id) {
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": msg, "code": DispatchCodeDaemonRejected})
			return
		}
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": msg, "code": DispatchCodeDaemonRejected})
		return
	}
	// A dispatched prompt is a human turn: reset the anti-ping-pong wake-up
	// counter exactly like a prompt through the browser live proxy.
	go s.resetHumanTurn(id)
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "session_id": id})
}

// Dispatch returns the client for the internal dispatch surface (issue
// #532): remote against s.webInternalURL (set via --web-internal-url,
// --role=ingestor split wiring) or in-process when no web URL is configured
// (role=all parity).
func (s *Server) Dispatch() *DispatchClient {
	return NewDispatchClient(s, s.webInternalURL, s.internalDispatchToken)
}

// dispatchPathID extracts the session id from an internal dispatch path
// (/internal/sessions/{id}/{action}) for the in-process DispatchClient path,
// where ServeMux does not populate path values.
func dispatchPathID(path string) string {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case len(segs) == 4 && segs[0] == "internal" && segs[1] == "sessions":
		switch segs[3] {
		case "prompt", "rejoin", "close", "pause", "fork", "drafts", "submit-drafts", "tasks":
			return segs[2]
		}
	case len(segs) == 5 && segs[0] == "internal" && segs[1] == "sessions" && segs[4] == "submit":
		// /internal/sessions/{id}/tasks/submit (issue #698 batch submit).
		return segs[2]
	}
	return ""
}

// DispatchError reports a non-2xx response from the internal dispatch
// surface; callers branch on Status (404 unknown session, 409 paused/closed)
// and surface Message. Code carries the response's classification code (see
// the DispatchCode* constants) and SessionStatus the session's status field
// from the response body ("paused" vs "closed" on a session_inactive 409 —
// issue #631 lets the Slack auto-resume path resume only paused sessions).
// StartupTransient decides retry safety.
type DispatchError struct {
	Status        int
	Code          string
	SessionStatus string
	Message       string
}

func (e *DispatchError) Error() string {
	return fmt.Sprintf("dispatch failed with status %d: %s", e.Status, e.Message)
}

// DispatchCreateRequest mirrors the POST /api/sessions create body consumed
// by the handleCreateSession core (all fields optional; the hub applies the
// same defaults as the browser path).
type DispatchCreateRequest struct {
	Name          string `json:"name,omitempty"`
	Repo          string `json:"repo,omitempty"`
	Branch        string `json:"branch,omitempty"`
	Size          string `json:"size,omitempty"`
	Provider      string `json:"provider,omitempty"`
	Model         string `json:"model,omitempty"`
	ThinkingLevel string `json:"thinking_level,omitempty"`
	// Kind is the session kind ("" = the hub default, interactive). The
	// Slack Socket Mode listener (issue #533) dispatches "planner" sessions
	// for /plan; handleCreateSession accepts the same values as the browser
	// path.
	Kind string `json:"kind,omitempty"`
	// Origin is an explicit create-origin marker (DispatchOriginSlack for
	// Slack-dispatched sessions, issue #591 review): handleCreateSession
	// surfaces it in the planner_session_started event payload so the Slack
	// notifier can skip re-rooting Slack-originated sessions (/plan, /audit)
	// deterministically — their slackbot thread record is written after the
	// event is published, so the mapping's presence is a racy skip signal.
	Origin string `json:"origin,omitempty"`
	// Author attributes the created session to the GitHub login of the
	// human who invoked it (issue #870): the slackbot /plan and /audit
	// paths resolve it from the static user map or UserStore.LookupBySlack
	// so Slack-initiated sessions carry the same author identity as browser
	// creates. handleCreateSession honors it only on the trusted internal
	// dispatch path (like Origin); a browser-supplied author on
	// POST /api/sessions is dropped.
	Author string `json:"author,omitempty"`
}

// DispatchOriginSlack is the DispatchCreateRequest.Origin marker the slackbot
// dispatch path sets on /plan and /audit session creates.
const DispatchOriginSlack = "slack"

// DispatchClient is the small client for the internal dispatch endpoints
// (issues #532/#632/#787): CreateSession, PromptSession, ResumeSession,
// CloseSession, PauseSession, and ForkSession run over HTTP against the web
// tier's internal listener (--web-internal-url) with the bearer
// --internal-dispatch-token, or — when no web URL is configured — call the
// server in-process (role=all parity: the same handler code, no HTTP hop
// and no bearer gate, matching the Spawner-parity one-code-path invariant).
type DispatchClient struct {
	srv   *Server // in-process target when base is empty
	base  string  // web tier internal listener base URL (empty = in-process)
	token string
	http  *http.Client
}

// NewDispatchClient builds a dispatch client bound to srv. webInternalURL
// is the web tier's internal listener base URL (e.g.
// http://session-hub-web.ns.svc:8788); empty selects the in-process path
// (role=all). dispatchToken is the shared --internal-dispatch-token bearer
// used on the remote path.
func NewDispatchClient(srv *Server, webInternalURL, dispatchToken string) *DispatchClient {
	c := &DispatchClient{srv: srv, token: strings.TrimSpace(dispatchToken)}
	if u := strings.TrimRight(strings.TrimSpace(webInternalURL), "/"); u != "" {
		c.base = u
		c.http = &http.Client{Timeout: dispatchCommandTimeout}
	}
	return c
}

// CreateSession creates a session through the dispatch surface and returns
// the 201 metadata (status "starting"; provisioning is request-detached).
func (c *DispatchClient) CreateSession(ctx context.Context, req DispatchCreateRequest) (*sessions.Metadata, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, &DispatchError{Message: err.Error()}
	}
	const path = "/internal/sessions"
	if c.base == "" {
		// In-process parity: same core handler, no bearer gate (the HTTP
		// hop's auth exists for cross-process callers). The dispatch trust
		// marker matches what the HTTP path sets in
		// handleInternalDispatchCreate: this caller is the dispatch
		// surface itself, so the origin marker is honored here too.
		rec := c.runInProcess(ctx, path, body, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.handleCreateSession(rec, req.WithContext(withInternalDispatchTrust(req.Context())))
		})
		if rec.Code == http.StatusCreated {
			var meta sessions.Metadata
			if err := json.Unmarshal(rec.Body.Bytes(), &meta); err != nil {
				return nil, &DispatchError{Status: rec.Code, Message: err.Error()}
			}
			return &meta, nil
		}
		return nil, dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, body)
	if err != nil {
		return nil, err
	}
	if status == http.StatusCreated {
		var meta sessions.Metadata
		if err := json.Unmarshal(respBody, &meta); err != nil {
			return nil, &DispatchError{Status: status, Message: err.Error()}
		}
		return &meta, nil
	}
	return nil, dispatchErrorFrom(status, respBody)
}

// ResumeSession resumes a paused session through the dispatch surface
// (issue #631): a nil error means the session is active again; a
// *DispatchError carries the HTTP status (404 unknown, 409
// closed/automated/starting, 503 no Spawner on this replica).
func (c *DispatchClient) ResumeSession(ctx context.Context, id string) error {
	path := "/internal/sessions/" + url.PathEscape(id) + "/rejoin"
	if c.base == "" {
		rec := c.runInProcess(ctx, path, nil, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.rejoinDaemonSession(rec, req)
		})
		if rec.Code >= 200 && rec.Code < 300 {
			return nil
		}
		return dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, nil)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return dispatchErrorFrom(status, respBody)
}

// CloseSession closes a session through the dispatch surface (issue #632):
// a nil error means the session is closed (the close core is idempotent for
// already-paused/already-closed sessions); a *DispatchError carries the HTTP
// status (404 unknown session, 502 live-daemon close failure, 503 no
// Spawner on this replica).
func (c *DispatchClient) CloseSession(ctx context.Context, id string) error {
	path := "/internal/sessions/" + url.PathEscape(id) + "/close"
	if c.base == "" {
		rec := c.runInProcess(ctx, path, nil, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.handleCloseSession(rec, req)
		})
		if rec.Code >= 200 && rec.Code < 300 {
			return nil
		}
		return dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, nil)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return dispatchErrorFrom(status, respBody)
}

// PauseSession pauses a session through the dispatch surface (issue #776):
// a nil error means the session is paused (the pause core is idempotent for
// already-paused sessions); a *DispatchError carries the HTTP status (404
// unknown session, 502 live-daemon pause failure, 503 no Spawner on this
// replica).
func (c *DispatchClient) PauseSession(ctx context.Context, id string) error {
	path := "/internal/sessions/" + url.PathEscape(id) + "/pause"
	if c.base == "" {
		rec := c.runInProcess(ctx, path, nil, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.handlePauseSession(rec, req)
		})
		if rec.Code >= 200 && rec.Code < 300 {
			return nil
		}
		return dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, nil)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return dispatchErrorFrom(status, respBody)
}

// ForkSession forks a session through the dispatch surface (issue #787):
// it returns the forked metadata (the fork core spawns synchronously, so a
// nil error means the fork is active); a *DispatchError carries the HTTP
// status (404 unknown source, 502 fork-spawn failure, 503 no Spawner on
// this replica).
func (c *DispatchClient) ForkSession(ctx context.Context, id string) (*sessions.Metadata, error) {
	path := "/internal/sessions/" + url.PathEscape(id) + "/fork"
	if c.base == "" {
		rec := c.runInProcess(ctx, path, nil, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.forkSessionDispatch(rec, req)
		})
		if rec.Code >= 200 && rec.Code < 300 {
			var meta sessions.Metadata
			if err := json.Unmarshal(rec.Body.Bytes(), &meta); err != nil {
				return nil, &DispatchError{Status: rec.Code, Message: err.Error()}
			}
			return &meta, nil
		}
		return nil, dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, nil)
	if err != nil {
		return nil, err
	}
	if status >= 200 && status < 300 {
		var meta sessions.Metadata
		if err := json.Unmarshal(respBody, &meta); err != nil {
			return nil, &DispatchError{Status: status, Message: err.Error()}
		}
		return &meta, nil
	}
	return nil, dispatchErrorFrom(status, respBody)
}

// PromptSession forwards prompt to the session's live daemon through the
// dispatch surface. A nil error means the daemon accepted the prompt; a
// *DispatchError carries the HTTP status (404 unknown, 409 paused/closed).
func (c *DispatchClient) PromptSession(ctx context.Context, id, prompt string) error {
	body, err := json.Marshal(map[string]string{"prompt": prompt})
	if err != nil {
		return &DispatchError{Message: err.Error()}
	}
	path := "/internal/sessions/" + url.PathEscape(id) + "/prompt"
	if c.base == "" {
		rec := c.runInProcess(ctx, path, body, func(rec *dispatchRecorder, req *http.Request) {
			c.srv.promptDaemonSession(rec, req)
		})
		if rec.Code >= 200 && rec.Code < 300 {
			return nil
		}
		return dispatchErrorFrom(rec.Code, rec.Body.Bytes())
	}
	status, respBody, err := c.do(ctx, path, body)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return dispatchErrorFrom(status, respBody)
}

// runInProcess runs fn against a synthetic request/response pair (the
// role=all one-code-path route: no listener, no HTTP serialization).
func (c *DispatchClient) runInProcess(ctx context.Context, path string, body []byte, fn func(*dispatchRecorder, *http.Request)) *dispatchRecorder {
	rec := &dispatchRecorder{}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://internal"+path, bytes.NewReader(body))
	if err != nil {
		rec.Code = http.StatusBadRequest
		return rec
	}
	req.Header.Set("Content-Type", "application/json")
	fn(rec, req)
	return rec
}

// PlannerDrafts reads the latest assistant issue drafts for sessionID through
// the dispatch surface (in-process on role=all, HTTP to web on role=ingestor).
func (c *DispatchClient) PlannerDrafts(ctx context.Context, sessionID string) ([]IssueDraft, error) {
	if c.base == "" {
		return c.srv.PlannerDrafts(ctx, sessionID)
	}
	path := "/internal/sessions/" + url.PathEscape(sessionID) + "/drafts"
	status, respBody, err := c.doMethod(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, dispatchErrorFrom(status, respBody)
	}
	var payload struct {
		Drafts []IssueDraft `json:"drafts"`
	}
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return nil, &DispatchError{Status: status, Message: err.Error()}
	}
	return payload.Drafts, nil
}

// SubmitPlannerDrafts submits all drafts for sessionID through the dispatch
// surface (in-process on role=all, HTTP to web on role=ingestor).
func (c *DispatchClient) SubmitPlannerDrafts(ctx context.Context, sessionID, mode string) ([]PlannerDraftSubmission, error) {
	return c.submitPlannerDrafts(ctx, sessionID, mode, nil, nil)
}

// SubmitPlannerDraftsSelected submits the drafts at indices for sessionID
// through the dispatch surface (in-process on role=all, HTTP to web on
// role=ingestor). A non-nil empty slice is sent verbatim as "indices": [].
func (c *DispatchClient) SubmitPlannerDraftsSelected(ctx context.Context, sessionID, mode string, indices []int) ([]PlannerDraftSubmission, error) {
	if c.base == "" {
		return c.srv.SubmitPlannerDraftsSelected(ctx, sessionID, mode, indices)
	}
	return c.submitPlannerDrafts(ctx, sessionID, mode, &indices, nil)
}

// SubmitPlannerDraftsSelectedVerified is the fingerprint-verified selected
// submission (issue #656 review; the slackbot.DraftFingerprintSubmitter
// seam): in-process (role=all) it delegates directly to
// Server.SubmitPlannerDraftsSelectedVerified; over HTTP it carries the
// fingerprints in the submit-drafts body so the web tier re-verifies them
// inside its own post-flush submission pipeline — the atomic TOCTOU guard the
// reaction path is built on survives the split-role hop. fingerprints maps
// each selected 0-based index to the expected draftseam.TitleFingerprint of
// its title.
func (c *DispatchClient) SubmitPlannerDraftsSelectedVerified(ctx context.Context, sessionID, mode string, indices []int, fingerprints map[int]string) ([]PlannerDraftSubmission, error) {
	if c.base == "" {
		return c.srv.SubmitPlannerDraftsSelectedVerified(ctx, sessionID, mode, indices, fingerprints)
	}
	if len(indices) == 0 || len(fingerprints) == 0 {
		// Degenerate arguments: fail closed with the same contract as the
		// in-process validation instead of dropping to the unverified path
		// (an empty fingerprints map would be omitted from the request body).
		return nil, errors.New("SubmitPlannerDraftsSelectedVerified requires selected indices and title fingerprints")
	}
	return c.submitPlannerDrafts(ctx, sessionID, mode, &indices, fingerprints)
}

// dispatchSubmitLocks serializes concurrent remote draft submissions per
// session on the single-replica ingestor. Kept distinct from
// plannerdrafts.go's submitSessionMutex so an in-process web+ingestor test
// never deadlocks locking both ends of the HTTP hop.
var (
	dispatchSubmitLocksMu sync.Mutex
	dispatchSubmitLocks   = map[string]*sync.Mutex{}
)

func dispatchSubmitMutex(sessionID string) *sync.Mutex {
	dispatchSubmitLocksMu.Lock()
	defer dispatchSubmitLocksMu.Unlock()
	mu, ok := dispatchSubmitLocks[sessionID]
	if !ok {
		mu = &sync.Mutex{}
		dispatchSubmitLocks[sessionID] = mu
	}
	return mu
}

func (c *DispatchClient) submitPlannerDrafts(ctx context.Context, sessionID, mode string, indices *[]int, fingerprints map[int]string) ([]PlannerDraftSubmission, error) {
	if c.base == "" {
		switch {
		case fingerprints != nil:
			var idx []int
			if indices != nil {
				idx = *indices
			}
			return c.srv.SubmitPlannerDraftsSelectedVerified(ctx, sessionID, mode, idx, fingerprints)
		case indices == nil:
			return c.srv.SubmitPlannerDrafts(ctx, sessionID, mode)
		default:
			return c.srv.SubmitPlannerDraftsSelected(ctx, sessionID, mode, *indices)
		}
	}
	// Serialize concurrent Slack submissions for the same session on the
	// single-replica ingestor before dispatching over HTTP: web replicas each
	// hold only a per-process submitSessionMutex, so without this lock two
	// rapid !submit calls routed to different web pods could double-create.
	// Uses dispatchSubmitMutex (separate from Server's submitSessionMutex) so
	// single-process split-topology tests do not self-deadlock.
	if trimmed := strings.TrimSpace(sessionID); trimmed != "" {
		mu := dispatchSubmitMutex(trimmed)
		mu.Lock()
		defer mu.Unlock()
	}
	// Fingerprints ride the body as stringified-index keys (JSON object keys
	// must be strings); the handler decodes them back and routes the request
	// through SubmitPlannerDraftsSelectedVerified.
	var wireFPs map[string]string
	if len(fingerprints) > 0 {
		wireFPs = make(map[string]string, len(fingerprints))
		for i, fp := range fingerprints {
			wireFPs[strconv.Itoa(i)] = fp
		}
	}
	reqBody, err := json.Marshal(struct {
		Mode         string            `json:"mode"`
		Indices      *[]int            `json:"indices,omitempty"`
		Fingerprints map[string]string `json:"fingerprints,omitempty"`
	}{Mode: mode, Indices: indices, Fingerprints: wireFPs})
	if err != nil {
		return nil, &DispatchError{Message: err.Error()}
	}
	path := "/internal/sessions/" + url.PathEscape(sessionID) + "/submit-drafts"
	status, respBody, err := c.doMethod(ctx, http.MethodPost, path, reqBody)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Submissions []PlannerDraftSubmission `json:"submissions"`
		Error       string                   `json:"error"`
	}
	decodeErr := json.Unmarshal(respBody, &payload)
	if status >= 200 && status < 300 {
		if decodeErr != nil {
			return nil, &DispatchError{Status: status, Message: decodeErr.Error()}
		}
		return payload.Submissions, nil
	}
	if decodeErr == nil && payload.Error != "" {
		return payload.Submissions, errors.New(payload.Error)
	}
	return payload.Submissions, dispatchErrorFrom(status, respBody)
}

// PlannerTasks lists a session's TaskStore tasks (all statuses) through the
// dispatch surface (issue #698): in-process on role=all, HTTP to web on
// role=ingestor. An empty list means the session has no tasks — callers
// fall back to the transcript draft path (PlannerDrafts).
func (c *DispatchClient) PlannerTasks(ctx context.Context, sessionID string) ([]state.Task, error) {
	if c.base == "" {
		return c.srv.PlannerTasks(ctx, sessionID)
	}
	path := "/internal/sessions/" + url.PathEscape(sessionID) + "/tasks"
	status, respBody, err := c.doMethod(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return nil, dispatchErrorFrom(status, respBody)
	}
	var payload struct {
		Tasks []state.Task `json:"tasks"`
	}
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return nil, &DispatchError{Status: status, Message: err.Error()}
	}
	return payload.Tasks, nil
}

// SubmitTask submits a single task through the dispatch surface (issue
// #698): in-process on role=all it delegates to Server.SubmitTask; over
// HTTP the web tier (which owns the stores, Spawner, and GitHub App token
// provider) runs the task pipeline. A non-nil error may still carry the
// submissions created before the failure (partial batch).
func (c *DispatchClient) SubmitTask(ctx context.Context, taskID, mode string) ([]PlannerDraftSubmission, error) {
	if c.base == "" {
		return c.srv.SubmitTask(ctx, taskID, mode)
	}
	body, err := json.Marshal(map[string]string{"mode": mode})
	if err != nil {
		return nil, &DispatchError{Message: err.Error()}
	}
	path := "/internal/tasks/" + url.PathEscape(taskID) + "/submit"
	return c.submitTasksRemote(ctx, path, body)
}

// SubmitTasks batch-submits a session's tasks through the dispatch surface
// (issue #698): taskIDs == nil submits all of the session's tasks,
// otherwise only the selected subset. Mirrors SubmitPlannerDrafts: the
// in-process path delegates to Server.SubmitTasks; the HTTP path serializes
// concurrent submissions for the same session on this replica before
// dispatching (web replicas each hold only a per-process mutex).
func (c *DispatchClient) SubmitTasks(ctx context.Context, sessionID, mode string, taskIDs []string) ([]PlannerDraftSubmission, error) {
	if c.base == "" {
		return c.srv.SubmitTasks(ctx, sessionID, mode, taskIDs)
	}
	if trimmed := strings.TrimSpace(sessionID); trimmed != "" {
		mu := dispatchSubmitMutex(trimmed)
		mu.Lock()
		defer mu.Unlock()
	}
	// A non-nil empty slice rides the body verbatim ("task_ids": []) — same
	// nil-vs-empty discipline as the submit-drafts indices field.
	var idsPtr *[]string
	if taskIDs != nil {
		idsPtr = &taskIDs
	}
	body, err := json.Marshal(struct {
		Mode    string    `json:"mode"`
		TaskIDs *[]string `json:"task_ids,omitempty"`
	}{Mode: mode, TaskIDs: idsPtr})
	if err != nil {
		return nil, &DispatchError{Message: err.Error()}
	}
	path := "/internal/sessions/" + url.PathEscape(sessionID) + "/tasks/submit"
	return c.submitTasksRemote(ctx, path, body)
}

// submitTasksRemote POSTs a task-submit request and decodes the
// submissions payload, preserving partial submissions on non-2xx (the same
// contract as submit-drafts: a partial batch leaves the already-created
// issues reported to the caller).
func (c *DispatchClient) submitTasksRemote(ctx context.Context, path string, body []byte) ([]PlannerDraftSubmission, error) {
	status, respBody, err := c.doMethod(ctx, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Submissions []PlannerDraftSubmission `json:"submissions"`
		Error       string                   `json:"error"`
	}
	decodeErr := json.Unmarshal(respBody, &payload)
	if status >= 200 && status < 300 {
		if decodeErr != nil {
			return nil, &DispatchError{Status: status, Message: decodeErr.Error()}
		}
		return payload.Submissions, nil
	}
	if decodeErr == nil && payload.Error != "" {
		return payload.Submissions, errors.New(payload.Error)
	}
	return payload.Submissions, dispatchErrorFrom(status, respBody)
}

// LookupTaskByNotification resolves an inbound notification receipt back to
// its task (issue #699): in-process on role=all it delegates to
// Server.TaskByNotification; over HTTP it queries the web tier (which owns
// the task store). An unmatched receipt maps to state.ErrTaskNotFound.
func (c *DispatchClient) LookupTaskByNotification(ctx context.Context, provider, targetID, messageID string) (*state.Task, error) {
	if c.base == "" {
		return c.srv.TaskByNotification(ctx, provider, targetID, messageID)
	}
	path := "/internal/tasks/by-notification?provider=" + url.QueryEscape(provider) +
		"&target=" + url.QueryEscape(targetID) + "&message=" + url.QueryEscape(messageID)
	status, respBody, err := c.doMethod(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		if status == http.StatusNotFound {
			return nil, fmt.Errorf("%w: no %s notification receipt for %s %s", state.ErrTaskNotFound, provider, targetID, messageID)
		}
		return nil, dispatchErrorFrom(status, respBody)
	}
	var payload struct {
		Task *state.Task `json:"task"`
	}
	if err := json.Unmarshal(respBody, &payload); err != nil {
		return nil, &DispatchError{Status: status, Message: err.Error()}
	}
	if payload.Task == nil {
		return nil, fmt.Errorf("%w: malformed task resolution response", state.ErrTaskNotFound)
	}
	return payload.Task, nil
}

// do performs one bearer-authenticated POST against the web tier's internal
// listener and returns the status + bounded body.
func (c *DispatchClient) do(ctx context.Context, path string, body []byte) (int, []byte, error) {
	return c.doMethod(ctx, http.MethodPost, path, body)
}

// doMethod performs one bearer-authenticated HTTP request against the web
// tier's internal listener and returns the status + bounded body.
func (c *DispatchClient) doMethod(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bodyReader)
	if err != nil {
		return 0, nil, &DispatchError{Message: err.Error()}
	}
	if len(body) > 0 || method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, &DispatchError{Message: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, internalDispatchMaxBodyBytes))
	return resp.StatusCode, respBody, nil
}

// dispatchErrorFrom maps a non-2xx dispatch response to a DispatchError,
// preferring the JSON "error" message the hub writes.
func dispatchErrorFrom(status int, body []byte) *DispatchError {
	var payload struct {
		Error  string `json:"error"`
		Code   string `json:"code"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error != "" {
		return &DispatchError{Status: status, Code: payload.Code, SessionStatus: payload.Status, Message: payload.Error}
	}
	return &DispatchError{Status: status, Message: http.StatusText(status)}
}

// dispatchRecorder is the minimal http.ResponseWriter the in-process
// DispatchClient path runs handler cores against.
type dispatchRecorder struct {
	Code int
	hdr  http.Header
	Body bytes.Buffer
}

func (rec *dispatchRecorder) Header() http.Header {
	if rec.hdr == nil {
		rec.hdr = http.Header{}
	}
	return rec.hdr
}

func (rec *dispatchRecorder) Write(p []byte) (int, error) {
	if rec.Code == 0 {
		rec.Code = http.StatusOK
	}
	return rec.Body.Write(p)
}

func (rec *dispatchRecorder) WriteHeader(code int) {
	rec.Code = code
}
