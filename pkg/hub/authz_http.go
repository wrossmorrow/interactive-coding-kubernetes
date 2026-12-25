package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Per-user GitHub repository-scope enforcement on the hub's HTTP/SSE
// surfaces (issue #583). Enforcement is opt-in: it engages only when
// Config.Authorizer is a real (non-AllowAll) RepoAuthorizer, which main.go
// builds for --auth-repo-scope=true. With the default AllowAllAuthorizer
// every gate below is a no-op and hub behavior is unchanged.
//
// Rules (fail-closed throughout):
//   - Reads: a session is visible when the user holds PermRead+ on its repo;
//     a repo-less session is visible only to its Author (the hub-owned
//     created-by stamp) or to an --auth-admin-users login. Invisible
//     sessions answer 404 (never 403) on single-session reads so existence
//     is not leaked.
//   - Writes/actions: PermWrite+ on the target repo; repo-less sessions are
//     writable only by their Author or admins.
//   - Cluster-wide surfaces (k8s events, unmapped egress grants) are
//     admin-only when enforcement is on.

// authzIsAdmin reports whether user is listed in --auth-admin-users
// (case-insensitive; GitHub logins are case-insensitive). Meaningful only
// when enforcement is active.
func (s *Server) authzIsAdmin(user string) bool {
	if !s.enforceAuthz {
		return false
	}
	_, ok := s.authzAdmins[strings.ToLower(strings.TrimSpace(user))]
	return ok
}

// canReadRepo reports whether user holds at least PermRead on repo. An
// unresolvable repo string fails closed.
func (s *Server) canReadRepo(ctx context.Context, user, repo string) bool {
	if !s.enforceAuthz {
		return true
	}
	owner, name, ok := cutRepoOwnerName(repo)
	if !ok {
		return false
	}
	perm, allowed := s.authorizer.AuthorizeRepo(ctx, user, owner, name)
	return allowed && perm >= PermRead
}

// cutRepoOwnerName splits an "owner/name" repo string; ok is false when the
// string is malformed (fail-closed).
func cutRepoOwnerName(repo string) (owner, name string, ok bool) {
	owner, name, found := strings.Cut(strings.TrimSpace(repo), "/")
	if !found || strings.TrimSpace(owner) == "" || strings.TrimSpace(name) == "" || strings.Contains(name, "/") {
		return "", "", false
	}
	return owner, name, true
}

// requireRepoWrite answers 403 unless the authenticated user holds
// PermWrite+ on repo. An empty repo (a repo-less target, e.g. an analyst
// session create) passes here — repo-less *session* writes are gated by
// requireSessionWrite's author/admin rule instead. Returns true when the
// caller may proceed.
func (s *Server) requireRepoWrite(w http.ResponseWriter, r *http.Request, repo string) bool {
	if !s.enforceAuthz || strings.TrimSpace(repo) == "" {
		return true
	}
	user := ActorFromContext(r.Context())
	if owner, name, ok := cutRepoOwnerName(repo); ok {
		perm, allowed := s.authorizer.AuthorizeRepo(r.Context(), user, owner, name)
		if allowed && perm >= PermWrite {
			return true
		}
	}
	writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "not authorized for " + strings.TrimSpace(repo)})
	return false
}

// sessionVisibleTo reports whether user may read meta (session visibility
// rule; see the package comment above).
func (s *Server) sessionVisibleTo(ctx context.Context, user string, meta *sessions.Metadata) bool {
	if !s.enforceAuthz {
		return true
	}
	if repo := strings.TrimSpace(meta.Repo); repo != "" {
		return s.canReadRepo(ctx, user, repo)
	}
	return strings.EqualFold(strings.TrimSpace(user), strings.TrimSpace(meta.Author)) || s.authzIsAdmin(user)
}

// hideUnreadableSession answers the existence-hiding 404 for a session the
// user may not read; it returns true when the caller may proceed.
func (s *Server) hideUnreadableSession(w http.ResponseWriter, r *http.Request, meta *sessions.Metadata) bool {
	if !s.enforceAuthz {
		return true
	}
	if s.sessionVisibleTo(r.Context(), ActorFromContext(r.Context()), meta) {
		return true
	}
	writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "session not found"})
	return false
}

// projectSessionRead applies the viewer-dependent read-projection core
// shared by every session-view surface (issues #583/#603): the repo-scope
// visibility check (sessionVisibleTo), then cross-repo IssueRef redaction
// (redactIssueRefs) for the sessions that remain visible. meta is mutated
// in place — callers pass a private copy. The bool is the visibility
// verdict.
func (s *Server) projectSessionRead(ctx context.Context, user string, meta *sessions.Metadata) bool {
	if !s.sessionVisibleTo(ctx, user, meta) {
		return false
	}
	s.redactIssueRefs(ctx, user, meta)
	return true
}

// visibleSessionMetas filters a session list down to the sessions user may
// read, redacting cross-repo IssueRefs the user may not read from the
// sessions that remain (issue #583).
func (s *Server) visibleSessionMetas(ctx context.Context, user string, metas []sessions.Metadata) []sessions.Metadata {
	if !s.enforceAuthz {
		return metas
	}
	out := make([]sessions.Metadata, 0, len(metas))
	for i := range metas {
		m := metas[i]
		if !s.projectSessionRead(ctx, user, &m) {
			continue
		}
		out = append(out, m)
	}
	return out
}

// redactIssueRefs drops cross-repo IssueRefs pointing at repos the user
// cannot read, keeping refs that name the session's own repo or a readable
// one. meta is mutated in place (callers pass a private copy).
func (s *Server) redactIssueRefs(ctx context.Context, user string, meta *sessions.Metadata) {
	if !s.enforceAuthz || len(meta.IssueRefs) == 0 {
		return
	}
	own := strings.TrimSpace(meta.Repo)
	keep := make([]sessions.IssueRef, 0, len(meta.IssueRefs))
	for _, ref := range meta.IssueRefs {
		repo := strings.TrimSpace(ref.Repo)
		if repo == "" || (own != "" && strings.EqualFold(repo, own)) || s.canReadRepo(ctx, user, repo) {
			keep = append(keep, ref)
		}
	}
	meta.IssueRefs = keep
}

// requireSessionWrite answers 403 unless the authenticated user may act on
// meta: PermWrite+ on its repo, or (repo-less sessions) Author/admin.
func (s *Server) requireSessionWrite(w http.ResponseWriter, r *http.Request, meta *sessions.Metadata) bool {
	if !s.enforceAuthz {
		return true
	}
	user := ActorFromContext(r.Context())
	if repo := strings.TrimSpace(meta.Repo); repo != "" {
		return s.requireRepoWrite(w, r, repo)
	}
	if strings.EqualFold(strings.TrimSpace(user), strings.TrimSpace(meta.Author)) || s.authzIsAdmin(user) {
		return true
	}
	writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "not authorized for this session"})
	return false
}

// requireSessionWriteForID is the shared session-write gate for the
// client-supplied session_id on board-action payloads (issue #691,
// generalized by issue #960): under enforcement a KNOWN session must permit
// the caller's write (requireSessionWrite); an unknown session id fails open
// (matching handleBoardCreateIssue's fail-open metadata stitching) and a
// store error answers 503. Shared by handleBoardCreateIssue,
// handleBoardCreateRelease, handleBoardCreateTag, and
// handleBoardWorkflowDispatch — identical behavior at every site. With no
// enforcement or an empty session id it is a no-op and returns true.
func (s *Server) requireSessionWriteForID(w http.ResponseWriter, r *http.Request, sessionID string) bool {
	if !s.enforceAuthz || sessionID == "" {
		return true
	}
	meta, err := s.state.Get(r.Context(), sessionID)
	if err != nil {
		if !errors.Is(err, sessions.ErrNotFound) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session store unavailable"})
			return false
		}
		return true // unknown session: fail open
	}
	if meta == nil {
		return true
	}
	return s.requireSessionWrite(w, r, meta)
}

// guardSessionWrite wraps a session action handler with the write gate:
// the target session's repo (resolved from its metadata) must permit
// PermWrite+. An unknown session id falls through to the wrapped handler's
// canonical 404, so the gate never invents existence information.
func (s *Server) guardSessionWrite(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.enforceAuthz {
			meta, err := s.state.Get(r.Context(), r.PathValue("id"))
			if err != nil {
				if !errors.Is(err, sessions.ErrNotFound) {
					writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session store unavailable"})
					return
				}
			} else if meta != nil {
				if !s.requireSessionWrite(w, r, meta) {
					return
				}
			}
		}
		next(w, r)
	}
}

// requireAdmin answers 403 unless enforcement is off or the authenticated
// user is an --auth-admin-users login. Used for cluster-wide surfaces
// (GET /api/k8s-events, unmapped GET /api/egress-grants).
func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if !s.enforceAuthz {
		return true
	}
	if s.authzIsAdmin(ActorFromContext(r.Context())) {
		return true
	}
	writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "admin access required"})
	return false
}

// visibleDeploymentRecords filters deployment records down to the repos
// user may read (issue #583); repo-less records are admin-only.
func (s *Server) visibleDeploymentRecords(ctx context.Context, user string, records []DeploymentRecord) []DeploymentRecord {
	if !s.enforceAuthz {
		return records
	}
	out := make([]DeploymentRecord, 0, len(records))
	for _, rec := range records {
		repo := strings.TrimSpace(rec.Repo)
		if repo == "" {
			if s.authzIsAdmin(user) {
				out = append(out, rec)
			}
			continue
		}
		if s.canReadRepo(ctx, user, repo) {
			out = append(out, rec)
		}
	}
	return out
}

// visibleWorkloads filters live workload status the same way (issue #583).
func (s *Server) visibleWorkloads(ctx context.Context, user string, wls []WorkloadStatus) []WorkloadStatus {
	if !s.enforceAuthz {
		return wls
	}
	out := make([]WorkloadStatus, 0, len(wls))
	for _, wl := range wls {
		repo := strings.TrimSpace(wl.Repo)
		if repo == "" {
			if s.authzIsAdmin(user) {
				out = append(out, wl)
			}
			continue
		}
		if s.canReadRepo(ctx, user, repo) {
			out = append(out, wl)
		}
	}
	return out
}

// authorizeEgressDecision gates an EgressGrant approve/deny under
// enforcement: EgressEscalationRef is transcript-derived and advisory only
// until grant↔session binding is verified server-side, so non-admins may act
// ONLY when the grant ref matches a single unambiguous repo-owning session
// whose repo grants them PermWrite+. Ambiguous matches (>1 session),
// repo-less session matches (preventing author self-approval without admin
// oversight), unmapped grants, and store errors fall back to admin-only.
func (s *Server) authorizeEgressDecision(w http.ResponseWriter, r *http.Request, ns, name, actor string) bool {
	if !s.enforceAuthz {
		return true
	}
	if s.authzIsAdmin(actor) {
		return true
	}
	ref := ns + "/" + name
	if metas, err := s.state.List(r.Context()); err == nil {
		var match *sessions.Metadata
		ambiguous := false
		for i := range metas {
			if strings.TrimSpace(metas[i].EgressEscalationRef) != ref {
				continue
			}
			if match != nil {
				ambiguous = true
				break
			}
			m := metas[i]
			match = &m
		}
		if !ambiguous && match != nil {
			if repo := strings.TrimSpace(match.Repo); repo != "" {
				return s.requireRepoWrite(w, r, repo)
			}
		}
	}
	writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "egress grant decisions require repo write access or an admin login"})
	return false
}

// visibleBoardCards filters board cards down to repos the user may read
// (issue #583). Repo-less cards are built purely from normalized, which was
// already filtered by visibleSessionMetas.
func (s *Server) visibleBoardCards(ctx context.Context, user string, cards []BoardCard) []BoardCard {
	if !s.enforceAuthz {
		return cards
	}
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		repo := strings.TrimSpace(c.Repo)
		if repo == "" || s.canReadRepo(ctx, user, repo) {
			out = append(out, c)
		}
	}
	return out
}

// visibleRepoStringMap filters a repo-keyed string map down to repos the user
// may read.
func (s *Server) visibleRepoStringMap(ctx context.Context, user string, m map[string]string) map[string]string {
	if !s.enforceAuthz || len(m) == 0 {
		return m
	}
	out := make(map[string]string, len(m))
	for repo, val := range m {
		if s.canReadRepo(ctx, user, repo) {
			out[repo] = val
		}
	}
	return out
}

// visibleBoardTags filters per-repo board tags down to repos the user may read.
func (s *Server) visibleBoardTags(ctx context.Context, user string, m map[string][]BoardRelease) map[string][]BoardRelease {
	if !s.enforceAuthz || len(m) == 0 {
		return m
	}
	out := make(map[string][]BoardRelease, len(m))
	for repo, rels := range m {
		if s.canReadRepo(ctx, user, repo) {
			out[repo] = rels
		}
	}
	return out
}

// visibleRepoTimeMap narrows a per-repo deadline map (rate-limit deadlines,
// issue #722) down to repos the user may read.
func (s *Server) visibleRepoTimeMap(ctx context.Context, user string, m map[string]time.Time) map[string]time.Time {
	if !s.enforceAuthz || len(m) == 0 {
		return m
	}
	out := make(map[string]time.Time, len(m))
	for repo, t := range m {
		if s.canReadRepo(ctx, user, repo) {
			out[repo] = t
		}
	}
	return out
}

// visibleBoardDeployments filters per-repo board deployment summaries down to
// repos the user may read (empty-repo entries are admin-only).
func (s *Server) visibleBoardDeployments(ctx context.Context, user string, m map[string][]DeploymentSummary) map[string][]DeploymentSummary {
	if !s.enforceAuthz || len(m) == 0 {
		return m
	}
	out := make(map[string][]DeploymentSummary, len(m))
	for repo, deps := range m {
		r := strings.TrimSpace(repo)
		if (r == "" && s.authzIsAdmin(user)) || (r != "" && s.canReadRepo(ctx, user, r)) {
			out[repo] = deps
		}
	}
	return out
}

// filterEventsForUser wraps an SSE event channel so events carrying a repo
// (or a SessionID resolvable through state) are only forwarded to subscribers
// authorized to see them: PermRead+ for repo-owning sessions/events, or
// Author/admin for repo-less sessions. Events with neither Repo nor SessionID
// (cluster pings, board_updated) pass through unchanged. Cross-repo
// issue_refs on session_updated events are redacted per recipient. Visibility
// is evaluated per event via s.state.Get (in-memory indexed) and
// s.authorizer's bounded TTL cache so repo relinks and permission
// revocations take effect without reconnecting.
func (s *Server) filterEventsForUser(ctx context.Context, in <-chan events.Event, user string) <-chan events.Event {
	out := make(chan events.Event, 16)
	go func() {
		defer close(out)
		for ev := range in {
			if !s.eventVisibleTo(ctx, user, ev) {
				continue
			}
			redacted, ok := s.redactEventForUser(ctx, user, ev)
			if !ok {
				continue
			}
			ev = redacted
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

// redactEventForUser applies the shared per-viewer redaction/projection
// step (issue #603) to session_updated SSE payloads before forwarding to
// user: the SSE normalization core (normalizeAutomatedStatus, matching
// broadcastSessionUpdate — deliberately without the REST-only active->paused
// downgrade) followed by projectSessionRead's visibility check and
// cross-repo IssueRef redaction (matching REST reads). Event visibility
// itself is gated earlier by eventVisibleTo; the projection's verdict is
// re-checked here and fails closed (ok=false, event dropped) if the decoded
// session is no longer readable. Also fails closed (ok=false) if a
// session_updated payload carrying issue_refs cannot be cleanly parsed and
// re-encoded.
func (s *Server) redactEventForUser(ctx context.Context, user string, ev events.Event) (events.Event, bool) {
	if ev.Type != "session_updated" || len(ev.Payload) == 0 || !bytes.Contains(ev.Payload, []byte("issue_refs")) {
		return ev, true
	}
	var env map[string]json.RawMessage
	if err := json.Unmarshal(ev.Payload, &env); err != nil {
		return events.Event{}, false
	}
	rawSession, ok := env["session"]
	if !ok || len(rawSession) == 0 {
		return ev, true
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(rawSession, &meta); err != nil {
		return events.Event{}, false
	}
	if len(meta.IssueRefs) == 0 {
		return ev, true
	}
	normalizeAutomatedStatus(&meta)
	if !s.projectSessionRead(ctx, user, &meta) {
		return events.Event{}, false
	}
	updatedSession, err := json.Marshal(&meta)
	if err != nil {
		return events.Event{}, false
	}
	env["session"] = updatedSession
	redactedPayload, err := json.Marshal(env)
	if err != nil {
		return events.Event{}, false
	}
	ev.Payload = json.RawMessage(redactedPayload)
	return ev, true
}

// eventVisibleTo reports whether user may receive ev on SSE.
func (s *Server) eventVisibleTo(ctx context.Context, user string, ev events.Event) bool {
	if repo := strings.TrimSpace(ev.Repo); repo != "" {
		return s.canReadRepo(ctx, user, repo)
	}
	sid := strings.TrimSpace(ev.SessionID)
	if sid == "" {
		return true
	}
	meta, err := s.state.Get(ctx, sid)
	if err != nil || meta == nil {
		// Fail closed on ErrNotFound or transient errors.
		return false
	}
	return s.sessionVisibleTo(ctx, user, meta)
}
