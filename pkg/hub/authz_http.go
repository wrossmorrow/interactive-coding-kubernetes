package hub

import (
	"context"
	"net/http"
	"strings"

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

// authzEnabled reports whether per-user repo-scope enforcement is active.
func (s *Server) authzEnabled() bool { return s.enforceAuthz }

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
		if !s.sessionVisibleTo(ctx, user, &m) {
			continue
		}
		s.redactIssueRefs(ctx, user, &m)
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

// guardSessionWrite wraps a session action handler with the write gate:
// the target session's repo (resolved from its metadata) must permit
// PermWrite+. An unknown session id falls through to the wrapped handler's
// canonical 404, so the gate never invents existence information.
func (s *Server) guardSessionWrite(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.enforceAuthz {
			if meta, err := s.state.Get(r.Context(), r.PathValue("id")); err == nil && meta != nil {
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
// enforcement: when the grant's escalation ref ("ns/name") resolves to a
// session with a repo, the user needs PermWrite+ on that repo; otherwise
// (unresolvable grant, repo-less session) the surface is admin-only.
func (s *Server) authorizeEgressDecision(w http.ResponseWriter, r *http.Request, ns, name, actor string) bool {
	if !s.enforceAuthz {
		return true
	}
	ref := ns + "/" + name
	if metas, err := s.state.List(r.Context()); err == nil {
		for i := range metas {
			if strings.TrimSpace(metas[i].EgressEscalationRef) != ref {
				continue
			}
			return s.requireSessionWrite(w, r, &metas[i])
		}
	}
	if s.authzIsAdmin(actor) {
		return true
	}
	writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "egress grant decisions require repo write access or an admin login"})
	return false
}

// filterEventsForUser wraps an SSE event channel so events carrying a repo
// (or a SessionID resolvable to a repo-owning session) are only forwarded
// to subscribers with PermRead+ on that repo. Repo-less events (cluster
// level, board pings) pass through unchanged. Resolution stays cheap: the
// sessionID→repo map is resolved once per subscription and permission
// lookups hit the authorizer's own TTL cache.
func (s *Server) filterEventsForUser(ctx context.Context, in <-chan events.Event, user string) <-chan events.Event {
	out := make(chan events.Event, 16)
	go func() {
		defer close(out)
		repoCache := make(map[string]string)
		for ev := range in {
			if repo := s.eventRepoForFilter(ctx, ev, repoCache); repo != "" && !s.canReadRepo(ctx, user, repo) {
				continue
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

// eventRepoForFilter resolves the repo gating an SSE event: the event's own
// Repo field, else the repo of the session its SessionID names (resolved
// through the state layer and memoized in repoCache). "" means no repo —
// pass the event through.
func (s *Server) eventRepoForFilter(ctx context.Context, ev events.Event, repoCache map[string]string) string {
	if repo := strings.TrimSpace(ev.Repo); repo != "" {
		return repo
	}
	sid := strings.TrimSpace(ev.SessionID)
	if sid == "" {
		return ""
	}
	if repo, ok := repoCache[sid]; ok {
		return repo
	}
	repo := ""
	if meta, err := s.state.Get(ctx, sid); err == nil && meta != nil {
		repo = strings.TrimSpace(meta.Repo)
	}
	repoCache[sid] = repo
	return repo
}
