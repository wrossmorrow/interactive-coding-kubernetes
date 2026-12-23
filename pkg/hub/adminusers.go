package hub

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// Admin Users API (issue #871, Phase 2 PR 2.1): the runtime surface for
// managing hub collaborators. All routes are strictly admin-gated through
// the UserRole the Phase 1b auth middleware attaches to the request
// context (Identity.Role): every method answers 403 unless the caller's
// role is admin AND a UserStore is configured (Helm auth.adminUsers /
// auth.allowedUsers remain idempotent bootstrap seeds only). The API never
// returns tokens or secrets — User rows carry identity fields only.
//
// Guards (design note docs/notes/users-and-settings.md): an admin cannot
// delete or demote themselves, and cannot delete or demote a bootstrap
// admin (AddedBy == "bootstrap"), so no operator path can lock the hub out.

// requireUserAdmin answers 403 unless a UserStore is configured and the
// request's context UserRole (issue #870) is admin. Unlike requireAdmin
// (the static --auth-admin-users list for cluster surfaces), this gate is
// the UserStore role, so runtime-managed admins govern the surface too.
func (s *Server) requireUserAdmin(w http.ResponseWriter, r *http.Request) (Identity, bool) {
	if s.users == nil {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "user administration requires a UserStore"})
		return Identity{}, false
	}
	id, ok := IdentityFromContext(r.Context())
	if !ok || id.Role != state.UserRoleAdmin {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "admin access required"})
		return Identity{}, false
	}
	return id, true
}

// writeUserStoreError maps UserStore errors onto HTTP statuses: missing
// users are 404, identity (GitHub-login / Slack) collisions are 409, and
// anything else is a 500.
func writeUserStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, state.ErrUserNotFound):
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "user not found"})
	case errors.Is(err, state.ErrUserConflict):
		writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "user identity already in use"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "user store error"})
	}
}

// parseUserRole validates a role string from an API payload.
func parseUserRole(s string) (state.UserRole, bool) {
	switch r := state.UserRole(strings.ToLower(strings.TrimSpace(s))); r {
	case state.UserRoleAdmin, state.UserRoleMember, state.UserRoleReadOnly:
		return r, true
	default:
		return "", false
	}
}

// handleAdminListUsers serves GET /api/admin/users: every known user in
// store order (added_at ASC).
func (s *Server) handleAdminListUsers(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireUserAdmin(w, r); !ok {
		return
	}
	users, err := s.users.ListUsers(r.Context())
	if err != nil {
		writeUserStoreError(w, err)
		return
	}
	if users == nil {
		users = []state.User{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "users": users})
}

// adminUserCreateRequest is the POST /api/admin/users payload. Only
// profile/role fields are accepted; provenance (AddedBy/AddedAt) is
// stamped by the handler/store, never by the caller.
type adminUserCreateRequest struct {
	DisplayName string `json:"display_name"`
	GitHubLogin string `json:"github_login"`
	Email       string `json:"email"`
	SlackUserID string `json:"slack_user_id"`
	Role        string `json:"role"` // empty defaults to member
}

// handleAdminCreateUser serves POST /api/admin/users: invites a
// collaborator into the hub registry. The caller's login is recorded as
// AddedBy provenance.
func (s *Server) handleAdminCreateUser(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.requireUserAdmin(w, r)
	if !ok {
		return
	}
	var req adminUserCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid JSON body"})
		return
	}
	req.GitHubLogin = strings.TrimSpace(req.GitHubLogin)
	if req.GitHubLogin == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "github_login is required"})
		return
	}
	role := state.UserRoleMember
	if strings.TrimSpace(req.Role) != "" {
		parsed, valid := parseUserRole(req.Role)
		if !valid {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "role must be admin, member, or readonly"})
			return
		}
		role = parsed
	}
	created, err := s.users.CreateUser(r.Context(), &state.User{
		DisplayName: strings.TrimSpace(req.DisplayName),
		GitHubLogin: req.GitHubLogin,
		Email:       strings.TrimSpace(req.Email),
		SlackUserID: strings.TrimSpace(req.SlackUserID),
		Role:        role,
		AddedBy:     caller.User,
	})
	if err != nil {
		writeUserStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"success": true, "user": created})
}

// adminUserPatchRequest is the PATCH /api/admin/users/{id} payload. Every
// field is optional; a non-nil pointer applies the update (an empty
// slack_user_id explicitly unlinks the Slack identity).
type adminUserPatchRequest struct {
	DisplayName *string `json:"display_name"`
	Email       *string `json:"email"`
	SlackUserID *string `json:"slack_user_id"`
	Role        *string `json:"role"`
}

// handleAdminUpdateUser serves PATCH /api/admin/users/{id}: role edits,
// profile updates, and Slack linking. Demoting the caller or a bootstrap
// admin is refused (403) so no admin path can lock the hub out.
func (s *Server) handleAdminUpdateUser(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.requireUserAdmin(w, r)
	if !ok {
		return
	}
	var req adminUserPatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid JSON body"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	target, err := s.users.GetUser(r.Context(), id)
	if err != nil {
		writeUserStoreError(w, err)
		return
	}
	if req.Role != nil {
		newRole, valid := parseUserRole(*req.Role)
		if !valid {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "role must be admin, member, or readonly"})
			return
		}
		if newRole != target.Role && target.Role == state.UserRoleAdmin {
			self, err := s.users.LookupByGitHub(r.Context(), caller.User)
			if err != nil && !errors.Is(err, state.ErrUserNotFound) {
				writeUserStoreError(w, err)
				return
			}
			isSelf := err == nil && self != nil && self.ID == target.ID
			isBootstrapAdmin := target.AddedBy == "bootstrap"
			if isSelf || isBootstrapAdmin {
				writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot demote yourself or a bootstrap admin"})
				return
			}
		}
		target.Role = newRole
	}
	if req.DisplayName != nil {
		target.DisplayName = strings.TrimSpace(*req.DisplayName)
	}
	if req.Email != nil {
		target.Email = strings.TrimSpace(*req.Email)
	}
	if req.SlackUserID != nil {
		target.SlackUserID = strings.TrimSpace(*req.SlackUserID)
	}
	updated, err := s.users.UpdateUser(r.Context(), id, func(u *state.User) (*state.User, error) {
		u.Role = target.Role
		u.DisplayName = target.DisplayName
		u.Email = target.Email
		u.SlackUserID = target.SlackUserID
		return u, nil
	})
	if err != nil {
		writeUserStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "user": updated})
}

// handleAdminDeleteUser serves DELETE /api/admin/users/{id}: revokes a
// collaborator. The caller and bootstrap admins cannot be deleted.
func (s *Server) handleAdminDeleteUser(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.requireUserAdmin(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	target, err := s.users.GetUser(r.Context(), id)
	if err != nil {
		writeUserStoreError(w, err)
		return
	}
	self, err := s.users.LookupByGitHub(r.Context(), caller.User)
	if err != nil && !errors.Is(err, state.ErrUserNotFound) {
		writeUserStoreError(w, err)
		return
	}
	if err == nil && self != nil && self.ID == target.ID {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot delete your own account"})
		return
	}
	if target.AddedBy == "bootstrap" && target.Role == state.UserRoleAdmin {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot remove a bootstrap admin"})
		return
	}
	if err := s.users.DeleteUser(r.Context(), id); err != nil {
		writeUserStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}
