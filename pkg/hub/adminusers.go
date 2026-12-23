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
// delete or demote themselves, and no admin can delete a bootstrap-seeded
// user of any role (AddedBy == "bootstrap"): UpsertBootstrapUsers
// re-inserts rows absent from auth.allowedUsers / --slack-user-map on every
// hub startup, so a database-side removal would silently resurrect on the
// next restart — bootstrap users must be removed from the Helm/startup auth
// flags instead. Demoting a bootstrap admin and promoting a bootstrap
// member are likewise refused, since the guards key off AddedBy alone and
// such edits would move rows between the protected and manageable classes
// with no in-product path back. Role edits between non-admin roles on
// bootstrap rows are refused for the same reason: the startup re-seed
// re-applies the flag-derived role unconditionally, so the edit would
// silently revert on the next restart (roles on bootstrap rows are
// flag-owned). Profile deltas are the one conscious exception: display
// name and email edits are allowed on bootstrap rows and persist across
// restarts, because UpsertBootstrapUsers only overwrites profile fields
// the seed actually carries (buildBootstrapUsers stamps no display name
// or email). A seed-carried Slack id is re-applied on restart only while
// the row's link stays flag-sourced: the first runtime link/unlink stamps
// SlackLinkSource "runtime" and the re-seed never clobbers it (issue #883).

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
	// A Slack id invited through the API is runtime-owned provenance (issue #883).
	newUser := &state.User{
		DisplayName: strings.TrimSpace(req.DisplayName),
		GitHubLogin: req.GitHubLogin,
		Email:       strings.TrimSpace(req.Email),
		SlackUserID: strings.TrimSpace(req.SlackUserID),
		Role:        role,
		AddedBy:     caller.User,
	}
	if newUser.SlackUserID != "" {
		newUser.SlackLinkSource = state.SlackLinkSourceRuntime
	}
	created, err := s.users.CreateUser(r.Context(), newUser)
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

// Sentinel errors returned by the UpdateUser closure below so guard
// verdicts are evaluated against the fresh row under the store's
// serialization lock (never a pre-read snapshot).
var (
	errAdminUserGuard     = errors.New("admin users: self/bootstrap demotion refused")
	errBootstrapPromotion = errors.New("admin users: bootstrap-seeded promotion refused")
	errBootstrapRoleEdit  = errors.New("admin users: bootstrap-seeded role edit refused")
)

// handleAdminUpdateUser serves PATCH /api/admin/users/{id}: role edits,
// profile updates, and Slack linking. Every requested field delta is
// applied onto the fresh row inside the UpdateUser closure (which runs
// under the store's serialization lock), so concurrent edits to different
// fields never clobber each other and the guards see the committed state.
// Demoting the caller or a bootstrap admin is refused (403) so no admin
// path can lock the hub out, and a demotion that would vacate every hub
// admin — including the concurrent double-demotion the per-row guards
// cannot see — is refused (409) by the store's last-admin guard
// (issue #883). Promoting a bootstrap-provenance member is
// also refused (403) because the lockout guards key off AddedBy provenance
// (immutable), which would make the promoted row permanently irremovable.
// Role edits between non-admin roles on bootstrap-seeded rows are refused
// (403) for the same silent-resurrection reason as DELETE: the startup
// re-seed re-applies the flag-derived role, so the edit would vanish on
// the next hub restart. Profile deltas (display name, email, Slack) remain
// allowed on bootstrap rows — display name/email edits persist because the
// seed carries neither, and a Slack delta stamps runtime provenance so the
// re-seed never re-applies the flag id over it (issue #883).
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
	newRole := state.UserRoleMember
	roleChanged := false
	if req.Role != nil {
		parsed, valid := parseUserRole(*req.Role)
		if !valid {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "role must be admin, member, or readonly"})
			return
		}
		newRole = parsed
		roleChanged = true
	}
	// Resolve the caller's own row before taking the store lock (the
	// closure must not issue nested store calls): the self-demote guard
	// then compares ids against the locked target row.
	var selfID string
	if self, err := s.users.LookupByGitHub(r.Context(), caller.User); err == nil && self != nil {
		selfID = self.ID
	} else if err != nil && !errors.Is(err, state.ErrUserNotFound) {
		writeUserStoreError(w, err)
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	updated, err := s.users.UpdateUser(r.Context(), id, func(u *state.User) (*state.User, error) {
		if roleChanged {
			if newRole != u.Role && u.Role == state.UserRoleAdmin {
				if selfID == u.ID || u.AddedBy == "bootstrap" {
					return nil, errAdminUserGuard
				}
			}
			// AddedBy is immutable provenance: a bootstrap-seeded member
			// promoted to admin would become permanently irremovable, since
			// every demote/delete guard keys off provenance. A no-op write
			// (row is already a bootstrap admin and admin is the target role)
			// is not a promotion, so it passes — a full-form client resubmitting
			// the current role must not have its other deltas dropped.
			if u.AddedBy == "bootstrap" && newRole == state.UserRoleAdmin && u.Role != state.UserRoleAdmin {
				return nil, errBootstrapPromotion
			}
			// Roles on bootstrap-seeded rows are flag-owned: the startup
			// re-seed re-applies the flag-derived role to every non-admin
			// bootstrap row (UpsertBootstrapUsers refreshes existing.Role
			// unconditionally), so a member/readonly role edit here would
			// return 200 and then silently revert on the next hub restart —
			// the same silent-resurrection class the DELETE refusal
			// prevents. A no-op write (row already carries the target role)
			// is not an edit and passes, so a full-form client resubmitting
			// the current role keeps its other deltas.
			if u.AddedBy == "bootstrap" && newRole != u.Role {
				return nil, errBootstrapRoleEdit
			}
			u.Role = newRole
		}
		// Apply only the requested deltas onto the fresh row so fields the
		// caller did not touch (possibly edited concurrently) survive.
		if req.DisplayName != nil {
			u.DisplayName = strings.TrimSpace(*req.DisplayName)
		}
		if req.Email != nil {
			u.Email = strings.TrimSpace(*req.Email)
		}
		if req.SlackUserID != nil {
			u.SlackUserID = strings.TrimSpace(*req.SlackUserID)
			// Runtime provenance (issue #883): the re-seed must not re-apply the flag id.
			u.SlackLinkSource = state.SlackLinkSourceRuntime
		}
		return u, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, errAdminUserGuard):
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot demote yourself or a bootstrap admin"})
		case errors.Is(err, errBootstrapPromotion):
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot promote a bootstrap-seeded user to admin: the row would become permanently protected with no in-product path back"})
		case errors.Is(err, errBootstrapRoleEdit):
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot change the role of a bootstrap-seeded user: the role is re-applied from the Helm/startup auth flags on every restart, so edit it there instead"})
		case errors.Is(err, state.ErrLastAdmin):
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot demote the last hub admin: at least one admin must remain"})
		default:
			writeUserStoreError(w, err)
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "user": updated})
}

// handleAdminDeleteUser serves DELETE /api/admin/users/{id}: revokes a
// collaborator. The caller and any bootstrap-seeded user (AddedBy ==
// "bootstrap", of any role) cannot be deleted: startup re-seeding would
// resurrect the row on the next hub restart, so bootstrap users must be
// removed from the Helm/startup auth flags instead. Deleting an admin
// that would vacate every hub admin — including the concurrent
// mutual-deletion the per-row self guard cannot see — is refused (409)
// by the store's last-admin guard, the delete analogue of the demotion
// guard on the PATCH path (issue #883).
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
	if target.AddedBy == "bootstrap" {
		writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "cannot remove a bootstrap-seeded user: bootstrap entries are re-seeded from the Helm/startup auth flags on restart, so remove them there instead"})
		return
	}
	if err := s.users.DeleteUser(r.Context(), id); err != nil {
		if errors.Is(err, state.ErrLastAdmin) {
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": "cannot remove the last hub admin: at least one admin must remain"})
			return
		}
		writeUserStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}
