// Package draftseam owns the planner draft-message seam-key contract shared
// by the notifier (issue #647, which records each posted draft message's
// (channel, ts) under "<sessionID>#draft:<ordinal>#<fingerprint>" in the
// notify.ThreadStore) and the Slack reaction handler (issue #656, which
// resolves a reaction_added against that key).
//
// Why the fingerprint (issue #656 review): the seam key carries the draft's
// hub ordinal, but the hub's submission surface (Server.SubmitPlannerDraftsSelected)
// re-extracts drafts from the LATEST assistant message at reaction time. If
// the planner re-drafted after the draft messages were posted, a reaction on
// an older message would otherwise submit whatever now occupies that ordinal.
// Recording the reacted draft's title fingerprint alongside the ordinal lets
// the handler detect that drift and refuse instead of silently substituting a
// different draft. The contract lives in its own leaf package because the
// writer (pkg/hub/notify) cannot import pkg/hub — pkg/hub imports notify —
// while both sides must agree on the key shape and fingerprint byte-for-byte.
package draftseam

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
)

const (
	// marker separates the session id from the ordinal in a seam key; it
	// matches the notification-root namespace ("pr:<repo>#<N>") so the
	// slackbot's session-key guards ("#" keys never resolve to a session)
	// keep treating draft threads as non-session roots.
	marker = "#draft:"
	// fingerprintLen is the fingerprint length in hex chars (the low 48
	// bits of an FNV-1a-64 — within one session's draft chain, a 48-bit
	// collision is not a practical concern).
	fingerprintLen = 12
)

// NormalizeTitle canonicalizes a draft title for fingerprinting: trimmed and
// with every internal whitespace run collapsed to a single space. Both sides
// of the seam extract the title with mirrored regexes (pkg/hub extractIssueDraft
// vs pkg/hub/notify extractSlackifierDraftFacts), so normalization absorbs
// any residual whitespace-shape difference between the two extraction paths.
func NormalizeTitle(title string) string {
	return strings.Join(strings.Fields(title), " ")
}

// TitleFingerprint returns the lowercase hex fingerprint (low 48 bits of an
// FNV-1a-64 over the normalized title, rendered as 12 hex chars) of the
// title. Pure and stable: the notifier computes it for the reacted draft's
// title when posting the seam key, and the reaction handler recomputes it
// for the draft currently occupying that ordinal.
func TitleFingerprint(title string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(NormalizeTitle(title)))
	return fmt.Sprintf("%0*x", fingerprintLen, h.Sum64()&0xffffffffffff)
}

// Key builds a seam key for a posted draft message:
// "<sessionID>#draft:<ordinal>#<fingerprint>", where ordinal is the draft's
// 0-based hub index (the SubmitPlannerDraftsSelected index space) and
// fingerprint is TitleFingerprint of the draft's title as posted.
func Key(sessionID string, ordinal int, fingerprint string) string {
	return sessionID + marker + strconv.Itoa(ordinal) + "#" + fingerprint
}

// Parse splits a seam key into its session id, 0-based ordinal, and title
// fingerprint. Fail closed: anything that is not a canonical seam key
// reports ok=false and the caller stays inert — that includes the pre-
// fingerprint legacy shape "<sessionID>#draft:<i>" (such entries were
// written before the fingerprint contract existed, so a reaction against
// them cannot be drift-verified), session roots, "pr:"/"issue:"/"repo#N"
// notification roots, non-canonical ordinals ("01", "-1"), and malformed
// fingerprints.
func Parse(key string) (sessionID string, ordinal int, fingerprint string, ok bool) {
	sessionID, rest, found := strings.Cut(key, marker)
	if !found || sessionID == "" || rest == "" {
		return "", 0, "", false
	}
	ordPart, fpPart, found := strings.Cut(rest, "#")
	if !found || !validFingerprint(fpPart) {
		return "", 0, "", false
	}
	ordinal, err := strconv.Atoi(ordPart)
	if err != nil || ordinal < 0 || strconv.Itoa(ordinal) != ordPart {
		return "", 0, "", false
	}
	return sessionID, ordinal, fpPart, true
}

// validFingerprint reports whether fp is exactly fingerprintLen lowercase
// hex chars (the shape TitleFingerprint emits).
func validFingerprint(fp string) bool {
	if len(fp) != fingerprintLen {
		return false
	}
	for _, c := range fp {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Task-backed seam keys (issue #699): a TaskStore task's draft message is
// recorded under "<sessionID>#task:<taskID>" instead of the fingerprinted
// "#draft:" ordinal key. The task id is the durable identity, so no title
// fingerprint is needed (the reaction path resolves the task through
// TaskStore.LookupByNotification, not the ordinal).
const taskMarker = "#task:"

// TaskKey builds a task-backed seam key for a posted draft message:
// "<sessionID>#task:<taskID>". The "#" separator keeps the key in the
// non-session notification-root namespace, exactly like the "#draft:" keys.
func TaskKey(sessionID, taskID string) string {
	return sessionID + taskMarker + taskID
}

// ParseTaskKey splits a task-backed seam key into its session id and task
// id. Fail closed: anything that is not a canonical task key (including the
// "#draft:" seam shape and every other notification-root key) reports
// ok=false and the caller stays inert.
func ParseTaskKey(key string) (sessionID, taskID string, ok bool) {
	sessionID, taskID, found := strings.Cut(key, taskMarker)
	if !found || sessionID == "" || taskID == "" {
		return "", "", false
	}
	return sessionID, taskID, true
}
