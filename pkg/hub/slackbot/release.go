// In-thread !release [tag] command (issue #684): cut a GitHub release (and
// its tag) straight from a /audit session thread whose verdict is READY, so
// a Slack user never has to leave Slack to close the audit → release loop.
//
// The gate mirrors runSubmit/runClose: the thread must resolve to a
// session-keyed key whose mapped session is a pre-release audit session with
// a READY verdict (the AuditReleaseTarget seam — hub.Server.AuditReleaseTarget
// — enforces both in one call), and the sender must hold PermWrite on the
// resolved repo via the fail-closed authCheck. Release creation goes through
// the shared hub.CreateRelease core (the same tested path POST
// /api/board/releases uses), minting the GitHub App installation token via
// the Config.Tokens seam — same as the /solve and /fix comments — since the
// Slack path has no browser-held user token.
package slackbot

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// maxReleaseTagRunes mirrors the board handler's tag cap (GitHub releases cap
// tag names at 100 chars; the hub mirrors it up front for a clearer error).
const maxReleaseTagRunes = 100

// releaseSemverTagRE matches a full semver tag with an optional "v" prefix
// and optional pre-release suffix (the exact shape ui/static/cutrelease.js's
// suggestNextTag matches: "v1.2.3", "v1.2.3-rc.1", "1.2.3" qualify; anything
// else does not).
var releaseSemverTagRE = regexp.MustCompile(`^v?(\d+)\.(\d+)\.(\d+)(-.+)?$`)

// suggestNextTag ports ui/static/cutrelease.js's suggestNextTag to Go so the
// Slack and web paths derive the same suggested tag: it returns the
// same-prefix next patch version of a tag ("v1.2.3" -> "v1.2.4",
// "v1.2.3-rc.1" -> "v1.2.4", "1.2.3" -> "v1.2.4"), dropping any pre-release
// suffix; "" when the tag is not a full semver tag.
func suggestNextTag(tag string) string {
	tag = strings.TrimSpace(tag)
	m := releaseSemverTagRE.FindStringSubmatch(tag)
	if m == nil {
		return ""
	}
	prefix := ""
	if strings.HasPrefix(tag, "v") {
		prefix = "v"
	}
	patch, err := strconv.Atoi(m[3])
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s%s.%s.%d", prefix, m[1], m[2], patch+1)
}

// validReleaseTag reports whether tag is acceptable as an explicit release
// tag: at most 100 characters, no whitespace or control characters (the same
// rules POST /api/board/releases validates up front).
func validReleaseTag(tag string) bool {
	if utf8.RuneCountInString(tag) > maxReleaseTagRunes {
		return false
	}
	for _, r := range tag {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// runRelease implements the in-thread !release [tag] command (issue #684):
// resolve the audit session from the thread mapping (only session-keyed
// threads whose session is a READY pre-release audit qualify), enforce
// PermWrite+ on the session's repo (fail-closed, same gate as runSubmit/
// runClose), then create the GitHub release with an explicit tag argument or
// the next patch bump derived from l.latestTag(repo). The release POST runs
// through the hub's shared CreateRelease core with a GitHub App installation
// token; the created tag and release URL are replied in-thread.
func (l *Listener) runRelease(ctx context.Context, userID, channel, threadTS, text string, fail func(string)) {
	const usage = "usage: !release [tag], run inside an /audit session thread with a READY verdict"
	if l.tokens == nil {
		fail("!release requires a GitHub App installation token (none is configured on this hub)")
		return
	}
	if l.releaseCreator == nil {
		fail("!release requires the hub's release creation surface (not configured on this hub)")
		return
	}
	if threadTS == "" || l.threads == nil {
		fail(usage)
		return
	}
	if channel == "" {
		channel = l.channel
	}
	key, ok, err := l.threads.LookupByThread(ctx, channel, threadTS)
	if err != nil {
		fail("thread lookup failed: " + err.Error())
		return
	}
	if !ok {
		fail(usage)
		return
	}
	// Only session-keyed threads qualify: pr:/issue:/repo#N keys are
	// notification roots, not sessions (same filter as runSubmit/runClose).
	if strings.HasPrefix(key, "pr:") || strings.HasPrefix(key, "issue:") || strings.Contains(key, "#") {
		fail("!release only works inside an /audit session thread")
		return
	}
	// Audit + READY gate (issue #684): the seam resolves the repo only for
	// pre-release audit sessions whose ingested verdict is READY, so both
	// rejections collapse to this one in-thread error.
	repo := ""
	if l.auditReleaseTarget != nil {
		if r, ok := l.auditReleaseTarget(ctx, key); ok {
			repo = strings.TrimSpace(r)
		}
	}
	if repo == "" {
		fail("!release only works inside an /audit session thread with a READY verdict")
		return
	}
	// Repo-scope gate (issue #584/#684): a release is a GitHub write on the
	// resolved repo, so require PermWrite+ — fail closed when the repo
	// cannot be resolved, exactly like runSubmit/runClose. With no Authorizer
	// configured authCheck always allows (repo-scope enforcement off).
	if _, deny := l.authCheck(ctx, userID, repo, hub.PermWrite); deny != "" {
		l.logf("slackbot: !release denied for session %s: %s", key, deny)
		fail(deny)
		return
	}
	// Tag resolution: an explicit argument wins (validated like the board
	// handler); otherwise bump the latest known tag's patch version. A repo
	// with no known tag (e.g. a HEAD-scope audit) has no bump base and must
	// be given an explicit tag.
	tag := strings.TrimSpace(text)
	if tag != "" {
		if !validReleaseTag(tag) {
			fail("invalid tag: must be at most 100 characters with no whitespace or control characters")
			return
		}
	} else {
		last := ""
		if l.latestTag != nil {
			if t, ok := l.latestTag(repo); ok {
				last = strings.TrimSpace(t)
			}
		}
		tag = suggestNextTag(last)
		if tag == "" {
			fail("no previous release tag is known for " + repo + "; pass an explicit tag: !release <tag>")
			return
		}
	}
	tok, err := l.tokens.Token(ctx)
	if err != nil {
		l.logf("slackbot: !release token mint failed: %v", err)
		fail("could not mint a GitHub App token: " + err.Error())
		return
	}
	release, err := l.releaseCreator(ctx, tok, hub.ReleaseRequest{Repo: repo, TagName: tag})
	if err != nil {
		l.logf("slackbot: !release create failed for %s: %v", repo, err)
		fail("github release create failed: " + err.Error())
		return
	}
	tagName := release.TagName
	if tagName == "" {
		tagName = tag
	}
	msg := "✅ Cut release " + slackEscape(tagName)
	if release.HTMLURL != "" {
		msg += ": " + release.HTMLURL
	}
	payload := map[string]any{
		"channel": channel,
		"text":    msg,
	}
	if threadTS != "" {
		payload["thread_ts"] = threadTS
	}
	if _, _, err := l.postChat(ctx, payload); err != nil {
		l.logf("slackbot: !release confirmation reply failed: %v", err)
	}
}
