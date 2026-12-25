// In-thread !release [tag] [--release] command (issue #684): cut a release
// straight from a /audit session thread whose verdict is READY, so a Slack
// user never has to leave Slack to close the audit → release loop. Tag-first
// by default (issue #755, aligning with ui/static/cutrelease.js): repos
// without a release workflow get a lightweight tag with no GitHub Release
// object unless the command carries the explicit --release flag.
//
// The gate mirrors runSubmit/runClose: the thread must resolve to a
// session-keyed key whose mapped session is a pre-release audit session with
// a READY verdict (the AuditReleaseTarget seam — hub.Server.AuditReleaseTarget
// — enforces both in one call), and the sender must hold PermWrite on the
// resolved repo via the fail-closed authCheck. Release cutting goes through
// the dispatch-aware hub.CutRelease core (issue #723, the ReleaseDispatcher
// seam): repos whose cut-release flow lives in their own release workflow get
// that workflow dispatched; repos without one get the tag-only cut (or a
// published GitHub Release with --release); the ReleaseCreator seam
// (hub.Server.CreateRelease) is the pre-#723 fallback. Both run on the hub's
// GitHub App installation token minted via the Config.Tokens seam — same as
// the /solve and /fix comments — since the Slack path has no browser-held
// user token.
package slackbot

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// maxReleaseTagRunes mirrors the board handler's tag cap (GitHub releases cap
// tag names at 100 chars; the hub mirrors it up front for a clearer error).
const maxReleaseTagRunes = 100

// releaseRecentWindow bounds !release duplicate suppression (issue #684
// review): a repeat !release for the same repo+tag handled within this
// window is answered from the ledger instead of racing a second GitHub
// create — releases are public side effects, so a double send, a redelivered
// envelope, or a rapid re-run must produce one cut, not two notifications.
// Beyond the window a repeat is allowed again (the release may have been
// deleted upstream and legitimately re-cut).
const releaseRecentWindow = 5 * time.Minute

// releaseCutEntry is one !release ledger slot (keyed "repo|tag[|release]" on
// the Listener — the |release suffix marks an explicit --release cut so a
// tag-only cut does not suppress a later explicit release retry, issue
// #755). A slot is pending (done=false) from claim until the creator
// call returns, so concurrent invocations serialize onto a single create;
// on success it records the completion time and release URL for the
// idempotent repeat reply.
type releaseCutEntry struct {
	at   time.Time
	url  string
	done bool
}

// releaseForget drops cutKey from the ledger (expired claim, or a failed
// create whose retry must be allowed). Callers hold releaseMu.
func (l *Listener) releaseForget(cutKey string) {
	delete(l.releaseCuts, cutKey)
	for i, k := range l.releaseCutOrder {
		if k == cutKey {
			l.releaseCutOrder = append(l.releaseCutOrder[:i], l.releaseCutOrder[i+1:]...)
			break
		}
	}
}

// releaseClaim (re)claims cutKey as a pending cut at now, evicting the
// oldest ledger entries past maxSeenKeys first (FIFO, mirroring the
// envelope-dedup set's bounded eviction). Callers hold releaseMu.
func (l *Listener) releaseClaim(cutKey string, now time.Time) {
	for len(l.releaseCuts) >= maxSeenKeys {
		l.releaseForget(l.releaseCutOrder[0])
	}
	l.releaseCutOrder = append(l.releaseCutOrder, cutKey)
	l.releaseCuts[cutKey] = releaseCutEntry{at: now}
}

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

// runRelease implements the in-thread !release [tag] [--release] command
// (issue #684, tag-first default #755): resolve the audit session from the
// thread mapping (only session-keyed threads whose session is a READY
// pre-release audit qualify), enforce PermWrite+ on the session's repo
// (fail-closed, same gate as runSubmit/runClose), then cut with an explicit
// tag argument or the next patch bump derived from l.latestTag(repo). The
// cut runs through the dispatch-aware hub.CutRelease core with a GitHub App
// installation token (issue #723): when the repo has a release workflow it
// is dispatched, and a detection error fails closed (reported in-thread,
// never a silent fallback). Without a release workflow the default is the
// tag-only cut (lightweight tag, no GitHub Release — the same default the
// web UI ships, issue #755); the trailing --release flag opts into a
// published GitHub Release. The outcome is replied in-thread naming the path
// that ran. A repeat or racing !release for the same repo+tag+mode within
// releaseRecentWindow is suppressed by the ledger: concurrent callers get an
// in-flight notice and repeats get the original cut replied instead of a
// second create. A failed cut that landed upstream despite a lost response
// (timeout or decode failure) is recognized via per-path recovery —
// TagExists for tag-path errors (hub.ErrTagCutFailure), ReleaseExists for
// release-path errors — and recorded as an idempotent cut instead of failing
// retries; dispatch-path failures (hub.ErrDispatchCutFailure) skip recovery
// entirely and always surface the error (issue #724 review). Tag-first cuts
// (a successful cut.Tagged and the tag-recovery branch) publish no
// release_created event, so they arm the release watch (issue #961) directly
// through the ReleaseWatchArmer seam; the dispatch and explicit-release paths
// arm through ReleasePublisher → publishReleaseCreated instead, and
// armReleaseWatch's dedup stays the single arbiter between the two.
func (l *Listener) runRelease(ctx context.Context, userID, channel, threadTS, text string, fail func(string)) {
	const usage = "usage: !release [tag] [--release], run inside an /audit session thread with a READY verdict"
	if l.tokens == nil {
		fail("!release requires a GitHub App installation token (none is configured on this hub)")
		return
	}
	if l.releaseCreator == nil && l.releaseDispatcher == nil {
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
	// Trailing --release flag (issue #755): opts into a published GitHub
	// Release when the repo has no release workflow. Flag-only "!release
	// --release" is valid (the tag falls through to the next-patch bump).
	createRelease := false
	args := strings.Fields(text)
	if len(args) > 0 && args[len(args)-1] == "--release" {
		createRelease = true
		args = args[:len(args)-1]
	}
	// Tag resolution: an explicit argument wins (validated like the board
	// handler); otherwise bump the latest known tag's patch version. A repo
	// with no known tag (e.g. a HEAD-scope audit) has no bump base and must
	// be given an explicit tag.
	tag := strings.TrimSpace(strings.Join(args, " "))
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
	// Idempotency guard (issue #684 review): claim the repo|tag[|release]
	// ledger slot before the creator runs so a repeat or racing !release
	// cannot race a second GitHub create for the same tag and mode — a repeat
	// within releaseRecentWindow gets the original cut replied, and a
	// concurrent invocation while the create is in flight gets an in-flight
	// notice. The |release suffix keeps a tag-only cut from suppressing a
	// later explicit --release retry (issue #755).
	now := time.Now()
	if l.releaseNow != nil {
		now = l.releaseNow()
	}
	cutKey := repo + "|" + tag
	if createRelease {
		cutKey += "|release"
	}
	l.releaseMu.Lock()
	if entry, ok := l.releaseCuts[cutKey]; ok {
		switch {
		case !entry.done && now.Sub(entry.at) <= releaseRecentWindow:
			l.releaseMu.Unlock()
			fail("a !release for " + slackEscape(tag) + " is already in flight; wait for it to finish before retrying")
			return
		case entry.done && now.Sub(entry.at) <= releaseRecentWindow:
			l.releaseMu.Unlock()
			msg := "✅ Already cut release " + slackEscape(tag)
			if entry.url != "" {
				msg += ": " + entry.url
			}
			l.postReleaseReply(ctx, channel, threadTS, msg)
			return
		}
		// Expired entry (or a stale pending claim past the window): drop it
		// and fall through to a fresh create.
		l.releaseForget(cutKey)
	}
	l.releaseClaim(cutKey, now)
	l.releaseMu.Unlock()
	// Dispatch-aware cut (issues #723, #755): prefer the CutRelease core
	// (dispatch the repo's release workflow when it has one, else the
	// tag-first default, else CreateRelease with --release); a
	// workflow-detection error fails closed here — the core never falls back
	// to another path, and the error is surfaced in-thread below.
	cutReq := hub.ReleaseRequest{Repo: repo, TagName: tag, CreateGitHubRelease: createRelease}
	var cut hub.ReleaseCutResult
	if l.releaseDispatcher != nil {
		cut, err = l.releaseDispatcher(ctx, tok, cutReq)
	} else {
		var release hub.ReleaseResult
		release, err = l.releaseCreator(ctx, tok, cutReq)
		cut = hub.ReleaseCutResult{Release: release}
	}
	if err != nil {
		l.logf("slackbot: !release create failed for %s: %v", repo, err)
		// Lost-response recovery (issue #684 review): a cut error does not
		// prove nothing exists upstream — the POST may have landed and the
		// response lost to a timeout or a decode failure. Recovery is
		// per-path: tag-path errors (hub.ErrTagCutFailure, issue #755)
		// check TagExists; every other non-dispatch error keeps the
		// create-path ReleaseExists check. On a hit, record the cut as done
		// and post the idempotent reply instead of leaving the user with a
		// raw upstream error that retries can never clear.
		//
		// Dispatch-path failures (hub.ErrDispatchCutFailure, issue #724
		// review) must never take any recovery branch: the existence premise
		// (cut exists ⇒ the call landed) breaks when the error came from
		// workflow detection or a dispatch POST — a hard failure would
		// falsely report "Already cut" for a cut that never happened, and a
		// missing object cannot rule out a landed-but-lost dispatch. Report
		// the failure and release the claim instead.
		tagCut := errors.Is(err, hub.ErrTagCutFailure)
		recovered := false
		switch {
		case errors.Is(err, hub.ErrDispatchCutFailure):
			// No recovery for dispatch-path errors.
		case tagCut && l.tagExists != nil && l.tagExists(ctx, tok, repo, tag):
			recovered = true
		case !tagCut && l.releaseExists != nil && l.releaseExists(ctx, tok, repo, tag):
			recovered = true
		}
		if recovered {
			l.logf("slackbot: !release create for %s failed but the cut exists upstream; recording the cut", repo)
			l.releaseMu.Lock()
			l.releaseCuts[cutKey] = releaseCutEntry{at: now, done: true}
			l.releaseMu.Unlock()
			if tagCut {
				// A tag cut creates no GitHub Release object, so there is no
				// release_created event to record (matching the board tag
				// path); the reply names the path that ran. The cut landed
				// upstream, so arm the release watch (issue #961) directly:
				// there is no release_created publication to arm through.
				if l.releaseWatchArmer != nil {
					l.releaseWatchArmer(repo, tag, key)
				}
				l.postReleaseReply(ctx, channel, threadTS, "✅ Tagged "+repo+" "+slackEscape(tag))
				return
			}
			// Deliberately publish the event (#691 review): the release exists
			// upstream, so leaving the event log without a record would silently
			// miss a cut. Origin "slack" keeps the notifier from re-posting (the
			// reply below is the confirmation); html_url is left empty because
			// the create response was lost and the URL is unknown.
			if l.releasePublisher != nil {
				l.releasePublisher(repo, tag, "", key, "slack")
			}
			l.postReleaseReply(ctx, channel, threadTS, "✅ Already cut release "+slackEscape(tag))
			return
		}
		// Release the claim so the user can retry (e.g. after fixing the tag).
		l.releaseMu.Lock()
		l.releaseForget(cutKey)
		l.releaseMu.Unlock()
		fail("github release create failed: " + err.Error())
		return
	}
	if cut.Tagged {
		// Tag-only cut (issue #755): a lightweight tag with no GitHub Release
		// object — the tag push fired the repo's tag-triggered workflows.
		// Mark the ledger entry done with an empty URL so repeats are
		// suppressed, and publish nothing (no Release was created). The
		// tag-first cut is the DEFAULT shape (issue #755) and publishes no
		// release_created event, so arm the release watch (issue #961)
		// directly through the seam — armReleaseWatch's dedup stays the
		// single arbiter. The dispatch and explicit-release paths arm
		// through releasePublisher → publishReleaseCreated instead and must
		// not call this seam.
		l.releaseMu.Lock()
		l.releaseCuts[cutKey] = releaseCutEntry{at: now, done: true}
		l.releaseMu.Unlock()
		if l.releaseWatchArmer != nil {
			l.releaseWatchArmer(repo, tag, key)
		}
		l.postReleaseReply(ctx, channel, threadTS, "✅ Tagged "+repo+" "+slackEscape(tag))
		return
	}
	if cut.Dispatched {
		// The cut ran as a workflow dispatch: GitHub answered the dispatch
		// POST with 204 and no run object, so there is no release URL to
		// render — keep the ledger entry done with an empty URL so repeats
		// are suppressed, and publish the event with an empty html_url.
		msg := "✅ Cut release " + slackEscape(tag) + " via workflow dispatch " + slackEscape(cut.Workflow)
		l.releaseMu.Lock()
		l.releaseCuts[cutKey] = releaseCutEntry{at: now, done: true}
		l.releaseMu.Unlock()
		if l.releasePublisher != nil {
			l.releasePublisher(repo, tag, "", key, "slack")
		}
		l.postReleaseReply(ctx, channel, threadTS, msg)
		return
	}
	release := cut.Release
	tagName := release.TagName
	if tagName == "" {
		tagName = tag
	}
	msg := "✅ Cut release " + slackEscape(tagName)
	if release.HTMLURL != "" {
		msg += ": " + release.HTMLURL
	}
	l.releaseMu.Lock()
	l.releaseCuts[cutKey] = releaseCutEntry{at: now, url: release.HTMLURL, done: true}
	l.releaseMu.Unlock()
	// Announce the cut on the hub event stream (issue #685) with the audit
	// session id (the thread key resolved to a session above) and origin
	// "slack": the notifier records the event but skips re-posting it,
	// because the in-thread reply below is already the confirmation.
	if l.releasePublisher != nil {
		l.releasePublisher(repo, tagName, release.HTMLURL, key, "slack")
	}
	l.postReleaseReply(ctx, channel, threadTS, msg)
}

// postReleaseReply posts an in-thread !release reply (success, idempotent
// repeat, or confirmation). Failures are logged, never propagated: the
// release side effect already happened and must not look failed.
func (l *Listener) postReleaseReply(ctx context.Context, channel, threadTS, msg string) {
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
