package hub

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// releaseProbeBudgetCeiling is the absolute cap on the FetchCompare
	// budget for release resolution per repo per tag-set change. The budget
	// is normally sized from actual need (unresolved merged PRs × the
	// per-PR probe count, tags + slack, since every resolution crawls the
	// tag list oldest-first); the ceiling bounds pathological repos so one
	// tag-set change cannot burn through the GitHub hourly rate limit.
	releaseProbeBudgetCeiling = 1000
	// releaseProbeBudgetDefault is the fallback budget when a repo's budget
	// has not been sized yet for the current tag set (missing map key).
	releaseProbeBudgetDefault = 200
)

// semverTagRe matches full "vMAJOR.MINOR.PATCH" tags with an optional
// pre-release suffix (e.g. v0.1.10, v1.0.0-rc.1). Floating aliases like
// "v0" or "v0.1" and non-version tags (e.g. "snapshot-1") do not match.
var semverTagRe = regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)(-.+)?$`)

// semverParts is a parsed full-semver tag used for numeric ordering.
type semverParts struct {
	major, minor, patch int
	pre                 string // "" when absent, e.g. "-rc.1"
}

func parseSemverTag(tag string) (semverParts, bool) {
	m := semverTagRe.FindStringSubmatch(tag)
	if m == nil {
		return semverParts{}, false
	}
	maj, err1 := strconv.Atoi(m[1])
	min, err2 := strconv.Atoi(m[2])
	pat, err3 := strconv.Atoi(m[3])
	if err1 != nil || err2 != nil || err3 != nil {
		return semverParts{}, false
	}
	return semverParts{maj, min, pat, m[4]}, true
}

// semverNumericIdent reports whether id is a numeric semver identifier (digits
// only) and returns it with leading zeros stripped for integer comparison
// ("0" for all-zero ids). The stripped form lets us compare arbitrarily large
// numbers by (length, lexicographic) without overflow.
func semverNumericIdent(id string) (string, bool) {
	if id == "" {
		return "", false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return "", false
		}
	}
	trimmed := strings.TrimLeft(id, "0")
	if trimmed == "" {
		trimmed = "0"
	}
	return trimmed, true
}

// compareSemverPre compares two pre-release suffixes per semver §11. Suffixes
// may include the leading "-". Identifiers are split on "." and compared in
// order: all-numeric identifiers compare as integers, other identifiers
// compare as ASCII strings, and a numeric identifier always sorts lower than
// an alphanumeric one. When one identifier list is a prefix of the other, the
// shorter list sorts lower. Returns -1, 0, or 1.
func compareSemverPre(a, b string) int {
	as := strings.Split(strings.TrimPrefix(a, "-"), ".")
	bs := strings.Split(strings.TrimPrefix(b, "-"), ".")
	for i := 0; i < len(as) && i < len(bs); i++ {
		x, y := as[i], bs[i]
		xn, xIsNum := semverNumericIdent(x)
		yn, yIsNum := semverNumericIdent(y)
		switch {
		case xIsNum && yIsNum:
			if len(xn) != len(yn) {
				if len(xn) < len(yn) {
					return -1
				}
				return 1
			}
			if xn != yn {
				if xn < yn {
					return -1
				}
				return 1
			}
		case xIsNum:
			return -1 // numeric identifiers sort lower than alphanumeric
		case yIsNum:
			return 1
		default:
			if x != y {
				if x < y {
					return -1
				}
				return 1
			}
		}
	}
	switch {
	case len(as) < len(bs):
		return -1 // a prefix identifier list is older
	case len(as) > len(bs):
		return 1
	}
	return 0
}

// sortTagsSemverDesc normalizes a tag list to newest-first for release
// resolution and LatestTags. It also reports whether the list was semver-
// sorted (true); neither order is commit-time ancestry order, so tag
// containment is never guaranteed monotonic and resolveRelease crawls
// oldest-first regardless (see resolveRelease).
//
// When at least one tag parses as full vMAJOR.MINOR.PATCH, it filters the
// list to those semver names and sorts them by true numeric semver: major,
// minor, patch, then pre-release per semver §11 (a tag with a pre-release is
// older than the same x.y.z; suffixes compared dot-by-dot), with tag name
// ascending as a deterministic tie-break. Non-semver aliases are dropped so
// they can never win or shadow a real release.
//
// When no tag parses as full semver (date-based, alias-only, or otherwise
// non-semver repos), it keeps every tag in the order GitHub returned it
// (newest-first per the list-tags API) and reports false. Neither order is
// commit-time ancestry order, so resolveRelease crawls the list oldest-first
// regardless of which order it came back in.
func sortTagsSemverDesc(tags []BoardRelease) ([]BoardRelease, bool) {
	type tagSemver struct {
		release BoardRelease
		parts   semverParts
	}
	kept := make([]tagSemver, 0, len(tags))
	for _, t := range tags {
		parts, ok := parseSemverTag(t.Tag)
		if !ok {
			continue
		}
		kept = append(kept, tagSemver{t, parts})
	}
	if len(kept) == 0 {
		// No real semver releases exist for this repo: drop nothing and
		// keep GitHub's order (not semver-sorted).
		out := make([]BoardRelease, len(tags))
		copy(out, tags)
		return out, false
	}
	sort.SliceStable(kept, func(i, j int) bool {
		a, b := kept[i], kept[j]
		if a.parts.major != b.parts.major {
			return a.parts.major > b.parts.major
		}
		if a.parts.minor != b.parts.minor {
			return a.parts.minor > b.parts.minor
		}
		if a.parts.patch != b.parts.patch {
			return a.parts.patch > b.parts.patch
		}
		if a.parts.pre == b.parts.pre {
			return a.release.Tag < b.release.Tag
		}
		if a.parts.pre == "" {
			return true // no pre-release is newer than a pre-release
		}
		if b.parts.pre == "" {
			return false
		}
		return compareSemverPre(a.parts.pre, b.parts.pre) > 0
	})
	out := make([]BoardRelease, 0, len(kept))
	for _, k := range kept {
		out = append(out, k.release)
	}
	return out, true
}

// fetchTags refreshes the per-repo tag cache. changed reports whether the
// tag set changed (or was first populated); when it does, cached release
// resolutions for the repo are invalidated per
// invalidateReleaseCacheForRepoLocked: resolved chips are IMMUTABLE on
// routine tag polling (#720) and only unreleased markers are dropped, so a
// changed tag set re-probes them on the next sweep. On an additive change
// (strictly newer tags prepended, tagsAreNewerPrefixAdditionsLocked) a
// compare(prevTag...newTag) fast path is also built (#720): one compare per
// added tag resolves every unreleased PR whose merge commit sits in the new
// tag's range, instead of re-crawling the tag list per PR.
func (w *TaskWatcher) fetchTags(ctx context.Context, repo string) bool {
	key := "tags:" + repo
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	tags, newETag, notModified, err := w.fetcher.FetchTags(ctx, repo, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s tags: %v", repo, err)
		return false
	}
	w.mu.Lock()
	w.tagsFetched[repo] = true
	w.mu.Unlock()
	if notModified {
		return false
	}
	if tags == nil {
		tags = []BoardRelease{}
	}
	// Normalize newest-first (semver-sorted when full semver tags exist,
	// GitHub order otherwise) before change detection so the cache is
	// stable across ETag 304/refetch cycles.
	tags, _ = sortTagsSemverDesc(tags)
	w.mu.Lock()
	prev := w.tagsData[repo]
	changed := !jsonDeepEqual(prev, tags)
	w.tagsData[repo] = tags
	if newETag != "" {
		w.etags[key] = newETag
	}
	var invalidated []int
	var fastReq *releaseFastPath
	if changed {
		invalidated = w.invalidateReleaseCacheForRepoLocked(repo)
		// Queue the affected keys in the flush-scoped skip set UNDER THE SAME
		// LOCK HOLD as the invalidation (#445 review): between the unlock and
		// the write-throughs, a concurrent apply source could load this
		// replica's changed_at window, re-apply the stored
		// resolved=true row (its payload updated_at ties with the cached
		// record, so the stale guard cannot tell it apart), and the write-
		// through below would persist the resurrected projection
		// cluster-wide. The PRs loop of any concurrent apply now skips these
		// keys until flushReleaseInvalidation drains them.
		for _, pr := range invalidated {
			w.releaseInvalidatedPending[repo] = append(w.releaseInvalidatedPending[repo], pr)
			w.releaseInvalidatedKeys[fmt.Sprintf("%s#%d", repo, pr)] = true
		}
		// Rebuild the compare(newTag) fast path (#720): on an additive change
		// with a known previous tag, one compare per added tag replaces the
		// per-PR crawl; any other change clears the stale state.
		delete(w.releaseFast, repo)
		w.bumpReleaseFastGenLocked(repo)
		if len(prev) > 0 && strings.TrimSpace(prev[0].Tag) != "" && tagsAreNewerPrefixAdditionsLocked(prev, tags) {
			fastReq = newReleaseFastRequestLocked(prev, tags, strings.TrimSpace(prev[0].Tag), invalidated)
			if fastReq != nil {
				// Tag the request with the current generation so a concurrent
				// tag-set change (whose own delete bumped it) invalidates the
				// publish when the compares return.
				fastReq.gen = w.releaseFastGen[repo]
			}
		}
	}
	w.mu.Unlock()
	if fastReq != nil {
		w.resolveFastPathTags(ctx, repo, fastReq)
	}
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	// Write the invalidated release state through to the store: the clear
	// above only mutates the in-memory maps, so a persisted row still
	// carrying the old ReleaseTag/ReleaseResolved would be resurrected by
	// warm hydration on the next startup — re-applying a stale chip and
	// releaseDone forever, skipping re-resolution against the new tag set.
	// Draining through flushReleaseInvalidation (rather than a bare
	// upsertPRCache loop) both persists the cleared (unresolved) state and
	// prunes the skip-set keys once the write lands: later resolutions in
	// this sweep write fresh results on top, and a store failure keeps the
	// keys pending for the next flush instead of dropping the guard.
	// (invalidated is unused after the queueing above.)
	w.flushReleaseInvalidation(ctx)
	return changed
}

// LatestTags returns the newest known tag per repo (the first entry in each
// repo's list — GitHub list-tags returns newest-first). Repos with an empty
// list or an empty first tag name are skipped. Returns an empty map when
// nothing is known so the JSON field is omitted.
func (w *TaskWatcher) LatestTags() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]string{}
	for repo, tags := range w.tagsData {
		if len(tags) == 0 {
			continue
		}
		if tag := strings.TrimSpace(tags[0].Tag); tag != "" {
			out[repo] = tag
		}
	}
	return out
}

// resolveReleases resolves the release chip for every merged, tracked card
// of each repo — regardless of card poll-eligibility — and reports whether
// anything changed (new fetch data or newly resolved releases). PR state is
// fetched for tracked cards whose PR is not yet cached, so a fresh watcher
// (post hub-restart) discovers merge commits for cards it would never poll.
// Jobs run concurrently on the bounded board-poll worker pool, newest card
// first, so the top of the board resolves first on a cold start. The
// per-repo FetchCompare budget for the current tag set is sized from actual
// need (unresolved merged PRs × the per-PR probe count, capped)
// so budget-starved resolutions complete within the same tag-set change
// instead of waiting for the next tag push.
func (w *TaskWatcher) resolveReleases(ctx context.Context, cards []*taskCard, sweep *sweepState) {
	type releaseJob struct {
		repo string
		card *taskCard
	}
	byRepo := map[string][]*taskCard{}
	repos := make([]string, 0, len(cards))
	jobs := make([]releaseJob, 0, len(cards))
	for _, c := range cards {
		if c == nil || c.prNumber <= 0 {
			continue
		}
		repo := strings.TrimSpace(c.repo)
		if repo == "" {
			continue
		}
		if _, ok := byRepo[repo]; !ok {
			repos = append(repos, repo)
		}
		byRepo[repo] = append(byRepo[repo], c)
	}
	sort.Strings(repos)
	for _, repo := range repos {
		// Without a known, non-empty tag set there is nothing to resolve
		// (no chips are possible), so skip the repo entirely — including
		// its per-card PR fetches.
		w.mu.Lock()
		tagsKnown := w.tagsFetched[repo]
		nTags := len(w.tagsData[repo])
		w.mu.Unlock()
		if !tagsKnown || nTags == 0 {
			continue
		}
		// Queue one job per tracked card whose release is not yet resolved
		// (releaseDone unset); resolveRelease re-checks the cache under the
		// watcher mutex, so a job can never re-probe an already-resolved PR.
		pending := 0
		for _, c := range byRepo[repo] {
			w.mu.Lock()
			done := w.releaseDone[fmt.Sprintf("%s#%d", repo, c.prNumber)]
			w.mu.Unlock()
			if done {
				continue
			}
			jobs = append(jobs, releaseJob{repo: repo, card: c})
			pending++
		}
		if pending == 0 {
			continue
		}
		// No tag order (semver version order OR GitHub's tag-creation order)
		// is commit-time ancestry order: a backport/divergent-line tag can be
		// newer yet not contain the merge commit, so containment is never
		// trusted to be monotonic and every resolution crawls the list
		// oldest-first (worst case nTags compares). Size the budget from
		// that, with per-PR slack, so all resolutions complete within this
		// tag-set change.
		w.ensureReleaseProbeBudget(repo, pending*(nTags+2))
	}
	if len(jobs) == 0 {
		return
	}
	// Newest cards first so the most recent chips appear first.
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].card.prNumber > jobs[j].card.prNumber })
	workers := w.boardPollWorkers
	if workers > len(jobs) {
		workers = len(jobs)
	}
	jobCh := make(chan releaseJob)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobCh {
				// Ensure PR state is known even for cards outside the poll
				// window (fresh watcher after a hub restart).
				if w.getPull(job.repo, job.card.prNumber) == nil {
					if w.fetchPR(ctx, job.repo, job.card.prNumber) {
						sweep.markChanged()
					}
				}
				pr := w.getPull(job.repo, job.card.prNumber)
				if pr == nil || !pr.Merged || pr.MergeCommitSHA == "" {
					continue
				}
				if handled, found := w.applyReleaseFastPath(job.repo, pr); handled {
					// #720: the compare(newTag) fast path decided this PR with
					// zero per-PR probes; persist like any resolution.
					if found {
						sweep.markChanged()
					}
					w.upsertPRCache(ctx, job.repo, job.card.prNumber)
					continue
				}
				res, found := w.resolveRelease(ctx, job.repo, pr)
				if found {
					sweep.markChanged()
				}
				if res {
					// Persist the resolution outcome (found chip or exhausted
					// crawl) so a warm start needs no FetchCompare probes.
					w.upsertPRCache(ctx, job.repo, job.card.prNumber)
				}
			}
		}()
	}
	for _, job := range jobs {
		jobCh <- job
	}
	close(jobCh)
	wg.Wait()
}

// tryReleaseProbe reports whether a release-resolution FetchCompare may be
// issued for repo on the current tag set. It is true while budget remains;
// the budget is sized per tag-set change by resolveReleases (see
// ensureReleaseProbeBudget), falling back to releaseProbeBudgetDefault when
// it has not been sized yet.
func (w *TaskWatcher) tryReleaseProbe(repo string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, ok := w.releaseProbeBudget[repo]
	if !ok {
		n = releaseProbeBudgetDefault
	}
	if n <= 0 {
		return false
	}
	w.releaseProbeBudget[repo] = n - 1
	return true
}

// ensureReleaseProbeBudget initializes the per-repo release-probe budget for
// the current tag set (capped at releaseProbeBudgetCeiling) only when no
// budget has been set yet for this tag set. Once sized (and consumed down to
// 0), subsequent sweeps must not refill it until invalidateReleaseCacheForRepoLocked
// deletes the key on a real tag-set change.
func (w *TaskWatcher) ensureReleaseProbeBudget(repo string, need int) {
	if need <= 0 {
		return
	}
	if need > releaseProbeBudgetCeiling {
		need = releaseProbeBudgetCeiling
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.releaseProbeBudget[repo]; !ok {
		w.releaseProbeBudget[repo] = need
	}
}

// tagsAreNewerPrefixAdditionsLocked reports whether next advances prev forward
// in time without deleting middle tags or inserting out-of-order tags:
//   - at least one tag of prev remains in next (overlapping window, not a
//     disjoint replacement);
//   - every tag in next that prev does not know sits in a strict prefix of next
//     (in the newest-first order);
//   - every tag in prev that next does not keep sits in a strict suffix (tail)
//     of prev — e.g. a fixed 100-tag GitHub API page rolling forward when a
//     new tag is cut (pure deletions with no added tags or a shrinking list
//     are not additions).
//
// An out-of-order push (new tag after a known one) or a non-tail deletion
// (deleted tag before a kept one) fails this check and skips the compare
// fast path (#720); invalidation itself is branch-independent — resolved
// chips are immutable and only unreleased markers are dropped on any tag-set
// change. An empty prev (the first fetch for the repo) is never an
// addition.
func tagsAreNewerPrefixAdditionsLocked(prev, next []BoardRelease) bool {
	if len(prev) == 0 || len(next) == 0 {
		return false
	}
	inPrev := make(map[string]bool, len(prev))
	for _, t := range prev {
		inPrev[t.Tag] = true
	}
	inNext := make(map[string]bool, len(next))
	for _, t := range next {
		inNext[t.Tag] = true
	}
	// Every dropped tag of prev must sit at the tail (after all kept tags).
	seenDropped := false
	kept := 0
	dropped := 0
	for _, t := range prev {
		if inNext[t.Tag] {
			if seenDropped {
				return false
			}
			kept++
			continue
		}
		seenDropped = true
		dropped++
	}
	if kept == 0 {
		return false
	}
	// In the newest-first order the added (newer) tags must all precede every
	// known tag: an added tag appearing after a known one was pushed out of
	// order and can supersede a cached chip.
	seenKnown := false
	added := 0
	for _, t := range next {
		if inPrev[t.Tag] {
			seenKnown = true
			continue
		}
		if seenKnown {
			return false
		}
		added++
	}
	if dropped > 0 && (added == 0 || len(next) < len(prev)) {
		return false
	}
	return true
}

// invalidateReleaseCacheForRepoLocked drops unreleased release markers for
// repo when its tag set changes. Resolved chips are IMMUTABLE on routine tag
// polling (#720): an entry with releaseData set (a chip was found,
// release_tag non-empty) is never dropped on any invalidation branch — a
// middle-tag deletion, an out-of-order tag addition, or a rolling 100-tag
// GitHub page must not blank correct chips and force a full re-crawl. Only
// unreleased markers (releaseDone set, no releaseData) are dropped, so a
// changed tag set can re-probe them; never-resolved entries have nothing to
// drop and the persisted release_resolved=true/release_tag rows of resolved
// PRs are never cleared-then-resurrected through the store. Re-resolution of
// resolved chips happens only via an explicit ReleaseResync. The probe budget
// is always re-sized for the new tag count. Returns the (sorted, deduped) PR
// numbers whose resolutions were invalidated so the caller can write the
// cleared state through to the board cache store — otherwise stale
// ReleaseResolved rows survive in the store and warm hydration would
// resurrect them on the next startup. Caller must hold w.mu.
func (w *TaskWatcher) invalidateReleaseCacheForRepoLocked(repo string) []int {
	prefix := repo + "#"
	affected := map[int]bool{}
	collect := func(k string) {
		if n, err := strconv.Atoi(k[len(prefix):]); err == nil {
			affected[n] = true
		}
	}
	for k := range w.releaseDone {
		if strings.HasPrefix(k, prefix) && w.releaseData[k] == nil {
			delete(w.releaseDone, k)
			collect(k)
		}
	}
	delete(w.releaseProbeBudget, repo)
	return sortedAffectedPRs(affected)
}

// sortedAffectedPRs turns the affected-PR set from
// invalidateReleaseCacheForRepoLocked into a deterministic slice.
func sortedAffectedPRs(set map[int]bool) []int {
	out := make([]int, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Ints(out)
	return out
}

// ---------- compare(prevTag...newTag) fast path (#720) ----------

// releaseTagRange is one successfully fetched compare(prevTag...newTag)
// result: the commit SHAs in the range, and whether GitHub truncated the
// list (>250 commits between the refs). A listed SHA is definitive
// containment; an absent SHA proves nothing when truncated is true.
type releaseTagRange struct {
	tag       string
	commits   map[string]bool
	truncated bool
}

// releaseFastPath is the per-repo state for the O(1)-per-new-tag release
// resolution fast path: ranges holds the fetched compare(prevTag...addedTag)
// results (oldest added tag first, so a commit reachable from several added
// tags resolves to the oldest containing tag). complete reports every added
// tag was compared without truncation — the only state in which a PR whose
// merge commit is absent from every range may be marked unreleased without a
// crawl. unreleased holds the PR numbers whose exhausted-crawl (unreleased)
// markers the invalidation that built this state just dropped; only those
// are prior-crawled and may be marked.
type releaseFastPath struct {
	prevTag    string
	addedTags  []string
	ranges     []releaseTagRange
	complete   bool
	unreleased map[int]bool
	// gen is the per-repo releaseFastGen at build time: resolveFastPathTags
	// publishes only while the repo's generation is unchanged when the
	// compares return, so a stale build (a newer additive tag-set change
	// landed while its compares were in flight) is dropped instead of
	// clobbering the newer fast path.
	gen uint64
}

// bumpReleaseFastGenLocked increments and returns the per-repo fast-path
// generation: every releaseFast[repo] deletion goes through it so an
// in-flight resolveFastPathTags build captured against an older generation
// never publishes over the newer state. Caller must hold w.mu.
func (w *TaskWatcher) bumpReleaseFastGenLocked(repo string) uint64 {
	w.releaseFastGen[repo]++
	return w.releaseFastGen[repo]
}

// newReleaseFastRequestLocked builds the fast-path state for an additive
// tag-set change: one compare(prevTag...newTag) per newly added tag, oldest
// added first (added tags form the leading prefix of the newest-first list).
// invalidated are the PR numbers whose unreleased markers the invalidation
// just dropped — the only prior-crawled PRs. Caller must hold w.mu.
func newReleaseFastRequestLocked(prev, next []BoardRelease, prevTag string, invalidated []int) *releaseFastPath {
	inPrev := make(map[string]bool, len(prev))
	for _, t := range prev {
		inPrev[t.Tag] = true
	}
	var added []string
	for _, t := range next {
		if !inPrev[t.Tag] {
			added = append(added, t.Tag)
		}
	}
	if len(added) == 0 {
		return nil
	}
	fast := &releaseFastPath{
		prevTag:    prevTag,
		addedTags:  make([]string, 0, len(added)),
		unreleased: make(map[int]bool, len(invalidated)),
	}
	for i := len(added) - 1; i >= 0; i-- {
		fast.addedTags = append(fast.addedTags, added[i])
	}
	for _, pr := range invalidated {
		fast.unreleased[pr] = true
	}
	return fast
}

// resolveFastPathTags fetches the compare(prevTag...newTag) commit list for
// every added tag (one API call each, oldest added tag first) and publishes
// the result on w.releaseFast[repo] — but only if the repo's fast-path
// generation is unchanged when the compares return (#720 review): a
// concurrent additive tag-set change bumps the generation (its own
// releaseFast delete), and this build's ranges would then be stale for the
// newer tag set, so they are dropped instead of clobbering the newer fast
// path (a blind publish would permanently mark PRs unreleased against the
// stale ranges). Callers must NOT hold w.mu. A failed or truncated compare
// never marks anything unreleased (a truncated list can hide commits, a
// failed fetch leaves the per-PR crawl as the only resolution path), but
// listed SHAs stay usable: they are definitive containment regardless of
// truncation.
func (w *TaskWatcher) resolveFastPathTags(ctx context.Context, repo string, fast *releaseFastPath) {
	if w.isRateLimited() {
		return
	}
	complete := len(fast.addedTags) > 0
	for _, tag := range fast.addedTags {
		commits, truncated, err := w.fetcher.FetchCompareCommits(ctx, repo, fast.prevTag, tag)
		if err != nil {
			w.logFetchError(ctx, "board poll %s compare %s...%s: %v", repo, fast.prevTag, tag, err)
			complete = false
			continue
		}
		set := make(map[string]bool, len(commits))
		for _, sha := range commits {
			set[sha] = true
		}
		fast.ranges = append(fast.ranges, releaseTagRange{tag: tag, commits: set, truncated: truncated})
		if truncated {
			complete = false
		}
	}
	w.mu.Lock()
	fast.complete = complete
	if w.releaseFastGen[repo] == fast.gen {
		w.releaseFast[repo] = fast
	}
	w.mu.Unlock()
}

// applyReleaseFastPath resolves pr from the repo's compare(newTag) ranges
// (#720) without spending any per-PR FetchCompare budget:
//
//   - a pr whose MergeCommitSHA is listed in a range is released by that
//     range's tag (a listed SHA is definitive containment, even on a
//     truncated list);
//
//   - with a COMPLETE fast path (every added tag compared, none truncated),
//     a pr whose unreleased marker the invalidation just dropped AND whose
//     merge commit is absent from every range is still unreleased: it was
//     crawled exhaustively against the previous tag set (an additive change
//     keeps every previous tag) and the full range proves the new tag does
//     not contain it.
//
//   - the fast path chips the OLDEST ADDED tag whose range contains the
//     merge commit — an explicit preference that can differ from the
//     oldest-first crawl's outcome for a commit also reachable from an older
//     sibling tag of a maintenance line cut after the added tag (the chip is
//     still factually true: the commit is contained in that tag).
//
// Already-resolved PRs and PRs the fast path cannot decide (truncated /
// failed compare, or never crawled against the previous tag set) are left to
// the existing oldest-first crawl (resolveRelease). Returns (handled, found):
// handled reports whether the fast path decided the outcome (the caller
// persists it), found reports whether a chip was set.
func (w *TaskWatcher) applyReleaseFastPath(repo string, pr *PullInfo) (bool, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	fast := w.releaseFast[repo]
	if fast == nil || len(fast.ranges) == 0 {
		return false, false
	}
	key := fmt.Sprintf("%s#%d", repo, pr.Number)
	if w.releaseDone[key] {
		return false, false // resolved or decided for this tag set already
	}
	for _, r := range fast.ranges {
		if r.commits[pr.MergeCommitSHA] {
			tag := r.tag
			w.releaseDone[key] = true
			w.releaseData[key] = &BoardRelease{Tag: tag, Name: tag}
			return true, true
		}
	}
	if fast.complete && fast.unreleased[pr.Number] {
		w.releaseDone[key] = true
		return true, false
	}
	return false, false
}

// ReleaseResync is the explicit escape hatch for re-resolving release chips
// (#720): routine tag polling treats resolved chips as immutable, so this is
// the ONLY path that clears a cached chip for re-resolution. For each
// targeted repo it drops every in-memory releaseData/releaseDone entry (chip
// or unreleased marker), clears the fast-path state and the probe budget,
// and writes the cleared (unresolved) projections through to the board cache
// store, so warm hydration on any replica can no longer resurrect the old
// chip. The next sweep re-resolves every merged PR from scratch. With no
// repos, every repo with cached release state is targeted.
func (w *TaskWatcher) ReleaseResync(ctx context.Context, repos ...string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	target := map[string]bool{}
	for _, r := range repos {
		if r = strings.TrimSpace(r); r != "" {
			target[r] = true
		}
	}
	// Keys are "<repo>#<pr>"; repo names (owner/name) never contain '#'.
	affected := map[string]map[int]bool{}
	drop := func(k string) {
		i := strings.Index(k, "#")
		if i < 0 {
			return
		}
		repo, ns := k[:i], k[i+1:]
		if len(target) > 0 && !target[repo] {
			return
		}
		n, err := strconv.Atoi(ns)
		if err != nil {
			return
		}
		if affected[repo] == nil {
			affected[repo] = map[int]bool{}
		}
		affected[repo][n] = true
		delete(w.releaseData, k)
		delete(w.releaseDone, k)
	}
	for k := range w.releaseData {
		drop(k)
	}
	for k := range w.releaseDone {
		drop(k)
	}
	for repo := range affected {
		delete(w.releaseFast, repo)
		w.bumpReleaseFastGenLocked(repo)
		delete(w.releaseProbeBudget, repo)
	}
	if len(target) > 0 {
		for repo := range target {
			delete(w.releaseFast, repo)
			w.bumpReleaseFastGenLocked(repo)
			delete(w.releaseProbeBudget, repo)
		}
	}
	for repo, prs := range affected {
		for pr := range prs {
			w.releaseInvalidatedPending[repo] = append(w.releaseInvalidatedPending[repo], pr)
			w.releaseInvalidatedKeys[fmt.Sprintf("%s#%d", repo, pr)] = true
		}
	}
	w.mu.Unlock()
	// Persist the cleared projections outside the lock: upsertPRCacheErr
	// writes each key's current (now unresolved) row through the shared
	// store, so warm hydration can no longer resurrect the old chip.
	w.flushReleaseInvalidation(ctx)
}

// maybeReleaseResyncOnStart consumes the one-shot --board-release-resync
// request (#720): called after warm hydration on the first sweep, it clears
// every cached release chip (in-memory + store rows) so the sweep re-
// resolves from scratch.
func (w *TaskWatcher) maybeReleaseResyncOnStart(ctx context.Context) {
	w.mu.Lock()
	pending := w.releaseResyncOnStart
	w.releaseResyncOnStart = false
	w.mu.Unlock()
	if pending {
		w.ReleaseResync(ctx)
	}
}

// resolveRelease resolves pr's merge commit to the oldest tag whose commit
// contains it (the commit is contained in the tag iff behind_by == 0). The
// result is cached per PR; it is recomputed only when the repo's tag set
// changes.
//
// No tag order may be trusted to have monotonic containment: semver-sorted
// lists are in version order (a newer-semver tag can point at an
// older/maintenance-branch commit, e.g. a v2.0.0 cut from a backport
// branch), and GitHub-ordered lists are in tag-creation order (a date-based
// tag from a divergent line can be newer yet not contain the commit). So
// every repo crawls the list oldest-first: probe from the oldest tag
// upward; the first containing tag is the oldest containing tag, and only
// an exhausted crawl proves the commit unreleased.
//
// Any failed compare (or an exhausted probe budget) leaves the PR
// unresolved for retry on the next sweep (fail-open).
//
// resolveRelease reports (resolved, found): resolved reports whether the
// crawl completed and the outcome was cached (chip found or exhausted-crawl
// unreleased), found reports whether a containing tag was located.
func (w *TaskWatcher) isRateLimited() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return time.Now().Before(w.rateLimitedUntil)
}

func (w *TaskWatcher) resolveRelease(ctx context.Context, repo string, pr *PullInfo) (bool, bool) {
	key := fmt.Sprintf("%s#%d", repo, pr.Number)
	w.mu.Lock()
	done := w.releaseDone[key]
	tagsKnown := w.tagsFetched[repo]
	tags := w.tagsData[repo]
	w.mu.Unlock()
	if done || !tagsKnown || len(tags) == 0 {
		return false, false // nothing to do yet / cache already resolved
	}
	mergedAt, mergedErr := time.Parse(time.RFC3339, pr.MergedAt)
	hasMergedAt := mergedErr == nil
	// probe reports whether a compare may be issued and, when it succeeds,
	// the behind_by count for tags[i].
	probe := func(i int) (int, bool) {
		if w.isRateLimited() {
			return 0, false
		}
		if !w.tryReleaseProbe(repo) {
			// Per-tag-set probe budget exhausted for this repo: leave the PR
			// unresolved so no chip is shown until the next tag-set change.
			return 0, false
		}
		behind, err := w.fetcher.FetchCompare(ctx, repo, pr.MergeCommitSHA, tags[i].Tag)
		if err != nil {
			w.logFetchError(ctx, "board poll %s#%d compare %s..%s: %v", repo, pr.Number, pr.MergeCommitSHA, tags[i].Tag, err)
			return 0, false
		}
		return behind, true
	}
	// Crawl oldest-first: neither version order nor tag-creation order is
	// commit-time ancestry order, so a newest-tag miss proves nothing and a
	// binary search may skip a containing tag. The first containing tag from
	// the tail is the oldest containing tag.
	release := (*BoardRelease)(nil)
	found := false
	for i := len(tags) - 1; i >= 0; i-- {
		if w.isRateLimited() {
			return false, false
		}
		if hasMergedAt && tags[i].PublishedAt != "" {
			if tagTime, err := time.Parse(time.RFC3339, tags[i].PublishedAt); err == nil && tagTime.Before(mergedAt.Add(-time.Hour)) {
				continue
			}
		}
		behind, ok := probe(i)
		if !ok {
			return false, false // failed compare / exhausted budget: retry next sweep
		}
		if behind == 0 {
			r := tags[i]
			release = &r
			found = true
			break
		}
	}
	w.mu.Lock()
	w.releaseDone[key] = true
	if found {
		w.releaseData[key] = release
	} else {
		// Every tag probed and none contains the commit: unreleased (only an
		// exhausted crawl may cache this).
		delete(w.releaseData, key)
	}
	w.mu.Unlock()
	return true, found
}
