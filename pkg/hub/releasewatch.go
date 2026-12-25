package hub

// Release watch (issue #850): a release cut from a pre-release audit session
// (Slack `!release`, Hub UI "Cut Release") fires the release_created hub
// event and then nobody looks back — the tag-triggered release/containers/
// chart pipelines and the release-notes drafting run asynchronously, and a
// ghost-wedged run, a missed webhook, or a failed job goes unnoticed until
// the operator opens GitHub. The hub already owns the facts that close that
// loop — the JobStore execution ledger (fed by workflow_run webhooks) and the
// DeploymentStore post-release records — so this hook arms a per-release
// watcher when the flag is on (cfg.ReleaseWatch, --release-watch /
// SESSION_RELEASE_WATCH, default off = zero behavior change):
//
//   - grace (~60s): no "settled" verdict before GitHub has had a chance to
//     fire the tag-triggered workflow_run webhooks;
//   - fast-fail: the first observed release/deploy job in failed or
//     genuinely cancelled (or a failed/rolled-back deployment record)
//     delivers immediately — grace never blocks a fast-fail once an
//     observation exists. The non-failure terminal conclusion is weighted
//     per row (issue #934, decided now that the #925 catch-all widened the
//     population to every non-housekeeping workflow a tag fires): an
//     `if:`-gated skipped run (#822, mapped onto cancelled) or a neutral
//     conclusion of an incidental workflow (lint, scorecard, pages) never
//     did any work and is recorded as a no-op observation — it is NOT
//     fast-fail evidence, but it is terminal and still counts toward the
//     quiet window; the stale-queued reaper's provisional cancellation
//     (`stale_queued` conclusion, issue #831) is likewise not an
//     observation of the run and is weighted the same way (issue #946:
//     a phantom queued row the reaper reclaimed must never deliver FAILED
//     as if a release artifact had been cancelled); a cancelled row
//     carrying any other conclusion (a superseded concurrency run, an
//     operator re-push) is treated as cancelled artifact work and still
//     fast-fails.
//   - settled: at least one release/deploy observation, all terminal, at
//     least one positive observation (a succeeded job or a non-failed
//     terminal deployment record — a skipped/neutral no-op row alone is no
//     artifact-success evidence), and no new/updated observation for the
//     quiet window (so a chained workflow's later rows are not raced). The
//     settle is also corroborated
//     with the tag-scoped sources: when the repo posts deployment records,
//     at least one piece of tag-scoped evidence is required — either a
//     deployment record for this tag updated at/after the cut, or a ledger
//     row attributable to this tag — its recorded tag (ExternalRef.Tag,
//     dispatch cuts) or git ref (ExternalRef.Ref) equals it (issues #927,
//     #933) — so
//     a second release in the same repo (or a deploy of another tag) cannot
//     supply the observation that settles this tag's watch; and the
//     positive observation must itself be tag-attributable for such a
//     deploy-tracking repo (issue #946), so a tagged skipped no-op cannot
//     corroborate an untagged post-cut success from a different cut — the
//     ledger's tag-scoped count (releaseWatchScope.TagJobRows) likewise
//     excludes non-observation rows (skipped/neutral no-ops and stale_queued
//     reaper cancellations) so they can never supply the tag-scoped evidence
//     alone; a zero-workflow
//     miss still lands TIMEOUT. A repo that posts no deployment records at
//     all has no tag-scoped corroboration demanded, so its settles fall
//     back to the ledger-only rule — the documented v1 limitation;
//   - timeout (~25m) with nothing terminal: delivers anyway, which is what
//     catches both a ghost-wedged run and a silent zero-workflow miss.
//
// Delivery reuses the state-aware, split-topology-safe path of the planner
// wave wrap-up (pkg/hub/wavewrapup.go): active → prompt, paused → resume
// once then prompt, closed → fork and prompt the fork through the shared
// closed-fork core — with the watch's own in-memory guard, so it never
// consumes the wave wrap-up's WaveWrapUpAt stamp. The prompt (BuildRelease
// VerifyPrompt) tells the audit session to work out what SHOULD have run for
// the tag from .github/workflows/, pull what actually ran through the
// read-only get_release_status MCP tool (issue #849), and answer with one
// verdict line — RELEASE VERIFIED / RELEASE FAILED / RELEASE INCOMPLETE —
// drafting a fix only for an actionable code/workflow bug.
//
// At-most-once (v1) is the in-memory delivered flag per watch: a hub restart
// forgets delivered watches. Each armed watch owns its registry entry only
// while its goroutine runs — watchRelease prunes the entry on exit, so a
// re-cut of the same tag after the watch completed (or gave up) arms a fresh
// watch instead of being silently ignored forever. That is deliberate — the hook stays
// thin (no sessions-schema change, no store migration) and the worst case is
// one extra verification turn after a restart. Every step is best-effort: a
// store read failure is logged and the next tick retries (a surviving
// observation's unambiguous FAILED fast-fail still delivers promptly), and
// nothing here blocks the release handler or the webhook path.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// The default release-watch windows and observation bound.
const (
	defaultReleaseWatchGrace   = 60 * time.Second
	defaultReleaseWatchQuiet   = 60 * time.Second
	defaultReleaseWatchTimeout = 25 * time.Minute
	defaultReleaseWatchPoll    = 5 * time.Second
	// releaseWatchJobLimit caps one observation scan of the ledger.
	releaseWatchJobLimit = 50
	// releaseWatchReadTimeout bounds every hub-side store read the watcher
	// makes (ledger scan, deployment list, metadata load at delivery): a
	// stalled Postgres/GCS/HTTP read must not wedge the watcher goroutine
	// past its timeout budget (issue #858 review). Reads are additionally
	// capped at the watch's remaining timeout budget, with a small floor so
	// a nearly-expired budget still leaves the read a fighting chance.
	releaseWatchReadTimeout = 30 * time.Second
	// releaseWatchReadTimeoutFloor is the smallest read bound the remaining-
	// budget cap may squeeze a read down to.
	releaseWatchReadTimeoutFloor = 250 * time.Millisecond
)

// releaseWatchKinds are the ledger kinds an observation counts: the release
// pipeline plus post-release deploys. CI rows are deliberately excluded — a
// tag cut's check runs are not release-artifact evidence and would hold
// every release in "not yet settled". Note the ledger scan is repo+kind+since
// scoped: rows carry the run's git ref (ExternalRef.Ref — the tag on
// tag-triggered runs) or the dispatch-cut tag (ExternalRef.Tag, issue #933),
// and a row attributable to the watched tag (jobRowTag) is tag-scoped
// evidence, but untagged rows remain repo+kind+since
// only — which is why settles are corroborated with the tag-scoped sources
// (releaseWatchScope).
var releaseWatchKinds = []state.JobKind{state.JobKindRelease, state.JobKindDeploy}

// The three hub-side outcomes the release watch can reach. The value is the
// verdict hint embedded in the delivered prompt (the audit session's own
// RELEASE VERIFIED / FAILED / INCOMPLETE line stays authoritative).
const (
	releaseWatchOutcomeSettled = "SETTLED"
	releaseWatchOutcomeFailed  = "FAILED"
	releaseWatchOutcomeTimeout = "TIMEOUT"
)

// releaseWatchTiming holds the watch windows. Zero fields fall back to the
// defaults (releaseWatchTiming.withDefaults); tests shrink them.
type releaseWatchTiming struct {
	grace   time.Duration
	quiet   time.Duration
	timeout time.Duration
	poll    time.Duration
}

// withDefaults returns t with every non-positive field replaced by its
// default.
func (t releaseWatchTiming) withDefaults() releaseWatchTiming {
	if t.grace <= 0 {
		t.grace = defaultReleaseWatchGrace
	}
	if t.quiet <= 0 {
		t.quiet = defaultReleaseWatchQuiet
	}
	if t.timeout <= 0 {
		t.timeout = defaultReleaseWatchTimeout
	}
	if t.poll <= 0 {
		t.poll = defaultReleaseWatchPoll
	}
	return t
}

// releaseWatchObservation is one hub-side fact about the cut: a ledger job
// row or a deployment record. terminal reports that the fact will not change
// any more, failed reports a hard failure (a failed job, a genuinely
// cancelled job, or a failed/rolled-back deployment record), noOp marks a
// cancelled ledger row that is NOT an observation of the run's outcome — the
// gated no-op vocabulary ("skipped" / "neutral", issue #934) or the
// stale-queued reaper's provisional cancellation ("stale_queued", issue
// #946): it never did (or was never observed doing) any work, so it is
// neither fast-fail evidence nor positive artifact evidence — but it is
// terminal and counts toward the quiet window — and tagScoped marks the
// observation as attributable to the watched tag (a ledger row whose
// jobRowTag equals it, or a deployment record for it): under issue #946 the
// positive observation that settles a deploy-tracking repo's watch must
// itself be tag-scoped, so evidence from two different cuts can never
// corroborate each other.
type releaseWatchObservation struct {
	Label     string
	Terminal  bool
	Failed    bool
	NoOp      bool
	TagScoped bool
	UpdatedAt time.Time
}

// releaseWatch is one armed (repo, tag) → audit-session watch.
type releaseWatch struct {
	repo      string
	tag       string
	sessionID string
	// cutAt is the arming time: the `since` cutoff for the ledger scan and
	// the anchor for the grace/timeout windows.
	cutAt    time.Time
	timing   releaseWatchTiming
	deliverd bool
}

// releaseWatchScope pins what the observation sources say about this
// (repo, tag) cut:
//
//   - TagRecords counts the watched tag's deployment records updated at/after
//     the cut — per-tag evidence from the deployment source.
//   - TagJobRows counts the watch's ledger rows attributable to the watched
//     tag — per-tag evidence from the ledger (issues #927, #933): a row's
//     recorded tag (ExternalRef.Tag, stamped by dispatch-cut dispatches) or,
//     for rows written before that field, its git ref (ExternalRef.Ref).
//     The scan's own created_at >= cutAt cutoff keeps a pre-cut row for a
//     re-cut tag out of the count: it is not evidence about this cut.
//     Non-observation rows (skipped/neutral no-ops, stale_queued reaper
//     cancellations — issue #946) are excluded too: they are not evidence
//     about any run, so a tagged skipped row can never supply the tag-scoped
//     corroboration on its own.
//   - RepoRecords counts every deployment record the repo posts (any tag):
//     a non-zero count means the repo is deploy-tracking, so settles demand
//     tag-scoped corroboration (TagRecords or TagJobRows) instead of trusting
//     untagged ledger rows.
//
// A repo that posts no deployment records at all demands no tag-scoped
// corroboration, so its watch falls back to the ledger-only settle rule (the
// documented v1 limitation).
type releaseWatchScope struct {
	TagRecords  int
	RepoRecords int
	TagJobRows  int
}

// jobRowTag returns the release tag a ledger row is attributable to:
// ExternalRef.Tag (the dispatch-cut tag CutRelease stamps, issue #933),
// falling back to ExternalRef.Ref (the git ref — the tag on tag-triggered
// runs, and the recorded ref on dispatch rows written before Tag existed,
// issue #927). Empty when neither carries one.
func jobRowTag(ref *state.JobExternalRef) string {
	if ref == nil {
		return ""
	}
	if tag := strings.TrimSpace(ref.Tag); tag != "" {
		return tag
	}
	return strings.TrimSpace(ref.Ref)
}

// corroboratesSettle reports whether the settle verdict may stand on the
// current observations: a deploy-tracking repo (any deployment record) needs
// tag-scoped evidence — a deployment record for this tag or a
// tag-attributable ledger row (jobRowTag == tag, issues #927/#933); a repo
// that posts no deployment records keeps the ledger-only fallback.
func (sc releaseWatchScope) corroboratesSettle() bool {
	if sc.RepoRecords == 0 {
		return true
	}
	return sc.TagRecords > 0 || sc.TagJobRows > 0
}

// deployTracking reports whether the repo posts deployment records at all:
// a deploy-tracking repo's settles demand tag-attributable evidence —
// corroboration (corroboratesSettle) AND a positive observation that is
// itself tag-scoped (issue #946) — while a repo that posts none keeps the
// ledger-only fallback.
func (sc releaseWatchScope) deployTracking() bool {
	return sc.RepoRecords > 0
}

// releaseWatchDecision is the watcher's verdict for one poll.
type releaseWatchDecision struct {
	Done    bool
	Outcome string
}

// releaseWatchDecide is the pure verdict step of one poll, so the window
// arithmetic is testable without a clock:
//
//   - any failed observation delivers FAILED immediately (grace does not
//     block a fast-fail once an observation exists);
//   - with at least one observation, past grace, every observation terminal,
//     at least one positive observation (terminal, not failed, not a no-op —
//     the false-SETTLED guard for issue #934: a ledger whose only rows are
//     skipped/neutral no-ops is not artifact-success evidence), nothing
//     updated within the quiet window, and the settle corroborated by the
//     tag-scoped sources (releaseWatchScope) — and, when the repo is
//     deploy-tracking, the positive observation itself tag-scoped (issue
//     #946: the corroborating and the positive evidence must come from the
//     SAME cut, so a tagged no-op cannot settle alongside an untagged
//     post-cut success), the release settles;
//   - past the timeout, deliver TIMEOUT (nothing terminal, an uncorroborated
//     or all-no-op settle candidate, or a chain that keeps producing rows
//     past the budget).
func releaseWatchDecide(w *releaseWatch, obs []releaseWatchObservation, scope releaseWatchScope, now time.Time) releaseWatchDecision {
	for _, o := range obs {
		if o.Failed {
			return releaseWatchDecision{Done: true, Outcome: releaseWatchOutcomeFailed}
		}
	}
	if len(obs) == 0 {
		if !now.Before(w.cutAt.Add(w.timing.timeout)) {
			return releaseWatchDecision{Done: true, Outcome: releaseWatchOutcomeTimeout}
		}
		return releaseWatchDecision{}
	}
	if now.Before(w.cutAt.Add(w.timing.grace)) {
		return releaseWatchDecision{}
	}
	var latest time.Time
	terminal := true
	positive := false
	positiveTagScoped := false
	for _, o := range obs {
		if !o.Terminal {
			terminal = false
		}
		if o.Terminal && !o.Failed && !o.NoOp {
			positive = true
			if o.TagScoped {
				positiveTagScoped = true
			}
		}
		if o.UpdatedAt.After(latest) {
			latest = o.UpdatedAt
		}
	}
	// Issue #946: for a deploy-tracking repo the positive observation must
	// be the corroborating one — a tagged skipped no-op plus an untagged
	// post-cut success from a different cut must never settle.
	positiveOK := !scope.deployTracking() || positiveTagScoped
	if terminal && positive && positiveOK && scope.corroboratesSettle() && !now.Before(latest.Add(w.timing.quiet)) {
		return releaseWatchDecision{Done: true, Outcome: releaseWatchOutcomeSettled}
	}
	if !now.Before(w.cutAt.Add(w.timing.timeout)) {
		return releaseWatchDecision{Done: true, Outcome: releaseWatchOutcomeTimeout}
	}
	return releaseWatchDecision{}
}

// BuildReleaseVerifyPrompt constructs the release-watch verification prompt
// (issue #850), delivered to the audit session a release was cut from once
// the hub-side watch reaches a verdict: it works out what SHOULD have run
// for the tag from .github/workflows/, pulls what actually ran through the
// read-only get_release_status MCP tool (issue #849), compares the two, and
// answers with one concise verdict line — drafting a fix only for an
// actionable code/workflow bug.
func BuildReleaseVerifyPrompt(repo, tag, outcome, cutTime string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "A release was cut from this audit session and the hub's release watch reached its hub-side verdict: `%s` (cut at %s). Verify the release actually landed end to end. This is read-only: inspect and report; do not modify files, commit, push, or open PRs.\n\n", outcome, cutTime)
	b.WriteString("Instructions:\n")
	b.WriteString("1. Inspect `.github/workflows/` in this repo to determine what SHOULD have run for this tag: the tag-triggered release, container, and chart pipelines plus release-notes drafting — match them by their `on:` triggers, not by filename alone.\n")
	fmt.Fprintf(&b, "2. Call the `get_release_status` MCP tool with repo %q, tag %q, and since %q, and collect every release/deploy job and deployment record it reports.\n", repo, tag, cutTime)
	b.WriteString("3. Compare expected against actual: every workflow that should have run for the tag needs a terminal succeeded job, and any post-release deployment record needs a verified status. Call out missing (never-fired), failed, cancelled, or still-running work explicitly.\n")
	b.WriteString("4. Draft a follow-up with `create_draft` ONLY when the gap is an actionable code or workflow bug (a broken workflow definition, a failing pipeline, a bad tag/commit). Drafts are for human review ONLY — do NOT submit them yourself, and do NOT draft for a timing gap or an environment outage.\n")
	b.WriteString("5. Start your final message with exactly one concise verdict line: `RELEASE VERIFIED` when everything expected ran and settled successfully, `RELEASE FAILED` when observed work failed, or `RELEASE INCOMPLETE` when expected work is missing or unfinished.\n")
	return b.String()
}

// jobConclusionIsNoOp reports whether c is one of the gated no-op
// conclusions the workflow_run vocabulary maps onto a cancelled row
// ("skipped" — the `if:`-gated no-op of issue #822 — or "neutral"; see
// workflowRunJobStatus). Those rows never did any work, so under the #925
// catch-all population they are not failure evidence for the release watch
// (issue #934).
func jobConclusionIsNoOp(c string) bool {
	switch strings.ToLower(strings.TrimSpace(c)) {
	case "skipped", "neutral":
		return true
	}
	return false
}

// jobRowIsNonObservation reports whether a ledger row is terminal-shaped but
// NOT an observation of the run's outcome (issue #946, extending #934's
// vocabulary test): a cancelled row carrying the gated no-op conclusion
// vocabulary ("skipped"/"neutral" — it never did any work) or the stale-queued
// reaper's provisional cancellation marker ("stale_queued" — its real outcome
// was never delivered and a later lifecycle delivery may re-open the row).
// Both weight as no-ops in the release watch: never fast-fail evidence, never
// the positive observation, but terminal and counted toward the quiet window.
func jobRowIsNonObservation(status state.JobStatus, conclusion string) bool {
	if status != state.JobStatusCancelled {
		return false
	}
	return jobConclusionIsNoOp(conclusion) || strings.TrimSpace(conclusion) == state.JobConclusionStaleQueued
}

// releaseWatchForkPromptSuffix is appended to the prompt when it is delivered
// to a fork (the closed-session path, mirroring waveWrapUpForkPromptSuffix):
// the fork inherits the transcript but not the hub-owned linkage, so it is
// pointed back at the original audit session.
func releaseWatchForkPromptSuffix(sourceID string) string {
	return fmt.Sprintf("\n\nNote: this session is a fork of the closed audit session %s, which is where the release was cut from; call `get_release_status` with the repo and tag above and report against %q.", sourceID, sourceID)
}

// ArmReleaseWatchForCut arms a release watch for a cut that produced a tag
// without a release_created event (issue #961): the Slack !release tag-first
// cut (cut.Tagged and the tag-recovery branch in
// slackbot.Listener.runRelease) publishes nothing through
// PublishReleaseCreated, so it cannot arm the watch from there. This thin
// exported wrapper delegates to armReleaseWatch, which stays the single
// arbiter: flag-gated on cfg.ReleaseWatch, no-op on empty repo/tag/session,
// and deduped against an arming of the same (repo, tag) while a watch is
// still running.
func (s *Server) ArmReleaseWatchForCut(repo, tag, sessionID string) {
	s.armReleaseWatch(repo, tag, sessionID, time.Now().UTC())
}

// armReleaseWatch arms a release watch for (repo, tag) on the audit session
// the cut came from (issue #850). Called from publishReleaseCreated after the
// release_created event publishes, so it covers both origin paths (the Slack
// !release command and the Hub UI's Cut Release with a session_id). A no-op
// with the flag off (cfg.ReleaseWatch), an empty session id, or an empty
// repo/tag, and a second arming of the same (repo, tag) is ignored WHILE that
// watch is still running (not yet delivered): once a watch has claimed its
// delivery, a re-cut of the same tag arms a fresh watch immediately —
// watchRelease prunes the registry entry when its goroutine exits, and the
// pointer-checked prune refuses to delete the freshly armed entry. The
// per-watch delivered flag (w.deliverd) remains the at-most-once guard for
// each arming.
func (s *Server) armReleaseWatch(repo, tag, sessionID string, armedAt time.Time) {
	if s == nil || !s.releaseWatch {
		return
	}
	repo = strings.TrimSpace(repo)
	tag = strings.TrimSpace(tag)
	sessionID = strings.TrimSpace(sessionID)
	if repo == "" || tag == "" || sessionID == "" {
		return
	}
	key := repo + "@" + tag
	s.releaseWatchMu.Lock()
	if s.releaseWatches == nil {
		s.releaseWatches = map[string]*releaseWatch{}
	}
	// Dedup only while the existing watch is still running (undelivered).
	// Once w.deliverd is claimed but the goroutine is still finishing its
	// synchronous delivery, a re-cut of the same tag arms afresh instead of
	// being silently dropped: the finished watch's pointer-checked prune
	// will not delete the new entry.
	if existing, ok := s.releaseWatches[key]; ok && !existing.deliverd {
		s.releaseWatchMu.Unlock()
		log.Printf("release watch: %s is already armed; ignoring the duplicate arming", key)
		return
	}
	w := &releaseWatch{
		repo:      repo,
		tag:       tag,
		sessionID: sessionID,
		cutAt:     armedAt,
		timing:    s.releaseWatchTiming.withDefaults(),
	}
	s.releaseWatches[key] = w
	s.releaseWatchMu.Unlock()
	log.Printf("release watch: armed watch for %s from audit session %s", key, sessionID)
	s.releaseWatchWG.Add(1)
	go func() {
		defer s.releaseWatchWG.Done()
		s.watchRelease(w)
	}()
}

// watchRelease polls one armed watch until it delivers or the timeout window
// expires (the timeout bounds the loop, and every store read runs under a
// bounded context — releaseWatchReadContext — so a stalled read cannot wedge
// the goroutine past the budget). On exit the watch prunes its registry entry
// (only its own, pointer-checked under releaseWatchMu), so the map does not
// leak finished watches and a re-cut of the same tag arms a fresh watch. Under a
// partial read (one source failing) only the unambiguous FAILED fast-fail is
// honored: SETTLED stays gated on a clean read, so a DeploymentStore outage
// (empty scope) cannot zero out RepoRecords and bypass the tag-scoped
// corroboration. A failed delivery (e.g. a transient metadata store read
// failure at the verdict tick) must not consume the verdict: the loop keeps
// polling and re-attempts while the timeout budget remains, and only gives up
// once the budget has expired, so a permanently missing/unreadable session
// cannot spin the goroutine forever.
func (s *Server) watchRelease(w *releaseWatch) {
	key := w.repo + "@" + w.tag
	// Prune this watch's registry entry when the goroutine exits: only if
	// the entry is still this very watch (a re-cut may already have armed a
	// fresh one), so in-flight dedup and per-watch at-most-once delivery
	// survive while finished watches stop pinning memory and silently
	// blocking the next arming of the same (repo, tag).
	defer func() {
		s.releaseWatchMu.Lock()
		if s.releaseWatches[key] == w {
			delete(s.releaseWatches, key)
		}
		s.releaseWatchMu.Unlock()
	}()
	ctx := context.Background()
	for {
		s.releaseWatchMu.Lock()
		delivered := w.deliverd
		s.releaseWatchMu.Unlock()
		if delivered {
			return
		}
		rctx, cancel := releaseWatchReadContext(ctx, w)
		obs, scope, err := s.releaseWatchObserve(rctx, w)
		cancel()
		if err != nil {
			// A store read failure must not wedge the watch: the next
			// tick retries the same windows, and past the timeout
			// budget the watch still delivers TIMEOUT, so the loop
			// provably terminates even when every read keeps
			// failing.
			log.Printf("release watch: observe %s@%s: %v", w.repo, w.tag, err)
		}
		expired := !time.Now().Before(w.cutAt.Add(w.timing.timeout))
		decision := releaseWatchDecide(w, obs, scope, time.Now())
		if decision.Done && (err == nil || decision.Outcome == releaseWatchOutcomeFailed) {
			if s.deliverReleaseWatch(ctx, w, decision.Outcome) {
				return
			}
			// The delivery failed (the verdict was not consumed): keep
			// retrying on the next tick while budget remains; past the
			// timeout budget, give up so a permanently missing or
			// unreadable session cannot keep the goroutine looping.
			if expired {
				log.Printf("release watch: %s verdict for %s@%s undelivered past the timeout budget; giving up", decision.Outcome, w.repo, w.tag)
				return
			}
			time.Sleep(w.timing.poll)
			continue
		}
		if err != nil && expired {
			// Past the timeout budget with reads still failing, the
			// watch delivers TIMEOUT — never a verdict that would
			// depend on the failed read's completeness. Same give-up
			// log parity as the sibling delivery-failure branch above.
			if !s.deliverReleaseWatch(ctx, w, releaseWatchOutcomeTimeout) {
				log.Printf("release watch: TIMEOUT verdict for %s@%s undelivered past the timeout budget; giving up", w.repo, w.tag)
			}
			return
		}
		time.Sleep(w.timing.poll)
	}
}

// releaseWatchReadContext bounds one hub-side store read (issue #858
// review): at-most releaseWatchReadTimeout, and never past the watch's
// remaining timeout budget unless the remainder falls below
// releaseWatchReadTimeoutFloor. Without it a stalled store read or a hung
// dispatch could pin the watcher goroutine (and releaseWatchWG) indefinitely.
func releaseWatchReadContext(ctx context.Context, w *releaseWatch) (context.Context, context.CancelFunc) {
	limit := releaseWatchReadTimeout
	if remaining := time.Until(w.cutAt.Add(w.timing.timeout)); remaining < limit {
		if remaining < releaseWatchReadTimeoutFloor {
			limit = releaseWatchReadTimeoutFloor
		} else {
			limit = remaining
		}
	}
	return context.WithTimeout(ctx, limit)
}

// releaseWatchObserve collects the hub-side facts for one watch: the release/
// deploy ledger rows created since the cut (kind-scoped through the store
// query, so busy-repo rows never starve the release rows), counting the rows
// attributable to the watched tag (jobRowTag: the recorded Tag, falling back
// to the git ref — issues #927, #933) as tag-attributable evidence, plus
// every DeploymentStore record for the repo. The
// cut pin on the deployment source keeps a stale pre-cut record — e.g. a
// verified row a previous incarnation of a deleted, re-cut release left
// behind for the same tag — from settling this watch on arbitrarily old
// evidence; on the ledger side the scan's own created_at >= cutAt cutoff
// serves the same pin (a pre-cut row for a re-cut tag never enters the
// observation set, so it cannot corroborate either). Both sources
// fail open: a failing read contributes nothing and is combined with the
// other's via errors.Join (so neither error is silently lost); the surviving
// source's observations still reach the verdict step, including an
// unambiguous failed one (the caller keeps SETTLED gated on a clean read).
func (s *Server) releaseWatchObserve(ctx context.Context, w *releaseWatch) ([]releaseWatchObservation, releaseWatchScope, error) {
	var obs []releaseWatchObservation
	scope := releaseWatchScope{}
	var errs []error
	if s.jobs != nil {
		jobs, err := s.jobs.ListJobsByRepoKinds(ctx, w.repo, releaseWatchKinds, w.cutAt, releaseWatchJobLimit)
		if err != nil {
			errs = append(errs, fmt.Errorf("list jobs: %w", err))
		}
		for _, j := range jobs {
			label := strings.TrimSpace(string(j.Kind))
			if j.ExternalRef != nil && strings.TrimSpace(j.ExternalRef.Workflow) != "" {
				label += "/" + strings.TrimSpace(j.ExternalRef.Workflow)
			}
			if j.Status != "" {
				label += "=" + string(j.Status)
			}
			// Tag-attributable evidence (issues #927, #933): a row whose
			// recorded tag (ExternalRef.Tag, falling back to the git
			// ref for pre-Tag rows) equals the watched tag pins the
			// ledger evidence to this cut — dispatch-cut releases record
			// the tag on ExternalRef.Tag while Ref carries the dispatch
			// ref. The scan's own created_at >= cutAt cutoff keeps
			// pre-cut rows for a re-cut tag out of both the observation
			// set and this count, so the cut pin holds by construction.
			// Issue #946: non-observation rows are excluded from the
			// count too — a tagged skipped/neutral no-op or a stale_queued
			// reaper cancellation is not evidence about any run, so it
			// can never supply the tag-scoped corroboration on its own.
			//
			// #934/#946 weighting of the non-failure terminal
			// conclusion: a cancelled row carrying the gated no-op
			// conclusion vocabulary ("skipped"/"neutral" — what
			// workflowRunJobStatus maps onto JobStatusCancelled) never
			// did any work, and a cancelled row carrying the stale-queued
			// reaper marker ("stale_queued", issue #831) is a provisional
			// close whose real outcome was never delivered — neither is an
			// observation of the run, so under the #925 catch-all
			// population both are recorded as no-op observations instead
			// of fast-fail evidence (and neither counts as the positive
			// observation); any other cancelled row (concurrency
			// supersession, operator re-push) is genuinely cancelled
			// artifact work and still counts as failure evidence. The
			// no-op rows stay terminal and count toward the quiet
			// window, but cannot settle the watch (releaseWatchDecide).
			nonObs := jobRowIsNonObservation(j.Status, j.Conclusion)
			tagScoped := jobRowTag(j.ExternalRef) == w.tag
			if tagScoped && !nonObs {
				scope.TagJobRows++
			}
			obs = append(obs, releaseWatchObservation{
				Label:     label,
				Terminal:  jobStatusIsTerminal(j.Status),
				Failed:    j.Status == state.JobStatusFailed || (j.Status == state.JobStatusCancelled && !nonObs),
				NoOp:      nonObs,
				TagScoped: tagScoped,
				UpdatedAt: j.UpdatedAt,
			})
		}
	}
	if s.deployments != nil {
		records, err := s.listDeploymentRecords(ctx, w.repo)
		if err != nil {
			errs = append(errs, fmt.Errorf("list deployments: %w", err))
		}
		for _, rec := range records {
			// Any record at all (any tag) marks the repo as
			// deploy-tracking: settles then require tag-scoped
			// corroboration instead of untagged ledger rows.
			scope.RepoRecords++
			if rec.Tag != w.tag {
				continue
			}
			updatedAt, perr := time.Parse(time.RFC3339, rec.UpdatedAt)
			if perr != nil {
				continue
			}
			// Pin the record to the cut (parity with the ledger's
			// since cutoff): a pre-cut row from a previous incarnation
			// of the release is not evidence about this cut.
			if updatedAt.Before(w.cutAt) {
				continue
			}
			scope.TagRecords++
			obs = append(obs, releaseWatchObservation{
				Label:    "deploy/" + rec.Environment + "=" + rec.Status,
				Terminal: rec.Status != DeploymentStatusDeploying,
				// rolled_back is the deploy system explicitly signaling
				// failure: it fast-fails like any failed record.
				Failed: rec.Status == DeploymentStatusFailed || rec.Status == DeploymentStatusRolledBack,
				// The record is for the watched tag (rec.Tag == w.tag is
				// the branch guard above), so it is tag-scoped evidence
				// for the issue #946 positive-observation rule.
				TagScoped: true,
				UpdatedAt: updatedAt,
			})
		}
	}
	return obs, scope, errors.Join(errs...)
}

// deliverReleaseWatch hands one verdict to the audit session through the
// wave wrap-up's state-aware delivery path (active → prompt, paused →
// resume-then-prompt, closed → fork the closed session and prompt the fork),
// and reports whether it delivered. The in-memory flag makes it at-most-once
// per arming: a duplicate settle signal (or a second watcher path) finds the
// flag set and delivers nothing. A failed metadata read must not consume the
// flag (issue #858 review): the metadata load runs BEFORE the claim under a
// bounded read context (releaseWatchReadContext), so a transient store failure
// leaves the watch un-delivered for the caller to retry on the next poll, and
// the flag is claimed only immediately before the dispatch. The live dispatch
// runs under a waveWrapUpWaitTimeout-bounded context, matching
// maybeWaveWrapUp and forkClosedAndDeliver — a hung dispatch cannot wedge the
// watcher past the budget. The closed path goes through the shared closed-
// fork core with a no-op guard, so the wave wrap-up's WaveWrapUpAt stamp is
// never consumed by a release watch.
func (s *Server) deliverReleaseWatch(ctx context.Context, w *releaseWatch, outcome string) bool {
	s.releaseWatchMu.Lock()
	if w.deliverd {
		s.releaseWatchMu.Unlock()
		return false
	}
	s.releaseWatchMu.Unlock()
	mctx, cancel := releaseWatchReadContext(ctx, w)
	meta, err := s.loadMetadata(mctx, w.sessionID)
	cancel()
	if err != nil {
		log.Printf("release watch: load audit session %s for %s@%s: %v (verification undelivered; will retry)", w.sessionID, w.repo, w.tag, err)
		return false
	}
	if meta == nil {
		log.Printf("release watch: audit session %s for %s@%s not found (verification undelivered)", w.sessionID, w.repo, w.tag)
		return false
	}
	// Claim the at-most-once flag only now that delivery is certain to be
	// attempted: a failed load above leaves it clear for a retry.
	s.releaseWatchMu.Lock()
	if w.deliverd {
		s.releaseWatchMu.Unlock()
		return false
	}
	w.deliverd = true
	s.releaseWatchMu.Unlock()
	prompt := BuildReleaseVerifyPrompt(w.repo, w.tag, outcome, w.cutAt.UTC().Format(time.RFC3339))
	log.Printf("release watch: %s verdict %s for %s@%s; waking audit session %s", w.repo, outcome, w.repo, w.tag, w.sessionID)
	if meta.Status == sessions.StatusClosed {
		// Closed is terminal for direct delivery: route through the shared
		// closed-fork core (issue #780 mechanism, issue #850 reuse) with a
		// no-op guard — the in-memory flag above is this hook's own
		// at-most-once, and the wave wrap-up stamp must stay untouched.
		s.forkClosedAndDeliver(ctx, &s.releaseWatchWG, "release watch", w.sessionID, prompt, releaseWatchForkPromptSuffix(w.sessionID), func(context.Context) (bool, error) {
			return true, nil
		})
		return true
	}
	// Bound the dispatch like the other delivery paths (maybeWaveWrapUp and
	// forkClosedAndDeliver both wrap with waveWrapUpWaitTimeout): a hung
	// daemon-wait must not wedge the watcher goroutine past the budget.
	wctx, cancel := context.WithTimeout(context.Background(), s.waveWrapUpWaitTimeout)
	defer cancel()
	// Thread the watch's own fork suffix: if the audit session closes
	// between this snapshot and the dispatch, the close-during-delivery
	// recovery forks it and the fork must get releaseWatchForkPromptSuffix
	// (pointing get_release_status at this repo/tag), not the planner-
	// specific wave wrap-up suffix (issue #858 review).
	s.deliverWaveWrapUp(wctx, w.sessionID, meta, prompt, releaseWatchForkPromptSuffix(w.sessionID))
	return true
}
