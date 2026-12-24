// Package sessions implements the session lifecycle state machine, object
// storage backends (local DirStore, bearer-authenticated HTTPStore, and GCS
// Store with server-side Compose), offset-resuming JSONL part uploader, and
// read-only transcript reconstruction.
package sessions

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// WakePolicy controls how an interactive session responds when a new GitHub PR
// review lands on its linked pull request.
type WakePolicy string

const (
	WakePolicyEvaluateAndStage WakePolicy = "evaluate-and-stage"
	WakePolicyAutoPush         WakePolicy = "auto-push"
	WakePolicyOff              WakePolicy = "off"
)

// DefaultMaxWakeupsPerHumanTurn bounds automated author-vs-reviewer loops.
const DefaultMaxWakeupsPerHumanTurn = 1

// Sandbox resource size presets.
const (
	SizeSmall  = "small"
	SizeMedium = "medium"
	SizeLarge  = "large"
)

// ValidSize reports whether s is an accepted sandbox size preset (empty means auto).
func ValidSize(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", SizeSmall, SizeMedium, SizeLarge:
		return true
	default:
		return false
	}
}

// Status represents the lifecycle state of a session.
type Status string

const (
	StatusActive         Status = "active"
	StatusStarting       Status = "starting" // create request accepted; sandbox provisioning in flight
	StatusPaused         Status = "paused"
	StatusNeedsAttention Status = "needs-attention"
	StatusClosed         Status = "closed"
)

// Kind distinguishes interactive developer sessions from automated CI runs
// and read-only analyst sessions. Automated kinds defer to agentrunner's
// deriveSessionKind values ("review", "suggest", "release-draft", "write-branch").
type Kind string

const (
	KindInteractive  Kind = "interactive"
	KindAnalyst      Kind = "analyst"
	KindPlanner      Kind = "planner"
	KindReview       Kind = "review"
	KindSuggest      Kind = "suggest"
	KindReleaseDraft Kind = "release-draft"
	KindWriteBranch  Kind = "write-branch"
)

// IsAutomated reports whether k represents a CI/ARC runner session that must
// never be resumed as an interactive author session.
func (k Kind) IsAutomated() bool {
	switch k {
	case "", KindInteractive, KindAnalyst, KindPlanner:
		return false
	default:
		return true
	}
}

const (
	PartKeyFormat         = "sessions/%s/parts/part-%012d.jsonl.gz"
	PartsPrefixFormat     = "sessions/%s/parts/"
	ClosedKeyFormat       = "sessions/%s/_closed"
	MetadataKeyFormat     = "sessions/%s/metadata.json"
	CompactedKeyFormat    = "sessions/%s/compacted.jsonl.gz"
	WorkspaceBundleFormat = "sessions/%s/workspace.bundle"
	MetricsKeyFormat      = "sessions/%s/metrics.jsonl.gz"
	WipPatchKeyFormat     = "sessions/%s/wip.patch.gz"
	PartContentType       = "application/gzip"
	JSONContentType       = "application/json"
	BundleContentType     = "application/gzip"
)

// IssueRef is a repo-qualified link between a session (typically a planner)
// and a GitHub issue, so cards/flow views can attribute an issue number to
// the repo it was actually created on (issue #399).
type IssueRef struct {
	Repo   string `json:"repo"`
	Number int    `json:"number"`
}

// SubmittedDraft is one planner draft-chain issue the hub created through
// SubmitPlannerDrafts (issue #594). The ledger lives on the session metadata
// so a retry of !submit after a partial failure skips the drafts whose issues
// already exist instead of duplicating them.
type SubmittedDraft struct {
	Title       string `json:"title"`
	IssueNumber int    `json:"issue_number"`
	HTMLURL     string `json:"html_url,omitempty"`
	// SolveDispatched records that the issue's "/solve" comment was posted
	// successfully (issue #594 review): a retried !submit solve re-attempts
	// the comment for issues recorded without it, so a failed dispatch is
	// recoverable instead of being masked as "already submitted".
	SolveDispatched bool `json:"solve_dispatched,omitempty"`
	// QueuedDispatched records that the issue's "queued-solve" label was
	// applied successfully (issue #594 review): symmetric to SolveDispatched,
	// a retried !submit queue re-attempts the label for issues recorded
	// without it, so a failed label (notably a 422 for a missing label) is
	// recoverable instead of silently dropping the issue off the queue.
	QueuedDispatched bool `json:"queued_dispatched,omitempty"`
}

// PodRequests is the total resource request of a session's sandbox pod, summed
// across every pod container (the agent container plus the envoy /
// decision-point / github-auth sidecars), including restartable-init sidecars
// that cgroup telemetry never sees. The hub stamps it at spawn/rejoin time for
// reservation-based compute costing (issue #913).
type PodRequests struct {
	CPUMillis      int64 `json:"cpu_millis"`
	MemBytes       int64 `json:"mem_bytes"`
	EphemeralBytes int64 `json:"ephemeral_bytes"`
}

// Metadata is persisted at sessions/<id>/metadata.json and indexed by session-hub.
type Metadata struct {
	SessionID              string         `json:"session_id"`
	SessionName            string         `json:"session_name,omitempty"`
	SessionKind            Kind           `json:"session_kind,omitempty"`
	Status                 Status         `json:"status"`
	Repo                   string         `json:"repo,omitempty"`
	Branch                 string         `json:"branch,omitempty"`
	BaseRef                string         `json:"base_ref,omitempty"`
	HeadSHA                string         `json:"head_sha,omitempty"`
	PRNumber               int            `json:"pr_number,omitempty"`
	PRAutoLinked           bool           `json:"pr_auto_linked,omitempty"`         // PRAutoLinked marks a hub auto-link (WakeWatcher), not an explicit user link
	PRExplicitlyUnlinked   bool           `json:"pr_explicitly_unlinked,omitempty"` // PRExplicitlyUnlinked records an explicit user unlink (Settings pr_number:0); sticky until the user explicitly links a PR again
	IssueNumber            int            `json:"issue_number,omitempty"`
	IssueNumbers           []int          `json:"issue_numbers,omitempty"`
	IssueRefs              []IssueRef     `json:"issue_refs,omitempty"` // repo-qualified issue links (issue #399): IssueNumbers is repo-less and assumes Repo; cross-repo drafts must not pollute it
	TaskID                 string         `json:"task_id,omitempty"`    // TaskID links the session to the hub-owned planner task that produced its issue (issue #730): stamped by the hub at archive-ingest/settings-link time via the (repo, issue) task reverse lookup; hub-owned across daemon flushes; empty for legacy and task-less sessions
	RunID                  string         `json:"run_id,omitempty"`
	RunAttempt             int            `json:"run_attempt,omitempty"` // RunAttempt is the 1-based GitHub Actions run attempt of RunID; zero/absent means unknown (latest-attempt fallback), preserving fail-open behavior for sessions archived before this field existed
	Tag                    string         `json:"tag,omitempty"`
	Mode                   string         `json:"mode,omitempty"`
	Output                 string         `json:"output,omitempty"`
	Verdict                string         `json:"verdict,omitempty"`
	Findings               int            `json:"findings,omitempty"`
	Turns                  int            `json:"turns,omitempty"`
	Toolchain              string         `json:"toolchain,omitempty"`
	Size                   string         `json:"size,omitempty"`
	ForkedFrom             string         `json:"forked_from,omitempty"`
	WakePolicy             WakePolicy     `json:"wake_policy,omitempty"`
	MaxWakeupsPerHumanTurn int            `json:"max_wakeups_per_human_turn,omitempty"`
	WakeupsSinceHumanTurn  int            `json:"wakeups_since_human_turn,omitempty"`
	LastProcessedReviewID  int64          `json:"last_processed_review_id,omitempty"`
	LastReviewSessionID    string         `json:"last_review_session_id,omitempty"`
	LastWakeAt             string         `json:"last_wake_at,omitempty"`
	WakeSummary            string         `json:"wake_summary,omitempty"`
	LastOffset             int64          `json:"last_offset,omitempty"`
	PartCount              int64          `json:"part_count,omitempty"`
	Hash                   string         `json:"hash,omitempty"`
	AgentEnvironment       map[string]any `json:"agent_environment,omitempty"`
	ModelConfig            map[string]any `json:"model_config,omitempty"`
	AgentIdentity          string         `json:"agent_identity,omitempty"`
	ClientHost             string         `json:"client_host,omitempty"`

	// SubmittedDrafts is the hub-owned ledger of issues created from this
	// session's planner drafts (issue #594): a retried !submit skips them
	// instead of creating duplicates.
	SubmittedDrafts []SubmittedDraft `json:"submitted_drafts,omitempty"`

	// Author records the authenticated trusted-proxy user that created the
	// session (proxy-headers auth mode). Empty for ARC/ingest-written sessions.
	Author    string `json:"author,omitempty"`
	StartedAt string `json:"started_at,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	EndedAt   string `json:"ended_at,omitempty"`
	EndReason string `json:"end_reason,omitempty"`
	// Error is the terminal failure reason reported by the archiver (e.g.
	// "exceeded maxTurns (100)", "timeout"); empty for successful runs.
	Error string `json:"error,omitempty"`
	// ExitCode is the terminal exit code reported by the archiver; 0/absent
	// means success or unreported.
	ExitCode      int            `json:"exit_code,omitempty"`
	Tokens        map[string]any `json:"tokens,omitempty"`
	ToolCalls     int64          `json:"tool_calls,omitempty"`
	MessageCounts map[string]any `json:"message_counts,omitempty"`
	// ResourceSummary is the rolled-up resource profile (CPU/throttle totals
	// and peak mem/disk/pids/threads) accumulated cumulatively across flushes
	// and the persisted metadata, mirrored into metadata.json so list endpoints
	// expose it without reading the time-series object.
	ResourceSummary *ResourceSummary `json:"resource_summary,omitempty"`
	// PodRequests records the total resource requests of the sandbox pod
	// stamped by the hub at spawn/rejoin time (issue #913), for
	// reservation-based compute costing. Hub-owned across daemon flushes and
	// archive updates; daemon flushes never carry it.
	PodRequests *PodRequests `json:"pod_requests,omitempty"`
	// ActiveSec is the accumulated pod-running seconds across completed
	// active intervals (issue #913): the hub accrues max(0, now -
	// intervalStart) whenever a session leaves a running status
	// (active/starting/needs-attention → paused/closed), so reservation-based
	// costing never bills a paused session's pod time. Hub-owned; daemon
	// flushes never carry it.
	ActiveSec float64 `json:"active_sec,omitempty"`
	// ResumedAt is the RFC3339 timestamp that started the current active
	// pod interval (issue #913): stamped by the hub at initial spawn and on
	// rejoin (paused → active), and cleared when the pod stops on
	// pause/close. Hub-owned across daemon flushes.
	ResumedAt string `json:"resumed_at,omitempty"`
	// PodGeneration is the monotonic sandbox-generation counter of the pod
	// whose lifecycle the record reflects (issue #923): stamped by the hub
	// (1 at create/fork, incremented on every rejoin respawn), echoed back
	// by pi-sessiond on every flush, and used by ingest to ignore
	// stale-generation flushes from a dead pod generation. Hub-owned across
	// daemon flushes; 0 means legacy/unknown (pre-issue-#923 rows), which
	// preserves the pre-generation merge behavior.
	PodGeneration int64 `json:"pod_generation,omitempty"`
	// MetricSamplesFolded is the number of leading samples in the caller's
	// stable, in-order sample history that have already been folded into
	// ResourceSummary. Persisted across flushes and hydrate so that a
	// full-history ref re-fold after the metrics object has been thinned to at
	// most 128 samples does not re-fold the thinned-out samples into the
	// cumulative roll-up (double-counting CPU/peaks).
	MetricSamplesFolded int `json:"metric_samples_folded,omitempty"`
	// HasWipPatch indicates that a rescued write-branch diff was captured
	// for this session (sessions/<id>/wip.patch.gz). Set by the archive
	// ingest path when a wip patch is attached to the multipart upload.
	HasWipPatch bool `json:"has_wip_patch,omitempty"`
	// WipPatchBaseSHA is the base SHA recorded by agentrunner for the wip
	// patch (recorded in metadata.json when the patch is attached).
	WipPatchBaseSHA string `json:"wip_patch_base_sha,omitempty"`
	// EgressDenied is a hub-owned observation flag (issue #362): set when the
	// hub's transcript-ingest egress detector (pkg/hub/egressdetect) sees a
	// sandbox egress denial (envoy DENY contract or historical Squid proxy 403) in a
	// streamed transcript part. Observation only: no approve/request action.
	// EgressDeniedHost records the first denied host for the session-list
	// badge. Daemon flushes never carry these fields; the hub merge keeps
	// them sticky.
	EgressDenied     bool   `json:"egress_denied,omitempty"`
	EgressDeniedHost string `json:"egress_denied_host,omitempty"`
	// EgressEscalationRef records the first pending EgressGrant CR ref
	// ("namespace/name", from the x-agentrunner-egress-escalation header)
	// seen for this session (issue #363 cross-link): the UI surfaces the
	// matching pending grant inline on flagged session cards. Hub-owned and
	// sticky like the flags above; daemon flushes never carry it. Cleared by
	// the hub when the grant is decided so the pending badge dies with the
	// decision; the decided ref is retained in LastEgressEscalationRef.
	EgressEscalationRef string `json:"egress_escalation_ref,omitempty"`
	// LastEgressEscalationRef is the sticky record of the most recent
	// *decided* EgressGrant ref ("namespace/name") for this session: the hub
	// stamps it when clearing EgressEscalationRef on approve/deny so the
	// read-only list_egress_grants MCP tool can still surface the
	// "approved — retry now" / "denied" outcome after the human decision
	// (the decision path clears the pending badge ref authoritatively). Like
	// EgressEscalationRef, it is hub-owned; daemon flushes never carry it.
	LastEgressEscalationRef string `json:"last_egress_escalation_ref,omitempty"`
	// Archived marks a hub-owned flag that hides the session/board card from
	// the default dashboard view. Purely presentational: it never deletes or
	// mutates any stored objects. Set/cleared by the hub's archive endpoints;
	// daemon flushes never carry it.
	Archived   bool   `json:"archived,omitempty"`
	ArchivedAt string `json:"archived_at,omitempty"`
	// AutoRerunAt records when the hub claimed a GitHub Actions auto-rerun
	// for a hard-failed automated session (issue #556): the RFC3339 timestamp
	// of the claim written before the rerun POST fires. Hub-owned and sticky:
	// daemon flushes never carry it, and mergeHubMetadata plus the archive
	// ingest path keep it preserved so a repeated finalize cannot re-arm the
	// rerun.
	AutoRerunAt string `json:"auto_rerun_at,omitempty"`
	// WaveWrapUpAt records when the hub delivered the planner wave wrap-up
	// prompt for a planner session's task wave (issue #778): the RFC3339
	// (nanosecond, RFC3339Nano) timestamp stamped (exactly once, before
	// delivery) when every task the planner authored reaches a terminal
	// state. Hub-owned at-most-once guard: daemon flushes never carry it, so
	// mergeHubMetadata keeps it preserved and duplicate completion signals
	// cannot re-trigger the wrap-up.
	WaveWrapUpAt string `json:"wave_wrap_up_at,omitempty"`
	// Running is a transient runtime flag populated by session-hub responses.
	Running bool `json:"running,omitempty"`
}

// ClosedReport is written at sessions/<id>/_closed only when a session is
// explicitly finalized via Close.
type ClosedReport struct {
	Status      string `json:"status"`
	Error       string `json:"error,omitempty"`
	FinalOffset int64  `json:"finalOffset"`
	PartCount   int64  `json:"partCount"`
	Hash        string `json:"hash"`
}

// NewID generates a time-ordered UUIDv7 session identifier.
func NewID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.New().String()
}

func PartKey(sessionID string, offset int64) string {
	return fmt.Sprintf(PartKeyFormat, sessionID, offset)
}

func PartsPrefix(sessionID string) string {
	return fmt.Sprintf(PartsPrefixFormat, sessionID)
}

func ClosedKey(sessionID string) string {
	return fmt.Sprintf(ClosedKeyFormat, sessionID)
}

func MetadataKey(sessionID string) string {
	return fmt.Sprintf(MetadataKeyFormat, sessionID)
}

func CompactedKey(sessionID string) string {
	return fmt.Sprintf(CompactedKeyFormat, sessionID)
}

func WorkspaceBundleKey(sessionID string) string {
	return fmt.Sprintf(WorkspaceBundleFormat, sessionID)
}

func WipPatchKey(sessionID string) string {
	return fmt.Sprintf(WipPatchKeyFormat, sessionID)
}

// MetricsKey is the object-store key for the gzipped metrics.jsonl shipped by
// pi-sessiond (sessions/<id>/metrics.jsonl.gz). The submission/ingest path is
// out of scope for the metrics-collection issue.
func MetricsKey(sessionID string) string {
	return fmt.Sprintf(MetricsKeyFormat, sessionID)
}

// SessionIDFromFile derives the stable session id from a pi session file path
// such as ~/.pi/agent/sessions/2026-05-06T12-00-00-000Z_<uuid>.jsonl -> <uuid>.
func SessionIDFromFile(path string) string {
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if i := strings.Index(stem, "_"); i >= 0 {
		if id := strings.TrimPrefix(stem[i+1:], "_"); id != "" {
			return id
		}
	}
	return stem
}

// ParsePartOffset extracts the byte offset from a part key such as
// sessions/<id>/parts/part-000000000042.jsonl.gz.
func ParsePartOffset(key string) (int64, bool) {
	base := filepath.Base(key)
	if !strings.HasPrefix(base, "part-") || !strings.HasSuffix(base, ".jsonl.gz") {
		return 0, false
	}
	num := strings.TrimSuffix(strings.TrimPrefix(base, "part-"), ".jsonl.gz")
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}
