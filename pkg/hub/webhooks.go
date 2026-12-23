package hub

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
)

// githubWebhookMaxBodyBytes caps the request body accepted by
// POST /webhooks/github. GitHub's own webhook payloads are far below this;
// the cap only bounds memory for hostile/oversized deliveries.
const githubWebhookMaxBodyBytes = 5 << 20

// ---------- Typed webhook payload structs ----------
//
// These capture only the fields the board consumes, mirroring the shapes in
// board_types.go (PullInfo/IssueInfo/PullReview/CheckRunInfo/ActionsRunInfo).

// GitHubWebhookRepo is the repository section of a GitHub webhook payload.
type GitHubWebhookRepo struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	FullName string `json:"full_name"`
	HTMLURL  string `json:"html_url"`
}

// GitHubWebhookUser is the actor section of a GitHub webhook payload.
type GitHubWebhookUser struct {
	Login string `json:"login"`
}

// webhookLabels adapts GitHub's label objects ([{"name": "..."}]) into plain
// label-name strings for the board-facing webhook structs.
type webhookLabels []string

func (l *webhookLabels) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*l = nil
		return nil
	}
	var items []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(b, &items); err != nil {
		return err
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.Name)
	}
	*l = out
	return nil
}

// GitHubWebhookIssue is the issue section of an "issues" webhook payload.
type GitHubWebhookIssue struct {
	Action      string            `json:"action"`
	Number      int               `json:"number"`
	Title       string            `json:"title"`
	State       string            `json:"state"`
	StateReason string            `json:"state_reason"`
	Body        string            `json:"body"`
	HTMLURL     string            `json:"html_url"`
	UpdatedAt   string            `json:"updated_at"`
	ClosedAt    string            `json:"closed_at"`
	User        GitHubWebhookUser `json:"user"`
	Labels      webhookLabels     `json:"labels"`
	Repo        GitHubWebhookRepo `json:"repository"`
	// IsPullRequest is set by the parser when the payload carries a
	// pull_request key: GitHub's issues event also fires for PRs, and the
	// board's fetchOpenIssues skips those items.
	IsPullRequest bool `json:"-"`
}

// GitHubWebhookPullRequest is the pull_request section of a "pull_request"
// webhook payload.
type GitHubWebhookPullRequest struct {
	Action    string `json:"action"`
	Number    int    `json:"number"`
	Title     string `json:"title"`
	State     string `json:"state"`
	HTMLURL   string `json:"html_url"`
	UpdatedAt string `json:"updated_at"`
	Body      string `json:"body"`
	Draft     bool   `json:"draft"`
	// User carries the PR author (user.login) and Mergeable GitHub's
	// mergeability verdict (true/false; null while computing) — both feed
	// the automergeOnMaintainerApproval fast path inputs (issue #898).
	User           GitHubWebhookUser `json:"user"`
	Mergeable      *bool             `json:"mergeable"`
	Merged         bool              `json:"merged"`
	MergedAt       string            `json:"merged_at"`
	MergeCommitSHA string            `json:"merge_commit_sha"`
	ChangedFiles   int               `json:"changed_files"`
	Additions      int               `json:"additions"`
	Deletions      int               `json:"deletions"`
	Base           struct {
		Ref string `json:"ref"`
	} `json:"base"`
	Head struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	} `json:"head"`
	// HeadSHA is populated by the parser from head.sha (the spec'd source),
	// not from the redundant top-level head_sha key.
	HeadSHA string            `json:"-"`
	Labels  webhookLabels     `json:"labels"`
	Repo    GitHubWebhookRepo `json:"repository"`
}

// GitHubWebhookReview is the review section of a "pull_request_review"
// webhook payload.
type GitHubWebhookReview struct {
	Action      string            `json:"action"`
	ID          int64             `json:"id"`
	State       string            `json:"state"`
	Body        string            `json:"body"`
	CommitID    string            `json:"commit_id"`
	HTMLURL     string            `json:"html_url"`
	SubmittedAt string            `json:"submitted_at"`
	User        GitHubWebhookUser `json:"user"`
	// AuthorAssociation is the reviewer's association with the repository
	// (OWNER/MEMBER/COLLABORATOR/CONTRIBUTOR/NONE); absent on legacy
	// deliveries it decodes to "" (non-qualifying, fails closed).
	AuthorAssociation string `json:"author_association"`
	PullRequest       struct {
		Number  int    `json:"number"`
		HTMLURL string `json:"html_url"`
	} `json:"pull_request"`
	Repo GitHubWebhookRepo `json:"repository"`
}

// GitHubWebhookCheckRun is the check_run section of a "check_run" webhook
// payload.
type GitHubWebhookCheckRun struct {
	Action     string            `json:"action"`
	ID         int64             `json:"id"`
	Name       string            `json:"name"`
	Status     string            `json:"status"`
	Conclusion string            `json:"conclusion"`
	HeadSHA    string            `json:"head_sha"`
	Repo       GitHubWebhookRepo `json:"repository"`
}

// GitHubWebhookWorkflowRun is the workflow_run section of a "workflow_run"
// webhook payload.
type GitHubWebhookWorkflowRun struct {
	Action string `json:"action"`
	Event  string `json:"event"`
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Path   string `json:"path"`
	// HeadBranch is the run's head branch (job ingestion stitches it to a
	// Task via the bot/issue-<N> convention).
	HeadBranch string            `json:"head_branch"`
	HeadSHA    string            `json:"head_sha"`
	Status     string            `json:"status"`
	Conclusion string            `json:"conclusion"`
	HTMLURL    string            `json:"html_url"`
	CreatedAt  string            `json:"created_at"`
	Repo       GitHubWebhookRepo `json:"repository"`
	// RunAttempt is the 1-based re-run attempt (GitHub always sends it on
	// workflow_run; the JobStore ingestion path defends against an absent
	// value by defaulting to 1). Re-runs reuse the run id while incrementing
	// this field, so (run id, attempt) is the immutable per-attempt key.
	RunAttempt int `json:"run_attempt"`
}

// GitHubWebhookRef is the "create"/"delete" (tag push) webhook payload.
type GitHubWebhookRef struct {
	Action  string            `json:"action"`
	Ref     string            `json:"ref"`
	RefType string            `json:"ref_type"`
	Repo    GitHubWebhookRepo `json:"repository"`
}

// GitHubWebhookEvent is the union delivered to the GitHubWebhookHandler:
// exactly one of the payload pointers is populated, keyed by Type.
type GitHubWebhookEvent struct {
	Type        string                    `json:"-"` // GitHub event name (X-GitHub-Event header)
	DeliveryID  string                    `json:"-"` // X-GitHub-Delivery header
	Repo        string                    `json:"-"` // repository full_name from the payload
	Issue       *GitHubWebhookIssue       `json:"issue,omitempty"`
	PullRequest *GitHubWebhookPullRequest `json:"pull_request,omitempty"`
	Review      *GitHubWebhookReview      `json:"review,omitempty"`
	CheckRun    *GitHubWebhookCheckRun    `json:"check_run,omitempty"`
	WorkflowRun *GitHubWebhookWorkflowRun `json:"workflow_run,omitempty"`
	Ref         *GitHubWebhookRef         `json:"ref,omitempty"`
}

// GitHubWebhookHandler is the injectable hook invoked for parsed webhook
// events; nil (default) means the receiver only verifies and logs.
type GitHubWebhookHandler func(ctx context.Context, ev GitHubWebhookEvent)

// verifyGitHubWebhookSignature checks the X-Hub-Signature-256 header against
// an HMAC-SHA256 of the raw body. The secret is used as raw bytes (no
// decoding, consistent with the --token-signing-key convention); the hex
// digest comparison is constant-time.
func verifyGitHubWebhookSignature(secret string, raw []byte, sigHeader string) bool {
	const prefix = "sha256="
	if !strings.HasPrefix(sigHeader, prefix) {
		return false
	}
	hexSig := sigHeader[len(prefix):]
	if hexSig == "" {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(raw)
	want := hex.EncodeToString(mac.Sum(nil))
	if len(hexSig) != len(want) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(hexSig), []byte(want)) == 1
}

// parseGitHubWebhookEvent unmarshals a raw delivery body into the union
// event for the given GitHub event name.
//
// Real GitHub payloads place "repository" at the top level of the event body,
// not inside the per-event object (issue/pull_request/review/check_run/
// workflow_run); the parsers prefer the top-level copy and fall back to a
// nested copy for synthetic payloads that embed it in the object.
func parseGitHubWebhookEvent(eventType string, raw []byte) (GitHubWebhookEvent, error) {
	var ev GitHubWebhookEvent
	// webhookRepo picks the repo section: the top-level payload repository
	// wins when present, else the nested object copy.
	webhookRepo := func(top, nested GitHubWebhookRepo) GitHubWebhookRepo {
		if top.FullName != "" {
			return top
		}
		return nested
	}
	switch eventType {
	case "issues":
		// The pull_request sibling key inside the issue object marks
		// issues-event payloads that actually describe a PR (GitHub fires
		// issues events for PRs too).
		var wire struct {
			Action string            `json:"action"`
			Repo   GitHubWebhookRepo `json:"repository"`
			Issue  *struct {
				GitHubWebhookIssue
				PullRequest json.RawMessage `json:"pull_request"`
			} `json:"issue"`
		}
		if err := json.Unmarshal(raw, &wire); err != nil {
			return ev, err
		}
		if wire.Issue == nil {
			return ev, errors.New("issues payload missing issue object")
		}
		issue := wire.Issue.GitHubWebhookIssue
		if issue.Action == "" {
			issue.Action = wire.Action
		}
		issue.Repo = webhookRepo(wire.Repo, issue.Repo)
		issue.IsPullRequest = len(wire.Issue.PullRequest) > 0
		ev.Issue = &issue
		ev.Repo = issue.Repo.FullName
	case "pull_request":
		var wire struct {
			Action      string                    `json:"action"`
			Repo        GitHubWebhookRepo         `json:"repository"`
			PullRequest *GitHubWebhookPullRequest `json:"pull_request"`
		}
		if err := json.Unmarshal(raw, &wire); err != nil {
			return ev, err
		}
		pr := wire.PullRequest
		if pr == nil {
			return ev, errors.New("pull_request payload missing pull_request object")
		}
		if pr.Action == "" {
			pr.Action = wire.Action
		}
		pr.Repo = webhookRepo(wire.Repo, pr.Repo)
		pr.HeadSHA = pr.Head.SHA
		ev.PullRequest = pr
		ev.Repo = pr.Repo.FullName
	case "pull_request_review":
		var wire struct {
			Action string               `json:"action"`
			Repo   GitHubWebhookRepo    `json:"repository"`
			Review *GitHubWebhookReview `json:"review"`
		}
		if err := json.Unmarshal(raw, &wire); err != nil {
			return ev, err
		}
		if wire.Review == nil {
			return ev, errors.New("pull_request_review payload missing review object")
		}
		if wire.Review.Action == "" {
			wire.Review.Action = wire.Action
		}
		wire.Review.Repo = webhookRepo(wire.Repo, wire.Review.Repo)
		ev.Review = wire.Review
		ev.Repo = wire.Review.Repo.FullName
	case "check_run":
		var cr struct {
			Repo     GitHubWebhookRepo      `json:"repository"`
			CheckRun *GitHubWebhookCheckRun `json:"check_run"`
		}
		if err := json.Unmarshal(raw, &cr); err != nil {
			return ev, err
		}
		if cr.CheckRun == nil {
			return ev, errors.New("check_run payload missing check_run object")
		}
		cr.CheckRun.Repo = webhookRepo(cr.Repo, cr.CheckRun.Repo)
		ev.CheckRun = cr.CheckRun
		ev.Repo = cr.CheckRun.Repo.FullName
	case "workflow_run":
		var wr struct {
			Repo        GitHubWebhookRepo         `json:"repository"`
			WorkflowRun *GitHubWebhookWorkflowRun `json:"workflow_run"`
		}
		if err := json.Unmarshal(raw, &wr); err != nil {
			return ev, err
		}
		if wr.WorkflowRun == nil {
			return ev, errors.New("workflow_run payload missing workflow_run object")
		}
		wr.WorkflowRun.Repo = webhookRepo(wr.Repo, wr.WorkflowRun.Repo)
		ev.WorkflowRun = wr.WorkflowRun
		ev.Repo = wr.WorkflowRun.Repo.FullName
	case "create", "delete":
		var ref GitHubWebhookRef
		if err := json.Unmarshal(raw, &ref); err != nil {
			return ev, err
		}
		ev.Ref = &ref
		ev.Repo = ref.Repo.FullName
	default:
		return ev, errors.New("unsupported webhook event type")
	}
	return ev, nil
}

// handleGitHubWebhook serves POST /webhooks/github: the optional fail-closed
// GitHub webhook receiver. When no secret is configured the route is inert
// and answers 404; otherwise the request must carry a valid
// X-Hub-Signature-256 HMAC-SHA256 signature over the raw body before any
// parsing happens. Unknown events are acknowledged with 200 so GitHub does
// not retry them.
func (s *Server) handleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	if s.ingestorURL != "" {
		// --role=web (issue #520): forward the delivery verbatim to the
		// ingestor writer replica so its own HMAC verification runs on the
		// exact raw body bytes GitHub signed (no re-signing here; see
		// proxyGitHubWebhook).
		s.proxyGitHubWebhook(w, r)
		return
	}
	secret := s.githubWebhookSecret
	if secret == "" {
		// Fail closed: the route is registered but inert until a secret
		// is configured.
		http.NotFound(w, r)
		return
	}
	// The HMAC covers the raw body, so the body must be read (and capped)
	// before the signature check; an oversized body is rejected with 413.
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, githubWebhookMaxBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "webhook body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "cannot read webhook body", http.StatusBadRequest)
		return
	}
	if !verifyGitHubWebhookSignature(secret, raw, r.Header.Get("X-Hub-Signature-256")) {
		http.Error(w, "invalid webhook signature", http.StatusUnauthorized)
		return
	}
	eventType := strings.TrimSpace(r.Header.Get("X-GitHub-Event"))
	if eventType == "" {
		http.Error(w, "missing X-GitHub-Event header", http.StatusBadRequest)
		return
	}
	deliveryID := strings.TrimSpace(r.Header.Get("X-GitHub-Delivery"))

	switch eventType {
	case "ping":
		// Acknowledged without hook dispatch (no body parsing).
	case "issues", "pull_request", "pull_request_review", "check_run", "workflow_run":
		ev, err := parseGitHubWebhookEvent(eventType, raw)
		if err != nil {
			http.Error(w, "malformed webhook payload", http.StatusBadRequest)
			return
		}
		ev.Type = eventType
		ev.DeliveryID = deliveryID
		s.dispatchGitHubWebhook(r, ev)
	case "create", "delete":
		// Only tag pushes (releases) matter to the board; branch create/
		// delete deliveries are acknowledged without dispatch.
		ev, err := parseGitHubWebhookEvent(eventType, raw)
		if err != nil {
			http.Error(w, "malformed webhook payload", http.StatusBadRequest)
			return
		}
		if ev.Ref == nil || ev.Ref.RefType != "tag" {
			break
		}
		ev.Type = eventType
		ev.DeliveryID = deliveryID
		s.dispatchGitHubWebhook(r, ev)
	default:
		// Unknown event types are ignored cleanly (200) so GitHub does not
		// retry deliveries this hub has no use for.
	}
	w.WriteHeader(http.StatusOK)
}

// dispatchGitHubWebhook logs a one-line delivery summary (never the body,
// signature, or secret) and invokes the configured handler, if any.
func (s *Server) dispatchGitHubWebhook(r *http.Request, ev GitHubWebhookEvent) {
	log.Printf("github webhook: event=%s delivery=%s repo=%s", ev.Type, ev.DeliveryID, ev.Repo)
	if s.githubWebhookHandler != nil {
		s.githubWebhookHandler(r.Context(), ev)
		return
	}
	// No handler (issue #520): this replica cannot ingest the delivery — a
	// --role=web replica runs no TaskWatcher, so a secret-configured local
	// receiver without --ingestor-url would HMAC-verify, ack 200, and
	// silently discard the event while GitHub stops retrying (board goes
	// stale). Log loudly: cmd/session-hub fails that misconfiguration at
	// startup, but ad-hoc server configs can still land here.
	log.Printf("WARNING: github webhook delivery %s (event=%s repo=%s) ACKed but DISCARDED: no webhook handler is configured on this replica (web replicas need --ingestor-url)", ev.DeliveryID, ev.Type, ev.Repo)
}
