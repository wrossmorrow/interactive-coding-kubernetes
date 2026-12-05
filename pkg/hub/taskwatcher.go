package hub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- JSON data shapes for GET /api/board ----------

// BoardIssue is the GitHub-side issue summary shown on a board card.
type BoardIssue struct {
	Number    int      `json:"number"`
	Title     string   `json:"title,omitempty"`
	State     string   `json:"state"`
	ClosedAt  string   `json:"closed_at"`
	UpdatedAt string   `json:"updated_at,omitempty"`
	Labels    []string `json:"labels"`
	HTMLURL   string   `json:"html_url"`
}

// BoardPR is the GitHub-side pull request summary shown on a board card.
type BoardPR struct {
	Number         int      `json:"number"`
	Title          string   `json:"title"`
	State          string   `json:"state"`
	Merged         bool     `json:"merged"`
	MergedAt       string   `json:"merged_at"`
	MergeCommitSHA string   `json:"merge_commit_sha"`
	Base           string   `json:"base"`
	Head           string   `json:"head"`
	Body           string   `json:"body"`
	ChangedFiles   int      `json:"changed_files"`
	Additions      int      `json:"additions"`
	Deletions      int      `json:"deletions"`
	HTMLURL        string   `json:"html_url"`
	Labels         []string `json:"labels,omitempty"`
	// ReviewState is the PR's GitHub review state ("approved",
	// "changes_requested", "commented", or "unreviewed"), derived from the
	// newest qualifying review. It is only populated for open, unmerged PRs;
	// merged/closed cards carry the "PR merged"/"PR closed" chips instead.
	ReviewState string `json:"review_state,omitempty"`
}

// BoardCheck is a single check-run on the merge (or head) commit.
type BoardCheck struct {
	Id         int64  `json:"id,omitempty"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// BoardRun is a single post-merge workflow run shown on a board card.
type BoardRun struct {
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

// BoardPolicy is the automerge-policy comparison for a card's PR.
type BoardPolicy struct {
	Present         bool     `json:"present"`
	MaxChangedFiles int      `json:"max_changed_files"`
	MaxChangedLines int      `json:"max_changed_lines"`
	WithinFiles     bool     `json:"within_files"`
	WithinLines     bool     `json:"within_lines"`
	BlockedPathHits []string `json:"blocked_path_hits"`
}

// BoardRelease is a tagged release that contains a card's merged PR.
// PublishedAt stays empty: GitHub's list-tags response carries no publish
// date, only the tag name (html_url links to the tag's tree).
type BoardRelease struct {
	Tag         string `json:"tag"`
	Name        string `json:"name,omitempty"`
	PublishedAt string `json:"published_at,omitempty"`
	HTMLURL     string `json:"html_url,omitempty"`
}

// BoardStats is the local rollup of sessions in a card.
type BoardStats struct {
	Tokens              map[string]float64 `json:"tokens"`
	ToolCalls           int64              `json:"tool_calls"`
	ReviewSessions      int                `json:"review_sessions"`
	FixSessions         int                `json:"fix_sessions"`
	Wakeups             int                `json:"wakeups"`
	LastReviewSessionID string             `json:"last_review_session_id,omitempty"`
}

// BoardCard is one pipeline task: a GitHub issue/PR stitched with the
// sessions that advanced it.
type BoardCard struct {
	Repo        string              `json:"repo"`
	IssueNumber int                 `json:"issue_number,omitempty"`
	Issue       *BoardIssue         `json:"issue"`
	PRNumber    int                 `json:"pr_number,omitempty"`
	PR          *BoardPR            `json:"pr"`
	Checks      []BoardCheck        `json:"checks"`
	MainBuild   *BoardRun           `json:"main_build"`
	Policy      *BoardPolicy        `json:"policy"`
	Sessions    []sessions.Metadata `json:"sessions"`
	Stats       BoardStats          `json:"stats"`
	Release     *BoardRelease       `json:"release,omitempty"`
}

// boardResponse is the body of GET /api/board.
type boardResponse struct {
	GeneratedAt      string            `json:"generated_at"`
	GitHubConfigured bool              `json:"github_configured"`
	Cards            []BoardCard       `json:"cards"`
	LatestTags       map[string]string `json:"latest_tags,omitempty"`
}

// ---------- Watcher-internal cache shapes ----------

// PullInfo is the subset of GitHub's pulls response used by the board.
type PullInfo struct {
	Number         int      `json:"number"`
	Title          string   `json:"title"`
	State          string   `json:"state"`
	Merged         bool     `json:"merged"`
	MergedAt       string   `json:"merged_at"`
	MergeCommitSHA string   `json:"merge_commit_sha"`
	Body           string   `json:"body"`
	HTMLURL        string   `json:"html_url"`
	ChangedFiles   int      `json:"changed_files"`
	Additions      int      `json:"additions"`
	Deletions      int      `json:"deletions"`
	Base           string   `json:"base"`
	Head           string   `json:"head"`
	HeadSHA        string   `json:"head_sha"`
	Labels         []string `json:"labels,omitempty"`
}

// IssueInfo is the subset of GitHub's issues response used by the board.
type IssueInfo struct {
	Number    int      `json:"number"`
	Title     string   `json:"title,omitempty"`
	State     string   `json:"state"`
	ClosedAt  string   `json:"closed_at"`
	UpdatedAt string   `json:"updated_at,omitempty"`
	Labels    []string `json:"labels"`
	HTMLURL   string   `json:"html_url"`
}

// CheckRunInfo is a single check-run on a commit.
type CheckRunInfo struct {
	Id         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
}

// ActionsRunInfo is a single workflow run.
type ActionsRunInfo struct {
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
	CreatedAt  string `json:"created_at"`
	// Path is the workflow file path (e.g. ".github/workflows/ci.yml"); when
	// absent, Name is the fallback. Together they identify the workflow so
	// superseded runs can be grouped and only each workflow's newest run can
	// decide its verdict.
	Path string `json:"path,omitempty"`
	Name string `json:"name,omitempty"`
}

// AutomergePolicy is the subset of the repo's automerge-policy.json used for
// board comparison. MaxChangedFiles/MaxChangedLines are nil when absent.
type AutomergePolicy struct {
	MaxChangedFiles *int     `json:"maxChangedFiles"`
	MaxChangedLines *int     `json:"maxChangedLines"`
	BlockedPaths    []string `json:"blockedPaths"`
}

// taskCard is the mutable builder state for one board card.
type taskCard struct {
	repo        string
	issueNumber int
	prNumber    int
	sessions    []sessions.Metadata

	// Cached GitHub state (merged in by the watcher).
	pr        *PullInfo
	prFiles   []string
	prReviews []PullReview
	issue     *IssueInfo
	checks    []CheckRunInfo
	mainBuild *ActionsRunInfo
	policy    *AutomergePolicy
	release   *BoardRelease
}

// ---------- BoardFetcher interface ----------

// BoardFetcher abstracts the read-only GitHub polling performed by the board.
// Methods return (value, newETag, notModified, err): a 304 maps to
// (nil, etag, true, nil), mirroring ReviewFetcher. A missing
// automerge-policy file is reported via ErrAutomergePolicyAbsent.
type BoardFetcher interface {
	FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error)
	// FetchPullFiles returns the changed file paths for the PR (per_page=100).
	FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error)
	// FetchReviews returns the PR's reviews (per_page=100), oldest-first as
	// GitHub returns them.
	FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error)
	FetchIssue(ctx context.Context, repo string, issue int, etag string) (*IssueInfo, string, bool, error)
	// FetchOpenIssues returns the repo's open issues, skipping items that are
	// pull requests (GitHub's /issues endpoint returns both).
	FetchOpenIssues(ctx context.Context, repo string, etag string) ([]IssueInfo, string, bool, error)
	FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]CheckRunInfo, string, bool, error)
	FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]ActionsRunInfo, string, bool, error)
	FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*AutomergePolicy, string, bool, error)
	// FetchTags returns the repo's tags (newest first) plus the fresh ETag.
	// The returned slice is normalized to full semver, newest-first, with
	// non-semver aliases (e.g. "v0") filtered out.
	FetchTags(ctx context.Context, repo string, etag string) ([]BoardRelease, string, bool, error)
	// FetchCompare returns the behind_by count of base relative to head; a
	// commit is contained in the tag iff behind_by == 0. Errors are fail-open.
	FetchCompare(ctx context.Context, repo string, base string, head string) (int, error)
}

// ErrAutomergePolicyAbsent marks a 404 from the automerge-policy contents endpoint.
var ErrAutomergePolicyAbsent = fmt.Errorf("automerge-policy.json not found")

// GitHubBoardFetcher polls GitHub's REST API with conditional ETags, mirroring
// GitHubReviewFetcher.
type GitHubBoardFetcher struct {
	BaseURL       string
	Token         string
	TokenProvider TokenProvider
	HTTPClient    *http.Client
}

func (g *GitHubBoardFetcher) baseURL() string {
	base := strings.TrimRight(g.BaseURL, "/")
	if base == "" {
		base = "https://api.github.com"
	}
	return base
}

func (g *GitHubBoardFetcher) newRequest(ctx context.Context, rawURL string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "k8s-agents-session-hub")
	tok := g.Token
	if g.TokenProvider != nil {
		minted, terr := g.TokenProvider.Token(ctx)
		if terr != nil {
			return nil, fmt.Errorf("github auth token: %w", terr)
		}
		tok = minted
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return req, nil
}

func (g *GitHubBoardFetcher) httpClient() *http.Client {
	if g.HTTPClient != nil {
		return g.HTTPClient
	}
	return &http.Client{Timeout: 15 * time.Second}
}

// errHTTPNotFound marks an HTTP 404 from any board endpoint. It is mapped to
// ErrAutomergePolicyAbsent only by FetchAutomergePolicy; other endpoints
// surface a descriptive error.
var errHTTPNotFound = fmt.Errorf("github board: HTTP 404 not found")

// errGitHubRateLimited marks a GitHub rate-limit response (403 with
// X-RateLimit-Remaining: 0, or 429). Reset carries the computed deadline
// until which board sweeps should be skipped.
type errGitHubRateLimited struct {
	Reset time.Time
}

func (e *errGitHubRateLimited) Error() string {
	return fmt.Sprintf("github board: rate limited until %s", e.Reset.Format(time.RFC3339))
}

// githubRateLimitedBackoff is the conservative backoff applied when the
// rate-limit reset header is missing or unparseable, and the clamp for reset
// deadlines already in the past, so a bad header can never disable backoff.
const githubRateLimitedBackoff = 60 * time.Second

// rateLimitDeadline computes the rate-limit reset deadline from a response,
// reporting whether the response is a rate-limit response at all. Only 403
// with X-RateLimit-Remaining: 0 (primary/secondary rate limit) and 429 are
// rate limits; a plain 403 (bad token, permission) is not. The deadline comes
// from X-RateLimit-Reset (unix epoch seconds) on 403 and Retry-After
// (seconds, relative) on 429, falling back to githubRateLimitedBackoff when
// the header is missing/unparseable or the reset is already in the past.
func rateLimitDeadline(resp *http.Response) (time.Time, bool) {
	var deadline time.Time
	switch resp.StatusCode {
	case http.StatusForbidden:
		if rem, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("X-RateLimit-Remaining"))); err != nil || rem != 0 {
			return time.Time{}, false
		}
		if reset, err := strconv.ParseInt(strings.TrimSpace(resp.Header.Get("X-RateLimit-Reset")), 10, 64); err == nil {
			deadline = time.Unix(reset, 0)
		} else {
			deadline = time.Now().Add(githubRateLimitedBackoff)
		}
	case http.StatusTooManyRequests:
		if ra, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); err == nil {
			deadline = time.Now().Add(time.Duration(ra) * time.Second)
		} else {
			deadline = time.Now().Add(githubRateLimitedBackoff)
		}
	default:
		return time.Time{}, false
	}
	if now := time.Now(); deadline.Before(now) {
		deadline = now.Add(githubRateLimitedBackoff)
	}
	return deadline, true
}

// boardGet performs a conditional GET and decodes the body into out.
func (g *GitHubBoardFetcher) boardGet(ctx context.Context, rawURL string, etag string, out any) (fetched bool, newETag string, err error) {
	req, err := g.newRequest(ctx, rawURL)
	if err != nil {
		return false, etag, err
	}
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := g.httpClient().Do(req)
	if err != nil {
		return false, etag, err
	}
	defer func() { _ = resp.Body.Close() }()

	// Track rate-limit headroom for the board sweep stats line. Request
	// outcomes are counted by the statsBoardFetcher wrapper from the call
	// result, so only headers are observed here.
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.observeHeaders(resp.Header)
	}

	if resp.StatusCode == http.StatusNotModified {
		return false, etag, nil
	}
	if resp.StatusCode == http.StatusNotFound {
		return false, etag, fmt.Errorf("%w: %s", errHTTPNotFound, rawURL)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		if deadline, ok := rateLimitDeadline(resp); ok {
			return false, etag, fmt.Errorf("github board get %s: %w", rawURL, &errGitHubRateLimited{Reset: deadline})
		}
		return false, etag, fmt.Errorf("github board get %s: HTTP %d: %s", rawURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return false, etag, err
	}
	newETag = resp.Header.Get("ETag")
	if newETag == "" {
		newETag = etag
	}
	return true, newETag, nil
}

func (g *GitHubBoardFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/pulls/%d", g.baseURL(), repo, pr)
	var raw struct {
		Number         int    `json:"number"`
		Title          string `json:"title"`
		State          string `json:"state"`
		Merged         bool   `json:"merged"`
		MergedAt       string `json:"merged_at"`
		MergeCommitSHA string `json:"merge_commit_sha"`
		Body           string `json:"body"`
		HTMLURL        string `json:"html_url"`
		ChangedFiles   int    `json:"changed_files"`
		Additions      int    `json:"additions"`
		Deletions      int    `json:"deletions"`
		Base           struct {
			Ref string `json:"ref"`
		} `json:"base"`
		Head struct {
			Ref string `json:"ref"`
			SHA string `json:"sha"`
		} `json:"head"`
		Labels []struct {
			Name string `json:"name"`
		} `json:"labels"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil // HTTP 304
	}
	labels := make([]string, 0, len(raw.Labels))
	for _, l := range raw.Labels {
		if l.Name != "" {
			labels = append(labels, l.Name)
		}
	}
	return &PullInfo{
		Number:         raw.Number,
		Title:          raw.Title,
		State:          raw.State,
		Merged:         raw.Merged,
		MergedAt:       raw.MergedAt,
		MergeCommitSHA: raw.MergeCommitSHA,
		Body:           raw.Body,
		HTMLURL:        raw.HTMLURL,
		ChangedFiles:   raw.ChangedFiles,
		Additions:      raw.Additions,
		Deletions:      raw.Deletions,
		Base:           raw.Base.Ref,
		Head:           raw.Head.Ref,
		HeadSHA:        raw.Head.SHA,
		Labels:         labels,
	}, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/pulls/%d/files?per_page=100", g.baseURL(), repo, pr)
	var raw []struct {
		Filename string `json:"filename"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	paths := make([]string, 0, len(raw))
	for _, f := range raw {
		if f.Filename != "" {
			paths = append(paths, f.Filename)
		}
	}
	return paths, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/pulls/%d/reviews?per_page=100", g.baseURL(), repo, pr)
	var raw []PullReview
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	return raw, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*IssueInfo, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/issues/%d", g.baseURL(), repo, issue)
	var raw struct {
		Number    int    `json:"number"`
		Title     string `json:"title"`
		State     string `json:"state"`
		ClosedAt  string `json:"closed_at"`
		UpdatedAt string `json:"updated_at"`
		Labels    []struct {
			Name string `json:"name"`
		} `json:"labels"`
		HTMLURL string `json:"html_url"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	labels := make([]string, 0, len(raw.Labels))
	for _, l := range raw.Labels {
		if l.Name != "" {
			labels = append(labels, l.Name)
		}
	}
	return &IssueInfo{
		Number:    raw.Number,
		Title:     raw.Title,
		State:     raw.State,
		ClosedAt:  raw.ClosedAt,
		UpdatedAt: raw.UpdatedAt,
		Labels:    labels,
		HTMLURL:   raw.HTMLURL,
	}, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]IssueInfo, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/issues?state=open&per_page=100", g.baseURL(), repo)
	type rawIssue struct {
		Number    int    `json:"number"`
		Title     string `json:"title"`
		State     string `json:"state"`
		ClosedAt  string `json:"closed_at"`
		UpdatedAt string `json:"updated_at"`
		Labels    []struct {
			Name string `json:"name"`
		} `json:"labels"`
		HTMLURL     string    `json:"html_url"`
		PullRequest *struct{} `json:"pull_request"`
	}
	// Follow Link: rel="next" pagination (capped) so repos with more than
	// one page of open issues are not silently truncated. The conditional
	// ETag is only sent on the first page; subsequent pages are plain GETs.
	var raw []rawIssue
	newETag := etag
	next := u
	for page := 0; next != ""; page++ {
		if page >= 20 {
			return nil, etag, false, fmt.Errorf("fetch open issues: too many pages")
		}
		req, err := g.newRequest(ctx, next)
		if err != nil {
			return nil, etag, false, err
		}
		if page == 0 && etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := g.httpClient().Do(req)
		if err != nil {
			return nil, etag, false, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		_ = resp.Body.Close()
		if err != nil {
			return nil, etag, false, err
		}
		if s := boardSweepStatsFrom(ctx); s != nil {
			s.observeHeaders(resp.Header)
			if page > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				// Each extra 2xx page is its own rate-limited request; the
				// first page's outcome (and any 304/404) is counted by the
				// statsBoardFetcher wrapper, so it must not be counted here.
				s.observeStatus(resp.StatusCode)
			}
		}
		if resp.StatusCode == http.StatusNotModified {
			return nil, etag, true, nil
		}
		if resp.StatusCode == http.StatusNotFound {
			return nil, etag, false, fmt.Errorf("%w: %s", errHTTPNotFound, next)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			msg := strings.TrimSpace(string(body))
			if len(msg) > 2048 {
				msg = msg[:2048]
			}
			if deadline, ok := rateLimitDeadline(resp); ok {
				return nil, etag, false, fmt.Errorf("github board get %s: %w", next, &errGitHubRateLimited{Reset: deadline})
			}
			return nil, etag, false, fmt.Errorf("github board get %s: HTTP %d: %s", next, resp.StatusCode, msg)
		}
		var pageRaw []rawIssue
		if err := json.Unmarshal(body, &pageRaw); err != nil {
			return nil, etag, false, err
		}
		raw = append(raw, pageRaw...)
		if page == 0 {
			if e := resp.Header.Get("ETag"); e != "" {
				newETag = e
			}
		}
		next = nextLinkURL(resp.Header.Get("Link"), resp.Request.URL.String())
	}
	out := make([]IssueInfo, 0, len(raw))
	for _, r := range raw {
		if r.PullRequest != nil {
			continue // /issues returns pull requests too
		}
		labels := make([]string, 0, len(r.Labels))
		for _, l := range r.Labels {
			if l.Name != "" {
				labels = append(labels, l.Name)
			}
		}
		out = append(out, IssueInfo{
			Number:    r.Number,
			Title:     r.Title,
			State:     r.State,
			ClosedAt:  r.ClosedAt,
			UpdatedAt: r.UpdatedAt,
			Labels:    labels,
			HTMLURL:   r.HTMLURL,
		})
	}
	return out, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]CheckRunInfo, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/commits/%s/check-runs?filter=latest&per_page=100", g.baseURL(), repo, url.PathEscape(sha))
	var raw struct {
		CheckRuns []struct {
			Id         int64  `json:"id"`
			Name       string `json:"name"`
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
		} `json:"check_runs"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	out := make([]CheckRunInfo, 0, len(raw.CheckRuns))
	// Defense-in-depth: filter=latest should already collapse re-runs to the
	// latest attempt per check name, but dedup here too in case the API ever
	// ignores the filter. Highest id wins (latest attempt).
	keep := make(map[string]int, len(raw.CheckRuns))
	for _, c := range raw.CheckRuns {
		idx, seen := keep[c.Name]
		if !seen || c.Id > out[idx].Id {
			if seen {
				out[idx] = CheckRunInfo{Id: c.Id, Name: c.Name, Status: c.Status, Conclusion: c.Conclusion}
			} else {
				keep[c.Name] = len(out)
				out = append(out, CheckRunInfo{Id: c.Id, Name: c.Name, Status: c.Status, Conclusion: c.Conclusion})
			}
		}
	}
	return out, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]ActionsRunInfo, string, bool, error) {
	const perPage = 100
	// Non-nil start: a commit with zero push runs must return a definitive
	// (empty but non-nil) set, not nil (which callers read as "never fetched").
	out := make([]ActionsRunInfo, 0, perPage)
	// Conditional GET only applies to page 1; subsequent pages are plain
	// GETs (the set is large enough that a single ETag revalidation cannot
	// serve every page).
	etagIn := etag
	var newETag string
	for page := 1; ; page++ {
		u := fmt.Sprintf("%s/repos/%s/actions/runs?head_sha=%s&event=push&per_page=%d&page=%d", g.baseURL(), repo, url.QueryEscape(sha), perPage, page)
		var raw struct {
			WorkflowRuns []struct {
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
				HTMLURL    string `json:"html_url"`
				CreatedAt  string `json:"created_at"`
				Path       string `json:"path"`
				Name       string `json:"name"`
			} `json:"workflow_runs"`
		}
		fetched, tag, err := g.boardGet(ctx, u, etagIn, &raw)
		if err != nil {
			return nil, etag, false, err
		}
		if !fetched {
			// 304 on page 1: the whole set is unchanged.
			return nil, etag, true, nil
		}
		newETag = tag
		for _, r := range raw.WorkflowRuns {
			out = append(out, ActionsRunInfo{Status: r.Status, Conclusion: r.Conclusion, HTMLURL: r.HTMLURL, CreatedAt: r.CreatedAt, Path: r.Path, Name: r.Name})
		}
		if len(raw.WorkflowRuns) < perPage {
			break
		}
		etagIn = ""
	}
	return out, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*AutomergePolicy, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/contents/.github/automerge-policy.json", g.baseURL(), repo)
	var raw struct {
		Type            string   `json:"type"`
		Encoding        string   `json:"encoding"`
		Content         string   `json:"content"`
		MaxChangedFiles *int     `json:"maxChangedFiles"` // tolerate a raw policy-shaped body
		MaxChangedLines *int     `json:"maxChangedLines"`
		BlockedPaths    []string `json:"blockedPaths"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		if errors.Is(err, errHTTPNotFound) {
			// The 404 is remapped to ErrAutomergePolicyAbsent, which the
			// stats wrapper does not treat as a 404; count it here.
			if s := boardSweepStatsFrom(ctx); s != nil {
				s.observeStatus(http.StatusNotFound)
			}
			return nil, etag, false, ErrAutomergePolicyAbsent
		}
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	var policy *AutomergePolicy
	if raw.Type == "file" && raw.Encoding == "base64" && raw.Content != "" {
		content := strings.NewReplacer("\n", "", "\r", "").Replace(raw.Content)
		decoded, err := base64.StdEncoding.DecodeString(content)
		if err != nil {
			return nil, etag, false, fmt.Errorf("automerge-policy.json: decode base64: %w", err)
		}
		policy = &AutomergePolicy{}
		if err := json.Unmarshal(decoded, policy); err != nil {
			return nil, etag, false, fmt.Errorf("automerge-policy.json: parse: %w", err)
		}
	} else {
		policy = &AutomergePolicy{
			MaxChangedFiles: raw.MaxChangedFiles,
			MaxChangedLines: raw.MaxChangedLines,
			BlockedPaths:    raw.BlockedPaths,
		}
	}
	if policy.MaxChangedFiles == nil && policy.MaxChangedLines == nil && len(policy.BlockedPaths) == 0 {
		return nil, etag, false, nil // present but empty -> treated as absent
	}
	return policy, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]BoardRelease, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/tags?per_page=100", g.baseURL(), repo)
	type rawTag struct {
		Name string `json:"name"`
	}
	// Follow Link: rel="next" pagination (capped) so repos with more than
	// one page of tags are not silently truncated. The conditional ETag is
	// only sent on the first page; subsequent pages are plain GETs.
	var raw []rawTag
	newETag := etag
	next := u
	for page := 0; next != ""; page++ {
		if page >= 10 {
			return nil, etag, false, fmt.Errorf("fetch tags: too many pages")
		}
		req, err := g.newRequest(ctx, next)
		if err != nil {
			return nil, etag, false, err
		}
		if page == 0 && etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := g.httpClient().Do(req)
		if err != nil {
			return nil, etag, false, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		_ = resp.Body.Close()
		if err != nil {
			return nil, etag, false, err
		}
		if s := boardSweepStatsFrom(ctx); s != nil {
			s.observeHeaders(resp.Header)
			if page > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				// Each extra 2xx page is its own rate-limited request; the
				// first page's outcome (and any 304/404) is counted by the
				// statsBoardFetcher wrapper, so it must not be counted here.
				s.observeStatus(resp.StatusCode)
			}
		}
		if resp.StatusCode == http.StatusNotModified {
			return nil, etag, true, nil
		}
		if resp.StatusCode == http.StatusNotFound {
			return nil, etag, false, fmt.Errorf("%w: %s", errHTTPNotFound, next)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			msg := strings.TrimSpace(string(body))
			if len(msg) > 2048 {
				msg = msg[:2048]
			}
			if deadline, ok := rateLimitDeadline(resp); ok {
				return nil, etag, false, fmt.Errorf("github board get %s: %w", next, &errGitHubRateLimited{Reset: deadline})
			}
			return nil, etag, false, fmt.Errorf("github board get %s: HTTP %d: %s", next, resp.StatusCode, msg)
		}
		var pageRaw []rawTag
		if err := json.Unmarshal(body, &pageRaw); err != nil {
			return nil, etag, false, err
		}
		raw = append(raw, pageRaw...)
		if page == 0 {
			if e := resp.Header.Get("ETag"); e != "" {
				newETag = e
			}
		}
		next = nextLinkURL(resp.Header.Get("Link"), resp.Request.URL.String())
	}
	out := make([]BoardRelease, 0, len(raw))
	for _, r := range raw {
		if r.Name == "" {
			continue
		}
		out = append(out, BoardRelease{
			Tag:     r.Name,
			Name:    r.Name,
			HTMLURL: fmt.Sprintf("https://github.com/%s/tree/%s", repo, url.PathEscape(r.Name)),
		})
	}
	return out, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	// base is a commit SHA (hex); head may be a tag name with slashes, which
	// GitHub parses as multi-segment path segments — do not escape it.
	u := fmt.Sprintf("%s/repos/%s/compare/%s...%s", g.baseURL(), repo, base, head)
	req, err := g.newRequest(ctx, u)
	if err != nil {
		return 0, err
	}
	resp, err := g.httpClient().Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	// Compare invocations are counted by the statsBoardFetcher wrapper; the
	// HTTP layer only tracks rate-limit headroom here.
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.observeHeaders(resp.Header)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		if deadline, ok := rateLimitDeadline(resp); ok {
			return 0, fmt.Errorf("github compare %s: %w", u, &errGitHubRateLimited{Reset: deadline})
		}
		return 0, fmt.Errorf("github compare %s: HTTP %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var raw struct {
		BehindBy int `json:"behind_by"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return 0, err
	}
	return raw.BehindBy, nil
}

// ---------- Automerge-policy glob matching ----------

func matchPathPattern(pattern, path string) bool {
	pattern = strings.Trim(pattern, "/")
	path = strings.Trim(path, "/")
	if pattern == "" {
		return path == ""
	}
	return matchPathSegments(strings.Split(pattern, "/"), strings.Split(path, "/"))
}

func matchPathSegments(p, s []string) bool {
	memo := map[[2]int]bool{}
	var rec func(pi, si int) bool
	rec = func(pi, si int) bool {
		if pi == len(p) {
			return si == len(s)
		}
		if si == len(s) {
			for _, seg := range p[pi:] {
				if seg != "**" {
					return false
				}
			}
			return true
		}
		key := [2]int{pi, si}
		if v, ok := memo[key]; ok {
			return v
		}
		seg := p[pi]
		var ok bool
		if seg == "**" {
			for i := 0; i <= len(s)-si; i++ {
				if rec(pi+1, si+i) {
					ok = true
					break
				}
			}
		} else {
			ok = matchSegmentPattern(seg, s[si]) && rec(pi+1, si+1)
		}
		memo[key] = ok
		return ok
	}
	return rec(0, 0)
}

func matchSegmentPattern(pat, str string) bool {
	if pat == "" {
		return str == ""
	}
	if pat[0] == '*' {
		for i := 0; i <= len(str); i++ {
			if matchSegmentPattern(pat[1:], str[i:]) {
				return true
			}
		}
		return false
	}
	if len(str) == 0 {
		return false
	}
	if pat[0] == '?' || pat[0] == str[0] {
		return matchSegmentPattern(pat[1:], str[1:])
	}
	return false
}

// ---------- Stitching ----------

var (
	branchIssueRegex = regexp.MustCompile(`^bot/issue-([0-9]+)$`)
	bodyIssueRegex   = regexp.MustCompile(`(?i)\b(Closes|Fixes|Resolves)\s+#([0-9]+)`)
)

// preferSourcePR reports whether the stitching (source) PR should win over an
// existing PR number on the target card when both PRs stitch into the same
// issue. A merged source PR beats an unmerged (or unknown) target PR; a
// merged target PR beats an unmerged source PR; otherwise the higher PR
// number wins.
func preferSourcePR(targetPR, sourcePR *PullInfo, targetNumber, sourceNumber int) bool {
	sourceMerged := sourcePR != nil && sourcePR.Merged
	targetMerged := targetPR != nil && targetPR.Merged
	if sourceMerged && !targetMerged {
		return true
	}
	if targetMerged && !sourceMerged {
		return false
	}
	return sourceNumber > targetNumber
}

// stitchIssueNumber extracts the linked issue number from a PR's head branch
// (bot/issue-<N>) or body (Closes|Fixes|Resolves #<N>).
func stitchIssueNumber(pr *PullInfo) int {
	if pr == nil {
		return 0
	}
	if m := branchIssueRegex.FindStringSubmatch(strings.TrimSpace(pr.Head)); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			return n
		}
	}
	if m := bodyIssueRegex.FindStringSubmatch(pr.Body); m != nil {
		if n, err := strconv.Atoi(m[2]); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func (c *taskCard) key() string {
	if c.issueNumber > 0 {
		return fmt.Sprintf("i:%s:%d", c.repo, c.issueNumber)
	}
	if c.prNumber > 0 {
		return fmt.Sprintf("p:%s:%d", c.repo, c.prNumber)
	}
	if len(c.sessions) > 0 {
		return "s:" + c.repo + ":" + c.sessions[0].SessionID
	}
	return "s:" + c.repo
}

// terminalKeyFor computes the terminal-cache key for a card. When the card's
// PR stitches to an issue, the issue key is used so a sweep-1 terminal
// entry is not orphaned under the pre-stitch p:repo:N key.
func terminalKeyFor(c *taskCard, pr *PullInfo) string {
	if pr != nil {
		if n := stitchIssueNumber(pr); n > 0 {
			return fmt.Sprintf("i:%s:%d", c.repo, n)
		}
	}
	return c.key()
}

func (c *taskCard) newestUpdatedAt() string {
	best := ""
	for i := range c.sessions {
		m := &c.sessions[i]
		t := strings.TrimSpace(m.UpdatedAt)
		if t == "" {
			t = strings.TrimSpace(m.StartedAt)
		}
		if t > best {
			best = t
		}
	}
	return best
}

func (c *taskCard) liveSessions() bool {
	for i := range c.sessions {
		if c.sessions[i].Status != sessions.StatusClosed {
			return true
		}
	}
	return false
}

// buildCards groups normalized sessions into task cards, stitching
// (repo, issue_number) cards with (repo, pr_number) cards when any of:
//   - any session in the pair carries both non-zero IDs, or
//   - the PR head branch is bot/issue-<N>, or
//   - the PR body matches (Closes|Fixes|Resolves) #<N>.
func buildCards(metas []sessions.Metadata, prLookup func(repo string, pr int) *PullInfo) []*taskCard {
	cards := []*taskCard{}
	byIssue := map[string]*taskCard{}
	byPR := map[string]*taskCard{}
	byAnchor := map[string]*taskCard{}

	findIssue := func(repo string, issue int) *taskCard {
		return byIssue[fmt.Sprintf("%s|%d", repo, issue)]
	}
	findPR := func(repo string, pr int) *taskCard {
		return byPR[fmt.Sprintf("%s|%d", repo, pr)]
	}
	newCard := func(repo string, issue, pr int) *taskCard {
		c := &taskCard{repo: repo, issueNumber: issue, prNumber: pr, sessions: []sessions.Metadata{}}
		cards = append(cards, c)
		if issue > 0 {
			byIssue[fmt.Sprintf("%s|%d", repo, issue)] = c
		}
		if pr > 0 {
			byPR[fmt.Sprintf("%s|%d", repo, pr)] = c
		}
		return c
	}
	newIssueCard := func(repo string, issue int) *taskCard {
		c := newCard(repo, issue, 0)
		return c
	}

	// Phase 1: group sessions.
	for _, m := range metas {
		// A session whose issue_number equals its pr_number is always bogus
		// (a PR can never be its own linked issue); drop the issue id and
		// route the session down the PR-only path so it merges onto the real
		// issue card via the normal phase 2 stitching.
		issue := m.IssueNumber
		if issue > 0 && issue == m.PRNumber {
			issue = 0
		}
		// Sessions carrying both IDs are the strongest signal: one merged
		// card keyed on the issue, with the PR number recorded.
		if issue > 0 && m.PRNumber > 0 {
			c := findIssue(m.Repo, issue)
			if c == nil {
				c = newIssueCard(m.Repo, issue)
			}
			c.sessions = append(c.sessions, m)
			if c.prNumber == 0 {
				c.prNumber = m.PRNumber
			}
			byPR[fmt.Sprintf("%s|%d", m.Repo, m.PRNumber)] = c
			continue
		}
		if issue > 0 {
			c := findIssue(m.Repo, issue)
			if c == nil {
				c = newIssueCard(m.Repo, issue)
			}
			c.sessions = append(c.sessions, m)
			continue
		}
		if m.PRNumber > 0 {
			c := findPR(m.Repo, m.PRNumber)
			if c == nil {
				c = newCard(m.Repo, 0, m.PRNumber)
			}
			c.sessions = append(c.sessions, m)
			continue
		}
		key := fmt.Sprintf("%s|%s", m.Repo, m.SessionID)
		c := byAnchor[key]
		if c == nil {
			c = &taskCard{repo: m.Repo, sessions: []sessions.Metadata{}}
			cards = append(cards, c)
			byAnchor[key] = c
		}
		c.sessions = append(c.sessions, m)
	}

	// Phase 2: merge issue-only cards with PR-only cards via the PR's branch/body.
	type stitchWork struct {
		source *taskCard
		target *taskCard
	}
	var merges []stitchWork
	for _, c := range cards {
		if c == nil || c.prNumber == 0 || c.issueNumber > 0 {
			continue // only pr-only cards need stitching
		}
		// Fast path: a card already recorded this PR number. This is the
		// "some session in the pair carries both IDs" case and must win over
		// any ordering of the sessions processed earlier.
		knownTarget := byPR[fmt.Sprintf("%s|%d", c.repo, c.prNumber)]
		if knownTarget != nil && knownTarget != c && knownTarget.issueNumber > 0 {
			merges = append(merges, stitchWork{source: c, target: knownTarget})
			continue
		}
		if prLookup == nil {
			continue
		}
		pr := prLookup(c.repo, c.prNumber)
		if pr == nil {
			continue
		}
		n := stitchIssueNumber(pr)
		if n <= 0 {
			continue
		}
		target := findIssue(c.repo, n)
		if target == nil {
			target = newIssueCard(c.repo, n)
		}
		if target == c {
			continue
		}
		merges = append(merges, stitchWork{source: c, target: target})
	}
	if len(merges) > 0 {
		mergedSources := map[*taskCard]bool{}
		for _, mrg := range merges {
			if mergedSources[mrg.source] {
				continue // source already merged elsewhere
			}
			mergedSources[mrg.source] = true
			target := mrg.target
			source := mrg.source
			seen := map[string]bool{}
			for _, s := range target.sessions {
				seen[s.SessionID] = true
			}
			for _, s := range source.sessions {
				if !seen[s.SessionID] {
					target.sessions = append(target.sessions, s)
					seen[s.SessionID] = true
				}
			}
			if target.prNumber != source.prNumber {
				if target.prNumber == 0 {
					target.prNumber = source.prNumber
				} else if prLookup != nil {
					// Stitching a second PR into an issue card that already
					// carries a different PR: keep the merged PR, or the
					// newer PR number when neither is merged.
					targetPR := prLookup(target.repo, target.prNumber)
					sourcePR := prLookup(source.repo, source.prNumber)
					if preferSourcePR(targetPR, sourcePR, target.prNumber, source.prNumber) {
						target.prNumber = source.prNumber
					}
				}
			}
			byPR[fmt.Sprintf("%s|%d", source.repo, source.prNumber)] = target
			byIssue[fmt.Sprintf("%s|%d", target.repo, target.issueNumber)] = target
		}
		result := make([]*taskCard, 0, len(cards))
		for _, c := range cards {
			if c == nil || mergedSources[c] {
				continue
			}
			result = append(result, c)
		}
		cards = result
	}

	// Archived sessions stay in the payload: the UI's state filter renders
	// an archived view and the default view hides them client-side. Dropping
	// them here would make the archived filter and Unarchive button
	// unreachable. Archived metadata is still left in the store and reachable
	// via the per-session endpoints.

	// Planner sessions fan out: a submitted planner session is attached to
	// every derived card — one per issue in its issue_numbers list, created on
	// demand for issues no other session references — so the derived issues
	// each operate like any issue card (own /solve, own PR stitching, own
	// policy) with the planning context visible on each.
	for _, m := range metas {
		if m.SessionKind != sessions.KindPlanner || len(m.IssueNumbers) == 0 {
			continue
		}
		for _, issueN := range m.IssueNumbers {
			if issueN <= 0 {
				continue
			}
			c := findIssue(m.Repo, issueN)
			if c == nil {
				c = newIssueCard(m.Repo, issueN)
			}
			found := false
			for _, s := range c.sessions {
				if s.SessionID == m.SessionID {
					found = true
					break
				}
			}
			if !found {
				c.sessions = append(c.sessions, m)
			}
		}
	}

	// Sort sessions within each card (updated desc, like handleListSessions).
	for _, c := range cards {
		sort.Slice(c.sessions, func(i, j int) bool {
			ti, tj := updatedOrStarted(c.sessions[i]), updatedOrStarted(c.sessions[j])
			return ti > tj
		})
	}
	return cards
}

func updatedOrStarted(m sessions.Metadata) string {
	t := strings.TrimSpace(m.UpdatedAt)
	if t == "" {
		t = strings.TrimSpace(m.StartedAt)
	}
	return t
}

// ---------- Local rollups ----------

func numberFromAny(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	}
	return 0
}

func rollupTokens(metas []sessions.Metadata) map[string]float64 {
	out := map[string]float64{}
	for i := range metas {
		for k, v := range metas[i].Tokens {
			out[k] += numberFromAny(v)
		}
	}
	return out
}

func buildStats(metas []sessions.Metadata) BoardStats {
	st := BoardStats{
		Tokens: rollupTokens(metas),
	}
	for i := range metas {
		m := &metas[i]
		st.ToolCalls += m.ToolCalls
		st.Wakeups += m.WakeupsSinceHumanTurn
		switch m.SessionKind {
		case sessions.KindReview, sessions.KindSuggest:
			st.ReviewSessions++
		case sessions.KindWriteBranch:
			st.FixSessions++
		}
		if strings.TrimSpace(m.LastReviewSessionID) != "" {
			st.LastReviewSessionID = m.LastReviewSessionID
		}
	}
	return st
}

// ---------- Policy comparison / main build / terminal ----------

func withinPolicy(policy *AutomergePolicy, pr *PullInfo, files []string) *BoardPolicy {
	if policy == nil || pr == nil {
		return nil
	}
	out := &BoardPolicy{
		Present:         true,
		MaxChangedFiles: 0,
		MaxChangedLines: 0,
		WithinFiles:     true,
		WithinLines:     true,
		BlockedPathHits: []string{},
	}
	if policy.MaxChangedFiles != nil {
		out.MaxChangedFiles = *policy.MaxChangedFiles
		out.WithinFiles = pr.ChangedFiles <= *policy.MaxChangedFiles
	}
	if policy.MaxChangedLines != nil {
		out.MaxChangedLines = *policy.MaxChangedLines
		out.WithinLines = (pr.Additions + pr.Deletions) <= *policy.MaxChangedLines
	}
	seen := map[string]bool{}
	for _, f := range files {
		for _, pat := range policy.BlockedPaths {
			if matchPathPattern(pat, f) && !seen[f] {
				out.BlockedPathHits = append(out.BlockedPathHits, f)
				seen[f] = true
				break
			}
		}
	}
	return out
}

// failingRunConclusion reports whether a completed run's conclusion counts as a
// hard failure. Only failure/timed_out/stale are failing; action_required
// (fork-approval, a waiting state) and cancelled are non-failing (surfaced
// distinctly by the UI). Mirrors the checks-chip classification in
// ui/static/app.js.
func failingRunConclusion(conclusion string) bool {
	return conclusion == "failure" || conclusion == "timed_out" || conclusion == "stale"
}

// workflowKey identifies the workflow a run belongs to: the workflow-file
// path when present, falling back to the workflow name.
func workflowKey(r ActionsRunInfo) string {
	if r.Path != "" {
		return r.Path
	}
	if r.Name != "" {
		return r.Name
	}
	return "unknown"
}

// aggregatePushRuns folds the push runs on a merge commit into a single run
// shaped like ActionsRunInfo. It returns nil when the commit has no push runs
// (a workflow never triggered for that push).
//
// Runs are grouped by workflow; only the newest run (by created_at) of each
// workflow decides that workflow's verdict. GitHub retains the original failed
// run record after a re-run — the re-run is a *new* record on the same
// head_sha — so an older failure must not pin the aggregate red once a
// superseding run exists. The aggregate is a failure iff any workflow's
// latest run fails, and in-progress iff any latest run is not completed.
// html_url points at the newest run, or at the newest failed run when the
// aggregate is a failure.
func aggregatePushRuns(runs []ActionsRunInfo) *ActionsRunInfo {
	if len(runs) == 0 {
		return nil
	}
	newest := &runs[0]
	for i := range runs {
		if runs[i].CreatedAt > newest.CreatedAt {
			newest = &runs[i]
		}
	}
	byWorkflow := make(map[string]int, len(runs))
	for i := range runs {
		k := workflowKey(runs[i])
		idx, seen := byWorkflow[k]
		if !seen || runs[i].CreatedAt > runs[idx].CreatedAt {
			byWorkflow[k] = i
		}
	}
	notCompleted := false
	failed := false
	var newestFailed *ActionsRunInfo
	for _, idx := range byWorkflow {
		r := &runs[idx]
		if r.Status != "completed" {
			notCompleted = true
			continue
		}
		if failingRunConclusion(r.Conclusion) {
			failed = true
			if newestFailed == nil || r.CreatedAt > newestFailed.CreatedAt {
				newestFailed = r
			}
		}
	}
	if notCompleted {
		return &ActionsRunInfo{Status: "in_progress", HTMLURL: newest.HTMLURL}
	}
	if failed {
		return &ActionsRunInfo{Status: "completed", Conclusion: "failure", HTMLURL: newestFailed.HTMLURL}
	}
	return &ActionsRunInfo{Status: "completed", Conclusion: "success", HTMLURL: newest.HTMLURL}
}

// checksTerminal reports whether all check-runs on a commit are complete and
// none of them fails. With the Option A board invariant (Checks always reflects
// the PR head-commit CI), checks are no longer consulted for merge-card
// terminal acceptance; this remains as a classification helper.
func checksTerminal(checks []CheckRunInfo) bool {
	for i := range checks {
		if checks[i].Status != "completed" {
			return false
		}
		if failingRunConclusion(checks[i].Conclusion) {
			return false
		}
	}
	return true
}

// emptyRunsTerminalSweeps is the number of consecutive sweeps that must see
// the same definitively-fetched empty push-run set on a merged card before
// the vacuous-terminal path is accepted. It guards against Actions
// registration lag: a merge push's runs may register seconds after the first
// fetch, and marking the card terminal on the first clean empty fetch would
// permanently hide them.
const emptyRunsTerminalSweeps = 3

// cardTerminal: PR merged and the merge-commit main build concluded without
// failure. Terminal acceptance deliberately uses ONLY the merge-commit push
// runs — never the head-commit checks chip — because the checks chip always
// reflects the PR head-commit CI (the automerge prerequisite, Option A), which
// is a different run set and must not gate merge-card acceptance on an
// unrelated or flaky head-CI state. A commit with no push runs (a workflow
// never triggered for that push) is vacuously terminal — but only once a
// fetch of that run set has definitively succeeded (runsKnown); an unseen or
// never-fetched run set is not terminal, so a run appearing after an
// asynchronous first fetch is not missed.
func cardTerminal(pr *PullInfo, mainBuild *ActionsRunInfo, runsKnown bool) bool {
	if pr == nil || !pr.Merged || pr.MergeCommitSHA == "" {
		return false
	}
	if mainBuild == nil {
		return runsKnown
	}
	return mainBuild.Status == "completed" && !failingRunConclusion(mainBuild.Conclusion)
}

// ---------- The TaskWatcher ----------

// defaultBoardPollWorkers is the default cap on concurrent per-card fetches
// within one board sweep.
const defaultBoardPollWorkers = 8

// defaultNotFoundCacheTTL is the default negative-cache TTL for HTTP 404s on
// per-repo open-issue fetches.
const defaultNotFoundCacheTTL = 15 * time.Minute

const (
	// releaseProbeBudgetCeiling is the absolute cap on the FetchCompare
	// budget for release resolution per repo per tag-set change. The budget
	// is normally sized from actual need (unresolved merged PRs × the
	// per-PR probe count, tags + slack, since every resolution crawls the
	// tag list oldest-first); the ceiling only bounds pathological repos so
	// one sweep cannot issue an unbounded number of compare calls. PRs
	// beyond the budget stay unresolved until the next sweep tops the
	// budget up (or the next tag-set change resets it).
	releaseProbeBudgetCeiling = 2000
	// releaseProbeBudgetDefault is the fallback budget when a repo's budget
	// has not been sized yet for the current tag set (missing map key).
	releaseProbeBudgetDefault = 200
)

// TaskWatcher polls read-only GitHub data for the board, bounded to live or
// recent (<= maxAge) cards, and caches ETags in memory per key.
type TaskWatcher struct {
	hub      *Server
	fetcher  BoardFetcher
	interval time.Duration
	maxAge   time.Duration

	boardPollWorkers int
	notFoundTTL      time.Duration

	mu          sync.Mutex
	etags       map[string]string
	terminal    map[string]bool
	prData      map[string]*PullInfo
	filesData   map[string][]string
	reviewsData map[string][]PullReview
	issueData   map[string]*IssueInfo
	checksData  map[string][]CheckRunInfo
	runsData    map[string][]ActionsRunInfo
	runsFetched map[string]bool
	// emptyRunsStreak counts consecutive sweeps in which a merged card's
	// push-run set was definitively fetched but vacuously empty. A vacuous
	// terminal is only accepted after emptyRunsTerminalSweeps such sweeps.
	emptyRunsStreak map[string]int
	policyData      map[string]*AutomergePolicy
	openIssuesData  map[string][]IssueInfo
	notFoundCache   map[string]time.Time
	tagsData        map[string][]BoardRelease
	tagsFetched     map[string]bool
	releaseData     map[string]*BoardRelease
	releaseDone     map[string]bool
	// releaseProbeBudget counts remaining FetchCompare calls for release
	// resolution on the current tag set, per repo. Missing key = default
	// budget; sized per tag-set change by resolveReleases from actual need
	// (unresolved merged PRs × per-PR probe count — every resolution crawls
	// the tag list oldest-first, worst case nTags compares; see
	// ensureReleaseProbeBudget).
	releaseProbeBudget map[string]int
	// sweepRateLowLogged edge-triggers the low-rate-limit board sweep stats
	// line: true once X-RateLimit-Remaining has been logged as low and the
	// trigger has not yet re-armed (remaining recovered above the threshold).
	sweepRateLowLogged bool
	// rateLimitedUntil skips board sweeps entirely until the GitHub
	// rate-limit reset deadline observed from a 403/429 response (max of all
	// observed deadlines; zero = not rate limited).
	rateLimitedUntil time.Time
	// rateLimitDeadlineRepos is the repo set whose rows already carry the
	// persisted rate-limit deadline (last ExtendRepoRateLimits batch). The 429
	// path persists only when the deadline moved or a repo not yet in this set
	// appears, so the concurrent 429s of one storm sweep share a single
	// batched statement instead of each re-running the persistence loop. Repos
	// removed from the set when their batched persist fails, so a later 429 in
	// the same storm (or a rate-limit-skipped tick, see
	// retryRateLimitDeadlinePersist) retries the persistence.
	// Guarded by mu.
	rateLimitDeadlineRepos map[string]bool
	// boardCache is the forge-agnostic board-cache persistence seam: warm
	// hydration on the first sweep and fail-open write-through on cache
	// changes (see hydrateBoardCache / upsertRepoCache / upsertIssueCache /
	// upsertPRCache).
	boardCache state.BoardCacheStore
	// hydrated guards the one-shot board-cache hydration.
	hydrated bool
	// boardWatermark is the high-water mark for the per-sweep incremental
	// cross-replica refresh (LoadBoardCacheSince): records changed at or
	// before it are already in memory or were applied to this watcher's
	// current sweep. The mark is app-clock; queries subtract
	// boardCacheClockOverlap so the mark and changed_at (DB clock) are
	// compared with a cross-clock safety margin (see that constant). Zero =
	// nothing loaded yet, so the next refresh falls back to a full load.
	// Guarded by mu.
	boardWatermark time.Time
}

// TaskWatcherOption configures a TaskWatcher.
type TaskWatcherOption func(*TaskWatcher)

// WithBoardPollWorkers sets the max number of concurrent per-card fetches in
// one board sweep. n <= 0 falls back to defaultBoardPollWorkers.
func WithBoardPollWorkers(n int) TaskWatcherOption {
	return func(w *TaskWatcher) { w.boardPollWorkers = n }
}

// WithNotFoundCacheTTL sets the negative-cache TTL for HTTP 404s on per-repo
// open-issue fetches. d <= 0 disables the cache entirely.
func WithNotFoundCacheTTL(d time.Duration) TaskWatcherOption {
	return func(w *TaskWatcher) { w.notFoundTTL = d }
}

// WithBoardCache sets the board-cache persistence seam used for warm
// hydration and write-through. nil restores the default in-memory store.
func WithBoardCache(store state.BoardCacheStore) TaskWatcherOption {
	return func(w *TaskWatcher) { w.boardCache = store }
}

// NewTaskWatcher creates a board poller. interval<=0 disables Start.
func NewTaskWatcher(hub *Server, fetcher BoardFetcher, interval time.Duration, opts ...TaskWatcherOption) *TaskWatcher {
	// Wrap the fetcher so per-call outcomes feed the per-sweep stats collector
	// (see statsBoardFetcher) without changing the BoardFetcher interface.
	var wrapped BoardFetcher
	if fetcher != nil {
		wrapped = &statsBoardFetcher{inner: fetcher}
	}
	w := &TaskWatcher{
		hub:                hub,
		fetcher:            wrapped,
		interval:           interval,
		maxAge:             14 * 24 * time.Hour,
		boardPollWorkers:   defaultBoardPollWorkers,
		notFoundTTL:        defaultNotFoundCacheTTL,
		etags:              map[string]string{},
		terminal:           map[string]bool{},
		prData:             map[string]*PullInfo{},
		filesData:          map[string][]string{},
		reviewsData:        map[string][]PullReview{},
		issueData:          map[string]*IssueInfo{},
		checksData:         map[string][]CheckRunInfo{},
		runsData:           map[string][]ActionsRunInfo{},
		runsFetched:        map[string]bool{},
		emptyRunsStreak:    map[string]int{},
		policyData:         map[string]*AutomergePolicy{},
		openIssuesData:     map[string][]IssueInfo{},
		notFoundCache:      map[string]time.Time{},
		tagsData:           map[string][]BoardRelease{},
		tagsFetched:        map[string]bool{},
		releaseData:        map[string]*BoardRelease{},
		releaseDone:        map[string]bool{},
		releaseProbeBudget: map[string]int{},
	}
	for _, opt := range opts {
		opt(w)
	}
	if w.boardCache == nil {
		w.boardCache = state.NewMemoryBoardCacheStore()
	}
	if w.boardPollWorkers <= 0 {
		w.boardPollWorkers = defaultBoardPollWorkers
	}
	return w
}

// Start launches the periodic board poller loop and returns a stop function.
func (w *TaskWatcher) Start(ctx context.Context) func() {
	if w == nil || w.fetcher == nil || w.interval <= 0 {
		return func() {}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Initial sweep immediately, so the board has GitHub data right away
		// rather than after a full --board-interval.
		select {
		case <-wctx.Done():
			return
		default:
			w.PollOnce(wctx)
		}
		t := time.NewTicker(w.interval)
		defer t.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-t.C:
				w.PollOnce(wctx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// boardViews builds fresh card state from normalized sessions with the
// watcher-cached GitHub data merged in. After session-backed cards are
// built & stitched, zero-session backlog cards are synthesized for any cached
// open issue (repo, number) not already present on a card, so open issues
// with no session yet still appear on the board.
func (w *TaskWatcher) boardViews(normalized []sessions.Metadata) []*taskCard {
	w.mu.Lock()
	prSnapshot := make(map[string]*PullInfo, len(w.prData))
	for k, v := range w.prData {
		prSnapshot[k] = v
	}
	w.mu.Unlock()
	cards := buildCards(normalized, func(repo string, pr int) *PullInfo {
		return prSnapshot[fmt.Sprintf("%s#%d", repo, pr)]
	})
	for _, c := range cards {
		w.applyCache(c)
	}
	w.mu.Lock()
	openSnapshot := make(map[string][]IssueInfo, len(w.openIssuesData))
	for k, v := range w.openIssuesData {
		openSnapshot[k] = v
	}
	w.mu.Unlock()
	present := make(map[string]bool, len(cards))
	for _, c := range cards {
		if c != nil && c.issueNumber > 0 {
			present[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)] = true
		}
	}
	for repo, issues := range openSnapshot {
		for _, iss := range issues {
			if iss.Number <= 0 {
				continue
			}
			if present[fmt.Sprintf("%s#%d", repo, iss.Number)] {
				continue
			}
			iss := iss
			cards = append(cards, &taskCard{
				repo:        repo,
				issueNumber: iss.Number,
				sessions:    []sessions.Metadata{},
				issue:       &iss,
			})
		}
	}
	return cards
}

// BoardCards builds the JSON board view for a normalized session list,
// merging in cached GitHub data.
func (w *TaskWatcher) BoardCards(normalized []sessions.Metadata) []BoardCard {
	return boardViewFromCards(w.boardViews(normalized))
}

// applyCache merges the watcher-cached GitHub data into c.
func (w *TaskWatcher) applyCache(c *taskCard) {
	w.mu.Lock()
	pr := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	files := w.filesData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	reviews := w.reviewsData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	issue := w.issueData[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)]
	policy := w.policyData[c.repo]
	if issue == nil && c.issueNumber > 0 {
		// Fall back to the cached open-issue list: a backlog-to-active
		// transition (e.g. Solve clicked on a zero-session card) must not
		// blank the issue title/labels/URL until the next PollOnce tick.
		for i := range w.openIssuesData[c.repo] {
			if w.openIssuesData[c.repo][i].Number == c.issueNumber {
				iss := w.openIssuesData[c.repo][i]
				issue = &iss
				break
			}
		}
	}
	w.mu.Unlock()
	if c.prNumber > 0 && pr != nil {
		c.pr = pr
		c.prFiles = files
		c.prReviews = reviews
		w.mu.Lock()
		// Checks always reflect the PR head-commit CI — the automerge
		// prerequisite — for open AND merged PRs (Option A). The
		// merge-commit push runs feed only BoardCard.MainBuild.
		if pr.HeadSHA != "" {
			c.checks = w.checksData[fmt.Sprintf("%s#%s", c.repo, pr.HeadSHA)]
		}
		if pr.Merged && pr.MergeCommitSHA != "" {
			runs := w.runsData[fmt.Sprintf("%s#%s", c.repo, pr.MergeCommitSHA)]
			c.mainBuild = aggregatePushRuns(runs)
		}
		w.mu.Unlock()
	}
	if c.issueNumber > 0 && issue != nil {
		c.issue = issue
	}
	if policy != nil {
		c.policy = policy
	}
	w.mu.Lock()
	rel := w.releaseData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	w.mu.Unlock()
	if rel != nil {
		c.release = rel
	}
}

// pollEligible reports whether the card is within the polling window: a live
// (non-closed) session or a newest session updated within the last 14 days.
func (c *taskCard) pollEligible() bool {
	if c.liveSessions() {
		return true
	}
	newest := c.newestUpdatedAt()
	if newest == "" {
		return true
	}
	t, parseErr := time.Parse(time.RFC3339, newest)
	if parseErr != nil {
		return true
	}
	return time.Since(t) <= 14*24*time.Hour
}

// boardCacheForge is the forge label the GitHub-only watcher writes; empty
// on read means the same thing (pre-label records).
const boardCacheForge = "github"

// boardCacheClockOverlap is the safety margin subtracted from the
// high-water mark before it is passed to LoadBoardCacheSince. The mark is
// the hub pod's clock; every store upsert stamps changed_at with the DB
// clock (now()). If the app clock leads the DB clock by more than the load
// query's latency, a peer's upsert committing after a load's snapshot but
// numerically before the captured mark would be invisible to that load and
// fail changed_at > mark for every later load — stranded stale until the
// row changes again. Re-reading the overlap window is cheap and idempotent:
// applyBoardSnapshotLocked dedupes via jsonDeepEqual and only real payload
// diffs count as changes.
const boardCacheClockOverlap = 2 * time.Second

// prCacheEnvelope is the hub-owned opaque JSON shape of PRCacheRecord.Data:
// the PR's whole watcher cache bundle in one record (unknown fields tolerated
// on decode; the shape is hub-internal).
type prCacheEnvelope struct {
	Pull    *PullInfo        `json:"pull,omitempty"`
	Files   []string         `json:"files,omitempty"`
	Reviews []PullReview     `json:"reviews,omitempty"`
	Checks  []CheckRunInfo   `json:"checks,omitempty"`
	Runs    []ActionsRunInfo `json:"runs,omitempty"`
	// RunsKnown records that the push-run set was definitively fetched,
	// including a definitively empty set. JSON omitempty drops an empty
	// (even non-nil) Runs slice, so without this flag a receiving replica
	// hydrating a merged PR's row cannot tell "definitively zero runs"
	// apart from "never fetched".
	RunsKnown bool `json:"runs_known,omitempty"`
}

// parseCacheTime parses an ISO-8601 timestamp for a cache-record projection;
// an empty or unparseable value maps to the zero time (= unset).
func parseCacheTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// forgeIsGitHub reports whether a record's forge label selects it for
// hydration by the (GitHub-only) watcher: "github" or empty (unset).
func forgeIsGitHub(forge string) bool { return forge == "" || forge == boardCacheForge }

// hydrateBoardCache seeds the in-memory board cache from boardCache exactly
// once, at the top of the first PollOnce (the per-sweep cross-replica
// re-read of unclaimed repos lives in refreshUnclaimedRepos). Fail-open: a
// LoadBoardCache error
// is logged and the sweep proceeds with today's empty-cache behavior.
// Hydration never marks the sweep changed — the same sweep's fetches
// (revalidating against the stored ETags) drive change detection.
func (w *TaskWatcher) hydrateBoardCache(ctx context.Context) {
	w.mu.Lock()
	if w.hydrated {
		w.mu.Unlock()
		return
	}
	w.hydrated = true
	store := w.boardCache
	w.mu.Unlock()
	if store == nil {
		return
	}
	// Capture the high-water mark BEFORE the query (same as
	// refreshUnclaimedRepos): a row written concurrently with the load is
	// guaranteed changed_at > mark (within the app/DB clock skew), so the
	// first incremental refresh re-reads it even though the hydration
	// snapshot was already taken without it — its LoadBoardCacheSince call
	// subtracts boardCacheClockOverlap so writes near the mark (or stamped
	// slightly before it by a lagging DB clock) are re-read too. A failed
	// load leaves the mark zero, so every later refresh falls back to a
	// full load until one succeeds.
	mark := time.Now()
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		log.Printf("board poll: load board cache failed (cold start): %v", err)
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.boardWatermark.IsZero() {
		w.boardWatermark = mark
	}
	w.applyBoardSnapshotLocked(snap, nil)
}

// refreshUnclaimedRepos re-reads the shared board cache store and applies
// its records for every repo NOT in skip (the repos this replica claims and
// fetches this tick). This is the cross-replica refresh path: a replica
// never fetches a non-claimed repo itself, so the only way its in-memory
// board view for that repo stays fresh is to re-read the store the claiming
// replica writes through. The read is incremental (LoadBoardCacheSince with
// the boardWatermark high-water mark): only rows changed since the previous
// refresh are decoded and compared, so steady-state cost is O(delta) instead
// of a full-table reload per sweep. Fail-open: a load error is logged and
// the sweep proceeds on the current in-memory data without advancing the
// mark (the next refresh re-reads the same window). Returns whether any
// applied payload record differed from the in-memory state (ETag-only
// changes do not count), so the caller can mark the sweep changed and
// broadcast.
func (w *TaskWatcher) refreshUnclaimedRepos(ctx context.Context, skip map[string]bool) bool {
	w.mu.Lock()
	store := w.boardCache
	watermark := w.boardWatermark
	w.mu.Unlock()
	if store == nil {
		return false
	}
	// Capture the mark BEFORE the query: rows changed after it are picked
	// up by the next refresh, rows changed before it were covered by this
	// one (changed_at > previous watermark). No gap between sweeps within
	// one clock domain. The query subtracts boardCacheClockOverlap: the
	// mark is app-clock while changed_at is the DB clock, so without the
	// margin a peer upsert whose changed_at lands numerically before the
	// mark (DB clock behind app clock) would be skipped by every future
	// load. The re-read overlap window is idempotent.
	mark := time.Now()
	snap, err := store.LoadBoardCacheSince(ctx, watermark.Add(-boardCacheClockOverlap))
	if err != nil {
		log.Printf("board poll: refresh board cache failed: %v", err)
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.boardWatermark = mark
	return w.applyBoardSnapshotLocked(snap, skip)
}

// applyBoardSnapshotLocked applies a loaded snapshot to the in-memory board
// cache, skipping records whose repo is in skip (nil skips nothing). The
// caller must hold w.mu. Returns whether any applied payload record
// (tags, policy, issue info, PR pull/files/reviews/checks/runs, release
// chip) differed from the current in-memory state; ETag-only changes do not
// count. On one-shot hydration the result is deliberately ignored: the same
// sweep's fetches drive change detection.
func (w *TaskWatcher) applyBoardSnapshotLocked(snap *state.BoardCacheSnapshot, skip map[string]bool) bool {
	changed := false
	now := time.Now()
	for _, rec := range snap.Repos {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) {
			continue
		}
		for kind, v := range rec.ETags {
			// The open-issues ETag is deliberately not hydrated: the repos row
			// does not persist the open-issue list payload, so restoring the
			// ETag would make the first sweep a 304 and leave openIssuesData
			// empty — zero-session backlog cards would silently vanish until a
			// real issue change busts the ETag. Force a full re-fetch instead.
			if kind == "open_issues" {
				continue
			}
			w.etags[kind+":"+rec.Repo] = v
		}
		if len(rec.Tags) > 0 {
			var tags []BoardRelease
			if json.Unmarshal(rec.Tags, &tags) == nil {
				if !jsonDeepEqual(w.tagsData[rec.Repo], tags) {
					changed = true
				}
				w.tagsData[rec.Repo] = tags
				w.tagsFetched[rec.Repo] = true
			}
		}
		if len(rec.AutomergePolicy) > 0 {
			var pol AutomergePolicy
			if json.Unmarshal(rec.AutomergePolicy, &pol) == nil {
				if !jsonDeepEqual(w.policyData[rec.Repo], &pol) {
					changed = true
				}
				w.policyData[rec.Repo] = &pol
			}
		}
		if rec.NotFoundUntil.After(now) {
			w.notFoundCache[rec.Repo] = rec.NotFoundUntil
		}
		if rec.RateLimitedUntil.After(now) && rec.RateLimitedUntil.After(w.rateLimitedUntil) {
			w.rateLimitedUntil = rec.RateLimitedUntil
		}
	}
	for _, rec := range snap.Issues {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) || len(rec.Data) == 0 {
			continue
		}
		var info IssueInfo
		if json.Unmarshal(rec.Data, &info) != nil {
			continue
		}
		key := fmt.Sprintf("%s#%d", rec.Repo, rec.Number)
		if !jsonDeepEqual(w.issueData[key], &info) {
			changed = true
		}
		w.issueData[key] = &info
		if rec.ETag != "" {
			w.etags["issue:"+key] = rec.ETag
		}
	}
	for _, rec := range snap.PRs {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) {
			continue
		}
		key := fmt.Sprintf("%s#%d", rec.Repo, rec.Number)
		for kind, v := range rec.ETags {
			switch kind {
			case "pr", "files", "pr-reviews":
				w.etags[kind+":"+key] = v
			case "checks":
				if rec.HeadSHA != "" {
					w.etags["checks:"+rec.Repo+"#"+rec.HeadSHA] = v
				}
			case "runs":
				if rec.MergeCommitSHA != "" {
					w.etags["runs:"+rec.Repo+"#"+rec.MergeCommitSHA] = v
				}
			}
		}
		if len(rec.Data) > 0 {
			var env prCacheEnvelope
			if json.Unmarshal(rec.Data, &env) == nil {
				if env.Pull != nil {
					if !jsonDeepEqual(w.prData[key], env.Pull) {
						changed = true
					}
					w.prData[key] = env.Pull
				}
				if len(env.Files) > 0 {
					if !jsonDeepEqual(w.filesData[key], env.Files) {
						changed = true
					}
					w.filesData[key] = env.Files
				}
				if len(env.Reviews) > 0 {
					if !jsonDeepEqual(w.reviewsData[key], env.Reviews) {
						changed = true
					}
					w.reviewsData[key] = env.Reviews
				}
				if env.Pull != nil && env.Pull.HeadSHA != "" && len(env.Checks) > 0 {
					ck := rec.Repo + "#" + env.Pull.HeadSHA
					if !jsonDeepEqual(w.checksData[ck], env.Checks) {
						changed = true
					}
					w.checksData[ck] = env.Checks
				}
				if env.Pull != nil && env.Pull.Merged && env.Pull.MergeCommitSHA != "" && (len(env.Runs) > 0 || env.RunsKnown) {
					// Hydrate the run set's definitiveness regardless of whether
					// the payload is empty: a definitively empty set (RunsKnown)
					// must restore runsFetched, or the vacuous-terminal streak on
					// this replica could never advance on 304-only sweeps.
					rk := rec.Repo + "#" + env.Pull.MergeCommitSHA
					if !jsonDeepEqual(w.runsData[rk], env.Runs) {
						changed = true
					}
					w.runsData[rk] = env.Runs
					w.runsFetched[rk] = true
				}
			}
		}
		if rec.ReleaseTag != "" {
			if existing := w.releaseData[key]; existing == nil ||
				existing.Tag != rec.ReleaseTag || existing.Name != rec.ReleaseTag {
				changed = true
			}
			w.releaseData[key] = &BoardRelease{Tag: rec.ReleaseTag, Name: rec.ReleaseTag}
		}
		if rec.ReleaseResolved {
			w.releaseDone[key] = true
		}
	}
	return changed
}

// upsertRepoCache writes through the repo's current watcher cache row: the
// record is built under w.mu, the store is invoked outside the lock, and
// errors are logged and swallowed (fail-open — persist failures never fail
// or block the sweep).
func (w *TaskWatcher) upsertRepoCache(ctx context.Context, repo string) {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return
	}
	now := time.Now()
	rec := state.RepoCacheRecord{Repo: repo, Forge: boardCacheForge, ETags: map[string]string{}}
	// The open-issues ETag is deliberately not persisted: the repos row stores
	// no payload column for the open-issue list, so a hydrated ETag without
	// its payload would 304 the first post-restart sweep and leave
	// openIssuesData empty (backlog cards vanish). Persisting no ETag means
	// every startup re-fetches the open-issue list in full.
	for _, kind := range []string{"tags", "policy"} {
		if v, ok := w.etags[kind+":"+repo]; ok {
			rec.ETags[kind] = v
		}
	}
	if exp, ok := w.notFoundCache[repo]; ok {
		rec.NotFoundUntil = exp
	}
	if w.rateLimitedUntil.After(now) {
		rec.RateLimitedUntil = w.rateLimitedUntil
	}
	if len(w.tagsData[repo]) > 0 {
		if b, err := json.Marshal(w.tagsData[repo]); err == nil {
			rec.Tags = b
		}
		rec.LastPolledAt = now
		if w.interval > 0 {
			rec.NextPollAt = now.Add(w.interval)
		}
	}
	if p := w.policyData[repo]; p != nil {
		if b, err := json.Marshal(p); err == nil {
			rec.AutomergePolicy = b
		}
	}
	w.mu.Unlock()
	if err := store.UpsertRepo(ctx, rec); err != nil {
		log.Printf("board poll: persist repo cache %s: %v", repo, err)
	}
}

// upsertIssueCache writes through the issue's current watcher cache row
// (fail-open, like upsertRepoCache).
func (w *TaskWatcher) upsertIssueCache(ctx context.Context, repo string, issue int) {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return
	}
	rec := state.IssueCacheRecord{Repo: repo, Forge: boardCacheForge, Number: issue, FetchedAt: time.Now()}
	if info := w.issueData[fmt.Sprintf("%s#%d", repo, issue)]; info != nil {
		if b, err := json.Marshal(info); err == nil {
			rec.Data = b
		}
		rec.State = info.State
		rec.Title = info.Title
		rec.UpdatedAt = parseCacheTime(info.UpdatedAt)
		rec.ClosedAt = parseCacheTime(info.ClosedAt)
	}
	if v, ok := w.etags["issue:"+repo+"#"+strconv.Itoa(issue)]; ok {
		rec.ETag = v
	}
	w.mu.Unlock()
	if err := store.UpsertIssue(ctx, rec); err != nil {
		log.Printf("board poll: persist issue cache %s#%d: %v", repo, issue, err)
	}
}

// upsertPRCache writes through the PR's current watcher cache row: the whole
// bundle envelope, the per-kind ETags, and the release projections
// (fail-open).
func (w *TaskWatcher) upsertPRCache(ctx context.Context, repo string, pr int) {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return
	}
	key := fmt.Sprintf("%s#%d", repo, pr)
	rec := state.PRCacheRecord{Repo: repo, Forge: boardCacheForge, Number: pr, FetchedAt: time.Now(), ETags: map[string]string{}}
	var env prCacheEnvelope
	if info := w.prData[key]; info != nil {
		env.Pull = info
		rec.State = info.State
		rec.Merged = info.Merged
		rec.HeadSHA = info.HeadSHA
		rec.MergeCommitSHA = info.MergeCommitSHA
	}
	env.Files = w.filesData[key]
	env.Reviews = w.reviewsData[key]
	if env.Pull != nil && env.Pull.HeadSHA != "" {
		if v, ok := w.etags["checks:"+repo+"#"+env.Pull.HeadSHA]; ok {
			rec.ETags["checks"] = v
		}
		env.Checks = w.checksData[repo+"#"+env.Pull.HeadSHA]
	}
	if env.Pull != nil && env.Pull.Merged && env.Pull.MergeCommitSHA != "" {
		rk := repo + "#" + env.Pull.MergeCommitSHA
		if v, ok := w.etags["runs:"+rk]; ok {
			rec.ETags["runs"] = v
		}
		env.Runs = w.runsData[rk]
		// Persist the definitiveness signal (including for a definitively
		// empty set, whose JSON serialization omitempty drops) so warm
		// hydration can restore runsFetched on a fresh replica.
		env.RunsKnown = w.runsFetched[rk]
	}
	for _, kind := range []string{"pr", "files", "pr-reviews"} {
		if v, ok := w.etags[kind+":"+key]; ok {
			rec.ETags[kind] = v
		}
	}
	if rel := w.releaseData[key]; rel != nil {
		rec.ReleaseTag = rel.Tag
	}
	rec.ReleaseResolved = w.releaseDone[key]
	if b, err := json.Marshal(env); err == nil {
		rec.Data = b
	}
	w.mu.Unlock()
	if err := store.UpsertPR(ctx, rec); err != nil {
		log.Printf("board poll: persist PR cache %s#%d: %v", repo, pr, err)
	}
}

// PollOnce performs one conditional-ETag sweep across all eligible cards.
func (w *TaskWatcher) PollOnce(ctx context.Context) {
	if w == nil {
		return
	}
	w.hydrateBoardCache(ctx)
	if w.fetcher == nil {
		return
	}
	w.mu.Lock()
	rateLimited := time.Now().Before(w.rateLimitedUntil)
	w.mu.Unlock()
	if rateLimited {
		// GitHub rate limit not yet reset: skip the whole sweep (fetches,
		// release resolution, broadcast). The deadline was already logged
		// edge-triggered when set; do not log again on skipped ticks.
		// Re-drive deadline persistence dropped by a transient
		// ExtendRepoRateLimits failure: the storm may never emit another 429
		// before the deadline lapses, so the skipped ticks retry the
		// write-through themselves (cheap no-op once every known repo is
		// marked persisted).
		w.retryRateLimitDeadlinePersist(ctx)
		return
	}
	metas := w.hub.listSessionMetas(ctx)
	if metas == nil {
		log.Printf("board poll: metadata index unavailable, skipping sweep")
		return
	}
	normalized := w.hub.normalizeSessions(ctx, metas)
	start := time.Now()
	stats := &sweepStats{minRemaining: -1, limit: -1}
	ctx = withBoardSweepStats(ctx, stats)
	sweep := &sweepState{
		polledRuns: map[string]bool{},
	}
	// Refresh the per-repo open-issue caches: once per unique repo (the
	// union of repos seen in normalized sessions and, when configured, the
	// repo list) so zero-session backlog cards can be synthesized below.
	repoSet := map[string]bool{}
	for _, m := range normalized {
		if strings.TrimSpace(m.Repo) != "" {
			repoSet[m.Repo] = true
		}
	}
	if w.hub != nil && w.hub.githubAppTokenProvider != nil {
		if repos, err := w.hub.cachedRepos(ctx); err == nil {
			for _, r := range repos {
				if strings.TrimSpace(r) != "" {
					repoSet[r] = true
				}
			}
		}
	}
	// Horizontal peer claiming: register the discovered repos in the shared
	// board cache store and atomically claim the due ones, so each repo is
	// polled by exactly one replica per interval (Postgres: FOR UPDATE SKIP
	// LOCKED; memory store: the identical in-process selection). Only claimed
	// repos do per-repo GitHub work this tick; non-claimed repos keep serving
	// their last cached data through applyCache/boardViews.
	claimed := w.claimDueRepos(ctx, repoSet)
	// Cross-replica refresh: this replica never fetches a non-claimed repo
	// this tick, so re-read the shared board cache store for the unclaimed
	// repos (the claiming replica is their writer) and mark the sweep
	// changed when their data moved. Without this, a non-claiming replica
	// would serve whatever was hydrated at startup forever.
	if w.refreshUnclaimedRepos(ctx, claimed) {
		sweep.markChanged()
	}
	// Fetch the automerge policy per claimed repo here, before any card worker
	// starts: every claimed card's repo is a member of claimed, so policyData
	// is fresh for all in-pool fetchPullFiles gating, and fetchPolicy never
	// runs concurrently with other fetchers (no stale repo-row
	// write-through, no in-sweep policy/files race).
	for repo := range claimed {
		if w.fetchOpenIssues(ctx, repo) {
			sweep.markChanged()
		}
		if w.fetchTags(ctx, repo) {
			sweep.markChanged()
		}
		if w.fetchPolicy(ctx, repo) {
			sweep.markChanged()
		}
	}
	cards := w.boardViews(normalized)
	// Collect eligible cards; per-sweep dedup of policy/runs happens inside
	// the worker pool (guarded by the sweep mutex).
	eligible := make([]*taskCard, 0, len(cards))
	for _, c := range cards {
		if c == nil || len(c.sessions) == 0 {
			continue
		}
		// Skip cards whose sessions are all archived: archived sessions are
		// hidden from the default board view and need no GitHub polling.
		anyLive := false
		for _, m := range c.sessions {
			if !m.Archived {
				anyLive = true
				break
			}
		}
		if !anyLive {
			continue
		}
		// Only claimed repos are polled this tick (see claimDueRepos); an
		// unclaimed card keeps its last cached data.
		if !claimed[c.repo] {
			continue
		}
		w.mu.Lock()
		prKey := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
		terminal := w.terminal[terminalKeyFor(c, prKey)]
		w.mu.Unlock()
		if terminal {
			continue
		}
		if !c.pollEligible() {
			continue
		}
		eligible = append(eligible, c)
	}
	workers := w.boardPollWorkers
	if workers > len(eligible) {
		workers = len(eligible)
	}
	if workers > 0 {
		jobs := make(chan *taskCard)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for c := range jobs {
					if w.pollCard(ctx, c, sweep) {
						sweep.markChanged()
					}
					w.postPollTerminalCheck(c)
				}
			}()
		}
		for _, c := range eligible {
			jobs <- c
		}
		close(jobs)
		wg.Wait()
	}
	// Release resolution is driven per repo, independent of card
	// poll-eligibility: tag fetching above already runs per claimed repo for
	// every known repo, and resolution must too. Otherwise merged cards that
	// are never polled (all sessions closed/archived, or newest session older
	// than the 14-day window — e.g. every card after a hub restart, since
	// the release cache is in-memory only) would lose their release chips.
	// Unclaimed repos are skipped: their replica owns the sweep this tick.
	claimedCards := make([]*taskCard, 0, len(claimed))
	for _, c := range cards {
		if c != nil && claimed[c.repo] {
			claimedCards = append(claimedCards, c)
		}
	}
	w.resolveReleases(ctx, claimedCards, sweep)
	// Evict cache entries orphaned by head-SHA rotation, winning-PR swaps,
	// or vanished cards. Runs after the worker pool has joined and
	// resolveReleases completed, so no fetch is in flight. Must not mark
	// the sweep changed or broadcast: the rendered board for every current
	// card is byte-identical before and after the eviction.
	w.mu.Lock()
	w.pruneUnreferencedLocked(cards)
	w.mu.Unlock()
	changed := sweep.changedNow()
	if changed {
		w.hub.broadcastBoardUpdate()
	}
	w.maybeLogSweepStats(stats, changed, time.Since(start))
}

// claimDueRepos registers the discovered repos with the shared board cache
// store and atomically claims the due ones for this sweep. With a single
// watcher every discovered repo is due on the first tick (sweep coverage is
// identical to pre-claim behavior); with N replicas each repo is claimed by
// exactly one replica per poll interval, so the total GitHub API load stays
// roughly constant as replicas scale. A register or claim error fails open:
// every discovered repo is claimed, so a broken store degrades to duplicated
// sweeps rather than a stalled board.
func (w *TaskWatcher) claimDueRepos(ctx context.Context, repoSet map[string]bool) map[string]bool {
	claimed := make(map[string]bool, len(repoSet))
	store := w.boardCache
	if store == nil {
		for r := range repoSet {
			claimed[r] = true
		}
		return claimed
	}
	repos := make([]string, 0, len(repoSet))
	for r := range repoSet {
		repos = append(repos, r)
	}
	sort.Strings(repos)
	claimFailed := false
	if err := store.RegisterRepos(ctx, repos); err != nil {
		log.Printf("board poll: register repos: %v", err)
		// Fail open on a registration failure too: if the schedule rows were
		// never inserted, the claim loop below may find nothing due and every
		// repo would be skipped — a silently stalled sweep. Duplicated sweeps
		// are the safe degradation.
		claimFailed = true
	}
	// The claim deadline must be taken AFTER registration: a freshly
	// registered row's next-poll deadline defaults to the registration
	// time, and an earlier claim "now" would find nothing due.
	now := time.Now()
	for {
		repo, ok, err := store.ClaimDueRepo(ctx, now, w.interval)
		if err != nil {
			log.Printf("board poll: claim due repo: %v", err)
			claimFailed = true
			break
		}
		if !ok {
			break
		}
		if claimed[repo] {
			// pollInterval <= 0 leaves the row due again immediately; claim
			// each repo at most once per sweep so the loop still terminates.
			break
		}
		claimed[repo] = true
	}
	if claimFailed {
		// Fail open on a register/claim error (partial or empty claim set):
		// sweep every discovered repo rather than stall the board.
		for r := range repoSet {
			claimed[r] = true
		}
	}
	return claimed
}

// sweepState holds the per-sweep dedup maps and changed flag, guarded by mu.
type sweepState struct {
	mu         sync.Mutex
	polledRuns map[string]bool
	changed    bool
}

// claimRuns reports true exactly once per repo#<merge-sha> per sweep.
func (s *sweepState) claimRuns(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.polledRuns[key] {
		return false
	}
	s.polledRuns[key] = true
	return true
}

func (s *sweepState) markChanged() {
	s.mu.Lock()
	s.changed = true
	s.mu.Unlock()
}

func (s *sweepState) changedNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// ---------- per-sweep GitHub API stats ----------

// boardSweepLogRateLowFraction edge-triggers the low-rate-limit stats line
// when X-RateLimit-Remaining drops to or below this fraction of
// X-RateLimit-Limit.
const boardSweepLogRateLowFraction = 10

// boardSweepLogRateLowFallback is the absolute X-RateLimit-Remaining
// threshold used when X-RateLimit-Limit is not reported.
const boardSweepLogRateLowFallback = 100

// sweepStats collects per-sweep GitHub API statistics for the board sweep:
// fresh (HTTP 2xx with body) fetches, 304 ETag revalidations, 404s (real
// responses plus notFoundCache short-circuit hits), FetchCompare calls, and
// the lowest X-RateLimit-Remaining observed. Guarded by mu: the sweep fans
// out on the board-poll worker pool, and the HTTP layer reports into the
// same instance through the context.
type sweepStats struct {
	mu             sync.Mutex
	fresh          int // HTTP 2xx responses with a body; each extra pagination page counts separately
	notModified    int // 304 ETag revalidations (zero rate-limit cost)
	notFound       int // real HTTP 404 responses
	notFoundCached int // notFoundCache short-circuit hits (no network cost)
	compares       int // FetchCompare calls issued during the sweep
	minRemaining   int // lowest X-RateLimit-Remaining seen (-1 = none observed)
	limit          int // X-RateLimit-Limit (-1 = not reported)
}

// recordCall counts one BoardFetcher call outcome derived from the
// (value, newETag, notModified, err) contract: a notModified result is a 304
// revalidation, an errHTTPNotFound result is a real 404, and any other
// successful call is a fresh fetch.
func (s *sweepStats) recordCall(err error, notModified bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case notModified:
		s.notModified++
	case errors.Is(err, errHTTPNotFound):
		s.notFound++
	case err == nil:
		s.fresh++
	}
}

// observeStatus counts one HTTP response whose status is known (used for
// extra 2xx pagination pages beyond the first of a fetch — 304/404 outcomes
// are counted solely via recordCall — and for 404s that get remapped before
// reaching the caller, e.g. ErrAutomergePolicyAbsent).
func (s *sweepStats) observeStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case status == http.StatusNotModified:
		s.notModified++
	case status == http.StatusNotFound:
		s.notFound++
	case status >= 200 && status < 300:
		s.fresh++
	}
}

// observeHeaders tracks X-RateLimit-Remaining (lowest seen) and
// X-RateLimit-Limit. Missing or unparseable values are tolerated.
func (s *sweepStats) observeHeaders(h http.Header) {
	if h == nil {
		return
	}
	rem, remErr := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Remaining")))
	lim, limErr := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Limit")))
	s.mu.Lock()
	defer s.mu.Unlock()
	if remErr == nil && rem >= 0 && (s.minRemaining < 0 || rem < s.minRemaining) {
		s.minRemaining = rem
	}
	if limErr == nil && lim > 0 && s.limit < 0 {
		s.limit = lim
	}
}

func (s *sweepStats) addNotFoundCached() {
	s.mu.Lock()
	s.notFoundCached++
	s.mu.Unlock()
}

func (s *sweepStats) addCompare() {
	s.mu.Lock()
	s.compares++
	s.mu.Unlock()
}

func (s *sweepStats) snapshot() (fresh, notModified, notFound, notFoundCached, compares, minRemaining, limit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fresh, s.notModified, s.notFound, s.notFoundCached, s.compares, s.minRemaining, s.limit
}

// boardSweepStatsKey carries the per-sweep stats collector through the
// context so both the fetcher call sites and GitHubBoardFetcher's HTTP layer
// can report into it without changing the BoardFetcher interface.
type boardSweepStatsKey struct{}

func withBoardSweepStats(ctx context.Context, s *sweepStats) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, boardSweepStatsKey{}, s)
}

func boardSweepStatsFrom(ctx context.Context) *sweepStats {
	s, _ := ctx.Value(boardSweepStatsKey{}).(*sweepStats)
	return s
}

// statsBoardFetcher wraps a BoardFetcher and records per-call outcomes into
// the per-sweep stats collector carried on the context (see
// withBoardSweepStats), keeping the BoardFetcher interface unchanged. The
// HTTP-level fetcher (GitHubBoardFetcher) additionally reports rate-limit
// headers and extra pagination pages through the same collector.
type statsBoardFetcher struct{ inner BoardFetcher }

func recordCallResult(ctx context.Context, err error, notModified bool) {
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.recordCall(err, notModified)
	}
}

func (f *statsBoardFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchPull(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	v, e, nm, err := f.inner.FetchPullFiles(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error) {
	v, e, nm, err := f.inner.FetchReviews(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*IssueInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchIssue(ctx, repo, issue, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]IssueInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchOpenIssues(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]CheckRunInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchCheckRuns(ctx, repo, sha, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]ActionsRunInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchActionsRuns(ctx, repo, sha, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*AutomergePolicy, string, bool, error) {
	v, e, nm, err := f.inner.FetchAutomergePolicy(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]BoardRelease, string, bool, error) {
	v, e, nm, err := f.inner.FetchTags(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	v, err := f.inner.FetchCompare(ctx, repo, base, head)
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.addCompare()
	}
	return v, err
}

// boardRateLimitLogSlack suppresses re-logging when the deadline only moves
// by a trivial amount — e.g. a relative Retry-After deadline recomputed a
// moment later by a concurrent request in the same sweep. A genuine rate
// limit extension moves the reset by far more than this.
const boardRateLimitLogSlack = 30 * time.Second

// logFetchError logs one per-call board fetch error line, except for GitHub
// rate-limit responses: those extend the sweep-skip deadline instead of
// logging per call. The deadline is logged edge-triggered (when first set,
// and when extended by more than boardRateLimitLogSlack), matching the
// maybeLogSweepStats style — never on each skipped tick.
func (w *TaskWatcher) logFetchError(ctx context.Context, format string, args ...any) {
	if len(args) > 0 {
		var rl *errGitHubRateLimited
		if err, ok := args[len(args)-1].(error); ok && errors.As(err, &rl) {
			w.mu.Lock()
			extended := w.rateLimitedUntil.IsZero() || rl.Reset.After(w.rateLimitedUntil.Add(boardRateLimitLogSlack))
			// moved: this event actually advanced the in-memory deadline. The
			// concurrent 429s of one sweep (pre-pool loop + card workers) share
			// the deadline, so only the first event (and any later extension)
			// persists; repeats are no-ops the monotonic store would swallow.
			moved := w.rateLimitedUntil.IsZero() || rl.Reset.After(w.rateLimitedUntil)
			if rl.Reset.After(w.rateLimitedUntil) {
				w.rateLimitedUntil = rl.Reset
			}
			deadline := w.rateLimitedUntil
			store := w.boardCache
			// Persist the extended deadline onto every repo row we know of, so
			// a warm-hydrated hub can skip sweeps across a restart. One batched
			// statement for the whole repo set — never a per-repo upsert: the
			// routine payload upsert contributes nothing to the deadline (its
			// conflict branch deliberately omits rate_limited_until, insert-only)
			// and its stale in-memory payload/ETag values could last-write-win
			// over a peer's fresher store writes mid-storm.
			seen := map[string]bool{}
			repoKeysLocked(w.tagsData, seen)
			repoKeysLocked(w.openIssuesData, seen)
			repoKeysLocked(w.policyData, seen)
			repos := make([]string, 0, len(seen))
			for r := range seen {
				repos = append(repos, r)
			}
			// Persist only when this event advanced the deadline, or a repo not
			// yet covered by the last persisted batch has appeared (a concurrent
			// fetch may have discovered new repos after the first 429 of the
			// sweep). The concurrent 429s of one storm otherwise share a single
			// batched statement instead of each re-running the persistence loop.
			persist := moved
			if !persist {
				for r := range seen {
					if !w.rateLimitDeadlineRepos[r] {
						persist = true
						break
					}
				}
			}
			if persist {
				w.rateLimitDeadlineRepos = seen
			}
			w.mu.Unlock()
			if persist && len(repos) > 0 && deadline.After(time.Now()) && store != nil {
				// Raise the deadline monotonically (GREATEST) instead of relying
				// on the write-through upsert: routine upserts from non-rate-limited
				// replicas must never clear a peer's active deadline, and this
				// replica's own upserts carry a zero value once the in-memory
				// backoff lapses.
				if err := store.ExtendRepoRateLimits(ctx, repos, deadline); err != nil {
					log.Printf("board poll: persist rate-limit deadline for %d repos: %v", len(repos), err)
					// Transient store failure: un-mark the failing repos so a
					// later 429 event in the same storm (moved=false, same
					// deadline) retries the batched persistence instead of the
					// optimistic marks silencing it for the rest of the storm.
					w.mu.Lock()
					for _, r := range repos {
						delete(w.rateLimitDeadlineRepos, r)
					}
					w.mu.Unlock()
				}
			}
			if extended {
				log.Printf("board poll: GitHub rate limited, skipping sweeps until %s", rl.Reset.Format(time.RFC3339))
			}
			return
		}
	}
	log.Printf(format, args...)
}

// retryRateLimitDeadlinePersist retries the batched deadline persistence for
// repos dropped from rateLimitDeadlineRepos after a transient
// ExtendRepoRateLimits failure. Called from the rate-limit skip path of
// PollOnce: if the storm emits no further 429 before the deadline lapses, the
// skipped ticks themselves re-drive the write-through so the deadline still
// lands in the store for restart hydration, instead of retrying only on a
// later 429 event. No-op when no store is configured or every known repo is
// already marked persisted; on a further failure the repos stay un-marked so
// the next skipped tick retries again.
func (w *TaskWatcher) retryRateLimitDeadlinePersist(ctx context.Context) {
	store := w.boardCache
	if store == nil {
		return
	}
	w.mu.Lock()
	deadline := w.rateLimitedUntil
	if !deadline.After(time.Now()) {
		w.mu.Unlock()
		return
	}
	seen := map[string]bool{}
	repoKeysLocked(w.tagsData, seen)
	repoKeysLocked(w.openIssuesData, seen)
	repoKeysLocked(w.policyData, seen)
	repos := make([]string, 0, len(seen))
	pending := false
	for r := range seen {
		repos = append(repos, r)
		if !w.rateLimitDeadlineRepos[r] {
			pending = true
		}
	}
	if !pending || len(repos) == 0 {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()
	if err := store.ExtendRepoRateLimits(ctx, repos, deadline); err != nil {
		log.Printf("board poll: retry persist rate-limit deadline for %d repos: %v", len(repos), err)
		return
	}
	w.mu.Lock()
	if w.rateLimitDeadlineRepos == nil {
		// The deadline may have been hydrated from a store record without any
		// 429 event having assigned the set yet.
		w.rateLimitDeadlineRepos = map[string]bool{}
	}
	for _, r := range repos {
		w.rateLimitDeadlineRepos[r] = true
	}
	w.mu.Unlock()
}

// repoKeysLocked adds every repo key of m to out. Caller must hold w.mu.
func repoKeysLocked[V any](m map[string]V, out map[string]bool) {
	for r := range m {
		out[r] = true
	}
}

// maybeLogSweepStats logs one compact per-sweep GitHub API stats line. It is
// emitted when the sweep ran non-trivially (fresh fetches, compare calls,
// real 404s, or board data changed), or when rate-limit headroom crossed
// below the low threshold — edge-triggered and re-armed once remaining
// recovers above it, so a sustained-low state does not log every interval.
func (w *TaskWatcher) maybeLogSweepStats(s *sweepStats, changed bool, dur time.Duration) {
	if s == nil {
		return
	}
	fresh, notMod, nf, nfCached, cmp, minRem, lim := s.snapshot()
	trivial := fresh > 0 || cmp > 0 || nf > 0 || changed
	w.mu.Lock()
	edge := false
	if minRem >= 0 {
		threshold := boardSweepLogRateLowFallback
		if lim > 0 {
			threshold = lim / boardSweepLogRateLowFraction
		}
		if minRem <= threshold {
			if !w.sweepRateLowLogged {
				w.sweepRateLowLogged = true
				edge = true
			}
		} else {
			w.sweepRateLowLogged = false
		}
	}
	w.mu.Unlock()
	if !trivial && !edge {
		return
	}
	rt := "-"
	if minRem >= 0 {
		rt = strconv.Itoa(minRem)
		if lim > 0 {
			rt = fmt.Sprintf("%d/%d", minRem, lim)
		}
	}
	log.Printf("board sweep: f=%d 304=%d nf=%d cmp=%d rt=%s dur=%s",
		fresh, notMod, nf+nfCached, cmp, rt, dur.Round(10*time.Millisecond))
}

// postPollTerminalCheck runs the terminal-acceptance check for one card after
// pollCard, updating the terminal/emptyRunsStreak bookkeeping under w.mu.
func (w *TaskWatcher) postPollTerminalCheck(c *taskCard) {
	w.mu.Lock()
	pr := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	mergeSHA := ""
	if pr != nil && pr.Merged {
		mergeSHA = pr.MergeCommitSHA
	}
	var mainBuild *ActionsRunInfo
	runsKnown := false
	runsKey := ""
	if pr != nil && mergeSHA != "" {
		runsKey = fmt.Sprintf("%s#%s", c.repo, mergeSHA)
		runsKnown = w.runsFetched[runsKey]
		mainBuild = aggregatePushRuns(w.runsData[runsKey])
	}
	if cardTerminal(pr, mainBuild, runsKnown) {
		if mainBuild == nil && runsKey != "" {
			// Vacuous-terminal path: accept it only after the same empty
			// set has been seen for emptyRunsTerminalSweeps consecutive
			// sweeps, so late-registered runs are not missed.
			w.emptyRunsStreak[runsKey]++
			if w.emptyRunsStreak[runsKey] < emptyRunsTerminalSweeps {
				w.mu.Unlock()
				return
			}
		}
		w.terminal[terminalKeyFor(c, pr)] = true
	} else if runsKey != "" {
		delete(w.emptyRunsStreak, runsKey)
	}
	w.mu.Unlock()
}

// pollCard refreshes all read-only data for a card. changed reports whether
// any fresh data was seen. The sweep dedup maps dedupe fetches across cards
// within one sweep.
func (w *TaskWatcher) pollCard(ctx context.Context, c *taskCard, sweep *sweepState) bool {
	changed := false
	repo := c.repo

	// The automerge policy for this repo was already fetched in the
	// pre-pool per-repo loop of PollOnce.
	var pr *PullInfo
	if c.prNumber > 0 {
		if w.fetchPR(ctx, repo, c.prNumber) {
			changed = true
		}
		w.mu.Lock()
		pr = w.prData[fmt.Sprintf("%s#%d", repo, c.prNumber)]
		policy := w.policyData[repo]
		w.mu.Unlock()
		if policy != nil {
			if w.fetchPullFiles(ctx, repo, c.prNumber) {
				changed = true
			}
		}
		if pr != nil && !pr.Merged && pr.State == "open" {
			// Review state only matters while the PR is still open; merged and
			// closed cards show "PR merged"/"PR closed" instead.
			if w.fetchPRReviews(ctx, repo, c.prNumber) {
				changed = true
			}
		}
		if pr != nil {
			if pr.Merged && pr.MergeCommitSHA != "" {
				runsKey := repo + "#" + pr.MergeCommitSHA
				if sweep.claimRuns(runsKey) {
					if w.fetchActionsRuns(ctx, repo, pr.MergeCommitSHA) {
						changed = true
						w.upsertPRCache(ctx, repo, c.prNumber)
					}
				}
			}
			// Checks always track the PR head-commit CI (Option A) — the
			// automerge prerequisite — for open and merged PRs alike.
			if pr.HeadSHA != "" {
				if w.fetchCheckRuns(ctx, repo, pr.HeadSHA) {
					changed = true
					w.upsertPRCache(ctx, repo, c.prNumber)
				}
			}
		}
		// Release resolution is NOT done here: it is driven per repo by
		// resolveReleases (after the worker pool) so that merged cards
		// outside the poll-eligibility window — e.g. after a hub restart —
		// still resolve their release chip.
	}
	if c.issueNumber > 0 {
		if w.fetchIssue(ctx, repo, c.issueNumber) {
			changed = true
		}
	} else if pr != nil {
		// PR-only card: the stitched issue is only discovered once the PR
		// is known, so fetch it immediately on this same sweep rather than
		// waiting for the next tick.
		if n := stitchIssueNumber(pr); n > 0 {
			if w.fetchIssue(ctx, repo, n) {
				changed = true
			}
		}
	}
	return changed
}

func (w *TaskWatcher) fetchPolicy(ctx context.Context, repo string) bool {
	w.mu.Lock()
	etag := w.etags["policy:"+repo]
	w.mu.Unlock()
	policy, newETag, notModified, err := w.fetcher.FetchAutomergePolicy(ctx, repo, etag)
	if err != nil {
		if err == ErrAutomergePolicyAbsent {
			w.mu.Lock()
			hadEtag := w.etags["policy:"+repo] != ""
			delete(w.etags, "policy:"+repo)
			delete(w.policyData, repo)
			w.mu.Unlock()
			if hadEtag {
				// A previously cached policy went absent: clear the row.
				w.upsertRepoCache(ctx, repo)
			}
			return false
		}
		w.logFetchError(ctx, "board poll %s policy: %v", repo, err)
		return false
	}
	if notModified || policy == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getPolicy(repo), policy)
	w.mu.Lock()
	if newETag != "" {
		w.etags["policy:"+repo] = newETag
	}
	w.policyData[repo] = policy
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	return changed
}

func (w *TaskWatcher) getPolicy(repo string) *AutomergePolicy {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.policyData[repo]
}

func (w *TaskWatcher) fetchPR(ctx context.Context, repo string, pr int) bool {
	key := "pr:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	info, newETag, notModified, err := w.fetcher.FetchPull(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d pull: %v", repo, pr, err)
		return false
	}
	if notModified || info == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getPull(repo, pr), info)
	w.mu.Lock()
	w.prData[fmt.Sprintf("%s#%d", repo, pr)] = info
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	return changed
}

func (w *TaskWatcher) getPull(repo string, pr int) *PullInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.prData[fmt.Sprintf("%s#%d", repo, pr)]
}

func (w *TaskWatcher) fetchPullFiles(ctx context.Context, repo string, pr int) bool {
	key := "files:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	paths, newETag, notModified, err := w.fetcher.FetchPullFiles(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d files: %v", repo, pr, err)
		return false
	}
	if notModified || paths == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getFiles(repo, pr), paths)
	w.mu.Lock()
	w.filesData[fmt.Sprintf("%s#%d", repo, pr)] = paths
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	return changed
}

func (w *TaskWatcher) getFiles(repo string, pr int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.filesData[fmt.Sprintf("%s#%d", repo, pr)]
}

func (w *TaskWatcher) fetchPRReviews(ctx context.Context, repo string, pr int) bool {
	key := "pr-reviews:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	reviews, newETag, notModified, err := w.fetcher.FetchReviews(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d reviews: %v", repo, pr, err)
		return false
	}
	if notModified || reviews == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getPRReviews(repo, pr), reviews)
	w.mu.Lock()
	w.reviewsData[fmt.Sprintf("%s#%d", repo, pr)] = reviews
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	return changed
}

func (w *TaskWatcher) getPRReviews(repo string, pr int) []PullReview {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reviewsData[fmt.Sprintf("%s#%d", repo, pr)]
}

// deriveReviewState maps the PR's review list to a single board state: the
// latest review by ID wins, skipping PENDING (not yet submitted) and DISMISSED
// (no longer counts). No qualifying review maps to "unreviewed".
func deriveReviewState(reviews []PullReview) string {
	var latest *PullReview
	for i := range reviews {
		r := &reviews[i]
		if r.State == "PENDING" || r.State == "DISMISSED" {
			continue
		}
		if latest == nil || r.ID > latest.ID {
			latest = r
		}
	}
	if latest == nil {
		return "unreviewed"
	}
	switch latest.State {
	case "APPROVED":
		return "approved"
	case "CHANGES_REQUESTED":
		return "changes_requested"
	case "COMMENTED":
		return "commented"
	default:
		return "unreviewed"
	}
}

func (w *TaskWatcher) fetchIssue(ctx context.Context, repo string, issue int) bool {
	key := "issue:" + repo + "#" + strconv.Itoa(issue)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	info, newETag, notModified, err := w.fetcher.FetchIssue(ctx, repo, issue, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#issue-%d: %v", repo, issue, err)
		return false
	}
	if notModified || info == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getIssue(repo, issue), info)
	w.mu.Lock()
	w.issueData[fmt.Sprintf("%s#%d", repo, issue)] = info
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertIssueCache(ctx, repo, issue)
	}
	return changed
}

func (w *TaskWatcher) getIssue(repo string, issue int) *IssueInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.issueData[fmt.Sprintf("%s#%d", repo, issue)]
}

func (w *TaskWatcher) fetchCheckRuns(ctx context.Context, repo string, sha string) bool {
	key := "checks:" + repo + "#" + sha
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	runs, newETag, notModified, err := w.fetcher.FetchCheckRuns(ctx, repo, sha, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#sha-%s: %v", repo, sha, err)
		return false
	}
	if notModified || runs == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getChecks(repo, sha), runs)
	w.mu.Lock()
	w.checksData[fmt.Sprintf("%s#%s", repo, sha)] = runs
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	return changed
}

func (w *TaskWatcher) getChecks(repo string, sha string) []CheckRunInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.checksData[fmt.Sprintf("%s#%s", repo, sha)]
}

func (w *TaskWatcher) fetchActionsRuns(ctx context.Context, repo string, sha string) bool {
	key := "runs:" + repo + "#" + sha
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	runs, newETag, notModified, err := w.fetcher.FetchActionsRuns(ctx, repo, sha, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#runs-%s: %v", repo, sha, err)
		return false
	}
	key2 := fmt.Sprintf("%s#%s", repo, sha)
	if notModified {
		// Stored data is unchanged and remains definitive. A 304 answering
		// the etag we sent proves the stored — possibly empty — run set is
		// unchanged and definitive, so mark the set fetched even if the
		// payload was not (re)materialized on this replica (warm hydration
		// restores the etag; an empty hydrated set may not be in runsData).
		w.mu.Lock()
		if _, seen := w.runsData[key2]; seen || etag != "" {
			w.runsFetched[key2] = true
		}
		w.mu.Unlock()
		return false
	}
	if runs == nil {
		// No runs visible (never fetched / not yet present): not a definitive
		// answer, so don't mark the set as fetched.
		return false
	}
	w.mu.Lock()
	changed := !jsonDeepEqual(w.runsData[key2], runs)
	w.runsData[key2] = runs
	w.runsFetched[key2] = true
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	return changed
}

func (w *TaskWatcher) getRuns(repo string, sha string) []ActionsRunInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.runsData[fmt.Sprintf("%s#%s", repo, sha)]
}

// fetchOpenIssues refreshes the per-repo open-issue cache. changed reports
// whether the cached slice changed (or was first populated).
func (w *TaskWatcher) fetchOpenIssues(ctx context.Context, repo string) bool {
	key := "open_issues:" + repo
	if w.notFoundTTL > 0 {
		w.mu.Lock()
		exp, cached := w.notFoundCache[repo]
		w.mu.Unlock()
		if cached && time.Now().Before(exp) {
			// Short-circuit hit: counts toward the sweep stats nf counter
			// (no network cost, so not a real 404).
			if s := boardSweepStatsFrom(ctx); s != nil {
				s.addNotFoundCached()
			}
			return false
		}
	}
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	issues, newETag, notModified, err := w.fetcher.FetchOpenIssues(ctx, repo, etag)
	if err != nil {
		if errors.Is(err, errHTTPNotFound) && w.notFoundTTL > 0 {
			w.mu.Lock()
			w.notFoundCache[repo] = time.Now().Add(w.notFoundTTL)
			w.pruneNotFoundCacheLocked(time.Now())
			w.mu.Unlock()
			w.upsertRepoCache(ctx, repo)
			log.Printf("board poll %s open issues: repo 404; negative-cached for %s", repo, w.notFoundTTL)
			return false
		}
		w.mu.Lock()
		delete(w.notFoundCache, repo)
		w.mu.Unlock()
		w.logFetchError(ctx, "board poll %s open issues: %v", repo, err)
		return false
	}
	w.mu.Lock()
	delete(w.notFoundCache, repo)
	w.pruneNotFoundCacheLocked(time.Now())
	w.mu.Unlock()
	if notModified {
		return false
	}
	if issues == nil {
		issues = []IssueInfo{}
	}
	w.mu.Lock()
	changed := !jsonDeepEqual(w.openIssuesData[repo], issues)
	w.openIssuesData[repo] = issues
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	return changed
}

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
// invalidateReleaseCacheForRepoLocked: a push that adds only strictly newer
// tags preserves already-resolved chips, anything else (including out-of-
// order tag additions) re-resolves cards against the new tags on the next
// sweep.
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
	if changed {
		invalidated = w.invalidateReleaseCacheForRepoLocked(repo, prev, tags)
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	// Write the invalidated release state through to the store: the clear
	// above only mutates the in-memory maps, so a persisted row still
	// carrying the old ReleaseTag/ReleaseResolved would be resurrected by
	// warm hydration on the next startup — re-applying a stale chip and
	// releaseDone forever, skipping re-resolution against the new tag set.
	// Re-persisting each affected PR row here records the cleared
	// (unresolved) state; later resolutions in this sweep write fresh
	// results on top.
	for _, pr := range invalidated {
		w.upsertPRCache(ctx, repo, pr)
	}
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

// ensureReleaseProbeBudget raises the per-repo release-probe budget for the
// current tag set to at least need FetchCompare calls, capped at
// releaseProbeBudgetCeiling. It never lowers an existing budget.
func (w *TaskWatcher) ensureReleaseProbeBudget(repo string, need int) {
	if need <= 0 {
		return
	}
	if need > releaseProbeBudgetCeiling {
		need = releaseProbeBudgetCeiling
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if cur, ok := w.releaseProbeBudget[repo]; !ok || need > cur {
		w.releaseProbeBudget[repo] = need
	}
}

// tagsAreNewerPrefixAdditionsLocked reports whether next is prev with only
// strictly newer tags added: every tag in prev is still present in next, AND
// every tag of next that prev does not know sits in a strict prefix of next
// (in the newest-first order) — no added tag lands mid-list or at the tail.
// An out-of-order push (e.g. tagging an old commit with a lower version,
// which sorts into the middle/tail) fails this check and falls through to
// full invalidation, because such a tag can supersede a cached chip. An
// empty prev (the first fetch for the repo) is never an addition: there is
// nothing cached yet, and it keeps invalidation semantics simple.
func tagsAreNewerPrefixAdditionsLocked(prev, next []BoardRelease) bool {
	if len(prev) == 0 {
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
	for _, t := range prev {
		if !inNext[t.Tag] {
			return false
		}
	}
	// In the newest-first order the added (newer) tags must all precede every
	// known tag: an added tag appearing after a known one was pushed out of
	// order and can supersede a cached chip.
	seenKnown := false
	for _, t := range next {
		if inPrev[t.Tag] {
			seenKnown = true
			continue
		}
		if seenKnown {
			return false
		}
	}
	return true
}

// invalidateReleaseCacheForRepoLocked drops release resolutions for repo when
// its tag set changes. When next adds only strictly newer tags to prev
// (tagsAreNewerPrefixAdditionsLocked), already-resolved PRs keep their chips
// — their tag still exists and still contains the merge commit, and no added
// tag can be older than it — and only unreleased entries (releaseDone set,
// no releaseData) are dropped so a new tag can pick them up. If any
// previously known tag was removed, tags were added out of order, or this is
// the first fetch, both releaseData and releaseDone are dropped for the
// repo. The probe budget is always re-sized for the new tag count. Returns
// the (sorted, deduped) PR numbers whose resolutions were invalidated so the
// caller can write the cleared state through to the board cache store —
// otherwise stale ReleaseTag/ReleaseResolved rows survive in the store and
// warm hydration would resurrect them on the next startup. Caller must hold
// w.mu.
func (w *TaskWatcher) invalidateReleaseCacheForRepoLocked(repo string, prev, next []BoardRelease) []int {
	prefix := repo + "#"
	affected := map[int]bool{}
	collect := func(k string) {
		if n, err := strconv.Atoi(k[len(prefix):]); err == nil {
			affected[n] = true
		}
	}
	if tagsAreNewerPrefixAdditionsLocked(prev, next) {
		for k := range w.releaseDone {
			if strings.HasPrefix(k, prefix) && w.releaseData[k] == nil {
				delete(w.releaseDone, k)
				collect(k)
			}
		}
		delete(w.releaseProbeBudget, repo)
		return sortedAffectedPRs(affected)
	}
	for k := range w.releaseData {
		if strings.HasPrefix(k, prefix) {
			delete(w.releaseData, k)
			collect(k)
		}
	}
	for k := range w.releaseDone {
		if strings.HasPrefix(k, prefix) {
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
	// probe reports whether a compare may be issued and, when it succeeds,
	// the behind_by count for tags[i].
	probe := func(i int) (int, bool) {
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

// pruneUnreferencedLocked evicts cache entries no longer referenced by any
// card in this sweep's board (cards includes synthesized zero-session
// backlog cards): per-item etags, files/reviews/checks/runs data, the
// companion run flags, and the prData/issueData/releaseData/releaseDone
// caches themselves. Cards don't carry SHAs, so head/merge SHAs are
// resolved through prData before it is pruned. Caller must hold w.mu.
//
// Terminal (merged) cards stop being polled but remain in cards, so their
// pr/checks/runs entries stay live and merged-card chips keep rendering.
// All evicted maps are pure re-fetchable cache data, so eviction is
// correctness-safe: the worst observable effect is a fresh fetch instead of
// a 304, and a re-referenced SHA/PR repopulates on the next poll of an
// eligible card. Per-repo etags (policy:, open_issues:, tags:) have no
// per-item referent and are left untouched.
func (w *TaskWatcher) pruneUnreferencedLocked(cards []*taskCard) {
	livePRs := make(map[string]bool, len(cards))
	liveIssues := make(map[string]bool)
	liveHeadSHAs := make(map[string]bool)
	liveMergeSHAs := make(map[string]bool)
	for _, c := range cards {
		if c == nil {
			continue
		}
		if c.prNumber > 0 {
			prKey := fmt.Sprintf("%s#%d", c.repo, c.prNumber)
			livePRs[prKey] = true
			if pr := w.prData[prKey]; pr != nil {
				if pr.HeadSHA != "" {
					liveHeadSHAs[fmt.Sprintf("%s#%s", c.repo, pr.HeadSHA)] = true
				}
				if pr.Merged && pr.MergeCommitSHA != "" {
					liveMergeSHAs[fmt.Sprintf("%s#%s", c.repo, pr.MergeCommitSHA)] = true
				}
			}
		}
		if c.issueNumber > 0 {
			liveIssues[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)] = true
		}
	}
	for key := range w.filesData {
		if !livePRs[key] {
			delete(w.filesData, key)
		}
	}
	for key := range w.reviewsData {
		if !livePRs[key] {
			delete(w.reviewsData, key)
		}
	}
	for key := range w.checksData {
		if !liveHeadSHAs[key] {
			delete(w.checksData, key)
		}
	}
	for key := range w.runsData {
		if !liveMergeSHAs[key] {
			delete(w.runsData, key)
		}
	}
	// Companion run flags go in the same sweep: a later re-referenced merge
	// SHA must not inherit a stale "definitively fetched" flag whose data no
	// longer exists (postPollTerminalCheck reads runsFetched alongside
	// runsData).
	for key := range w.runsFetched {
		if !liveMergeSHAs[key] {
			delete(w.runsFetched, key)
		}
	}
	for key := range w.emptyRunsStreak {
		if !liveMergeSHAs[key] {
			delete(w.emptyRunsStreak, key)
		}
	}
	// The per-PR/per-issue caches themselves: prData/issueData feed
	// applyCache/resolveReleases for on-board cards only, and the release
	// maps are keyed by the same repo#PR keys, so entries whose card
	// vanished are stale weight. prData is pruned here only after
	// liveHeadSHAs/liveMergeSHAs were derived from it in the loop above.
	for key := range w.prData {
		if !livePRs[key] {
			delete(w.prData, key)
		}
	}
	for key := range w.issueData {
		if !liveIssues[key] {
			delete(w.issueData, key)
		}
	}
	for key := range w.releaseData {
		if !livePRs[key] {
			delete(w.releaseData, key)
		}
	}
	for key := range w.releaseDone {
		if !livePRs[key] {
			delete(w.releaseDone, key)
		}
	}
	for key := range w.etags {
		i := strings.IndexByte(key, ':')
		if i < 0 {
			continue
		}
		prefix, ref := key[:i+1], key[i+1:]
		var live bool
		switch prefix {
		case "pr:", "files:", "pr-reviews:":
			live = livePRs[ref]
		case "checks:":
			live = liveHeadSHAs[ref]
		case "runs:":
			live = liveMergeSHAs[ref]
		case "issue:":
			live = liveIssues[ref]
		default:
			// Per-repo prefixes (policy:, open_issues:, tags:) are
			// not per-item caches; leave them untouched.
			continue
		}
		if !live {
			delete(w.etags, key)
		}
	}
}

// pruneNotFoundCacheLocked drops expired negative-cache entries. Caller must
// hold w.mu.
func (w *TaskWatcher) pruneNotFoundCacheLocked(now time.Time) {
	for repo, exp := range w.notFoundCache {
		if !now.Before(exp) {
			delete(w.notFoundCache, repo)
		}
	}
}

func jsonDeepEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	aj, err := json.Marshal(a)
	if err != nil {
		return false
	}
	bj, err := json.Marshal(b)
	if err != nil {
		return false
	}
	return string(aj) == string(bj)
}

// ---------- Rendering ----------

// boardViewFromCards renders the watcher-built cards into the JSON board response.
func boardViewFromCards(cards []*taskCard) []BoardCard {
	out := make([]BoardCard, 0, len(cards))
	for _, c := range cards {
		// Stats cover only live sessions so the default board view doesn't
		// inflate token/tool-call rollups with archived sessions.
		live := make([]sessions.Metadata, 0, len(c.sessions))
		for _, m := range c.sessions {
			if !m.Archived {
				live = append(live, m)
			}
		}
		stats := buildStats(live)
		card := BoardCard{
			Repo:        c.repo,
			IssueNumber: c.issueNumber,
			PRNumber:    c.prNumber,
			Sessions:    c.sessions,
			Checks:      make([]BoardCheck, 0, len(c.checks)),
			Stats:       stats,
		}
		if c.pr != nil {
			card.PR = &BoardPR{
				Number:         c.pr.Number,
				Title:          c.pr.Title,
				State:          c.pr.State,
				Merged:         c.pr.Merged,
				MergedAt:       c.pr.MergedAt,
				MergeCommitSHA: c.pr.MergeCommitSHA,
				Base:           c.pr.Base,
				Head:           c.pr.Head,
				Body:           c.pr.Body,
				ChangedFiles:   c.pr.ChangedFiles,
				Additions:      c.pr.Additions,
				Deletions:      c.pr.Deletions,
				HTMLURL:        c.pr.HTMLURL,
				Labels:         c.pr.Labels,
			}
			if !c.pr.Merged && c.pr.State == "open" {
				card.PR.ReviewState = deriveReviewState(c.prReviews)
			}
		}
		if c.issue != nil {
			card.Issue = &BoardIssue{
				Number:    c.issue.Number,
				Title:     c.issue.Title,
				State:     c.issue.State,
				ClosedAt:  c.issue.ClosedAt,
				UpdatedAt: c.issue.UpdatedAt,
				Labels:    c.issue.Labels,
				HTMLURL:   c.issue.HTMLURL,
			}
		}
		for _, ch := range c.checks {
			card.Checks = append(card.Checks, BoardCheck{Id: ch.Id, Name: ch.Name, Status: ch.Status, Conclusion: ch.Conclusion})
		}
		if c.mainBuild != nil {
			card.MainBuild = &BoardRun{Status: c.mainBuild.Status, Conclusion: c.mainBuild.Conclusion, HTMLURL: c.mainBuild.HTMLURL}
		}
		if c.policy != nil && c.pr != nil {
			card.Policy = withinPolicy(c.policy, c.pr, c.prFiles)
		}
		if c.release != nil {
			card.Release = c.release
		}
		out = append(out, card)
	}
	sortBoardCards(out)
	return out
}

// sortBoardCards orders cards in a total order: live cards first (any active
// or needs-attention session), then newest updated_at descending, then
// repo ascending, then issue number ascending (issue-less last), then PR
// number ascending (PR-less last), then the sorted session IDs (archived
// sessions included) concatenated. Because the comparator never returns "equal"
// for distinct cards, sort.Slice's instability is moot. Cards with only paused
// sessions are not live: they sort below active cards.
func sortBoardCards(cards []BoardCard) {
	sort.Slice(cards, func(i, j int) bool {
		ki := cardLive(cards[i])
		kj := cardLive(cards[j])
		if ki != kj {
			return ki
		}
		if ti, tj := boardCardUpdatedAt(cards[i]), boardCardUpdatedAt(cards[j]); ti != tj {
			return ti > tj
		}
		if cards[i].Repo != cards[j].Repo {
			return cards[i].Repo < cards[j].Repo
		}
		if cards[i].IssueNumber != cards[j].IssueNumber {
			return numberBefore(cards[i].IssueNumber, cards[j].IssueNumber)
		}
		if cards[i].PRNumber != cards[j].PRNumber {
			return numberBefore(cards[i].PRNumber, cards[j].PRNumber)
		}
		return cardSessionIDsKey(cards[i]) < cardSessionIDsKey(cards[j])
	})
}

// numberBefore reports whether a non-zero number sorts before b. Zero means
// "absent" and sorts after every non-zero number.
func numberBefore(a, b int) bool {
	if a == 0 {
		return false
	}
	if b == 0 {
		return true
	}
	return a < b
}

// cardSessionIDsKey concatenates the card's session IDs in ascending order,
// as the final tiebreaker (standalone cards can share repo, timestamp, issue
// and PR numbers). Archived session IDs are included so standalone cards whose
// only sessions are archived still get a unique key — distinct standalone
// cards are anchored on unique session IDs. Issue/PR-keyed cards never reach
// this key with equal earlier tiebreakers, so including archived IDs cannot
// reorder them.
func cardSessionIDsKey(c BoardCard) string {
	ids := make([]string, 0, len(c.Sessions))
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if s := strings.TrimSpace(m.SessionID); s != "" {
			ids = append(ids, s)
		}
	}
	sort.Strings(ids)
	return strings.Join(ids, "\x00")
}

// cardLive reports whether a card has an actively running session (active or
// needs-attention). Cards with only paused sessions are not live. Archived
// sessions are ignored so an archived live session cannot mark the card live.
func cardLive(c BoardCard) bool {
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if m.Archived {
			continue
		}
		st := m.Status
		if st == sessions.StatusActive || st == sessions.StatusNeedsAttention {
			return true
		}
	}
	return false
}

// boardCardUpdatedAt returns the newest non-archived session timestamp for
// the card (updated_at, falling back to started_at). When the card has no
// non-archived session with either timestamp, it deliberately falls back to
// the GitHub issue's updated_at so session-less cards still sort by issue
// activity; this fallback flows through the same sortBoardCards tiebreakers.
func boardCardUpdatedAt(c BoardCard) string {
	best := ""
	for i := range c.Sessions {
		m := &c.Sessions[i]
		if m.Archived {
			continue
		}
		t := strings.TrimSpace(m.UpdatedAt)
		if t == "" {
			t = strings.TrimSpace(m.StartedAt)
		}
		if t > best {
			best = t
		}
	}
	if best == "" && c.Issue != nil {
		best = strings.TrimSpace(c.Issue.UpdatedAt)
	}
	return best
}
