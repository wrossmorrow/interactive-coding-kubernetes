package hub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ---------- BoardFetcher interface ----------

// BoardFetcher abstracts the read-only GitHub polling performed by the board.
// Methods return (value, newETag, notModified, err): a 304 maps to
// (nil, etag, true, nil), mirroring ReviewFetcher. A missing
// automerge-policy file is reported via ErrAutomergePolicyAbsent.
type BoardFetcher interface {
	FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error)
	// FetchPullFiles returns the compact per-file detail records for the PR
	// (per_page=100): filename, rename origin, additions/deletions, and —
	// when GitHub returned a patch — the pre-computed count of non-comment
	// changed lines. The raw patch text is never propagated.
	FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]PullFileDetail, string, bool, error)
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
	// FetchCompareCommits returns the commit SHAs in the base...head compare
	// range (commits reachable from head but not from base) plus whether
	// GitHub truncated the list (more commits between the refs than the API
	// returns, >250). A SHA present in the returned list is definitively in
	// the range; an ABSENT SHA proves nothing when truncated is true.
	// Errors are fail-open, mirroring FetchCompare.
	FetchCompareCommits(ctx context.Context, repo string, base string, head string) ([]string, bool, error)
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
		UpdatedAt      string `json:"updated_at"`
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
		User struct {
			Login string `json:"login"`
		} `json:"user"`
		Draft     bool  `json:"draft"`
		Mergeable *bool `json:"mergeable"`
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
		UpdatedAt:      raw.UpdatedAt,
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
		Author:         raw.User.Login,
		Draft:          raw.Draft,
		Mergeable:      raw.Mergeable,
	}, newETag, false, nil
}

func (g *GitHubBoardFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]PullFileDetail, string, bool, error) {
	u := fmt.Sprintf("%s/repos/%s/pulls/%d/files?per_page=100", g.baseURL(), repo, pr)
	var raw []struct {
		Filename         string `json:"filename"`
		PreviousFilename string `json:"previous_filename"`
		Additions        int    `json:"additions"`
		Deletions        int    `json:"deletions"`
		Patch            string `json:"patch"`
	}
	fetched, newETag, err := g.boardGet(ctx, u, etag, &raw)
	if err != nil {
		return nil, etag, false, err
	}
	if !fetched {
		return nil, etag, true, nil
	}
	out := make([]PullFileDetail, 0, len(raw))
	for _, f := range raw {
		if f.Filename == "" {
			continue
		}
		d := PullFileDetail{
			Filename:         f.Filename,
			PreviousFilename: f.PreviousFilename,
			Additions:        f.Additions,
			Deletions:        f.Deletions,
		}
		if f.Patch != "" {
			// Consume the patch here; only the derived count is persisted.
			d.HasPatch = true
			d.NonCommentLines = countNonCommentPatchLines(f.Filename, f.Patch)
		}
		out = append(out, d)
	}
	return out, newETag, false, nil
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
		Number      int    `json:"number"`
		Title       string `json:"title"`
		State       string `json:"state"`
		StateReason string `json:"state_reason"`
		ClosedAt    string `json:"closed_at"`
		UpdatedAt   string `json:"updated_at"`
		Labels      []struct {
			Name string `json:"name"`
		} `json:"labels"`
		HTMLURL string `json:"html_url"`
		Body    string `json:"body"`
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
		Number:      raw.Number,
		Title:       raw.Title,
		State:       raw.State,
		StateReason: raw.StateReason,
		ClosedAt:    raw.ClosedAt,
		UpdatedAt:   raw.UpdatedAt,
		Labels:      labels,
		HTMLURL:     raw.HTMLURL,
		DependsOn:   parseIssueDependencies(raw.Body),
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
		Body        string    `json:"body"`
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
			DependsOn: parseIssueDependencies(r.Body),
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
				ID         int64  `json:"id"`
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
				HTMLURL    string `json:"html_url"`
				CreatedAt  string `json:"created_at"`
				Path       string `json:"path"`
				Name       string `json:"name"`
				// RunAttempt is the 1-based re-run attempt; re-runs reuse the run
				// record (same id/html_url/created_at) while incrementing it.
				RunAttempt int `json:"run_attempt"`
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
			out = append(out, ActionsRunInfo{Status: r.Status, Conclusion: r.Conclusion, HTMLURL: r.HTMLURL, CreatedAt: r.CreatedAt, Path: r.Path, Name: r.Name, RunID: r.ID, Attempt: r.RunAttempt})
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
		// gar v0.15.0 line-counting keys, tolerated in a raw policy-shaped body.
		ExcludeTestsInChangedLines   *bool     `json:"excludeTestsInChangedLines"`
		TestPathPatterns             *[]string `json:"testPathPatterns"`
		IgnoreCommentsInChangedLines *bool     `json:"ignoreCommentsInChangedLines"`
		// gar v0.15.0 block labels + maintainer-approval fast path, tolerated
		// in a raw policy-shaped body.
		BlockLabels                   []string `json:"blockLabels"`
		AutomergeOnMaintainerApproval *bool    `json:"automergeOnMaintainerApproval"`
		// gar optInLabel + allowedBranchPrefixes, tolerated in a raw
		// policy-shaped body (issue #967: the label gate follows the repo
		// policy instead of the fixed default).
		OptInLabel            string   `json:"optInLabel"`
		AllowedBranchPrefixes []string `json:"allowedBranchPrefixes"`
		// gar requireAgentAudit (issue #976: advisory-only for the hub
		// verdict, decoded so the ignore is intentional), tolerated in a raw
		// policy-shaped body.
		RequireAgentAudit *bool `json:"requireAgentAudit"`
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
			MaxChangedFiles:               raw.MaxChangedFiles,
			MaxChangedLines:               raw.MaxChangedLines,
			BlockedPaths:                  raw.BlockedPaths,
			ExcludeTestsInChangedLines:    raw.ExcludeTestsInChangedLines,
			TestPathPatterns:              raw.TestPathPatterns,
			IgnoreCommentsInChangedLines:  raw.IgnoreCommentsInChangedLines,
			BlockLabels:                   raw.BlockLabels,
			AutomergeOnMaintainerApproval: raw.AutomergeOnMaintainerApproval,
			OptInLabel:                    raw.OptInLabel,
			AllowedBranchPrefixes:         raw.AllowedBranchPrefixes,
			RequireAgentAudit:             raw.RequireAgentAudit,
		}
	}
	if policy.MaxChangedFiles == nil && policy.MaxChangedLines == nil && len(policy.BlockedPaths) == 0 &&
		policy.ExcludeTestsInChangedLines == nil && policy.TestPathPatterns == nil && policy.IgnoreCommentsInChangedLines == nil &&
		len(policy.BlockLabels) == 0 && policy.AutomergeOnMaintainerApproval == nil &&
		strings.TrimSpace(policy.OptInLabel) == "" && policy.AllowedBranchPrefixes == nil &&
		policy.RequireAgentAudit == nil {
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

// FetchCompareCommits lists the commits in the base...head compare range via
// GET /repos/{repo}/compare/{base}...{head}. Mirrors FetchCompare (no
// conditional ETag, rate-limit mapped to errGitHubRateLimited). GitHub
// truncates the commit list once more than 250 commits sit between the
// refs; truncated reports total_commits exceeding the returned list size.
func (g *GitHubBoardFetcher) FetchCompareCommits(ctx context.Context, repo string, base string, head string) ([]string, bool, error) {
	// base is a tag/SHA (may contain slashes via branch names — GitHub
	// parses them as multi-segment path segments); do not escape head.
	u := fmt.Sprintf("%s/repos/%s/compare/%s...%s", g.baseURL(), repo, base, head)
	req, err := g.newRequest(ctx, u)
	if err != nil {
		return nil, false, err
	}
	resp, err := g.httpClient().Do(req)
	if err != nil {
		return nil, false, err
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
			return nil, false, fmt.Errorf("github compare %s: %w", u, &errGitHubRateLimited{Reset: deadline})
		}
		return nil, false, fmt.Errorf("github compare %s: HTTP %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var raw struct {
		TotalCommits int `json:"total_commits"`
		Commits      []struct {
			SHA string `json:"sha"`
		} `json:"commits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, false, err
	}
	shas := make([]string, 0, len(raw.Commits))
	for _, c := range raw.Commits {
		if c.SHA != "" {
			shas = append(shas, c.SHA)
		}
	}
	return shas, raw.TotalCommits > len(shas), nil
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

// ---------- gar v0.15.0 line-counting policy keys ----------

// defaultTestPathPatterns mirrors gar v0.15.0's built-in test-file globs.
// They apply only when the policy's testPathPatterns key is absent; an
// explicit (even empty) testPathPatterns replaces them wholesale.
var defaultTestPathPatterns = []string{
	"**/test_*.py",
	"**/*_test.py",
	"**/*_test.go",
	"**/*.test.*",
	"**/*.spec.*",
	"**/tests/**",
	"**/test/**",
	"**/__tests__/**",
}

func anyTestPatternMatch(patterns []string, path string) bool {
	for _, p := range patterns {
		if matchPathPattern(p, path) {
			return true
		}
	}
	return false
}

// pullFileIsTestFile mirrors gar v0.15.0's is_test_file: renames fail
// closed — a file with a previous_filename is test-exempt only when the
// previous path itself matches a test pattern (a rename out of a test path
// is counted, and so is a rename into a non-test path).
func pullFileIsTestFile(f PullFileDetail, patterns []string) bool {
	if f.Filename == "" {
		return false
	}
	if f.PreviousFilename != "" && !anyTestPatternMatch(patterns, f.PreviousFilename) {
		return false
	}
	return anyTestPatternMatch(patterns, f.Filename)
}

// commentPrefixRules mirrors gar v0.15.0's COMMENT_PREFIXES table: the
// unambiguous single-line comment prefixes by file extension. The close
// suffix is non-empty only for block-comment prefixes ("/*", "<!--"),
// which count only when closed on the same line.
var commentPrefixRules = []struct {
	prefix string
	exts   map[string]bool
	close  string
}{
	{"//", extKeySet(".go", ".js", ".mjs", ".cjs", ".ts", ".jsx", ".tsx", ".c", ".h",
		".cc", ".cpp", ".hpp", ".java", ".kt", ".rs", ".swift", ".scala"), ""},
	{"#", extKeySet(".py", ".sh", ".bash", ".zsh", ".rb", ".yaml", ".yml", ".toml",
		".r", ".pl", ".pm", ".dockerfile", ".tf"), ""},
	{"--", extKeySet(".sql", ".lua", ".hs", ".ada"), ""},
	{"/*", extKeySet(".c", ".h", ".cc", ".cpp", ".hpp", ".java", ".kt", ".rs", ".swift",
		".scala", ".css", ".scss", ".less", ".js", ".mjs", ".cjs", ".ts",
		".jsx", ".tsx", ".go"), "*/"},
	{"<!--", extKeySet(".html", ".htm", ".xml", ".svg", ".md", ".markdown"), "-->"},
}

func extKeySet(exts ...string) map[string]bool {
	m := make(map[string]bool, len(exts))
	for _, e := range exts {
		m[e] = true
	}
	return m
}

// patchFileExt mirrors os.path.splitext semantics (a leading dot in the
// basename is not an extension) and lowercases the result.
func patchFileExt(path string) string {
	base := path
	if i := strings.LastIndex(base, "/"); i >= 0 {
		base = base[i+1:]
	}
	if i := strings.LastIndex(base, "."); i > 0 {
		return strings.ToLower(base[i:])
	}
	return ""
}

// lineIsComment reports whether trimmed (a diff content line, already
// trimmed) is an unambiguous single-line comment for the file extension.
// Ambiguous lines are counted (fail closed), mirroring gar v0.15.0.
func lineIsComment(ext, trimmed string) bool {
	for _, r := range commentPrefixRules {
		if !r.exts[ext] || !strings.HasPrefix(trimmed, r.prefix) {
			continue
		}
		if r.close == "" {
			return true
		}
		// Single-line block comment: only "/* ... */" / "<!-- ... -->" forms
		// closed on the same line count; multiline state is never tracked
		// across diff hunks.
		return strings.HasSuffix(trimmed, r.close) && len(trimmed) > len(r.prefix)+len(r.close)
	}
	return false
}

// countNonCommentPatchLines mirrors gar v0.15.0's changed_lines_from_patch:
// count the +/- hunk lines of a unified diff, skipping blank lines and
// unambiguous comment lines. The patch is consumed here and never stored.
func countNonCommentPatchLines(filename, patch string) int {
	ext := patchFileExt(filename)
	count, inHunk := 0, false
	for _, line := range strings.Split(patch, "\n") {
		if !inHunk {
			if strings.HasPrefix(line, "@@") {
				inHunk = true
			} else {
				continue // pre-hunk diff metadata (file headers etc.)
			}
		}
		if !strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "-") {
			continue // context line or diff metadata (e.g. "\ No newline ...")
		}
		trimmed := strings.TrimSpace(line[1:])
		if trimmed == "" || lineIsComment(ext, trimmed) {
			continue
		}
		count++
	}
	return count
}
