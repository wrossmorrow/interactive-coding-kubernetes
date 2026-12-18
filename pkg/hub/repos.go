package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// defaultRepoListCacheTTL is the default server-side cache TTL for the
// GitHub App installation repo list (see Server.repoListCacheTTL).
const defaultRepoListCacheTTL = 5 * time.Minute

// reposResponse is the body returned by GET /api/repos. repos is always a
// non-nil (sorted, deduped) slice when the request succeeds.
type reposResponse struct {
	Configured bool     `json:"configured"`
	Repos      []string `json:"repos"`
	Error      string   `json:"error,omitempty"`
}

// handleRepos serves GET /api/repos: the full list of owner/name repos
// installed into the author GitHub App. Fail-open by design: any upstream
// failure (or a missing provider) is reported in the body with a 5xx
// status, never as a hub error, so the UI keeps working in free-text mode.
func (s *Server) handleRepos(w http.ResponseWriter, r *http.Request) {
	if s.githubAppTokenProvider == nil {
		writeJSON(w, http.StatusServiceUnavailable, reposResponse{
			Configured: false,
			Repos:      []string{},
			Error:      "github app not configured",
		})
		return
	}
	repos, err := s.cachedRepos(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, reposResponse{
			Configured: true,
			Repos:      []string{},
			Error:      err.Error(),
		})
		return
	}
	if s.enforceAuthz {
		user := ActorFromContext(r.Context())
		filtered := make([]string, 0, len(repos))
		for _, repo := range repos {
			if s.canReadRepo(r.Context(), user, repo) {
				filtered = append(filtered, repo)
			}
		}
		repos = filtered
	}
	writeJSON(w, http.StatusOK, reposResponse{
		Configured: true,
		Repos:      repos,
	})
}

// cachedRepos returns the cached repo list when fresh, minting and
// re-fetching from GitHub otherwise. Cache reads/writes are mutex-protected
// and cheap; the paginated fetch runs outside that mutex so a slow upstream
// only stalls its own caller. Single-flight via reposFetchMu: concurrent
// callers wait for the in-flight fetch and then re-check the cache. On fetch
// failure a stale cached list (when caching is enabled) is served rather
// than the error, so a slow or unhealthy GitHub does not turn every
// concurrent request into a 502. A non-positive TTL disables caching entirely.
func (s *Server) cachedRepos(ctx context.Context) ([]string, error) {
	if fresh := s.freshRepoCache(); fresh != nil {
		return fresh, nil
	}

	s.reposFetchMu.Lock()
	defer s.reposFetchMu.Unlock()

	// Re-check: another caller may have populated the cache while we waited.
	if fresh := s.freshRepoCache(); fresh != nil {
		return fresh, nil
	}

	s.reposMu.Lock()
	stale := s.repoListCache
	hasStale := s.repoListCacheTTL > 0 && stale != nil
	s.reposMu.Unlock()

	repos, err := s.fetchRepos(ctx)
	if err != nil {
		if hasStale {
			log.Printf("repos: serving stale cache after fetch failure: %v", err)
			out := make([]string, len(stale))
			copy(out, stale)
			return out, nil
		}
		return nil, err
	}
	if s.repoListCacheTTL > 0 {
		s.reposMu.Lock()
		s.repoListCache = repos
		s.repoListCacheAt = time.Now()
		s.reposMu.Unlock()
	}
	return repos, nil
}

// freshRepoCache returns a copy of the cached list when it is still within the
// TTL, or nil otherwise. The mutex is released before returning.
func (s *Server) freshRepoCache() []string {
	s.reposMu.Lock()
	defer s.reposMu.Unlock()
	if s.repoListCacheTTL > 0 && s.repoListCache != nil && time.Since(s.repoListCacheAt) < s.repoListCacheTTL {
		out := make([]string, len(s.repoListCache))
		copy(out, s.repoListCache)
		return out
	}
	return nil
}

// fetchRepos mints an installation token and follows Link: rel="next"
// pagination over GET /installation/repositories, returning the sorted,
// deduped full_name list.
func (s *Server) fetchRepos(ctx context.Context) ([]string, error) {
	token, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("github app token: %w", err)
	}

	base := s.githubAppBaseURL()
	client := &http.Client{Timeout: 15 * time.Second}

	var repos []string
	next := base + "/installation/repositories?per_page=100"
	for i := 0; next != ""; i++ {
		if i >= 20 {
			return nil, fmt.Errorf("list installation repositories: too many pages")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, next, nil)
		if err != nil {
			return nil, fmt.Errorf("list installation repositories: %w", err)
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("User-Agent", "k8s-agents-session-hub")

		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("list installation repositories: %w", err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			// Cap the reflected body (and its read) so a broken or hostile
			// upstream cannot echo megabytes into the browser-facing error.
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			_ = resp.Body.Close()
			msg := strings.TrimSpace(string(body))
			if len(msg) > 512 {
				msg = msg[:512]
			}
			return nil, fmt.Errorf("list installation repositories: HTTP %d: %s", resp.StatusCode, msg)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		_ = resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("list installation repositories: %w", err)
		}

		repos = append(repos, parseRepoListItems(body)...)
		next = nextLinkURL(resp.Header.Get("Link"), resp.Request.URL.String())
	}

	return dedupeSorted(repos), nil
}

// githubAppBaseURL derives the GitHub API base URL from the installation
// token provider. It is only reachable for *GitHubAppTokenProvider (the
// provider we construct); anything else falls back to the public API.
func (s *Server) githubAppBaseURL() string {
	if tp, ok := s.githubAppTokenProvider.(*GitHubAppTokenProvider); ok {
		return tp.baseURL
	}
	return "https://api.github.com"
}

// parseRepoListItems extracts full_name values from the GitHub installation
// repositories response. GitHub returns {"repositories": [...]}; a bare
// [...] array is also accepted for resilience.
func parseRepoListItems(body []byte) []string {
	var obj struct {
		Repositories []struct {
			FullName string `json:"full_name"`
		} `json:"repositories"`
	}
	if err := json.Unmarshal(body, &obj); err == nil && len(obj.Repositories) > 0 {
		out := make([]string, 0, len(obj.Repositories))
		for _, item := range obj.Repositories {
			if name := strings.TrimSpace(item.FullName); name != "" {
				out = append(out, name)
			}
		}
		return out
	}
	var arr []struct {
		FullName string `json:"full_name"`
	}
	if err := json.Unmarshal(body, &arr); err == nil {
		out := make([]string, 0, len(arr))
		for _, item := range arr {
			if name := strings.TrimSpace(item.FullName); name != "" {
				out = append(out, name)
			}
		}
		return out
	}
	return nil
}

// nextLinkURL extracts the rel="next" URL from a Link header, resolving
// relative references against currentURL. Returns "" when absent.
func nextLinkURL(linkHeader, currentURL string) string {
	linkHeader = strings.TrimSpace(linkHeader)
	if linkHeader == "" {
		return ""
	}
	for _, part := range strings.Split(linkHeader, ",") {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, `rel="next"`) {
			continue
		}
		i := strings.Index(part, "<")
		j := strings.Index(part, ">")
		if i < 0 || j < 0 || j <= i {
			continue
		}
		u := strings.TrimSpace(part[i+1 : j])
		if u == "" {
			continue
		}
		u2, err := url.Parse(u)
		if err != nil {
			return ""
		}
		if u2.IsAbs() {
			return u2.String()
		}
		cur, err := url.Parse(currentURL)
		if err != nil {
			return ""
		}
		return cur.ResolveReference(u2).String()
	}
	return ""
}

// dedupeSorted sorts by repo name and drops consecutive duplicates. The
// result is always non-nil so the JSON response reads [] rather than null.
func dedupeSorted(repos []string) []string {
	sort.Strings(repos)
	out := make([]string, 0, len(repos))
	for i, r := range repos {
		if i == 0 || r != repos[i-1] {
			out = append(out, r)
		}
	}
	return out
}
