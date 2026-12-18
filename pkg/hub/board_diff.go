package hub

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// boardPRDiff tuning knobs: GitHub's files API is paginated at per_page=100;
// a hard 5-page cap (500 files) bounds hub-side memory, and each page body is
// capped at 8 MB so a broken/hostile upstream cannot stream unbounded data.
const (
	boardPRDiffMaxPages     = 5
	boardPRDiffMaxBodyBytes = 8 * 1024 * 1024
)

// boardPRDiffFile is one entry of GET /api/board/pr-diff, mirroring the
// per-file fields of GitHub's pulls/{pr}/files response. Patch is a pointer
// so a file without a patch (e.g. a renamed binary) serializes as null
// instead of being dropped.
type boardPRDiffFile struct {
	Filename         string  `json:"filename"`
	PreviousFilename string  `json:"previous_filename,omitempty"`
	Status           string  `json:"status"`
	Additions        int     `json:"additions"`
	Deletions        int     `json:"deletions"`
	Patch            *string `json:"patch"`
	RawURL           string  `json:"raw_url"`
	BlobURL          string  `json:"blob_url"`
}

// handleBoardPRDiff serves GET /api/board/pr-diff?repo=owner/name&pr=N: the
// per-file diff of a pull request, fetched on demand with the GitHub App
// installation token (the board sweep only retains filenames, so this is a
// separate fetch rather than a cached one). Fail-open convention mirrors
// handleRepos: a missing provider reports {"configured":false,...} with 503.
func (s *Server) handleBoardPRDiff(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	repo := strings.TrimSpace(q.Get("repo"))
	pr, err := strconv.Atoi(strings.TrimSpace(q.Get("pr")))
	if !validBoardRepo(repo) || err != nil || pr <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"configured": true,
			"error":      "invalid request: want repo=owner/name and a positive pr number",
		})
		return
	}
	if s.enforceAuthz && !s.canReadRepo(r.Context(), ActorFromContext(r.Context()), repo) {
		writeJSON(w, http.StatusNotFound, map[string]any{
			"configured": true,
			"error":      "not found",
		})
		return
	}
	if s.githubAppTokenProvider == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"configured": false,
			"error":      "github app not configured",
		})
		return
	}
	token, err := s.githubAppTokenProvider.Token(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"configured": true,
			"error":      "github app token: " + err.Error(),
		})
		return
	}

	// Follow Link: rel="next" pagination (capped) so PRs with more than one
	// page of changed files are not silently truncated.
	client := &http.Client{Timeout: 30 * time.Second}
	files := []boardPRDiffFile{}
	next := s.githubPath(repo, "pulls", strconv.Itoa(pr), "files") + "?per_page=100"
	for page := 0; next != ""; page++ {
		if page >= boardPRDiffMaxPages {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"configured": true,
				"error":      fmt.Sprintf("pr-diff: too many pages (> %d)", boardPRDiffMaxPages),
			})
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, next, nil)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"configured": true, "error": "pr-diff: " + err.Error()})
			return
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("User-Agent", "k8s-agents-session-hub")
		resp, err := client.Do(req)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"configured": true,
				"error":      "pr-diff: github api call failed: " + err.Error(),
			})
			return
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, boardPRDiffMaxBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"configured": true, "error": "pr-diff: read upstream response: " + readErr.Error()})
			return
		}
		if resp.StatusCode == http.StatusNotFound {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"configured": true,
				"error":      fmt.Sprintf("pull request not found: %s#%d", repo, pr),
			})
			return
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			if deadline, ok := rateLimitDeadline(resp); ok {
				writeJSON(w, http.StatusBadGateway, map[string]any{
					"configured": true,
					"error":      (&errGitHubRateLimited{Reset: deadline}).Error(),
				})
				return
			}
			msg := strings.TrimSpace(string(body))
			if len(msg) > 512 {
				msg = msg[:512]
			}
			if token != "" {
				msg = strings.ReplaceAll(msg, token, "[redacted]")
			}
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"configured": true,
				"error":      fmt.Sprintf("pr-diff: upstream returned %s: %s", resp.Status, msg),
			})
			return
		}
		var pageFiles []boardPRDiffFile
		if err := json.Unmarshal(body, &pageFiles); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"configured": true, "error": "pr-diff: decode upstream response: " + err.Error()})
			return
		}
		files = append(files, pageFiles...)
		next = nextLinkURL(resp.Header.Get("Link"), resp.Request.URL.String())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"configured": true,
		"repo":       repo,
		"pr":         pr,
		"files":      files,
	})
}
