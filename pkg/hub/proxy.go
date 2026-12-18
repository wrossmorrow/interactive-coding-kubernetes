package hub

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func (s *Server) handleSessionProxy(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.enforceAuthz {
		// Repo-scope gate (issue #583): GET/HEAD (e.g. /s/{id}/api/info,
		// /s/{id}/api/events) use the existence-hiding read check (PermRead+);
		// mutating methods (e.g. POST /s/{id}/api/cmd) require PermWrite+. An
		// unknown session falls through — the endpoint check below answers the
		// canonical "not active" 409 — while non-ErrNotFound store errors fail
		// closed with 503.
		meta, err := s.loadMetadata(r.Context(), id)
		if err != nil {
			if !errors.Is(err, sessions.ErrNotFound) {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "session store unavailable"})
				return
			}
		} else if meta != nil {
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				if !s.hideUnreadableSession(w, r, meta) {
					return
				}
			} else if !s.requireSessionWrite(w, r, meta) {
				return
			}
		}
	}
	if s.spawner == nil {
		// --role=web (issue #520): the proxy resolves the daemon endpoint via
		// the spawner; fail closed instead of nil-dereferencing inside the
		// handler (which net/http would recover as a dropped connection).
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "live session proxy is unavailable on this replica (no spawner is wired for this role)"})
		return
	}
	endpoint, ok := s.spawner.Endpoint(id)
	if !ok {
		status := sessions.StatusPaused
		if meta, err := s.loadMetadata(r.Context(), id); err == nil && meta != nil && meta.Status != "" {
			status = meta.Status
		}
		writeJSON(w, http.StatusConflict, map[string]any{
			"success": false,
			"error":   "session is not active",
			"status":  status,
		})
		return
	}

	// Reset the anti-ping-pong wake-up counter whenever a human sends a turn
	// through the browser proxy (/s/{id}/api/cmd).
	if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/api/cmd") && r.Body != nil {
		const maxCmdBytes = 32 << 20
		body, err := io.ReadAll(io.LimitReader(r.Body, maxCmdBytes+1))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "read request body: " + err.Error()})
			return
		}
		if len(body) > maxCmdBytes {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "error": "request body too large"})
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		var peek struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(body, &peek) == nil {
			switch peek.Type {
			case "prompt", "steer", "follow_up":
				go s.resetHumanTurn(id)
			}
		}
	}

	target, err := url.Parse(endpoint)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": "invalid daemon endpoint"})
		return
	}

	token, _ := s.tokens.daemonToken(id)
	prefix := "/s/" + id

	proxy := &httputil.ReverseProxy{
		FlushInterval: -1, // Required for SSE streaming without buffering.
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.URL.Path = strings.TrimPrefix(pr.In.URL.Path, prefix)
			if pr.Out.URL.Path == "" {
				pr.Out.URL.Path = "/"
			}
			pr.Out.URL.RawPath = ""
			pr.Out.Host = target.Host
			if token != "" {
				pr.Out.Header.Set("Authorization", "Bearer "+token)
			}
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, perr error) {
			writeJSON(rw, http.StatusBadGateway, map[string]any{"success": false, "error": perr.Error()})
		},
	}
	proxy.ServeHTTP(w, r)
}
