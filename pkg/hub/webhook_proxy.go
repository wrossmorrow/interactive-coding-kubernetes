package hub

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ---------- Webhook reverse proxy to the ingestor writer (--role=web, issue #520) ----------
//
// Web replicas receive POST /webhooks/github and forward the delivery
// VERBATIM to the ingestor Service (--ingestor-url), so the ingestor's own
// HMAC verification runs on the exact raw body bytes GitHub signed. No
// re-signing, no re-encoding, no signature recomputation.

// ingestorProxyTimeout bounds one proxied webhook delivery: the ingestor
// verifies and dispatches in-request, so a healthy hop answers well under
// this; the bound only prevents a wedged ingestor from pinning the web
// replica's request goroutine.
const ingestorProxyTimeout = 30 * time.Second

// webhookProxyHeaders are the request headers forwarded to the ingestor
// verbatim: the signature the ingestor verifies, the event/delivery
// metadata its dispatcher reads, and the payload content type.
var webhookProxyHeaders = []string{
	"Content-Type",
	"X-Hub-Signature-256",
	"X-GitHub-Event",
	"X-GitHub-Delivery",
}

// ParseIngestorURL normalizes the --ingestor-url value into the webhook
// endpoint the proxy POSTs to. An empty value means "no proxy" (the local
// receiver keeps today's behavior) and returns ("", nil). A non-empty value
// must be an absolute http(s) URL; when it carries no path (bare Service
// base URL) the /webhooks/github path is appended. Returns an error for
// unparseable, non-http(s), or host-less values so callers can fail fast at
// startup.
func ParseIngestorURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid ingestor URL %q: %w", raw, err)
	}
	if u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", fmt.Errorf("ingestor URL %q must be an absolute http(s) URL (e.g. http://session-hub-ingestor.ns.svc)", raw)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/webhooks/github"
	}
	return u.String(), nil
}

// proxyGitHubWebhook forwards one POST /webhooks/github delivery to the
// configured ingestor endpoint, preserving the raw body bytes and the
// X-Hub-Signature-256 header exactly as received (the ingestor's own HMAC
// verification is authoritative; this hop never re-signs). The upstream
// status and body are relayed back to the caller. Oversized bodies are
// rejected with 413 under the same cap as the local receiver.
func (s *Server) proxyGitHubWebhook(w http.ResponseWriter, r *http.Request) {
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
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.ingestorURL, bytes.NewReader(raw))
	if err != nil {
		// Only a malformed ingestorURL can land here; NewServer rejects
		// those at startup, so this is defense in depth.
		http.Error(w, "webhook proxy misconfigured", http.StatusInternalServerError)
		return
	}
	req.ContentLength = int64(len(raw))
	for _, h := range webhookProxyHeaders {
		if v := r.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	client := s.ingestorClient
	if client == nil {
		// Defense in depth for a Server built without NewServer wiring:
		// same no-redirect policy as the wired client so the ingestor's
		// response is always relayed verbatim.
		client = &http.Client{
			Timeout:       ingestorProxyTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		// Never log the body or signature; only the hop target and reason.
		log.Printf("webhook proxy: ingestor %s unreachable: %v", s.ingestorURL, err)
		http.Error(w, "webhook ingestor unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
