package hub

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// maxPublicURLRunes caps the length of the configured publicUrl (issue
// #829): a valid http(s) origin is short, and an absurd origin would blow
// every derived message budget (draft deep-links, etc.). Fail config
// validation instead of carrying it.
const maxPublicURLRunes = 256

// defaultStreamKeepaliveInterval is how often an active SSE stream emits a
// keepalive comment so external load balancers and proxies do not drop the
// connection.
const defaultStreamKeepaliveInterval = 25 * time.Second

// publicOrigin is a parsed, normalized public base URL used for WebSocket/SSE
// Origin validation behind a trusted reverse proxy.
type publicOrigin struct {
	scheme   string // "http" or "https", lower-cased
	host     string // host[:port], lower-cased (without trailing dot)
	hostname string // bare host without port, lower-cased
}

// parsePublicURL parses the publicUrl configuration. Returns (nil, nil) when
// raw is empty (local/dev behavior). Any other parse/validation failure is
// returned as an error.
func parsePublicURL(raw string) (*publicOrigin, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid publicUrl %q: %w", raw, err)
	}
	if u.Scheme == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("invalid publicUrl %q: scheme must be http or https", raw)
	}
	if len([]rune(raw)) > maxPublicURLRunes {
		return nil, fmt.Errorf("invalid publicUrl: exceeds %d runes", maxPublicURLRunes)
	}
	host := strings.TrimSpace(u.Host)
	if host == "" {
		return nil, fmt.Errorf("invalid publicUrl %q: missing host", raw)
	}
	host = strings.TrimSuffix(host, ".")
	hostname := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		hostname = h
	}
	hostname = strings.Trim(strings.ToLower(hostname), "[]")
	return &publicOrigin{
		scheme:   strings.ToLower(u.Scheme),
		host:     strings.ToLower(host),
		hostname: hostname,
	}, nil
}

// matches reports whether the Origin header value corresponds to this public
// origin exactly (scheme + host including port).
func (o *publicOrigin) matches(u *url.URL) bool {
	if u == nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, o.scheme) {
		return false
	}
	originHost := strings.TrimSuffix(strings.ToLower(u.Host), ".")
	if !strings.EqualFold(originHost, o.host) {
		return false
	}
	return true
}

// firstForwardedValue returns the left-most entry of a comma-separated
// forwarded header value (the value added by the trusted reverse proxy closest
// to the client). Returns "" when the header is absent or empty.
func firstForwardedValue(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if i := strings.Index(v, ","); i >= 0 {
		v = strings.TrimSpace(v[:i])
	}
	return v
}

// forwardedHost returns the host the original client used through the trusted
// reverse proxy (the left-most X-Forwarded-Host value) when present, otherwise
// r.Host.
func forwardedHost(r *http.Request) string {
	if h := firstForwardedValue(r.Header.Get("X-Forwarded-Host")); h != "" {
		return h
	}
	return r.Host
}

// externalBaseURL builds the absolute base URL for the request as seen by the
// original client: it honors X-Forwarded-Proto / X-Forwarded-Host (set by the
// trusted reverse proxy), falling back to the request scheme and Host.
func externalBaseURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if p := firstForwardedValue(r.Header.Get("X-Forwarded-Proto")); p != "" {
		if strings.EqualFold(p, "http") || strings.EqualFold(p, "https") {
			scheme = strings.ToLower(p)
		}
	}
	host := forwardedHost(r)
	if host == "" {
		host = "localhost"
	}
	return scheme + "://" + host
}
