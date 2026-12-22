package hub

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestParsePublicURL(t *testing.T) {
	t.Parallel()
	t.Run("empty is unset", func(t *testing.T) {
		p, err := parsePublicURL("  ")
		if err != nil || p != nil {
			t.Fatalf("empty input: p=%v err=%v, want nil, nil", p, err)
		}
	})
	t.Run("absolute url", func(t *testing.T) {
		p, err := parsePublicURL("https://agents.example.com")
		if err != nil {
			t.Fatal(err)
		}
		if p.scheme != "https" || p.host != "agents.example.com" || p.hostname != "agents.example.com" {
			t.Fatalf("parsed = %+v", p)
		}
	})
	t.Run("absolute url with port and path", func(t *testing.T) {
		p, err := parsePublicURL("https://agents.example.com:8443/prefix")
		if err != nil {
			t.Fatal(err)
		}
		if p.host != "agents.example.com:8443" || p.hostname != "agents.example.com" {
			t.Fatalf("parsed = %+v", p)
		}
	})
	t.Run("scheme and host are normalized", func(t *testing.T) {
		p, err := parsePublicURL("HTTPS://Agents.Example.com.")
		if err != nil {
			t.Fatal(err)
		}
		if p.scheme != "https" || p.host != "agents.example.com" || p.hostname != "agents.example.com" {
			t.Fatalf("parsed = %+v", p)
		}
	})
	t.Run("invalid urls are rejected", func(t *testing.T) {
		for _, bad := range []string{"not-a-url", "ftp://agents.example.com", "https://", "agents.example.com"} {
			if _, err := parsePublicURL(bad); err == nil {
				t.Fatalf("parsePublicURL(%q) succeeded, want error", bad)
			}
		}
	})
	// Issue #829: an absurdly long origin fails config validation instead of
	// being carried into every derived message budget.
	t.Run("oversized urls are rejected", func(t *testing.T) {
		big := "https://agents.example.com/#" + strings.Repeat("x", maxPublicURLRunes)
		if _, err := parsePublicURL(big); err == nil {
			t.Fatalf("parsePublicURL(%d-rune url) succeeded, want error", len(big))
		}
		atCap := "https://agents.example.com/?q=" + strings.Repeat("x", maxPublicURLRunes-len("https://agents.example.com/?q="))
		if len(atCap) != maxPublicURLRunes {
			t.Fatalf("test bug: atCap is %d runes, want %d", len(atCap), maxPublicURLRunes)
		}
		if p, err := parsePublicURL(atCap); err != nil {
			t.Fatalf("parsePublicURL at exactly %d runes: %v, want success", maxPublicURLRunes, err)
		} else if p.host != "agents.example.com" {
			t.Fatalf("at-cap parsed = %+v", p)
		}
	})
}

func TestExternalBaseURL(t *testing.T) {
	t.Parallel()
	t.Run("defaults to request host", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://internal-svc:8787/api/me", nil)
		r.Host = "session-hub.default.svc.cluster.local"
		if got := externalBaseURL(r); got != "http://session-hub.default.svc.cluster.local" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("honors forwarded proto and host", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://internal-svc:8787/api/me", nil)
		r.Host = "session-hub.default.svc.cluster.local"
		r.Header.Set("X-Forwarded-Host", "agents.example.com")
		r.Header.Set("X-Forwarded-Proto", "https")
		if got := externalBaseURL(r); got != "https://agents.example.com" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("left-most forwarded entry wins", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://internal-svc/", nil)
		r.Host = "internal-svc"
		r.Header.Set("X-Forwarded-Host", "agents.example.com, session-hub.default.svc.cluster.local")
		r.Header.Set("X-Forwarded-Proto", "https, http")
		if got := externalBaseURL(r); got != "https://agents.example.com" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("unknown forwarded proto is ignored", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://internal-svc/", nil)
		r.Host = "internal-svc"
		r.Header.Set("X-Forwarded-Proto", "gopher")
		if got := externalBaseURL(r); got != "http://internal-svc" {
			t.Fatalf("got %q", got)
		}
	})
}

func TestDefaultStreamKeepaliveInterval(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{Store: store})
	if s.streamKeepaliveInterval != defaultStreamKeepaliveInterval {
		t.Fatalf("keepalive interval = %v, want default %v", s.streamKeepaliveInterval, defaultStreamKeepaliveInterval)
	}
	if defaultStreamKeepaliveInterval != 25*time.Second {
		t.Fatalf("default keepalive interval = %v, want ~25s", defaultStreamKeepaliveInterval)
	}
}

func TestHandleHubEventsEmitsKeepalivesAndCleansUpOnDisconnect(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{
		Store:                   store,
		StreamKeepaliveInterval: 5 * time.Millisecond,
	})
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/hub/events")
	if err != nil {
		t.Fatalf("GET /api/hub/events: %v", err)
	}

	// Read the stream until we see a keepalive comment.
	br := bufio.NewReader(resp.Body)
	var buf strings.Builder
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(buf.String(), ": keepalive") {
		if time.Now().After(deadline) {
			t.Fatalf("no keepalive comment after 5s (read: %q)", buf.String())
		}
		line, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read stream: %v (read: %q)", err, buf.String())
		}
		buf.Write(line)
		if buf.Len() > 1<<20 {
			t.Fatal("unbounded stream")
		}
	}
	if !strings.Contains(buf.String(), "retry: 2000") {
		t.Fatalf("expected retry line, got %q", buf.String())
	}

	// Dropping the connection must clean the subscriber up promptly.
	_ = resp.Body.Close()
	deadline = time.Now().Add(5 * time.Second)
	for {
		n := s.EventLog().(*events.MemoryEventLog).Subscribers()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscription not cleaned up after disconnect (subs=%d)", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHandleHubEventsBroadcastReachesSubscriber(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(Config{
		Store:                   store,
		StreamKeepaliveInterval: 5 * time.Millisecond,
	})
	ts := httptest.NewServer(s.Routes())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/hub/events")
	if err != nil {
		t.Fatalf("GET /api/hub/events: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		n := s.EventLog().(*events.MemoryEventLog).Subscribers()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscriber never registered (subs=%d)", n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	s.broadcastSessionUpdate(&sessions.Metadata{
		SessionID:   "sess-keepalive-broadcast",
		Status:      sessions.StatusActive,
		StartedAt:   "2026-11-30T00:00:00Z",
		UpdatedAt:   "2026-11-30T00:00:00Z",
		SessionKind: sessions.KindInteractive,
	})

	br := bufio.NewReader(resp.Body)
	var buf strings.Builder
	deadline = time.Now().Add(5 * time.Second)
	for !strings.Contains(buf.String(), "session_updated") {
		if time.Now().After(deadline) {
			t.Fatalf("no session_updated broadcast received (read: %q)", buf.String())
		}
		line, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read stream: %v (read: %q)", err, buf.String())
		}
		buf.Write(line)
	}
}
