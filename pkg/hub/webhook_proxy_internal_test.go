package hub

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- Webhook proxy to the ingestor (--role=web, issue #520) ----------

func TestWebhookProxyForwardsRawBodyAndSignature(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var gotBody []byte
	var gotSig, gotCT, gotEvent, gotPath string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody = b
		gotSig = r.Header.Get("X-Hub-Signature-256")
		gotCT = r.Header.Get("Content-Type")
		gotEvent = r.Header.Get("X-GitHub-Event")
		gotPath = r.URL.Path
		mu.Unlock()
		w.Header().Set("X-Upstream", "ingestor")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("accepted"))
	}))
	defer up.Close()

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// A web replica: no webhook secret (the ingestor owns verification),
	// just the proxy target.
	srv := NewServer(Config{Store: store, IngestorURL: up.URL})

	// A raw body with bytes a naive re-encode could mangle; the proxy must
	// forward it byte-identically along with the signature header.
	rawBody := []byte("{\n  \"action\": \"opened\",  \"note\": \"raw\u0000bytes\" }\n")
	const sig = "sha256=0123456789abcdef"
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", bytes.NewReader(rawBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Hub-Signature-256", sig)
	req.Header.Set("X-GitHub-Event", "pull_request")
	req.Header.Set("X-GitHub-Delivery", "delivery-1")
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (upstream response relayed)", rec.Code)
	}
	if rec.Body.String() != "accepted" {
		t.Fatalf("body = %q, want the upstream body relayed", rec.Body.String())
	}
	if rec.Header().Get("X-Upstream") != "ingestor" {
		t.Fatalf("upstream headers not relayed: %v", rec.Header())
	}
	mu.Lock()
	defer mu.Unlock()
	if !bytes.Equal(gotBody, rawBody) {
		t.Fatalf("proxied body = %q, want byte-identical %q", gotBody, rawBody)
	}
	if gotSig != sig {
		t.Fatalf("X-Hub-Signature-256 = %q, want %q (no re-signing)", gotSig, sig)
	}
	if gotCT != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotCT)
	}
	if gotEvent != "pull_request" {
		t.Fatalf("X-GitHub-Event = %q, want pull_request", gotEvent)
	}
	// A bare Service base URL gets the webhook path appended.
	if gotPath != "/webhooks/github" {
		t.Fatalf("proxied path = %q, want /webhooks/github", gotPath)
	}
}

// A 3xx from the ingestor (or an ingress in front of it) must be relayed
// verbatim, never followed: following a 307/308 would re-POST the raw body
// plus X-Hub-Signature-256 to the redirect target, and a 301/302 would
// silently downgrade the delivery to a GET while GitHub saw a 2xx.
func TestWebhookProxyDoesNotFollowRedirects(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			hits := 0
			redirectTarget := http.NewServeMux()
			redirectTarget.HandleFunc("/webhooks/github", func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				hits++
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			})
			target := httptest.NewServer(redirectTarget)
			defer target.Close()

			ingestor := http.NewServeMux()
			ingestor.HandleFunc("/webhooks/github", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", target.URL+"/webhooks/github")
				w.WriteHeader(code)
			})
			up := httptest.NewServer(ingestor)
			defer up.Close()

			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := NewServer(Config{Store: store, IngestorURL: up.URL})

			req := httptest.NewRequest(http.MethodPost, "/webhooks/github", bytes.NewReader([]byte("{}")))
			req.Header.Set("X-Hub-Signature-256", "sha256=deadbeef")
			rec := httptest.NewRecorder()
			srv.Routes().ServeHTTP(rec, req)

			if rec.Code != code {
				t.Fatalf("status = %d, want %d relayed verbatim (redirect not followed)", rec.Code, code)
			}
			if loc := rec.Header().Get("Location"); loc != target.URL+"/webhooks/github" {
				t.Fatalf("Location header = %q, want the ingestor's Location relayed", loc)
			}
			mu.Lock()
			defer mu.Unlock()
			if hits != 0 {
				t.Fatalf("redirect target received %d request(s); the proxy must never follow redirects", hits)
			}
		})
	}
}

func TestParseIngestorURL(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw  string
		want string
		err  bool
	}{
		{"", "", false}, // unset: no proxy, local receiver behavior
		{"  ", "", false},
		{"http://session-hub-ingestor.ns.svc", "http://session-hub-ingestor.ns.svc/webhooks/github", false},
		{"http://ingestor.ns.svc:8787/", "http://ingestor.ns.svc:8787/webhooks/github", false},
		{"https://ingestor.example.com/webhooks/github", "https://ingestor.example.com/webhooks/github", false},
		{"ftp://ingestor.example.com", "", true},
		{"ingestor.ns.svc", "", true}, // no scheme
		{"http://", "", true},         // no host
		{"%zz", "", true},
	}
	for _, tc := range cases {
		got, err := ParseIngestorURL(tc.raw)
		if tc.err {
			if err == nil {
				t.Errorf("ParseIngestorURL(%q) = %q, want error", tc.raw, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("ParseIngestorURL(%q) = %q, %v; want %q, nil", tc.raw, got, err, tc.want)
		}
	}
}

// ---------- IngestorRoutes surface (--role=ingestor, issue #520) ----------

func TestIngestorRoutesMinimalSurface(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store})
	h := srv.IngestorRoutes()

	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", path, rec.Code)
		}
	}
	// Everything else is absent: no UI, no API, no internal ingest.
	for _, path := range []string{"/", "/api/board", "/api/sessions", "/internal/sessions/x/metadata", "/mcp"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404 on the ingestor surface", path, rec.Code)
		}
	}
	// The webhook route exists but stays fail-closed without a secret.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/webhooks/github", bytes.NewReader([]byte("{}"))))
	if rec.Code != http.StatusNotFound {
		t.Errorf("POST /webhooks/github (no secret) = %d, want 404", rec.Code)
	}
}
