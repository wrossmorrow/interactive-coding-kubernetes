package hub_test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// fakeReposGitHub fakes the two endpoints the /api/repos handler touches:
// minting an installation token and listing the installation's repositories
// (two pages via Link: rel="next").
type fakeReposGitHub struct {
	server *httptest.Server

	mu         sync.Mutex
	mintCalls  int
	listCalls  int
	page1Calls int
	page2Calls int
	mintFails  bool
	listFails  bool
}

func newFakeReposGitHub(t *testing.T) *fakeReposGitHub {
	t.Helper()
	f := &fakeReposGitHub{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /app/installations/999/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.mintCalls++
		fail := f.mintFails
		f.mu.Unlock()
		if fail {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"mint boom"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "ghs_minted_123",
			"expires_at": time.Now().Add(1 * time.Hour).UTC().Format(time.RFC3339),
		})
	})
	mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.listCalls++
		fail := f.listFails
		page := r.URL.Query().Get("page")
		if page == "" || page == "1" {
			f.page1Calls++
		} else {
			f.page2Calls++
		}
		f.mu.Unlock()
		if fail {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"list boom"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if page == "" || page == "1" {
			// Unordered on purpose; the handler must sort and dedupe.
			w.Header().Set("Link", fmt.Sprintf(`<%s/installation/repositories?page=2>; rel="next"`, f.server.URL))
			_, _ = w.Write([]byte(`{"repositories":[{"full_name":"owner/b"},{"full_name":"owner/a"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"repositories":[{"full_name":"owner/c"}]}`))
	})

	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeReposGitHub) counts() (mint, list int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mintCalls, f.listCalls
}

func reposTestServer(t *testing.T, f *fakeReposGitHub, ttl time.Duration) *hub.Server {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(priv),
	})
	tp, err := hub.NewGitHubAppTokenProvider("12345", "999", pemBytes, f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return hub.NewServer(hub.Config{
		Store:                  store,
		GitHubAppTokenProvider: tp,
		RepoListCacheTTL:       ttl,
	})
}

type reposBody struct {
	Configured bool     `json:"configured"`
	Repos      []string `json:"repos"`
	Error      string   `json:"error"`
}

func getRepos(t *testing.T, srv *hub.Server) (int, reposBody) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/repos", nil)
	req.Host = "localhost"
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	var body reposBody
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body %q: %v", w.Body.String(), err)
	}
	return w.Code, body
}

func TestReposEndpointNoProviderConfigured(t *testing.T) {
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})
	code, body := getRepos(t, srv)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %+v", code, body)
	}
	if body.Configured {
		t.Fatalf("configured = true, want false")
	}
	if body.Repos == nil || len(body.Repos) != 0 {
		t.Fatalf("repos = %v, want []", body.Repos)
	}
	if body.Error != "github app not configured" {
		t.Fatalf("error = %q, want %q", body.Error, "github app not configured")
	}
}

func TestReposEndpointPaginationAndCache(t *testing.T) {
	f := newFakeReposGitHub(t)
	srv := reposTestServer(t, f, 0)

	code, body := getRepos(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %+v", code, body)
	}
	want := []string{"owner/a", "owner/b", "owner/c"}
	if !equalStrings(body.Repos, want) {
		t.Fatalf("repos = %v, want %v", body.Repos, want)
	}
	if !body.Configured {
		t.Fatalf("configured = false, want true")
	}
	if f.page1Calls != 1 || f.page2Calls != 1 {
		t.Fatalf("pages visited = (%d, %d), want (1, 1)", f.page1Calls, f.page2Calls)
	}
	mintBefore, listBefore := f.counts()

	// Second immediate request must be served from cache.
	code, body = getRepos(t, srv)
	if code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", code)
	}
	if !equalStrings(body.Repos, want) {
		t.Fatalf("second repos = %v, want %v", body.Repos, want)
	}
	mintAfter, listAfter := f.counts()
	if mintAfter != mintBefore || listAfter != listBefore {
		t.Fatalf("cache hit must not hit GitHub: mint %d->%d, list %d->%d", mintBefore, mintAfter, listBefore, listAfter)
	}
}

func TestReposEndpointCacheTTLExpiry(t *testing.T) {
	f := newFakeReposGitHub(t)
	srv := reposTestServer(t, f, 50*time.Millisecond)

	// First request: fetches both pages.
	code, body := getRepos(t, srv)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %+v", code, body)
	}
	if len(body.Repos) != 3 {
		t.Fatalf("repos = %v, want 3 entries", body.Repos)
	}
	mintBefore, listBefore := f.counts()

	// Immediate second request: served from cache.
	code, _ = getRepos(t, srv)
	if code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", code)
	}
	mintNow, listNow := f.counts()
	if mintNow != mintBefore || listNow != listBefore {
		t.Fatalf("second request must be cached: mint %d->%d, list %d->%d", mintBefore, mintNow, listBefore, listNow)
	}

	// After the TTL expires the next request re-fetches.
	time.Sleep(100 * time.Millisecond)
	_, body = getRepos(t, srv)
	if len(body.Repos) != 3 {
		t.Fatalf("third repos = %v, want 3 entries", body.Repos)
	}
	_, listAfter := f.counts()
	if listAfter <= listBefore {
		t.Fatalf("post-expiry request must re-fetch: list %d->%d", listBefore, listAfter)
	}
}

func TestReposEndpointUpstreamFailures(t *testing.T) {
	t.Run("mint failure", func(t *testing.T) {
		f := newFakeReposGitHub(t)
		f.mu.Lock()
		f.mintFails = true
		f.mu.Unlock()
		srv := reposTestServer(t, f, 0)
		code, body := getRepos(t, srv)
		if code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502; body = %+v", code, body)
		}
		if !body.Configured {
			t.Fatalf("configured = false, want true")
		}
		if body.Error == "" {
			t.Fatalf("error body must be non-empty")
		}
		if len(body.Repos) != 0 {
			t.Fatalf("repos = %v, want []", body.Repos)
		}
	})

	t.Run("list failure", func(t *testing.T) {
		f := newFakeReposGitHub(t)
		f.mu.Lock()
		f.listFails = true
		f.mu.Unlock()
		srv := reposTestServer(t, f, 0)
		code, body := getRepos(t, srv)
		if code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502; body = %+v", code, body)
		}
		if !body.Configured {
			t.Fatalf("configured = false, want true")
		}
		if body.Error == "" {
			t.Fatalf("error body must be non-empty")
		}
		if len(body.Repos) != 0 {
			t.Fatalf("repos = %v, want []", body.Repos)
		}
	})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
