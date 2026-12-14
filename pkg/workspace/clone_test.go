package workspace

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestMain forces broker mode off for the package's default tests: the
// existing clone tests assume AGENTRUNNER_GH_BROKER_URL is unset (gh-first
// path). Broker-mode tests opt in explicitly via t.Setenv.
func TestMain(m *testing.M) {
	os.Unsetenv("AGENTRUNNER_GH_BROKER_URL")
	os.Exit(m.Run())
}

// setupBin creates a temp PATH dir containing a symlink to the real git and an
// optional fake `gh` script. Returns the git path.
func setupBin(t *testing.T, ghBody string) string {
	t.Helper()
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal("git not on PATH: ", err)
	}
	binDir := t.TempDir()
	if err := os.Symlink(gitPath, filepath.Join(binDir, "git")); err != nil {
		t.Fatal(err)
	}
	if ghBody != "" {
		script := filepath.Join(binDir, "gh")
		content := "#!/bin/sh\n" + ghBody + "\n"
		if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir)
	return gitPath
}

func gitRepoURL(t *testing.T) string {
	t.Helper()
	src := t.TempDir()
	runGit(t, src, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(src, "hello.txt"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, src, "add", "hello.txt")
	runGit(t, src, "commit", "-m", "initial")
	return "file://" + filepath.ToSlash(src)
}

func TestEnsureClonedFallsBackToGitWhenGHFails(t *testing.T) {
	setupBin(t, "echo 'gh: not authenticated' >&2\nexit 1")

	uri := gitRepoURL(t)
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, ".git")); err != nil {
		t.Fatalf("expected plain git clone, .git missing: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "hello.txt"))
	if err != nil || string(got) != "hi\n" {
		t.Fatalf("expected cloned hello.txt, got %q (err=%v)", string(got), err)
	}
}

func TestEnsureClonedFallsBackToGitWhenGHMissing(t *testing.T) {
	setupBin(t, "")

	uri := gitRepoURL(t)
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, ".git")); err != nil {
		t.Fatalf("expected plain git clone, .git missing: %v", err)
	}
}

func TestEnsureClonedPrefersGHOnSuccess(t *testing.T) {
	gitPath := setupBin(t, "")
	// Re-put a gh script that proxies to real git, records the env gh was
	// invoked with, and asserts gh ran.
	bin := os.Getenv("PATH") // t.Setenv value from setupBin
	// setupBin shrinks PATH to the shim dir only; re-add the system dirs so
	// the script below can invoke `env` to record what gh was invoked with.
	t.Setenv("PATH", bin+":/usr/bin:/bin")
	envFile := filepath.Join(t.TempDir(), "gh-env")
	script := filepath.Join(bin, "gh")
	content := "#!/bin/sh\n" +
		"env > " + envFile + "\n" +
		"repo=\"$3\"\ndir=\"$4\"\n" +
		"exec " + gitPath + " clone \"$repo\" \"$dir\"\n"
	if err := os.WriteFile(script, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}

	uri := gitRepoURL(t)
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned: %v", err)
	}
	help, err := exec.Command(gitPath, "-C", dest, "config", "--local", "credential.https://github.com.helper").Output()
	if err != nil {
		t.Fatalf("failed to read local credential helper: %v", err)
	}
	if !strings.Contains(string(help), "auth git-credential") {
		t.Fatalf("expected gh credential helper, got %q", string(help))
	}

	// Legacy non-broker clone path: the env gh spawns git with must be
	// scrubbed of inherited GIT_* injection vars and carry the hardened base
	// env, but must OMIT GIT_CONFIG_NOSYSTEM so the /etc/gitconfig gh
	// credential helper (images/sandbox/Dockerfile) stays readable.
	rawEnv, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatalf("gh env dump missing: %v", err)
	}
	ghEnv := string(rawEnv)
	if strings.Contains(ghEnv, "GIT_CONFIG_NOSYSTEM") {
		t.Fatalf("legacy gh clone must not set GIT_CONFIG_NOSYSTEM (system helper needed):\n%s", ghEnv)
	}
	for _, want := range []string{
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_SSH_COMMAND=ssh -F /dev/null",
	} {
		if !strings.Contains(ghEnv, want+"\n") {
			t.Fatalf("expected hardened env %q in gh clone env:\n%s", want, ghEnv)
		}
	}
	// Guard the scrub itself: GIT_* vars must be stripped except the
	// hardened base entries appended above.
	for _, line := range strings.Split(ghEnv, "\n") {
		if strings.HasPrefix(line, "GIT_") && !strings.HasPrefix(line, "GIT_TERMINAL_PROMPT=") &&
			!strings.HasPrefix(line, "GIT_CONFIG_GLOBAL=") && !strings.HasPrefix(line, "GIT_SSH_COMMAND=") {
			t.Fatalf("unexpected GIT_* var leaked into gh clone env: %s", line)
		}
	}
}

func TestEnsureClonedReturnsCombinedErrorWhenBothFail(t *testing.T) {
	gitPath := setupBin(t, "echo 'no token' >&2\nexit 1")
	_ = gitPath

	dest := filepath.Join(t.TempDir(), "repo")
	err := EnsureCloned(context.Background(), dest, "file:///nonexistent/repo.git", "")
	if err == nil {
		t.Fatal("expected error when both gh and git clone fail")
	}
	if !strings.Contains(err.Error(), "gh fallback") {
		t.Fatalf("expected combined gh fallback error, got: %v", err)
	}
}

func TestEnsureClonedSkipsWhenGitPresent(t *testing.T) {
	setupBin(t, "exit 1")

	dest := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dest, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := EnsureCloned(context.Background(), dest, "file:///nonexistent", ""); err != nil {
		t.Fatalf("EnsureCloned should be a no-op when .git exists: %v", err)
	}
}

func TestEnsureClonedIgnoresProxyForNonHTTPURLs(t *testing.T) {
	setupBin(t, "")
	// An unreachable proxy must not affect file:// clones (proxy is only used
	// for http(s) schemes; this keeps `just dev` and unit tests working).
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")

	uri := gitRepoURL(t)
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned with unreachable proxy env + file:// URL: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, ".git")); err != nil {
		t.Fatalf("expected clone to succeed, .git missing: %v", err)
	}
}

func TestEnsureClonedRetriesTransientCloneFailure(t *testing.T) {
	gitPath := setupBin(t, "echo 'gh: not authenticated' >&2\nexit 1")
	uri := gitRepoURL(t) // build source repo with real git before shimming

	// Replace the git symlink with a shim that fails once with exit 128 +
	// "Couldn't connect to server" (leaving partial clone state behind), then
	// delegates to the real git.
	binDir := os.Getenv("PATH")
	gitLink := filepath.Join(binDir, "git")
	if err := os.Remove(gitLink); err != nil {
		t.Fatal(err)
	}
	flagFile := filepath.Join(t.TempDir(), "failed")
	shim := "#!/bin/sh\n" +
		"if [ ! -f " + flagFile + " ]; then\n" +
		": > " + flagFile + "\n" +
		"  echo partial > \"$3/.partial\"\n" +
		"  echo \"fatal: unable to access 'https://github.com/x/y.git/': Failed to connect to 127.0.0.1 port 3128: Couldn't connect to server\" >&2\n" +
		"  exit 128\n" +
		"fi\n" +
		"exec " + gitPath + " \"$@\"\n"
	if err := os.WriteFile(gitLink, []byte(shim), 0o755); err != nil {
		t.Fatal(err)
	}

	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned: retryable clone failure should succeed after retry: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, ".git")); err != nil {
		t.Fatalf("expected .git after retry, missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, ".partial")); err == nil {
		t.Fatal("partial clone state should have been cleaned up before retry")
	}
	if got, err := os.ReadFile(filepath.Join(dest, "hello.txt")); err != nil || string(got) != "hi\n" {
		t.Fatalf("expected cloned hello.txt, got %q (err=%v)", string(got), err)
	}
}

func TestWaitForProxyWaitsForDelayedListener(t *testing.T) {
	// Reserve a port, release it, then start a listener ~300ms later.
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	listenerReady := make(chan error, 1)
	go func() {
		time.Sleep(300 * time.Millisecond)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			listenerReady <- err
			return
		}
		go func() {
			for {
				c, aerr := l.Accept()
				if aerr != nil {
					return
				}
				_ = c.Close()
			}
		}() // keep accepting so dials succeed
		listenerReady <- nil
	}()
	t.Setenv("HTTPS_PROXY", "http://"+addr)
	if got := proxyForURL("https://github.com/x/y.git"); got != "http://"+addr {
		t.Fatalf("proxyForURL = %q, want %q", got, "http://"+addr)
	}

	done := make(chan error, 1)
	go func() { done <- waitForProxy(context.Background(), os.Getenv("HTTPS_PROXY")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waitForProxy: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waitForProxy hung waiting for proxy")
	}
	if err := <-listenerReady; err != nil {
		t.Skipf("could not rebind reserved port: %v", err)
	}
}

func TestWaitForProxyContextCancelFailsFast(t *testing.T) {
	// Port 1 on loopback refuses connections; a short context must end the
	// wait cleanly with a ctx error instead of hanging.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := waitForProxy(ctx, "http://127.0.0.1:1")
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ctx error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("waitForProxy took too long: %s", elapsed)
	}
}

func TestEnsureClonedPreservesGitStderrOnNonTransientFailure(t *testing.T) {
	setupBin(t, "")

	// A nonexistent source fails non-transiently on the first attempt; the
	// returned error must carry git's real stderr instead of a nil wrapped
	// error (previous bug: `%!w(<nil>)` with stderr dropped).
	dest := filepath.Join(t.TempDir(), "repo")
	err := EnsureCloned(context.Background(), dest, "file:///nonexistent/repo.git", "")
	if err == nil {
		t.Fatal("expected error when cloning a nonexistent repository")
	}
	msg := err.Error()
	if !strings.Contains(msg, "fatal:") || !strings.Contains(msg, "remote repository") {
		t.Fatalf("expected git stderr in error, got: %v", err)
	}
	if strings.Contains(msg, "%!w(") {
		t.Fatalf("error wraps a nil error, real stderr lost: %v", err)
	}
}

func TestEnsureClonedFailsWhenProxyUnreachable(t *testing.T) {
	setupBin(t, "")

	// Reserve a loopback port and release it so nothing listens there.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HTTPS_PROXY", "http://"+addr)

	// A short context ends the proxy wait before proxyWaitCap elapses; the
	// wait must surface as an error, not hang or silently proceed.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err = EnsureCloned(ctx, filepath.Join(t.TempDir(), "repo"), "https://github.com/x/y.git", "")
	if err == nil || !strings.Contains(err.Error(), "wait for egress proxy") {
		t.Fatalf("expected proxy wait error, got: %v", err)
	}
}

func TestNoProxyExcludes(t *testing.T) {
	t.Setenv("NO_PROXY", "localhost,127.0.0.1,.example.com")
	if !noProxyExcludes("http://127.0.0.1:3128", "localhost") {
		t.Fatal("localhost should be excluded")
	}
	if !noProxyExcludes("http://127.0.0.1:3128", "api.example.com") {
		t.Fatal("subdomain of .example.com should be excluded")
	}
	if noProxyExcludes("http://127.0.0.1:3128", "github.com") {
		t.Fatal("github.com should not be excluded")
	}
	// Sanity: without env set, nothing is excluded; with wildcard, everything.
	t.Setenv("NO_PROXY", "*")
	if !noProxyExcludes("http://127.0.0.1:3128", "github.com") {
		t.Fatal("* should exclude everything")
	}
}

// failingGHBody is a fake-gh script that records an invocation in the marker
// file and fails loudly: broker mode must never invoke gh.
func failingGHBody(marker string) string {
	return "echo gh-invoked >> " + marker + "\n" +
		"echo 'gh must not run in broker mode' >&2\n" +
		"exit 1"
}

// listenPlaceholder stands up a live TCP listener on a random loopback port
// and returns its URL, so waitForProxy succeeds against it.
func listenPlaceholder(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, aerr := l.Accept()
			if aerr != nil {
				return
			}
			_ = c.Close()
		}
	}()
	return "http://" + l.Addr().String()
}

func TestEnsureClonedBrokerModeSkipsGH(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "gh-called")
	setupBin(t, failingGHBody(marker))
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", listenPlaceholder(t))

	uri := gitRepoURL(t) // file:// repo: broker rewrite must NOT apply here
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, ""); err != nil {
		t.Fatalf("EnsureCloned in broker mode: %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("fake gh was invoked in broker mode; must be skipped entirely")
	}
	if _, err := os.Stat(filepath.Join(dest, ".git")); err != nil {
		t.Fatalf("expected broker-mode clone, .git missing: %v", err)
	}
	cfg, err := os.ReadFile(filepath.Join(dest, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(string(cfg)), "git-credential") {
		t.Fatalf("no credential helper may be written in broker mode: %s", cfg)
	}
	// file:// URLs are not GitHub HTTPS: no insteadOf rewrite for them.
	if strings.Contains(strings.ToLower(string(cfg)), "insteadof") {
		t.Fatalf("file:// repo must not get an insteadOf rewrite: %s", cfg)
	}
}

func TestEnsureClonedBrokerModeWaitsForBroker(t *testing.T) {
	setupBin(t, "")

	// Reserve a loopback port and release it so nothing listens there; the
	// broker wait must surface as an error instead of hanging or proceeding.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", "http://"+addr)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err = EnsureCloned(ctx, filepath.Join(t.TempDir(), "repo"), "https://github.com/x/y.git", "")
	if err == nil || !strings.Contains(err.Error(), "wait for egress proxy") {
		t.Fatalf("expected broker wait error, got: %v", err)
	}
}

// stubBrokerHandler serves git smart-HTTP for repositories under projectRoot
// via `git http-backend`, mimicking the gh-broker /git route shape
// (/git/<owner>/<repo>.git/...). The /git prefix is stripped before the
// remaining path is resolved against projectRoot.
func stubBrokerHandler(t *testing.T, projectRoot string) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pathInfo := strings.TrimPrefix(r.URL.Path, "/git")
		contentLength := "0"
		if r.ContentLength > 0 {
			contentLength = strconv.FormatInt(r.ContentLength, 10)
		}
		env := append(os.Environ(),
			"GIT_PROJECT_ROOT="+projectRoot,
			"GIT_HTTP_EXPORT_ALL=1",
			"PATH_INFO="+pathInfo,
			"QUERY_STRING="+r.URL.RawQuery,
			"REQUEST_METHOD="+r.Method,
			"CONTENT_TYPE="+r.Header.Get("Content-Type"),
			"CONTENT_LENGTH="+contentLength,
		)
		if v := r.Header.Get("Git-Protocol"); v != "" {
			env = append(env, "GIT_PROTOCOL_VERSION="+v)
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.RawQuery, "git-upload-pack") {
			env = append(env, "GIT_SERVICE=git-upload-pack")
		}
		cmd := exec.Command("git", "http-backend")
		cmd.Env = env
		cmd.Stdin = r.Body
		// Buffer output: `git http-backend` speaks CGI, so it writes its own
		// header block; Go's ResponseWriter cannot parse that, so relay the
		// headers/body explicitly.
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = os.Stderr
		_ = cmd.Run()
		raw := buf.Bytes()
		idx := bytes.Index(raw, []byte("\r\n\r\n"))
		if idx < 0 {
			t.Logf("git http-backend %s %s: no CGI header block in %d bytes", r.Method, r.URL.Path, len(raw))
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		status := http.StatusOK
		for _, line := range strings.Split(string(raw[:idx]), "\r\n") {
			k, v, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			k, v = strings.TrimSpace(k), strings.TrimSpace(v)
			if strings.EqualFold(k, "Status") {
				if n, cerr := strconv.Atoi(strings.Fields(v)[0]); cerr == nil {
					status = n
				}
				continue
			}
			w.Header().Add(k, v)
		}
		w.WriteHeader(status)
		_, _ = w.Write(raw[idx+4:])
	})
}

func TestEnsureClonedBrokerModeRewritesGitHubURLs(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "gh-called")
	setupBin(t, failingGHBody(marker))

	// Bare repo served by the stub broker: <root>/octo/cats.git, so the
	// broker-mapped URL <base>/git/octo/cats.git resolves via PATH_INFO.
	root := t.TempDir()
	bare := filepath.Join(root, "octo", "cats.git")
	if err := os.MkdirAll(filepath.Dir(bare), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, "", "init", "--bare", "-b", "main", bare)
	seed := t.TempDir()
	runGit(t, seed, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(seed, "hello.txt"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, seed, "add", "hello.txt")
	runGit(t, seed, "commit", "-m", "initial")
	runGit(t, seed, "remote", "add", "origin", "file://"+filepath.ToSlash(bare))
	runGit(t, seed, "push", "origin", "main")

	srv := httptest.NewServer(stubBrokerHandler(t, root))
	defer srv.Close()
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", srv.URL)

	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, "https://github.com/octo/cats.git", ""); err != nil {
		t.Fatalf("EnsureCloned through broker stub: %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("fake gh was invoked in broker mode; must be skipped entirely")
	}
	got, err := os.ReadFile(filepath.Join(dest, "hello.txt"))
	if err != nil || string(got) != "hi\n" {
		t.Fatalf("expected cloned hello.txt via broker, got %q (err=%v)", string(got), err)
	}

	// The insteadOf rewrite must be persisted repo-locally so later plain
	// git push/fetch also ride the broker.
	cfg, err := os.ReadFile(filepath.Join(dest, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	lc := strings.ToLower(string(cfg))
	if !strings.Contains(lc, "insteadof") || !strings.Contains(string(cfg), srv.URL+"/git/") {
		t.Fatalf("expected persisted insteadOf rewrite to %s/git/, got:\n%s", srv.URL, cfg)
	}
	if !strings.Contains(string(cfg), "https://github.com/") {
		t.Fatalf("expected insteadOf value https://github.com/, got:\n%s", cfg)
	}
	if strings.Contains(lc, "git-credential") {
		t.Fatalf("no credential helper may be written in broker mode: %s", cfg)
	}

	// Inspect must report the raw repo identity (octo/cats), not the
	// insteadOf-expanded broker URL: `git remote get-url origin` expands
	// url.insteadOf and would degrade Repo to the bare "cats" segment,
	// silently breaking PR auto-link on every daemon flush.
	st := Inspect(context.Background(), dest)
	if st.Repo != "octo/cats" {
		t.Fatalf("Inspect.Repo = %q, want octo/cats (insteadOf must not leak into repo identity)", st.Repo)
	}
}

func TestEnsureClonedReappliesMissingBrokerRewrite(t *testing.T) {
	setupBin(t, "")
	brokerURL := "http://broker.internal"
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", brokerURL)

	// Simulate a broker-mode clone whose repo-local insteadOf persist failed:
	// a usable .git exists but the rewrite is missing. A later EnsureCloned
	// invocation must converge (re-apply the rewrite) instead of silently
	// leaving pushes to bypass the broker.
	dir := filepath.Join(t.TempDir(), "repo")
	runGit(t, "", "init", "-b", "main", dir)

	// owner/name shorthand must normalize to a GitHub HTTPS URL.
	if err := EnsureCloned(context.Background(), dir, "octo/cats", ""); err != nil {
		t.Fatalf("EnsureCloned with existing .git: %v", err)
	}
	key := "url." + brokerURL + "/git/.insteadOf"
	// Idempotency check helper: read the value back via git config.
	getRewrite := func() (string, error) {
		out, err := exec.Command("git", "-C", dir, "config", "--get", key).Output()
		return strings.TrimSpace(string(out)), err
	}

	// owner/name shorthand must normalize to a GitHub HTTPS URL.
	if err := EnsureCloned(context.Background(), dir, "octo/cats", ""); err != nil {
		t.Fatalf("EnsureCloned with existing .git: %v", err)
	}
	if v, err := getRewrite(); err != nil || v != "https://github.com/" {
		t.Fatalf("insteadOf rewrite not applied, got %q (err=%v)", v, err)
	}

	// Idempotency: drop the rewrite the way a broken persist would have left
	// it, run again, and confirm it converges.
	runGit(t, dir, "config", "--local", "--unset", key)
	if err := EnsureCloned(context.Background(), dir, "octo/cats", ""); err != nil {
		t.Fatalf("EnsureCloned second call: %v", err)
	}
	if v, err := getRewrite(); err != nil || v != "https://github.com/" {
		t.Fatalf("insteadOf rewrite not re-applied on re-run, got %q (err=%v)", v, err)
	}
}

func TestEnsureClonedBrokerRewriteSkippedForNonGitHub(t *testing.T) {
	setupBin(t, "")
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", "http://broker.internal")

	dir := filepath.Join(t.TempDir(), "repo")
	runGit(t, "", "init", "-b", "main", dir)
	uri := gitRepoURL(t) // file:// URL: broker rewrite must NOT apply
	if err := EnsureCloned(context.Background(), dir, uri, ""); err != nil {
		t.Fatalf("EnsureCloned with existing .git: %v", err)
	}
	cfg, err := os.ReadFile(filepath.Join(dir, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(string(cfg)), "insteadof") {
		t.Fatalf("non-GitHub repo must not get an insteadOf rewrite: %s", cfg)
	}
}

func TestEnsureClonedChecksOutBranch(t *testing.T) {
	setupBin(t, "")

	src := t.TempDir()
	runGit(t, src, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(src, "f.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, src, "add", "f.txt")
	runGit(t, src, "commit", "-m", "initial")
	runGit(t, src, "checkout", "-b", "feat")
	if err := os.WriteFile(filepath.Join(src, "f.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, src, "commit", "-am", "feat")
	runGit(t, src, "checkout", "main")

	uri := "file://" + filepath.ToSlash(src)
	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, uri, "feat"); err != nil {
		t.Fatalf("EnsureCloned: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "f.txt"))
	if err != nil || string(got) != "v2\n" {
		t.Fatalf("expected feat branch content, got %q (err=%v)", string(got), err)
	}
}
