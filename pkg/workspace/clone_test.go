package workspace

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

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
	// Re-put a gh script that proxies to real git and asserts gh ran.
	bin := os.Getenv("PATH") // t.Setenv value
	script := filepath.Join(bin, "gh")
	content := "#!/bin/sh\n" +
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
