package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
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
