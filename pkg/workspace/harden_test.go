package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// plantHookScript creates a hooks directory containing an executable hook
// named `hookName` whose body touches the returned sentinel file. Returns the
// hooks directory, the hook script path, and the sentinel path.
func plantHookScript(t *testing.T, hookName string) (hooksDir, script, sentinel string) {
	t.Helper()
	hooksDir = t.TempDir()
	sentinel = filepath.Join(t.TempDir(), "sentinel")
	script = filepath.Join(hooksDir, hookName)
	body := "#!/bin/sh\ntouch " + sentinel + "\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return hooksDir, script, sentinel
}

func requireNoSentinel(t *testing.T, sentinel, what string) {
	t.Helper()
	if _, err := os.Stat(sentinel); err == nil {
		t.Fatalf("%s: planted hook/env executed (sentinel created): %s", what, sentinel)
	}
}

// bundleWithCommits builds a workspace bundle from a src repo whose HEAD is
// on a "feat" branch one commit ahead of main (so RestoreBundle must
// fetch + checkout, which is the hook-firing operation).
func bundleWithCommits(t *testing.T) []byte {
	t.Helper()
	src := t.TempDir()
	runGit(t, src, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(src, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, src, "add", "hello.txt")
	runGit(t, src, "commit", "-m", "initial")
	runGit(t, src, "checkout", "-b", "feat")
	if err := os.WriteFile(filepath.Join(src, "hello.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, src, "commit", "-am", "feat")
	bundle, _, err := SaveBundle(context.Background(), src)
	if err != nil {
		t.Fatal(err)
	}
	if len(bundle) == 0 {
		t.Fatal("expected non-empty bundle")
	}
	return bundle
}

// TestGitCallsIgnorePlantedHooks pins core.hooksPath=/dev/null on the
// checkout-bearing paths (RestoreBundle, EnsureCloned's existing-.git path)
// and the read-only paths (Inspect, SaveBundle).
func TestGitCallsIgnorePlantedHooks(t *testing.T) {
	ctx := context.Background()
	bundle := bundleWithCommits(t)

	dst := t.TempDir()
	runGit(t, dst, "init", "-b", "main")
	hooksDir, _, sentinel := plantHookScript(t, "post-checkout")
	runGit(t, dst, "config", "--local", "core.hooksPath", hooksDir)

	// RestoreBundle: fetch + checkout must not fire the planted hook.
	if err := RestoreBundle(ctx, dst, bundle); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "hello.txt"))
	if err != nil || string(got) != "v2\n" {
		t.Fatalf("hello.txt = %q (err=%v), want v2", string(got), err)
	}
	requireNoSentinel(t, sentinel, "RestoreBundle")

	// Inspect / SaveBundle on the repo must also succeed with no hook run.
	if st := Inspect(ctx, dst); st.Branch != "feat" || st.HeadSHA == "" {
		t.Fatalf("Inspect = %+v, want branch feat", st)
	}
	if _, _, err := SaveBundle(ctx, dst); err != nil {
		t.Fatalf("SaveBundle: %v", err)
	}
	requireNoSentinel(t, sentinel, "Inspect/SaveBundle")

	// EnsureCloned on an existing .git must converge without firing hooks.
	if err := EnsureCloned(ctx, dst, "file:///nonexistent/repo.git", ""); err != nil {
		t.Fatalf("EnsureCloned with existing .git: %v", err)
	}
	requireNoSentinel(t, sentinel, "EnsureCloned")
}

// TestGitCallsIgnorePoisonedDiffAndFsmonitor pins core.fsmonitor=false and
// diff.external= on the status/diff-bearing paths (Inspect, SaveBundle).
func TestGitCallsIgnorePoisonedDiffAndFsmonitor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	runGit(t, dir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "hello.txt")
	runGit(t, dir, "commit", "-m", "initial")
	st := Inspect(ctx, dir)

	// Poison .git/config: fsmonitor fires on `git status`, diff.external
	// fires on `git diff --binary`.
	_, _, fsSentinel := plantHookScript(t, "fsmonitor")
	_, _, diffSentinel := plantHookScript(t, "diff-external")
	fsScript := filepath.Join(t.TempDir(), "fsmonitor-script")
	if err := os.WriteFile(fsScript, []byte("#!/bin/sh\ntouch "+fsSentinel+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "config", "--local", "core.fsmonitor", fsScript)
	runGit(t, dir, "config", "--local", "diff.external", "touch "+diffSentinel)

	// Make the repo dirty so SaveBundle exercises the diff path.
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	got := Inspect(ctx, dir)
	if !got.Dirty || got.Branch != "main" || got.HeadSHA == "" || got.HeadSHA != st.HeadSHA {
		t.Fatalf("Inspect = %+v (want %+v), want dirty + same branch/SHA", got, st)
	}
	bundle, bst, err := SaveBundle(ctx, dir)
	if err != nil {
		t.Fatalf("SaveBundle: %v", err)
	}
	if len(bundle) == 0 || !bst.Dirty {
		t.Fatalf("expected bundle with dirty state, got %d bytes, state %+v", len(bundle), bst)
	}
	requireNoSentinel(t, fsSentinel, "fsmonitor")
	requireNoSentinel(t, diffSentinel, "diff.external")
}

// TestSaveBundleSkipsTextconvDriver pins the --no-ext-diff --no-textconv
// splice: a diff.<driver>.textconv driver wired through .gitattributes must
// not execute, and staged/unstaged patches must still be captured.
func TestSaveBundleSkipsTextconvDriver(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".gitattributes"), []byte("*.txt diff=poison\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "staged.txt"), []byte("s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "unstaged.txt"), []byte("u1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "init", "-b", "main")
	runGit(t, dir, "add", ".gitattributes", "staged.txt", "unstaged.txt")
	runGit(t, dir, "commit", "-m", "initial")

	_, _, sentinel := plantHookScript(t, "textconv")
	runGit(t, dir, "config", "--local", "diff.poison.textconv", "touch "+sentinel)

	// Stage one change, leave another unstaged: SaveBundle runs both
	// `diff --cached` and `diff` with the planted textconv driver active.
	if err := os.WriteFile(filepath.Join(dir, "staged.txt"), []byte("s2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "staged.txt")
	if err := os.WriteFile(filepath.Join(dir, "unstaged.txt"), []byte("u2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	bundle, st, err := SaveBundle(ctx, dir)
	if err != nil {
		t.Fatalf("SaveBundle: %v", err)
	}
	if len(bundle) == 0 || !st.Dirty {
		t.Fatalf("expected non-empty bundle with dirty state, got %d bytes %+v", len(bundle), st)
	}
	names := listBundleMembers(t, bundle)
	if !names["staged.patch"] || !names["unstaged.patch"] {
		t.Fatalf("expected staged+unstaged patches in bundle, members: %v", names)
	}
	requireNoSentinel(t, sentinel, "textconv")
}

// listBundleMembers decompresses a workspace bundle and returns the set of
// tar member names present.
func listBundleMembers(t *testing.T, bundle []byte) map[string]bool {
	t.Helper()
	gr, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gr.Close() }()
	tr := tar.NewReader(gr)
	names := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names[hdr.Name] = true
	}
	return names
}

// TestGitCallsIgnorePlantedGlobalGitconfig pins GIT_CONFIG_GLOBAL=/dev/null:
// a planted ~/.gitconfig (writable by the agent, which shares $HOME) with
// core.hooksPath and diff.external must be ignored.
func TestGitCallsIgnorePlantedGlobalGitconfig(t *testing.T) {
	ctx := context.Background()
	bundle := bundleWithCommits(t)

	_, _, sentinel := plantHookScript(t, "post-checkout")
	hooksDir, _, _ := plantHookScript(t, "post-checkout")
	gitconfig := "[core]\n\thooksPath = " + hooksDir + "\n[diff]\n\texternal = touch " + sentinel + "\n"
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".gitconfig"), []byte(gitconfig), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)

	dst := t.TempDir()
	runGit(t, dst, "init", "-b", "main")
	if err := RestoreBundle(ctx, dst, bundle); err != nil {
		t.Fatalf("RestoreBundle: %v", err)
	}
	requireNoSentinel(t, sentinel, "RestoreBundle with planted ~/.gitconfig")

	// Dirty repo → SaveBundle exercises diff.external from the global config.
	if err := os.WriteFile(filepath.Join(dst, "hello.txt"), []byte("v3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := SaveBundle(ctx, dst); err != nil {
		t.Fatalf("SaveBundle: %v", err)
	}
	requireNoSentinel(t, sentinel, "SaveBundle with planted ~/.gitconfig")
}

// TestGitCallsIgnoreGITEnvInjection pins the per-subprocess GIT_* env scrub:
// planted GIT_CONFIG_COUNT/KEY/VALUE (core.fsmonitor) and a hijacking GIT_DIR
// must not reach any git subprocess.
func TestGitCallsIgnoreGITEnvInjection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	runGit(t, dir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, dir, "add", "hello.txt")
	runGit(t, dir, "commit", "-m", "initial")
	want := Inspect(ctx, dir)
	if want.Branch != "main" || want.HeadSHA == "" {
		t.Fatalf("setup Inspect = %+v", want)
	}

	// Planted injection: fsmonitor via GIT_CONFIG_COUNT, and GIT_DIR/GIT_WORK_TREE
	// hijacking the repo identity toward a decoy.
	_, script, sentinel := plantHookScript(t, "fsmonitor")
	decoy := t.TempDir()
	runGit(t, decoy, "init", "-b", "decoy-branch")
	runGit(t, decoy, "commit", "--allow-empty", "-m", "decoy")
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.fsmonitor")
	t.Setenv("GIT_CONFIG_VALUE_0", script)
	t.Setenv("GIT_DIR", filepath.Join(decoy, ".git"))
	t.Setenv("GIT_WORK_TREE", decoy)

	got := Inspect(ctx, dir)
	if got.Branch != "main" || got.HeadSHA != want.HeadSHA || got.Dirty {
		t.Fatalf("Inspect = %+v, want the real repo (%+v), not the GIT_DIR decoy", got, want)
	}
	if _, _, err := SaveBundle(ctx, dir); err != nil {
		t.Fatalf("SaveBundle: %v", err)
	}
	requireNoSentinel(t, sentinel, "GIT_CONFIG_COUNT injection")
}

// TestBrokerRewriteSurvivesHardening verifies the persisted broker insteadOf
// rewrite still applies to git operations after hardening, and Inspect keeps
// reporting owner/repo (not the rewritten broker URL).
func TestBrokerRewriteSurvivesHardening(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "gh-called")
	setupBin(t, failingGHBody(marker))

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
	t.Cleanup(srv.Close)
	t.Setenv("AGENTRUNNER_GH_BROKER_URL", srv.URL)

	dest := filepath.Join(t.TempDir(), "repo")
	if err := EnsureCloned(context.Background(), dest, "https://github.com/octo/cats.git", ""); err != nil {
		t.Fatalf("EnsureCloned through broker stub: %v", err)
	}

	// Hardened git fetch rides the persisted insteadOf rewrite to the broker:
	// without the rewrite it would dial https://github.com/octo/cats.git
	// directly and fail.
	if err := gitRun(context.Background(), dest, "fetch", "origin", "main"); err != nil {
		t.Fatalf("hardened fetch through broker insteadOf rewrite: %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("fake gh was invoked in broker mode; must be skipped entirely")
	}

	st := Inspect(context.Background(), dest)
	if st.Repo != "octo/cats" {
		t.Fatalf("Inspect.Repo = %q, want octo/cats", st.Repo)
	}
}
