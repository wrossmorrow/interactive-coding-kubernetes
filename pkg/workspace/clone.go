package workspace

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	// proxyWaitCap bounds how long we wait for a configured egress proxy to
	// accept TCP connections before giving up (the probe-based startup gate in
	// pkg/k8s/render.go normally covers this; this is defense-in-depth).
	proxyWaitCap = 10 * time.Second
	// proxyDialTimeout bounds a single TCP dial attempt against the proxy.
	proxyDialTimeout = 250 * time.Millisecond
	// proxyRetryBackoff pauses between failed proxy dials so waitForProxy
	// does not busy-spin at 100% CPU while the proxy is still starting.
	proxyRetryBackoff = 50 * time.Millisecond
	// maxCloneAttempts bounds retries of a plain `git clone` that fails with a
	// transient connection error (e.g. proxy not up yet).
	maxCloneAttempts = 3
)

// EnsureCloned clones repo (owner/name) into dir when dir does not yet contain
// a .git directory. It prefers `gh repo clone` (which automatically picks up
// the github-auth sidecar token via the gh shim) and configures git auth via
// `gh auth setup-git` so subsequent `git push` / `git fetch` calls work out of
// the box. When `gh` is missing or fails (e.g. planner/analyst sandboxes omit
// the github-auth sidecar, so no token exists), it falls back to plain
// `git clone` over HTTPS: public repos clone anonymously through the
// envoy sidecar, but private repos still fail without credentials.
// When AGENTRUNNER_GH_BROKER_URL is set (broker-mode agent containers), gh
// repo clone and the gh credential helper are both rejected by the shim, so
// cloning instead rides the gh-broker git smart-HTTP endpoint via an insteadOf
// rewrite (see EGR-15b). If branch is non-empty and exists on origin, it
// checks it out.
func EnsureCloned(ctx context.Context, dir, repo, branch string) error {
	repo = strings.TrimSpace(repo)
	if dir == "" || repo == "" {
		return nil
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
		// Idempotent convergence: an earlier run may have cloned successfully
		// but failed to persist the broker insteadOf rewrite (pi-sessiond only
		// logs that error). Re-apply it here so later `git push` / `git fetch`
		// cannot silently bypass the broker for the life of the session.
		return ensureBrokerRewrite(ctx, dir, repo)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create workdir %s: %w", dir, err)
	}

	// Normalize the clone URL: owner/name shorthand becomes the GitHub HTTPS URL.
	cloneURL := normalizeCloneURL(repo)

	// Broker mode: AGENTRUNNER_GH_BROKER_URL is set only in broker-mode agent
	// containers (gh-broker + the dual-mode gh shim). The shim rejects
	// `gh repo clone` and `gh auth git-credential` there, so skip the gh path
	// entirely and clone through the broker's git smart-HTTP endpoint instead.
	brokerURL := strings.TrimSpace(os.Getenv("AGENTRUNNER_GH_BROKER_URL"))
	brokerMode := brokerURL != ""

	// Defense-in-depth for the sidecar startup-probe gate: if an http(s) proxy
	// is configured for this URL, wait for it to accept TCP before cloning so
	// `git clone` does not race the proxy sidecar's bind (which leaves /work/repo empty).
	// In broker mode the wait targets the broker listener instead (it binds
	// only after its first token mint). No-op when neither applies.
	waitTarget := proxyForURL(cloneURL)
	if brokerMode {
		waitTarget = brokerURL
	}
	if err := waitForProxy(ctx, waitTarget); err != nil {
		return fmt.Errorf("wait for egress proxy: %w", err)
	}

	var ghErr error
	if !brokerMode {
		if ghPath, err := exec.LookPath("gh"); err == nil {
			cmd := exec.CommandContext(ctx, ghPath, "repo", "clone", repo, dir)
			// Legacy non-broker path: gh spawns git internally and takes no -c
			// flags, so only the env is scrubbed; GIT_CONFIG_NOSYSTEM must stay
			// unset here so the /etc/gitconfig gh credential helper applies.
			cmd.Env = gitHardenedEnv(true)
			if out, cerr := cmd.CombinedOutput(); cerr == nil {
				// Configure repo-local git credential helper to invoke the gh wrapper on PATH
				// (e.g. /usr/local/bin/gh) rather than `gh auth setup-git` (which resolves
				// os.Executable() to /usr/local/lib/gh/gh and bypasses the /tokens/token shim)
				// without mutating the caller's global ~/.gitconfig in local dev mode.
				helper := "!" + ghPath + " auth git-credential"
				if err := gitRun(ctx, dir, "config", "--local", "--add", "credential.https://github.com.helper", ""); err != nil {
					return fmt.Errorf("reset git credential helper: %w", err)
				}
				if err := gitRun(ctx, dir, "config", "--local", "--add", "credential.https://github.com.helper", helper); err != nil {
					return fmt.Errorf("configure git credential helper: %w", err)
				}
				return checkoutBranch(ctx, dir, branch)
			} else {
				ghErr = fmt.Errorf("gh repo clone %s: %w: %s", repo, cerr, strings.TrimSpace(string(out)))
			}
		}
	}

	// Broker-mode rewrite: only for GitHub HTTPS URLs. The rewrite maps
	// https://github.com/ -> <brokerURL>/git so the clone (and every later
	// git push/fetch, once persisted locally) rides the broker. The trailing
	// slash in `url.<base>/.insteadOf` is load-bearing: git splits section
	// variables on the last dot, so the subsection parses as `<base>/` and
	// the rewrite lands on <base>/octo/cats rather than <base>octo/cats.
	var brokerGitBase string
	cloneArgs := []string{"clone", cloneURL, dir}
	if brokerMode && isGitHubHTTPS(cloneURL) {
		brokerGitBase = strings.TrimRight(brokerURL, "/") + "/git"
		cloneArgs = []string{"-c", "url." + brokerGitBase + "/.insteadOf=https://github.com/", "clone", cloneURL, dir}
	}

	// Fall back to plain `git clone` over HTTPS (public repos clone
	// anonymously). Private repos will still fail without credentials.
	// Retry transient connection errors (e.g. proxy not up yet) while no .git
	// exists, cleaning up partial clone state between attempts.
	var lastErr error
	var lastOut string
	for attempt := 0; attempt < maxCloneAttempts; attempt++ {

		if attempt > 0 {
			if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
				// A .git exists: never touch dir again.
				break
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				break
			}
			// Remove partial clone state (safe only when .git is absent).
			if err := os.RemoveAll(dir); err != nil {
				return fmt.Errorf("remove partial clone %s: %w", dir, err)
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("recreate workdir %s: %w", dir, err)
			}
		}
		// Hardened clone. Broker mode rides the neutralizing -c prefix
		// (including credential.helper=) with GIT_CONFIG_NOSYSTEM=1. The
		// legacy non-broker path keeps the /etc/gitconfig gh credential
		// helper readable: omit credential.helper= from the -c prefix and
		// GIT_CONFIG_NOSYSTEM from the env (see gitexec.go). Broker-mode
		// cloneArgs already carry their own -c insteadOf flag; hardening
		// flags target different keys, so they compose.
		cloneFlags := gitNeutralizeFlagsAllowCredentialHelper
		allowSystemConfig := true
		if brokerMode {
			cloneFlags = gitNeutralizeFlags
			allowSystemConfig = false
		}
		cmd := newGitCmd(ctx, append(append([]string{}, cloneFlags...), cloneArgs...), allowSystemConfig)
		out, cerr := cmd.CombinedOutput()
		if cerr == nil {
			// Persist the rewrite repo-locally so later plain
			// `git push` / `git fetch` from the agent also ride the broker.
			// If this fails, the error propagates but the next EnsureCloned
			// invocation re-applies the rewrite (see ensureBrokerRewrite),
			// so a failed persist cannot silently disable broker transport.
			if err := ensureBrokerRewrite(ctx, dir, repo); err != nil {
				return fmt.Errorf("persist broker insteadOf rewrite: %w", err)
			}
			return checkoutBranch(ctx, dir, branch)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("git clone %s: %w: %s (gh fallback: %v)", cloneURL, ctxErr, strings.TrimSpace(string(out)), ghErr)
		}
		// Record the failure before the transient check so non-transient errors
		// (e.g. repository not found) do not lose git's stderr.
		lastErr, lastOut = cerr, strings.TrimSpace(string(out))
		if !isTransientCloneError(string(out)) {
			break
		}
	}
	if ghErr != nil {
		return fmt.Errorf("git clone %s: %w: %s (gh fallback: %v)", cloneURL, lastErr, lastOut, ghErr)
	}
	return fmt.Errorf("git clone %s: %w: %s", cloneURL, lastErr, lastOut)
}

// normalizeCloneURL expands the owner/name shorthand to the GitHub HTTPS URL.
func normalizeCloneURL(repo string) string {
	if !strings.Contains(repo, "://") && !strings.HasPrefix(repo, "git@") {
		return "https://github.com/" + strings.TrimPrefix(repo, "/") + ".git"
	}
	return repo
}

// ensureBrokerRewrite ensures the repo-local insteadOf rewrite exists in
// broker mode, so subsequent plain `git push` / `git fetch` from the agent
// also ride the broker. Idempotent and a no-op when broker mode is off or
// the repo is not a GitHub HTTPS URL. Returning an error when the rewrite
// cannot be persisted signals the failure to the caller while the repo
// stays usable; the next invocation converges again.
func ensureBrokerRewrite(ctx context.Context, dir, repo string) error {
	brokerURL := strings.TrimSpace(os.Getenv("AGENTRUNNER_GH_BROKER_URL"))
	if brokerURL == "" {
		return nil
	}
	if !isGitHubHTTPS(normalizeCloneURL(repo)) {
		return nil
	}
	key := "url." + strings.TrimRight(brokerURL, "/") + "/git/.insteadOf"
	if out, err := gitRawOut(ctx, dir, "config", "--get", key); err == nil &&
		strings.TrimSpace(string(out)) == "https://github.com/" {
		return nil
	}
	return gitRun(ctx, dir, "config", "--local", key, "https://github.com/")
}

// isGitHubHTTPS reports whether repoURL is a GitHub HTTPS URL (the only URLs
// the broker git transport rewrites).
func isGitHubHTTPS(repoURL string) bool {
	u, err := url.Parse(repoURL)
	if err != nil {
		return false
	}
	return u.Scheme == "https" && strings.EqualFold(u.Hostname(), "github.com")
}

// isTransientCloneError reports whether git clone output indicates a transient
// connection failure (e.g. egress proxy not yet listening) worth retrying.
func isTransientCloneError(out string) bool {
	l := strings.ToLower(out)
	return strings.Contains(l, "couldn't connect to server") ||
		strings.Contains(l, "connection refused") ||
		strings.Contains(l, "failed to connect to")
}

// proxyForURL returns the proxy URL that applies to repoURL based on the
// environment (HTTPS_PROXY/https_proxy for https, HTTP_PROXY/http_proxy for
// http), or "" when no proxy applies or the host is excluded via NO_PROXY.
func proxyForURL(repoURL string) string {
	u, err := url.Parse(repoURL)
	if err != nil {
		return ""
	}
	var proxy string
	switch u.Scheme {
	case "https":
		proxy = firstEnv("HTTPS_PROXY", "https_proxy")
	case "http":
		proxy = firstEnv("HTTP_PROXY", "http_proxy")
	default:
		return ""
	}
	if proxy == "" {
		return ""
	}
	if noProxyExcludes(proxy, u.Hostname()) {
		return ""
	}
	return proxy
}

func firstEnv(names ...string) string {
	for _, n := range names {
		if v := os.Getenv(n); v != "" {
			return v
		}
	}
	return ""
}

// noProxyExcludes reports whether host matches the NO_PROXY/no_proxy list.
func noProxyExcludes(proxy, host string) bool {
	noProxy := firstEnv("NO_PROXY", "no_proxy")
	if noProxy == "" {
		return false
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, entry := range strings.Split(noProxy, ",") {
		entry = strings.ToLower(strings.TrimSpace(entry))
		if entry == "" {
			continue
		}
		if entry == "*" {
			return true
		}
		entry = strings.TrimPrefix(entry, ".")
		if host == entry || strings.HasSuffix(host, "."+entry) {
			return true
		}
	}
	return false
}

// waitForProxy waits until the host:port of proxyURL accepts a TCP connection.
// It is a no-op when proxyURL is empty. The wait is bounded by ctx and by
// proxyWaitCap.
func waitForProxy(ctx context.Context, proxyURL string) error {
	if proxyURL == "" {
		return nil
	}
	addr, err := proxyAddr(proxyURL)
	if err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, proxyWaitCap)
	defer cancel()
	var lastErr error
	for {
		conn, derr := (&net.Dialer{Timeout: proxyDialTimeout}).DialContext(waitCtx, "tcp", addr)
		if derr == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = derr
		if waitCtx.Err() != nil {
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return fmt.Errorf("proxy %s not reachable within %s: %w", addr, proxyWaitCap, lastErr)
			}
			return waitCtx.Err()
		}
		// Pause between attempts (bounded by the wait context so cancellation
		// remains responsive) to avoid busy-looping while the proxy is down.
		select {
		case <-time.After(proxyRetryBackoff):
		case <-waitCtx.Done():
		}
	}
}

// proxyAddr extracts a dialable host:port from a proxy URL such as
// "http://127.0.0.1:3128".
func proxyAddr(proxyURL string) (string, error) {
	u, err := url.Parse(proxyURL)
	if err != nil {
		return "", fmt.Errorf("parse proxy %q: %w", proxyURL, err)
	}
	host := u.Hostname()
	if host == "" {
		return "", fmt.Errorf("parse proxy %q: missing host", proxyURL)
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(host, port), nil
}

func checkoutBranch(ctx context.Context, dir, branch string) error {
	branch = strings.TrimSpace(branch)
	if branch != "" {
		if err := gitRun(ctx, dir, "checkout", branch); err != nil {
			// Branch may not exist on origin yet (e.g. only in workspace.bundle); ignore.
			_ = err
		}
	}
	return nil
}
