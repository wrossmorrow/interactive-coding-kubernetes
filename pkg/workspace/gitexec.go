package workspace

import (
	"context"
	"os"
	"os/exec"
	"slices"
	"strings"
)

// `pi` and `pi-sessiond` share UID 1000 inside the agent container, so a
// prompt-injected agent can rewrite the workspace's .git/config, .gitattributes,
// hook files, or anything under $HOME (e.g. ~/.gitconfig, ~/.ssh/config)
// between the moment pi-sessiond observes the repo and the moment it runs its
// own git commands. Every git subprocess in this package must therefore be
// hardened against in-run config/env injection (parity with github-agent-runner
// EGR-13b; see github-agent-runner/pkg/review/gitops.go).

// gitNeutralizeFlags is the package-wide neutralizing `-c key=value` flag
// prefix, applied immediately after `git`, on every hardened git subprocess.
// It neutralizes the config-driven code-execution vectors an in-run agent can
// plant in .git/config:
//
//   - core.hooksPath: fires planted post-checkout/checkout hooks on
//     RestoreBundle's checkout (and any hook-bearing operation);
//   - core.fsmonitor=false: fires on `git status` in Inspect/SaveBundle
//     (note the literal `false`, not an empty value);
//   - diff.external=: fires on `git diff --binary` in SaveBundle;
//   - core.pager/core.editor/core.askpass=: suppress pager/interactive/auth
//     helper invocations;
//   - protocol.ext.allow=never: blocks ext:: transport helpers.
//
// credential.helper= is appended on top (gitNeutralizeFlags) for
// local/bundle/inspect/broker-mode calls. The --no-ext-diff --no-textconv
// splice on diff subcommands (see SaveBundle) additionally neutralizes
// arbitrary diff.<driver>.textconv drivers.
//
// Accepted residual: `filter.<driver>.clean/.smudge` (paired with a planted
// .gitattributes) can still fire on checkout/status — git has no global `-c`
// flag to disable arbitrary filter.<driver>.* entries, and the agent shares
// UID 1000, so this vector stays open. The --no-ext-diff/--no-textconv splice
// covers the diff.<driver>.textconv subset only.
var gitBaseNeutralizeFlags = []string{
	"-c", "core.hooksPath=/dev/null",
	"-c", "core.fsmonitor=false",
	"-c", "core.pager=cat",
	"-c", "core.editor=true",
	"-c", "core.askpass=",
	"-c", "protocol.ext.allow=never",
	"-c", "diff.external=",
}

// gitNeutralizeFlags is gitBaseNeutralizeFlags plus credential.helper=, used
// on all local/bundle/inspect/broker-mode git calls.
var gitNeutralizeFlags = append(slices.Clone(gitBaseNeutralizeFlags), "-c", "credential.helper=")

// gitNeutralizeFlagsAllowCredentialHelper is gitBaseNeutralizeFlags without
// credential.helper=, for the legacy non-broker `git clone` path only:
// images/sandbox/Dockerfile bakes
// `credential.https://github.com.helper = '!/usr/local/bin/gh auth git-credential'`
// into the system /etc/gitconfig for legacy mode, and neutralizing
// credential.helper there would break authentication. `gh repo clone` takes
// no `-c` flags at all (only its env is scrubbed — see gitHardenedEnv).
var gitNeutralizeFlagsAllowCredentialHelper = gitBaseNeutralizeFlags

// gitHardenedEnv returns a scrubbed copy of the process environment for a git
// subprocess: every GIT_*-prefixed variable (GIT_CONFIG_PARAMETERS,
// GIT_CONFIG_COUNT/KEY/VALUE, GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE,
// GIT_OBJECT_DIRECTORY, GIT_EXTERNAL_DIFF, GIT_ASKPASS, GIT_EXEC_PATH,
// GIT_TEMPLATE_DIR, GIT_SSH*, GIT_PROXY_COMMAND, GIT_SSL_*, GIT_PAGER,
// GIT_TRACE*, …) plus SSH_ASKPASS and PAGER are stripped — an in-run agent
// that can plant these env vars can otherwise inject config or command
// execution — and a hardened base env is appended so a planted ~/.gitconfig,
// $XDG_CONFIG_HOME/git/config, or ~/.ssh/config (all writable by the agent,
// which shares $HOME) cannot be read:
//
//   - GIT_CONFIG_GLOBAL=/dev/null ignores the user config;
//   - GIT_SSH_COMMAND=ssh -F /dev/null ignores ~/.ssh/config;
//   - GIT_TERMINAL_PROMPT=0 never blocks on credential prompts.
//
// GIT_CONFIG_NOSYSTEM=1 is appended unless allowSystemConfig is set: the
// legacy non-broker clone paths must keep reading the system /etc/gitconfig
// gh credential helper (see gitNeutralizeFlagsAllowCredentialHelper). The
// scrub is per-subprocess (cmd.Env only); in-process reads of
// AGENTRUNNER_GH_BROKER_URL via os.Getenv are untouched.
func gitHardenedEnv(allowSystemConfig bool) []string {
	env := make([]string, 0, 32)
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "GIT_") || k == "SSH_ASKPASS" || k == "PAGER" {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_SSH_COMMAND=ssh -F /dev/null",
	)
	if !allowSystemConfig {
		env = append(env, "GIT_CONFIG_NOSYSTEM=1")
	}
	return env
}

// gitArgsFor builds the full argv tail for a git subprocess rooted at dir:
// `-C dir`, then the neutralizing flag prefix, then the subcommand args.
func gitArgsFor(dir string, flags, args []string) []string {
	full := make([]string, 0, 2+len(flags)+len(args))
	full = append(full, "-C", dir)
	full = append(full, flags...)
	return append(full, args...)
}

// newGitCmd builds an exec.Cmd for `git args...` with the hardened env. The
// caller owns flag/argv construction (gitArgsFor for repo-rooted calls; plain
// flag+arg concatenation for `git clone`, which takes no -C dir).
func newGitCmd(ctx context.Context, args []string, allowSystemConfig bool) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = gitHardenedEnv(allowSystemConfig)
	return cmd
}
