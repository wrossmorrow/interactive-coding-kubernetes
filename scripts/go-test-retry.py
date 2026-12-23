#!/usr/bin/env python3
"""Run Go tests with targeted single retry for likely flaky tests.

Runs `go test -json -race -shuffle=on -count=1 -timeout 2m ./...` and streams
all Output events to stdout. When the initial run fails:
  - Never retries if `WARNING: DATA RACE` is detected.
  - Never retries if any failed package has zero failed `Test` events
    (compile/build/TestMain/package-level failure).
  - Never retries if more than MAX_FLAKE_RETRIES (default 3) top-level
    (package, test) pairs failed.
  - Otherwise reruns each failed top-level test once with
    `go test -race -count=1 -timeout 2m <pkg> -run '^<escaped>$'`.
  - If all retries pass, emits GitHub Actions `::warning::` annotations,
    appends a Markdown table to GITHUB_STEP_SUMMARY (when set), writes
    `flaky_count` and sanitized `flaky_summary` to GITHUB_OUTPUT (when set),
    and exits 0.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import subprocess
import sys
from collections import OrderedDict

DEFAULT_MAX_RETRIES = 3
MAX_SNIPPET_LEN = 200
SHUFFLE_RE = re.compile(r"-test\.shuffle\s+(\d+)")
DATA_RACE_MARKER = "WARNING: DATA RACE"
PRIORITY_SNIPPET_RE = re.compile(
    r"_test\.go:\d+:|error:|fail|timeout|expected|want\b|panic:",
    re.IGNORECASE,
)
CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]+")


def is_boilerplate(line: str) -> bool:
    stripped = line.strip()
    if not stripped:
        return True
    prefixes = (
        "=== RUN",
        "=== PAUSE",
        "=== CONT",
        "--- PASS:",
        "--- SKIP:",
        "--- FAIL:",
        "PASS",
        "FAIL",
        "ok\t",
        "ok  ",
        "?   ",
        "-test.shuffle",
    )
    return stripped.startswith(prefixes)


def sanitize_text(text: str, limit: int = MAX_SNIPPET_LEN) -> str:
    cleaned = CONTROL_RE.sub(" ", text)
    cleaned = " ".join(cleaned.split())
    if len(cleaned) > limit:
        cleaned = cleaned[: limit - 3] + "..."
    return cleaned


def sanitize_cell(text: str, limit: int = MAX_SNIPPET_LEN) -> str:
    return sanitize_text(text, limit=limit).replace("|", r"\|")


def parse_max_retries() -> int:
    raw = os.environ.get("MAX_FLAKE_RETRIES", str(DEFAULT_MAX_RETRIES)).strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_RETRIES
    return max(0, value)


def record_snippet(
    snippets: dict[tuple[str, str], str],
    fallback_snippets: dict[tuple[str, str], str],
    key: tuple[str, str],
    text: str,
) -> None:
    for raw_line in text.splitlines():
        if is_boilerplate(raw_line):
            continue
        if key not in fallback_snippets:
            fallback_snippets[key] = raw_line
        if key not in snippets and PRIORITY_SNIPPET_RE.search(raw_line):
            snippets[key] = raw_line


def choose_leaf_tests(failed_tests: list[tuple[str, str]]) -> list[tuple[str, str]]:
    by_pkg: dict[str, set[str]] = {}
    for pkg, test in failed_tests:
        by_pkg.setdefault(pkg, set()).add(test)
    leaves: list[tuple[str, str]] = []
    for pkg, test in failed_tests:
        prefix = test + "/"
        if not any(other.startswith(prefix) for other in by_pkg[pkg]):
            leaves.append((pkg, test))
    return leaves


def write_github_output(path: str, count: int, summary: str) -> None:
    delim = f"EOF_{secrets.token_hex(12)}"
    while delim in summary:
        delim = f"EOF_{secrets.token_hex(12)}"
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(f"flaky_count={count}\n")
        fh.write(f"flaky_summary<<{delim}\n{summary}\n{delim}\n")


def append_step_summary(path: str, table: str) -> None:
    with open(path, "a", encoding="utf-8") as fh:
        fh.write("\n### Potential flaky Go tests (passed on retry)\n\n")
        fh.write(table)
        fh.write("\n")


def run_initial(go_bin: str) -> dict:
    cmd = [go_bin, "test", "-json", "-race", "-shuffle=on", "-count=1", "-timeout", "2m", "./..."]
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert proc.stdout is not None

    saw_data_race = False
    default_seed = ""
    pkg_seeds: dict[str, str] = {}
    failed_pkgs: list[str] = []
    failed_pkgs_set: set[str] = set()
    failed_tests: list[tuple[str, str]] = []
    failed_tests_set: set[tuple[str, str]] = set()
    snippets: dict[tuple[str, str], str] = {}
    fallback_snippets: dict[tuple[str, str], str] = {}

    for raw_line in proc.stdout:
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            event = json.loads(stripped)
        except json.JSONDecodeError:
            sys.stdout.write(raw_line)
            sys.stdout.flush()
            if DATA_RACE_MARKER in raw_line:
                saw_data_race = True
            match = SHUFFLE_RE.search(raw_line)
            if match and not default_seed:
                default_seed = match.group(1)
            continue

        if not isinstance(event, dict):
            sys.stdout.write(raw_line)
            sys.stdout.flush()
            continue

        action = event.get("Action")
        pkg = event.get("Package") or ""
        test = event.get("Test") or ""
        output = event.get("Output") or ""

        if action == "output" and output:
            sys.stdout.write(output)
            sys.stdout.flush()
            if DATA_RACE_MARKER in output:
                saw_data_race = True
            match = SHUFFLE_RE.search(output)
            if match:
                seed = match.group(1)
                if not default_seed:
                    default_seed = seed
                if pkg and pkg not in pkg_seeds:
                    pkg_seeds[pkg] = seed
            if pkg and test:
                record_snippet(snippets, fallback_snippets, (pkg, test), output)
        elif action == "fail":
            if pkg and test:
                key = (pkg, test)
                if key not in failed_tests_set:
                    failed_tests_set.add(key)
                    failed_tests.append(key)
            elif pkg and pkg not in failed_pkgs_set:
                failed_pkgs_set.add(pkg)
                failed_pkgs.append(pkg)

    rc = proc.wait()
    return {
        "rc": rc,
        "saw_data_race": saw_data_race,
        "default_seed": default_seed,
        "pkg_seeds": pkg_seeds,
        "failed_pkgs": failed_pkgs,
        "failed_tests": failed_tests,
        "snippets": snippets,
        "fallback_snippets": fallback_snippets,
    }


def retry_target(go_bin: str, pkg: str, top_test: str) -> tuple[bool, bool]:
    pattern = f"^{re.escape(top_test)}$"
    cmd = [go_bin, "test", "-race", "-count=1", "-timeout", "2m", pkg, "-run", pattern]
    print(f"\n=== Retrying suspected flaky test: {pkg} -run '{pattern}' ===", flush=True)
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert proc.stdout is not None
    saw_data_race = False
    for line in proc.stdout:
        sys.stdout.write(line)
        sys.stdout.flush()
        if DATA_RACE_MARKER in line:
            saw_data_race = True
    rc = proc.wait()
    return (rc == 0 and not saw_data_race), saw_data_race


def main() -> int:
    go_bin = os.environ.get("GO_BIN", "go")
    max_retries = parse_max_retries()

    res = run_initial(go_bin)
    if res["saw_data_race"]:
        print("go-test-retry: DATA RACE detected; refusing to retry.", flush=True)
        return res["rc"] or 1

    failed_pkgs: list[str] = res["failed_pkgs"]
    failed_tests: list[tuple[str, str]] = res["failed_tests"]
    if res["rc"] == 0 and not failed_pkgs and not failed_tests:
        return 0

    if not failed_tests:
        print("go-test-retry: failure without failed test events; refusing to retry.", flush=True)
        return res["rc"] or 1

    failed_tests_by_pkg: dict[str, list[str]] = {}
    for pkg, test in failed_tests:
        failed_tests_by_pkg.setdefault(pkg, []).append(test)

    build_or_pkg_failures = [pkg for pkg in failed_pkgs if not failed_tests_by_pkg.get(pkg)]
    if build_or_pkg_failures:
        joined = ", ".join(build_or_pkg_failures)
        print(
            f"go-test-retry: package-level failure without test failures ({joined}); refusing to retry.",
            flush=True,
        )
        return res["rc"] or 1

    targets: OrderedDict[tuple[str, str], None] = OrderedDict()
    for pkg, test in failed_tests:
        top_test = test.split("/", 1)[0]
        targets[(pkg, top_test)] = None

    if len(targets) > max_retries:
        print(
            f"go-test-retry: {len(targets)} failing top-level tests exceed MAX_FLAKE_RETRIES={max_retries}; refusing to retry.",
            flush=True,
        )
        return res["rc"] or 1

    for pkg, top_test in targets:
        passed, saw_data_race = retry_target(go_bin, pkg, top_test)
        if saw_data_race:
            print(f"go-test-retry: DATA RACE detected while retrying {pkg} {top_test}.", flush=True)
            return 1
        if not passed:
            print(f"go-test-retry: retry failed for {pkg} {top_test}.", flush=True)
            return 1

    leaves = choose_leaf_tests(failed_tests)
    pkg_seeds: dict[str, str] = res["pkg_seeds"]
    default_seed: str = res["default_seed"]
    snippets: dict[tuple[str, str], str] = res["snippets"]
    fallback_snippets: dict[tuple[str, str], str] = res["fallback_snippets"]

    rows = [
        "| Package | Test | Shuffle seed | First failure line |",
        "| --- | --- | --- | --- |",
    ]
    for pkg, leaf in leaves:
        seed = pkg_seeds.get(pkg) or default_seed or "unknown"
        raw_snippet = snippets.get((pkg, leaf)) or fallback_snippets.get((pkg, leaf)) or "(no output)"
        safe_pkg = sanitize_text(pkg, limit=200)
        safe_leaf = sanitize_text(leaf, limit=200)
        safe_seed = sanitize_text(seed, limit=64)
        print(
            f"::warning::Flaky Go test passed on retry: {safe_pkg} {safe_leaf} (seed={safe_seed})",
            flush=True,
        )
        rows.append(
            f"| `{sanitize_cell(pkg)}` | `{sanitize_cell(leaf)}` | `{sanitize_cell(seed, 64)}` | {sanitize_cell(raw_snippet)} |"
        )

    table = "\n".join(rows)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if summary_path:
        append_step_summary(summary_path, table)

    output_path = os.environ.get("GITHUB_OUTPUT", "").strip()
    if output_path:
        write_github_output(output_path, len(leaves), table)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
