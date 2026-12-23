#!/usr/bin/env python3
"""Unit tests for scripts/go-test-retry.py using a stubbed `go` binary."""

from __future__ import annotations

import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "go-test-retry.py"


def json_event(**fields: object) -> str:
    return json.dumps(fields)


FAKE_GO_TEMPLATE = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
log_path = Path(os.environ["FAKE_GO_LOG"])
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(args) + "\\n")

scenario = os.environ["FAKE_GO_SCENARIO"]
if "-json" in args:
    events = json.loads(os.environ["FAKE_GO_INITIAL_EVENTS"])
    for ev in events:
        if isinstance(ev, str):
            print(ev)
        else:
            print(json.dumps(ev))
    sys.exit(int(os.environ.get("FAKE_GO_INITIAL_RC", "0")))

retry_rc = int(os.environ.get("FAKE_GO_RETRY_RC", "0"))
retry_out = os.environ.get("FAKE_GO_RETRY_OUT", "ok\\texample.com/pkg\\t0.01s\\n")
sys.stdout.write(retry_out)
sys.exit(retry_rc)
"""


class GoTestRetryTest(unittest.TestCase):
    def run_scenario(
        self,
        initial_events: list[dict | str],
        initial_rc: int,
        retry_rc: int = 0,
        retry_out: str = "ok\texample.com/pkg\t0.01s\n",
        max_retries: str | None = None,
    ) -> tuple[subprocess.CompletedProcess[str], list[list[str]], str, str]:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_go = tmp_path / "go"
            fake_go.write_text(FAKE_GO_TEMPLATE, encoding="utf-8")
            fake_go.chmod(fake_go.stat().st_mode | stat.S_IXUSR)

            log_path = tmp_path / "calls.jsonl"
            summary_path = tmp_path / "summary.md"
            output_path = tmp_path / "output.txt"

            env = os.environ.copy()
            env.update(
                {
                    "GO_BIN": str(fake_go),
                    "FAKE_GO_LOG": str(log_path),
                    "FAKE_GO_SCENARIO": "stub",
                    "FAKE_GO_INITIAL_EVENTS": json.dumps(initial_events),
                    "FAKE_GO_INITIAL_RC": str(initial_rc),
                    "FAKE_GO_RETRY_RC": str(retry_rc),
                    "FAKE_GO_RETRY_OUT": retry_out,
                    "GITHUB_STEP_SUMMARY": str(summary_path),
                    "GITHUB_OUTPUT": str(output_path),
                }
            )
            if max_retries is not None:
                env["MAX_FLAKE_RETRIES"] = max_retries
            else:
                env.pop("MAX_FLAKE_RETRIES", None)

            proc = subprocess.run(
                [sys.executable, str(SCRIPT)],
                env=env,
                capture_output=True,
                text=True,
            )
            calls = [
                json.loads(line)
                for line in log_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            summary = summary_path.read_text(encoding="utf-8") if summary_path.exists() else ""
            gh_output = output_path.read_text(encoding="utf-8") if output_path.exists() else ""
            return proc, calls, summary, gh_output

    def test_clean_pass(self) -> None:
        events = [
            {"Action": "output", "Package": "example.com/pkg", "Output": "-test.shuffle 42\n"},
            {"Action": "pass", "Package": "example.com/pkg", "Test": "TestOk"},
            {"Action": "pass", "Package": "example.com/pkg"},
        ]
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=0)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(len(calls), 1)
        self.assertNotIn("::warning::", proc.stdout)
        self.assertEqual(summary, "")
        self.assertEqual(gh_output, "")

    def test_single_flake_retries_and_reports(self) -> None:
        long_msg = "flaky_test.go:19: timed out waiting for turn-end " + ("x" * 250) + "\r\nsecond line\n"
        events = [
            {"Action": "output", "Package": "example.com/pkg", "Output": "-test.shuffle 123456\n"},
            {"Action": "output", "Package": "example.com/pkg", "Test": "TestFlaky", "Output": "=== RUN   TestFlaky\n"},
            {"Action": "output", "Package": "example.com/pkg", "Test": "TestFlaky", "Output": long_msg},
            {"Action": "fail", "Package": "example.com/pkg", "Test": "TestFlaky"},
            {"Action": "fail", "Package": "example.com/pkg"},
        ]
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=1, retry_rc=0)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            calls[1],
            ["test", "-race", "-count=1", "-timeout", "2m", "example.com/pkg", "-run", "^TestFlaky$"],
        )
        self.assertIn(
            "::warning::Flaky Go test passed on retry: example.com/pkg TestFlaky (seed=123456)",
            proc.stdout,
        )
        self.assertIn("### Potential flaky Go tests (passed on retry)", summary)
        self.assertIn("`example.com/pkg`", summary)
        self.assertIn("`TestFlaky`", summary)
        self.assertIn("`123456`", summary)
        self.assertIn("...", summary)
        self.assertIn("flaky_count=1\n", gh_output)
        match = re.search(r"flaky_summary<<(EOF_[0-9a-f]+)\n(.*?)\n\1\n", gh_output, re.DOTALL)
        self.assertIsNotNone(match, gh_output)
        table = match.group(2)
        table_lines = table.splitlines()
        self.assertEqual(len(table_lines), 3)
        self.assertIn("`TestFlaky`", table_lines[2])
        # Snippet column must be sanitized (no raw CR) and capped at 200 chars.
        snippet_cell = table_lines[2].split("|")[4].strip()
        self.assertNotIn("\r", snippet_cell)
        self.assertLessEqual(len(snippet_cell), 200)

    def test_persistent_failure_exits_nonzero(self) -> None:
        events = [
            {"Action": "output", "Package": "example.com/pkg", "Output": "-test.shuffle 7\n"},
            {"Action": "fail", "Package": "example.com/pkg", "Test": "TestBroken"},
            {"Action": "fail", "Package": "example.com/pkg"},
        ]
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=1, retry_rc=1)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 2)
        self.assertNotIn("::warning::", proc.stdout)
        self.assertEqual(summary, "")
        self.assertEqual(gh_output, "")

    def test_data_race_never_retried(self) -> None:
        events = [
            {"Action": "output", "Package": "example.com/pkg", "Test": "TestRace", "Output": "WARNING: DATA RACE\n"},
            {"Action": "fail", "Package": "example.com/pkg", "Test": "TestRace"},
            {"Action": "fail", "Package": "example.com/pkg"},
        ]
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=1, retry_rc=0)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 1)
        self.assertIn("DATA RACE", proc.stdout)
        self.assertEqual(summary, "")
        self.assertEqual(gh_output, "")

    def test_too_many_failures_never_retried(self) -> None:
        events: list[dict | str] = []
        for idx in range(4):
            events.append({"Action": "fail", "Package": "example.com/pkg", "Test": f"TestFail{idx}"})
        events.append({"Action": "fail", "Package": "example.com/pkg"})
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=1, retry_rc=0)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 1)
        self.assertIn("MAX_FLAKE_RETRIES=3", proc.stdout)
        self.assertEqual(summary, "")
        self.assertEqual(gh_output, "")

    def test_package_build_failure_never_retried(self) -> None:
        events = [
            {"Action": "output", "Package": "example.com/broken", "Output": "# example.com/broken\n"},
            {"Action": "fail", "Package": "example.com/broken"},
            {"Action": "fail", "Package": "example.com/other", "Test": "TestFlaky"},
            {"Action": "fail", "Package": "example.com/other"},
        ]
        proc, calls, summary, gh_output = self.run_scenario(events, initial_rc=1, retry_rc=0)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 1)
        self.assertIn("package-level failure", proc.stdout)
        self.assertEqual(summary, "")
        self.assertEqual(gh_output, "")


if __name__ == "__main__":
    unittest.main()
