# SPDX-License-Identifier: Apache-2.0
"""Tests of .github/scripts/require-green-nightly.sh, the release gate on the nightly run.

`gh` and `sleep` are replaced on PATH. The fake `gh` serves JSON pages from a fixture and runs the
script's own `--jq` filter over each page with the real `jq`, as `gh api --paginate` does.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "require-green-nightly.sh"
SHA = "a" * 40
NIGHTLY = ".github/workflows/nightly.yml"

pytestmark = pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")

FAKE_GH = """\
import json, os, subprocess, sys
args = sys.argv[1:]
url, jq = args[1], args[args.index("--jq") + 1]
fixture = json.loads(open(os.environ["FAKE_GH_FIXTURE"]).read())
log = os.environ["FAKE_GH_LOG"]
seen = open(log).read().splitlines() if os.path.exists(log) else []
with open(log, "a") as f:
    f.write(url + ("\\t--paginate" if "--paginate" in args else "") + "\\n")
for key, replies in fixture.items():
    if key in url:
        calls = sum(1 for line in seen if key in line)
        reply = replies[min(calls, len(replies) - 1)]
        pages = reply.get("pages", [])
        if "--paginate" not in args:
            pages = pages[:1]
        for page in pages:
            out = subprocess.run(["jq", "-r", jq], input=json.dumps(page), capture_output=True,
                                 text=True, check=True).stdout
            sys.stdout.write(out)
        sys.stdout.flush()
        if "fail" in reply:
            sys.stderr.write("gh: " + reply["fail"] + "\\n")
            sys.exit(1)
        sys.exit(0)
sys.stderr.write("fake gh: no reply for " + url + "\\n")
sys.exit(2)
"""


def jobs(*pairs):
    return {"jobs": [{"name": name, "conclusion": conclusion} for name, conclusion in pairs]}


def green_jobs(count, start=0):
    return jobs(*((f"ci / job {i}", "success") for i in range(start, start + count)))


class Gate:
    def __init__(self, tmp_path):
        self.tmp = tmp_path
        self.log = tmp_path / "gh.log"
        self.sleeps = tmp_path / "sleep.log"
        self.summary = tmp_path / "summary.md"
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        (bin_dir / "gh").write_text(f"#!{sys.executable}\n{FAKE_GH}")
        (bin_dir / "sleep").write_text(f'#!/bin/sh\necho "$1" >> "{self.sleeps}"\n')
        for name in ("gh", "sleep"):
            (bin_dir / name).chmod(0o755)
        self.path = f"{bin_dir}{os.pathsep}{os.environ['PATH']}"

    def run(self, fixture, waiver=None):
        fixture_file = self.tmp / "fixture.json"
        fixture_file.write_text(json.dumps(fixture))
        env = {
            "PATH": self.path,
            "GITHUB_REPOSITORY": "o/r",
            "GITHUB_SHA": SHA,
            "GITHUB_STEP_SUMMARY": str(self.summary),
            "FAKE_GH_FIXTURE": str(fixture_file),
            "FAKE_GH_LOG": str(self.log),
            "TMPDIR": str(self.tmp),
        }
        if waiver is not None:
            env["NIGHTLY_WAIVER"] = waiver
        done = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60)
        return done.returncode, done.stdout + done.stderr

    def job_requests(self):
        return [line for line in self.log.read_text().splitlines() if "/jobs?" in line]

    def slept(self):
        return self.sleeps.read_text().split() if self.sleeps.exists() else []


@pytest.fixture
def gate(tmp_path):
    return Gate(tmp_path)


def exact_run(*job_replies):
    """A completed dispatched nightly on exactly SHA, with the given replies for its job list."""
    run = {"id": 7, "html_url": "https://example/runs/7", "event": "workflow_dispatch", "created_at": "2026-01-01"}
    return {
        "event=schedule&branch=main": [{"pages": [{"workflow_runs": []}]}],
        "head_sha=": [{"pages": [{"workflow_runs": [run]}]}],
        "runs/7/jobs": list(job_replies),
    }


def test_a_job_list_over_100_jobs_is_read_in_pages_of_50(gate):
    pages = [green_jobs(50), green_jobs(50, 50), green_jobs(20, 100)]
    code, out = gate.run(exact_run({"pages": pages}))
    assert code == 0, out
    assert gate.job_requests() == ["repos/o/r/actions/runs/7/jobs?per_page=50\t--paginate"]


def test_a_failed_job_on_the_third_page_blocks_the_release(gate):
    pages = [green_jobs(50), green_jobs(50, 50), jobs(("ci / late", "failure"))]
    code, out = gate.run(exact_run({"pages": pages}))
    assert code == 1
    assert "ci / late (failure)" in out


def test_a_5xx_is_retried_after_5_and_15_seconds(gate):
    bad = {"fail": "HTTP 502: Server Error"}
    code, out = gate.run(exact_run(bad, bad, {"pages": [green_jobs(3)]}))
    assert code == 0, out
    assert len(gate.job_requests()) == 3
    assert gate.slept() == ["5", "15"]


def test_the_retry_gives_up_after_three_tries(gate):
    code, out = gate.run(exact_run({"fail": "HTTP 503: Unavailable"}))
    assert code == 1
    assert "could not list the jobs of nightly run 7" in out
    assert len(gate.job_requests()) == 3
    assert gate.slept() == ["5", "15"]


def test_an_error_other_than_5xx_is_not_retried(gate):
    code, out = gate.run(exact_run({"fail": "HTTP 404: Not Found"}))
    assert code == 1
    assert "HTTP 404" in out
    assert len(gate.job_requests()) == 1
    assert gate.slept() == []


def test_a_list_cut_off_by_an_error_is_not_green(gate):
    code, out = gate.run(exact_run({"pages": [green_jobs(50)], "fail": "HTTP 502: Server Error"}))
    assert code == 1
    assert "could not list the jobs" in out


WAIVER = "run=9 jobs=coverage,fuzz (sql_parse) reason=owner ok"


def waiver_fixture(job_pages=None, path=NIGHTLY, branch="release/1.0", status="completed", relation="ahead"):
    if job_pages is None:
        job_pages = [green_jobs(50), jobs(("coverage", "failure"), ("fuzz (sql_parse)", "cancelled"), ("x", "skipped"))]
    info = {"path": path, "head_branch": branch, "head_sha": "b" * 40, "status": status, "html_url": "u9"}
    return {
        "runs/9/jobs": [{"pages": job_pages}],
        "actions/runs/9": [{"pages": [info]}],
        "compare/": [{"pages": [{"status": relation}]}],
    }


@pytest.mark.parametrize("relation", ["ahead", "identical"])
def test_a_waiver_lets_only_the_named_jobs_fail(gate, relation):
    code, out = gate.run(waiver_fixture(relation=relation), waiver=WAIVER)
    assert code == 0, out
    summary = gate.summary.read_text()
    assert "waived jobs: coverage,fuzz (sql_parse)" in summary
    assert "reason: owner ok" in summary


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"job_pages": [green_jobs(50), jobs(("other", "failure"))]}, "jobs outside the waiver are not green"),
        ({"job_pages": [{"jobs": []}]}, "has no jobs"),
        ({"path": ".github/workflows/ci.yml"}, "is not a nightly.yml run"),
        ({"status": "in_progress"}, "is not completed"),
        ({"branch": "main"}, "not a release/ branch"),
        ({"relation": "diverged"}, "is not an ancestor"),
        ({"relation": "behind"}, "is not an ancestor"),
    ],
)
def test_a_waiver_is_refused(gate, change, message):
    code, out = gate.run(waiver_fixture(**change), waiver=WAIVER)
    assert code == 1
    assert message in out
    assert not gate.summary.exists()


def test_a_malformed_waiver_is_refused_before_any_request(gate):
    code, out = gate.run({}, waiver="run=9 reason=no jobs named")
    assert code == 1
    assert "nightly_waiver must read" in out
    assert not gate.log.exists()
