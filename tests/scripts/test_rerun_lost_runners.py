# SPDX-License-Identifier: Apache-2.0
"""`.github/scripts/rerun-lost-runners.sh` against a fake `gh`, and the jobs that dispatch it."""

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / ".github/scripts/rerun-lost-runners.sh"
LOST = "The hosted runner lost communication with the server. Anything in your workflow..."

FAKE_GH = """#!/usr/bin/env python3
import json, os, subprocess, sys
state = json.load(open(os.environ["FAKE_STATE"]))
args = sys.argv[1:]
path = next(a for a in args if a.startswith("repos/"))
if "-X" in args:
    open(os.environ["FAKE_STATE"] + ".posted", "a").write(path + "\\n")
    sys.exit(0)
if "/annotations" in path:
    data = state["annotations"][path.split("/check-runs/")[1].split("/")[0]]
elif "/jobs" in path:
    data = {"jobs": [{"name": "build", **j} for j in state["jobs"]]}
elif state["run"]["status"] is None:
    sys.exit("gh: HTTP 502")
else:
    data = state["run"]
jq = args[args.index("--jq") + 1]
out = subprocess.run(["jq", "-r", jq], input=json.dumps(data), text=True, capture_output=True, check=True)
sys.stdout.write(out.stdout)
"""


def failures(*messages):
    return [{"annotation_level": "failure", "message": m} for m in messages]


def run_script(tmp_path, jobs, annotations, *, attempt=1, conclusion="failure", status="completed"):
    gh = tmp_path / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(0o755)
    state = tmp_path / "state.json"
    run = {"status": status, "run_attempt": attempt, "conclusion": conclusion}
    state.write_text(json.dumps({"run": run, "jobs": jobs, "annotations": annotations}))
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "FAKE_STATE": str(state),
        "GITHUB_REPOSITORY": "o/r",
        "POLLS": "1",
        "POLL_SECS": "0",
    }
    done = subprocess.run([str(SCRIPT), "7"], env=env, text=True, capture_output=True, check=False)
    posted = Path(f"{state}.posted")
    return done, posted.read_text().split() if posted.exists() else []


JOBS = [{"id": 1, "conclusion": "failure"}, {"id": 2, "conclusion": "success"}]
RERUN = ["repos/o/r/actions/runs/7/rerun-failed-jobs"]


@pytest.mark.parametrize(
    "messages",
    [
        (LOST,),
        ("The runner has received a shutdown signal.", "Process completed with exit code 143."),
        ("The runner has received a shutdown signal.", "The operation was canceled."),
        ("The job was not acquired by Runner of type hosted even after multiple attempts",),
        ("GitHub Actions has encountered an internal error when running your job.",),
    ],
)
def test_infrastructure_failure_is_rerun(tmp_path, messages):
    done, posted = run_script(tmp_path, JOBS, {"1": failures(*messages)})
    assert done.returncode == 0, done.stderr
    assert posted == RERUN


@pytest.mark.parametrize(
    "messages",
    [
        (),
        ("Process completed with exit code 100.",),
        ("Process completed with exit code 143.",),
        ("The operation was canceled.",),
        (LOST, "Process completed with exit code 101."),
        ("test failed: The runner has received a shutdown signal",),
        ("The job has exceeded the maximum execution time of 30m0s",),
    ],
)
def test_other_failures_are_not_rerun(tmp_path, messages):
    done, posted = run_script(tmp_path, JOBS, {"1": failures(*messages)})
    assert done.returncode == 0, done.stderr
    assert posted == []


def test_one_real_failure_blocks_the_rerun(tmp_path):
    jobs = [{"id": 1, "conclusion": "failure"}, {"id": 3, "conclusion": "failure"}]
    annotations = {"1": failures(LOST), "3": failures("Process completed with exit code 100.")}
    assert run_script(tmp_path, jobs, annotations)[1] == []


EXIT_1 = "Process completed with exit code 1."
TIMEOUT = "The job has exceeded the maximum execution time of 30m0s"


@pytest.mark.parametrize("summary", ["ci / wheels-ok", "ci / test", "hack"])
def test_a_summary_job_does_not_block_the_rerun(tmp_path, summary):
    jobs = [{"id": 1, "name": "ci / wheels (linux)", "conclusion": "failure"}]
    jobs.append({"id": 4, "name": summary, "conclusion": "failure"})
    done, posted = run_script(tmp_path, jobs, {"1": failures(LOST), "4": failures(EXIT_1)})
    assert done.returncode == 0, done.stderr
    assert posted == RERUN


@pytest.mark.parametrize(
    ("name", "messages"),
    [("ci / latest", (EXIT_1,)), ("ci / test", ("Process completed with exit code 100.",)), ("ci / test", ())],
)
def test_only_a_summary_exit_is_ignored(tmp_path, name, messages):
    jobs = [*JOBS, {"id": 4, "name": name, "conclusion": "failure"}]
    assert run_script(tmp_path, jobs, {"1": failures(LOST), "4": failures(*messages)})[1] == []


def test_a_summary_job_alone_is_not_rerun(tmp_path):
    jobs = [{"id": 4, "name": "ci / wheels-ok", "conclusion": "failure"}]
    assert run_script(tmp_path, jobs, {"4": failures(EXIT_1)})[1] == []


@pytest.mark.parametrize(("messages", "expected"), [((TIMEOUT,), []), (("The operation was canceled.",), RERUN)])
def test_a_cancelled_job_blocks_only_when_it_timed_out(tmp_path, messages, expected):
    jobs = [*JOBS, {"id": 5, "name": "slow", "conclusion": "cancelled"}]
    assert run_script(tmp_path, jobs, {"1": failures(LOST), "5": failures(*messages)})[1] == expected


def test_an_unreadable_run_says_so(tmp_path):
    done, posted = run_script(tmp_path, JOBS, {}, status=None)
    assert done.returncode == 1
    assert "could not read run 7" in done.stderr
    assert posted == []


def test_the_ignored_summary_jobs_are_summaries_in_ci():
    body = (ROOT / ".github/workflows/ci.yml").read_text()
    for job in ("test", "hack", "wheels-ok"):
        block = re.search(rf"^  {job}:\n(.*?)(?=^  [A-Za-z0-9_-]+:$|\Z)", body, re.M | re.S)
        assert block, job
        assert "always()" in block[1]
        assert "needs." in block[1]
        assert not re.search(r"^    name:", block[1], re.M)


@pytest.mark.parametrize(("attempt", "conclusion"), [(2, "failure"), (1, "success"), (1, "cancelled")])
def test_only_a_failed_first_attempt(tmp_path, attempt, conclusion):
    done, posted = run_script(tmp_path, JOBS, {"1": failures(LOST)}, attempt=attempt, conclusion=conclusion)
    assert done.returncode == 0, done.stderr
    assert posted == []


def test_a_run_that_never_finishes_fails(tmp_path):
    done, posted = run_script(tmp_path, JOBS, {"1": failures(LOST)}, status="in_progress")
    assert done.returncode == 1
    assert posted == []


@pytest.mark.parametrize("workflow", ["release.yml", "nightly.yml"])
def test_the_dispatching_job_waits_for_every_job(workflow):
    body = (ROOT / ".github/workflows" / workflow).read_text().split("\njobs:\n", 1)[1]
    jobs = re.findall(r"^  ([A-Za-z0-9_-]+):\s*$", body, re.M)
    needs = re.search(r"^  rerun-lost-runners:\n    needs: \[([^\]]*)\]", body, re.M)
    assert needs, f"{workflow} has no rerun-lost-runners job"
    assert sorted(needs[1].split(", ")) == sorted(j for j in jobs if j != "rerun-lost-runners")
