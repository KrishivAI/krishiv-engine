# SPDX-License-Identifier: Apache-2.0
"""dbbench_samebox: newest batch per solution, script log, load-only seconds, ratios and calibration."""

from __future__ import annotations

import subprocess
from pathlib import Path

from krishiv_bench import dbbench_samebox as sb
from krishiv_bench.dbbench_solution import QUESTION_TEXT

TIME_HEAD = "nodename,batch,timestamp,task,data,question,solution,run,time_sec,mem_gb,chk_time_sec,on_disk,machine_type"
DATA = "J1_1e8_NA_0_0"
Q = QUESTION_TEXT["join"]


def _time(path: Path, rows: list[tuple]) -> Path:
    """rows: (batch, timestamp, question, solution, run, time_sec, mem_gb, chk_time_sec, on_disk, machine)."""
    lines = [TIME_HEAD]
    for batch, stamp, question, solution, run, sec, mem, chk, disk, machine in rows:
        lines.append(f"n,{batch},{stamp},join,{DATA},{question},{solution},{run},{sec},{mem},{chk},{disk},{machine}")
    path.write_text("\n".join(lines) + "\n")
    return path


def _pair(batch: str, stamp: float, q: str, s: str, t1: float, t2: float, mem: float = 1.0, disk: str = "FALSE"):
    small = "c6id.4xlarge"
    return [
        (batch, stamp, q, s, 1, t1, mem, 0.5, disk, small),
        (batch, stamp + 1, q, s, 2, t2, mem + 1, 0.5, disk, small),
    ]


def test_read_timed_keeps_the_newest_batch_and_the_machine(tmp_path: Path) -> None:
    rows = _pair("1", 10, Q[0], "krishiv", 9.0, 8.0) + _pair("1", 12, Q[1], "krishiv", 9.0, 8.0)
    rows += _pair("2", 20, Q[0], "krishiv", 3.0, 2.0, mem=4.0, disk="TRUE")
    rows.append(("3", 30, Q[0], "krishiv", 1, 0.1, 1, 0, "FALSE", "c6id.metal"))
    rows.append(("2", 22, Q[1], "krishiv", 1, "", "NA", "", "FALSE", "c6id.4xlarge"))
    timed = sb.read_timed(_time(tmp_path / "time.csv", rows), "c6id.4xlarge")[("krishiv", "join", DATA)]
    assert timed.batch == "2"
    assert timed.cells[Q[0]] == sb.Cell(3.0, 2.0, 5.0, True)
    assert timed.cells[Q[1]] == sb.Cell(None, None, None, False)  # a row without a time is not a finished run
    assert timed.seconds == 3.0 + 2.0 + 1.0
    # Without a machine filter the metal row's batch is the newest.
    assert sb.read_timed(tmp_path / "time.csv")[("krishiv", "join", DATA)].batch == "3"


def test_read_scripts_with_and_without_a_header(tmp_path: Path) -> None:
    body = (
        f"n,1,krishiv,0.3.1,abc,join,{DATA},100.0,start,,,c6id.4xlarge\n"
        f"n,1,krishiv,0.3.1,abc,join,{DATA},160.5,finish,0,0,c6id.4xlarge\n"
        f"n,2,krishiv,0.3.1,abc,join,{DATA},200.0,start,,,c6id.4xlarge\n"
        f"n,2,duckdb,2.0.1,def,join,{DATA},300.0,start,,,c6id.4xlarge\n"
        f"n,2,duckdb,2.0.1,def,join,{DATA},330.0,finish,3,124,c6id.4xlarge\n"
        f"n,2,polars,1,x,join,{DATA},400.0,skip,,,c6id.4xlarge\n"
    )
    bare = tmp_path / "bare.csv"
    bare.write_text(body)
    named = tmp_path / "named.csv"
    named.write_text(",".join(sb.LOG_COLUMNS) + "\n" + body)
    for path in (bare, named):
        scripts = sb.read_scripts(path)
        mine = scripts[("krishiv", "join", DATA)]
        assert (mine.batch, mine.wall_s, mine.ret, mine.word()) == ("2", None, None, "no finish")
        other = scripts[("duckdb", "join", DATA)]
        assert (other.wall_s, other.word()) == (30.0, "timeout")
        assert ("polars", "join", DATA) not in scripts
    assert sb.Script("1", 0.0, 1.0, "0").word() == "ok"
    assert sb.Script("1", 0.0, 1.0, "137").word() == "killed"
    assert sb.Script("1", 0.0, 1.0, "1").word() == "exit 1"


def test_first_run_sum_counts_only_questions_both_finished() -> None:
    a = sb.Timed("1", cells={"x": sb.Cell(1.0, 1.0), "y": sb.Cell(2.0, 2.0), "z": sb.Cell(4.0, None)})
    b = sb.Timed("1", cells={"y": sb.Cell(5.0, 5.0), "z": sb.Cell(1.0, 1.0)})
    assert sb.first_run_sum(a) == (3.0, 2)
    assert sb.first_run_sum(a, b) == (2.0, 1)
    assert sb.first_run_sum(b, a) == (5.0, 1)
    assert sb.first_run_sum(None) is None
    assert sb.first_run_sum(sb.Timed("1", cells={"z": sb.Cell(4.0, None)})) is None


def test_in_rows_and_limits(tmp_path: Path) -> None:
    assert sb.in_rows("G1_1e9_1e2_0_0") == "1e9"
    assert sb.in_rows("odd") == ""
    path = tmp_path / "timeout.csv"
    path.write_text("task,in_rows,minutes\njoin,1e8,30\n")
    assert sb.read_limits(path) == {("join", "1e8"): 30.0}


def _checkout(tmp_path: Path) -> Path:
    rows = []
    for i, q in enumerate(Q[:4]):
        rows += _pair("7", 100 + 2 * i, q, "krishiv", 4.0, 3.0, mem=10.0)
    for i, q in enumerate(Q):
        rows += _pair("7", 200 + 2 * i, q, "duckdb", 2.0, 1.0, disk="TRUE" if i == 4 else "FALSE")
    _time(tmp_path / "time.csv", rows)
    published = []
    for i, q in enumerate(Q):
        published += _pair("5", 50 + 2 * i, q, "duckdb", 1.0, 1.0)
    _time(tmp_path / "time.published.csv", published)
    (tmp_path / "logs.csv").write_text(
        f"n,7,krishiv,0.3.1,abc,join,{DATA},1000.0,start,,,c6id.4xlarge\n"
        f"n,7,krishiv,0.3.1,abc,join,{DATA},1100.0,finish,2,137,c6id.4xlarge\n"
        f"n,7,duckdb,2.0.1,def,join,{DATA},1200.0,start,,,c6id.4xlarge\n"
        f"n,7,duckdb,2.0.1,def,join,{DATA},1250.0,finish,0,0,c6id.4xlarge\n"
        f"n,7,polars,1.0,x,join,{DATA},1300.0,start,,,c6id.4xlarge\n"
    )
    (tmp_path / "_control").mkdir()
    (tmp_path / "_control" / "timeout.csv").write_text("task,in_rows,minutes\njoin,1e8,45\n")
    return tmp_path


def test_report_of_a_checkout(tmp_path: Path, capsys) -> None:
    assert sb.main(["--checkout", str(_checkout(tmp_path))]) == 0
    text = capsys.readouterr().out
    lines = {ln.split(" | ")[0].lstrip("| "): ln for ln in text.splitlines() if ln.startswith("| ")}
    assert f"## join {DATA}" in text
    assert lines["question"] == "| question | duckdb | krishiv | polars |"
    assert lines[Q[0]] == f"| {Q[0]} | 2.00 / 1.00 | 4.00 / 3.00 | no finish |"
    assert lines[Q[4]] == f"| {Q[4]} | 2.00 / 1.00* | killed | no finish |"
    # krishiv: 4 questions x (4 + 3 + two checks of 0.5) = 32 s timed in a 100 s script; 16 s against duckdb's 8 s.
    assert lines["krishiv"] == "| krishiv | 4 of 5 | 16.00 | 11.00 | 100.0 | 2700 | 68.0 | killed | 2.00 (4) |  |  |  |"
    assert lines["duckdb"] == "| duckdb | 5 of 5 | 10.00 | 2.00 | 50.0 | 2700 | 30.0 | ok |  |  | 5.00 | 2.00 (5) |"
    assert lines["polars"] == "| polars | 0 of 5 |  |  |  | 2700 |  | no finish |  |  |  |  |"


def test_report_options_and_empty(tmp_path: Path, capsys) -> None:
    checkout = _checkout(tmp_path)
    assert sb.main(["--checkout", str(checkout), "--data", "G1_1e7_1e2_0_0"]) == 0
    assert capsys.readouterr().out.strip() == "No rows."
    (checkout / "time.published.csv").unlink()
    (checkout / "_control" / "timeout.csv").unlink()
    assert sb.main(["--checkout", str(checkout), "--base", "duckdb"]) == 0
    text = capsys.readouterr().out
    assert "| krishiv | 4 of 5 | 16.00 | 11.00 | 100.0 | 1800 | 68.0 | killed | 2.00 (4) |  |  |" in text
    # A time row whose script has no log row, and a question outside the benchmark's list, still print.
    timed = {("krishiv", "join", DATA): sb.Timed("1", 1.0, {"extra": sb.Cell(1.0, None)})}
    text = sb.render(timed, {}, {})
    assert "| extra | 1.00 / - |" in text
    assert f"| {Q[0]} | absent |" in text
    ok = {("krishiv", "join", DATA): sb.Script("1", 0.0, 5.0, "0")}
    assert f"| {Q[0]} | absent |" in sb.render({}, ok, {})


def test_cpu_between_interpolates_and_refuses_gaps() -> None:
    samples = [(0.0, 0.0), (1.0, 4.0), (2.0, 4.0), (10.0, 1.0), (11.0, 2.0)]
    assert sb.cpu_between(samples, 0.5, 1.5) == 2.0
    assert sb.cpu_between(samples, 1.0, 5.0) is None  # the gap between two containers
    assert sb.cpu_between(samples, -1.0, 1.5) is None
    assert sb.cpu_between(samples, 1.5, 12.0) is None
    assert sb.cpu_between(samples, 0.5, 10.5) is None  # the counter started again: less than before
    assert sb.cpu_between([(0.0, 5.0), (1.0, 1.0)], 0.2, 0.8) is None


def test_cpu_per_question_from_the_samples(tmp_path: Path, capsys) -> None:
    checkout = _checkout(tmp_path)
    rows = []
    # Run 1 of a question ends 0.5 s (the check) before its stamp, so krishiv's q1 ran from 101.5 to 105.5.
    rows += [("7", 106.0, Q[0], "krishiv", 1, 4.0, 1.0, 0.5, "FALSE", "c6id.4xlarge")]
    rows += [("7", 110.0, Q[0], "krishiv", 2, 3.0, 1.0, 0.5, "FALSE", "c6id.4xlarge")]
    rows += [("7", 206.0, Q[0], "duckdb", 1, 2.0, 1.0, 0.5, "FALSE", "c6id.4xlarge")]
    rows += [("7", 210.0, Q[0], "duckdb", 2, 1.0, 1.0, 0.5, "FALSE", "c6id.4xlarge")]
    _time(checkout / "time.csv", rows)
    # 2 busy cores while krishiv ran, 3 in duckdb's container, whose counter starts at 0; one line cut short.
    lines = [f"{100 + i}.000000 {2_000_000 * i}" for i in range(12)]
    lines += [f"{200 + i}.000000 {3_000_000 * i}" for i in range(12)]
    (checkout / "cpu.samples").write_text("\n".join([*lines, "212.0"]))
    assert sb.main(["--checkout", str(checkout)]) == 0
    text = capsys.readouterr().out
    assert "| question | duckdb | krishiv |" in text
    assert f"| {Q[0]} | 6.00 / 3.00 | 8.00 / 6.00 |" in text
    assert "CPU time krishiv / duckdb, first-run sums over 1 questions: 8.0 s / 6.0 s = 1.33." in text
    # Without samples the report has no CPU section.
    (checkout / "cpu.samples").unlink()
    assert sb.main(["--checkout", str(checkout)]) == 0
    assert "CPU" not in capsys.readouterr().out


def test_dry_run_samples_the_cpu_counter(tmp_path: Path) -> None:
    """The shell the dry run starts in the container, run here with a counter file in place of the cgroup's."""
    script = (Path(__file__).resolve().parents[1] / "dbbench" / "dryrun.sh").read_text()
    body = script.split("sampled_run='", 1)[1].split("\n\nfailed=0", 1)[0].rstrip("'")
    counter = tmp_path / "cpu.stat"
    counter.write_text("usage_usec 1500000\nuser_usec 1\n")
    (tmp_path / "run.sh").write_text("#!/bin/sh\nsleep 1\nexit 3\n")
    (tmp_path / "run.sh").chmod(0o755)
    group = tmp_path / "group"
    group.write_text("0::/\n")
    body = body.replace("/sys/fs/cgroup/cpu.stat", str(counter)).replace("/proc/self/cgroup", str(group))
    done = subprocess.run(["bash", "-c", body], cwd=tmp_path, check=False, timeout=30)
    assert done.returncode == 3  # run.sh's own
    samples = sb.read_samples(tmp_path / "cpu.samples")
    assert len(samples) >= 2
    assert {used for _, used in samples} == {1.5}
    (tmp_path / "cpu.samples").unlink()
    # The host's cgroup namespace: the counter would be the whole machine's. And no counter at all (no cgroup v2).
    for host in (True, False):
        group.write_text("0::/system.slice/docker-1.scope\n" if host else "0::/\n")
        if not host:
            counter.unlink()
        assert subprocess.run(["bash", "-c", body], cwd=tmp_path, check=False, timeout=30).returncode == 3
        assert not (tmp_path / "cpu.samples").exists()
