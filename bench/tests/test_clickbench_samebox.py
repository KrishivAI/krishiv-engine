# SPDX-License-Identifier: Apache-2.0
"""clickbench_samebox: driver log, the board's cold/hot rule and summary formula, ratios, calibration, answers."""

from __future__ import annotations

import json
import math
import os
import stat
import subprocess
from pathlib import Path

import pytest

from krishiv_bench import clickbench_samebox as sb
from krishiv_bench.resources import MIN_CPU_RATIO_S

LOG = """bench: starting
Load time: 12.500
Startup time: 0.021
[0.105,0.056,0.057],
[1.5,null,0.9],
[null,null,null],
Data size: 14779976446
Concurrent QPS: null
Concurrent error ratio: null
"""


def test_parse_log_reads_query_lines_and_named_lines() -> None:
    run = sb.parse_log(LOG)
    assert run.result == [[0.105, 0.056, 0.057], [1.5, None, 0.9], [None, None, None]]
    assert run.values == {
        "load_time": 12.5,
        "startup_time": 0.021,
        "data_size": 14779976446.0,
        "concurrent_qps": None,
        "concurrent_error_ratio": None,
    }


def test_select_follows_the_board() -> None:
    assert sb.select([3.0, 2.0, 1.0], "cold") == 3.0
    assert sb.select([3.0, 2.0, 1.0], "hot") == 1.0
    # hot needs both later tries, as selectRun on the page
    assert sb.select([3.0, None, 1.0], "hot") is None
    assert sb.select([3.0, 2.0], "hot") is None
    assert sb.select(None, "cold") is None
    assert sb.column([[1.0, 2.0, 3.0]], "hot", 2) == [2.0, None]


def test_ratio_is_the_shifted_geometric_mean_over_common_queries() -> None:
    value, used = sb.ratio([0.99, 1.99, None], [0.49, 3.99, 1.0])
    assert used == 2
    assert value == pytest.approx(math.sqrt((1.0 / 0.5) * (2.0 / 4.0)))
    assert sb.ratio([None], [1.0]) == (None, 0)


def test_board_summary_baseline_penalty_and_skipped_query() -> None:
    cols = {"a": [0.99, None, None], "b": [1.99, 3.99, None]}
    got = sb.board_summary(cols)
    # query 2: nobody finished, left out. a's missing query 1 counts as 2 * max(300, 0.99) = 600 s.
    assert got["a"] == pytest.approx(math.sqrt(1.0 * (600.01 / 4.0)))
    assert got["b"] == pytest.approx(math.sqrt(2.0 * 1.0))
    # the penalty follows the entry's slowest query once that is above 300 s
    slow = sb.board_summary({"a": [400.0, None], "b": [400.0, 1.0]})
    assert slow["a"] == pytest.approx(math.sqrt(800.01 / 1.01))
    assert sb.board_summary({"a": [None]}) == {"a": None}


def test_published_file_takes_the_newest_dated_folder(tmp_path: Path) -> None:
    for folder in ("20250101", "20261110", "notes"):
        (tmp_path / "results" / folder).mkdir(parents=True)
        (tmp_path / "results" / folder / "c6a.4xlarge.json").write_text("{}")
    found = sb.published_file(tmp_path, "c6a.4xlarge")
    assert found is not None
    assert found.parent.name == "20261110"
    assert sb.published_file(tmp_path, "t3a.small") is None
    (tmp_path / "results" / "c6a.large.json").write_text("{}")
    assert sb.published_file(tmp_path, "c6a.large") == tmp_path / "results" / "c6a.large.json"


def _box(tmp_path: Path) -> tuple[Path, Path]:
    checkout, out = tmp_path / "ClickBench", tmp_path / "out"
    out.mkdir()
    for name in ("duckdb-parquet", "krishiv"):
        (checkout / name / "results" / "20261110").mkdir(parents=True)
    (checkout / "duckdb-parquet" / "template.json").write_text(json.dumps({"system": "DuckDB", "tags": ["C++"]}))
    (checkout / "duckdb-parquet" / "results" / "20261110" / "c6a.4xlarge.json").write_text(
        json.dumps({"result": [[0.2, 0.1, 0.1], [0.4, 0.2, 0.3]]})
    )
    (out / "duckdb-parquet.log").write_text("Load time: 0.000\n[0.4,0.2,0.2],\n[0.8,0.4,0.6],\nData size: 5000000000\n")
    (out / "krishiv.log").write_text("[0.8,0.4,0.5],\n[null,null,null],\n")
    return checkout, out


_BOX = "┌──────────────┐\n│ count_star() │\n│    int64     │\n├──────────────┤\n│          120 │\n└──────────────┘\n"


def test_main_writes_the_json_and_the_report(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    checkout, out = _box(tmp_path)
    for name, texts in (("duckdb-parquet", (_BOX, _BOX)), ("krishiv", ("2\n", "1\n"))):
        (out / "answers" / name).mkdir(parents=True)
        for q, body in enumerate(texts):
            (out / "answers" / name / f"q{q:02d}.txt").write_text(body)
    (out / "answers" / "krishiv" / "q01.txt").unlink()
    code = sb.main(
        [
            "--checkout", str(checkout), "--out", str(out), "--machine", "guest-12",
            "--entries", "duckdb-parquet,krishiv,spark", "--published-machine", "c6a.4xlarge",
            "--answers", "--date", "2026-12-03",
        ]
    )  # fmt: skip
    text = capsys.readouterr().out
    assert code == 1  # a try without a time, and spark has no log
    record = json.loads((out / "duckdb-parquet.json").read_text())
    assert record["system"] == "DuckDB"
    assert record["machine"] == "guest-12"
    assert record["date"] == "2026-12-03"
    assert record["data_size"] == 5000000000
    assert isinstance(record["data_size"], int)
    assert record["result"][1] == [0.8, 0.4, 0.6]
    assert json.loads((out / "krishiv.json").read_text())["system"] == "krishiv"
    assert "# ClickBench on one box: guest-12" in text
    assert "| duckdb-parquet | 2/2 | 2/2 | 0.40 | 0.20 | 0.0 | 5.00 | - |" in text
    assert "| krishiv | 1/2 | 1/2 | 0.80 | 0.40 | - | - | - |" in text
    # krishiv / duckdb on q00: cold 0.81 / 0.41, hot 0.41 / 0.21
    assert f"| krishiv | {0.81 / 0.41:.3f} | 1 | {0.41 / 0.21:.3f} | 1 |" in text
    # calibration: duckdb here is twice its published file on both queries, shifted
    cold = math.sqrt((0.41 / 0.21) * (0.81 / 0.41))
    assert f"| duckdb-parquet | results/20261110/c6a.4xlarge.json | {cold:.3f} | 2 |" in text
    assert "| krishiv | none | - | 0 | - | 0 |" in text
    assert "| q01 | 0.800 / 0.400 | - / - |" in text
    assert "## Answers (each entry against duckdb-parquet)" in text
    assert "| krishiv | 0 | 0 | 0 | 1 | 0 | 0 | 1 |" in text
    assert "| q00 | rows 2/1 |" in text
    assert "| q01 | - |" in text
    assert "No log (not run): spark." in text


def test_main_clean_run_and_no_logs(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    checkout, out = _box(tmp_path)
    (out / "krishiv.log").write_text("[0.8,0.4,0.5],\n")
    for name in ("duckdb-parquet", "krishiv"):
        (out / "answers" / name).mkdir(parents=True)
        (out / "answers" / name / "q00.txt").write_text(_BOX if name == "duckdb-parquet" else "1\n")
        (out / "answers" / name / "q01.txt").write_text(_BOX)
    args = ["--checkout", str(checkout), "--out", str(out), "--machine", "m", "--entries", "duckdb-parquet,krishiv"]
    assert sb.main([*args, "--answers"]) == 0
    text = capsys.readouterr().out
    assert "Fewer query lines than the longest log: krishiv." in text
    assert "| krishiv | 1 | 1 | 0 | 0 | 0 | 0 | 0 |" in text
    assert "No query of the 2 differs from duckdb-parquet in what could be compared." in text
    assert sb.main([*args, "--answers", "--entries", "duckdb-parquet"]) == 0
    assert "No other entry to compare." in capsys.readouterr().out
    assert sb.main([*args, "--answers", "--base", "polars"]) == 0
    assert "## Answers" not in capsys.readouterr().out
    assert "Calibration" not in text
    assert sb.main(["--checkout", str(checkout), "--out", str(tmp_path), "--machine", "m"]) == 2


def test_cpu_sums_ratios_and_background() -> None:
    assert sb.MIN_CPU_S == MIN_CPU_RATIO_S  # repeated there because the module is standard library only
    base = sb.parse_cpu(
        "idle\t0.50\t5\nq00\t2.00\t1.00\t1.0\t1.0\nq01\t4.00\t0.10\t1.0\t0.05\nq02\t1.00\t1.00\t1.0\t1.0\n"
        "noise\nq\t1\t2\t3\t4\n"
    )
    ours = sb.parse_cpu("idle\t0.00\t5\nq00\t4.00\t3.00\t1.0\t1.0\nq01\t2.00\t0.40\t1.0\t1.0\nq02\t-\t-\t-\t-\n")
    assert base.idle_cores == pytest.approx(0.1)
    assert ours.idle_cores == 0.0
    assert ours.queries == {0: [4.0, 3.0], 1: [2.0, 0.4], 2: [None, None]}
    assert sb.cpu_ratio(ours, base, "cold", 3) == (pytest.approx(1.0), 2)  # sqrt(2 * 0.5); q02 failed
    assert sb.cpu_ratio(ours, base, "hot", 3) == (pytest.approx(3.0), 1)  # q01: the base is below 0.2 s
    assert sb.cpu_ratio(ours, None, "cold", 3) == (None, 0)
    text = "\n".join(sb.cpu_lines({"base": base, "ours": ours}, "base", 3))
    assert "| base | 6.00 | 1.10 | 1.000 | 3 | 1.000 | 2 | 0.10 |" in text
    assert "| ours | 6.00 | 3.40 | 1.000 | 2 | 3.000 | 1 | 0.00 |" in text
    assert "| q01 | 4.00 / 0.10 | 2.00 / 0.40 |" in text
    assert "| q02 | 1.00 / 1.00 | - / - |" in text


def test_a_cpu_reading_that_is_mostly_background_gives_no_ratio() -> None:
    # Half a core of background; both entries use 1 CPU second a query, b takes twice as long: not 1.5x the CPU.
    # On q01 both use 20 seconds and the background is at most 5%.
    a = sb.parse_cpu("idle\t2.5\t5\nq00\t2.00\t2.00\t2.0\t2.0\nq01\t20.50\t20.50\t1.0\t1.0\n")
    b = sb.parse_cpu("idle\t2.5\t5\nq00\t3.00\t3.00\t4.0\t4.0\nq01\t21.00\t21.00\t2.0\t2.0\n")
    assert b.background("cold", 0) == pytest.approx(2 / 3)
    assert sb.cpu_ratio(b, a, "cold", 2) == (pytest.approx(21.0 / 20.5), 1)
    text = "\n".join(sb.cpu_lines({"a": a, "b": b}, "a", 2))
    assert "| q00 | 2.00* / 2.00* | 3.00* / 3.00* |" in text
    assert "| q01 | 20.50 / 20.50 | 21.00 / 21.00 |" in text
    # One noisy side is enough, and a background nobody measured counts as noisy.
    quiet = sb.parse_cpu("idle\t0\t5\nq00\t2.00\t2.00\t2.0\t2.0\n")
    unknown = sb.parse_cpu("q00\t2.00\t2.00\t2.0\t2.0\n")
    assert sb.cpu_ratio(quiet, quiet, "hot", 1) == (pytest.approx(1.0), 1)
    assert sb.cpu_ratio(a, quiet, "hot", 1) == (None, 0)
    assert sb.cpu_ratio(quiet, a, "hot", 1) == (None, 0)
    assert sb.cpu_ratio(unknown, quiet, "hot", 1) == (None, 0)


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "clickbench_samebox.sh"


def _fake_entry(checkout: Path, name: str) -> None:
    entry = checkout / name
    entry.mkdir(parents=True)
    (entry / "queries.sql").write_text("SELECT 1;\nSELECT 2;\n")
    scripts = {
        "benchmark.sh": "#!/bin/sh\necho 'Load time: 1.000'\necho '[0.3,0.2,0.1],'\necho '[0.6,0.4,0.5],'\n"
        "echo '0,1,0.3' > result.csv\n",
        "start": "#!/bin/sh\n",
        "stop": "#!/bin/sh\n",
        "check": "#!/bin/sh\n",
        "query": '#!/bin/sh\nread q\ncase "$q" in *2*) exit 1;; esac\necho "$q"\n',
    }
    for file, body in scripts.items():
        (entry / file).write_text(body)
        (entry / file).chmod(0o755)


def test_script_runs_the_entries_and_writes_the_report(tmp_path: Path) -> None:
    checkout, out, fake = tmp_path / "ClickBench", tmp_path / "out", tmp_path / "bin"
    (checkout / "lib").mkdir(parents=True)
    (checkout / "lib" / "benchmark-common.sh").write_text("#!/bin/sh\n")
    (checkout / "lib" / "benchmark-common.sh").chmod(0o755)
    _fake_entry(checkout, "duckdb-parquet")
    ours = tmp_path / "entry"
    _fake_entry(tmp_path / "stage", "entry")
    (tmp_path / "stage" / "entry").rename(ours)
    (ours / "queries.sql").write_text("SELECT 1;\n\nSELECT 2;\nSELECT 3;\n")  # the driver skips the blank line
    # An entry that keeps nothing: its benchmark.sh needs the data file and removes it, as the board's driver does
    # for BENCH_DURABLE=no; its query answers only after ./load ran again with the file back in place.
    _fake_entry(checkout, "polars")
    memory = checkout / "polars"
    (memory / "benchmark.sh").write_text(
        "#!/bin/sh\nexport BENCH_DURABLE=no\ntest -f hits.parquet || exit 7\n"
        "test $BENCH_CONCURRENT_DURATION = 0 || exit 8\necho '[0.3,0.2,0.1],'\n"
        "echo '[0.6,0.4,0.5],'\nrm -f hits.parquet loaded\n"
    )
    (memory / "load").write_text("#!/bin/sh\ntest -f hits.parquet && touch loaded\n")
    (memory / "load").chmod(0o755)
    (memory / "query").write_text('#!/bin/sh\ntest -f loaded || exit 1\nread q\necho "$q"\n')
    hits = tmp_path / "hits.parquet"
    hits.write_text("data")
    fake.mkdir()
    (fake / "sudo").write_text(f"#!/bin/sh\necho \"$*\" >>'{tmp_path}/sudo.log'\n")
    (fake / "sudo").chmod(stat.S_IRWXU)
    env = {
        **os.environ,
        "PATH": f"{fake}:{os.environ['PATH']}",
        "CB_MAX_LOAD": "100000",
        "CB_KRISHIV_ENTRY": str(ours),
        "CB_PUBLISHED_MACHINE": "",
        "CB_MACHINE": "test-box",
        "CB_HITS": str(hits),
        "CB_IDLE_SECONDS": "1",
    }
    done = subprocess.run(
        ["bash", str(SCRIPT), str(checkout), str(out), "duckdb-parquet", "polars", "krishiv", "absent"],
        env=env, capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert done.returncode == 1, done.stderr  # the entry "absent" has no benchmark.sh
    report = (out / "samebox.md").read_text()
    assert "# ClickBench on one box: test-box" in report
    assert "| krishiv | 1.000 | 2 | 1.000 | 2 |" in report
    assert (out / "krishiv.result.csv").read_text() == "0,1,0.3\n"
    assert (out / "answers" / "krishiv" / "q00.txt").read_text() == "SELECT 1;\n"
    assert not (out / "answers" / "krishiv" / "q01.txt").exists()  # a failed query leaves no file
    assert (out / "answers" / "krishiv" / "q02.txt").read_text() == "SELECT 3;\n"  # not q03: blank lines take no number
    assert (out / "answers" / "polars" / "q01.txt").read_text() == "SELECT 2;\n"
    cpu = [line.split("\t") for line in (out / "answers" / "krishiv" / "cpu.tsv").read_text().splitlines()]
    assert [row[0] for row in cpu] == ["idle", "q00", "q01", "q02"]
    assert [len(row) for row in cpu] == [3, 5, 5, 5]
    assert cpu[2] == ["q01", "-", "-", "-", "-"]  # the failed query has no CPU time
    assert float(cpu[0][1]) >= 0
    assert 1.0 <= float(cpu[0][2]) < 60  # CB_IDLE_SECONDS, as elapsed
    assert all(float(x) >= 0 for row in (cpu[1], cpu[3]) for x in row[1:3])
    assert all(0 < float(x) < 60 for row in (cpu[1], cpu[3]) for x in row[3:])
    assert "## CPU time" in report
    # One cache drop before each query's first run: 2 + 2 + 3 queries.
    assert (tmp_path / "sudo.log").read_text().count("drop_caches") == 7
    assert not list(checkout.glob("*/hits.parquet"))  # the data file is taken out of each entry again
    assert hits.read_text() == "data"
    log = (out / "samebox.log").read_text()
    assert "end entry=polars status=0" in log
    assert "skip entry=absent" in log
    assert "end entry=krishiv status=0" in log

    # A second run names the checkout's own copy: it is used as it is, not deleted before the copy.
    again = subprocess.run(
        ["bash", str(SCRIPT), str(checkout), str(out), "krishiv"],
        env={**env, "CB_KRISHIV_ENTRY": str(checkout / "krishiv")}, capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert again.returncode == 0, again.stderr
    assert (checkout / "krishiv" / "query").is_file()
    # A symbolic link to the entry is copied as the directory, not as a link.
    link = tmp_path / "link"
    link.symlink_to(ours.name)
    linked = subprocess.run(
        ["bash", str(SCRIPT), str(checkout), str(out), "krishiv"],
        env={**env, "CB_KRISHIV_ENTRY": str(link)}, capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert linked.returncode == 0, linked.stderr
    assert not (checkout / "krishiv").is_symlink()
    # A path that is no entry is refused before the copy in the checkout is touched.
    for wrong in (tmp_path / "typo", tmp_path):
        refused = subprocess.run(
            ["bash", str(SCRIPT), str(checkout), str(out), "krishiv"],
            env={**env, "CB_KRISHIV_ENTRY": str(wrong)}, capture_output=True, text=True, check=False,
        )  # fmt: skip
        assert refused.returncode == 3
        assert "is not an entry directory" in refused.stderr
        assert (checkout / "krishiv" / "query").is_file()
    assert not list(checkout.glob(".krishiv.staged.*"))

    # refusals: load above the limit, no ClickBench checkout
    busy = subprocess.run(
        ["bash", str(SCRIPT), str(checkout), str(out)], env={**env, "CB_MAX_LOAD": "-1"},
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert busy.returncode == 3
    assert "not a quiet box" in busy.stderr
    other = subprocess.run(
        ["bash", str(SCRIPT), str(tmp_path), str(out)], env=env, capture_output=True, text=True, check=False
    )
    assert other.returncode == 3
    assert "not a ClickBench checkout" in other.stderr
    gone = subprocess.run(
        ["bash", str(SCRIPT), str(checkout), str(out)], env={**env, "CB_HITS": str(tmp_path / "none")},
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert gone.returncode == 3
    assert "is no file" in gone.stderr


def test_an_old_three_column_cpu_file_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Without the elapsed columns no reading could be told clean and every ratio would be missing without a word.
    with pytest.raises(ValueError, match=r"q00: cpu\.tsv has the old three-column form"):
        sb.parse_cpu("idle\t0.5\t5\nq00\t2.00\t1.00\n")
    checkout, out = _box(tmp_path)
    (out / "answers" / "krishiv").mkdir(parents=True)
    (out / "answers" / "krishiv" / "cpu.tsv").write_text("q00\t2.00\t1.00\n")
    args = ["--checkout", str(checkout), "--out", str(out), "--machine", "m", "--entries", "krishiv", "--answers"]
    assert sb.main(args) == 2
    assert "old three-column form" in capsys.readouterr().err


def test_script_refuses_a_bash_without_epochrealtime(tmp_path: Path) -> None:
    # Unset, the variable loses its meaning as in a bash below 5.0: every elapsed time would read 0.
    done = subprocess.run(
        ["bash", "-c", 'unset EPOCHREALTIME; . "$0" "$@"', str(SCRIPT), str(tmp_path), str(tmp_path / "out")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 3, done.stderr
    assert "no EPOCHREALTIME" in done.stderr
