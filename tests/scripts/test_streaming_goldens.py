# SPDX-License-Identifier: Apache-2.0
"""The GOLD-S files are well formed, and every case is either run by Krishiv or listed as excluded with a reason."""

from __future__ import annotations

import json
import pathlib
import re

import pytest

from streaming_golden_lib import scrub

ROOT = pathlib.Path(__file__).resolve().parents[2] / "tests" / "spark-golden" / "streaming"
TOPICS = ["batch-ids", "errors", "foreach-batch", "rtm", "triggers"]


def cases(topic: str) -> list[dict]:
    return json.loads((ROOT / topic / "spark-4.2.0.json").read_text())["cases"]


@pytest.mark.parametrize("topic", TOPICS)
def test_header(topic: str) -> None:
    doc = json.loads((ROOT / topic / "spark-4.2.0.json").read_text())
    assert doc["format_version"] == 1
    assert doc["spark_version"] == "4.2.0"
    assert doc["status"] == "oracle"
    assert (ROOT.parents[2] / doc["generator"]).is_file()


@pytest.mark.parametrize("topic", TOPICS)
def test_case_ids_are_unique_and_described(topic: str) -> None:
    ids = [c["id"] for c in cases(topic)]
    assert ids
    assert len(ids) == len(set(ids))
    assert all(c["what"] and c["observed"] for c in cases(topic))


@pytest.mark.parametrize("path", sorted(ROOT.rglob("*.json")), ids=lambda p: str(p.relative_to(ROOT)))
def test_no_host_path_is_recorded(path: pathlib.Path) -> None:
    text = path.read_text()
    assert "/home/" not in text
    assert not re.search(r'File \\"[^"\\]*/', text), "a traceback frame holds a path"


def test_scrub_replaces_traceback_paths() -> None:
    frame = '  File "/a b/site-packages/py4j/clientserver.py", line 644, in _call_proxy\nValueError: boom'
    assert scrub(frame, "/work") == '  File "clientserver.py", line <n>, in _call_proxy\nValueError: boom'


def test_scrub_replaces_every_form_of_the_work_directory() -> None:
    work = "/tmp/a b/é[1]"
    for form in (work, "/tmp/a%20b/é[1]", "/tmp/a%20b/%C3%A9%5B1%5D"):
        assert scrub(f"file:{form}/t", work) == "file:<dir>/t"


def test_scrub_drops_the_underline_of_a_traceback_frame_only() -> None:
    frame = '  File "/x/a.py", line 3, in f\n    return g(1)\n           ^^^^\nValueError: boom'
    assert scrub(frame, "/work") == '  File "a.py", line <n>, in f\n    return g(1)\nValueError: boom'
    parse_error = "== SQL ==\nSELEC 1\n^^^"
    assert scrub(parse_error, "/work") == parse_error


def test_exclusions_match_the_cases() -> None:
    doc = json.loads((ROOT / "exclusions.json").read_text())
    listed = [e["case"] for e in doc["exclusions"]]
    assert listed == sorted(set(listed)), "sorted, no duplicates"
    assert listed == sorted(f"{t}/{c['id']}" for t in TOPICS for c in cases(t)), "no runner yet: every case is listed"
    assert all(e["reason"] and e["owner_step"] for e in doc["exclusions"])


# --- T009: Spark Real-Time Mode parity matrix -----------------------------------------------------------------


def by_id(rows: list[dict], field: str | None = None) -> dict[str, dict]:
    """Rows by id; a repeated id fails here, because a dict would drop the first row silently."""
    ids = [r["id"] for r in rows]
    assert len(ids) == len(set(ids)), "duplicate ids"
    return {r["id"]: r[field] if field else r for r in rows}


def rtm(version: str) -> dict[str, dict]:
    doc = json.loads((ROOT / "rtm" / f"spark-{version}.json").read_text())
    assert doc["spark_version"] == version
    return by_id(doc["cases"], "observed")


def test_rtm_stateless_set_runs_on_4_2() -> None:
    seen = rtm("4.2.0")
    for case in ["select", "filter-project"]:
        assert seen[case] == {"kind": "ran"}, case


@pytest.mark.parametrize(
    ("case", "cause"),
    [
        ("aggregation", "STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"),
        ("window-aggregation", "STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"),
        ("drop-duplicates", "STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"),
        ("session-window", "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION"),
        ("stream-stream-join", "STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"),
    ],
)
def test_rtm_stateful_shapes_are_rejected_on_4_2(case: str, cause: str) -> None:
    observed = rtm("4.2.0")[case]
    assert observed["kind"] == "error"
    assert observed["cause"] == cause


@pytest.mark.parametrize(
    ("case", "cause"),
    [
        ("output-append", "STREAMING_REAL_TIME_MODE.OUTPUT_MODE_NOT_SUPPORTED"),
        ("source-rate", "STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED"),
    ],
)
def test_rtm_limits_on_4_2(case: str, cause: str) -> None:
    assert rtm("4.2.0")[case]["cause"] == cause


def test_rtm_preview_column_has_the_same_cases() -> None:
    assert list(rtm("4.3.0")) == list(rtm("4.2.0"))


def test_every_beyond_rtm_row_names_its_test() -> None:
    doc = json.loads((ROOT / "rtm" / "beyond.json").read_text())
    rows = by_id(doc["rows"])
    assert set(rows) == {
        "delta-source",
        "delta-sink",
        "iceberg-source",
        "iceberg-sink",
        "file-source",
        "table-source",
        "kafka-source",
        "foreach-batch",
        "session-window",
        "stream-stream-join",
        "python-transform-with-state",
        "python-apply-in-pandas-with-state",
        "output-append",
        "output-complete",
        "output-changelog",
    }
    tests = [r["test"] for r in rows.values()]
    assert len(tests) == len(set(tests))
    assert all(r["owner_step"] and r["status"] == "planned" for r in rows.values())


def test_only_the_two_extensions_need_an_opt_in() -> None:
    doc = json.loads((ROOT / "rtm" / "beyond.json").read_text())
    assert sorted(r["id"] for r in doc["rows"] if r["opt_in_on_rtm_trigger"]) == [
        "session-window",
        "stream-stream-join",
    ]


def test_rtm_4_3_adds_exactly_the_stateful_update_shapes() -> None:
    before, after = rtm("4.2.0"), rtm("4.3.0")
    newly = {c for c in before if before[c]["kind"] == "error" and after[c]["kind"] == "ran"}
    assert newly == {"aggregation", "window-aggregation", "drop-duplicates"}
    assert not {c for c in before if before[c]["kind"] == "ran" and after[c]["kind"] == "error"}
