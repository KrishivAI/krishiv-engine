# SPDX-License-Identifier: Apache-2.0
"""The GOLD-S files are well formed, and every case is either run by Krishiv or listed as excluded with a reason."""

from __future__ import annotations

import json
import pathlib

import pytest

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


def test_exclusions_match_the_cases() -> None:
    doc = json.loads((ROOT / "exclusions.json").read_text())
    listed = [e["case"] for e in doc["exclusions"]]
    assert listed == sorted(set(listed)), "sorted, no duplicates"
    assert listed == sorted(f"{t}/{c['id']}" for t in TOPICS for c in cases(t)), "no runner yet: every case is listed"
    assert all(e["reason"] and e["owner_step"] for e in doc["exclusions"])


# --- T009: Spark Real-Time Mode parity matrix -----------------------------------------------------------------


def rtm(version: str) -> dict[str, dict]:
    doc = json.loads((ROOT / "rtm" / f"spark-{version}.json").read_text())
    assert doc["spark_version"] == version
    return {c["id"]: c["observed"] for c in doc["cases"]}


def test_rtm_stateless_set_runs_on_4_2() -> None:
    seen = rtm("4.2.0")
    for case in ["select", "filter-project"]:
        assert seen[case] == {"kind": "ran"}, case


@pytest.mark.parametrize(
    "case",
    ["aggregation", "window-aggregation", "drop-duplicates", "session-window", "stream-stream-join"],
)
def test_rtm_stateful_shapes_are_rejected_on_4_2(case: str) -> None:
    observed = rtm("4.2.0")[case]
    assert observed["kind"] == "error"
    assert observed["cause"].startswith("STREAMING_"), observed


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
    rows = {r["id"]: r for r in doc["rows"]}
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
