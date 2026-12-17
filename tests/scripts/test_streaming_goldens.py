# SPDX-License-Identifier: Apache-2.0
"""The GOLD-S files are well formed, and every case is either run by Krishiv or listed as excluded with a reason."""

from __future__ import annotations

import json
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2] / "tests" / "spark-golden" / "streaming"
TOPICS = ["batch-ids", "errors", "foreach-batch", "triggers"]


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
