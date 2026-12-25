# SPDX-License-Identifier: Apache-2.0
"""The streaming source and sink goldens and their generators name the same cases (no Spark needed)."""

from __future__ import annotations

import importlib
import json
import pathlib
import sys

import pytest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

# Topic -> the Spark versions that have a golden file.
TOPICS = {
    "file-source": ["4.2.0"],
    "progress": ["3.5.9", "4.2.0", "4.3.0"],
    "python-source": ["4.0.0", "4.1.0", "4.2.0"],
    "rate": ["4.2.0"],
    "refusals": ["4.2.0"],
    "sinks": ["4.2.0"],
}


@pytest.mark.parametrize("topic", TOPICS)
def test_golden_holds_exactly_the_generator_cases(topic: str) -> None:
    module = importlib.import_module(f"gen_streaming_{topic.replace('-', '_')}_goldens")
    paths = sorted((HERE.parent / "spark-golden" / "streaming" / topic).glob("spark-*.json"))
    assert [p.name for p in paths] == [f"spark-{version}.json" for version in TOPICS[topic]]
    for path in paths:
        golden = json.loads(path.read_text())
        assert path.name == f"spark-{golden['spark_version']}.json"
        assert sorted(c["id"] for c in golden["cases"]) == sorted(module.CASES)


@pytest.mark.parametrize("version", TOPICS["python-source"])
def test_only_the_expected_python_source_cases_end_in_an_error(version: str) -> None:
    """The capture stores any exception a case raises, so a generator bug would look like Spark's answer."""
    path = HERE.parent / "spark-golden" / "streaming" / "python-source" / f"spark-{version}.json"
    cases = json.loads(path.read_text())["cases"]
    escaped = {c["id"] for c in cases if isinstance(c["observed"], dict) and c["observed"].get("kind") == "error"}
    assert escaped == {"batch-read-of-stream-source", "unregistered"}
