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

TOPICS = ["file-source", "python-source", "rate", "sinks"]


@pytest.mark.parametrize("topic", TOPICS)
def test_golden_holds_exactly_the_generator_cases(topic: str) -> None:
    module = importlib.import_module(f"gen_streaming_{topic.replace('-', '_')}_goldens")
    paths = sorted((HERE.parent / "spark-golden" / "streaming" / topic).glob("spark-*.json"))
    assert "spark-4.2.0.json" in [p.name for p in paths]
    for path in paths:
        golden = json.loads(path.read_text())
        assert path.name == f"spark-{golden['spark_version']}.json"
        assert sorted(c["id"] for c in golden["cases"]) == sorted(module.CASES)
