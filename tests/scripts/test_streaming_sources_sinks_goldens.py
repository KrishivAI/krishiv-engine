# SPDX-License-Identifier: Apache-2.0
"""The S10b streaming goldens and their generators name the same cases (no Spark needed)."""

from __future__ import annotations

import importlib
import json
import pathlib
import sys

import pytest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

TOPICS = ["file-source", "rate", "sinks"]


@pytest.mark.parametrize("topic", TOPICS)
def test_golden_holds_exactly_the_generator_cases(topic: str) -> None:
    module = importlib.import_module(f"gen_streaming_{topic.replace('-', '_')}_goldens")
    path = HERE.parent / "spark-golden" / "streaming" / topic / "spark-4.2.0.json"
    golden = json.loads(path.read_text())
    assert golden["spark_version"] == "4.2.0"
    assert sorted(c["id"] for c in golden["cases"]) == sorted(module.CASES)
