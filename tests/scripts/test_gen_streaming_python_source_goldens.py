# SPDX-License-Identifier: Apache-2.0
"""The pure helpers of the Python streaming source golden generator (no Spark needed)."""

from __future__ import annotations

import pathlib
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from gen_streaming_python_source_goldens import short, since

TRACE = """Job aborted due to stage failure: Task 0 in stage 3.0 failed 1 times, most recent failure: \
Lost task 0.0 in stage 3.0 (TID 7) (3f2a1b executor driver): org.apache.spark.api.python.PythonException: Traceback
  File "/opt/spark/python/lib/pyspark.zip/pyspark/worker.py", line 3305, in main
    process()
ValueError: read failed
pyspark.errors.exceptions.base.PySparkRuntimeError: [DATA_SOURCE_INVALID] bad
ValueError: read failed
org.apache.spark.SparkException: not a Python line
java.lang.IllegalStateException: nor this one
"""
SHORT = """Job aborted due to stage failure: Task 0 in stage <n> failed 1 times, most recent failure: \
Lost task 0.0 in stage <n> (TID <n>) (<n> executor driver): org.apache.spark.api.python.PythonException: Traceback
ValueError: read failed
pyspark.errors.exceptions.base.PySparkRuntimeError: [DATA_SOURCE_INVALID] bad"""


def test_short_keeps_the_first_line_and_each_python_exception_line_once() -> None:
    assert short(TRACE) == SHORT


def test_short_leaves_one_line_text_but_for_task_numbers() -> None:
    assert short("read failed at /tmp/x, line 3") == "read failed at /tmp/x, line 3"
    assert short("in stage 12.1 (TID 40)") == "in stage <n> (TID <n>)"


def test_short_goes_into_dicts_and_keeps_other_values() -> None:
    assert short({"a": {"msg": "x\n  y\nKeyError: 'k'"}, "n": 3, "none": None}) == {
        "a": {"msg": "x\nKeyError: 'k'"},
        "n": 3,
        "none": None,
    }


@pytest.mark.parametrize(
    ("version", "expected"),
    [("3.5.9", False), ("4.0.0", False), ("4.1.0", True), ("4.2.0", True), ("5.0.0", True)],
)
def test_since_compares_major_then_minor(version: str, expected: bool) -> None:
    assert since(SimpleNamespace(spark=SimpleNamespace(version=version)), 4, 1) is expected
