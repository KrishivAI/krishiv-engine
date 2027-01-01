# SPDX-License-Identifier: Apache-2.0
"""Members that Spark's classic sessions refuse, and ``Column.transform``. Expected values: a Spark 4.2.1 run."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any

import pytest

from krishiv.errors import AnalysisException, PySparkRuntimeError, PySparkValueError
from krishiv.sql import SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.mark.parametrize(
    ("name", "call"),
    [
        ("client", lambda s: s.client),
        ("copyFromLocalToFs", lambda s: s.copyFromLocalToFs("a", "b")),
        ("registerProgressHandler", lambda s: s.registerProgressHandler(print)),
        ("removeProgressHandler", lambda s: s.removeProgressHandler(print)),
        ("clearProgressHandlers", lambda s: s.clearProgressHandlers()),
    ],
)
def test_connect_only_session_members(spark: SparkSession, name: str, call: Callable[[SparkSession], Any]) -> None:
    with pytest.raises(PySparkRuntimeError) as info:
        call(spark)
    assert info.value.getCondition() == "ONLY_SUPPORTED_WITH_SPARK_CONNECT"
    assert info.value.getSqlState() == "0A000"
    assert info.value.getMessageParameters() == {"feature": f"SparkSession.{name}"}
    assert str(info.value) == (
        f"[ONLY_SUPPORTED_WITH_SPARK_CONNECT] SparkSession.{name} is only supported with Spark Connect; "
        "however, the current Spark session does not use Spark Connect."
    )


def test_execution_info_is_refused(spark: SparkSession) -> None:
    with pytest.raises(PySparkValueError) as info:
        _ = spark.range(1).executionInfo
    assert info.value.getCondition() == "CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF"
    assert info.value.getSqlState() == "0A000"
    assert info.value.getMessageParameters() == {"member": "queryExecution"}
    assert str(info.value) == (
        "[CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF] Calling property or member 'queryExecution' is not supported "
        "in PySpark Classic, please use Spark Connect instead."
    )


def test_refused_properties_do_not_break_getmembers(spark: SparkSession) -> None:
    assert "client" not in dict(inspect.getmembers(spark))
    # On a batch frame `inspect.getmembers` fails in Spark as well: `writeStream` raises an AnalysisException,
    # which is no AttributeError. So each member is read on its own, and `writeStream` is the only such refusal.
    frame = spark.range(1)
    refused = {}
    present = set()
    for name in dir(frame):
        try:
            getattr(frame, name)
            present.add(name)
        except AttributeError:
            pass
        except AnalysisException as e:
            refused[name] = e.getCondition()
    assert refused == {"writeStream": "WRITE_STREAM_NOT_ALLOWED"}
    assert "executionInfo" not in present


def test_add_artifacts_takes_one_kind(spark: SparkSession) -> None:
    with pytest.raises(PySparkValueError) as info:
        spark.addArtifacts("x", pyfile=True, file=True)
    assert info.value.getCondition() == "INVALID_MULTIPLE_ARGUMENT_CONDITIONS"
    assert info.value.getMessageParameters() == {
        "arg_names": "'pyfile', 'archive' and/or 'file'",
        "condition": "True together",
    }
    assert str(info.value) == (
        "[INVALID_MULTIPLE_ARGUMENT_CONDITIONS] ['pyfile', 'archive' and/or 'file'] cannot be True together."
    )


def test_column_transform_calls_the_function(spark: SparkSession) -> None:
    df = spark.createDataFrame([(" a ",)], ["v"])
    out = df.select(df.v.transform(F.trim).transform(F.upper).alias("r")).collect()
    assert [r.r for r in out] == ["A"]
    not_a_function: Any = 3
    with pytest.raises(TypeError, match="'int' object is not callable"):
        df.v.transform(not_a_function)
