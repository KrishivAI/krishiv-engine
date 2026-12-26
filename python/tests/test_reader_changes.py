# SPDX-License-Identifier: Apache-2.0
"""``spark.read.changes`` (PySpark 4.2): options are checked as Spark checks them; no catalog serves changes yet."""

from __future__ import annotations

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError
from krishiv.sql import SparkSession


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


@pytest.mark.parametrize(
    ("options", "condition"),
    [
        ({}, "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE"),
        ({"startingVersion": 1, "computeUpdates": True}, "UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE"),
        ({"endingVersion": 1}, "INVALID_CDC_OPTION.MISSING_STARTING_VERSION"),
        ({"startingTimestamp": "nope"}, "INVALID_CDC_OPTION.INVALID_TIMESTAMP"),
    ],
)
def test_the_options_are_checked_before_the_refusal(
    spark: SparkSession, options: dict[str, object], condition: str
) -> None:
    with pytest.raises(AnalysisException) as e:
        spark.read.options(**options).changes("t")
    assert e.value.getCondition() == condition


def test_a_schema_and_a_name_that_is_not_text_are_refused(spark: SparkSession) -> None:
    with pytest.raises(AnalysisException) as e:
        spark.read.schema("a INT").changes("t")
    assert e.value.getCondition() == "_LEGACY_ERROR_TEMP_1189"
    with pytest.raises(PySparkTypeError):
        spark.read.changes(1)  # ty: ignore[invalid-argument-type]


def test_as_table_is_refused_by_name(spark: SparkSession) -> None:
    with pytest.raises(Exception, match="asTable") as e:
        spark.range(1).asTable()
    assert e.value.getCondition() == "KRISHIV_UNSUPPORTED_FEATURE"  # ty: ignore[unresolved-attribute]
