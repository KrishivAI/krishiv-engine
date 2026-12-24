# SPDX-License-Identifier: Apache-2.0
"""``spark.read.option(..).table(name)``: as Spark, a table or view ignores the options that do not concern it,
refuses time travel by its name, and takes no user schema."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv.errors import AnalysisException, ParseException
from krishiv.sql import SparkSession


@pytest.fixture
def spark(tmp_path: Path) -> SparkSession:
    session = SparkSession.builder.config("spark.sql.warehouse.dir", str(tmp_path)).create()
    session.sql("CREATE TABLE reader_t USING parquet AS SELECT * FROM VALUES (1), (2) t(id)")
    session.sql("CREATE OR REPLACE TEMP VIEW reader_v AS SELECT * FROM reader_t")
    return session


@pytest.mark.parametrize("name", ["reader_t", "reader_v"])
@pytest.mark.parametrize(("key", "value"), [("header", "true"), ("pathGlobFilter", "*.none")])
def test_an_option_that_does_not_concern_the_relation_is_ignored(
    spark: SparkSession, name: str, key: str, value: str
) -> None:
    assert spark.read.option(key, value).table(name).count() == 2


@pytest.mark.parametrize("name", ["reader_t", "reader_v"])
def test_time_travel_is_refused(spark: SparkSession, name: str) -> None:
    with pytest.raises(AnalysisException) as e:
        spark.read.option("versionAsOf", 0).table(name).collect()
    assert e.value.getCondition() == "UNSUPPORTED_FEATURE.TIME_TRAVEL"


def test_the_at_syntax_is_a_parse_error_while_off(spark: SparkSession) -> None:
    spark.conf.set("spark.sql.timeTravel.atSyntax.enabled", "false")
    with pytest.raises(ParseException) as e:
        spark.sql("SELECT * FROM reader_t@v1").collect()
    assert e.value.getCondition() == "UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX"


def test_a_user_schema_with_table_is_refused(spark: SparkSession) -> None:
    with pytest.raises(AnalysisException, match="_LEGACY_ERROR_TEMP_1189"):
        spark.read.schema("x INT").table("reader_t")
