# SPDX-License-Identifier: Apache-2.0
"""The ``spark.catalog`` methods PySpark 4.2.0 added: each runs the SQL it names."""

from __future__ import annotations

import pytest

from krishiv.errors import AnalysisException, PySparkValueError
from krishiv.sql import SparkSession
from krishiv.sql.catalog import TablePartition

pytest.importorskip("pyarrow")


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


def test_database_create_and_drop(spark: SparkSession) -> None:
    spark.catalog.createDatabase("db_i4b")
    assert spark.catalog.databaseExists("db_i4b")
    spark.catalog.createDatabase("db_i4b", ifNotExists=True)
    with pytest.raises(AnalysisException):
        spark.catalog.createDatabase("db_i4b")
    spark.catalog.dropDatabase("db_i4b")
    assert not spark.catalog.databaseExists("db_i4b")
    spark.catalog.dropDatabase("db_i4b", ifExists=True)
    with pytest.raises(AnalysisException):
        spark.catalog.dropDatabase("db_i4b")


def test_drop_table_and_view(spark: SparkSession) -> None:
    spark.sql("CREATE TABLE t_i4b (id INT) USING parquet")
    spark.sql("CREATE VIEW v_i4b AS SELECT 1 AS c")
    spark.catalog.dropTable("t_i4b")
    spark.catalog.dropView("v_i4b")
    assert not spark.catalog.tableExists("t_i4b")
    assert not spark.catalog.tableExists("v_i4b")
    spark.catalog.dropTable("t_i4b", ifExists=True)
    spark.catalog.dropView("v_i4b", ifExists=True)
    with pytest.raises(AnalysisException):
        spark.catalog.dropTable("t_i4b")


def test_list_views_and_properties(spark: SparkSession) -> None:
    spark.sql("CREATE VIEW v_i4b AS SELECT 1 AS c")
    spark.sql("CREATE TABLE t_i4b (id INT) USING parquet TBLPROPERTIES ('k' = 'v')")
    assert "v_i4b" in [v.name for v in spark.catalog.listViews()]
    assert "t_i4b" not in [v.name for v in spark.catalog.listViews()]
    assert [v.name for v in spark.catalog.listViews(pattern="v_i4*")] == ["v_i4b"]
    assert spark.catalog.getTableProperties("t_i4b")["k"] == "v"
    assert "CREATE" in spark.catalog.getCreateTableString("t_i4b").upper()


def test_truncate_analyze_partitions(spark: SparkSession) -> None:
    spark.sql("CREATE TABLE t_i4b (id INT, p INT) USING parquet PARTITIONED BY (p)")
    spark.sql("INSERT INTO t_i4b PARTITION (p = 1) SELECT 1")
    assert spark.catalog.listPartitions("t_i4b") == [TablePartition(partition="p=1")]
    spark.catalog.analyzeTable("t_i4b")
    spark.catalog.analyzeTable("t_i4b", noScan=True)
    spark.catalog.truncateTable("t_i4b")
    assert spark.table("t_i4b").count() == 0


def test_list_views_skips_a_table_named_like_a_temp_view(spark: SparkSession) -> None:
    spark.sql("CREATE TABLE same_i4b (id INT) USING parquet")
    spark.range(1).createOrReplaceTempView("same_i4b")
    assert [v.tableType for v in spark.catalog.listViews(pattern="same_i4b")] == ["TEMPORARY"]
    spark.catalog.dropTempView("same_i4b")
    spark.catalog.dropTable("same_i4b")


def test_catalog_literals_refuse_quotes_when_strings_are_escaped(spark: SparkSession) -> None:
    spark.conf.set("spark.sql.parser.escapedStringLiterals", "true")
    try:
        with pytest.raises(PySparkValueError):
            spark.catalog.listViews(pattern="a'b")
    finally:
        spark.conf.unset("spark.sql.parser.escapedStringLiterals")
