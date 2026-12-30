# SPDX-License-Identifier: Apache-2.0
"""Delta tables are built into the wheel: the CI wheel build once had no ``delta`` feature, so every Delta write,
DML and MERGE failed with DATA_SOURCE_NOT_FOUND. This writes and reads a table through the installed wheel."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from krishiv.sql import SparkSession
from krishiv.sql.dataframe import DataFrame
from krishiv.sql.readwriter import DataFrameReader


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


def test_a_delta_table_is_written_appended_and_read_back(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"]).write.format("delta").save(path)
    spark.createDataFrame([(3, "c")], ["id", "v"]).write.format("delta").mode("append").save(path)
    rows = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r["id"], r["v"]) for r in rows] == [(1, "a"), (2, "b"), (3, "c")]
    assert (tmp_path / "t" / "_delta_log").is_dir()


def test_delta_dml_and_merge_run_in_the_wheel(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "d")
    spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "v"]).write.format("delta").save(path)
    spark.sql(f"UPDATE delta.`{path}` SET v = 'x' WHERE id = 1")
    spark.sql(f"DELETE FROM delta.`{path}` WHERE id = 2")
    after_delete = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r["id"], r["v"]) for r in after_delete] == [(1, "x"), (3, "c")]
    spark.createDataFrame([(3, "m"), (4, "n")], ["id", "v"]).createOrReplaceTempView("src")
    spark.sql(
        f"MERGE INTO delta.`{path}` t USING src s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"
    )
    rows = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r["id"], r["v"]) for r in rows] == [(1, "x"), (3, "m"), (4, "n")]


def test_a_delta_path_with_forward_slashes_resolves(spark: SparkSession, tmp_path: Path) -> None:
    # On Windows `as_posix()` gives a drive path with forward slashes (`C:/...`), which SQL must take as a path
    # table as it takes `C:\...`; elsewhere it is the plain path.
    path = (tmp_path / "f").as_posix()
    spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"]).write.format("delta").save(path)
    spark.sql(f"UPDATE delta.`{path}` SET v = 'x' WHERE id = 2")
    rows = spark.sql(f"SELECT id, v FROM delta.`{path}` ORDER BY id").collect()
    assert [(r["id"], r["v"]) for r in rows] == [(1, "a"), (2, "x")]


@pytest.mark.parametrize("spelling", ["native", "posix"])
def test_create_and_insert_by_a_delta_path_keep_its_drive(spark: SparkSession, tmp_path: Path, spelling: str) -> None:
    # On Windows the runner's working directory and its temp directory are on different drives, so a path that
    # lost its drive (`/C:/...` read on the current drive) would land, or be looked up, on the wrong one.
    # `native` is `C:\...` on Windows, `posix` `C:/...`; both are the same `/tmp/...` path elsewhere.
    target = tmp_path / spelling
    path = str(target) if spelling == "native" else target.as_posix()
    spark.sql(f"CREATE TABLE delta.`{path}` (id INT) USING delta")
    assert (target / "_delta_log").is_dir()
    spark.sql(f"INSERT INTO delta.`{path}` VALUES (1), (2)")
    rows = spark.read.format("delta").load(str(target)).orderBy("id").collect()
    assert [r["id"] for r in rows] == [1, 2]


def test_reader_options_reach_a_delta_table_read_by_name(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "v")
    spark.createDataFrame([(1,), (2,)], ["id"]).write.format("delta").save(path)
    spark.createDataFrame([(3,)], ["id"]).write.format("delta").mode("append").save(path)
    # A SQL literal drops the backslashes of a Windows path: spell it with `/`.
    spark.sql(f"CREATE TABLE by_name_v USING delta LOCATION '{Path(path).as_posix()}'")
    # Delta time travel is not read yet: it is refused, never answered with the latest rows. A version
    # that does not exist is refused the same way.
    for key, value in [("versionAsOf", 0), ("versionAsOf", 99), ("timestampAsOf", "2020-01-01")]:
        with pytest.raises(Exception, match=r"(?i)time travel"):
            spark.read.option(key, value).table("by_name_v").collect()

    def change_feed(read: Callable[[DataFrameReader], DataFrame]) -> int | str:
        try:
            return read(spark.read.option("readChangeFeed", "true").option("startingVersion", 0)).count()
        except Exception as e:
            return type(e).__name__

    assert change_feed(lambda r: r.table("by_name_v")) == change_feed(lambda r: r.format("delta").load(path))
    assert spark.read.table("by_name_v").count() == 3
    assert spark.table("by_name_v").count() == 3
