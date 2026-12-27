# SPDX-License-Identifier: Apache-2.0
"""``df.cache`` / ``persist`` / ``unpersist`` and the catalog calls behind them."""

from __future__ import annotations

import pytest

from krishiv.sql import DataFrame, SparkSession
from krishiv.storagelevel import StorageLevel

pa = pytest.importorskip("pyarrow")


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


def rows(df: DataFrame) -> list[tuple[int, str | None]]:
    out = [(r["age"], r["name"]) for r in df.collect()]
    out.sort()
    return out


def test_cache_and_unpersist(spark: SparkSession) -> None:
    df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
    assert not df.is_cached
    assert df.storageLevel == StorageLevel(False, False, False, False)
    df = df.cache()
    assert df.storageLevel == StorageLevel.MEMORY_AND_DISK
    assert rows(df) == [(2, "Alice"), (5, "Bob")]
    assert df.is_cached
    assert df.count() == 2
    df = df.unpersist()
    assert not df.is_cached
    assert df.storageLevel == StorageLevel(False, False, False, False)
    assert rows(df) == [(2, "Alice"), (5, "Bob")]


def test_cache_acts_on_the_frame_itself(spark: SparkSession) -> None:
    """PySpark's idiom: ``df.cache()`` on its own line marks ``df`` and returns it."""
    df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
    assert df.cache() is df
    assert df.count() == 2
    assert df.is_cached
    # Already cached: the first registration's level stays, as in Spark.
    assert df.persist(StorageLevel.DISK_ONLY) is df
    assert df.storageLevel == StorageLevel.MEMORY_AND_DISK
    assert df.unpersist() is df
    assert df.persist(StorageLevel.DISK_ONLY) is df
    assert df.storageLevel == StorageLevel.DISK_ONLY
    assert df.unpersist() is df
    assert not df.is_cached
    assert df.count() == 2
    assert not df.is_cached


def test_persist_levels(spark: SparkSession) -> None:
    df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
    for level in (
        StorageLevel.MEMORY_ONLY,
        StorageLevel.MEMORY_ONLY_2,
        StorageLevel.MEMORY_AND_DISK,
        StorageLevel.MEMORY_AND_DISK_2,
        StorageLevel.DISK_ONLY,
        StorageLevel.DISK_ONLY_2,
        StorageLevel.OFF_HEAP,
    ):
        df = df.persist(level)
        assert df.storageLevel == level
        assert df.count() == 2
        assert df.is_cached
        df = df.unpersist()
        assert not df.is_cached
    with pytest.raises(Exception, match="storageLevel"):
        df.persist("MEMORY_ONLY")  # ty: ignore[invalid-argument-type]


def test_cached_frame_keeps_the_view_it_was_made_from(spark: SparkSession) -> None:
    """The rows and the cache state after each step are what Spark 4.2.0 answered to the same steps."""
    df = spark.createDataFrame([(1, "a")], ["age", "name"])
    df.createOrReplaceTempView("t")
    cached = spark.table("t").cache()
    assert cached.count() == 1
    assert cached.is_cached
    # Replacing the view uncaches the old plan; the frame still reads the view it was made from.
    spark.createDataFrame([(2, "b")], ["age", "name"]).createOrReplaceTempView("t")
    assert rows(cached) == [(1, "a")]
    assert not cached.is_cached
    assert rows(spark.table("t")) == [(2, "b")]
    spark.catalog.refreshTable("t")
    assert rows(cached) == [(1, "a")]
    assert not cached.is_cached
    # Caching the frame again caches its own plan, not the new view's.
    assert cached.cache().is_cached
    assert rows(cached) == [(1, "a")]
    assert not spark.catalog.isCached("t")
    spark.catalog.clearCache()
    assert not cached.is_cached
    assert rows(cached) == [(1, "a")]


def test_catalog_cache_calls(spark: SparkSession) -> None:
    df = spark.createDataFrame([(1, "a")], ["age", "name"])
    df.createOrReplaceTempView("t")
    assert not spark.catalog.isCached("t")
    assert not spark.catalog.isCached("missing")
    spark.catalog.cacheTable("t")
    assert spark.catalog.isCached("t")
    spark.catalog.uncacheTable("t")
    assert not spark.catalog.isCached("t")
    spark.catalog.cacheTable("t", StorageLevel.DISK_ONLY)
    assert spark.catalog.isCached("t")
    spark.catalog.clearCache()
    assert not spark.catalog.isCached("t")


def test_sql_clear_cache(spark: SparkSession) -> None:
    df = spark.createDataFrame([(1, "a")], ["age", "name"])
    df.createOrReplaceTempView("t")
    cached = spark.table("t").cache()
    assert cached.count() == 1
    spark.sql("CLEAR CACHE")
    assert not cached.is_cached


def test_catalog_cache_calls_check_argument_types(spark: SparkSession) -> None:
    catalog = spark.catalog
    for call in (
        catalog.uncacheTable,
        catalog.refreshTable,
        catalog.refreshByPath,
        catalog.isCached,
        catalog.cacheTable,
    ):
        with pytest.raises(TypeError):
            call(1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        catalog.cacheTable("t", "MEMORY_ONLY")  # ty: ignore[invalid-argument-type]


def test_refresh_by_path_and_refresh_table(spark: SparkSession) -> None:
    spark.createDataFrame([(1, "a")], ["age", "name"]).createOrReplaceTempView("t")
    cached = spark.table("t").cache()
    assert cached.count() == 1
    spark.catalog.refreshByPath("/no/such/dir")
    assert spark.catalog.refreshTable("t").count() == 1


def test_storage_level_repr_str_and_equality() -> None:
    level = StorageLevel(True, True, False, True, 2)
    assert repr(level) == "StorageLevel(True, True, False, True, 2)"
    assert str(level) == "Disk Memory Deserialized 2x Replicated"
    assert str(StorageLevel.MEMORY_ONLY) == "Memory Deserialized 1x Replicated"
    assert str(StorageLevel.OFF_HEAP) == "Disk Memory OffHeap Serialized 1x Replicated"
    assert str(StorageLevel(False, False, False, False)) == "Serialized 1x Replicated"
    assert level == StorageLevel(True, True, False, True, 2)
    assert level != StorageLevel.MEMORY_AND_DISK
    assert level != "Disk"


def test_local_checkpoint_fixes_the_rows(spark: SparkSession) -> None:
    df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
    cp = df.localCheckpoint()
    assert rows(cp) == [(2, "Alice"), (5, "Bob")]
    assert not cp.is_cached
    assert rows(df.localCheckpoint(eager=False, storageLevel=StorageLevel.DISK_ONLY)) == rows(df)


def test_checkpoint_needs_a_directory(spark: SparkSession, tmp_path) -> None:
    df = spark.createDataFrame([(2, "Alice")], ["age", "name"])
    with pytest.raises(Exception, match="Checkpoint directory has not been set"):
        df.checkpoint()
    spark.conf.set("spark.checkpoint.dir", str(tmp_path / "cp"))
    assert rows(df.checkpoint()) == [(2, "Alice")]


def test_checkpoint_arguments_are_checked(spark: SparkSession) -> None:
    df = spark.createDataFrame([(2, "Alice")], ["age", "name"])
    with pytest.raises(Exception, match="eager"):
        df.checkpoint("yes")  # ty: ignore[invalid-argument-type]
    with pytest.raises(Exception, match="eager"):
        df.localCheckpoint("yes")  # ty: ignore[invalid-argument-type]
    with pytest.raises(Exception, match="storageLevel"):
        df.localCheckpoint(storageLevel="DISK_ONLY")  # ty: ignore[invalid-argument-type]


def test_a_checkpoint_is_a_snapshot_of_a_changing_source(spark: SparkSession, tmp_path) -> None:
    spark.conf.set("spark.checkpoint.dir", str(tmp_path / "cp"))
    makers = {
        "local": lambda d: d.localCheckpoint(),
        "reliable": lambda d: d.checkpoint(),
        "lazy": lambda d: d.localCheckpoint(eager=False),
    }
    for kind, make in makers.items():
        table = f"snap_{kind}"
        spark.sql(f"CREATE TABLE {table} (age INT, name STRING) USING parquet")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a')")
        cp = make(spark.table(table))
        if kind == "lazy":
            assert rows(cp) == [(1, "a")]
        spark.sql(f"INSERT INTO {table} VALUES (9, 'z')")
        assert rows(cp) == [(1, "a")]
