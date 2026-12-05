# SPDX-License-Identifier: Apache-2.0
"""``coalesce(1)`` and ``repartition(1)`` write one output file, as Spark does (acceptance SN4-2)."""

from __future__ import annotations

import gc
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from krishiv.sql import DataFrame, SparkSession

_UNION = "select 1 a union all select 2 union all select 3"

_ONE_PARTITION: dict[str, Callable[[SparkSession], DataFrame]] = {
    "coalesce": lambda s: s.sql(_UNION).coalesce(1),
    "repartition": lambda s: s.sql(_UNION).repartition(1),
    "coalesce_then_projection": lambda s: s.sql(_UNION).coalesce(1).selectExpr("a + 1 as b"),
    "coalesce_after_repartition": lambda s: s.sql(_UNION).repartition(1).coalesce(4),
    "sql_hint": lambda s: s.sql(f"select /*+ COALESCE(1) */ * from ({_UNION})"),
    "sql_repartition_hint": lambda s: s.sql(f"select /*+ REPARTITION(1) */ * from ({_UNION})"),
}


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.create()
    yield session
    session.stop()
    del session
    gc.collect()


# A later ``repartition`` ends the one-partition request: each branch of the union writes its own file,
# as the SQL form ``REPARTITION(3)`` over ``COALESCE(1)`` does.
_SEVERAL: dict[str, Callable[[SparkSession], DataFrame]] = {
    "repartition_count": lambda s: s.sql(_UNION).coalesce(1).repartition(3),
    "repartition_count_and_column": lambda s: s.sql(_UNION).repartition(1).repartition(3, "a"),
    "repartition_columns": lambda s: s.sql(_UNION).coalesce(1).repartition("a"),
}


def _parts(path: Path) -> list[str]:
    return sorted(p.name for p in path.rglob("part-*"))


@pytest.mark.parametrize("name", sorted(_ONE_PARTITION))
def test_one_partition_writes_one_file(spark: SparkSession, tmp_path: Path, name: str) -> None:
    out = tmp_path / name
    _ONE_PARTITION[name](spark).write.option("header", True).csv(str(out))
    assert len(_parts(out)) == 1, _parts(out)
    frame = spark.read.option("header", True).csv(str(out))
    expected = [2, 3, 4] if name == "coalesce_then_projection" else [1, 2, 3]
    assert sorted(int(r[0]) for r in frame.collect()) == expected


@pytest.mark.parametrize("name", sorted(_SEVERAL))
def test_a_later_repartition_ends_the_one_partition_request(spark: SparkSession, tmp_path: Path, name: str) -> None:
    out = tmp_path / name
    _SEVERAL[name](spark).write.option("header", True).csv(str(out))
    assert len(_parts(out)) > 1, _parts(out)
    frame = spark.read.option("header", True).csv(str(out))
    assert sorted(int(r[0]) for r in frame.collect()) == [1, 2, 3]


def test_a_later_coalesce_to_more_partitions_keeps_the_one_file(spark: SparkSession, tmp_path: Path) -> None:
    out = tmp_path / "one"
    spark.sql(_UNION).repartition(3).coalesce(1).coalesce(4).write.csv(str(out))
    assert len(_parts(out)) == 1, _parts(out)


def test_a_one_partition_parquet_scan_writes_one_file(spark: SparkSession, tmp_path: Path) -> None:
    source = tmp_path / "source"
    # Four appends: four files, so a scan of them takes several drivers.
    for _ in range(4):
        spark.range(0, 25_000).write.mode("append").parquet(str(source))
    assert len(_parts(source)) >= 4
    out = tmp_path / "one"
    spark.read.parquet(str(source)).coalesce(1).write.parquet(str(out))
    assert len(_parts(out)) == 1, _parts(out)
    ids = sorted(r["id"] for r in spark.read.parquet(str(out)).collect())
    assert ids == sorted(i for i in range(25_000) for _ in range(4))


def test_an_insert_with_a_one_partition_hint_writes_one_file(spark: SparkSession, tmp_path: Path) -> None:
    out = tmp_path / "table"
    spark.sql(f"create table one_file (a int) using parquet location '{out.as_posix()}'")
    try:
        spark.sql(f"insert into one_file select /*+ COALESCE(1) */ * from ({_UNION})")
        assert len(_parts(out)) == 1, _parts(out)
        assert sorted(r["a"] for r in spark.table("one_file").collect()) == [1, 2, 3]
    finally:
        spark.sql("drop table one_file")
