# SPDX-License-Identifier: Apache-2.0
"""``krishiv.pipelines`` and ``spark.pipelines``: declarative pipelines in the embedded engine."""

from __future__ import annotations

import inspect
import shutil
from pathlib import Path

import pytest

from krishiv import errors, pipelines
from krishiv.sql import DataFrame, SparkSession

SHARED = Path(__file__).parents[2] / "tests" / "fixtures" / "pipelines" / "shared"

# The signatures of pyspark 4.2.1's ``pyspark.pipelines``, without annotations, in the order of its ``__all__``.
STORED = "comment=None, spark_conf=None, table_properties=None, partition_cols=None, cluster_by=None, schema=None"
SIGNATURES = {
    "append_flow": "*, target, name=None, spark_conf=None",
    "create_auto_cdc_flow": (
        "target, source, keys, sequence_by, apply_as_deletes=None, column_list=None, except_column_list=None, "
        "stored_as_scd_type=None, name=None"
    ),
    "create_streaming_table": (
        "name, *, comment=None, table_properties=None, partition_cols=None, cluster_by=None, schema=None, format=None"
    ),
    "materialized_view": f"query_function=None, *, name=None, {STORED}, format=None",
    "table": f"query_function=None, *, name=None, {STORED}, format=None",
    "temporary_view": "query_function=None, *, name=None, comment=None, spark_conf=None",
    "create_sink": "name, format, options=None",
}


@pytest.fixture
def spark(tmp_path: Path) -> SparkSession:
    session = SparkSession.builder.config("spark.sql.warehouse.dir", str(tmp_path / "warehouse")).create()
    session.sql("CREATE TABLE shared_src (k INT, v STRING) USING parquet").collect()
    session.sql("INSERT INTO shared_src VALUES (1, 'a'), (1, 'b'), (2, 'c')").collect()
    return session


@pytest.fixture
def project(tmp_path: Path) -> Path:
    """The pipeline every surface's test loads, with a storage of its own."""
    folder = tmp_path / "project"
    shutil.copytree(SHARED, folder)
    spec = folder / "spark-pipeline.yml"
    text = spec.read_text().replace("file:///replaced/by/the/test", (tmp_path / "storage").as_uri())
    spec.write_text(text)
    return folder


def define(spark: SparkSession, tmp_path: Path) -> pipelines.Pipeline:
    return spark.pipelines.define(storage=(tmp_path / "defined").as_uri(), name="defined")


@pytest.mark.parametrize("name", SIGNATURES)
def test_signature_is_pysparks(name: str) -> None:
    signature = inspect.signature(getattr(pipelines, name))
    bare = [p.replace(annotation=inspect.Parameter.empty) for p in signature.parameters.values()]
    assert str(inspect.Signature(bare)) == f"({SIGNATURES[name]})"


def test_a_definition_outside_a_pipeline_is_refused() -> None:
    with pytest.raises(errors.PySparkException) as refused:
        pipelines.create_streaming_table("t")
    assert refused.value.getCondition() == "GRAPH_ELEMENT_DEFINED_OUTSIDE_OF_DECLARATIVE_PIPELINE"


def test_dry_run_of_the_shared_pipeline_writes_nothing(spark: SparkSession, project: Path, tmp_path: Path) -> None:
    before = sorted(tmp_path.rglob("*"))
    plan = spark.pipelines.load(project).dry_run()
    assert sorted(member.name.split(".")[-1] for member in plan.members) == [
        "shared_counts",
        "shared_events",
        "shared_keyed",
        "shared_total",
    ]
    assert plan.version is None
    assert sorted(tmp_path.rglob("*")) == before
    assert spark.pipelines.list() == []


def test_an_unknown_pipeline_is_not_found(spark: SparkSession) -> None:
    for call in (spark.pipelines.status, spark.pipelines.runs, spark.pipelines.stop, spark.pipelines.pause):
        with pytest.raises(errors.PySparkException) as missing:
            call(name="nowhere")
        assert missing.value.getCondition() == "KRISHIV_PIPELINE_NOT_FOUND"


def test_a_pipeline_is_named_exactly_once(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="exactly one of storage, name and pipeline_id"):
        spark.pipelines.status()
    with pytest.raises(ValueError, match="exactly one of storage, name and pipeline_id"):
        spark.pipelines.status(name="a", pipeline_id="b")


def test_sql_members_are_defined_in_code(spark: SparkSession, tmp_path: Path) -> None:
    pipeline = define(spark, tmp_path)
    assert pipeline.sql("CREATE MATERIALIZED VIEW ones AS SELECT 1 AS one") is pipeline
    (member,) = pipeline.dry_run().members
    assert (member.change, member.effect) == ("added", "initial")
    assert member.schema is not None
    assert member.schema.fieldNames() == ["one"]


def test_runs_and_status_show_how_each_member_was_refreshed(spark: SparkSession, tmp_path: Path) -> None:
    pipeline = define(spark, tmp_path).sql("CREATE MATERIALIZED VIEW ones AS SELECT 1 AS one")
    # The record names the member whether or not its refresh succeeded.
    ended = pipeline.run()
    (record,) = spark.pipelines.runs(name="defined")
    assert (record.run_id, record.status) == (ended.run_id, ended.status)
    (member,) = record.members
    assert member.member.split(".")[-1] == "ones"
    assert member.status == ended.status
    assert (member.refresh_kind, member.refresh_reasons) == ("initial", [])
    assert not member.downstream
    status = spark.pipelines.status(name="defined")
    assert status.last_run == record
    assert spark.pipelines.list() == [status]


def test_a_function_member_is_refused_without_calling_it(spark: SparkSession, tmp_path: Path) -> None:
    called = []

    def definitions() -> None:
        @pipelines.materialized_view
        def from_python() -> DataFrame:
            called.append(True)
            return spark.range(1)

    pipeline = define(spark, tmp_path).register(definitions)
    with pytest.raises(errors.PySparkException):
        pipeline.dry_run()
    assert called == []


def test_auto_cdc_is_refused_when_it_is_defined(spark: SparkSession, tmp_path: Path) -> None:
    def definitions() -> None:
        pipelines.create_streaming_table("t")
        pipelines.create_auto_cdc_flow(target="t", source="changes", keys=["id"], sequence_by="ts")

    with pytest.raises(errors.PySparkException, match="create_auto_cdc_flow"):
        define(spark, tmp_path).register(definitions)


def test_selections_are_checked(spark: SparkSession, project: Path) -> None:
    pipeline = spark.pipelines.load(project)
    with pytest.raises(errors.PySparkException) as conflicting:
        pipeline.dry_run(refresh=["shared_counts"], full_refresh_all=True)
    assert conflicting.value.getCondition() == "CONFLICTING_PIPELINE_REFRESH_OPTIONS"
    with pytest.raises(errors.PySparkTypeError):
        pipeline.dry_run(refresh="shared_counts")


def test_a_plan_says_what_a_member_runs_and_reads(spark: SparkSession, tmp_path: Path) -> None:
    files = tmp_path / "files"
    spark.range(3).write.parquet(str(files))
    pipeline = define(spark, tmp_path)
    pipeline.sql("CREATE MATERIALIZED VIEW plain AS SELECT 1 AS k")
    pipeline.sql(
        "CREATE MATERIALIZED VIEW loaded TBLPROPERTIES "
        "('krishiv.check.known.expr' = 'id >= 0', 'krishiv.check.known.action' = 'warn') "
        f"AS SELECT id FROM parquet.`{files}`"
    )
    members = {member.name.split(".")[-1]: member for member in pipeline.dry_run().members}
    assert all(member.auto_cdc_flow is None for member in members.values())
    fields = {
        name: (member.user_code, member.auto_cdc, member.check_actions, member.connections)
        for name, member in members.items()
    }
    assert fields == {
        "plain": (False, False, [], []),
        "loaded": (False, False, ["warn"], ["parquet"]),
    }


def test_a_selection_marks_what_it_adds(spark: SparkSession, project: Path) -> None:
    pipeline = spark.pipelines.load(project)
    assert not any(member.downstream for member in pipeline.dry_run().members)
    plan = pipeline.dry_run(refresh=["shared_counts"])
    assert [member.name.split(".")[-1] for member in plan.members if member.downstream] == ["shared_total"]


def test_only_python_and_sql_files_hold_definitions(spark: SparkSession, tmp_path: Path) -> None:
    other = tmp_path / "definitions.txt"
    other.write_text("")
    with pytest.raises(errors.PySparkException) as refused:
        define(spark, tmp_path).register(other)
    assert refused.value.getCondition() == "PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION"
