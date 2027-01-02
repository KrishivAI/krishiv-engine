# SPDX-License-Identifier: Apache-2.0
"""Tests of dbt's suite that dbt-spark fills in per connection type, filled in for this adapter."""

import pytest
from dbt.adapters.contracts.connection import Connection, Identifier
from dbt.tests.util import run_dbt
from tests.functional.adapter import test_constraints as dbt_spark

from dbt.adapters.krishiv.connections import KrishivConnectionManager, KrishivCredentials


class SparkTypeNames:
    """A contract's error names the types as Spark does."""

    @pytest.fixture
    def string_type(self):
        return "string"

    @pytest.fixture
    def int_type(self):
        return "int"

    @pytest.fixture
    def schema_string_type(self):
        return "string"

    @pytest.fixture
    def schema_int_type(self):
        return "int"

    @pytest.fixture
    def data_types(self):
        # the model's column, the contract's type, the type in the error
        return [
            ["1", "int", "int"],
            ["'1'", "string", "string"],
            ["true", "boolean", "boolean"],
            ["array('1', '2')", "array<string>", "array<string>"],
            ["array(1, 2)", "array<int>", "array<int>"],
            ["cast('2019-01-01' as date)", "date", "date"],
            ["cast('2019-01-01' as timestamp)", "timestamp", "timestamp"],
            ["cast(1.0 as decimal(4, 2))", "decimal", "decimal"],
        ]


class TestTableContract(SparkTypeNames, dbt_spark.TestSparkTableConstraintsColumnsEqualDatabricksHTTP):
    pass


class TestViewContract(SparkTypeNames, dbt_spark.TestSparkViewConstraintsColumnsEqualDatabricksHTTP):
    pass


class TestIncrementalContract(SparkTypeNames, dbt_spark.TestSparkIncrementalConstraintsColumnsEqualDatabricksHTTP):
    pass


MODEL = """
{{ config(materialized='incremental', file_format='iceberg', incremental_strategy='append') }}
select {{ var('n', 1) }} as id
"""

SNAPSHOT = """
{% snapshot history %}
{{ config(target_schema=target.schema, strategy='check', unique_key='id', check_cols=['v'], file_format='iceberg') }}
select 1 as id, {{ var('n', 1) }} as v
{% endsnapshot %}
"""

MERGE = """
{{ config(materialized='incremental', file_format='iceberg', incremental_strategy='merge', unique_key='id') }}
select 1 as id, {{ var('n', 1) }} as v
"""

OVERWRITE = """
{{ config(materialized='incremental', file_format='iceberg', incremental_strategy='insert_overwrite') }}
select {{ var('n', 1) }} as id
"""

SEED = """id,name
1,a
"""


def test_the_profile_catalog_is_current(dbt_profile_target):
    target = {**dbt_profile_target, "schema": "default", "catalog": "dbt_lake"}
    del target["type"]  # dbt chooses the class by it; `KrishivCredentials.type` is a property
    credentials = KrishivCredentials(**target)
    connection = KrishivConnectionManager.open(
        Connection(type=Identifier("krishiv"), name="catalog", credentials=credentials)
    )
    try:
        cursor = connection.handle.cursor()
        cursor.execute("select current_catalog()")
        assert cursor.fetchone() == ("dbt_lake",)
    finally:
        connection.handle.close()


class TestSecondRunInACatalog:
    """A second run finds what the first one made in the profile's catalog, and keeps its rows.

    The server's `dbt_lake` catalog is not its default one (run.sh declares it).
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "catalog": "dbt_lake"}

    @pytest.fixture(scope="class")
    def models(self):
        return {"events.sql": MODEL, "latest.sql": MERGE, "current.sql": OVERWRITE}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"names.csv": SEED}

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"+file_format": "iceberg"}}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"history.sql": SNAPSHOT}

    def test_earlier_rows_are_kept(self, project):
        for n in (1, 2):
            run_dbt(["seed"])
            run_dbt(["run", "--vars", f"{{n: {n}}}"])
            run_dbt(["snapshot", "--vars", f"{{n: {n}}}"])

        def row(columns, name):
            table = f"`dbt_lake`.{project.test_schema}.{name}"
            return tuple(project.run_sql(f"select {columns} from {table}", fetch="one"))

        # Appended and snapshotted: both runs' rows. Merged, overwritten and seeded again: one row.
        assert row("count(*)", "events") == (2,)
        assert row("count(*)", "history") == (2,)
        assert row("count(*), max(v)", "latest") == (1, 2)
        assert row("count(*), max(id)", "current") == (1, 2)
        assert row("count(*)", "names") == (1,)


PYTHON_TABLE = """
def model(dbt, spark):
    dbt.config(materialized="table", file_format="iceberg")
    return spark.sql("select 1 as id")
"""

PYTHON_INCREMENTAL = """
def model(dbt, spark):
    dbt.config(materialized="incremental", incremental_strategy="append", file_format="iceberg")
    return spark.sql("select 1 as id")
"""


class TestSecondRunOfPythonModelsInACatalog:
    """Both kinds of Python model run a second time, when their table exists: a table is replaced, a model appends."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        return {**dbt_profile_target, "catalog": "dbt_lake"}

    @pytest.fixture(scope="class")
    def models(self):
        return {"replaced.py": PYTHON_TABLE, "appended.py": PYTHON_INCREMENTAL}

    def test_the_second_run(self, project):
        for _ in (1, 2):
            run_dbt(["run"])
        for name, rows in (("replaced", 1), ("appended", 2)):
            table = f"`dbt_lake`.{project.test_schema}.{name}"
            assert project.run_sql(f"select count(*) from {table}", fetch="one")[0] == rows
