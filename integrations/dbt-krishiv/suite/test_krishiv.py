# SPDX-License-Identifier: Apache-2.0
"""Tests of dbt's suite that dbt-spark fills in per connection type, filled in for this adapter."""

import pytest
from tests.functional.adapter import test_constraints as dbt_spark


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
