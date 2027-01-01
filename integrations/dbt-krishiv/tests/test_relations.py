# SPDX-License-Identifier: Apache-2.0
from types import SimpleNamespace

import pytest
from dbt.adapters.spark.impl import SparkAdapter
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.krishiv.impl import KrishivAdapter


def adapter(answers):
    """An adapter whose macros answer from ``answers``, with the calls it made."""
    made = KrishivAdapter.__new__(KrishivAdapter)
    calls = []

    def execute_macro(name, kwargs):
        calls.append((name, kwargs))
        answer = answers[name]
        if isinstance(answer, Exception):
            raise answer
        return answer

    made.execute_macro = execute_macro  # ty: ignore[invalid-assignment]
    return made, calls


def test_a_declared_catalogs_schema_is_listed_by_show_tables_and_describe():
    made, calls = adapter(
        {
            "list_relations_show_tables_without_caching": [("db", "orders", False)],
            "describe_table_extended_without_caching": [
                ("id", "bigint", None),
                ("", "", ""),
                ("# Detailed Table Information", "", ""),
                ("Provider", "iceberg", ""),
            ],
        }
    )

    (orders,) = made.list_relations_without_caching(SimpleNamespace(schema="lake.db"))

    assert (orders.schema, orders.identifier, orders.type) == ("lake.db", "orders", "table")
    assert orders.is_iceberg
    assert calls[1][1] == {"table_name": "lake.db.orders"}


def test_a_missing_schema_of_a_declared_catalog_has_no_relations():
    missing = DbtRuntimeError("[SCHEMA_NOT_FOUND] The schema cannot be found.")
    made, _ = adapter({"list_relations_show_tables_without_caching": missing})

    assert made.list_relations_without_caching(SimpleNamespace(schema="lake.gone")) == []


def test_another_error_of_the_listing_is_raised():
    made, _ = adapter({"list_relations_show_tables_without_caching": DbtRuntimeError("boom")})

    with pytest.raises(DbtRuntimeError, match="boom"):
        made.list_relations_without_caching(SimpleNamespace(schema="lake.db"))


@pytest.mark.parametrize("schema", ["db", "spark_catalog.db"])
def test_the_session_catalog_is_listed_as_dbt_spark_lists_it(monkeypatch, schema):
    monkeypatch.setattr(SparkAdapter, "list_relations_without_caching", lambda self, relation: ["spark"])
    made, calls = adapter({})

    assert made.list_relations_without_caching(SimpleNamespace(schema=schema)) == ["spark"]
    assert calls == []
