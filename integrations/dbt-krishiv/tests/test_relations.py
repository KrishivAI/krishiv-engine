# SPDX-License-Identifier: Apache-2.0
from types import SimpleNamespace

import pytest
from dbt.adapters.spark.impl import SparkAdapter
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.krishiv.impl import KrishivAdapter


def adapter(answers, catalog=None):
    """An adapter whose macros answer from ``answers``, with the calls it made."""
    made = KrishivAdapter.__new__(KrishivAdapter)
    calls = []
    made.config = SimpleNamespace(credentials=SimpleNamespace(catalog=catalog))

    def execute_macro(name, kwargs):
        calls.append((name, kwargs))
        answer = answers[name]
        if isinstance(answer, Exception):
            raise answer
        return answer

    made.execute_macro = execute_macro  # ty: ignore[invalid-assignment]
    return made, calls


SHOW_TABLES = "list_relations_show_tables_without_caching"
SHOW_VIEWS = "list_views_without_caching"
DESCRIBE = "describe_table_extended_without_caching"
ICEBERG = [
    ("id", "bigint", None),
    ("", "", ""),
    ("# Detailed Table Information", "", ""),
    ("Provider", "iceberg", ""),
]


def listed(made, schema="lake.db"):
    return made.list_relations_without_caching(SimpleNamespace(schema=schema))


def test_a_declared_catalogs_schema_is_listed_by_show_tables_and_describe():
    made, calls = adapter({SHOW_TABLES: [("db", "orders", False)], SHOW_VIEWS: [], DESCRIBE: ICEBERG})

    (orders,) = listed(made)

    assert (orders.schema, orders.identifier, orders.type) == ("lake.db", "orders", "table")
    assert orders.is_iceberg
    assert calls[-1][1] == {"table_name": "lake.db.orders"}


def test_views_are_listed_and_temporary_rows_are_not():
    made, calls = adapter(
        {
            SHOW_TABLES: [("", "scratch", True)],
            SHOW_VIEWS: [("db", "recent", False), ("", "scratch", True)],
        }
    )

    (recent,) = listed(made)

    assert (recent.identifier, recent.type) == ("recent", "view")
    assert [name for name, _ in calls] == [SHOW_TABLES, SHOW_VIEWS]


def test_a_catalog_without_views_lists_its_tables():
    refusal = DbtRuntimeError("[KRISHIV_UNSUPPORTED_FEATURE] namespaces in the catalog `lake`")
    made, _ = adapter({SHOW_TABLES: [("db", "orders", False)], SHOW_VIEWS: refusal, DESCRIBE: ICEBERG})

    assert [relation.identifier for relation in listed(made)] == ["orders"]


@pytest.mark.parametrize("answer", [DbtRuntimeError("catalog is unreachable"), [("id", "bigint", None)]])
def test_a_table_that_cannot_be_described_fails_the_listing(answer):
    made, _ = adapter({SHOW_TABLES: [("db", "orders", False)], SHOW_VIEWS: [], DESCRIBE: answer})

    with pytest.raises(DbtRuntimeError, match=r"unreachable|provider"):
        listed(made)


def test_a_table_gone_since_the_listing_is_left_out():
    gone = DbtRuntimeError("[TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found.")
    made, _ = adapter({SHOW_TABLES: [("db", "orders", False)], SHOW_VIEWS: [], DESCRIBE: gone})

    assert listed(made) == []


def test_the_profiles_catalog_is_taken_for_a_schema_without_one():
    made, calls = adapter({SHOW_TABLES: [("db", "orders", False)], SHOW_VIEWS: [], DESCRIBE: ICEBERG}, catalog="lake")

    (orders,) = listed(made, "db")

    assert (orders.schema, orders.is_iceberg) == ("db", True)
    assert calls[1][1] == {"schema": "lake.db"}


def test_a_missing_schema_of_a_declared_catalog_has_no_relations():
    missing = DbtRuntimeError("[SCHEMA_NOT_FOUND] The schema cannot be found.")
    made, _ = adapter({SHOW_TABLES: missing})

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
