# SPDX-License-Identifier: Apache-2.0
"""The adapter: dbt-spark's, over a Krishiv connection."""

from typing import Any

from dbt.adapters.base import BaseRelation, PythonJobHelper
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.spark.impl import (
    LIST_RELATIONS_SHOW_TABLES_MACRO_NAME,
    SCHEMA_NOT_FOUND_MESSAGES,
    SparkAdapter,
)
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.krishiv.connections import KrishivConnectionManager
from dbt.adapters.krishiv.python_models import ConnectJobHelper, cancel_all

# Named here: inside the class, `type` is dbt's class method.
Helpers = dict[str, type[PythonJobHelper]]


class KrishivAdapter(SparkAdapter):
    """dbt-spark's adapter with the connection of :mod:`dbt.adapters.krishiv.connections`."""

    # dbt-spark's attribute has the type of its one class, so ty refuses any subclass here.
    ConnectionManager = KrishivConnectionManager  # ty: ignore[invalid-assignment]

    @classmethod
    def type(cls) -> str:
        return "krishiv"

    def list_relations_without_caching(self, schema_relation: BaseRelation) -> list[BaseRelation]:
        """A declared catalog's schema (``catalog.namespace``) is listed with ``SHOW TABLES``.

        Krishiv refuses ``SHOW TABLE EXTENDED`` there, so each table is described instead. Every other
        schema is listed as dbt-spark lists it.
        """
        schema = str(schema_relation.schema)
        catalog, dot, _ = schema.partition(".")
        if not dot or catalog.strip("`").lower() == "spark_catalog":
            return super().list_relations_without_caching(schema_relation)
        try:
            rows = self.execute_macro(
                LIST_RELATIONS_SHOW_TABLES_MACRO_NAME,
                kwargs={"schema_relation": schema_relation},
            )
        except DbtRuntimeError as error:
            if any(message in str(error.msg) for message in SCHEMA_NOT_FOUND_MESSAGES):
                return []
            raise

        def describe(row: Any) -> tuple[str, str, str]:
            # SHOW TABLES names the namespace without its catalog: the model's schema has both.
            _, name, temporary = row
            described: Any = (schema, name, temporary)
            return self._get_relation_information_using_describe(described)

        return self._build_spark_relation_list(rows, describe)

    @property
    def default_python_submission_method(self) -> str:
        return "connect"

    @property
    def python_submission_helpers(self) -> Helpers:
        return {"connect": ConnectJobHelper}

    def generate_python_submission_response(self, submission_result: Any) -> AdapterResponse:
        return AdapterResponse(_message="OK")

    def cancel_open_connections(self) -> Any:
        # A Python model's statements run in its own session, not on dbt's connection.
        cancel_all()
        return super().cancel_open_connections()
