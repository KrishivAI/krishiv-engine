# SPDX-License-Identifier: Apache-2.0
"""The adapter: dbt-spark's, over a Krishiv connection."""

from typing import Any

from dbt.adapters.base import BaseRelation, PythonJobHelper
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.spark.impl import (
    DESCRIBE_TABLE_EXTENDED_MACRO_NAME,
    LIST_RELATIONS_SHOW_TABLES_MACRO_NAME,
    SCHEMA_NOT_FOUND_MESSAGES,
    SparkAdapter,
)
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.krishiv.connections import KrishivConnectionManager
from dbt.adapters.krishiv.python_models import ConnectJobHelper, cancel_all

LIST_VIEWS_MACRO_NAME = "list_views_without_caching"
# What Krishiv answers to ``SHOW VIEWS`` in a catalog that has no views.
NO_VIEWS_MESSAGE = "namespaces in the catalog"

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
        """A declared catalog's schema is listed with ``SHOW TABLES`` and ``SHOW VIEWS``.

        The catalog is the schema's (``catalog.namespace``), or else the profile's. Krishiv refuses
        ``SHOW TABLE EXTENDED`` there, so each table is described. Every other schema is listed as
        dbt-spark lists it.
        """
        schema = str(schema_relation.schema)
        catalog, dot, _ = schema.partition(".")
        full = schema
        if not dot:
            catalog = self.config.credentials.catalog or ""
            full = f"{catalog}.{schema}"
        if catalog.strip("`").lower() in ("", "spark_catalog"):
            return super().list_relations_without_caching(schema_relation)
        try:
            tables = self.execute_macro(
                LIST_RELATIONS_SHOW_TABLES_MACRO_NAME,
                kwargs={"schema_relation": schema_relation},
            )
        except DbtRuntimeError as error:
            if any(message in str(error.msg) for message in SCHEMA_NOT_FOUND_MESSAGES):
                return []
            raise
        # Temporary rows of both lists are the session's, not the schema's.
        views = {name for _, name, temporary in self._views_of(full) if not temporary}
        relations: list[BaseRelation] = [self._listed(schema, name, RelationType.View) for name in sorted(views)]
        for _, name, temporary in tables:
            if temporary or name in views:
                continue
            provider = self._provider_of(f"{schema}.{name}")
            if provider is not None:
                relations.append(self._listed(schema, name, RelationType.Table, provider))
        return relations

    def _views_of(self, schema: str) -> Any:
        """The rows of ``SHOW VIEWS``, or none for a catalog that has no views."""
        try:
            return self.execute_macro(LIST_VIEWS_MACRO_NAME, kwargs={"schema": schema})
        except DbtRuntimeError as error:
            if NO_VIEWS_MESSAGE in str(error.msg):
                return []
            raise

    def _provider_of(self, table: str) -> str | None:
        """The provider ``DESCRIBE`` names, or ``None`` for a table that is gone since the listing.

        A failed ``DESCRIBE`` is raised: dbt-spark's helper takes such a table for one that is not
        Iceberg, and the table materialization then drops it before it creates the new one.
        """
        try:
            rows = self.execute_macro(DESCRIBE_TABLE_EXTENDED_MACRO_NAME, kwargs={"table_name": table})
        except DbtRuntimeError as error:
            if "TABLE_OR_VIEW_NOT_FOUND" in str(error.msg):
                return None
            raise
        for name, value, _ in rows:
            if name == "Provider" and value:
                return value
        raise DbtRuntimeError(f"krishiv: DESCRIBE TABLE EXTENDED {table} names no provider")

    def _listed(self, schema: str, name: str, kind: RelationType, provider: str | None = None) -> BaseRelation:
        information = "Type: VIEW\n" if kind == RelationType.View else f"Provider: {provider}\n"
        return self.Relation.create(
            schema=schema,
            identifier=name,
            type=kind,
            information=information,
            is_delta=provider == "delta",
            is_iceberg=provider == "iceberg",
            is_hudi=provider == "hudi",
        )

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
