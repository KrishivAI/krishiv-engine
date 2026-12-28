# SPDX-License-Identifier: Apache-2.0
"""Run a Python callable with a PySpark session on the server, through Spark Connect (no ``spark-submit``, no Java)."""

from collections.abc import Callable, Collection, Mapping
from typing import Any

from airflow.sdk import BaseOperator

from krishiv_airflow.hooks import KrishivHook


class KrishivPySparkOperator(BaseOperator):
    """Calls ``python_callable(spark, **op_kwargs)`` in the task's process and returns its result (to XCom).

    The session is stopped when the callable returns or raises. Needs the ``pyspark`` extra.
    """

    template_fields: Collection[str] = ("op_kwargs",)

    def __init__(
        self,
        *,
        python_callable: Callable[..., Any],
        krishiv_conn_id: str = KrishivHook.default_conn_name,
        op_kwargs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.python_callable = python_callable
        self.krishiv_conn_id = krishiv_conn_id
        self.op_kwargs = dict(op_kwargs or {})

    def execute(self, context: Any) -> Any:
        try:
            from pyspark.sql import SparkSession
        except ImportError as e:
            raise ImportError("install airflow-provider-krishiv[pyspark] to use KrishivPySparkOperator") from e

        target = KrishivHook(krishiv_conn_id=self.krishiv_conn_id).target
        # `create` and not `getOrCreate`: a session belongs to this task alone.
        spark = SparkSession.builder.remote(target.spark_connect_url).create()
        try:
            if target.schema:
                spark.catalog.setCurrentDatabase(target.schema)
            return self.python_callable(spark, **self.op_kwargs)
        finally:
            spark.stop()
