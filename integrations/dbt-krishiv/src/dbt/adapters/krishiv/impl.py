# SPDX-License-Identifier: Apache-2.0
"""The adapter: dbt-spark's, over a Krishiv connection."""

from dbt.adapters.spark.impl import SparkAdapter

from dbt.adapters.krishiv.connections import KrishivConnectionManager


class KrishivAdapter(SparkAdapter):
    """dbt-spark's adapter with the connection of :mod:`dbt.adapters.krishiv.connections`."""

    # dbt-spark's attribute has the type of its one class, so ty refuses any subclass here.
    ConnectionManager = KrishivConnectionManager  # ty: ignore[invalid-assignment]

    @classmethod
    def type(cls) -> str:
        return "krishiv"
