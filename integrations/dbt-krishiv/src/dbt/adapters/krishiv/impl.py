# SPDX-License-Identifier: Apache-2.0
"""The adapter: dbt-spark's, over a Krishiv connection."""

from typing import Any

from dbt.adapters.base import PythonJobHelper
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.spark.impl import SparkAdapter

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
