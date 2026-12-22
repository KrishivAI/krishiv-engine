# SPDX-License-Identifier: Apache-2.0
"""A task for Spark code."""

from collections.abc import Callable
from typing import Any

from prefect import task

from prefect_krishiv.blocks import KrishivConnector


@task
def krishiv_spark_task(connector: KrishivConnector, function: Callable[..., Any], *args: Any) -> Any:
    """Calls ``function(spark, *args)`` with a session on the connector's server and returns its result.

    Return rows or plain values: a DataFrame cannot be used after the session stops.
    """
    with connector.spark_session() as spark:
        return function(spark, *args)
