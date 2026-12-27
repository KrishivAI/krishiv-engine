# SPDX-License-Identifier: Apache-2.0
"""Apache Airflow provider for Krishiv."""

from typing import Any

__version__ = "0.1.0a1"


def get_provider_info() -> dict[str, Any]:
    """What Airflow reads through the ``apache_airflow_provider`` entry point."""
    return {
        "package-name": "airflow-provider-krishiv",
        "name": "Krishiv",
        "description": "Connection type, SQL hook and PySpark operator for Krishiv.",
        "connection-types": [
            {
                "connection-type": "krishiv",
                "hook-class-name": "krishiv_airflow.hooks.KrishivHook",
                "hook-name": "Krishiv",
            }
        ],
    }
