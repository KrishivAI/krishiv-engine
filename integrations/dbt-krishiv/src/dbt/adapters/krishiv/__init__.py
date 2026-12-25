# SPDX-License-Identifier: Apache-2.0
"""The dbt adapter for Krishiv."""

from dbt.adapters.base import AdapterPlugin

from dbt.adapters.krishiv.connections import KrishivCredentials
from dbt.adapters.krishiv.impl import KrishivAdapter
from dbt.include import krishiv

Plugin = AdapterPlugin(
    # dbt's protocol asks for `begin`, which its own SQL adapters do not have either.
    adapter=KrishivAdapter,  # ty: ignore[invalid-argument-type]
    credentials=KrishivCredentials,
    include_path=krishiv.PACKAGE_PATH,
    dependencies=["spark"],
)
