# SPDX-License-Identifier: Apache-2.0
"""The file readers take PySpark's parameters in PySpark's order."""

from __future__ import annotations

import inspect

import pytest

from krishiv.sql.readwriter import DataFrameReader


@pytest.mark.parametrize(
    ("name", "first"),
    [("csv", ["schema", "sep", "encoding"]), ("json", ["schema", "primitivesAsString"]), ("orc", ["mergeSchema"])],
)
def test_positional_parameters(name: str, first: list[str]) -> None:
    parameters = list(inspect.signature(getattr(DataFrameReader, name)).parameters)
    assert parameters[2 : 2 + len(first)] == first
