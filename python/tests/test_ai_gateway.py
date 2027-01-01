# SPDX-License-Identifier: Apache-2.0
"""The AI provider `gateway` belongs to a server: a session inside a Python process refuses it."""

from __future__ import annotations

import pytest

from krishiv.errors import PySparkException
from krishiv.sql import SparkSession


def test_a_session_in_a_python_process_refuses_the_gateway() -> None:
    url = "https://gateway.example/v1"
    with pytest.raises(PySparkException) as e:
        SparkSession.builder.config("krishiv.ai.provider.gateway.url", url).create()
    assert e.value.getCondition() == "KRISHIV_INVALID_CONFIG_VALUE", e.value
    assert "not available inside a Python process" in str(e.value)
