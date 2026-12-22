# SPDX-License-Identifier: Apache-2.0
import asyncio

import pytest

from prefect_krishiv import KrishivConnector, KrishivCredentials


def test_defaults_point_at_this_machine() -> None:
    target = KrishivConnector().credentials.target
    assert target.flight_uri == "grpc://localhost:15002"


def test_the_token_is_not_shown() -> None:
    credentials = KrishivCredentials(token="s3cret", tls=True)
    assert "s3cret" not in repr(credentials)
    assert credentials.target.token == "s3cret"
    assert "s3cret" not in repr(credentials.target)


def test_a_token_is_refused_in_the_clear() -> None:
    credentials = KrishivCredentials(host="krishiv.example", token="s3cret")
    with pytest.raises(ValueError, match="in the clear"):
        credentials.get_client()


def test_named_parameters_are_refused_before_connecting() -> None:
    connector = KrishivConnector()
    with pytest.raises(TypeError, match="positional"):
        connector.query("SELECT :a", {"a": 1})  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="positional"):
        asyncio.run(connector.fetch_all("SELECT :a", {"a": 1}))
