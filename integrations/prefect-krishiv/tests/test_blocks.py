# SPDX-License-Identifier: Apache-2.0
import asyncio

import pytest
from prefect.cache_policies import NO_CACHE

from prefect_krishiv import KrishivConnector, KrishivCredentials, krishiv_spark_task
from prefect_krishiv.target import Target


def test_defaults_point_at_this_machine() -> None:
    target = KrishivConnector().credentials.target
    assert target.flight_uri == "grpc://localhost:15002"


def test_the_token_is_not_shown() -> None:
    credentials = KrishivCredentials(token="s3cret", tls=True)
    assert "s3cret" not in repr(credentials)
    assert credentials.target.token == "s3cret"
    assert "s3cret" not in repr(credentials.target)


def test_a_token_is_refused_in_the_clear() -> None:
    with pytest.raises(ValueError, match="in the clear"):
        KrishivCredentials(host="krishiv.example", token="s3cret")


def test_the_spark_task_is_not_cached() -> None:
    assert krishiv_spark_task.cache_policy is NO_CACHE


def test_named_parameters_are_refused_before_connecting() -> None:
    connector = KrishivConnector()
    with pytest.raises(TypeError, match="positional"):
        connector.query("SELECT :a", {"a": 1})  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="positional"):
        asyncio.run(connector.fetch_all("SELECT :a", {"a": 1}))


def test_the_spark_address_takes_a_token_without_tls_only_by_the_name_localhost() -> None:
    assert Target(token="t").spark_connect_url == "sc://localhost:15002/;use_ssl=false;token=t"
    with pytest.raises(ValueError, match="only to `localhost`"):
        _ = Target(host="127.0.0.1", token="t").spark_connect_url


def test_a_one_part_database_is_never_read_as_a_catalog() -> None:
    from prefect_krishiv.blocks import _use

    assert _use("sales") == "USE NAMESPACE `sales`"
    assert _use("lake.sales") == "USE `lake`.`sales`"
