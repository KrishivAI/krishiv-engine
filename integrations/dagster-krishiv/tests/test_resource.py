# SPDX-License-Identifier: Apache-2.0
"""What needs no server."""

import pytest

from dagster_krishiv import KrishivResource
from dagster_krishiv.resource import _quote
from dagster_krishiv.target import Target


def test_defaults() -> None:
    target = KrishivResource()._target
    assert target.flight_uri == "grpc://localhost:15002"
    assert target.spark_connect_url == "sc://localhost:15002/;use_ssl=false"


def test_token_and_tls_and_ipv6() -> None:
    target = Target(host="::1", token="a;b", tls=True)
    assert target.flight_uri == "grpc+tls://[::1]:15002"
    assert target.spark_connect_url == "sc://[::1]:15002/;use_ssl=true;token=a%3Bb"
    assert "a;b" not in repr(target)


def test_a_token_is_not_sent_in_the_clear() -> None:
    with pytest.raises(ValueError, match="in the clear"):
        _ = KrishivResource(host="krishiv.example", token="secret")._target


def test_a_ca_file_needs_tls_and_pyspark_takes_none() -> None:
    with pytest.raises(ValueError, match="needs `tls`"):
        Target(ca_certificate="/ca.pem")
    with pytest.raises(ValueError, match="GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"):
        _ = Target(tls=True, ca_certificate="/ca.pem").spark_connect_url


def test_schema_quoting() -> None:
    assert _quote("a.b`c") == "`a`.`b``c`"


def test_the_spark_address_takes_a_token_without_tls_only_by_the_name_localhost() -> None:
    assert Target(token="t").spark_connect_url == "sc://localhost:15002/;use_ssl=false;token=t"
    for host in ("127.0.0.1", "::1"):
        with pytest.raises(ValueError, match="only to `localhost`"):
            _ = Target(host=host, token="t").spark_connect_url


def test_a_one_part_database_is_never_read_as_a_catalog() -> None:
    from dagster_krishiv.resource import _use

    assert _use("sales") == "USE NAMESPACE `sales`"
    assert _use("lake.sales") == "USE `lake`.`sales`"
