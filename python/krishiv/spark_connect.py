# SPDX-License-Identifier: Apache-2.0
"""A PySpark Connect channel builder that takes its token from a file.

A token that is replaced while a session runs, such as the run token of a sandbox, cannot go in
the connection URL: PySpark keeps that one for the life of the session. The builder here reads the
file on every call, so the next call after a replacement sends the new token.

::

    from krishiv.spark_connect import token_file_channel_builder
    from pyspark.sql import SparkSession

    builder = token_file_channel_builder("sc://localhost:15002", "/run/krishiv/token")
    spark = SparkSession.builder.channelBuilder(builder).create()

PySpark is needed only when the function is called.
"""

from __future__ import annotations

import os
from collections import namedtuple
from typing import Any

__all__ = ["token_file_channel_builder"]

_ENV = "KRISHIV_TOKEN_FILE"
_LOOPBACK = ("localhost", "127.0.0.1", "[::1]")
_MAX_BYTES = 64 * 1024


def _read_token(path: str) -> str:
    """The token in ``path``. No error here holds any part of the file."""
    with open(path, "rb") as handle:
        raw = handle.read(_MAX_BYTES + 1)
    if len(raw) > _MAX_BYTES:
        raise ValueError(f"the token file {path} is larger than {_MAX_BYTES} bytes")
    token = raw.strip()
    if not token or not all(0x21 <= byte <= 0x7E for byte in token):
        raise ValueError(f"the token file {path} does not hold one token of printable ASCII")
    return token.decode("ascii")


def token_file_channel_builder(url: str, token_file: str | os.PathLike[str] | None = None) -> Any:
    """A channel builder for ``SparkSession.builder.channelBuilder`` with a token from a file.

    Every call sends ``authorization: Bearer <token>`` with the file's current content. No call is
    repeated: one that the server refuses fails as it would without this builder.

    Args:
        url: the ``sc://host:port`` connection string, without ``token=``. A host other than
            loopback needs ``use_ssl=true``, so the token is not sent in clear text.
        token_file: the file with the token; ``KRISHIV_TOKEN_FILE`` when omitted.

    Raises:
        ValueError: no token file is named, its content is not one token, the URL or
            ``SPARK_CONNECT_AUTHENTICATE_TOKEN`` already gives a credential, or the connection
            would send the token in clear text to another machine.
        OSError: the token file cannot be read.
    """
    import grpc
    from pyspark.sql.connect.client.core import DefaultChannelBuilder

    named = os.fspath(token_file) if token_file is not None else os.environ.get(_ENV)
    if not named:
        raise ValueError(f"name a token file or set {_ENV}")
    path = os.path.abspath(named)

    builder = DefaultChannelBuilder(url)
    if builder.token is not None or any(k.lower() == "authorization" for k, _ in builder.metadata()):
        raise ValueError(
            "the token comes from the token file: remove token= and authorization= from the URL "
            "and unset SPARK_CONNECT_AUTHENTICATE_TOKEN"
        )
    if not builder.use_ssl and builder.host not in _LOOPBACK:
        raise ValueError(f"add use_ssl=true to the URL: {builder.host} is not a loopback address")
    _read_token(path)  # a wrong path fails here rather than inside the first gRPC call

    fields = ("method", "timeout", "metadata", "credentials", "wait_for_ready", "compression")

    class Details(namedtuple("Details", fields), grpc.ClientCallDetails):
        pass

    def _with_token(details: Any) -> Any:
        values = {name: getattr(details, name, None) for name in fields}
        values["metadata"] = [
            *(details.metadata or ()),
            ("authorization", f"Bearer {_read_token(path)}"),
        ]
        return Details(**values)

    class TokenFileAuth(
        grpc.UnaryUnaryClientInterceptor,
        grpc.UnaryStreamClientInterceptor,
        grpc.StreamUnaryClientInterceptor,
        grpc.StreamStreamClientInterceptor,
    ):
        def intercept_unary_unary(self, continuation: Any, client_call_details: Any, request: Any) -> Any:
            return continuation(_with_token(client_call_details), request)

        def intercept_unary_stream(self, continuation: Any, client_call_details: Any, request: Any) -> Any:
            return continuation(_with_token(client_call_details), request)

        def intercept_stream_unary(self, continuation: Any, client_call_details: Any, request_iterator: Any) -> Any:
            return continuation(_with_token(client_call_details), request_iterator)

        def intercept_stream_stream(self, continuation: Any, client_call_details: Any, request_iterator: Any) -> Any:
            return continuation(_with_token(client_call_details), request_iterator)

    # PySpark's annotation names one of the four kinds; grpc takes an object that is all of them.
    builder.add_interceptor(TokenFileAuth())  # type: ignore[arg-type]
    if not builder.use_ssl:
        # gRPC sends a plaintext call to ``http_proxy``, loopback included: the token would leave
        # this machine. With TLS the token stays encrypted through a proxy.
        builder.setChannelOption("grpc.enable_http_proxy", 0)
    return builder
