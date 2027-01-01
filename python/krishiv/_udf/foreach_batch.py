# SPDX-License-Identifier: Apache-2.0
"""A streaming query's ``foreachBatch`` function, as a Spark Connect client would call it.

The function gets a Spark Connect ``DataFrame`` of the micro-batch, which the server holds as a cached relation,
and a Spark Connect session bound to the session that started the query (ADR 0022). The worker has no network
(``socket()`` is refused), so the session's gRPC channel is not a connection: each call is one ``rpc`` message on
the control socket, which the server answers with ``rpc_reply`` (see ``pool_worker.py``). Only the server
decides what a call may reach.
"""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import Callable
from typing import Any

# (method name, request bytes) -> (status code, status message, reply body): the body is the responses, each a
# little-endian u32 length and the protobuf bytes, or the status details of a failure.
Call = Callable[[str, bytes], tuple[int, str, bytes]]

BATCH_ID = "streaming.sql.batchId"
SESSION_ID = "krishiv.foreachBatch.sessionId"
FRAME_ID = "krishiv.foreachBatch.frameId"


def _responses(body: bytes) -> list[bytes]:
    """The response messages of a successful call."""
    responses = []
    at = 0
    while at < len(body):
        end = at + 4 + int.from_bytes(body[at : at + 4], "little")
        responses.append(body[at + 4 : end])
        at = end
    return responses


def _rpc_error(code: int, message: str, details: bytes) -> Exception:
    """The error gRPC's client raises for a failed call, which PySpark turns into its own exceptions."""
    import grpc  # ty: ignore[unresolved-import]  # pool workers only

    status = next(status for status in grpc.StatusCode if status.value[0] == code)

    class CallError(grpc.RpcError, grpc.Call):
        def code(self) -> Any:
            return status

        def details(self) -> str:
            return message

        def trailing_metadata(self) -> Any:
            return (("grpc-status-details-bin", details),) if details else ()

        def initial_metadata(self) -> Any:
            return ()

        def is_active(self) -> bool:
            return False

        def time_remaining(self) -> None:
            return None

        def cancel(self) -> bool:
            return False

        def add_callback(self, callback: Any) -> bool:
            return False

        def __str__(self) -> str:
            return f"{status.name}: {message}"

    return CallError()


class _Channel:
    """The part of ``grpc.Channel`` Spark Connect's stub uses."""

    def __init__(self, call: Call) -> None:
        self._call = call
        # The function may use threads; the control socket carries one call at a time.
        self._lock = threading.Lock()

    def _send(self, method: str, request: bytes) -> list[bytes]:
        with self._lock:
            code, message, body = self._call(method.rsplit("/", 1)[-1], request)
        if code != 0:
            raise _rpc_error(code, message, body)
        return _responses(body)

    def unary_unary(self, method: str, request_serializer: Any, response_deserializer: Any, **_: Any) -> Any:
        def call(request: Any, **_: Any) -> Any:
            return response_deserializer(self._send(method, request_serializer(request))[0])

        return call

    def unary_stream(self, method: str, request_serializer: Any, response_deserializer: Any, **_: Any) -> Any:
        def call(request: Any, **_: Any) -> Any:
            responses = self._send(method, request_serializer(request))
            return (response_deserializer(response) for response in responses)

        return call

    def stream_unary(self, method: str, request_serializer: Any, response_deserializer: Any, **_: Any) -> Any:
        def call(requests: Any, **_: Any) -> Any:
            raise _rpc_error(12, "artifacts cannot be added from foreachBatch", b"")

        return call

    def stream_stream(self, method: str, request_serializer: Any, response_deserializer: Any, **_: Any) -> Any:
        return self.stream_unary(method, request_serializer, response_deserializer)

    def close(self) -> None:
        pass


def _session(session_id: str, call: Call) -> Any:
    """The Spark Connect session of the query's session, over ``call``; the active and default session."""
    os.environ["SPARK_CONNECT_MODE_ENABLED"] = "1"
    # The worker starts with `python -c`. PySpark takes a main module without a file for its own doctests, and then
    # ends the process when it finds no SPARK_HOME (`pyspark/sql/connect/utils.py`, `check_dependencies`).
    main = sys.modules["__main__"]
    if not hasattr(main, "__file__"):
        main.__file__ = __file__
    from pyspark.sql.connect.client.core import ChannelBuilder  # ty: ignore[unresolved-import]  # pool workers only
    from pyspark.sql.connect.session import SparkSession  # ty: ignore[unresolved-import]  # pool workers only

    class Loopback(ChannelBuilder):
        @property
        def host(self) -> str:
            return "localhost"

        def toChannel(self) -> Any:
            return _Channel(call)

    spark = SparkSession(connection=Loopback(params={ChannelBuilder.PARAM_SESSION_ID: session_id}))
    # A call is answered whole, so there is nothing to reattach to.
    spark._client.disable_reattachable_execute()
    SparkSession._set_default_and_active_session(spark)
    return spark


class ForeachBatch:
    """The function of a query's ``foreachBatch``: Spark Connect's command is the pickled function."""

    def __init__(self, command: bytes) -> None:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        self.command = command
        self.loads = cloudpickle.loads

    def run(self, conf: dict[str, str], call: Call) -> None:
        """Calls the function with the micro-batch ``conf`` names."""
        batch_id = int(conf.pop(BATCH_ID))
        frame_id = conf.pop(FRAME_ID)
        spark = _session(conf.pop(SESSION_ID), call)
        # Loaded after the session is the default one: a function's globals may ask for it.
        func = self.loads(self.command)
        func(spark._create_remote_dataframe(frame_id), batch_id)
