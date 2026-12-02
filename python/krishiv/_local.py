# SPDX-License-Identifier: Apache-2.0
"""``krishiv.start_local()``: an in-process Spark Connect server for stock PySpark (P3-T016)."""

from __future__ import annotations

import atexit
import contextlib
import gc
import sys
from typing import TYPE_CHECKING

from krishiv import _native

if TYPE_CHECKING:
    from collections.abc import Mapping
    from types import TracebackType

__all__ = ["LocalConnect", "start_local"]

# Servers not yet stopped are held here, so a dropped handle does not stop one a client still uses
# (``remote(krishiv.start_local().url)``); the exit hook stops them: no thread or port outlives
# the interpreter.
_RUNNING: set[LocalConnect] = set()


def _stop_all() -> None:
    for server in list(_RUNNING):
        # One failing stop must not leave the other servers running.
        with contextlib.suppress(Exception):
            server.stop()


atexit.register(_stop_all)


class LocalConnect:
    """A Spark Connect server running in this process, on a free loopback port.

    Connect any Spark Connect client to :attr:`url` (``sc://localhost:<port>/;token=<token>``); the
    token is generated for this server and every request must carry it. The server is stopped by
    :meth:`stop`, by leaving a ``with`` block, or at interpreter exit. Dropping the handle does
    not stop it: the server stays up until one of those.
    """

    def __init__(self, native: _native.LocalConnectServer) -> None:
        self._native = native
        _RUNNING.add(self)

    @property
    def url(self) -> str:
        """The connection string: ``sc://localhost:<port>/;token=<token>``."""
        return self._native.connection_string

    @property
    def port(self) -> int:
        """The loopback port the server listens on (``127.0.0.1`` and ``[::1]``, nothing else)."""
        return self._native.port

    @property
    def token(self) -> str:
        """The token a client must present (sent as ``authorization: Bearer <token>``)."""
        return self._native.token

    @property
    def running(self) -> bool:
        """Whether the server is still serving."""
        return self._native.is_running()

    def _close_clients(self) -> None:
        """Close the ``pyspark-client`` connections made to this server (QA2-5).

        The client registers an exit hook that sends a cleanup command to its server; with the
        server already stopped (the end of a ``with`` block, then a script that never called
        ``spark.stop()``) that command retries for minutes and the interpreter seems to hang. A
        closed client skips it. The clients are the ones carrying this server's token.
        """
        core = sys.modules.get("pyspark.sql.connect.client.core")
        client_type = getattr(core, "SparkConnectClient", None)
        if client_type is None:
            return
        token = self.token
        for obj in gc.get_objects():
            if not isinstance(obj, client_type):
                continue
            with contextlib.suppress(Exception):
                if obj._builder.token == token and not obj.is_closed:
                    obj.close()

    def stop(self) -> None:
        """Stop the server and wait for its thread: the port is free when this returns.

        A ``pyspark-client`` still connected is closed first, so a script that never calls
        ``spark.stop()`` still ends. Stopping a stopped server does nothing.
        """
        if self.running:
            with contextlib.suppress(Exception):
                self._close_clients()
        try:
            self._native.stop()
        finally:
            # The native stop joins the thread even when it reports a failure: the server is gone.
            _RUNNING.discard(self)

    def __enter__(self) -> LocalConnect:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.stop()

    def __repr__(self) -> str:
        return f"LocalConnect(port={self.port}, running={self.running})"


def start_local(config: Mapping[str, str] | None = None) -> LocalConnect:
    """Start an in-process Spark Connect server and return its handle.

    The server listens on a free port of the loopback addresses ``127.0.0.1`` and ``[::1]``
    only. A stock ``pyspark-client`` connects with
    ``SparkSession.builder.remote(server.url).getOrCreate()``. ``config`` holds ``krishiv.*``
    settings of the server's sessions.

    This is not ``SparkSession.builder.remote("local")``, which starts a JVM and is not supported.

    Example::

        with krishiv.start_local() as server:
            spark = SparkSession.builder.remote(server.url).getOrCreate()  # pyspark-client
            spark.range(3).show()
    """
    pairs = [(str(k), str(v)) for k, v in (config or {}).items()]
    return LocalConnect(_native.LocalConnectServer(pairs or None))
