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


def _stop_clients_of(port: int) -> None:
    """Stop the ``pyspark-client`` sessions (and close bare clients) connected to ``port``.

    QA2-5: a Connect client registers an exit hook that sends a cleanup command to its server;
    against a stopped server that command retries for minutes, so a script that leaves the
    ``with`` block without ``spark.stop()`` hangs at exit. A closed client skips the command
    (``SparkConnectClient`` checks ``is_closed`` first), so the server closes its own clients
    before it stops. Only clients of this server's loopback port are touched; ``pyspark`` is
    never imported here, so nothing happens when it is not in use.
    """
    core = sys.modules.get("pyspark.sql.connect.client.core")
    if core is None:
        return
    client_type = getattr(core, "SparkConnectClient", None)
    if client_type is None:
        return
    session_mod = sys.modules.get("pyspark.sql.connect.session")
    session_type = getattr(session_mod, "SparkSession", None) if session_mod else None
    endpoints = {f"localhost:{port}", f"127.0.0.1:{port}", f"[::1]:{port}"}

    def ours(client: object) -> bool:
        builder = getattr(client, "_builder", None)
        try:
            return getattr(builder, "endpoint", None) in endpoints
        except Exception:  # a foreign builder must not fail stop()
            return False

    sessions = []
    clients = []
    for obj in gc.get_objects():
        # `type(obj)`, not `isinstance`: the heap holds `weakref.proxy` objects, and `isinstance`
        # asks a proxy for its referent's `__class__`, which raises `ReferenceError` once the
        # referent is gone (seen with pyspark-client 4.3.0) and would end the whole scan.
        kind = type(obj)
        if session_type is not None and issubclass(kind, session_type):
            sessions.append(obj)
        elif issubclass(kind, client_type):
            clients.append(obj)
    # A session's stop releases it on the server, then closes its client.
    for session in sessions:
        if ours(getattr(session, "_client", None)):
            with contextlib.suppress(Exception):
                session.stop()
    for client in clients:
        if ours(client) and not getattr(client, "is_closed", True):
            with contextlib.suppress(Exception):
                client.close()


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

    def stop(self) -> None:
        """Stop the server and wait for its thread: the port is free when this returns.

        Stopping a stopped server does nothing. The ``pyspark-client`` sessions connected to this
        server are stopped first, so their exit cleanup does not wait on a stopped server.
        """
        if self._native.is_running():
            with contextlib.suppress(Exception):
                _stop_clients_of(self.port)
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
    settings of the server's sessions, and catalog declarations (``krishiv.catalog.<name>.*``,
    ``spark.sql.catalog.<name>*``, ``spark.sql.defaultCatalog``), as on ``SparkSession.builder``.

    Stop the client (``spark.stop()``) before the server: ``pyspark-client`` runs a cleanup command
    when the interpreter exits, and against a server that is already stopped it retries for minutes.

    This is not ``SparkSession.builder.remote("local")``, which starts a JVM and is not supported.

    Example::

        with krishiv.start_local() as server:
            spark = SparkSession.builder.remote(server.url).getOrCreate()  # pyspark-client
            try:
                spark.range(3).show()
            finally:
                spark.stop()  # before the server stops, also when a statement fails
    """
    pairs = [(str(k), str(v)) for k, v in (config or {}).items()]
    return LocalConnect(_native.LocalConnectServer(pairs or None))
