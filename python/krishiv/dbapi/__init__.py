# SPDX-License-Identifier: Apache-2.0
"""A PEP 249 (DB-API 2.0) driver for Krishiv, embedded (``krishiv:///``) or against a server
(``krishiv://host:port``, ``krishivs://`` with TLS) over Arrow Flight SQL.

>>> import krishiv.dbapi
>>> with krishiv.dbapi.connect("krishiv:///") as conn:
...     cur = conn.cursor()
...     cur.execute("SELECT ? + 1", (41,)).fetchall()
[(42,)]
"""

from __future__ import annotations

import datetime
import os
from collections.abc import Mapping
from typing import Any

from krishiv.dbapi._connection import Connection, Cursor
from krishiv.dbapi._errors import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)
from krishiv.dbapi._url import parse
from krishiv.dbapi._values import BINARY, DATETIME, NUMBER, ROWID, STRING, require_pyarrow

apilevel = "2.0"
#: Threads may share the module, not connections.
threadsafety = 1
paramstyle = "qmark"

#: The PEP 249 constructors of parameter values. There is no ``Time``: the driver binds no TIME.
Date = datetime.date
Timestamp = datetime.datetime
DateFromTicks = datetime.date.fromtimestamp
TimestampFromTicks = datetime.datetime.fromtimestamp
Binary = bytes

_OPTIONS = ("catalog", "schema", "allow_plaintext_token")


def connect(
    url: str | None = None,
    *,
    token: str | None = None,
    token_from_env: bool = False,
    username: str | None = None,
    tls_root_certs: str | None = None,
    conf: Mapping[str, str] | None = None,
    **options: Any,
) -> Connection:
    """A connection to the engine ``url`` names; no URL is ``krishiv:///``, the engine in this process.

    Args:
        url: ``krishiv:///[schema]`` or ``krishiv[s]://[user:token@]host[:port][/schema]``.
        token: the server's bearer token; the same as giving it as the URL's password.
        token_from_env: read the token from ``KRISHIV_TOKEN`` when no password or token is given.
        username: with a password, HTTP Basic authentication (``token`` or none is bearer).
        tls_root_certs: PEM text, or the path of a PEM file, of the certificates to trust.
        conf: session configuration.
        **options: ``catalog``, ``schema`` and ``allow_plaintext_token``, as in the URL.
    """
    if unknown := sorted(set(options) - set(_OPTIONS)):
        raise InterfaceError(f"unknown connection option '{unknown[0]}'")
    require_pyarrow()
    parsed = parse(url if url is not None else "krishiv:///")
    catalog = options.get("catalog", parsed.catalog)
    schema = options.get("schema", parsed.schema)
    settings = dict(parsed.conf) | dict(conf or {})

    if parsed.host is None:
        if token is not None or token_from_env or username is not None or tls_root_certs is not None:
            raise InterfaceError("the embedded engine takes no credentials or certificates")
        from krishiv.dbapi._embedded import EmbeddedBackend

        return Connection(EmbeddedBackend(url or "krishiv:///", catalog, schema, settings))

    password = parsed.password
    if token is not None:
        if password is not None:
            raise InterfaceError("give the token once: as the URL's password or as token=")
        password = token
    elif token_from_env and password is None:
        password = os.environ.get("KRISHIV_TOKEN") or None
        if password is None:
            raise InterfaceError("token_from_env is set and KRISHIV_TOKEN is not")

    from krishiv.dbapi._remote import RemoteBackend

    return Connection(
        RemoteBackend(
            parsed,
            username=username if username is not None else parsed.username,
            password=password,
            # As in the URL, only "true" turns a string on.
            allow_plaintext=str(options.get("allow_plaintext_token", parsed.allow_plaintext_token)).lower() == "true",
            tls_root_certs=tls_root_certs,
            catalog=catalog,
            schema=schema,
            conf=settings,
        )
    )


__all__ = [
    "BINARY",
    "DATETIME",
    "NUMBER",
    "ROWID",
    "STRING",
    "Binary",
    "Connection",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Date",
    "DateFromTicks",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Timestamp",
    "TimestampFromTicks",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "threadsafety",
]
