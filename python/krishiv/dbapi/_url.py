# SPDX-License-Identifier: Apache-2.0
"""``krishiv://`` and ``krishivs://`` connection URLs."""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass, field
from urllib.parse import parse_qsl, unquote, urlsplit

from krishiv.dbapi._errors import InterfaceError

DEFAULT_PORT = 15002


@dataclass(frozen=True)
class Url:
    """A parsed URL. ``host`` is ``None`` for the embedded engine."""

    host: str | None
    port: int
    tls: bool
    catalog: str | None
    schema: str | None
    username: str | None
    password: str | None = field(repr=False, default=None)
    allow_plaintext_token: bool = False
    #: Session configuration, from the other query parameters of an embedded URL.
    conf: tuple[tuple[str, str], ...] = ()


def is_loopback(host: str) -> bool:
    """Whether a token may go to ``host`` in the clear: only addresses that need no name lookup to be local."""
    if host == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback


def parse(url: str) -> Url:
    """The parts of ``url``. Messages never repeat the URL: it can hold a token."""
    try:
        parts = urlsplit(url)
    except ValueError:
        raise InterfaceError(
            "the URL cannot be parsed (for example, unbalanced brackets around an IPv6 host)"
        ) from None
    if parts.scheme not in ("krishiv", "krishivs"):
        raise InterfaceError("a Krishiv URL starts with krishiv:// or krishivs://")
    if parts.fragment:
        raise InterfaceError("a Krishiv URL has no '#' part; write '#' as %23")
    tls = parts.scheme == "krishivs"
    try:
        port = parts.port
    except ValueError:
        raise InterfaceError("the port of the URL is not a number from 0 to 65535") from None
    host = parts.hostname
    if host is None and (tls or parts.netloc):
        raise InterfaceError("the URL names no host; krishiv:/// is the embedded engine")

    path = parts.path.removeprefix("/").removesuffix("/")
    if "/" in path:
        raise InterfaceError("the path of the URL is one schema name")
    schema = unquote(path) or None

    catalog: str | None = None
    allow = False
    conf: list[tuple[str, str]] = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        if key in ("token", "token_from_env"):
            raise InterfaceError(
                f"'{key}' is not accepted in the URL; give the token as the password "
                "(krishivs://token:<TOKEN>@host) or call connect(token=...)"
            )
        if key == "catalog":
            catalog = value or None
        elif host is None:
            if key == "allowPlaintextToken":
                raise InterfaceError("allowPlaintextToken applies to a server URL only")
            conf.append((key, value))
        elif key == "allowPlaintextToken":
            allow = value.lower() == "true"
        else:
            raise InterfaceError(f"unknown URL parameter '{key}'")
    return Url(
        host=host,
        port=DEFAULT_PORT if port is None else port,
        tls=tls,
        catalog=catalog,
        schema=schema,
        username=unquote(parts.username) if parts.username is not None else None,
        password=unquote(parts.password) if parts.password is not None else None,
        allow_plaintext_token=allow,
        conf=tuple(conf),
    )


def quoted(name: str) -> str:
    """``name`` as a backquoted SQL identifier."""
    return "`" + name.replace("`", "``") + "`"


def use_statement(catalog: str | None, schema: str | None) -> str | None:
    """The one ``USE`` that selects ``catalog`` and ``schema``; ``None`` when both are absent.

    The engine has no ``SET CATALOG``. A catalog alone is ``USE name``, which picks a namespace
    of the current catalog when no catalog has the name, so the caller checks the current
    catalog afterwards. A schema alone is ``USE NAMESPACE``, a namespace even when a catalog
    has its name.
    """
    if catalog is not None:
        return f"USE {quoted(catalog)}" + ("" if schema is None else f".{quoted(schema)}")
    return None if schema is None else f"USE NAMESPACE {quoted(schema)}"
