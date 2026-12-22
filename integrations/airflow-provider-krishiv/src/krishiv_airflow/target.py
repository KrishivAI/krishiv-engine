# SPDX-License-Identifier: Apache-2.0
"""Where an Airflow connection points, and the two ways to reach it."""

import ipaddress
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

DEFAULT_PORT = 15002


def _flag(value: Any, name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    raise ValueError(f"krishiv: `{name}` in the connection's extra is true or false, not {value!r}")


def _address(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(host.removeprefix("[").removesuffix("]"))
    except ValueError:
        return None


@dataclass(frozen=True)
class Target:
    """One server, read from an Airflow connection.

    ``password`` is the bearer token and ``schema`` the current schema. The extra may hold ``tls`` (bool) and
    ``ca_certificate`` (path of a PEM file, for a certificate the system does not trust).
    """

    host: str = "localhost"
    port: int = DEFAULT_PORT
    schema: str | None = None
    token: str | None = field(default=None, repr=False)
    tls: bool = False
    ca_certificate: str | None = None

    @classmethod
    def from_connection(cls, connection: Any) -> "Target":
        extra = connection.extra_dejson
        target = cls(
            host=connection.host or "localhost",
            port=int(connection.port or DEFAULT_PORT),
            schema=connection.schema or None,
            token=connection.password or None,
            tls=_flag(extra.get("tls", False), "tls"),
            ca_certificate=extra.get("ca_certificate") or None,
        )
        if target.token and not target.tls and not target._on_this_machine():
            raise ValueError(
                f"krishiv: the token would be sent to {target.host} in the clear; set `tls` to true in the "
                "connection's extra (only localhost and loopback addresses are allowed without it)"
            )
        if target.ca_certificate and not target.tls:
            raise ValueError("krishiv: `ca_certificate` needs `tls` set to true")
        return target

    def _on_this_machine(self) -> bool:
        address = _address(self.host)
        return address.is_loopback if address else self.host.lower() == "localhost"

    @property
    def _endpoint(self) -> str:
        address = _address(self.host)
        host = f"[{address}]" if address and address.version == 6 else self.host
        return f"{host}:{self.port}"

    @property
    def flight_uri(self) -> str:
        return f"{'grpc+tls' if self.tls else 'grpc'}://{self._endpoint}"

    @property
    def spark_connect_url(self) -> str:
        """The Spark Connect address of the same server. It has no place for a CA file."""
        if self.ca_certificate:
            raise ValueError(
                "krishiv: PySpark takes no `ca_certificate`; set GRPC_DEFAULT_SSL_ROOTS_FILE_PATH to it at start"
            )
        if self.token and not self.tls and self.host.lower() != "localhost":
            # PySpark sends a token without TLS only to this name; for an address it starts a TLS handshake.
            raise ValueError("krishiv: PySpark sends a token without TLS only to `localhost`; use it or set `tls`")
        url = f"sc://{self._endpoint}/;use_ssl={'true' if self.tls else 'false'}"
        return f"{url};token={quote(self.token, safe='')}" if self.token else url
