# SPDX-License-Identifier: Apache-2.0
"""Where a resource points, and the two ways to reach it."""

import ipaddress
from dataclasses import dataclass, field
from urllib.parse import quote

DEFAULT_PORT = 15002


def _address(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(host.removeprefix("[").removesuffix("]"))
    except ValueError:
        return None


@dataclass(frozen=True)
class Target:
    """One server. ``token`` is the bearer token; ``ca_certificate`` the path of a PEM file for a private CA."""

    host: str = "localhost"
    port: int = DEFAULT_PORT
    token: str | None = field(default=None, repr=False)
    tls: bool = False
    ca_certificate: str | None = None

    def __post_init__(self) -> None:
        if self.token and not self.tls and not self._on_this_machine():
            raise ValueError(
                f"krishiv: the token would be sent to {self.host} in the clear; set `tls` to true "
                "(only localhost and loopback addresses are allowed without it)"
            )
        if self.ca_certificate and not self.tls:
            raise ValueError("krishiv: `ca_certificate` needs `tls` set to true")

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
