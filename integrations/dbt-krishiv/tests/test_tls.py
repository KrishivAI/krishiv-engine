# SPDX-License-Identifier: Apache-2.0
"""The Flight SQL client trusts the roots that ``SSL_CERT_FILE`` names: the adapter sets none itself."""

import os
import shutil
import subprocess
import sys

import pyarrow.flight
import pytest

# The driver reads the variable once, so each case is a process of its own.
QUERY = """
import sys
from adbc_driver_flightsql import dbapi
try:
    with dbapi.connect(sys.argv[1], autocommit=True) as connection, connection.cursor() as cursor:
        cursor.execute("select 1")
except Exception as error:
    print(error)
"""


@pytest.mark.skipif(sys.platform != "linux", reason="SSL_CERT_FILE names the roots on Linux only")
@pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl to make a certificate")
def test_the_client_trusts_the_roots_of_ssl_cert_file(tmp_path):
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    openssl = "openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost"
    subprocess.run(
        [*openssl.split(), "-addext", "subjectAltName=DNS:localhost", "-keyout", str(key), "-out", str(cert)],
        check=True,
        capture_output=True,
    )

    def error(uri, roots):
        env = {**os.environ, "SSL_CERT_FILE": str(roots)}
        command = [sys.executable, "-c", QUERY, uri]
        return subprocess.run(command, env=env, check=True, capture_output=True, text=True, timeout=60).stdout

    pair = (cert.read_bytes(), key.read_bytes())
    with pyarrow.flight.FlightServerBase("grpc+tls://localhost:0", tls_certificates=[pair]) as server:
        uri = f"grpc+tls://localhost:{server.port}"
        nothing = tmp_path / "none.pem"
        nothing.write_text("")
        assert "certificate" in error(uri, nothing)
        # The server answers no query, which it can only say after the handshake.
        answer = error(uri, cert)
        assert answer
        assert "certificate" not in answer
