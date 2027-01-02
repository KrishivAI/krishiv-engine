# SPDX-License-Identifier: Apache-2.0
"""``krishiv.dbapi`` against a real ``krishiv server``.

Set ``KRISHIV_BIN`` to a ``krishiv`` binary built with ``flight-sql``; without it, or without the
ADBC driver, the module is skipped.
"""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import threading
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

import krishiv.dbapi as dbapi

pytest.importorskip("pyarrow")
pytest.importorskip("adbc_driver_flightsql")

_BIN = os.environ.get("KRISHIV_BIN")
pytestmark = pytest.mark.skipif(not _BIN or os.name == "nt", reason="needs KRISHIV_BIN (a krishiv binary)")

_TOKEN = "dbapi-admin-token-0123456789abcdef012"
_FIXTURES = Path(__file__).parents[2] / "crates/krishiv-session/tests/fixtures/tls"


class _Server:
    def __init__(self, directory: Path, tls: bool) -> None:
        secret = directory / "admin.token"
        secret.write_text(_TOKEN)
        secret.chmod(0o600)
        conf = [
            f"krishiv.spill.dir={directory / 'spill'}",
            f"spark.sql.warehouse.dir={directory / 'warehouse'}",
            # The confinement of server mode: managed tables are written under an allowed root.
            f"krishiv.io.local.allowedRoots={directory.resolve()}",
            f"krishiv.auth.tokens.adbc.secret=file:{secret}",
            "krishiv.auth.tokens.adbc.principal=adbc",
            "krishiv.auth.tokens.adbc.role=admin",
        ]
        if tls:
            key = directory / "server.key"
            key.write_bytes((_FIXTURES / "server.key").read_bytes())
            key.chmod(0o600)
            conf += [f"krishiv.server.tls.certFile={_FIXTURES / 'server.pem'}", f"krishiv.server.tls.keyFile={key}"]
        assert _BIN is not None
        args = [_BIN, "server", "--allow-root", "--port", "0", "--connect-port", "0"]
        for c in conf:
            args += ["--conf", c]
        self._child = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.address = ""
        assert self._child.stdout is not None
        # A server that never prints its ready line would block the read: kill it, so the loop ends.
        watchdog = threading.Timer(120, self._child.kill)
        watchdog.start()
        for line in self._child.stdout:
            if line.startswith("krishiv server: Spark Connect on sc://"):
                self.address = line.strip().removeprefix("krishiv server: Spark Connect on sc://")
                self.address = self.address.split(";")[0].rstrip("/")
            if line.strip() == "krishiv server: Arrow Flight SQL on the same port":
                break
        watchdog.cancel()
        assert self.address, "the server did not start with Flight SQL"
        self.port = int(self.address.rsplit(":", 1)[1])

    def stop(self) -> None:
        self._child.terminate()
        self._child.wait(timeout=60)


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[_Server]:
    s = _Server(tmp_path_factory.mktemp("dbapi-server"), tls=False)
    yield s
    s.stop()


def _connect(server: _Server, **options: Any) -> Any:
    options.setdefault("token", _TOKEN)
    return dbapi.connect(f"krishiv://localhost:{server.port}", **options)


def _all(connection: Any, sql: str, parameters: Any = None) -> list[tuple[Any, ...]]:
    with connection.cursor() as cursor:
        return cursor.execute(sql, parameters).fetchall()


_SAME = (
    "SELECT true AS b, 7 AS i, 1.5D AS d, CAST('1.25' AS DECIMAL(5,2)) AS dec, 'x' AS s, X'00ff' AS bin, "
    "DATE'2024-02-29' AS day, TIMESTAMP'2024-01-02 03:04:05' AS ts, array(1, 2) AS a, map('a', 1) AS m, "
    "named_struct('f', 1) AS st, NULL AS n"
)


def test_results_equal_the_embedded_engine(server: _Server) -> None:
    with _connect(server) as remote, dbapi.connect() as embedded:
        got = []
        for connection in (embedded, remote):
            cursor = connection.cursor()
            cursor.execute(_SAME)
            got.append((cursor.description, cursor.fetchall()))
        assert got[0] == got[1]
        for c in (embedded, remote):
            with pytest.raises(dbapi.NotSupportedError, match="'c'"):
                c.cursor().execute("SELECT parse_json('1') AS c")


def test_parameters_errors_and_row_counts(server: _Server) -> None:
    with _connect(server) as c:
        values = ["it's ? $name", 7, 1.5, True, Decimal("2.50"), dt.date(2024, 1, 1), b"\x01", None]
        assert list(_all(c, "SELECT ?, ?, ?, ?, ?, ?, ?, ?", values)[0]) == values
        cursor = c.cursor()
        for i in range(200):
            assert cursor.execute("SELECT ? + 1", [i]).fetchall() == [(i + 1,)]
        cursor.execute("CREATE TABLE dbapi_counts (a INT) USING parquet")
        cursor.execute("INSERT INTO dbapi_counts VALUES (1)")
        assert cursor.rowcount == -1
        cursor.executemany("INSERT INTO dbapi_counts VALUES (?)", [[2], [3]])
        assert cursor.rowcount == -1
        assert cursor.execute("SELECT a FROM dbapi_counts ORDER BY a").fetchall() == [(1,), (2,), (3,)]
        with pytest.raises(dbapi.ProgrammingError, match="TABLE_OR_VIEW_NOT_FOUND"):
            _all(c, "SELECT * FROM no_such_table_anywhere")
        assert _all(c, "SELECT 1") == [(1,)]


def test_a_bound_string_is_not_substituted(server: _Server) -> None:
    """As with ``krishiv:///``: only the statement's own text is, where an unset key leaves the empty string."""
    with _connect(server) as c:
        text = "a ${krishiv.test.unset} b"
        assert _all(c, f"SELECT ?, '{text}'", [text]) == [(text, "a  b")]


def test_schema_and_conf(server: _Server) -> None:
    with _connect(server) as c:
        c.cursor().execute("CREATE DATABASE dbapi_ns")
    with _connect(server, schema="dbapi_ns", conf={"spark.sql.shuffle.partitions": "3"}) as c:
        assert _all(c, "SELECT current_schema()") == [("dbapi_ns",)]
        assert _all(c, "SET spark.sql.shuffle.partitions") == [("spark.sql.shuffle.partitions", "3")]
    # `USE dbapi_ns` succeeds as a schema, so only the driver's catalog check refuses it.
    with pytest.raises(dbapi.ProgrammingError, match="there is no catalog named 'dbapi_ns'"):
        _connect(server, catalog="dbapi_ns")


def test_authentication(server: _Server, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KRISHIV_TOKEN", _TOKEN)
    with pytest.raises(dbapi.OperationalError, match="No authentication token"):
        _all(dbapi.connect(f"krishiv://localhost:{server.port}"), "SELECT 1")
    with dbapi.connect(f"krishiv://localhost:{server.port}", token_from_env=True) as c:
        assert _all(c, "SELECT 1") == [(1,)]
    with dbapi.connect(f"krishiv://token:{_TOKEN}@localhost:{server.port}") as c:
        assert _all(c, "SELECT 1") == [(1,)]
    with pytest.raises(dbapi.OperationalError, match="Invalid authentication token") as caught:
        _all(_connect(server, token="0" * 64), "SELECT 1")
    assert "0" * 64 not in str(caught.value)
    with pytest.raises(dbapi.Error, match=r"(?i)plaintext"):
        dbapi.connect("krishiv://db.example.invalid", token=_TOKEN)
    with pytest.raises(dbapi.Error, match=r"(?i)plaintext"):
        dbapi.connect("krishiv://db.example.invalid", token=_TOKEN, allow_plaintext_token="false")


def test_close_frees_the_server_session(server: _Server) -> None:
    # More connections than the server's limit of 100 sessions: each close() must end its session.
    for _ in range(200):
        with _connect(server) as c:
            assert _all(c, "SELECT 1") == [(1,)]


def test_a_reset_session_is_noticed(server: _Server) -> None:
    with _connect(server) as c:
        # RESET restores configuration only: the session and its marker view stay.
        c.cursor().execute("RESET")
        c._backend.failed(dbapi.OperationalError("a failed statement"))
        assert _all(c, "SELECT 1") == [(1,)]
        # A lost session has no marker view; dropping it stands in for a server restart.
        c.cursor().execute(f"DROP VIEW {c._backend._marker}")
        c._backend._last_success -= 3600
        with pytest.raises(dbapi.OperationalError, match="server session was reset"):
            _all(c, "SELECT 1")


def test_tls(tmp_path: Path) -> None:
    s = _Server(tmp_path, tls=True)
    try:
        # The server listens on 127.0.0.1 only. With `localhost` the driver also dials [::1] and, when the
        # certificate is refused on 127.0.0.1, reports the refused [::1] connection instead.
        url = f"krishivs://token:{_TOKEN}@127.0.0.1:{s.port}"
        with dbapi.connect(url, tls_root_certs=str(_FIXTURES / "ca.pem")) as c:
            assert _all(c, "SELECT 1") == [(1,)]
        with pytest.raises(dbapi.OperationalError, match="certificate"):
            _all(dbapi.connect(url), "SELECT 1")
    finally:
        s.stop()


def test_executemany_binds_lists_of_differing_types(server: _Server) -> None:
    with _connect(server) as c:
        cursor = c.cursor()
        cursor.execute("CREATE TABLE dbapi_mixed (a STRING) USING parquet")
        cursor.executemany("INSERT INTO dbapi_mixed VALUES (CAST(? AS STRING))", [(1,), ("a",), (True,), (None,)])
        assert sorted(_all(c, "SELECT a FROM dbapi_mixed"), key=str) == [("1",), ("a",), ("true",), (None,)]
        with pytest.raises(dbapi.ProgrammingError, match="differ in length"):
            cursor.executemany("SELECT ?", [(), (1,)])


def test_int_parameters_and_check_session(server: _Server) -> None:
    with _connect(server) as c:
        assert c.own_session
        assert _all(c, "SELECT id FROM range(5) ORDER BY id LIMIT ?", (2,)) == [(0,), (1,)]
        c.check_session()
        # A lost session has no marker view; check_session looks at once, unlike a statement.
        c.cursor().execute(f"DROP VIEW {c._backend._marker}")
        with pytest.raises(dbapi.OperationalError):
            c.check_session()
