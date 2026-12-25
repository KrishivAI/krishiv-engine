# SPDX-License-Identifier: Apache-2.0
"""``krishiv.dbapi`` without a server: the Flight SQL backend over a stand-in ADBC driver, URLs, values
and error mapping. ``test_dbapi_remote.py`` runs the same backend against a real server."""

from __future__ import annotations

import enum
import sys
import types
from typing import Any

import pytest

import krishiv.dbapi as dbapi
from krishiv.dbapi import _errors, _url, _values

pa = pytest.importorskip("pyarrow")


class _Options(enum.Enum):
    WITH_COOKIE_MIDDLEWARE = "cookies"
    AUTHORIZATION_HEADER = "authorization"
    TLS_ROOT_CERTS = "roots"


class _AdbcError(Exception):
    def __init__(self, message: str, error_class: str, sqlstate: str) -> None:
        super().__init__(message)
        self.details = [("x-krishiv-error-class", error_class.encode()), ("x-krishiv-sqlstate", sqlstate)]


class _Driver:
    """Records what the backend does; ``fail`` maps a piece of SQL to the error it raises."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.fail: dict[str, Exception] = {}
        self.catalog = "spark_catalog"
        self.uri = ""
        self.options: dict[str, str] = {}
        self.closed = False
        self.cancelled = 0
        self.many: list[int] = []
        self.result = pa.table({"a": pa.array([1, 2], pa.int32())})

    def connect(self, uri: str, db_kwargs: dict[str, str], autocommit: bool) -> _Driver:
        assert autocommit
        self.uri, self.options = uri, db_kwargs
        return self

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def close(self) -> None:
        self.closed = True


class _Cursor:
    def __init__(self, driver: _Driver) -> None:
        self.driver = driver

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def execute(self, sql: str, parameters: Any = None) -> None:
        self.driver.statements.append(sql)
        for piece, error in self.driver.fail.items():
            if piece in sql:
                raise error

    def executemany(self, sql: str, batch: Any) -> None:
        self.execute(sql)
        self.driver.many.append(batch.num_rows)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return []

    def fetchone(self) -> tuple[Any, ...]:
        return (self.driver.catalog,)

    def fetch_record_batch(self) -> Any:
        return self.driver.result.to_reader()

    def adbc_cancel(self) -> None:
        self.driver.cancelled += 1

    def close(self) -> None:
        pass


@pytest.fixture
def driver(monkeypatch: pytest.MonkeyPatch) -> _Driver:
    fake = _Driver()
    package = types.ModuleType("adbc_driver_flightsql")
    module = types.ModuleType("adbc_driver_flightsql.dbapi")
    package.DatabaseOptions = _Options  # type: ignore[attr-defined]
    package.dbapi = module  # type: ignore[attr-defined]
    module.connect = fake.connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "adbc_driver_flightsql", package)
    monkeypatch.setitem(sys.modules, "adbc_driver_flightsql.dbapi", module)
    return fake


def test_connecting_sends_credentials_and_session_settings(driver: _Driver) -> None:
    with dbapi.connect("krishivs://token:secret@db.example/sales?catalog=spark_catalog", conf={"a.b": "c"}):
        assert driver.uri == "grpc+tls://db.example:15002"
        assert driver.options["authorization"] == "Bearer secret"
        assert driver.statements[:2] == ["SET `a.b`=`c`", "USE `spark_catalog`.`sales`"]
    assert driver.closed


def test_a_user_and_password_and_pem_certificates_go_to_the_driver(driver: _Driver, tmp_path: Any) -> None:
    pem = tmp_path / "root.pem"
    pem.write_text("-----BEGIN CERTIFICATE-----\n", encoding="ascii")
    dbapi.connect("krishivs://ann:pw@[::1]:1234", tls_root_certs=str(pem)).close()
    assert driver.uri == "grpc+tls://[::1]:1234"
    assert (driver.options["username"], driver.options["password"]) == ("ann", "pw")
    assert driver.options["roots"].startswith("-----BEGIN")
    dbapi.connect("krishivs://h", tls_root_certs="-----BEGIN X").close()
    assert driver.options["roots"] == "-----BEGIN X"


@pytest.mark.parametrize(
    ("url", "options", "message"),
    [
        ("krishiv://token:t@db.example", {}, "not sent without TLS"),
        ("krishiv://ann@localhost", {}, "needs a password"),
        ("krishiv://localhost", {"tls_root_certs": "-----BEGIN X"}, "needs a krishivs"),
        ("krishivs://h", {"tls_root_certs": "/no/such/file"}, "neither PEM text"),
    ],
)
def test_bad_connection_options_are_refused(driver: _Driver, url: str, options: dict[str, Any], message: str) -> None:
    with pytest.raises(dbapi.InterfaceError, match=message):
        dbapi.connect(url, **options)


def test_an_unknown_catalog_closes_the_connection(driver: _Driver) -> None:
    with pytest.raises(dbapi.ProgrammingError, match="no catalog named 'other'"):
        dbapi.connect("krishiv://localhost?catalog=other")
    assert driver.closed


def test_without_the_driver_the_extra_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "adbc_driver_flightsql", None)
    monkeypatch.setitem(sys.modules, "adbc_driver_flightsql.dbapi", None)
    with pytest.raises(ImportError, match=r"krishiv\[dbapi\]"):
        dbapi.connect("krishiv://localhost")


def test_statements_fetch_bind_and_cancel(driver: _Driver) -> None:
    with dbapi.connect("krishiv://localhost") as connection, connection.cursor() as cursor:
        assert cursor.execute("SELECT ?", [1]).fetchall() == [(1,), (2,)]
        connection.cursor().execute("SELECT 2").close()
        cursor.executemany("INSERT ?", [(1,), (2,), (3,)])
        assert driver.many == [3]
        cursor.executemany("INSERT types", [(1,), ("a",)])
        assert driver.statements[-2:] == ["INSERT types", "INSERT types"]


def test_a_failed_executemany_says_how_far_it_got(driver: _Driver) -> None:
    error = _AdbcError("boom", "DIVIDE_BY_ZERO", "22012")
    with dbapi.connect("krishiv://localhost") as connection, connection.cursor() as cursor:
        driver.fail["INSERT"] = error
        with pytest.raises(dbapi.DataError, match="at least 0 of 2"):
            cursor.executemany("INSERT ?", [(1,), (2,)])
        with pytest.raises(dbapi.DataError, match="0 of 2 parameter lists had run"):
            cursor.executemany("INSERT ?", [(1,), ("a",)])


def test_a_lost_server_session_closes_the_connection(driver: _Driver) -> None:
    from krishiv.dbapi._remote import RemoteBackend

    backend = RemoteBackend(
        _url.parse("krishiv://localhost"),
        username=None,
        password=None,
        allow_plaintext=False,
        tls_root_certs=None,
        catalog=None,
        schema=None,
        conf={},
    )
    statement = backend.statement()
    statement.run("SELECT 1", None)
    statement.cancel()
    assert driver.cancelled == 1
    backend.check_session()
    backend.failed(_errors.OperationalError("gone"))
    backend.check_session()
    assert "current_schema" in driver.statements[-1]

    driver.fail["current_schema"] = _AdbcError("other", "DIVIDE_BY_ZERO", "22012")
    with pytest.raises(dbapi.DataError):
        backend.check_session(now=True)
    driver.fail["current_schema"] = _AdbcError(backend._marker, "TABLE_OR_VIEW_NOT_FOUND", "42P01")
    with pytest.raises(dbapi.OperationalError, match="session was reset"):
        backend.check_session(now=True)
    assert driver.closed
    with pytest.raises(dbapi.InterfaceError, match="closed"):
        backend.check_session()


@pytest.mark.parametrize(
    ("url", "message"),
    [
        ("krishiv://[::1", "cannot be parsed"),
        ("http://h", "starts with krishiv://"),
        ("krishiv://h#x", "no '#' part"),
        ("krishiv://h:99999", "not a number"),
        ("krishivs://", "names no host"),
        ("krishiv://h/a/b", "one schema name"),
        ("krishiv://h?token=x", "not accepted in the URL"),
        ("krishiv:///?allowPlaintextToken=true", "server URL only"),
        ("krishiv://h?zzz=1", "unknown URL parameter"),
    ],
)
def test_urls_that_are_refused(url: str, message: str) -> None:
    with pytest.raises(dbapi.InterfaceError, match=message):
        _url.parse(url)


def test_url_parts_and_loopback() -> None:
    url = _url.parse("krishiv://127.0.0.1/s?allowPlaintextToken=TRUE&catalog=c")
    assert (url.schema, url.catalog, url.allow_plaintext_token) == ("s", "c", True)
    assert _url.parse("krishiv:///?k=v").conf == (("k", "v"),)
    assert _url.is_loopback("::1")
    assert not _url.is_loopback("db.example")
    assert _url.use_statement(None, "a`b") == "USE NAMESPACE `a``b`"
    assert _url.use_statement(None, None) is None


@pytest.mark.parametrize(
    ("arrow_type", "kind"),
    [
        (pa.time64("us"), "TIME"),
        (pa.timestamp("ns"), "nanosecond TIMESTAMP"),
        (pa.list_(pa.time32("s")), "TIME"),
        (pa.map_(pa.string(), pa.timestamp("ns")), "nanosecond TIMESTAMP"),
        (pa.struct([pa.field("v", pa.binary(), metadata={"variant": "true"})]), "VARIANT"),
        (pa.struct([pa.field("g", pa.binary(), metadata={"geometry": "true"})]), "GEOMETRY"),
        (pa.struct([pa.field("g", pa.binary(), metadata={"geography": "true"})]), "GEOGRAPHY"),
        (pa.month_day_nano_interval(), "year-month or calendar INTERVAL"),
    ],
)
def test_result_types_the_driver_refuses(arrow_type: Any, kind: str) -> None:
    with pytest.raises(dbapi.NotSupportedError, match=kind):
        _values.description(["c"], pa.schema([("c", arrow_type)]))


def test_type_objects_and_parameter_errors() -> None:
    assert dbapi.STRING == pa.string()  # noqa: SIM300  # our __eq__ is the one under test
    assert dbapi.STRING != dbapi.BINARY
    assert dbapi.STRING != "string"
    assert repr(dbapi.NUMBER) == "krishiv.dbapi.NUMBER"
    assert hash(dbapi.ROWID) == hash("ROWID")
    with pytest.raises(dbapi.ProgrammingError):
        _values.check_parameters("abc")
    with pytest.raises(dbapi.NotSupportedError):
        _values.check_parameters([[1]])
    with pytest.raises(dbapi.ProgrammingError, match="differ in length"):
        _values.parameter_batch([(1,), (1, 2)])
    with pytest.raises(dbapi.DataError, match="out of range"):
        _values.parameter_batch([(2**70,)])
    with pytest.raises(dbapi.ProgrammingError, match="cannot be bound"):
        _values.parameter_batch([(object(),)])


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (RuntimeError("[PARSE_SYNTAX_ERROR] no SQLSTATE: 42601"), dbapi.ProgrammingError),
        (_AdbcError("m", "X", "HY008"), dbapi.OperationalError),
        (_AdbcError("m", "KRISHIV_FLIGHT_SQL_RESULT_NOT_STORED", "57000"), dbapi.DatabaseError),
        (RuntimeError("the statement ran"), dbapi.DatabaseError),
        (OSError("reset"), dbapi.OperationalError),
        (RuntimeError("plain"), dbapi.DatabaseError),
    ],
)
def test_errors_map_to_pep_249(error: Exception, kind: type[Exception]) -> None:
    assert type(_errors.from_adbc(error)) is kind


@pytest.mark.parametrize(
    ("status", "kind"),
    [("UNAUTHORIZED", dbapi.ProgrammingError), ("TIMEOUT", dbapi.OperationalError)],
)
def test_errors_without_a_class_map_by_status(status: str, kind: type[Exception]) -> None:
    error = RuntimeError("m")
    error.status_code = types.SimpleNamespace(name=status)  # type: ignore[attr-defined]
    assert type(_errors.from_adbc(error)) is kind


def test_statements_that_may_have_run_are_not_retryable() -> None:
    error = _errors.OperationalError("m")
    assert type(_errors.part_way(error, "n", True)) is dbapi.DatabaseError
    assert type(_errors.part_way(error, "n", False)) is dbapi.OperationalError
    assert _errors.from_engine(ValueError("x")) is None
