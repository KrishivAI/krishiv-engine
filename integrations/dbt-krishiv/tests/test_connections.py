# SPDX-License-Identifier: Apache-2.0
import datetime as dt
import threading
from types import SimpleNamespace

import pyarrow as pa
import pytest
from dbt.adapters.contracts.connection import Connection, ConnectionState, Identifier
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.krishiv import Plugin
from dbt.adapters.krishiv import tags as tags_module
from dbt.adapters.krishiv.__version__ import version
from dbt.adapters.krishiv.connections import (
    TAGS_HEADER,
    Cursor,
    Handle,
    KrishivConnectionManager,
    KrishivCredentials,
    spark_type,
)
from dbt.adapters.krishiv.tags import query_tags


class FakeCursor:
    """An ADBC cursor; with ``hangs`` a statement runs until it is cancelled."""

    def __init__(self, table=None, hangs=False):
        self.table = table if table is not None else pa.table({})
        self.hangs = hangs
        self.sql = []
        self.cancelled = threading.Event()
        self.options = []
        # The ADBC statement under the cursor, where the adapter sets the query tags header.
        self.adbc_statement = SimpleNamespace(set_options=lambda **kwargs: self.options.append(kwargs))

    def cursor(self):
        return self

    def execute(self, sql):
        self.sql.append(sql)
        if self.hangs:
            assert self.cancelled.wait(10), "nobody cancelled the statement"
            raise RuntimeError("CANCELLED")

    def fetch_arrow_table(self):
        return self.table

    def adbc_cancel(self):
        self.cancelled.set()

    def close(self):
        self.closed = True


def test_a_statement_gets_its_bindings_and_loses_its_semicolon():
    fake = FakeCursor()
    Cursor(fake).execute(" insert into t values (%s, %s); ", [1, "it's"])
    assert fake.sql == [r"insert into t values (1, 'it\'s')"]


def test_a_percent_sign_stays_without_bindings():
    fake = FakeCursor()
    Cursor(fake).execute("select 10 % 3, '%s'")
    assert fake.sql == ["select 10 % 3, '%s'"]


def test_rows_are_read_once_in_order():
    cursor = Cursor(FakeCursor(pa.table({"a": [1, 2, 3, 4], "b": ["w", "x", "y", "z"]})))
    cursor.execute("select")
    assert [d[:2] for d in cursor.description] == [("a", "bigint"), ("b", "string")]
    assert cursor.fetchone() == (1, "w")
    assert cursor.fetchmany(1) == [(2, "x")]
    assert cursor.fetchall() == [(3, "y"), (4, "z")]
    assert cursor.fetchone() is None


def test_a_timestamp_is_local_wall_time():
    at = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.UTC)
    cursor = Cursor(FakeCursor(pa.table({"t": pa.array([at], pa.timestamp("us", "UTC"))})))
    cursor.execute("select")
    assert cursor.fetchone() == (at.astimezone().replace(tzinfo=None),)


def test_a_statement_over_its_timeout_is_cancelled_on_the_server():
    fake = FakeCursor(hangs=True)
    with pytest.raises(DbtDatabaseError, match="exceeded timeout of 1 seconds"):
        Cursor(fake, query_timeout=1).execute("select")
    assert fake.cancelled.is_set()


def test_a_cancel_of_the_handle_stops_its_statement():
    fake = FakeCursor(hangs=True)
    handle = Handle(fake)
    cursor = handle.cursor()
    threading.Timer(0.05, handle.cancel).start()
    with pytest.raises(DbtDatabaseError, match="CANCELLED"):
        cursor.execute("select")


def test_credentials_take_one_namespace_and_never_show_the_token():
    credentials = KrishivCredentials(schema="shop", database="shop", token="s3cret")
    assert credentials.database is None
    assert "s3cret" not in str(dict(credentials.connection_info()))
    with pytest.raises(DbtRuntimeError, match="`schema` is missing"):
        KrishivCredentials()
    with pytest.raises(DbtRuntimeError, match="database"):
        KrishivCredentials(schema="shop", database="other")
    with pytest.raises(DbtRuntimeError, match="query_timeout"):
        KrishivCredentials(schema="shop", query_timeout=0)


@pytest.mark.parametrize("seconds", [0, -1, "60", True])
def test_a_timeout_is_a_number_above_zero(seconds):
    with pytest.raises(DbtRuntimeError, match="`query_timeout` is a number of seconds above 0"):
        KrishivCredentials(schema="shop", query_timeout=seconds)


@pytest.mark.parametrize("host", ["krishiv.example.com", "10.0.0.7", "0.0.0.0", "::", "localhost.example.com"])
def test_a_token_is_not_sent_to_another_machine_in_the_clear(host):
    with pytest.raises(DbtRuntimeError, match="`tls: true`") as refused:
        KrishivCredentials(host=host, schema="shop", token="s3cret")
    assert "s3cret" not in str(refused.value)
    assert KrishivCredentials(host=host, schema="shop", token="s3cret", tls=True).tls
    assert not KrishivCredentials(host=host, schema="shop").tls


@pytest.mark.parametrize(
    ("host", "endpoint"),
    [
        ("localhost", "localhost:15002"),
        ("LOCALHOST", "LOCALHOST:15002"),
        ("127.0.0.2", "127.0.0.2:15002"),
        ("::1", "[::1]:15002"),
        ("[::1]", "[::1]:15002"),
    ],
)
def test_a_token_goes_to_this_machine_without_tls(host, endpoint):
    assert KrishivCredentials(host=host, schema="shop", token="s3cret").endpoint == endpoint


@pytest.mark.parametrize(("tls", "host", "scheme"), [(False, "localhost", "grpc"), (True, "h", "grpc+tls")])
def test_open_sends_the_token_as_a_header(monkeypatch, tls, host, scheme):
    seen = {}

    def connect(uri, db_kwargs, autocommit):
        seen.update(db_kwargs, uri=uri, autocommit=autocommit)
        return FakeCursor()

    monkeypatch.setattr("dbt.adapters.krishiv.connections.flight.connect", connect)
    credentials = KrishivCredentials(host=host, schema="shop", token="s3cret", tls=tls)
    connection = Connection(type=Identifier("krishiv"), name="x", credentials=credentials, state=ConnectionState.INIT)
    assert KrishivConnectionManager.open(connection).state == ConnectionState.OPEN
    assert seen["uri"] == f"{scheme}://{host}:15002"
    assert seen["adbc.flight.sql.authorization_header"] == "Bearer s3cret"


def opened(monkeypatch, fake):
    monkeypatch.setattr("dbt.adapters.krishiv.connections.flight.connect", lambda *_a, **_k: fake)
    credentials = KrishivCredentials(schema="shop")
    return Connection(type=Identifier("krishiv"), name="x", credentials=credentials, state=ConnectionState.INIT)


def test_open_turns_ansi_mode_off_as_dbt_spark_does(monkeypatch):
    fake = FakeCursor()
    KrishivConnectionManager.open(opened(monkeypatch, fake))
    assert fake.sql == ["SET spark.sql.ansi.enabled=false"]


def test_open_fails_if_the_session_cannot_be_set_up(monkeypatch):
    class Refuses(FakeCursor):
        def execute(self, sql):
            raise RuntimeError("UNAUTHENTICATED")

    fake = Refuses()
    connection = opened(monkeypatch, fake)
    with pytest.raises(DbtDatabaseError, match="localhost:15002: UNAUTHENTICATED"):
        KrishivConnectionManager.open(connection)
    assert connection.state == ConnectionState.FAIL
    assert fake.closed


def test_the_plugin_loads_with_a_version_dbt_reads():
    from dbt_common.semver import VersionSpecifier

    assert Plugin.adapter.type() == "krishiv"
    assert Plugin.dependencies == ["spark"]
    assert VersionSpecifier.from_version_string(version).prerelease == "a1"


@pytest.mark.parametrize(
    ("arrow", "spark"),
    [
        (pa.int8(), "tinyint"),
        (pa.int32(), "int"),
        (pa.float32(), "float"),
        (pa.bool_(), "boolean"),
        (pa.large_string(), "string"),
        (pa.binary(), "binary"),
        (pa.date32(), "date"),
        (pa.timestamp("us", tz="UTC"), "timestamp"),
        (pa.timestamp("us"), "timestamp_ntz"),
        (pa.decimal128(4, 2), "decimal"),
        (pa.null(), "void"),
        (pa.list_(pa.decimal128(4, 2)), "array<decimal>"),
        (pa.map_(pa.string(), pa.int64()), "map<string,bigint>"),
        (pa.struct([("a", pa.int16()), ("b", pa.list_(pa.string()))]), "struct<a:smallint,b:array<string>>"),
        (pa.list_(pa.float32(), 3), "array<float>"),
        (pa.duration("us"), "interval day to second"),
        (pa.time64("us"), "time64[us]"),
    ],
)
def test_a_contract_compares_the_names_spark_gives_its_types(arrow, spark):
    assert spark_type(arrow) == spark


class SessionCursor(FakeCursor):
    """A server session: ``USE`` moves to a catalog the server has, and ``reset`` is a new session."""

    def __init__(self, catalogs=("spark_catalog", "main")):
        super().__init__()
        self.catalogs = catalogs
        self.current = "spark_catalog"

    def execute(self, sql):
        super().execute(sql)
        if sql.startswith("USE "):
            name = sql.removeprefix("USE ").strip("`").replace("``", "`")
            if name in self.catalogs:
                self.current = name
        self.table = pa.table({"c": [self.current]}) if "current_catalog" in sql else pa.table({})

    def reset(self):
        self.current = "spark_catalog"
        self.sql.clear()


SET_UP = ["SET spark.sql.ansi.enabled=false", "USE `main`", "SELECT current_catalog()"]


def test_the_catalog_is_quoted_and_checked_when_the_session_is_set_up():
    fake = SessionCursor(catalogs=("spark_catalog", "my-`lake"))
    Cursor(fake, catalog="my-`lake").set_up_session()
    assert fake.sql == ["SET spark.sql.ansi.enabled=false", "USE `my-``lake`", "SELECT current_catalog()"]


def test_a_catalog_name_in_another_letter_case_is_the_same_catalog():
    class Canonical(SessionCursor):
        def execute(self, sql):
            super().execute(sql.replace("`Main`", "`main`"))

    fake = Canonical()
    cursor = Cursor(fake, catalog="Main")
    cursor.set_up_session()
    fake.sql.clear()
    cursor.execute("select 1")
    assert fake.sql == ["SELECT current_catalog()", "select 1"]


def test_a_catalog_the_server_has_not_is_refused():
    with pytest.raises(DbtRuntimeError, match="there is no catalog 'nope'"):
        Cursor(SessionCursor(), catalog="nope").set_up_session()


def test_a_new_session_is_set_up_before_the_statement():
    fake = SessionCursor()
    cursor = Cursor(fake, catalog="main")
    cursor.set_up_session()
    fake.sql.clear()
    cursor.execute("select 1")
    assert fake.sql == ["SELECT current_catalog()", "select 1"]
    fake.reset()
    cursor.execute("select 2")
    assert fake.sql == ["SELECT current_catalog()", *SET_UP, "select 2"]


def test_without_a_catalog_a_statement_is_sent_alone():
    fake = SessionCursor()
    Cursor(fake).execute("select 1")
    assert fake.sql == ["select 1"]


def test_an_empty_catalog_is_refused():
    with pytest.raises(DbtRuntimeError, match="`catalog` is empty"):
        KrishivCredentials(schema="shop", catalog="")


def test_open_makes_the_catalog_current(monkeypatch):
    fake = SessionCursor()
    connection = opened(monkeypatch, fake)
    connection.credentials = KrishivCredentials(schema="shop", catalog="main")
    KrishivConnectionManager.open(connection)
    assert fake.sql == SET_UP


def test_each_statement_carries_the_tags_of_the_node_that_runs_it(monkeypatch):
    monkeypatch.setattr(tags_module, "get_invocation_id", lambda: "run-1")
    fake = FakeCursor()
    connection = opened(monkeypatch, fake)
    KrishivConnectionManager.open(connection)
    for name in ("model.p.a", "model.p.b"):
        connection.name = name
        connection.handle.cursor().execute("SELECT 1")
    values = [options[TAGS_HEADER] for options in fake.options]
    # Each value follows a clearing one, or the driver would keep the tags of earlier statements.
    assert values[::2] == [""] * (len(values) // 2)
    sent = [value.split(",") for value in values[1::2][-2:]]
    assert sent == [["dbt-run:run-1", "dbt-model:model.p.a"], ["dbt-run:run-1", "dbt-model:model.p.b"]]


def test_a_tag_holds_no_comma_and_only_printable_ascii():
    _, task = query_tags("master", "nightly, é\n" + "x" * 2000)
    assert task == ("dbt-task:nightly_ __" + "x" * 2000)[:1024]


@pytest.mark.parametrize("name", ["nightly  ", "x" * 1010 + "     cut"])
def test_a_tag_ends_in_no_space(name):
    # The second one is cut inside its spaces.
    _, task = query_tags("master", name)
    assert task == "dbt-task:" + name[:1015].rstrip(" ")
