# SPDX-License-Identifier: Apache-2.0
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pytest
from dbt.cli.main import dbtRunner
from dbt_common.exceptions import DbtRuntimeError
from pyspark.sql import DataFrame
from pyspark.sql.connect.client import DefaultChannelBuilder

from dbt.adapters.krishiv import python_models
from dbt.adapters.krishiv.connections import KrishivCredentials
from dbt.adapters.krishiv.impl import KrishivAdapter
from dbt.adapters.krishiv.python_models import ConnectJobHelper, connect_url, write_table


class FakeFrame(DataFrame):
    """Records the writer calls made on it, in one line."""

    def __new__(cls, *_args):
        return object.__new__(cls)

    def __init__(self, calls):
        self.calls = calls

    def _writer(self, start):
        calls = self.calls

        class Writer:
            def __getattr__(self, name):
                def call(*args):
                    calls.append(f"{name}({', '.join(map(str, args))})")
                    return self

                return call

        calls.append(start)
        return Writer()

    def writeTo(self, table):
        return self._writer(f"writeTo({table})")

    @property
    def write(self):
        return self._writer("write")


class FakeSession:
    def __init__(self):
        self.calls = []
        self.interrupted = threading.Event()
        self.interrupts = 0
        self.stopped = False
        self.tags = []

    def addTag(self, tag):
        self.tags.append(tag)

    def table(self, name):
        self.calls.append(f"table({name})")
        return FakeFrame(self.calls)

    def createDataFrame(self, df):
        self.calls.append(f"createDataFrame({len(df)} rows)")
        return FakeFrame(self.calls)

    def statement(self):
        """One that runs until it is interrupted."""
        assert self.interrupted.wait(10), "nobody interrupted the statement"
        self.interrupted.clear()
        raise RuntimeError("OPERATION_CANCELED")

    def interruptAll(self):
        self.interrupts += 1
        self.interrupted.set()

    def stop(self):
        self.stopped = True


def submit(code, config=None, query_timeout=None):
    spark = FakeSession()
    credentials = KrishivCredentials(schema="shop", query_timeout=query_timeout)
    helper = ConnectJobHelper({"alias": "m", "config": config or {}}, credentials, lambda _: spark)
    try:
        helper.submit(code)
    finally:
        assert spark.stopped
        assert not python_models._running
    return spark


@pytest.mark.parametrize(("tls", "host"), [(False, "localhost"), (False, "[::1]"), (True, "h")])
def test_the_token_is_a_header_and_tls_follows_the_profile(tls, host):
    token = "a;b=c/d e+%"
    channel = DefaultChannelBuilder(connect_url(KrishivCredentials(host=host, schema="s", token=token, tls=tls)))
    assert dict(channel.metadata()) == {"authorization": f"Bearer {token}"}
    assert channel.secure is tls
    assert channel.endpoint == f"{host}:15002"


def test_without_a_token_no_header_is_sent():
    assert dict(DefaultChannelBuilder(connect_url(KrishivCredentials(schema="s"))).metadata()) == {}


def test_a_session_is_new_and_has_ansi_mode_off(monkeypatch):
    calls = []

    class Session:
        class builder:
            @staticmethod
            def remote(url):
                calls.append(url)
                return Session.builder

            @staticmethod
            def create():
                return Session

        class conf:
            @staticmethod
            def set(key, value):
                calls.append((key, value))

    monkeypatch.setattr("pyspark.sql.connect.session.SparkSession", Session)
    assert python_models.open_session(KrishivCredentials(schema="s")) is Session
    assert calls == ["sc://localhost:15002/;use_ssl=false", ("spark.sql.ansi.enabled", "false")]


def test_a_models_session_has_the_catalog(monkeypatch):
    calls = []

    class Session:
        class builder:
            @staticmethod
            def remote(_url):
                return Session.builder

            @staticmethod
            def create():
                return Session

        class conf:
            @staticmethod
            def set(_key, _value):
                pass

        class catalog:
            @staticmethod
            def setCurrentCatalog(name):
                calls.append(name)

    monkeypatch.setattr("pyspark.sql.connect.session.SparkSession", Session)
    python_models.open_session(KrishivCredentials(schema="s", catalog="main"))
    assert calls == ["main"]


def test_a_session_that_cannot_be_set_up_is_stopped(monkeypatch):
    spark = FakeSession()

    class conf:
        @staticmethod
        def set(_key, _value):
            raise RuntimeError("UNAUTHENTICATED")

    class builder:
        @staticmethod
        def remote(_url):
            return builder

        @staticmethod
        def create():
            return spark

    monkeypatch.setattr(spark, "conf", conf, raising=False)
    monkeypatch.setattr("pyspark.sql.connect.session.SparkSession", type("Session", (), {"builder": builder}))
    with pytest.raises(RuntimeError, match="UNAUTHENTICATED"):
        python_models.open_session(KrishivCredentials(schema="s"))
    assert spark.stopped


@pytest.mark.parametrize("seconds", [0, "60"])
def test_a_models_timeout_is_a_number_above_zero(seconds):
    with pytest.raises(DbtRuntimeError, match="a model's `timeout` is a number of seconds above 0"):
        submit("", {"timeout": seconds})


@pytest.mark.parametrize(
    ("file_format", "partition_by", "calls"),
    [
        ("delta", None, ["writeTo(s.t)", "using(delta)", "createOrReplace()"]),
        ("delta", ["a", "b"], ["writeTo(s.t)", "using(delta)", "partitionedBy(a, b)", "createOrReplace()"]),
        ("parquet", "a", ["write", "mode(overwrite)", "format(parquet)", "partitionBy(a)", "saveAsTable(s.t)"]),
        ("parquet", [], ["write", "mode(overwrite)", "format(parquet)", "saveAsTable(s.t)"]),
    ],
)
def test_a_table_is_replaced_in_its_format(file_format, partition_by, calls):
    spark = FakeSession()
    write_table(spark, FakeFrame(spark.calls), "s.t", file_format, partition_by)
    assert spark.calls == calls


def test_pandas_frames_are_converted_and_other_values_refused():
    spark = FakeSession()
    write_table(spark, pd.DataFrame({"a": [1, 2]}), "s.t", "delta", None)
    assert spark.calls[0] == "createDataFrame(2 rows)"

    class OnSpark:
        def to_spark(self):
            return FakeFrame(spark.calls)

    write_table(spark, OnSpark(), "s.t", "delta", None)
    assert spark.calls[-1] == "createOrReplace()"
    with pytest.raises(TypeError, match="not NoneType"):
        write_table(spark, None, "s.t", "delta", None)


def test_an_error_names_the_model_and_the_line():
    with pytest.raises(DbtRuntimeError, match="Python model m failed at line 3 of its compiled code: KeyError: 'x'"):
        submit("def f():\n    pass\n{}['x']\n")
    with pytest.raises(DbtRuntimeError, match="Python model m failed: SyntaxError"):
        submit("def")


def test_a_model_that_exits_fails_and_does_not_end_dbts_thread():
    with pytest.raises(DbtRuntimeError, match=r"Python model m failed at line 2 .*SystemExit: 3"):
        submit("import sys\nsys.exit(3)")


def test_pyspark_loads_in_a_process_without_a_main_file():
    """As in a pytest-xdist worker or a `python -c`: PySpark would take it for its doctests and exit."""
    code = (
        "import sys\n"
        "from dbt.adapters.krishiv.python_models import _main_with_a_file\n"
        "with _main_with_a_file():\n"
        "    from pyspark.sql.connect.session import SparkSession\n"
        "print(SparkSession.__name__, hasattr(sys.modules['__main__'], '__file__'))\n"
    )
    ran = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert (ran.returncode, ran.stdout) == (0, "SparkSession False\n"), ran.stderr


def test_a_model_over_its_timeout_is_interrupted_until_it_ends(monkeypatch):
    monkeypatch.setattr(python_models, "INTERRUPT_EVERY_SECONDS", 0.02)
    # The model swallows the first interrupt and goes on.
    code = "try:\n    spark.statement()\nexcept RuntimeError:\n    pass\nspark.statement()\n"
    with pytest.raises(DbtRuntimeError, match=r"exceeded timeout of 0\.05 seconds"):
        submit(code, config={"timeout": 0.05}, query_timeout=600)
    with pytest.raises(DbtRuntimeError, match="above 0"):
        submit("", config={"timeout": 0})


def test_a_cancel_of_dbt_interrupts_the_model():
    spark = FakeSession()
    helper = ConnectJobHelper({"alias": "m", "config": {}}, KrishivCredentials(schema="s"), lambda _: spark)
    failed = []

    def run():
        try:
            helper.submit("spark.statement()")
        except DbtRuntimeError as e:
            failed.append(str(e))

    class Connections:
        def cancel_open(self):
            return ["other"]

    thread = threading.Thread(target=run)
    thread.start()
    while not python_models._running:
        time.sleep(0.01)
    adapter = KrishivAdapter.__new__(KrishivAdapter)
    adapter.connections = Connections()
    assert adapter.cancel_open_connections() == ["other"]
    thread.join(10)
    assert len(failed) == 1
    assert "OPERATION_CANCELED" in failed[0]
    assert spark.stopped


def fake_server(monkeypatch, spark):
    """A fake server behind both connections of dbt; returns the statements that arrive over Flight SQL."""
    statements = []

    class Flight:
        adbc_statement = SimpleNamespace(set_options=lambda **_: None)

        def cursor(self):
            return self

        def execute(self, sql):
            statements.append(sql)

        def fetch_arrow_table(self):
            return pa.table({})

        def close(self):
            pass

    monkeypatch.setattr("dbt.adapters.krishiv.connections.flight.connect", lambda *_a, **_k: Flight())
    monkeypatch.setattr(ConnectJobHelper.__init__, "__defaults__", (lambda _: spark,))
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return statements


def dbt(command, project):
    (project / "dbt_project.yml").write_text("name: shop\nprofile: shop\n")
    (project / "profiles.yml").write_text(
        "shop: {target: dev, outputs: {dev: {type: krishiv, schema: shop, threads: 1}}}\n"
    )
    result = dbtRunner().invoke([command, "--project-dir", str(project), "--profiles-dir", str(project)])
    assert result.success, result.exception or str(result.result)


def test_dbt_loads_a_seed_in_statements_under_the_servers_limit(tmp_path, monkeypatch):
    statements = fake_server(monkeypatch, FakeSession())
    (tmp_path / "seeds").mkdir()
    note = "x" * 200
    rows = "".join(f"{i},{note}\n" for i in range(5_000))
    (tmp_path / "seeds" / "people.csv").write_text(f"id,note\n{rows},\n")
    dbt("seed", tmp_path)
    inserts = [s for s in statements if "insert into shop.people" in s]
    assert sum(s.count(f"cast('{note}' as string)") for s in inserts) == 5_000
    assert max(map(len, inserts)) < 2**20  # krishiv.flightSql.maxStatementBytes
    assert "(cast(0 as bigint),cast('xxx" in inserts[0]
    assert inserts[-1].rstrip().endswith("(cast(NULL as bigint),cast(NULL as string))")


def test_dbt_runs_a_python_model(tmp_path, monkeypatch):
    spark = FakeSession()
    statements = fake_server(monkeypatch, spark)
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "orders.sql").write_text("{{ config(materialized='table') }} select 1 as id")
    (tmp_path / "models" / "big.py").write_text(
        "def model(dbt, spark):\n"
        "    dbt.config(materialized='table', partition_by='day')\n"
        "    return dbt.ref('orders')\n"
    )
    dbt("run", tmp_path)
    assert any("create table shop.orders" in s for s in statements), statements
    assert spark.calls == [
        "table(shop.orders)",
        "writeTo(shop.big)",
        "using(delta)",
        "partitionedBy(day)",
        "createOrReplace()",
    ]
    assert spark.stopped
