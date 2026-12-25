# SPDX-License-Identifier: Apache-2.0
"""The dialect against a real ``krishiv server``, which limits what one statement may carry.

Set ``KRISHIV_BIN`` to a ``krishiv`` binary built with ``flight-sql``; without it, or without the
ADBC driver, the module is skipped.
"""

from __future__ import annotations

import os
import subprocess
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa

pytest.importorskip("adbc_driver_flightsql")

_BIN = os.environ.get("KRISHIV_BIN")
pytestmark = pytest.mark.skipif(not _BIN or os.name == "nt", reason="needs KRISHIV_BIN (a krishiv binary)")

_TOKEN = "sqlalchemy-admin-token-0123456789abcd"


@pytest.fixture(scope="module")
def url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[sa.URL]:
    directory: Path = tmp_path_factory.mktemp("sqlalchemy-server")
    secret = directory / "admin.token"
    secret.write_text(_TOKEN)
    secret.chmod(0o600)
    assert _BIN is not None
    args = [_BIN, "server", "--allow-root", "--port", "0", "--connect-port", "0"]
    for conf in (
        f"krishiv.spill.dir={directory / 'spill'}",
        f"spark.sql.warehouse.dir={directory / 'warehouse'}",
        f"krishiv.io.local.allowedRoots={directory.resolve()}",
        f"krishiv.auth.tokens.alchemy.secret=file:{secret}",
        "krishiv.auth.tokens.alchemy.principal=alchemy",
        "krishiv.auth.tokens.alchemy.role=admin",
    ):
        args += ["--conf", conf]
    child = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        assert child.stdout is not None
        address = ""
        # A server that never prints its ready line would block the read: kill it, so the loop ends.
        watchdog = threading.Timer(120, child.kill)
        watchdog.start()
        for line in child.stdout:
            if line.startswith("krishiv server: Spark Connect on sc://"):
                address = line.strip().removeprefix("krishiv server: Spark Connect on sc://")
            if line.strip() == "krishiv server: Arrow Flight SQL on the same port":
                break
        watchdog.cancel()
        assert address, "the server did not start with Flight SQL"
        port = int(address.split(";")[0].rstrip("/").rsplit(":", 1)[1])
        yield sa.URL.create("krishiv", username="token", password=_TOKEN, host="localhost", port=port)
    finally:
        child.terminate()
        child.wait(timeout=60)


@pytest.fixture
def engine(url: sa.URL) -> Iterator[sa.Engine]:
    engine = sa.create_engine(url, pool_size=1, max_overflow=0)
    yield engine
    engine.dispose()


def test_a_pooled_connection_comes_back_to_its_schema(engine: sa.Engine) -> None:
    with engine.connect() as c:
        c.exec_driver_sql("CREATE SCHEMA pooled")
        c.exec_driver_sql("USE pooled")
    with engine.connect() as c:
        assert c.exec_driver_sql("SELECT current_schema()").scalar() == "default"


def test_long_strings_stay_under_the_servers_statement_limit(engine: sa.Engine) -> None:
    table = sa.Table("long_strings", sa.MetaData(), sa.Column("s", sa.String))
    with engine.connect() as c:
        table.create(c)
        # 6 MB in all; one statement may carry 1 MiB.
        c.execute(table.insert(), [{"s": "é" * 10_000} for _ in range(300)])
        assert c.execute(sa.select(sa.func.count(), sa.func.sum(sa.func.length(table.c.s)))).one() == (300, 3_000_000)


def test_reflection_and_parameters(engine: sa.Engine) -> None:
    with engine.connect() as c:
        c.exec_driver_sql("CREATE TABLE reflected (i INT, s STRING) USING parquet COMMENT 'remote'")
        inspector = sa.inspect(c)
        assert [column["name"] for column in inspector.get_columns("reflected")] == ["i", "s"]
        assert inspector.get_table_comment("reflected") == {"text": "remote"}
        assert not inspector.has_table("no_such_table")
        table = sa.Table("reflected", sa.MetaData(), autoload_with=c)
        c.execute(table.insert(), [{"i": 1, "s": "a"}, {"i": 2, "s": None}])
        assert c.execute(sa.select(table).order_by(table.c.i).limit(1).offset(1)).all() == [(2, None)]
