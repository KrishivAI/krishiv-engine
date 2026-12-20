# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = [
#   "apache-superset==6.1.0",
#   "flightsql-dbapi==0.2.2",
#   # Superset 6.1.0's own pins (its requirements/base.txt): newer flask-caching breaks its cache
#   # set-up (`ignore_delete_many_errors`), and its engine specs import cachetools without
#   # declaring it.
#   "cachelib==0.13.0",
#   "cachetools==6.2.1",
#   "flask-caching==2.3.1",
# ]
# ///
# SPDX-License-Identifier: Apache-2.0
"""Apache Superset over Arrow Flight SQL against `krishiv server` (IE-8c).

Superset reaches a database through SQLAlchemy; `flightsql-dbapi` is a SQLAlchemy dialect and
DB-API driver over Flight SQL (URL scheme `datafusion://`, the name its package entry point registers;
the transport and the metadata calls are plain Flight SQL). This runs Superset's own code, in
process, on a throwaway SQLite metadata database, the way the web app does it:

1. the "Test connection" command (`TestConnectionDatabaseCommand`);
2. the dataset picker: `Database.get_all_schema_names`, `get_all_table_names_in_schema`,
   `get_columns` (SQLAlchemy's inspector over Flight SQL `GetDbSchemas` / `GetTables`);
3. SQL Lab: `apply_limit_to_sql` then `get_df` (the query Superset sends, with its row limit);
4. a chart: a dataset (`SqlaTable`) synced from the table, and a "count by group" query object
   compiled by Superset and run through the dialect.

    uv run --script tests/scripts/flight_sql_superset.py --addr 127.0.0.1:15002 --token T

The tables live in database `bi_superset` (created here; Spark SQL `CREATE DATABASE`). Prints
one line per check; exit 0 when every check holds, 1 with the failing check.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from datetime import date
from decimal import Decimal
from pathlib import Path

DB = "bi_superset"


def fail(msg: str) -> None:
    print(f"FAIL {msg}", file=sys.stderr)
    sys.exit(1)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--addr", required=True, help="host:port of the server")
    ap.add_argument("--token", required=True, help="a bearer token of the server")
    args = ap.parse_args()

    home = Path(tempfile.mkdtemp(prefix="krishiv-superset-"))
    config = home / "superset_config.py"
    config.write_text(
        "SECRET_KEY = 'krishiv-superset-harness-not-a-secret'\n"
        f"SQLALCHEMY_DATABASE_URI = 'sqlite:///{home / 'superset.db'}'\n"
        "FEATURE_FLAGS = {}\n"
    )
    os.environ["SUPERSET_CONFIG_PATH"] = str(config)
    os.environ["SUPERSET_HOME"] = str(home)

    # Imported after the environment names the config (Superset reads it at import).
    import superset  # ty: ignore[unresolved-import]  # the script's own uv env
    from flask_migrate import upgrade  # ty: ignore[unresolved-import]  # the script's own uv env
    from superset.app import create_app  # ty: ignore[unresolved-import]  # the script's own uv env

    app = create_app()
    with app.app_context():
        migrations = Path(str(superset.__file__)).parent / "migrations"
        upgrade(directory=str(migrations))
        run(args.addr, args.token)
    print("OK")


def run(addr: str, token: str) -> None:
    from superset import db  # ty: ignore[unresolved-import]  # the script's own uv env
    from superset.commands.database.test_connection import TestConnectionDatabaseCommand  # ty: ignore[unresolved-import]  # the script's own uv env
    from superset.connectors.sqla.models import SqlaTable  # ty: ignore[unresolved-import]  # the script's own uv env
    from superset.models.core import Database  # ty: ignore[unresolved-import]  # the script's own uv env
    from superset.sql.parse import Table  # ty: ignore[unresolved-import]  # the script's own uv env

    host, port = addr.rsplit(":", 1)
    # `insecure=True` is the dialect's plaintext switch; drop it (and give the CA to the system
    # trust store) against a TLS server.
    uri = f"datafusion://{host}:{port}?insecure=true&token={token}"

    TestConnectionDatabaseCommand({"sqlalchemy_uri": uri, "database_name": "krishiv"}).run()
    print("TEST_CONNECTION ok")

    database = Database(database_name="krishiv", sqlalchemy_uri=uri, expose_in_sqllab=True)
    db.session.add(database)
    db.session.commit()

    with database.get_sqla_engine() as engine, engine.connect() as conn:
        for sql in (
            f"CREATE DATABASE {DB}",
            f"CREATE TABLE {DB}.sales (region STRING, amount DECIMAL(10, 2), day DATE) USING parquet",
            f"INSERT INTO {DB}.sales VALUES ('east', 10.50, DATE'2026-01-01'),"
            " ('east', 4.25, DATE'2026-01-02'), ('west', 7.00, DATE'2026-01-01')",
        ):
            conn.exec_driver_sql(sql).fetchall()

    schemas = database.get_all_schema_names()
    if DB not in schemas:
        fail(f"schemas {sorted(schemas)} lack {DB}")
    print(f"SCHEMAS {DB} listed")

    tables = database.get_all_table_names_in_schema(catalog=None, schema=DB)
    names = sorted(t[0] for t in tables)
    if names != ["sales"]:
        fail(f"tables of {DB}: {names}")
    print(f"TABLES {','.join(names)}")

    columns = database.get_columns(Table("sales", DB))
    cols = [(c["column_name"], str(c["type"])) for c in columns]
    print(f"COLUMNS {cols}")
    if [c for c, _ in cols] != ["region", "amount", "day"]:
        fail(f"columns of {DB}.sales: {cols}")

    # SQL Lab: Superset adds its row limit to the statement, then runs it.
    sql = database.apply_limit_to_sql(f"SELECT * FROM {DB}.sales ORDER BY amount", 1000)
    df = database.get_df(sql, schema=DB)
    print(f"SQLLAB {sql!r} -> {len(df)} rows")
    # The rows in the statement's order, with their types: DECIMAL(10, 2) arrives as Decimal (never a float), and
    # DATE in the datetime64 column pandas makes for it, each value at midnight (no time of day).
    if str(df["day"].dtype) != "datetime64[us]":
        fail(f"SQL Lab day column is {df['day'].dtype}")
    records = df.to_dict("records")
    for r in records:
        if not isinstance(r["amount"], Decimal):
            fail(f"SQL Lab amount {r['amount']!r} is not a Decimal")
        if r["day"] != r["day"].normalize():
            fail(f"SQL Lab day {r['day']!r} has a time of day")
    rows = [(r["region"], r["amount"], r["day"].date()) for r in records]
    want = [
        ("east", Decimal("4.25"), date(2026, 1, 2)),
        ("west", Decimal("7.00"), date(2026, 1, 1)),
        ("east", Decimal("10.50"), date(2026, 1, 1)),
    ]
    if rows != want:
        fail(f"SQL Lab rows {rows}")

    # A chart: a dataset synced from the table, then a count-and-sum by region query object.
    dataset = SqlaTable(table_name="sales", schema=DB, database=database)
    db.session.add(dataset)
    db.session.commit()
    dataset.fetch_metadata()
    synced = sorted(c.column_name for c in dataset.columns)
    if synced != ["amount", "day", "region"]:
        fail(f"dataset columns {synced}")
    result = dataset.query(
        {
            "groupby": ["region"],
            "metrics": [
                "count",
                {
                    "expressionType": "SIMPLE",
                    "column": {"column_name": "amount"},
                    "aggregate": "SUM",
                    "label": "total",
                },
            ],
            "is_timeseries": False,
            "filter": [],
            "extras": {},
            "row_limit": 10000,
            "orderby": [("count", False)],
        }
    )
    print(f"CHART {result.query!r}")
    if result.status != "success":
        fail(f"chart query: {result.status} {result.error_message}")
    got = {r["region"]: (int(r["count"]), float(r["total"])) for r in result.df.to_dict("records")}
    if got != {"east": (2, 14.75), "west": (1, 7.0)}:
        fail(f"chart rows {got}")
    print(f"CHART_ROWS {got}")


if __name__ == "__main__":
    main()
