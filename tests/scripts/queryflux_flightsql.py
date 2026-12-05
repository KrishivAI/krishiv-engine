# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = [
#   "adbc-driver-flightsql==1.13.0",
#   "adbc-driver-manager==1.13.0",
#   "pyarrow>=17",
# ]
# ///
# SPDX-License-Identifier: Apache-2.0
"""`krishiv server` as a QueryFlux `flightsql` back end: the calls its generic ADBC adapter makes.

QueryFlux (a query router) reaches a back end it has no native adapter for through ADBC with the
Apache Arrow Go Flight SQL driver. It makes five calls on a statement (`new_statement`,
`set_sql_query`, an optional `bind` of a one-row batch with columns `p1`, `p2`, ..., then `execute`
for a read or `execute_update` for DDL and DML), probes health with `SELECT 1`, authenticates with
`username` and `password` only, and browses the catalog with SQL over `information_schema`. This
script makes the same calls with the same driver and checks the answers. It does not run QueryFlux.

    uv run --script tests/scripts/queryflux_flightsql.py --addr 127.0.0.1:15002 \
        --user queryflux --token T

The server needs the token for that principal with the `admin` role. Exit 0 when every case
passes, 1 with the failures when not.
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid

import adbc_driver_flightsql.dbapi as flight_sql  # ty: ignore[unresolved-import]  # the script's own uv env
import adbc_driver_manager  # ty: ignore[unresolved-import]  # the script's own uv env
import pyarrow as pa  # ty: ignore[unresolved-import]  # the script's own uv env

COOKIES = {"adbc.flight.sql.rpc.with_cookie_middleware": "true"}


class Failed(AssertionError):
    """A case's answer is not the expected one."""


def expect(what: str, got: object, wanted: object) -> None:
    if got != wanted:
        raise Failed(f"{what}: got {got!r}, expected {wanted!r}")


class Backend:
    """One server, reached as QueryFlux reaches it."""

    def __init__(self, addr: str, user: str, token: str) -> None:
        self.uri = f"grpc://{addr}"
        self.user = user
        self.token = token

    def connect(self, password: str | None = None, extra: dict[str, str] | None = None):
        kwargs = {"username": self.user, "password": self.token if password is None else password, **(extra or {})}
        return flight_sql.connect(self.uri, db_kwargs=kwargs, autocommit=True)

    def query(self, conn, sql: str, params: pa.RecordBatch | None = None) -> pa.Table:
        """A read: a new statement, `set_sql_query`, an optional `bind`, `execute`."""
        with conn.cursor() as cur:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            return cur.fetch_arrow_table()

    def update(self, conn, sql: str) -> int:
        """DDL or DML: a new statement, `set_sql_query`, `execute_update`."""
        with conn.cursor() as cur:
            statement = cur.adbc_statement
            statement.set_sql_query(sql)
            return statement.execute_update()

    def refused(self, sql: str, password: str | None = None) -> adbc_driver_manager.Error:
        try:
            with self.connect(password) as conn:
                self.query(conn, sql)
        except adbc_driver_manager.Error as error:
            return error
        raise Failed(f"{sql!r} was accepted")


def health_probe(server: Backend) -> None:
    with server.connect() as conn:
        for sql in ("SELECT 1", "SELECT 1;"):
            table = server.query(conn, sql)
            expect(f"{sql} rows", [list(row.values()) for row in table.to_pylist()], [[1]])


def wrong_password(server: Backend) -> None:
    error = server.refused("SELECT 1", password="not-the-token")
    expect("status", error.status_code, adbc_driver_manager.AdbcStatusCode.UNAUTHENTICATED)


def statements(server: Backend) -> None:
    """Create, insert, a filtered aggregate with a bound parameter, drop: each on a new statement."""
    name = f"queryflux_{uuid.uuid4().hex[:12]}"
    with server.connect() as conn:
        server.update(conn, f"CREATE TABLE {name} (id INT, kind STRING) USING parquet")
        try:
            server.update(conn, f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b'), (3, 'b')")
            table = server.query(conn, f"SELECT kind, count(*) AS n FROM {name} GROUP BY kind ORDER BY kind")
            expect("aggregate", table.to_pylist(), [{"kind": "a", "n": 1}, {"kind": "b", "n": 2}])
            bound = server.query(
                conn,
                f"SELECT count(*) AS n FROM {name} WHERE id >= ? AND kind = ?",
                pa.record_batch({"p1": [2], "p2": ["b"]}),
            )
            expect("bound p1, p2", bound.to_pylist(), [{"n": 2}])
        finally:
            server.update(conn, f"DROP TABLE {name}")
        left = server.query(conn, f"SHOW TABLES LIKE '{name}'")
        expect("tables after DROP", left.num_rows, 0)


def browse(server: Backend) -> None:
    """The catalog tree: the SQL the ADBC adapter sends over `information_schema`."""
    name = f"queryflux_{uuid.uuid4().hex[:12]}"
    with server.connect() as conn:
        server.update(conn, f"CREATE TABLE {name} (id INT) USING parquet")
        try:
            catalogs = server.query(
                conn,
                "SELECT catalog_name FROM information_schema.schemata GROUP BY catalog_name ORDER BY catalog_name",
            )
            if "spark_catalog" not in catalogs.column("catalog_name").to_pylist():
                raise Failed(f"catalogs: {catalogs.to_pylist()}")
            schemas = server.query(conn, "SELECT schema_name FROM information_schema.schemata")
            if "default" not in schemas.column("schema_name").to_pylist():
                raise Failed(f"schemas: {schemas.to_pylist()}")
            tables = server.query(conn, f"SELECT table_name FROM information_schema.tables WHERE table_name = '{name}'")
            expect("tables", tables.to_pylist(), [{"table_name": name}])
        finally:
            server.update(conn, f"DROP TABLE {name}")


def quoted_identifier(server: Backend) -> None:
    """As in Spark a double-quoted token is a string: QueryFlux must translate to the `spark` dialect."""
    error = server.refused('SELECT 1 AS "x"')
    if "PARSE_SYNTAX_ERROR" not in str(error):
        raise Failed(f"expected PARSE_SYNTAX_ERROR: {error}")
    with server.connect() as conn:
        expect("backticks", server.query(conn, "SELECT 1 AS `x`").to_pylist(), [{"x": 1}])


def failed_statement(server: Backend) -> None:
    """The error class and SQLSTATE reach a router: in the message and in the trailers."""
    error = server.refused("SELECT * FROM queryflux_no_such_table")
    expect("status", error.status_code, adbc_driver_manager.AdbcStatusCode.NOT_FOUND)
    if "[TABLE_OR_VIEW_NOT_FOUND]" not in str(error):
        raise Failed(f"no error class in the message: {error}")
    details = {key: value for key, value in (error.details or [])}
    expect("x-krishiv-error-class", details.get(b"x-krishiv-error-class"), b"TABLE_OR_VIEW_NOT_FOUND")
    expect("x-krishiv-sqlstate", details.get(b"x-krishiv-sqlstate"), b"42P01")


def sessions(server: Backend) -> None:
    """Session state carries between statements only when the cluster's `dbKwargs` keeps cookies."""
    view = f"queryflux_{uuid.uuid4().hex[:12]}"
    with server.connect(extra=COOKIES) as conn:
        server.query(conn, f"CREATE TEMPORARY VIEW {view} AS SELECT 7 AS x")
        expect("with cookies", server.query(conn, f"SELECT x FROM {view}").to_pylist(), [{"x": 7}])
    with server.connect() as conn:
        server.query(conn, f"CREATE TEMPORARY VIEW {view} AS SELECT 7 AS x")
        try:
            server.query(conn, f"SELECT x FROM {view}")
        except adbc_driver_manager.Error as error:
            expect("without cookies", error.status_code, adbc_driver_manager.AdbcStatusCode.NOT_FOUND)
        else:
            raise Failed("a temporary view carried to the next statement without cookies")


CASES = (health_probe, wrong_password, statements, browse, quoted_identifier, failed_statement, sessions)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--addr", required=True, help="host:port of krishiv server's Connect listener")
    parser.add_argument("--user", required=True, help="the principal of the token")
    parser.add_argument("--token", required=True, help="the token of an admin principal")
    args = parser.parse_args()
    server = Backend(args.addr, args.user, args.token)
    failures = 0
    for case in CASES:
        try:
            case(server)
        except (Failed, adbc_driver_manager.Error) as error:
            failures += 1
            print(f"{case.__name__}: FAILED {str(error).replace(args.token, '<token>')}")
        else:
            print(f"{case.__name__}: ok")
    print(f"{len(CASES) - failures}/{len(CASES)} cases passed")
    return 1 if failures else 0


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # grpc's channel finalizers can hang interpreter shutdown: leave without them.
    os._exit(code)
