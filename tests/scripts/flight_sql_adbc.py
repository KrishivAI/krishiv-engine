# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = [
#   "adbc-driver-flightsql==1.13.0",
#   "adbc-driver-manager==1.13.0",
#   "pyarrow>=17",
#   "pyspark[connect]==4.2.0",
# ]
# ///
# SPDX-License-Identifier: Apache-2.0
"""ADBC end to end against `krishiv server` (design P3-T101 §0, §11, §16 m7).

Writes a TPC-H `lineitem` of SF 0.01's row count (60,175 rows, the q1 columns, seeded, so
every run reads the same file) as Parquet, then runs TPC-H q1 over it through the ADBC Flight
SQL driver with a bearer token, and through Spark Connect on the same port, and compares the Arrow
types (q1's decimal precision and scale) and the rows in q1's ORDER BY order. `lineitem` is a
CTE in both runs (Spark Connect's `spark.sql` does not create temporary views here yet). A
separate ADBC-only pair of statements checks the cookie session: a temporary view created by
one statement (a command sent as a query, which runs once) is read by the next.

This compares Krishiv over ADBC with Krishiv over Connect (§11: "rows equal to the Connect run");
it does not prove Spark parity of q1's decimal types, which the TPC-H goldens cover.

    uv run --script tests/scripts/flight_sql_adbc.py --addr 127.0.0.1:15002 --token T \
        --data /tmp/lineitem [--ca ca.pem]

With `--ca`, both clients use TLS and trust that CA (the server's name is `localhost`).
Exit 0 when they agree, 1 with a report when they do not.
"""

from __future__ import annotations

import argparse
import os
import random
import sys
from decimal import Decimal
from pathlib import Path

ROWS = 60_175

Q1 = """
WITH lineitem AS (SELECT * FROM parquet.`{path}`)
SELECT l_returnflag, l_linestatus,
       sum(l_quantity) AS sum_qty,
       sum(l_extendedprice) AS sum_base_price,
       sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
       sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
       avg(l_quantity) AS avg_qty,
       avg(l_extendedprice) AS avg_price,
       avg(l_discount) AS avg_disc,
       count(*) AS count_order
FROM lineitem
WHERE l_shipdate <= date '1998-12-01' - interval '90' day
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus
"""


def write_lineitem(directory: Path) -> Path:
    """`lineitem.parquet` with q1's columns and TPC-H's value ranges, seeded."""
    import datetime

    import pyarrow as pa
    import pyarrow.parquet as pq

    rng = random.Random(42)
    d = pa.decimal128(15, 2)
    start = datetime.date(1992, 1, 2)
    cols: dict[str, list] = {k: [] for k in ("rf", "ls", "qty", "price", "disc", "tax", "ship")}
    for _ in range(ROWS):
        ship = start + datetime.timedelta(days=rng.randrange(0, 2526))
        qty = rng.randrange(1, 51)
        cols["rf"].append(rng.choice("RA") if ship <= datetime.date(1995, 6, 17) else "N")
        cols["ls"].append("F" if ship <= datetime.date(1995, 6, 17) else "O")
        cols["qty"].append(Decimal(qty))
        cols["price"].append(Decimal(qty * rng.randrange(90_000, 200_000)) / 100)
        cols["disc"].append(Decimal(rng.randrange(0, 11)) / 100)
        cols["tax"].append(Decimal(rng.randrange(0, 9)) / 100)
        cols["ship"].append(ship)
    table = pa.table(
        {
            "l_returnflag": pa.array(cols["rf"], pa.string()),
            "l_linestatus": pa.array(cols["ls"], pa.string()),
            "l_quantity": pa.array(cols["qty"], d),
            "l_extendedprice": pa.array(cols["price"], d),
            "l_discount": pa.array(cols["disc"], d),
            "l_tax": pa.array(cols["tax"], d),
            "l_shipdate": pa.array(cols["ship"], pa.date32()),
        }
    )
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "lineitem.parquet"
    pq.write_table(table, path)
    return path


TPCH_TABLES = ("part", "supplier", "partsupp", "customer", "orders", "lineitem", "nation", "region")


def tpch_query(sql: str, directory: Path) -> str:
    """`sql` with each TPC-H table a CTE over its Parquet file (spliced into the query's own WITH)."""
    ctes = ", ".join(f"{t} AS (SELECT * FROM parquet.`{directory / (t + '.parquet')}`)" for t in TPCH_TABLES)
    body = sql.strip().rstrip(";")
    if body.upper().startswith("WITH"):
        return f"WITH {ctes}, {body[4:].lstrip()}"
    return f"WITH {ctes} {body}"


def run_tpch(args: argparse.Namespace) -> int:
    """q1..q22 over `--tpch-dir` through ADBC and Spark Connect; rows and types must agree."""
    directory = Path(args.tpch_dir).resolve()
    queries = Path(args.queries).resolve()
    failed = []
    with connect_adbc(args.addr, args.token, args.ca) as conn, conn.cursor() as cur:
        spark = connect_spark(args.addr, args.token, args.ca)
        try:
            for n in range(1, 23):
                sql = tpch_query((queries / f"q{n:02d}.sql").read_text(), directory)
                cur.execute(sql)
                flight = cur.fetch_arrow_table()
                connect = spark.sql(sql).toArrow()
                same_types = [f.type for f in flight.schema] == [f.type for f in connect.schema]
                same_rows = flight.to_pylist() == connect.to_pylist()
                if same_types and same_rows:
                    print(f"q{n}: {flight.num_rows} rows equal")
                else:
                    failed.append(n)
                    print(f"q{n}: DIFFERS (types equal: {same_types}, rows equal: {same_rows})")
        finally:
            spark.stop()
    if failed:
        print(f"ADBC and Spark Connect disagree on q{failed}")
        return 1
    print("ADBC TPC-H q1..q22: equal to Spark Connect")
    return 0


def check_browse(conn, cur) -> None:
    """What a BI tool asks while a person opens a table: the table types, the table with its
    columns in order, and the table's Arrow schema."""
    import pyarrow as pa

    for sql in [
        "DROP TABLE IF EXISTS adbc_browse",
        "CREATE TABLE adbc_browse (id INT, `first name` STRING, amount DECIMAL(10,2), day DATE) USING parquet",
    ]:
        cur.execute(sql)
        cur.fetchall()
    columns = ["id", "first name", "amount", "day"]
    types = conn.adbc_get_table_types()
    if "TABLE" not in types:
        raise SystemExit(f"adbc_get_table_types: {types}")
    objects = conn.adbc_get_objects(depth="all", table_name_filter="adbc_browse").read_all().to_pylist()
    found = [
        (c["catalog_name"], s["db_schema_name"], [col["column_name"] for col in t["table_columns"] or []])
        for c in objects
        for s in c["catalog_db_schemas"] or []
        for t in s["db_schema_tables"] or []
    ]
    if found != [("spark_catalog", "default", columns)]:
        raise SystemExit(f"adbc_get_objects: adbc_browse is listed as {found}")
    schema = conn.adbc_get_table_schema("adbc_browse", db_schema_filter="default")
    expected = [pa.int32(), pa.string(), pa.decimal128(10, 2), pa.date32()]
    if schema.names != columns or list(schema.types) != expected:
        raise SystemExit(f"adbc_get_table_schema: {schema}")
    print(f"browse: table types {types}, adbc_browse with {len(columns)} columns")


# One column per Spark type a tool can meet (BI compatibility case 4).
TYPES = """
SELECT CAST(-1 AS TINYINT) AS t_tinyint, CAST(2 AS SMALLINT) AS t_smallint, 3 AS t_int,
       9223372036854775807 AS t_bigint,
       CAST('12345678901234567890.123456789012345678' AS DECIMAL(38,18)) AS t_decimal,
       CAST('NaN' AS FLOAT) AS t_float, CAST('-Infinity' AS DOUBLE) AS t_double, true AS t_boolean,
       'h\u00e9' AS t_string, X'00FF' AS t_binary, DATE'2026-01-31' AS t_date,
       TIMESTAMP'2026-01-31 23:59:59.999999' AS t_timestamp,
       TIMESTAMP_NTZ'2026-01-31 23:59:59' AS t_timestamp_ntz,
       INTERVAL '3 04:05:06' DAY TO SECOND AS t_day_time,
       array(1, NULL) AS t_array, map('a', 1) AS t_map, named_struct('a', 1, 'b', 'x') AS t_struct,
       parse_json('{"a":1}') AS t_variant, CAST(NULL AS STRING) AS t_null
"""


def connect_adbc(addr: str, token: str, ca: str | None):
    import adbc_driver_flightsql.dbapi as flight_sql  # ty: ignore[unresolved-import]  # the script's own uv env

    kwargs = {
        "adbc.flight.sql.rpc.with_cookie_middleware": "true",
        "adbc.flight.sql.authorization_header": f"Bearer {token}",
    }
    if ca:
        kwargs["adbc.flight.sql.client_option.tls_root_certs"] = Path(ca).read_text()
        kwargs["adbc.flight.sql.client_option.tls_override_hostname"] = "localhost"
        uri = f"grpc+tls://{addr}"
    else:
        uri = f"grpc://{addr}"
    return flight_sql.connect(uri, db_kwargs=kwargs, autocommit=True)


def via_adbc(addr: str, token: str, ca: str | None, q1: str):
    with connect_adbc(addr, token, ca) as conn, conn.cursor() as cur:
        # The cookie session: a command runs once and leaves its view for the next statement.
        cur.execute("CREATE TEMPORARY VIEW adbc_v AS SELECT 7 AS x")
        cur.fetchall()
        cur.execute("SELECT x FROM adbc_v")
        if cur.fetchall() != [(7,)]:
            raise SystemExit("the temporary view did not reach the next statement")
        check_objects(conn)
        check_browse(conn, cur)
        check_update_counts(cur)
        check_ingest(cur, temporary=True)
        check_ingest(cur, temporary=False)
        cur.execute(q1)
        return cur.fetch_arrow_table()


def check_objects(conn) -> None:
    """`adbc_get_objects` lists the session's temporary view under the empty catalog and schema
    (it walks only the catalogs `GetCatalogs` lists, IE-8b)."""
    objects = conn.adbc_get_objects(depth="tables").read_all().to_pylist()
    found = [
        (c["catalog_name"], s["db_schema_name"], t["table_type"])
        for c in objects
        for s in c["catalog_db_schemas"] or []
        for t in s["db_schema_tables"] or []
        if t["table_name"] == "adbc_v"
    ]
    if found != [("", "", "TEMPORARY VIEW")]:
        raise SystemExit(f"adbc_get_objects: the temporary view adbc_v is listed as {found}")
    print("adbc_get_objects: adbc_v listed")


def check_update_counts(cur) -> None:
    """`execute_update` (DoPut of an update) answers 0 for DDL and the rows an INSERT wrote."""
    stmt = cur.adbc_statement
    for sql, expected in [
        ("DROP TABLE IF EXISTS adbc_counted", 0),
        ("CREATE TABLE adbc_counted (n INT) USING parquet", 0),
        ("INSERT INTO adbc_counted VALUES (1), (2), (3)", 3),
        ("INSERT INTO adbc_counted SELECT n FROM adbc_counted", 3),
    ]:
        stmt.set_sql_query(sql)
        count = stmt.execute_update()
        if count != expected:
            raise SystemExit(f"execute_update {sql!r}: {count}, expected {expected}")
    print("execute_update: DDL 0, INSERT its rows")


def check_ingest(cur, *, temporary: bool) -> None:
    """`adbc_ingest` into a temporary or a permanent table in each mode, read back."""
    import pyarrow as pa

    def rows(first: int, count: int):
        values = range(first, first + count)
        return pa.table({"n": pa.array(values, pa.int64()), "s": [f"row {i}" for i in values]})

    table = "adbc_t" if temporary else "adbc_perm"
    if not temporary:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.fetchall()
    for mode, loaded, expected in [
        ("create", rows(0, 3), rows(0, 3)),
        ("append", rows(3, 2), rows(0, 5)),
        ("create_append", rows(5, 1), rows(0, 6)),
        ("replace", rows(9, 1), rows(9, 1)),
    ]:
        count = cur.adbc_ingest(table, loaded, mode=mode, temporary=temporary)
        if count != loaded.num_rows:
            raise SystemExit(
                f"adbc_ingest {mode} (temporary={temporary}): {count} rows reported, {loaded.num_rows} sent"
            )
        cur.execute(f"SELECT n, s FROM {table} ORDER BY n")
        got = cur.fetch_arrow_table().to_pylist()
        if got != expected.to_pylist():
            raise SystemExit(f"adbc_ingest {mode} (temporary={temporary}): read back {got}")
        print(f"adbc_ingest {mode} (temporary={temporary}): {count} rows loaded, read back {len(got)}")


def connect_spark(addr: str, token: str, ca: str | None):
    from pyspark.sql import SparkSession  # ty: ignore[unresolved-import]  # the script's own uv env

    host, port = addr.rsplit(":", 1)
    if ca:
        # grpc's Python client trusts the roots in this file.
        os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = ca
        host = "localhost"
    # PySpark's `token` turns TLS on; over plaintext the bearer goes as a plain header
    # (Connect URL parameters are request metadata).
    remote = f"sc://{host}:{port}/;" + (f"token={token};use_ssl=true" if ca else f"authorization=Bearer {token}")
    return SparkSession.builder.remote(remote).getOrCreate()


def via_connect(addr: str, token: str, ca: str | None, q1: str):
    spark = connect_spark(addr, token, ca)
    try:
        return spark.sql(q1).toArrow()
    finally:
        spark.stop()


def check_types(addr: str, token: str, ca: str | None) -> list[str]:
    """Each column of `TYPES` through ADBC has the type and value Spark Connect gives it."""
    with connect_adbc(addr, token, ca) as conn, conn.cursor() as cur:
        cur.execute(TYPES)
        flight = cur.fetch_arrow_table()
        # PySpark cannot convert a year-month interval to Arrow: print what ADBC gets.
        cur.execute("SELECT INTERVAL '1-2' YEAR TO MONTH AS t_year_month")
        months = cur.fetch_arrow_table()
        print(f"year-month interval: {months.schema.field(0).type}")
    connect = via_connect(addr, token, ca, TYPES)
    if flight.schema.names != connect.schema.names:
        return [f"types: names {flight.schema.names} != {connect.schema.names}"]
    problems = []
    for name in flight.schema.names:
        f, c = flight.column(name), connect.column(name)
        # Arrow labels a timestamp with the session zone; PySpark's `toArrow` relabels it UTC.
        if name == "t_timestamp" and f.type.tz and c.type.tz:
            f = f.cast(c.type)
        # NaN is not equal to itself: compare the printed values.
        if f.type != c.type or repr(f.to_pylist()) != repr(c.to_pylist()):
            problems.append(f"{name}: {f.type} {f.to_pylist()!r} != {c.type} {c.to_pylist()!r}")
    if not problems:
        print(f"types: {flight.num_columns} columns equal to Spark Connect")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--addr", required=True, help="host:port of krishiv server's Connect listener")
    parser.add_argument("--token", required=True, help="the bearer token of an admin principal")
    parser.add_argument("--data", help="a directory for lineitem.parquet (q1 mode)")
    parser.add_argument("--tpch-dir", help="a directory of the eight TPC-H Parquet files: run q1..q22 instead of q1")
    parser.add_argument("--queries", default="bench/queries/tpch", help="the q01.sql..q22.sql directory")
    parser.add_argument("--ca", help="the CA to trust; both clients use TLS")
    args = parser.parse_args()
    if args.tpch_dir:
        return run_tpch(args)
    if not args.data:
        parser.error("--data or --tpch-dir is required")
    q1 = Q1.format(path=write_lineitem(Path(args.data)))
    flight = via_adbc(args.addr, args.token, args.ca, q1)
    connect = via_connect(args.addr, args.token, args.ca, q1)
    problems = check_types(args.addr, args.token, args.ca)
    if flight.schema.names != connect.schema.names:
        problems.append(f"names: {flight.schema.names} != {connect.schema.names}")
    else:
        for f, c in zip(flight.schema, connect.schema, strict=True):
            if f.type != c.type:
                problems.append(f"{f.name}: {f.type} != {c.type}")
    if flight.to_pylist() != connect.to_pylist():
        problems.append(f"rows:\n  flight  {flight.to_pylist()}\n  connect {connect.to_pylist()}")
    if sum(flight.column("count_order").to_pylist()) == 0 or flight.num_rows < 3:
        problems.append(f"{flight.num_rows} groups: q1 read nothing")
    if problems:
        print("ADBC and Spark Connect disagree:\n" + "\n".join(problems))
        return 1
    tls = "TLS" if args.ca else "plaintext"
    print(f"ADBC q1 ({tls}, token): {flight.num_rows} rows, {len(flight.schema)} columns, equal to Spark Connect")
    print("types: " + ", ".join(f"{f.name}={f.type}" for f in flight.schema))
    return 0


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # grpc's channel finalizers can hang interpreter shutdown: leave without them.
    os._exit(code)
