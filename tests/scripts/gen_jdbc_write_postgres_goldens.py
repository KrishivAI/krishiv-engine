# SPDX-License-Identifier: Apache-2.0
"""Oracle for Spark's JDBC writes to PostgreSQL: the statements Spark sends and what the server then holds.

Writes ``jdbc-write-postgres.json``. The server's own log is the source of the statements and their
parameters, so both are what pgjdbc put on the wire; the reads of this script use another application
name and are left out. Nothing is hand-written.

* ``types``: a table of one nullable column per Spark type, with the legacy flag off and on: the
  ``CREATE TABLE`` text, the column in the catalog, each value as the insert sent it and as the
  server holds it, and the table as Spark reads it back. A refused type or value records the error.
* ``zones``: the dates and times again, with the JVM and the session in three other zones.
* ``modes``: whole writes, in order: the statements, and the columns and rows of the table after each.

Run it from the repository root against a throwaway server, once per Spark image:

    docker network create jdbc-golden-pg
    docker run --rm -d --name jdbc-golden-postgres --network jdbc-golden-pg -e POSTGRES_PASSWORD=krishiv \
        -e POSTGRES_DB=krishiv postgres:16 -c logging_collector=on -c log_destination=jsonlog \
        -c log_statement=all -c log_rotation_size=0
    OUT=$(mktemp -d)
    docker run --rm --network jdbc-golden-pg --user "$(id -u)" -e HOME=/tmp -e TZ=Asia/Kolkata \
        -v "$OUT:/out" -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.0 \
        --master 'local[1]' --packages org.postgresql:postgresql:42.7.10 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_jdbc_write_postgres_goldens.py /out
    docker stop jdbc-golden-postgres

then copy the file to ``tests/fixtures/spark-<version>/``. A second argument names a database of the
server to use instead of ``krishiv``, so that several images can run at once.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession

FORMAT_VERSION = 1
ZONE = "Asia/Kolkata"
ZONES = ("UTC", "Europe/Berlin", "America/New_York")
DATABASE = sys.argv[2] if len(sys.argv) > 2 else "krishiv"
WRITER = f"writer-{DATABASE}"
SERVER = "jdbc:postgresql://jdbc-golden-postgres:5432/{}?user=postgres&password=krishiv&assumeMinServerVersion=16"
URL = SERVER.format(DATABASE) + f"&ApplicationName={WRITER}"
DRIVER = "org.postgresql.Driver"
LEGACY = "spark.sql.legacy.postgres.datetimeMapping.enabled"

TIMES = {
    "date": [
        "date'2024-02-29'",
        "date'1582-10-04'",
        "date'1582-10-15'",
        "date'0001-01-01'",
        "date'-0005-03-01'",
        "date'9999-12-31'",
    ],
    "timestamp": [
        "timestamp'2024-02-29 12:34:56.789012'",
        "timestamp'2024-07-01 12:34:56.4'",
        "timestamp'1970-01-01 00:00:00'",
        "timestamp'2024-10-27 00:30:00Z'",
        "timestamp'2024-10-27 01:30:00Z'",
        "timestamp'1900-01-01 00:00:00'",
        "timestamp'0001-01-01 00:00:00Z'",
    ],
    "timestamp_ntz": [
        "timestamp_ntz'2024-02-29 12:34:56.789012'",
        "timestamp_ntz'2024-03-31 02:30:00'",
        "timestamp_ntz'1582-10-10 01:02:03'",
        "timestamp_ntz'0001-01-01 00:00:00'",
        "timestamp_ntz'9999-12-31 23:59:59'",
    ],
}

# Type name -> SQL literals. Each value is written on its own, so one refusal hides no other.
TYPES = {
    "boolean": ["true", "false"],
    "tinyint": ["-128Y", "127Y"],
    "smallint": ["-32768S"],
    "int": ["-2147483648"],
    "bigint": ["-9223372036854775808L"],
    "float": ["float('1.5')", "float('0.1')", "float('3.4028235E38')", "float('NaN')", "float('Infinity')"],
    "double": ["0.1D", "1.7976931348623157E308D", "4.9E-324D", "double('NaN')", "double('-Infinity')"],
    "decimal(10,2)": ["-12345678.90"],
    "decimal(38,18)": ["12345678901234567890.123456789012345678"],
    "string": ["''", r"'a\'\\ \u00e9 \U0001F600'", r"'line\nend'", r"'nul\0'"],
    "char(3)": ["'ab'"],
    "varchar(9)": ["'abc'"],
    "binary": ["X''", "X'00FF275C'"],
    **TIMES,
    "time(0)": ["time'12:34:56'"],
    "time(6)": ["time'12:34:56.789012'", "time'00:00:00'", "time'23:59:59.999999'", "time'01:02:03.120'"],
    "time(9)": ["time'12:34:56.123456789'", "time'23:59:59.999999999'", "time'12:34:56.123456400'"],
    "timestamp_ntz(9)": [
        "timestamp_ntz'2024-02-29 12:34:56.789012'",
        "timestamp_ntz'2024-02-29 12:34:56.123456789'",
        "timestamp_ntz'2024-02-29 12:34:56.123456400'",
        "timestamp_ntz'2024-12-31 23:59:59.999999999'",
        "timestamp_ntz'1969-12-31 23:59:59.999999999'",
        "timestamp_ntz'1900-01-01 00:00:00.000000001'",
        "timestamp_ntz'1960-01-01 00:00:00'",
        "timestamp_ntz'1970-01-01 00:00:00.120'",
    ],
    "timestamp_ltz(9)": [
        "timestamp_ltz'2024-02-29 12:34:56.789012'",
        "timestamp_ltz'2024-02-29 12:34:56.123456789'",
        "timestamp_ltz'2024-02-29 12:34:56.123456400'",
        "timestamp_ltz'2024-12-31 23:59:59.999999999'",
        "timestamp_ltz'1969-12-31 23:59:59.999999999'",
        "timestamp_ltz'1900-01-01 00:00:00.000000001'",
        "timestamp_ltz'1960-01-01 00:00:00'",
        "timestamp_ltz'1970-01-01 00:00:00.120'",
    ],
    "timestamp_ntz(7)": ["timestamp_ntz'2024-02-29 12:34:56.1234567'"],
    "array<time(6)>": ["array(time'12:34:56.789012', time'12:34:56', time'12:34:00', null)"],
    "array<time(9)>": [
        "array(time'12:34:56.123456789', time'23:59:59.999999999', time'01:02:03.120', time'00:00:00.000000400', null)"
    ],
    "array<timestamp_ntz(9)>": [
        "array(timestamp_ntz'2024-02-29 12:34:56.123456789', timestamp_ntz'2024-02-29 12:34:56', null)",
        "array(timestamp_ntz'2024-12-31 23:59:59.999999999', timestamp_ntz'1900-01-01 00:00:00.120')",
        "array(timestamp_ntz'2024-02-29 12:34:56.000000400', timestamp_ntz'2024-02-29 12:34:00')",
    ],
    "array<timestamp_ltz(9)>": [
        "array(timestamp_ltz'2024-02-29 12:34:56.123456789', timestamp_ltz'2024-02-29 12:34:56', null)",
        "array(timestamp_ltz'2024-12-31 23:59:59.999999999', timestamp_ltz'1900-01-01 00:00:00.120')",
        "array(timestamp_ltz'2024-02-29 12:34:56.000000400', timestamp_ltz'2024-02-29 12:34:00')",
    ],
    "array<boolean>": ["array(true, null)"],
    "array<tinyint>": ["array(1Y, null)"],
    "array<smallint>": ["array(1S, null)"],
    "array<int>": ["array(1, null)", "array()"],
    "array<bigint>": ["array(1L, null)"],
    "array<float>": ["array(float('0.1'), float('NaN'), null)"],
    "array<double>": ["array(0.1D, double('Infinity'), null)"],
    "array<decimal(10,2)>": ["array(1.50, null)"],
    "array<string>": [r"array('a\"b\\', 'NULL', '', ' x', null)"],
    "array<binary>": ["array(X'00FF', null)"],
    "array<date>": ["array(date'2024-02-29', null)"],
    "array<timestamp>": ["array(timestamp'2024-02-29 12:34:56.789012', null)"],
    "array<timestamp_ntz>": ["array(timestamp_ntz'2024-02-29 12:34:56.789012', null)"],
    "array<array<int>>": ["array(array(1, 2), array(3, null))", "array(array(1), array(2, 3))"],
    "map<string,int>": ["map('a', 1)"],
    "struct<a:int>": ["named_struct('a', 1)"],
    "interval year to month": ["interval '1-2' year to month"],
    "interval day to second": ["interval '1 02:03:04' day to second"],
    "variant": ["parse_json('1')"],
    "void": ["null"],
}


def error(e: Exception) -> dict:
    if isinstance(e, PySparkException):
        condition = e.getCondition() if hasattr(e, "getCondition") else e.getErrorClass()
        if condition:
            return {"class": condition, "sqlstate": e.getSqlState()}
    # A driver's error has no class: the first line that names a SQL exception, without the task's address.
    text = str(e)
    cause = re.search(r"((?:java\.sql|org\.postgresql)[\w.$]*Exception): ([^\n]*)", text)
    if cause:
        return {"exception": cause[1], "message": cause[2]}
    # The first line of any other error names a Java object by a number that differs from run to run.
    causes = re.findall(r"^(?:: |Caused by: )([\w.$]+): ?([^\n]*)", text, re.MULTILINE)
    if causes and causes[-1][1].startswith("Job aborted"):
        # The cause follows the task's address, which also differs.
        causes[-1] = (causes[-1][0], re.sub(r"^Job aborted .*?\(TID \d+\) \([^)]*\): ", "", causes[-1][1]))
    return {"exception": causes[-1][0], "message": causes[-1][1]} if causes else {"message": text.split("\n")[0]}


class Server:
    """A session of this script, and the statements the server got from Spark after a mark."""

    def __init__(self, spark: SparkSession) -> None:
        driver = spark._jvm.org.postgresql.Driver()
        properties = spark._jvm.java.util.Properties()
        if DATABASE != "krishiv":
            self.session = driver.connect(SERVER.format("krishiv"), properties)
            self.run(f"DROP DATABASE IF EXISTS {DATABASE}")
            self.run(f"CREATE DATABASE {DATABASE}")
            self.session.close()
        self.session = driver.connect(SERVER.format(DATABASE), properties)
        self.run("SET TimeZone = 'UTC'")
        self.marks = 0
        self.offset = 0
        self.take()

    def run(self, text: str) -> None:
        statement = self.session.createStatement()
        statement.execute(text)
        statement.close()

    def query(self, text: str) -> list[list]:
        statement = self.session.createStatement()
        rows = statement.executeQuery(text)
        width = rows.getMetaData().getColumnCount()
        out = []
        while rows.next():
            out.append([rows.getString(i + 1) for i in range(width)])
        statement.close()
        return out

    def take(self) -> list[dict]:
        """What came since the last call. The log is written behind the statement, so a mark is waited for."""
        self.marks += 1
        mark = f"mark {DATABASE} {os.getpid()} {self.marks} end"
        self.run(f"SELECT '{mark}'")
        out = []
        for _ in range(500):
            part = self.query(
                "SELECT encode(pg_read_binary_file(f, "
                f"{self.offset}, greatest(0, (pg_stat_file(f)).size - {self.offset})), 'hex') "
                "FROM pg_current_logfile('jsonlog') AS f"
            )[0][0]
            data = bytes.fromhex(part)
            data = data[: data.rfind(b"\n") + 1]
            self.offset += len(data)
            done = False
            for line in data.decode("utf-8").splitlines():
                entry = json.loads(line)
                message = entry.get("message", "")
                done = done or mark in message
                if entry.get("application_name") != WRITER:
                    continue
                found = re.match(r"(?:statement|execute [^:]*): (.*)", message, re.DOTALL)
                # What the driver asks the catalog about a result's columns holds the table's number.
                if found and "pg_catalog" not in found[1]:
                    case = {"text": found[1]}
                    if "detail" in entry:
                        case["parameters"] = re.sub("^parameters: ", "", entry["detail"], flags=re.IGNORECASE)
                    out.append(case)
            if done:
                return out
            time.sleep(0.01)
        raise RuntimeError("the server's log does not have the mark")

    def columns(self, table: str) -> list[dict]:
        rows = self.query(
            "SELECT attname, format_type(atttypid, atttypmod), attnotnull FROM pg_attribute "
            f"WHERE attrelid = to_regclass('{table}') AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
        )
        return [{"name": name, "type": kind, "not_null": flag == "t"} for name, kind, flag in rows]


def write(df: DataFrame, table: str, mode: str, **options: str) -> dict | None:
    try:
        writer = df.write.format("jdbc").option("url", URL).option("driver", DRIVER).option("dbtable", table)
        writer.options(**options).mode(mode).save()
    except Exception as e:
        return error(e)
    return None


def one_type(spark: SparkSession, server: Server, name: str, values: list[str]) -> dict:
    case: dict = {"type": name}
    try:
        empty = spark.sql(f"SELECT CAST(NULL AS {name}) AS c WHERE false")
        if name.startswith(("char", "varchar")):
            # A cast to char or varchar gives a string, so the type comes from a table's column.
            spark.sql("DROP TABLE IF EXISTS source")
            spark.sql(f"CREATE TABLE source (c {name}) USING parquet")
            empty = spark.table("source")
        # 3.5 finds some errors only here. PySpark 4.3 cannot parse the name of a nanosecond type, the JVM can.
        empty._jdf.schema()
    except Exception as e:
        case["analysis"] = error(e)
        return case
    server.run("DROP TABLE IF EXISTS one")
    server.take()
    refused = write(empty, "one", "append")
    if refused:
        case["error"] = refused
        return case
    case["create"] = [s["text"] for s in server.take() if s["text"].startswith("CREATE")]
    case["column"] = server.columns("one")[0]
    case["values"] = []
    held = []
    for value in ["null", *values]:
        row: dict = {"value": value}
        case["values"].append(row)
        try:
            df = spark.sql(f"SELECT CAST({value} AS {name}) AS c")
        except Exception as e:
            row["analysis"] = error(e)
            continue
        refused = write(df, "one", "append")
        row["insert"] = [s for s in server.take() if s["text"].startswith("INSERT")]
        if refused:
            row["error"] = refused
            continue
        held.append(row)
    # The table was never changed in place, so its rows are in the order they came in.
    stored = server.query("SELECT c::text FROM one ORDER BY ctid")
    assert len(stored) == len(held), (name, stored, held)
    for row, (text,) in zip(held, stored, strict=True):
        row["stored"] = text
    try:
        back = spark.read.format("jdbc").option("url", URL).option("driver", DRIVER).option("dbtable", "one").load()
        shown = "hex(c)" if name == "binary" else "CAST(c AS STRING)"
        case["read"] = {
            "type": back._jdf.schema().apply(0).dataType().simpleString(),
            "values": [r[0] for r in back.selectExpr(f"{shown} AS c").collect()],
        }
    except Exception as e:
        case["read"] = {"error": error(e)}
    server.take()
    return case


def types(spark: SparkSession, server: Server) -> list[dict]:
    out = []
    for legacy in (False, True):
        spark.conf.set(LEGACY, str(legacy).lower())
        for name, values in TYPES.items():
            if not legacy or "timestamp" in name:
                out.append({"legacy": legacy, **one_type(spark, server, name, values)})
    spark.conf.set(LEGACY, "false")
    return out


def set_zone(spark: SparkSession, zone: str) -> None:
    zones = spark._jvm.java.util.TimeZone
    zones.setDefault(zones.getTimeZone(zone))
    spark.conf.set("spark.sql.session.timeZone", zone)


def zones(spark: SparkSession, server: Server) -> list[dict]:
    out = []
    for zone in ZONES:
        set_zone(spark, zone)
        for name, values in TIMES.items():
            out.append({"zone": zone, **one_type(spark, server, name, values)})
    set_zone(spark, ZONE)
    return out


def modes(spark: SparkSession, server: Server) -> list[dict]:
    other = 'a"b'
    df = spark.sql(f"SELECT id, concat('v', id) AS `{other}` FROM range(0, 3, 1, 1)")
    out = []

    def step(name: str, mode: str, data: DataFrame | None = None, table: str = "steps", **options: str) -> None:
        server.take()
        refused = write(data or df, table, mode, **options)
        case: dict = {"name": name, "mode": mode, "table": table, "options": options, "statements": server.take()}
        if refused:
            case["error"] = refused
        case["columns"] = server.columns(table)
        if case["columns"]:
            case["rows"] = [r[0] for r in server.query(f"SELECT t::text FROM {table} t ORDER BY t::text")]
            case["comment"] = server.query(f"SELECT obj_description('{table}'::regclass)")[0][0]
        out.append(case)

    step("a quote in a name", "error", table="quoted")
    if "error" in out[-1]:
        # Spark 3.5 and 4.0.0 do not double the quote, so no other step would find its table.
        other = "aB"
        df = spark.sql(f"SELECT id, concat('v', id) AS {other} FROM range(0, 3, 1, 1)")
    for mode in ("append", "overwrite", "error", "ignore"):
        server.run("DROP TABLE IF EXISTS steps")
        step("no table", mode)
        step("a table that is there", mode)
    server.run("DROP TABLE IF EXISTS steps")
    step("comment", "error", tableComment="it's")
    step("batches of two", "append", batchsize="2")
    step("truncate", "overwrite", truncate="true")
    step("truncate, no cascade", "overwrite", truncate="true", cascadeTruncate="false")
    server.run("CREATE TABLE child (id bigint)")
    server.run("ALTER TABLE steps ADD UNIQUE (id)")
    server.run("ALTER TABLE child ADD FOREIGN KEY (id) REFERENCES steps (id)")
    step("truncate a referenced table", "overwrite", truncate="true")
    step("drop a referenced table", "overwrite")
    step("cascade", "overwrite", truncate="true", cascadeTruncate="true")
    server.run("DROP TABLE child")
    step("column types", "overwrite", createTableColumnTypes=f"id INT, `{other}` VARCHAR(9)")
    step("column types in another case", "overwrite", createTableColumnTypes="ID INT")
    step("column types of an unknown column", "overwrite", createTableColumnTypes="x INT")
    step("table options", "overwrite", createTableOptions="WITH (fillfactor=70)")
    step("a column the table lacks", "append", df.withColumnRenamed("id", "other"))
    step("a column in another case", "append", df.withColumnRenamed("id", "ID"))
    step("columns in another order", "append", df.select(f"`{other}`", "id"))
    step("fewer columns", "append", df.select("id"))
    step("truncate, other columns", "overwrite", df.withColumnRenamed("id", "other"), truncate="true")
    step("no rows", "append", df.where("id < 0"))
    step("no rows, no table", "append", df.where("id < 0"), table="empty")
    step("no partitions", "append", spark.createDataFrame([], df.schema))
    step("two partitions", "append", df.repartition(2), numPartitions="1")
    step("nulls", "append", spark.sql(f"SELECT CAST(NULL AS BIGINT) AS id, CAST(NULL AS STRING) AS `{other}`"))
    server.run("DELETE FROM steps")
    server.run("ALTER TABLE steps ALTER id SET NOT NULL")
    failing = spark.sql(f"SELECT IF(id = 2, NULL, id) AS id, 'x' AS `{other}` FROM range(0, 3, 1, 1)")
    step("a refused row", "append", failing)
    step("a refused row, no transaction", "append", failing, isolationLevel="NONE", batchsize="1")
    for level in ("NONE", "READ_UNCOMMITTED", "READ_COMMITTED", "REPEATABLE_READ", "SERIALIZABLE"):
        step(f"isolation {level}", "append", isolationLevel=level)
    step("session init", "append", sessionInitStatement="SET search_path = public", queryTimeout="7")
    return out


def main() -> None:
    spark = (
        SparkSession.builder.config("spark.sql.session.timeZone", ZONE)
        .config("spark.driver.extraJavaOptions", f"-Duser.timezone={ZONE}")
        .config("spark.sql.warehouse.dir", "/tmp/warehouse")
        .config("spark.ui.enabled", "false")
        # Off by default, and refused before the dialect is asked; a release without them ignores them.
        .config("spark.sql.timeType.enabled", "true")
        .config("spark.sql.timestampNanosTypes.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    assert spark._jvm.java.util.TimeZone.getDefault().getID() == ZONE
    server = Server(spark)
    document = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_jdbc_write_postgres_goldens.py",
        "spark": spark.version,
        "server": server.query("SHOW server_version")[0][0],
        "driver": "org.postgresql:postgresql:42.7.10",
        "zone": ZONE,
        "types": types(spark, server),
        "zones": zones(spark, server),
        "modes": modes(spark, server),
    }
    with open(os.path.join(sys.argv[1], "jdbc-write-postgres.json"), "w", encoding="utf-8") as f:
        json.dump(document, f, indent=1, ensure_ascii=True)
        f.write("\n")


if __name__ == "__main__":
    main()
