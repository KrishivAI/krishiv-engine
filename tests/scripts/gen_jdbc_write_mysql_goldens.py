# SPDX-License-Identifier: Apache-2.0
"""Oracle for Spark's JDBC writes to MySQL: the statements Spark sends and what the server then holds.

Writes ``jdbc-write-mysql.json``. The server's general log is the source of the statements, so the
DDL and insert text are what Connector/J put on the wire; its own set-up statements are left out.
Nothing is hand-written.

* ``types``: a table of one nullable column per Spark type, with the legacy flag off and on: the
  ``CREATE TABLE`` text, the column type in ``information_schema``, and each value as the insert
  wrote it and as the server returns it. A refused type or value records the error instead.
* ``modes``: the statements of whole writes, in order: each save mode, truncate, comment, column
  types, isolation levels.

Run it from the repository root against a throwaway server, once per Spark image:

    docker network create jdbc-golden
    docker run --rm -d --name jdbc-golden-mysql --network jdbc-golden -e MYSQL_ROOT_PASSWORD=krishiv \
        -e MYSQL_DATABASE=krishiv mysql:8.4 --general-log=1 --log-output=TABLE
    OUT=$(mktemp -d)
    docker run --rm --network jdbc-golden --user "$(id -u)" -e HOME=/tmp -e TZ=Asia/Kolkata \
        -v "$OUT:/out" -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.0 \
        --master 'local[1]' --packages com.mysql:mysql-connector-j:9.4.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_jdbc_write_mysql_goldens.py /out
    docker stop jdbc-golden-mysql

then copy the file to ``tests/fixtures/spark-<version>/``. The JVM and the session share one zone
that is not UTC, so a value shifted by either shows.
"""

import json
import os
import re
import sys

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession

FORMAT_VERSION = 1
ZONE = "Asia/Kolkata"
URL = "jdbc:mysql://jdbc-golden-mysql:3306/krishiv?user=root&password=krishiv"
DRIVER = "com.mysql.cj.jdbc.Driver"
LEGACY = "spark.sql.legacy.mysql.timestampNTZMapping.enabled"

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
    "string": ["''", r"'a\'\\ \u00e9 \U0001F600'", r"'line\nend\0'"],
    "char(3)": ["'ab'"],
    "varchar(9)": ["'abc'"],
    "binary": ["X''", "X'00FF275C'"],
    "date": ["date'2024-02-29'", "date'1582-10-04'", "date'0001-01-01'", "date'-0005-03-01'", "date'9999-12-31'"],
    "timestamp": [
        "timestamp'2024-02-29 12:34:56.789012'",
        "timestamp'2024-02-29 12:34:56.4'",
        "timestamp'1970-01-01 00:00:00'",
        "timestamp'1900-01-01 00:00:00'",
        "timestamp'2038-01-20 00:00:00'",
    ],
    "timestamp_ntz": [
        "timestamp_ntz'2024-02-29 12:34:56.789012'",
        "timestamp_ntz'1582-10-10 01:02:03'",
        "timestamp_ntz'0001-01-01 00:00:00'",
        "timestamp_ntz'9999-12-31 23:59:59'",
    ],
    "timestamp_ntz(7)": ["timestamp_ntz'2024-02-29 12:34:56.7890129'"],
    "timestamp_ntz(9)": [
        "timestamp_ntz'2024-02-29 12:34:56.789012345'",
        "timestamp_ntz'2024-02-29 12:34:56.4'",
        "timestamp_ntz'0001-01-01 00:00:00'",
    ],
    "timestamp_ltz(9)": [
        "timestamp_ltz'2024-02-29 12:34:56.789012345'",
        "timestamp_ltz'2024-02-29 12:34:56.4'",
        "timestamp_ltz'1970-01-01 00:00:00'",
    ],
    "time(0)": ["time'12:34:56'", "time'23:59:59'"],
    "time(6)": ["time'12:34:56.789012'", "time'00:00:00'", "time'23:59:59.999999'", "time'01:02:03.120'"],
    "time(9)": ["time'12:34:56.789012345'"],
    "array<int>": ["array(1, 2)"],
    "map<string,int>": ["map('a', 1)"],
    "struct<a:int>": ["named_struct('a', 1)"],
    "interval year to month": ["interval '1-2' year to month"],
    "interval day to second": ["interval '1 02:03:04' day to second"],
    "variant": ["parse_json('1')"],
    "void": ["null"],
}


def query(spark: SparkSession, text: str) -> list:
    reader = spark.read.format("jdbc").option("url", URL).option("driver", DRIVER)
    return reader.option("query", text).load().collect()


def drop(spark: SparkSession, table: str) -> None:
    """Drops what an earlier run left: the reader runs this statement before its query."""
    reader = spark.read.format("jdbc").option("url", URL).option("driver", DRIVER)
    init = f"DROP TABLE IF EXISTS {table}"
    reader.option("sessionInitStatement", init).option("query", "SELECT 1 AS v").load().collect()


def error(e: Exception) -> dict:
    if isinstance(e, PySparkException):
        condition = e.getCondition() if hasattr(e, "getCondition") else e.getErrorClass()
        if condition:
            return {"class": condition, "sqlstate": e.getSqlState()}
    # A driver's error has no class: the first line that names a SQL exception, without the task's address.
    text = str(e)
    cause = re.search(r"((?:java\.sql|com\.mysql)[\w.$]*(?:Exception|Truncation)): ([^\n]*)", text)
    return {"exception": cause[1], "message": cause[2]} if cause else {"message": text.split("\n")[0]}


class Log:
    """The statements the server got after a mark, in the order it got them."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        self.reset()

    def reset(self) -> None:
        self.mark = query(self.spark, "SELECT CAST(NOW(6) AS CHAR) AS t")[0][0]

    def take(self) -> list[str]:
        rows = query(
            self.spark,
            "SELECT CONVERT(argument USING utf8mb4) AS a FROM mysql.general_log "
            f"WHERE command_type = 'Query' AND event_time > '{self.mark}' ORDER BY event_time",
        )
        own = ("/* mysql-connector", "SHOW WARNINGS", "SET character_set", "SET NAMES")
        # The two reads of this script name the log or the clock.
        kept = [a for (a,) in rows if not a.startswith(own) and "general_log" not in a and "NOW(6)" not in a]
        return kept


def write(df: DataFrame, table: str, mode: str, **options: str) -> dict | None:
    try:
        writer = df.write.format("jdbc").option("url", URL).option("driver", DRIVER).option("dbtable", table)
        writer.options(**options).mode(mode).save()
    except Exception as e:
        return error(e)
    return None


def types(spark: SparkSession, log: Log) -> list[dict]:
    out = []
    for legacy in (False, True):
        spark.conf.set(LEGACY, str(legacy).lower())
        for name, values in TYPES.items():
            if legacy and not name.startswith("timestamp"):
                continue
            case: dict = {"type": name, "legacy": legacy}
            out.append(case)
            try:
                empty = spark.sql(f"SELECT CAST(NULL AS {name}) AS c WHERE false")
                if name.startswith(("char", "varchar")):
                    # A cast to char or varchar gives a string, so the type comes from a table's column.
                    spark.sql("DROP TABLE IF EXISTS source")
                    spark.sql(f"CREATE TABLE source (c {name}) USING parquet")
                    empty = spark.table("source")
                # PySpark 4.3 cannot parse the name of a nanosecond type, the JVM can.
                empty._jdf.schema()
            except Exception as e:
                case["analysis"] = error(e)
                continue
            log.reset()
            refused = write(empty, "one", "overwrite")
            if refused:
                case["error"] = refused
                continue
            case["create"] = [s for s in log.take() if s.startswith("CREATE")]
            case["column"] = query(
                spark,
                "SELECT CAST(COLUMN_TYPE AS CHAR) AS t, IS_NULLABLE AS n FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = 'krishiv' AND TABLE_NAME = 'one'",
            )[0].asDict()
            case["values"] = []
            for value in ["null", *values]:
                row = {"value": value}
                case["values"].append(row)
                try:
                    df = spark.sql(f"SELECT CAST({value} AS {name}) AS c")
                except Exception as e:
                    row["analysis"] = error(e)
                    continue
                write(empty, "one", "overwrite")
                log.reset()
                refused = write(df, "one", "append")
                if refused:
                    row["error"] = refused
                    continue
                row["insert"] = [s for s in log.take() if s.startswith("INSERT")]
                # HEX keeps bytes a text would lose; a number or date is cast to its text first.
                shown = "HEX(c)" if name in ("binary", "string") else "CAST(c AS CHAR)"
                if name == "boolean":
                    shown = "CAST(c + 0 AS CHAR)"
                row["stored"] = query(spark, f"SELECT {shown} AS v FROM one")[0][0]
    spark.conf.set(LEGACY, "false")
    return out


def modes(spark: SparkSession, log: Log) -> list[dict]:
    df = spark.sql("SELECT id, concat('v', id) AS `a``b` FROM range(0, 3, 1, 1)")
    out = []

    def step(name: str, mode: str, data: DataFrame = df, **options: str) -> None:
        log.reset()
        refused = write(data, "steps", mode, **options)
        case = {"name": name, "mode": mode, "options": options, "statements": log.take()}
        if refused:
            case["error"] = refused
        out.append(case)

    step("no table", "error", tableComment="it's")
    step("a table that is there", "error")
    step("a table that is there", "ignore")
    step("append", "append")
    step("batches of two", "append", batchsize="2")
    step("overwrite", "overwrite")
    step("truncate", "overwrite", truncate="true")
    step("cascade", "overwrite", truncate="true", cascadeTruncate="true")
    step("column types", "overwrite", createTableColumnTypes="id INT", createTableOptions="ENGINE=InnoDB")
    step("a column the table lacks", "append", df.withColumnRenamed("id", "other"))
    step("a plain column the table lacks", "append", spark.range(1).withColumnRenamed("id", "other"))
    step("a column in another case", "append", df.withColumnRenamed("id", "ID"))
    step("no rows", "append", df.where("id < 0"))
    for level in ("NONE", "READ_UNCOMMITTED", "READ_COMMITTED", "REPEATABLE_READ", "SERIALIZABLE"):
        step(f"isolation {level}", "append", isolationLevel=level)
    step("session init", "append", sessionInitStatement="SET @a = 1", queryTimeout="7")
    return out


def main() -> None:
    spark = (
        SparkSession.builder.config("spark.sql.session.timeZone", ZONE)
        .config("spark.driver.extraJavaOptions", f"-Duser.timezone={ZONE}")
        .config("spark.sql.warehouse.dir", "/tmp/warehouse")
        .config("spark.sql.timeType.enabled", "true")
        .config("spark.sql.timestampNanosTypes.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    assert spark._jvm.java.util.TimeZone.getDefault().getID() == ZONE
    log = Log(spark)
    for table in ("one", "steps"):
        drop(spark, table)
    document = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_jdbc_write_mysql_goldens.py",
        "spark": spark.version,
        "server": query(spark, "SELECT VERSION() AS v")[0][0],
        "driver": "com.mysql:mysql-connector-j:9.4.0",
        "zone": ZONE,
        "types": types(spark, log),
        "modes": modes(spark, log),
    }
    with open(os.path.join(sys.argv[1], "jdbc-write-mysql.json"), "w", encoding="utf-8") as f:
        json.dump(document, f, indent=1, ensure_ascii=True)
        f.write("\n")


if __name__ == "__main__":
    main()
