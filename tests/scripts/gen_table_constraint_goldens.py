# SPDX-License-Identifier: Apache-2.0
"""Goldens of table constraints (`CHECK`, `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`) on session tables.

Runs every statement on a real Spark and records its rows or its error, and whether the table it
names exists afterwards. Run it with the Spark of the fixture folder:

    docker run --rm -v "$PWD/tests/scripts:/gen:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0 --master 'local[2]' /gen/gen_table_constraint_goldens.py \
        2>/dev/null > tests/fixtures/spark-4.2.0/table-constraint-goldens.json
"""

import json

from pyspark.sql import SparkSession

# Column lists of `CREATE TABLE`; `{t}` is a table name no other statement uses.
COLUMNS = [
    "id INT, CHECK (id > 0)",
    "id INT CHECK (id > 0)",
    "id INT, CONSTRAINT c CHECK (id > 0)",
    "id INT, CONSTRAINT c CHECK (id > 0) NOT ENFORCED",
    "id INT, CONSTRAINT c CHECK (id > 0) ENFORCED",
    "id INT PRIMARY KEY",
    "id INT NOT NULL PRIMARY KEY",
    "id INT, PRIMARY KEY (id)",
    "id INT, CONSTRAINT p PRIMARY KEY (id) NOT ENFORCED",
    "id INT, PRIMARY KEY (id) RELY",
    "id INT, PRIMARY KEY (id) ENFORCED",
    "id INT UNIQUE",
    "id INT, UNIQUE (id)",
    "id INT REFERENCES other(id)",
    "id INT, FOREIGN KEY (id) REFERENCES other(id)",
    "id INT, CHECK (nope > 0)",
    "id INT, CHECK (id)",
    "id INT, CHECK (rand() > 0)",
    "id INT, CONSTRAINT c CHECK (id > 0), CONSTRAINT c CHECK (id > 1)",
    "id INT PRIMARY KEY, PRIMARY KEY (id)",
]
# Statements over the table `base (id INT)`, which exists.
OVER_BASE = [
    ("base", "CREATE TABLE base (id INT, CHECK (id > 0)) USING parquet"),
    ("base", "CREATE TABLE IF NOT EXISTS base (id INT, CHECK (id > 0)) USING parquet"),
    ("base", "CREATE OR REPLACE TABLE base (id INT, CHECK (id > 0)) USING parquet"),
    ("cx", "CREATE TABLE cx (CHECK (id > 0)) USING parquet AS SELECT 1 AS id"),
    ("cy", "CREATE TABLE cy (id INT, CHECK (id > 0)) USING parquet AS SELECT 1 AS id"),
    ("ce", "CREATE EXTERNAL TABLE ce (id INT, CHECK (id > 0)) USING parquet LOCATION '/tmp/ce'"),
    ("base", "ALTER TABLE base ADD CONSTRAINT c CHECK (id > 0)"),
    ("base", "ALTER TABLE base ADD CHECK (id > 0)"),
    ("base", "ALTER TABLE base ADD CONSTRAINT c CHECK (nope > 0)"),
    ("base", "ALTER TABLE base ADD CONSTRAINT p PRIMARY KEY (id)"),
    ("base", "ALTER TABLE base ADD CONSTRAINT u UNIQUE (id)"),
    ("base", "ALTER TABLE base ADD CONSTRAINT f FOREIGN KEY (id) REFERENCES other(id)"),
    ("base", "ALTER TABLE base DROP CONSTRAINT c"),
    ("base", "ALTER TABLE base DROP CONSTRAINT IF EXISTS c"),
    ("nope", "ALTER TABLE nope ADD CONSTRAINT c CHECK (id > 0)"),
    ("ue", "CREATE TABLE ue (id INT, UNIQUE (id) ENFORCED) USING parquet"),
    ("un", "CREATE TABLE un (id INT, UNIQUE (id) NOT ENFORCED) USING parquet"),
    ("fe", "CREATE TABLE fe (id INT, FOREIGN KEY (id) REFERENCES o(id) ENFORCED) USING parquet"),
    ("fn", "CREATE TABLE fn (id INT REFERENCES o(id) NOT ENFORCED) USING parquet"),
    ("base", "ALTER TABLE base ADD CONSTRAINT u UNIQUE (id) ENFORCED"),
    ("base", "ALTER TABLE base DROP CONSTRAINT c RESTRICT"),
    ("base", "ALTER TABLE base DROP CONSTRAINT IF EXISTS c CASCADE"),
]


def run(spark: SparkSession, table: str, sql: str) -> dict:
    """The outcome of one statement."""
    case = {"sql": sql, "table": table}
    try:
        spark.sql(sql).collect()
        case["ok"] = True
    except Exception as e:
        # Spark 3.5 names the class `getErrorClass`, and gives the parameters as a Java map.
        name = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        params = getattr(e, "getMessageParameters", lambda: None)()
        case |= {
            "ok": False,
            "error_class": name() if name else None,
            "sql_state": getattr(e, "getSqlState", lambda: None)(),
            "message_parameters": {str(k): str(params[k]) for k in params} if params else {},
        }
    case["exists"] = spark.catalog.tableExists(table)
    return case


def main() -> None:
    """Print the fixture."""
    spark = (
        SparkSession.builder.config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp/wh")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    cases = []
    for using in ("USING parquet", "", "USING json"):
        for columns in COLUMNS if using == "USING parquet" else (COLUMNS[0], COLUMNS[5]):
            table = f"t{len(cases) + 1}"
            cases.append(run(spark, table, f"CREATE TABLE {table} ({columns}) {using}".strip()))
    spark.sql("CREATE TABLE base (id INT) USING parquet")
    cases += [run(spark, table, sql) for table, sql in OVER_BASE]
    fixture = {
        "format_version": 1,
        "spark_version": spark.version,
        "generator": "tests/scripts/gen_table_constraint_goldens.py",
        "cases": cases,
    }
    print(json.dumps(fixture, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
