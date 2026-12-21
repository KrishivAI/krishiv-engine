# SPDX-License-Identifier: Apache-2.0
"""Oracle for Delta column defaults and the refused constraint DDL (D5 PR 1 step 0, DF-7).

Writes ``DEFAULTS.json`` with Spark 4.2.0 + delta-spark 4.4.1. Each case creates a catalog table
``cN`` of its own at ``<path>``, runs its statements in order and records per statement the
oracle's error (class, SQLSTATE, parameters, message) or success, the log actions of the commits
it wrote (``log_actions``: ``protocol``, ``metaData`` with its ``schemaString``, so the
``CURRENT_DEFAULT`` / ``EXISTS_DEFAULT`` field metadata and ``writerFeatures`` are the file's own
bytes), and the table as read back (columns with their full field metadata, rows ordered by
``id``, the DESCRIBE default column). Nothing is hand-written: the notes in
``tests/fixtures/delta-4.4.1/DEFAULTS.md`` are derived from this file.

Run it inside the Spark image (it fetches delta-spark from Maven Central), from the repo root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 \
        --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_delta_defaults_goldens.py /out

then copy ``$OUT/DEFAULTS.json`` to ``tests/fixtures/delta-4.4.1/``. Never use ``docker run`` against
a running shared container; this is a throwaway one.
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from gen_delta_fixtures import FORMAT_VERSION, log_actions, oracle_error, session, typed

FEATURE = "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"


def state(spark: SparkSession, name: str) -> dict:
    df = spark.sql(f"SELECT * FROM {name}")
    cols = [[f.name, f.dataType.simpleString(), f.nullable, f.metadata] for f in df.schema.fields]
    rows = [[typed(r[i]) for i in range(len(r))] for r in spark.sql(f"SELECT * FROM {name} ORDER BY id").collect()]
    desc = [
        [r[0], r[1], r[2]]
        for r in spark.sql(f"DESCRIBE TABLE EXTENDED {name}").collect()
        if r[0] and r[0] not in ("", "# Detailed Table Information") and r[0] in ("Table Properties", "Provider")
    ]
    return {"columns": cols, "rows": rows, "describe": desc}


def run(spark: SparkSession, out: str) -> None:
    root = os.path.join(out, "defaults")
    os.makedirs(root)
    cases: list[dict] = []
    n = [0]

    def case(name: str, create: str, steps: list[str]) -> None:
        n[0] += 1
        t = f"c{n[0]}"
        path = os.path.join(root, t)
        sub = {"T": t, "PATH": path}
        record: dict = {"case": name, "table": t, "steps": []}
        for i, sql in enumerate([create, *steps]):
            sql = sql.format(**sub)
            before = len(log_actions(path)) if os.path.isdir(os.path.join(path, "_delta_log")) else 0
            entry: dict = {"sql": sql.replace(path, "<path>")}
            try:
                if sql.startswith("DF:"):
                    # ``DF:<mode>:<select>``: a DataFrame write of the select to the table's path.
                    _, mode, select = sql.split(":", 2)
                    spark.sql(select).write.format("delta").mode(mode).save(path)
                else:
                    spark.sql(sql).collect()
                entry["error"] = None
            except Exception as e:  # the oracle's error is the record
                entry["error"] = oracle_error(e, path)
            if os.path.isdir(os.path.join(path, "_delta_log")):
                entry["commits"] = log_actions(path)[before:]
            try:
                entry["after"] = state(spark, t)
            except Exception as e:
                entry["read_error"] = oracle_error(e, path)
            if i == 0:
                record["create"] = entry
            else:
                record["steps"].append(entry)
        cases.append(record)

    def mk(cols: str, props: str = FEATURE, extra: str = "") -> str:
        return f"CREATE TABLE {{T}} ({cols}) USING delta {extra} {props} LOCATION '{{PATH}}'"

    # CREATE TABLE with defaults, with and without the table feature.
    case("create_default_no_feature", mk("id BIGINT, v INT DEFAULT 5", props=""), [])
    case("create_default_feature_prop", mk("id BIGINT, v INT DEFAULT 5"), [])
    case(
        "create_default_types",
        mk(
            "id BIGINT, i INT DEFAULT 1 + 2, s STRING DEFAULT concat('a', 'b'), d DECIMAL(5,2) DEFAULT 1.5, "
            "dt DATE DEFAULT DATE'2020-01-02', ts TIMESTAMP DEFAULT TIMESTAMP'2020-01-02 03:04:05', "
            "b BOOLEAN DEFAULT true, a ARRAY<INT> DEFAULT array(1, 2), st STRUCT<x: INT, y: STRING> DEFAULT "
            "named_struct('x', 1, 'y', 'u'), m MAP<STRING, INT> DEFAULT map('k', 1), n INT DEFAULT NULL, "
            "q STRING DEFAULT 'it''s'"
        ),
        [
            "INSERT INTO {T} (id) VALUES (1)",
            "INSERT INTO {T} VALUES (2, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, "
            "DEFAULT, DEFAULT, DEFAULT)",
            "INSERT INTO {T} (id, i) VALUES (3, 7)",
        ],
    )
    case(
        "create_default_partition_and_not_null",
        mk("id BIGINT, nn INT NOT NULL DEFAULT 9, p STRING DEFAULT 'x'", extra="PARTITIONED BY (p)"),
        ["INSERT INTO {T} (id) VALUES (1)", "INSERT INTO {T} (id, nn) VALUES (2, NULL)"],
    )
    case(
        "create_default_column_mapping",
        mk(
            "id BIGINT, v INT DEFAULT 5",
            props="TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported', "
            "'delta.columnMapping.mode' = 'name')",
        ),
        ["INSERT INTO {T} (id) VALUES (1)", "ALTER TABLE {T} RENAME COLUMN v TO w"],
    )
    # Invalid defaults at CREATE.
    for label, col in [
        ("non_constant_rand", "v DOUBLE DEFAULT rand()"),
        ("non_constant_column_ref", "v INT DEFAULT id"),
        ("non_constant_subquery", "v INT DEFAULT (SELECT 1)"),
        ("type_mismatch", "v INT DEFAULT 'abc'"),
        ("unresolved_function", "v INT DEFAULT nosuchfn(1)"),
        ("overflow_literal", "v TINYINT DEFAULT 1000"),
        ("current_timestamp", "v TIMESTAMP DEFAULT current_timestamp()"),
        ("current_date", "v DATE DEFAULT current_date()"),
        ("aggregate", "v BIGINT DEFAULT count(1)"),
        ("nondeterministic_uuid", "v STRING DEFAULT uuid()"),
        ("div_by_zero", "v INT DEFAULT 1 / 0"),
    ]:
        case(f"create_invalid_{label}", mk(f"id BIGINT, {col}"), ["INSERT INTO {T} (id) VALUES (1)"])
    # ALTER ... SET / DROP DEFAULT.
    base = "id BIGINT, v INT DEFAULT 5, w STRING"
    case(
        "alter_set_drop_default",
        mk(base),
        [
            "INSERT INTO {T} (id) VALUES (1)",
            "ALTER TABLE {T} ALTER COLUMN w SET DEFAULT 'dw'",
            "INSERT INTO {T} (id) VALUES (2)",
            "ALTER TABLE {T} ALTER COLUMN v SET DEFAULT 6",
            "INSERT INTO {T} (id) VALUES (3)",
            "ALTER TABLE {T} ALTER COLUMN v DROP DEFAULT",
            "INSERT INTO {T} (id) VALUES (4)",
            "ALTER TABLE {T} ALTER COLUMN v DROP DEFAULT",
            "ALTER TABLE {T} ALTER COLUMN w SET DEFAULT rand()",
            "ALTER TABLE {T} ALTER COLUMN w SET DEFAULT 1",
            "ALTER TABLE {T} ALTER COLUMN w SET DEFAULT NULL",
            "ALTER TABLE {T} ALTER COLUMN nosuch SET DEFAULT 1",
            "ALTER TABLE {T} ALTER COLUMN id SET DEFAULT 1",
        ],
    )
    case(
        "alter_set_default_no_feature",
        "CREATE TABLE {T} (id BIGINT, v INT) USING delta LOCATION '{PATH}'",
        [
            "ALTER TABLE {T} ALTER COLUMN v SET DEFAULT 6",
            "ALTER TABLE {T} SET TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
            "ALTER TABLE {T} ALTER COLUMN v SET DEFAULT 6",
            "INSERT INTO {T} (id) VALUES (1)",
            "ALTER TABLE {T} ALTER COLUMN v DROP DEFAULT",
        ],
    )
    case(
        "alter_set_default_nested_and_alt_syntax",
        mk("id BIGINT, s STRUCT<x: INT, y: STRING>, v INT"),
        [
            "ALTER TABLE {T} ALTER COLUMN s.x SET DEFAULT 1",
            "ALTER TABLE {T} ALTER COLUMN v SET DEFAULT 1 + 1",
            "ALTER TABLE {T} CHANGE COLUMN v v INT DEFAULT 3",
            "ALTER TABLE {T} REPLACE COLUMNS (id BIGINT, v INT DEFAULT 4)",
        ],
    )
    # ADD COLUMN with DEFAULT, over existing rows.
    case(
        "add_column_default",
        mk("id BIGINT, v INT"),
        [
            "INSERT INTO {T} VALUES (1, 1)",
            "ALTER TABLE {T} ADD COLUMN w INT DEFAULT 7",
            "SELECT 1",
            "INSERT INTO {T} (id) VALUES (2)",
            "ALTER TABLE {T} ADD COLUMNS (x STRING DEFAULT 'xs', y INT)",
            "INSERT INTO {T} (id) VALUES (3)",
            "ALTER TABLE {T} ADD COLUMN z INT NOT NULL DEFAULT 0",
            "ALTER TABLE {T} ADD COLUMN r DOUBLE DEFAULT rand()",
            "ALTER TABLE {T} ADD COLUMN s STRUCT<a: INT DEFAULT 1>",
        ],
    )
    case(
        "add_column_default_no_feature",
        "CREATE TABLE {T} (id BIGINT, v INT) USING delta LOCATION '{PATH}'",
        ["INSERT INTO {T} VALUES (1, 1)", "ALTER TABLE {T} ADD COLUMN w INT DEFAULT 7"],
    )
    # INSERT forms, UPDATE and MERGE.
    case(
        "insert_forms",
        mk("id BIGINT, v INT DEFAULT 5, w STRING DEFAULT 'dw', z INT"),
        [
            "INSERT INTO {T} (id) VALUES (1)",
            "INSERT INTO {T} VALUES (2, DEFAULT, DEFAULT, DEFAULT)",
            "INSERT INTO {T} (id, w) VALUES (3, DEFAULT)",
            "INSERT INTO {T} (v, id) VALUES (DEFAULT, 4)",
            "INSERT INTO {T} SELECT 5, DEFAULT, DEFAULT, DEFAULT",
            "INSERT INTO {T} (id) SELECT 6",
            "INSERT INTO {T} VALUES (7, 1)",
            "INSERT INTO {T} VALUES (8, 1, 'a', 2, 3)",
            "INSERT INTO {T} VALUES (9, DEFAULT + 1, 'a', 1)",
            "INSERT INTO {T} (id) VALUES (10), (11)",
            "INSERT OVERWRITE {T} SELECT 12, DEFAULT, DEFAULT, 1",
            "INSERT INTO {T} REPLACE WHERE id = 12 SELECT 12, 1, 'r', 1",
        ],
    )
    case(
        "update_and_merge",
        mk("id BIGINT, v INT DEFAULT 5, w STRING DEFAULT 'dw'"),
        [
            "INSERT INTO {T} VALUES (1, 1, 'a'), (2, 2, 'b')",
            "UPDATE {T} SET v = DEFAULT WHERE id = 1",
            "UPDATE {T} SET v = DEFAULT, w = DEFAULT",
            "MERGE INTO {T} t USING (SELECT 3 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
            "MERGE INTO {T} t USING (SELECT 4 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) "
            "VALUES (s.id, DEFAULT)",
            "MERGE INTO {T} t USING (SELECT 4 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = DEFAULT",
            "MERGE INTO {T} t USING (SELECT 5 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
        ],
    )
    case(
        "dataframe_append_omitting_column",
        mk("id BIGINT, v INT DEFAULT 5"),
        ["INSERT INTO {T} SELECT 1 AS id", "INSERT INTO {T} SELECT 2 AS id, CAST(NULL AS INT) AS v"],
    )
    # Writes by path, DataFrame appends, defaults changed behind a reader, and rules beyond the first oracle.
    case(
        "path_writes",
        mk("id BIGINT, v INT DEFAULT 5, w STRING DEFAULT 'dw'"),
        [
            "INSERT INTO delta.`{PATH}` (id) VALUES (1)",
            "INSERT INTO delta.`{PATH}` VALUES (2, DEFAULT, DEFAULT)",
            "INSERT INTO delta.`{PATH}` VALUES (3, 3, 'c')",
            "UPDATE delta.`{PATH}` SET v = DEFAULT WHERE id = 3",
            "MERGE INTO delta.`{PATH}` t USING (SELECT 4 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN "
            "INSERT (id) VALUES (s.id)",
        ],
    )
    case(
        "dataframe_append_defaults",
        mk("id BIGINT, v INT DEFAULT 5"),
        [
            "DF:append:SELECT CAST(1 AS BIGINT) AS id",
            "DF:append:SELECT CAST(2 AS BIGINT) AS id, CAST(NULL AS INT) AS v",
            "DF:overwrite:SELECT CAST(3 AS BIGINT) AS id",
        ],
    )
    case(
        "default_changed_in_log",
        mk("id BIGINT, v INT DEFAULT 5"),
        [
            "INSERT INTO {T} (id) VALUES (1)",
            "ALTER TABLE {T} ALTER COLUMN v SET DEFAULT 9",
            "INSERT INTO {T} (id) VALUES (2)",
            "ALTER TABLE {T} ALTER COLUMN v DROP DEFAULT",
            "INSERT INTO {T} (id) VALUES (3)",
        ],
    )
    case(
        "create_default_folded_cast",
        mk("id BIGINT, t TINYINT DEFAULT CAST('1' AS TINYINT)"),
        ["INSERT INTO {T} (id) VALUES (1)"],
    )
    case("create_default_folded_sum", mk("id BIGINT, t TINYINT DEFAULT 1 + 1"), ["INSERT INTO {T} (id) VALUES (1)"])
    case(
        "create_feature_enabled",
        mk("id BIGINT, v INT DEFAULT 5", props="TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'enabled')"),
        ["INSERT INTO {T} (id) VALUES (1)"],
    )
    # Defaults on tables that were not created with the feature, and a default dropped via CREATE OR REPLACE.
    case(
        "replace_table_defaults",
        mk("id BIGINT, v INT DEFAULT 5"),
        [
            "INSERT INTO {T} (id) VALUES (1)",
            "CREATE OR REPLACE TABLE {T} (id BIGINT, v INT) USING delta LOCATION '{PATH}'",
            "INSERT INTO {T} (id) VALUES (2)",
        ],
    )
    # CHECK constraints, generated and identity columns: accepted by delta-spark, protocol effect recorded.
    plain = "CREATE TABLE {T} (id BIGINT, v INT) USING delta LOCATION '{PATH}'"
    case(
        "add_check_constraint",
        plain,
        [
            "INSERT INTO {T} VALUES (1, 1)",
            "ALTER TABLE {T} ADD CONSTRAINT pos CHECK (v > 0)",
            "INSERT INTO {T} VALUES (2, -1)",
            "ALTER TABLE {T} ADD CONSTRAINT neg CHECK (v < 0)",
            "ALTER TABLE {T} DROP CONSTRAINT pos",
            "ALTER TABLE {T} DROP CONSTRAINT nosuch",
            "ALTER TABLE {T} DROP CONSTRAINT IF EXISTS nosuch",
            "ALTER TABLE {T} ADD CONSTRAINT pk PRIMARY KEY (id)",
            "ALTER TABLE {T} ADD CONSTRAINT u UNIQUE (id)",
        ],
    )
    case(
        "create_with_check",
        "CREATE TABLE {T} (id BIGINT, v INT, CONSTRAINT pos CHECK (v > 0)) USING delta LOCATION '{PATH}'",
        ["INSERT INTO {T} VALUES (1, 1)", "INSERT INTO {T} VALUES (2, -1)"],
    )
    case(
        "create_generated_column",
        "CREATE TABLE {T} (id BIGINT, v INT, g INT GENERATED ALWAYS AS (v + 1)) USING delta LOCATION '{PATH}'",
        ["INSERT INTO {T} (id, v) VALUES (1, 1)", "INSERT INTO {T} VALUES (2, 2, 99)"],
    )
    case(
        "add_generated_column",
        plain,
        ["ALTER TABLE {T} ADD COLUMN g INT GENERATED ALWAYS AS (v + 1)"],
    )
    case(
        "create_identity_always",
        "CREATE TABLE {T} (id BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING delta LOCATION '{PATH}'",
        ["INSERT INTO {T} (v) VALUES (1)", "INSERT INTO {T} (id, v) VALUES (5, 1)"],
    )
    case(
        "create_identity_by_default",
        "CREATE TABLE {T} (id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 5), v INT) "
        "USING delta LOCATION '{PATH}'",
        ["INSERT INTO {T} (v) VALUES (1)", "INSERT INTO {T} (id, v) VALUES (5, 1)"],
    )
    case(
        "add_identity_column",
        plain,
        ["ALTER TABLE {T} ADD COLUMN i BIGINT GENERATED ALWAYS AS IDENTITY"],
    )
    # Defaults and generated/identity/check on one table (what the feature set looks like together).
    case(
        "default_and_check_together",
        mk("id BIGINT, v INT DEFAULT 5"),
        ["ALTER TABLE {T} ADD CONSTRAINT pos CHECK (v > 0)", "INSERT INTO {T} (id) VALUES (1)"],
    )
    with open(os.path.join(out, "DEFAULTS.json"), "w") as f:
        json.dump(
            {
                "format_version": FORMAT_VERSION,
                "generator": "tests/scripts/gen_delta_defaults_goldens.py",
                "spark": spark.version,
                "delta_spark": "4.4.1",
                "cases": cases,
            },
            f,
            indent=1,
            sort_keys=True,
            default=str,
        )
        f.write("\n")


if __name__ == "__main__":
    s = session()
    run(s, sys.argv[1])
    s.stop()
