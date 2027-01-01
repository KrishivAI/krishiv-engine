# SPDX-License-Identifier: Apache-2.0
"""Records what Spark leaves in a Hudi table after each write of a list of cases.

    spark-submit --packages org.apache.hudi:hudi-spark4.1-bundle_2.13:1.2.1 \
        gen_hudi_writes.py <folder> <answers.jsonl> <shard> <shards>
    python gen_hudi_writes.py <WRITES.json> <answers.jsonl>...
    spark-submit .. gen_hudi_writes.py read-back <folder> <WRITES.json>

Spark needs the Kryo serializer and Hudi's session extension and catalog (docs of Hudi 1.2.1, "Spark Quick
Start"). Each case is saved as it is done: when the JVM dies, start the first command again. The second one joins
the shards. `crates/krishiv-session/tests/hudi_writes.rs` makes the same writes and compares the rows.

A step is a DataFrame write (`save`) or a statement (`sql`), where `{t}` is the table: here a catalog table
over the folder, in Krishiv the folder itself.

The third command has Spark read the tables that Krishiv wrote (the test keeps them with `KRISHIV_HUDI_KEEP=<folder>`),
compare their rows with its own, and write one more row into each. It changes the tables, so it runs once per folder.
"""

import json
import re
import shutil
import sys
from collections import Counter
from pathlib import Path
from typing import Any

KEY = "hoodie.datasource.write.recordkey.field"
PARTITION = "hoodie.datasource.write.partitionpath.field"
ORDERING = "hoodie.table.ordering.fields"
OPERATION = "hoodie.datasource.write.operation"
TYPE = "hoodie.datasource.write.table.type"
HIVE_STYLE = "hoodie.datasource.write.hive_style_partitioning"
KINDS = {"cow": "COPY_ON_WRITE", "mor": "MERGE_ON_READ"}

COLUMNS = "id INT, name STRING, price DOUBLE, ts BIGINT, dt STRING"
FIRST = "(1, 'a', 1.5D, 10L, 'x'), (2, 'b', 2.5D, 10L, 'x'), (3, 'c', CAST(NULL AS DOUBLE), 10L, 'y')"
NEXT = "(2, 'b2', 20.0D, 11L, 'x'), (4, 'd', 4.5D, 11L, 'z')"
SECOND_ONE = "(1, 'a2', 9.0D, 11L, 'x')"
OLDER = "(1, 'late', 9.0D, 5L, 'x'), (3, 'c3', 3.5D, 12L, 'y')"
TWICE = "(7, 'one', 1.0D, 20L, 'x'), (7, 'two', 2.0D, 22L, 'x'), (7, 'three', 3.0D, 21L, 'x')"

Step = dict[str, Any]


def rows(values: str) -> str:
    """A query for `values` in the columns all cases use."""
    names = ", ".join(c.split()[0] for c in COLUMNS.split(", "))
    return f"SELECT * FROM VALUES {values} AS v({names})"


def save(values: str, mode: str = "append", **options: str) -> Step:
    return {"save": {"mode": mode, "query": rows(values), "options": options}}


def sql(text: str) -> Step:
    return {"sql": text}


def cases() -> dict[str, dict[str, Any]]:
    """Each case: the options of all its saves, and its steps."""
    out: dict[str, dict[str, Any]] = {}
    layouts = {
        "plain": {KEY: "id"},
        "ordered": {KEY: "id", ORDERING: "ts"},
        "partitioned": {KEY: "id", PARTITION: "dt", ORDERING: "ts"},
        "hive_two_keys": {KEY: "id,name", PARTITION: "dt", HIVE_STYLE: "true"},
        "keyless": {PARTITION: "dt"},
    }
    second = [save(FIRST), save(SECOND_ONE, **{OPERATION: "insert"})]
    saves = {
        "upsert": [save(FIRST), save(NEXT), save(OLDER)],
        "same_key_twice": [save(FIRST), save(TWICE)],
        "insert": [save(FIRST, **{OPERATION: "insert"}), save(NEXT, **{OPERATION: "insert"})],
        "bulk_insert": [save(FIRST, **{OPERATION: "bulk_insert"}), save(NEXT, **{OPERATION: "bulk_insert"})],
        "overwrite": [save(FIRST), save(NEXT, "overwrite"), save(FIRST)],
        "insert_overwrite": [save(FIRST), save(NEXT, **{OPERATION: "insert_overwrite"})],
        "insert_overwrite_table": [save(FIRST), save(NEXT, **{OPERATION: "insert_overwrite_table"})],
        "delete": [save(FIRST), save(NEXT, **{OPERATION: "delete"}), save(NEXT)],
        "modes": [save(FIRST, "errorifexists"), save(NEXT, "errorifexists"), save(NEXT, "ignore")],
        "nothing": [save(FIRST), {"save": {"mode": "append", "query": rows(NEXT) + " WHERE false", "options": {}}}],
        # Two rows with one key, of which the condition holds for one.
        "delete_one_of_two": [*second, sql("DELETE FROM {t} WHERE name = 'a2'")],
        "update_one_of_two": [*second, sql("UPDATE {t} SET price = 100D WHERE name = 'a2'")],
        "merge_one_of_two": [
            *second,
            sql(
                "MERGE INTO {t} t USING (" + rows("(1, 'new', 7D, 50L, 'x')") + ") s "
                "ON t.id = s.id AND t.name = 'a2' WHEN MATCHED THEN UPDATE SET *"
            ),
        ],
    }
    statements = {
        "sql_update": [
            "UPDATE {t} SET price = price + 1, name = concat(name, '!') WHERE id >= 2",
            "UPDATE {t} SET name = 'same'",
            "UPDATE {t} SET name = 'none' WHERE id = 99",
        ],
        "sql_delete": ["DELETE FROM {t} WHERE id = 2", "DELETE FROM {t} WHERE price IS NULL", "DELETE FROM {t}"],
        "sql_merge": [
            "MERGE INTO {t} t USING (" + rows(NEXT + ", (3, 'gone', 0D, 13L, 'y')") + ") s ON t.id = s.id "
            "WHEN MATCHED AND s.name = 'gone' THEN DELETE "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "MERGE INTO {t} t USING (" + rows(OLDER) + ") s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET name = s.name, ts = s.ts",
        ],
        "sql_merge_update": [
            "MERGE INTO {t} t USING (" + rows(NEXT + ", (5, 'e', 5D, 13L, 'y')") + ") s ON t.id = s.id "
            "WHEN MATCHED AND s.id = 2 THEN UPDATE SET price = t.price + s.price, ts = s.ts "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "MERGE INTO {t} t USING (" + rows(OLDER) + ") s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET name = s.name, ts = s.ts",
        ],
        # Several source rows for one row, for a new row, and for both.
        "sql_merge_twice": [
            "MERGE INTO {t} t USING (" + rows(TWICE.replace("(7,", "(1,")) + ") s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET *",
            "MERGE INTO {t} t USING (" + rows(TWICE) + ") s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
            "MERGE INTO {t} t USING (" + rows(TWICE.replace("(7,", "(8,") + ", (2, 'b3', 1D, 30L, 'x')") + ") s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        ],
        "sql_merge_delete": [
            "MERGE INTO {t} t USING (" + rows("(2, 'z', 9D, 40L, 'x')") + ") s ON t.id = s.id AND t.ts = 10 "
            "WHEN MATCHED THEN DELETE",
            "MERGE INTO {t} t USING (" + rows("(1, 'z', 9D, 5L, 'x')") + ") s ON t.id = s.id WHEN MATCHED THEN DELETE",
        ],
        "sql_insert": ["INSERT INTO {t} " + rows(NEXT), "INSERT OVERWRITE {t} " + rows(FIRST)],
        # A new row whose key a row has that the condition leaves out.
        "sql_merge_taken_key": [
            "MERGE INTO {t} t USING (" + rows("(1, 'new', 7D, 50L, 'x'), (6, 'f', 6D, 50L, 'x')") + ") s "
            "ON t.id = s.id AND t.name = 'none' WHEN NOT MATCHED THEN INSERT *",
            "MERGE INTO {t} t USING (" + rows("(2, 'new', 7D, 60L, 'x')") + ") s "
            "ON t.id = s.id AND t.name = 'none' WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        ],
    }
    # What the layout makes no difference to is left to the first and the third.
    merges = {"sql_merge", "sql_merge_update", "sql_merge_twice", "sql_merge_delete", "sql_merge_taken_key"}
    one_of_two = {"delete_one_of_two", "update_one_of_two", "merge_one_of_two"}
    some = {"upsert", "same_key_twice", "delete", "sql_update", "sql_delete"}
    keyless = {"upsert", "overwrite", "insert_overwrite", "sql_insert", "sql_update", "sql_delete"} | merges
    chosen = {"ordered": some | merges | one_of_two, "hive_two_keys": some | {"sql_merge"}, "keyless": keyless}
    for kind, table_type in KINDS.items():
        for layout, options in layouts.items():
            common = {"hoodie.table.name": "t", TYPE: table_type, **options}
            wanted = chosen.get(layout, {*saves, *statements})
            for name, steps in saves.items():
                if name not in wanted:
                    continue
                out[f"{kind}_{layout}_{name}"] = {"options": common, "steps": steps}
            for name, texts in statements.items():
                if name not in wanted:
                    continue
                steps = [save(FIRST), save(NEXT), *map(sql, texts)]
                out[f"{kind}_{layout}_{name}"] = {"options": common, "steps": steps}
    return out | catalog_cases()


def catalog_cases() -> dict[str, dict[str, Any]]:
    """Cases whose table a statement makes, where `{p}` is its folder."""
    create = f"CREATE TABLE {{t}} ({COLUMNS}) USING hudi"
    keys = "primaryKey = 'id', orderingFields = 'ts'"
    query = rows(NEXT).replace("SELECT *", "SELECT id, name, price, ts")
    return {
        name: {"options": options, "catalog": True, "steps": [*map(sql, texts)]}
        for name, options, texts in [
            (
                "ddl_cow",
                {KEY: "id"},
                [
                    f"{create} TBLPROPERTIES ({keys}) LOCATION '{{p}}'",
                    "INSERT INTO {t} " + rows(FIRST),
                    "INSERT INTO {t} " + rows(NEXT),
                    "UPDATE {t} SET ts = ts + 1 WHERE id = 4",
                    "INSERT OVERWRITE {t} " + rows(OLDER),
                    "INSERT INTO {t} (name, id) VALUES ('listed', 50)",
                ],
            ),
            (
                "ddl_mor_partitioned",
                {KEY: "id"},
                [
                    f"{create} PARTITIONED BY (dt) TBLPROPERTIES (type = 'mor', {keys}) LOCATION '{{p}}'",
                    "INSERT INTO {t} " + rows(FIRST),
                    "INSERT INTO {t} PARTITION (dt = 'w') " + query,
                    "INSERT INTO {t} PARTITION (dt) " + rows(OLDER),
                    "INSERT OVERWRITE {t} PARTITION (dt = 'x') " + query,
                    "INSERT OVERWRITE {t} " + rows(NEXT),
                    "MERGE INTO {t} t USING (" + rows(FIRST) + ") s ON t.id = s.id "
                    "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *",
                ],
            ),
            (
                "ddl_keyless",
                {},
                [f"{create} LOCATION '{{p}}'", "INSERT INTO {t} " + rows(FIRST), "INSERT INTO {t} " + rows(FIRST)],
            ),
            (
                "ddl_as_select",
                {KEY: "id"},
                [
                    f"CREATE TABLE {{t}} USING hudi PARTITIONED BY (dt) TBLPROPERTIES ({keys}) LOCATION '{{p}}' AS "
                    + rows(FIRST),
                    "INSERT INTO {t} " + rows(NEXT),
                    "DELETE FROM {t} WHERE id = 1",
                ],
            ),
        ]
    }


def message(error: Exception) -> str:
    """The first line that says why, without the names of Java calls."""
    text = str(error)
    causes = re.findall(r"Caused by: (.*)", text)
    if causes:
        return causes[-1][:400]
    if "\n: " in text:
        text = text.split("\n: ", 1)[1]
    return text.split("\n", 1)[0][:400]


def rows_of(spark: Any, path: Path, keyed: bool) -> list[str]:
    table = spark.read.format("hudi").load(str(path))
    shown = table.drop("_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_file_name")
    if not keyed:
        # Made up by the writer, another one each time.
        shown = shown.drop("_hoodie_record_key")
    return sorted(shown.toJSON().collect())


def run(spark: Any, path: Path, name: str, case: dict[str, Any]) -> list[Step]:
    """The steps of `case` with the error and the rows after each."""
    steps = []
    for step in case["steps"]:
        done = dict(step)
        try:
            if "save" in step:
                s = step["save"]
                writer = spark.sql(s["query"]).write.format("hudi").mode(s["mode"])
                writer.options(**case["options"], **s["options"]).save(str(path))
            else:
                if not case.get("catalog"):
                    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING hudi LOCATION '{path}'")
                spark.sql(step["sql"].replace("{t}", name).replace("{p}", str(path)))
        except Exception as error:
            done["error"] = message(error)
        done["rows"] = rows_of(spark, path, KEY in case["options"])
        steps.append(done)
    return steps


def record(folder: Path, answers: Path, shard: int, shards: int) -> None:
    text = answers.read_text() if answers.exists() else ""
    # A run that died can leave half of its last line: that case runs again.
    lines = [line for line in text.splitlines(keepends=True) if line.endswith("\n")]
    if len("".join(lines)) != len(text):
        answers.write_text("".join(lines))
    known = {json.loads(line)["case"] for line in lines}
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("hudi writes").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    for name, case in list(cases().items())[shard::shards]:
        if name in known:
            continue
        path = folder.resolve() / name
        # Left by a run that died.
        shutil.rmtree(path, ignore_errors=True)
        steps = run(spark, path, name, case)
        with answers.open("a") as out:
            out.write(json.dumps({"case": name, **case, "steps": steps}) + "\n")
        print(name, flush=True)


def join(target: Path, answers: list[Path]) -> None:
    done = {a["case"]: a for f in answers for a in map(json.loads, f.read_text().splitlines())}
    missing = [name for name in cases() if name not in done]
    if missing:
        sys.exit(f"no answer yet: {missing}")
    target.write_text(json.dumps([done[name] for name in cases()], indent=1) + "\n")


def read_back(folder: Path, target: Path) -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("hudi read back").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    wrong = []
    done = json.loads(target.read_text())
    for case in done:
        name, keyed = case["case"], KEY in case["options"]
        path = folder.resolve() / name
        try:
            want = json.loads((folder / f"{name}.rows.json").read_text())
            got = rows_of(spark, path, keyed)
            if got != want:
                wrong.append(f"{name}:\n  Spark's own {want}\n  Krishiv's   {got}")
                continue
            # The table's own properties say what it is; a write has to repeat them.
            text = (path / ".hoodie" / "hoodie.properties").read_text()
            own = dict(line.split("=", 1) for line in text.splitlines() if "=" in line and line[0] != "#")
            options = {
                "hoodie.table.name": own["hoodie.table.name"],
                TYPE: own["hoodie.table.type"],
                KEY: own.get("hoodie.table.recordkey.fields", ""),
                PARTITION: own.get("hoodie.table.partition.fields", ""),
                ORDERING: own.get("hoodie.table.ordering.fields", ""),
                HIVE_STYLE: own.get(HIVE_STYLE, "false"),
            }
            one = spark.sql(rows("(99, 'spark', 1.0D, 99L, 'x')"))
            given = {k: v for k, v in options.items() if v}
            one.write.format("hudi").options(**given).mode("append").save(str(path))
            after = Counter(map(json.dumps, rows_of(spark, path, keyed)))
            before = Counter(map(json.dumps, want))
            if before - after or sum((after - before).values()) != 1:
                wrong.append(f"{name}: not the same rows and one more after a write by Spark")
        except Exception as error:
            wrong.append(f"{name}: {message(error)}")
        print(name, flush=True)
    print(*wrong, sep="\n")
    sys.exit(f"{len(wrong)} of {len(done)} tables differ" if wrong else 0)


if __name__ == "__main__":
    if sys.argv[1] == "read-back":
        read_back(Path(sys.argv[2]), Path(sys.argv[3]))
    elif not sys.argv[1].endswith(".json"):
        record(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    else:
        join(Path(sys.argv[1]), [Path(a) for a in sys.argv[2:]])
