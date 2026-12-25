# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL and long docstring lines)
"""Iceberg W1 golden (e) from a real Spark + Iceberg run (0.4 W1/W3, IW-4): the errors of a lost commit race.

Writes ``<out>/w1e-commit-errors.json``: a list of cases ``{name, held, other, held_result, other_result, rows,
snapshots_after_seed}``. Each race holds one statement open with a UDF that blocks until the other statement has
returned (the overlap is established and the generator fails when it did not happen), so the loser's error is the one the
JVM raises for a real conflict: serializable vs snapshot DELETE against an INSERT into the *same* partition, two UPDATE statements of
one row, a DELETE against ``rewrite_data_files``, a DELETE against ``expire_snapshots``. ``commit_retries_exhausted`` probes the
exception surface of a commit that cannot win the metadata swap: ``commit.retry.num-retries=0`` and several appenders at once.
Whether any appender loses depends on timing, so only the *set* of outcomes is recorded.

    GEN=gen_iceberg_w1e_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import re
import sys
import threading
import time

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record, new_snapshots, snapshot_ids


def record(spark, sql: str) -> dict:
    try:
        df = spark.sql(sql)
        if df.columns and sql.lstrip().upper().startswith(("SELECT", "WITH", "CALL")):
            # a Parquet byte size depends on the writer build, not on Spark's behaviour
            masked = [
                {**d, **{k: "<varies>" for k in d if k.endswith("_bytes_count")}}
                for d in (r.asDict(recursive=True) for r in df.collect())
            ]
            rows = sorted(json.dumps(d, sort_keys=True, default=str) for d in masked)
            return {"sql": sql, "ok": True, "rows": rows}
        return {"sql": sql, "ok": True}
    except Exception as e:
        err = error_record(e)
        # data-file names carry random UUIDs (and the message is cut mid-name): keep the text up to the file list
        err["message"] = re.sub(
            r"(Missing required files to delete:|missing data files:|conflicting (?:delete )?files[^:]*:)\s*\[?file:.*",
            r"\1 <files>",
            err["message"],
        )
        return {"sql": sql, "ok": False, "error": err}


def held_race(spark, out: str, name: str, props: str, seed: list[str], held: str, other: str) -> dict:
    """``held`` contains ``slow(id)``; it blocks in the scan until ``other`` has returned."""
    t = f"o.db.{name}"
    marker, release = os.path.join(out, f"{name}.started"), os.path.join(out, f"{name}.release")
    for f in (marker, release):
        if os.path.exists(f):
            os.remove(f)
    spark.sql(f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ({props})")
    for s in seed:
        spark.sql(s.format(t=t))
    before = snapshot_ids(spark, t)
    a, b = spark.newSession(), spark.newSession()

    def slow(_x):
        open(marker, "a").close()
        deadline = time.time() + 120
        while not os.path.exists(release) and time.time() < deadline:
            time.sleep(0.2)
        return True

    a.udf.register("slow", slow, "boolean")
    result: dict = {}
    th = threading.Thread(target=lambda: result.__setitem__("held_result", record(a, held.format(t=t))))
    th.start()
    deadline = time.time() + 120
    while not os.path.exists(marker):
        if time.time() > deadline or not th.is_alive():
            raise RuntimeError(f"{name}: the held statement never started scanning")
        time.sleep(0.2)
    result["other_result"] = record(b, other.format(t=t))
    overlapped = th.is_alive()
    open(release, "a").close()
    th.join()
    for f in (marker, release):
        os.remove(f)
    if not overlapped:
        raise RuntimeError(f"{name}: the other statement did not finish while the held one was running")
    result["rows"] = record(spark.newSession(), f"SELECT * FROM {t}")["rows"]
    result["snapshots_after_seed"] = new_snapshots(spark, t, before)
    return {"name": name, "held": held.format(t="<t>"), "other": other.format(t="<t>"), "props": props, **result}


def retries_exhausted(spark) -> dict:
    t = "o.db.retries_exhausted"
    spark.sql(
        f"CREATE TABLE {t} (id INT) USING iceberg TBLPROPERTIES ('commit.retry.num-retries'='0','commit.retry.min-wait-ms'='1')"
    )
    outcomes: list[dict] = []
    lock = threading.Lock()
    sessions = [spark.newSession() for _ in range(4)]

    def work(i):
        for j in range(15):
            r = record(sessions[i], f"INSERT INTO {t} VALUES ({i * 100 + j})")
            with lock:
                outcomes.append(r)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    # which version loses is timing: record the error shape, not the version number
    errors = sorted(
        {
            json.dumps(
                {
                    **o["error"],
                    "message": re.sub(
                        r"v\d+\.metadata",
                        "v<n>.metadata",
                        re.sub(r"Version \d+ ", "Version <n> ", o["error"]["message"]),
                    ).replace(t.split(".")[-1], "<t>"),
                },
                sort_keys=True,
            )
            for o in outcomes
            if not o["ok"]
        }
    )
    rows = record(spark.newSession(), f"SELECT count(*) AS n FROM {t}")["rows"]
    if all(o["ok"] for o in outcomes):
        raise RuntimeError("commit_retries_exhausted: the appenders never collided; rerun on a busier host")
    return {
        "name": "commit_retries_exhausted",
        "props": "commit.retry.num-retries=0",
        "attempts": len(outcomes),
        "all_succeeded_are_committed": sum(1 for o in outcomes if o["ok"]) == int(json.loads(rows[0])["n"]),
        "some_lost": any(not o["ok"] for o in outcomes),
        "distinct_errors": [json.loads(e) for e in errors],
    }


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-w1e-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    seed = ["INSERT INTO {t} VALUES (1,'a','x'),(2,'a','y'),(3,'b','z')"]
    cow = "'write.delete.mode'='copy-on-write','write.update.mode'='copy-on-write'"
    cases = []
    for iso in ("serializable", "snapshot"):
        cases.append(
            held_race(
                spark,
                out,
                f"delete_{iso}_vs_same_partition_insert",
                f"{cow},'write.delete.isolation-level'='{iso}'",
                seed,
                "DELETE FROM {t} WHERE p = 'a' AND slow(id)",
                "INSERT INTO {t} VALUES (4,'a','n')",
            )
        )
    for iso in ("serializable", "snapshot"):
        cases.append(
            held_race(
                spark,
                out,
                f"update_{iso}_vs_update_same_row",
                f"{cow},'write.update.isolation-level'='{iso}'",
                seed,
                "UPDATE {t} SET v = 'held' WHERE id = 1 AND slow(id)",
                "UPDATE {t} SET v = 'other' WHERE id = 1",
            )
        )
    cases.append(
        held_race(
            spark,
            out,
            "delete_vs_rewrite_data_files",
            cow,
            [*seed, "INSERT INTO {t} VALUES (5,'a','w')"],
            "DELETE FROM {t} WHERE p = 'a' AND slow(id)",
            "CALL o.system.rewrite_data_files(table => 'db.delete_vs_rewrite_data_files', options => map('min-input-files','2'))",
        )
    )
    cases.append(
        held_race(
            spark,
            out,
            "delete_vs_expire_snapshots",
            cow,
            [*seed, "INSERT INTO {t} VALUES (5,'b','w')"],
            "DELETE FROM {t} WHERE p = 'a' AND slow(id)",
            "CALL o.system.expire_snapshots(table => 'db.delete_vs_expire_snapshots', older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)",
        )
    )
    cases.append(retries_exhausted(spark))
    with open(os.path.join(out, "w1e-commit-errors.json"), "w") as f:
        f.write(
            json.dumps(cases, indent=2, sort_keys=True)
            .replace(os.path.join(out, "wh"), "<warehouse>")
            .replace(out, "<out>")
            + "\n"
        )
    spark.stop()


if __name__ == "__main__":
    main()
