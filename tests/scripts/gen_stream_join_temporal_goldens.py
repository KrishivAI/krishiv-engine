# SPDX-License-Identifier: Apache-2.0
"""Capture what Spark does with an event-time temporal join and a LOOKUP hint (0.4 row S18, step 0) from a real run.

Output: tests/spark-golden/stream-join-temporal/spark-<ver>.json. Every value in it is observed from the run.

Spark 4.x has neither join. Krishiv keeps Spark's behaviour for both surfaces unless an experimental flag is set, so
the goldens record what Spark does today:
- `cases`: `FOR SYSTEM_TIME AS OF <expr>` (and its `TIMESTAMP AS OF` spelling) on a join's right side, in batch and
  with a streaming left side. Per case: the result rows, or the error (condition, SQLSTATE, parameters, first line).
- `lookup_hint`: `/*+ LOOKUP(r) */` (and two other spellings) on a batch join and on a stream-static join. Per case:
  the hint warnings the JVM logged, the join node of the optimized plan, and the rows (the streaming query runs once
  with `trigger(availableNow=True)` into a memory sink).

Usage (inside the pinned apache/spark image, see the README next to the output):
  python3 tests/scripts/gen_stream_join_temporal_goldens.py --version 4.2.0
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "stream-join-temporal"
FORMAT_VERSION = 1
SCHEMA_L = "k STRING, t TIMESTAMP, v STRING"
SCHEMA_R = "k STRING, t TIMESTAMP, w STRING"
LEFT = [
    {"k": "a", "t": "2026-01-01 00:00:10", "v": "l1"},
    {"k": "b", "t": "2026-01-01 00:00:20", "v": "l2"},
]
RIGHT = [
    {"k": "a", "t": "2026-01-01 00:00:05", "w": "r1"},
    {"k": "a", "t": "2026-01-01 00:00:15", "w": "r2"},
    {"k": "b", "t": "2026-01-01 00:00:30", "w": "r3"},
]
SCRUB = [(re.compile(r"#\d+L?"), "#N"), (re.compile(r"file:/\S+"), "<path>")]

# (id, right-side relation text, mode). `r` is a temp view over JSON, `rt` a parquet table in the session catalog.
CASES = [
    ("system_time_col", "r FOR SYSTEM_TIME AS OF l.t", "batch"),
    ("timestamp_col", "r TIMESTAMP AS OF l.t", "batch"),
    ("system_time_const_view", "r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12'", "batch"),
    ("system_time_const_table", "rt FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12'", "batch"),
    ("system_time_col_table", "rt FOR SYSTEM_TIME AS OF l.t", "batch"),
    ("system_time_proctime", "r FOR SYSTEM_TIME AS OF current_timestamp()", "batch"),
    ("system_time_col_stream", "r FOR SYSTEM_TIME AS OF l.t", "stream"),
    ("system_time_col_table_stream", "rt FOR SYSTEM_TIME AS OF l.t", "stream"),
]
HINTS = [
    ("lookup", "/*+ LOOKUP(r) */"),
    ("lookup_args", "/*+ LOOKUP(r, 'async', 100) */"),
    ("lookup_kv_args", "/*+ LOOKUP('table'='r') */"),
    ("lookup_and_broadcast", "/*+ LOOKUP(r), BROADCAST(r) */"),
]


def scrub(text: str) -> str:
    for pat, rep in SCRUB:
        text = pat.sub(rep, text)
    return text


def error_of(exc: BaseException) -> dict:
    get = lambda name: getattr(exc, name)() if hasattr(exc, name) else None  # noqa: E731
    params = get("getMessageParameters")
    return {
        "condition": get("getCondition") or get("getErrorClass"),
        "sqlstate": get("getSqlState"),
        "parameters": {k: scrub(v) for k, v in sorted(params.items())} if params else None,
        "message": scrub(str(exc).strip().splitlines()[0]) if str(exc).strip() else "",
    }


def rows(df) -> list[list]:
    return sorted([[None if x is None else str(x) for x in r] for r in df.collect()])


def join_node(plan: str) -> list[str]:
    """The lines of `plan` from its first join (or the root) down, scrubbed."""
    lines = plan.splitlines()
    first = next((i for i, ln in enumerate(lines) if "Join" in ln), 0)
    return [scrub(ln) for ln in lines[first:]]


class JvmLog:
    """The JVM inherits fd 2 when it starts: point it at a file so the hint warnings can be read back."""

    def __init__(self, path: pathlib.Path):
        self.path = path
        self.fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
        self.saved = os.dup(2)
        os.dup2(self.fd, 2)

    def mark(self) -> int:
        sys.stderr.flush()
        return self.path.stat().st_size

    def hint_lines(self, since: int) -> list[str]:
        with self.path.open("rb") as f:
            f.seek(since)
            text = f.read().decode("utf-8", "replace")
        # The log4j layout starts with a timestamp: keep the level, logger and message.
        out = []
        for ln in text.splitlines():
            if "hint" in ln.lower():
                m = re.search(r"\b(WARN|INFO|ERROR)\b\s+(.*)$", ln)
                out.append(scrub(m.group(0) if m else ln))
        return out

    def restore(self) -> None:
        os.dup2(self.saved, 2)


def write_json(path: pathlib.Path, data: list[dict]) -> None:
    path.mkdir(parents=True, exist_ok=True)
    (path / "part-0.json").write_text("".join(json.dumps(d) + "\n" for d in data))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    args = ap.parse_args()

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="s18-goldens-"))
    log = JvmLog(tmp / "jvm.log")
    from pyspark.errors import PySparkException
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp / "wh"))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    if spark.version != args.version:
        log.restore()
        print(f"Spark {spark.version} running, {args.version} asked for", file=sys.stderr)
        return 2

    write_json(tmp / "l", LEFT)
    write_json(tmp / "r", RIGHT)
    spark.read.schema(SCHEMA_L).json(str(tmp / "l")).createOrReplaceTempView("l")
    spark.read.schema(SCHEMA_R).json(str(tmp / "r")).createOrReplaceTempView("r")
    spark.read.schema(SCHEMA_R).json(str(tmp / "r")).write.format("parquet").saveAsTable("rt")
    spark.readStream.schema(SCHEMA_L).json(str(tmp / "l")).createOrReplaceTempView("ls")

    def run(sql: str, mode: str, name: str) -> dict:
        try:
            df = spark.sql(sql)
            if mode == "batch":
                return {"rows": rows(df), "plan": join_node(df._jdf.queryExecution().optimizedPlan().toString())}
            q = (
                df.writeStream.format("memory")
                .queryName(name)
                .option("checkpointLocation", str(tmp / "ck" / name))
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
            plan = q._jsq.streamingQuery().lastExecution().optimizedPlan().toString()
            return {"rows": rows(spark.table(name)), "plan": join_node(plan)}
        except PySparkException as exc:  # every Spark failure is a golden; anything else is a generator bug
            return {"error": error_of(exc)}

    cases = []
    for cid, right, mode in CASES:
        left = "ls" if mode == "stream" else "l"
        sql = f"SELECT l.k, l.t, l.v, r.t AS rt, r.w FROM {left} AS l JOIN {right} AS r ON l.k = r.k"
        cases.append({"id": cid, "mode": mode, "sql": sql, **run(sql, mode, cid)})

    hints = []
    for hid, hint in HINTS:
        for mode in ("batch", "stream"):
            left = "ls" if mode == "stream" else "l"
            sql = f"SELECT {hint} l.k, l.v, r.w FROM {left} AS l JOIN r ON l.k = r.k"
            since = log.mark()
            res = run(sql, mode, f"hint_{hid}_{mode}")
            hints.append({"id": hid, "mode": mode, "sql": sql, "warnings": log.hint_lines(since), **res})

    spark.stop()
    log.restore()
    out = {
        "format_version": FORMAT_VERSION,
        "spark_version": spark.version,
        "session": {"timeZone": "UTC", "master": "local[2]", "shufflePartitions": 2},
        "left": LEFT,
        "right": RIGHT,
        "cases": cases,
        "lookup_hint": hints,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    dest = OUT_DIR / f"spark-{args.version}.json"
    dest.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    shutil.rmtree(tmp, ignore_errors=True)
    print(f"wrote {dest.relative_to(ROOT)}: {len(cases)} cases, {len(hints)} hint cases")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
