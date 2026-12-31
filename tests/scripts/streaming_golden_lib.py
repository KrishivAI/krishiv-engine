# SPDX-License-Identifier: Apache-2.0
"""Shared capture helpers for the GOLD-S streaming goldens (0.4 row S17).

A topic generator defines `CASES`: case id -> function `(env) -> observed value`, and calls `main(topic, CASES)`.
Every case runs on a real local-mode Spark in its own temp directory. An exception that escapes a case is recorded
as an error observation (class, condition, SQLSTATE, parameters, first message line), with the temp directory and
query and run ids, and the paths and line numbers of Python traceback frames, replaced by placeholders so the files are
deterministic and name no host path.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import tempfile
import time
from urllib.parse import quote

ROOT = pathlib.Path(__file__).resolve().parents[2]
FORMAT_VERSION = 1
SCHEMA = "v BIGINT"
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
FRAME = re.compile(r'File "(?:[^"\n]*/)?([^"/\n]+)", line \d+')
# Python 3.11+ underlines the failing part of a frame's source line; the goldens do not depend on the Python version.
CARETS = re.compile(r'(File "[^"\n]+", line <n>[^\n]*\n[^\n]*)\n[ ~^]*\^[ ~^]*(?=\n|$)')


def scrub(value, work: str):
    if isinstance(value, str):
        # A path in a URI is percent-encoded: Python's `as_uri`, Java's, which keeps more characters, and
        # one with only its spaces encoded.
        for form in (quote(work), quote(work, safe="/:@&=+$,;!'()*~"), work.replace(" ", "%20"), work):
            value = value.replace(form, "<dir>")
        value = UUID.sub("<uuid>", value)
        return CARETS.sub(r"\1", FRAME.sub(r'File "\1", line <n>', value))
    if isinstance(value, dict):
        return {k: scrub(v, work) for k, v in sorted(value.items())}
    return value


def error_of(exc: BaseException, work: str) -> dict:
    def get(name):
        return getattr(exc, name)() if hasattr(exc, name) else None

    # A bare py4j error's text names a JVM object id; the Java exception's own text is stable.
    java = getattr(exc, "java_exception", None)
    text = java.toString() if java is not None else str(exc)
    lines = text.strip().splitlines()
    return {
        "kind": "error",
        "python_type": type(exc).__name__,
        "condition": get("getCondition"),
        "sqlstate": get("getSqlState"),
        "parameters": scrub(get("getMessageParameters"), work),
        "message": scrub(lines[0] if lines else "", work),
    }


class Env:
    """One case's Spark session and directories."""

    def __init__(self, spark, work: pathlib.Path):
        self.spark = spark
        self.work = work
        self.input = work / "in"
        self.input.mkdir(parents=True)
        self.ckpt = str(work / "ckpt")
        self.files = 0

    def add_file(self, values: list[int]) -> None:
        """Adds one JSON file atomically. Modification times increase by 10 s, which fixes the source's file order."""
        path = self.input / f"part-{self.files:04d}.json"
        tmp = self.work / f"tmp-{self.files:04d}"
        tmp.write_text("".join(json.dumps({"v": v}) + "\n" for v in values))
        mtime = 1_700_000_000 + 10 * self.files
        os.utime(tmp, (mtime, mtime))
        tmp.rename(path)
        self.files += 1

    def stream(self, **options):
        return self.spark.readStream.schema(SCHEMA).options(**options).json(str(self.input))

    def run(self, df=None, on_batch=None, trigger=None) -> dict:
        """Runs `df` to termination from this case's checkpoint and returns each `foreachBatch` call, plus the error."""
        calls: list[dict] = []

        def sink(batch, batch_id):
            call = {"batchId": batch_id, "rows": sorted(r[0] for r in batch.collect())}
            calls.append(call)
            if on_batch:
                on_batch(batch, batch_id, call)

        df = self.stream() if df is None else df
        q = (
            df.writeStream.foreachBatch(sink)
            .option("checkpointLocation", self.ckpt)
            .trigger(**(trigger or {"availableNow": True}))
            .start()
        )
        out: dict = {"calls": calls}
        try:
            q.awaitTermination()
        except Exception as exc:
            out["error"] = error_of(exc, str(self.work))
        finally:
            q.stop()
        return out


def main(topic: str, cases: dict, conf=None, master: str = "local[2]") -> None:
    """Runs `cases` and writes the topic's file. `conf` maps the Spark version to extra session settings."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    ap.add_argument(
        "--case", action="append", help="run only this case and print it on one line; the file is not written"
    )
    args = ap.parse_args()
    if args.case:
        cases = {case_id: cases[case_id] for case_id in args.case}
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master(master)
    for key, value in (conf(args.version) if conf else {}).items():
        builder = builder.config(key, value)
    spark = (
        builder.appName(f"krishiv-goldens-streaming-{topic}")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    if spark.version != args.version:
        raise SystemExit(f"Spark is {spark.version}, expected {args.version}")
    spark.sparkContext.setLogLevel("FATAL")

    root = pathlib.Path(tempfile.mkdtemp(prefix=f"krishiv-gold-s-{topic}-"))
    out_cases = []
    try:
        for case_id, fn in cases.items():
            print("case", case_id, flush=True)
            env = Env(spark, root / case_id)
            try:
                observed = fn(env)
            except Exception as exc:
                observed = error_of(exc, str(env.work))
            finally:
                for q in spark.streams.active:
                    q.stop()
            out_cases.append({"id": case_id, "what": " ".join((fn.__doc__ or "").split()), "observed": observed})
            if args.case:
                print(json.dumps(out_cases[-1]), flush=True)
    finally:
        spark.stop()
        shutil.rmtree(root, ignore_errors=True)

    if args.case:
        return
    out_dir = ROOT / "tests" / "spark-golden" / "streaming" / topic
    out_dir.mkdir(parents=True, exist_ok=True)
    doc = {
        "format_version": FORMAT_VERSION,
        "spark_version": args.version,
        "status": "oracle",
        "generator": f"tests/scripts/gen_streaming_{topic.replace('-', '_')}_goldens.py",
        "mode": f"{master}, in-memory catalog, session time zone UTC, shuffle partitions 2",
        "cases": out_cases,
    }
    path = out_dir / f"spark-{args.version}.json"
    path.write_text(json.dumps(doc, indent=1) + "\n")
    print("wrote", path)
