# SPDX-License-Identifier: Apache-2.0
"""Record what Spark reads from the Hudi tables of `tests/fixtures/hudi-1.2.1/reads.zip`.

    spark-submit gen_hudi_reads.py <folder of the unpacked tables> <answers.jsonl> <shard> <shards>
    python gen_hudi_reads.py <folder of the unpacked tables> <READS.json> <answers.jsonl>...

on Spark 4.1.0 with hudi-spark4.1-bundle_2.13 1.2.1, the Kryo serializer, `HoodieSparkKryoRegistrar`,
`HoodieSparkSessionExtension` and `HoodieCatalog`. One table per line, in name order.

Some reads crash the JVM (Hudi copies from an invalid address), so each answer is saved as it comes and a run
goes on where the last one stopped: start the first command again until it exits with 0. A read that ended the
process twice has `"no_answer": true`, which says nothing about its rows. The second command joins the shards.
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # imported late: joining needs no Spark
    from pyspark.sql import SparkSession

QUERY = "hoodie.datasource.query.type"
BEGIN = "hoodie.datasource.read.begin.instanttime"
END = "hoodie.datasource.read.end.instanttime"
# A run that fails like this says nothing about the table.
NOT_AN_ANSWER = ("OutOfMemoryError", "SparkContext was shut down", "Connection refused")
# Reads that end the process are tried this often.
ATTEMPTS = 2
COMPLETED = {".commit", ".deltacommit", ".replacecommit"}


def instants(table: Path) -> list[tuple[str, str]]:
    """The (start, completion) times of a table's completed writes; version 6 has one time for both."""
    folders = [table / ".hoodie", table / ".hoodie/timeline", table / ".hoodie/timeline/history"]
    done = [f.stem for d in folders if d.is_dir() for f in d.iterdir() if f.suffix in COMPLETED]
    return sorted({(t.split("_")[0], t.split("_")[-1]) for t in done})


def queries(table: Path) -> list[dict[str, str]]:
    """The option sets a table is read with."""
    at = instants(table)
    incremental = {QUERY: "incremental"}
    out = [{}, {QUERY: "read_optimized"}]
    out += [{"as.of.instant": start} for start, _ in at[:4]]
    out += [{**incremental, BEGIN: b} for b in ["000", *(end for _, end in at[:3])]]
    if len(at) > 1:
        out.append({**incremental, BEGIN: at[0][1], END: at[1][1]})
    return out


def answer(spark: SparkSession, table: Path, options: dict[str, str]) -> dict:
    """The rows of one read, or the message of its innermost error."""
    try:
        rows = spark.read.format("hudi").options(**options).load(str(table)).toJSON().collect()
        return {"options": options, "rows": sorted(rows)}
    except Exception as error:
        text = str(error)
        if any(sign in text for sign in NOT_AN_ANSWER):
            raise
        # The first line of an error without a cause names only the call.
        cause = text[text.rfind("Caused by") :] if "Caused by" in text else text.partition("\n: ")[2] or text
        return {"options": options, "error": cause.splitlines()[0][:200]}


def tables_of(root: Path) -> list[Path]:
    """The tables below `root`, in name order."""
    return sorted(d.parent for d in root.rglob(".hoodie") if ".hoodie" not in d.parent.parts)


def restore_times(table: Path) -> None:
    """Give a version 6 table's timeline files the times of their instants.

    Hudi takes a version 6 instant's completion time from its file's modification time, which unpacking sets to
    now: a log file then counts as written after a compaction planned later, and time travel leaves it out.
    """
    if "hoodie.table.version=6\n" not in (table / ".hoodie/hoodie.properties").read_text():
        return
    for f in (table / ".hoodie").iterdir():
        instant = f.name.partition(".")[0]
        if f.is_file() and len(instant) == 17 and instant.isdigit():
            at = datetime.strptime(f"{instant}000+0000", "%Y%m%d%H%M%S%f%z").timestamp()
            os.utime(f, (at, at))


def saved(answers: Path) -> list[dict]:
    """The lines of an answers file: a read that started, or its answer."""
    if not answers.exists():
        return []
    # A process that dies while writing leaves a line without its end.
    return [json.loads(line) for line in answers.read_text().splitlines(keepends=True) if line.endswith("\n")]


def record(root: Path, answers: Path, shard: int, shards: int) -> None:
    """Read every `shards`th table and add each answer to `answers`."""
    if answers.exists():
        # Drop an unfinished last line, so the next one is not appended to it.
        data = answers.read_bytes()
        if data and not data.endswith(b"\n"):
            os.truncate(answers, data.rfind(b"\n") + 1)
    before = saved(answers)
    done = {(a["table"], a["read"]) for a in before if "answer" in a}
    starts = Counter((a["table"], a["read"]) for a in before if "answer" not in a)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    with answers.open("a") as out:

        def save(line: dict) -> None:
            out.write(json.dumps(line) + "\n")
            out.flush()

        for table in tables_of(root)[shard::shards]:
            name = str(table.relative_to(root))
            restore_times(table)
            for read, options in enumerate(queries(table)):
                key = {"table": name, "read": read}
                if (name, read) in done:
                    continue
                if starts[name, read] >= ATTEMPTS:
                    save({**key, "answer": {"options": options, "no_answer": True}})
                    continue
                save(key)
                save({**key, "answer": answer(spark, table, options)})


def join(root: Path, target: Path, shards: list[Path]) -> None:
    """Write the answers of all shards to `target`; every read must have one."""
    answers = {(a["table"], a["read"]): a["answer"] for s in shards for a in saved(s) if "answer" in a}
    lines = []
    for table in tables_of(root):
        name = str(table.relative_to(root))
        reads = [answers[name, read] for read in range(len(queries(table)))]
        lines.append(f"{json.dumps(name)}: {json.dumps(reads)}")
    target.write_text("{\n" + ",\n".join(lines) + "\n}\n")


def main() -> None:
    """Record one shard, or join them."""
    root, target, *rest = sys.argv[1:]
    if target.endswith(".jsonl"):
        shard, shards = map(int, rest)
        record(Path(root), Path(target), shard, shards)
    else:
        join(Path(root), Path(target), [Path(r) for r in rest])


if __name__ == "__main__":
    main()
