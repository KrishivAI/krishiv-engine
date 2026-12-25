#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Record Spark's `replace` and `translate` over ICU collations, for `krishiv_kernels::string::icu_search`.

Random short strings over each language's own letters, the strings it sorts as one unit
(`icu_contractions.txt`), combining marks, ignorable characters and emoji. Each line is
`[function, collation, string, search, replacement, result]`. Thai is left out: Krishiv refuses it.
Of each collation's answers it keeps the first few that changed the string and one that did not. `--all PATH`
writes every row to PATH instead; the test reads that file when `KRISHIV_ICU_SEARCH_GOLDENS` names it.
Usage (from the repository root), with the pyspark 4.2.1 package:

    env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.1' \
        python tests/scripts/gen_icu_search_goldens.py
"""

from __future__ import annotations

import json
import os
import random
import sys
from pathlib import Path

from pyspark.sql import SparkSession

OUT = "tests/fixtures/spark-4.2.1/icu-search.jsonl"
TABLE = "crates/krishiv-kernels/src/string/icu_contractions.txt"
COMMON = [*"aAbcChHsSeiIlnjzdty", "ß", "İ", "\u0131", "\u0301", "\u0308", "\u0307", "\u0323", "ä", "å", "œ", "ﬁ", "f"]
COMMON += ["\u00ad", " ", "-", "日", "本", "か", "ー", "한", "\u1112", "\u1161", "\u11ab", "😀", "\u200d", "1", "①"]
COMMON += ["\r", "\n", "\u0e40", "\u0e01"]
ROWS = 60
CHANGED, SAME = 6, 1


def keep(rows: list[list[str]]) -> list[list[str]]:
    """The rows to commit."""
    left: dict[tuple[str, str, bool], int] = {}
    out = []
    for row in rows:
        changed = row[2] != row[5]
        key = (row[0], row[1], changed)
        left[key] = left.get(key, CHANGED if changed else SAME) - 1
        if left[key] >= 0:
            out.append(row)
    return out


def contractions() -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for line in Path(TABLE).read_text(encoding="utf-8").splitlines():
        if line.startswith("#"):
            continue
        names, entries = line.split("|")
        texts = ["".join(chr(int(p, 16)) for p in e.rstrip("*").split("+")) for e in entries.split() if e[0] != "-"]
        for name in names.split(","):
            out[name] = texts
    return out


def main() -> None:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    jvm = spark._jvm
    units = contractions()
    names = [r[0] for r in spark.sql("SELECT NAME FROM collations()").collect()]
    names = [n for n in names if not n.startswith(("UTF8", "th_")) and n != "th" and "RTRIM" not in n]
    names = [n for n in names if not n.endswith("_AI") or n.endswith("_CI_AI")]
    rng = random.Random(42)
    frames = []
    for name in sorted(names):
        base = name.removesuffix("_AI").removesuffix("_CI")
        locale = jvm.com.ibm.icu.util.ULocale("root" if base == "UNICODE" else base)
        letters = jvm.com.ibm.icu.util.LocaleData.getExemplarSet(locale, 0, 0)
        own = [c for c in str(letters.toPattern(False)) if c.isalpha()]
        table = units.get(base, []) + rng.sample(units["*"], 20)
        alphabet = COMMON + own[:60] + rng.sample(table, min(30, len(table)))
        rows = []
        for i in range(ROWS):
            some = rng.sample(alphabet, 4)
            text = "".join(rng.choices(some, k=rng.randint(1, 8)))
            search = "".join(rng.choices(some, k=rng.randint(1, 3)))
            rows.append((i, text, search, "xyz"[: rng.randint(0, 3)]))
        call = "SELECT '{0}' n, i, s, p, r, replace(s COLLATE {0}, p, r) x, translate(s COLLATE {0}, p, r) y FROM t{1}"
        view = f"t{len(frames)}"
        spark.createDataFrame(rows, "i int, s string, p string, r string").coalesce(1).createOrReplaceTempView(view)
        frames.append(call.format(name, len(frames)))
    out = []
    for query in frames:
        for r in spark.sql(query).collect():
            out.append(["replace", r.n, r.s, r.p, r.r, r.x])
            out.append(["translate", r.n, r.s, r.p, r.r, r.y])
    path = sys.argv[2] if sys.argv[1:2] == ["--all"] else OUT
    lines = [json.dumps(r) for r in (out if path != OUT else keep(out))]
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"{len(lines)} rows over {len(frames)} collations of Spark {spark.version} -> {path}")


if __name__ == "__main__":
    main()
