#!/usr/bin/env python3
"""Generate the approximate-aggregate window golden (QA3-14).

Every value comes from a REAL Spark 4.2.0 run. Each case is `percentile_approx` (or its alias `approx_percentile`)
or `approx_count_distinct` over a window of a 300-row table: the whole partition, running frames (`RANGE` with
unique and with repeated keys, `ROWS`), frames from the partition's start ending before or after the current row,
sliding frames and frames to the partition's end. A low accuracy (20) makes the summary compress after a few
rows, so the cases show where Spark evaluates its live buffer: a frame from the partition's start compresses the
summary in place at every evaluation (`PercentileDigest.getPercentiles`), and the rows after it meet the
compressed summary. The QA repros of QA3-14 are cases too. Rows are the first column as `str` and the value as
Python's `repr` (`None`, lists as `[..]`); the file has one case per line.

    docker run --rm -v "$PWD/tests/scripts:/s:ro" -v "$OUT:/o" spark:4.2.0-python3 \\
      /opt/spark/bin/spark-submit /s/gen_approx_window_goldens.py --out /o/approx-window-goldens.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_approx_window_goldens.py"
VIEW = (
    "CREATE TEMPORARY VIEW t AS SELECT CAST(id AS INT) AS id, CAST(id % 2 AS INT) AS g, CAST(id DIV 3 AS INT) AS o, "
    "IF(id % 37 = 0, CAST(NULL AS DOUBLE), CAST((id * 7919) % 1000 AS DOUBLE) / 10) AS x, "
    "CAST((id * 7919) % 1000 AS INT) AS xi FROM range(1, 301)"
)
CALLS = [
    "percentile_approx(x, 0.5, 20)",
    "percentile_approx(xi, array(0.1, 0.5, 0.9), 20)",
    "approx_percentile(x, 0.25)",
    "percentile_approx(x, 0.75, 20) FILTER (WHERE id % 3 <> 0)",
    "approx_count_distinct(xi)",
    "approx_count_distinct(x, 0.01)",
]
FRAMES = [
    "",
    "ORDER BY id",
    "ORDER BY o",
    "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 3 FOLLOWING",
    "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING",
    "ORDER BY o RANGE BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING",
    "ORDER BY id ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING",
    "ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "ORDER BY o RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
]
REPROS = [
    "SELECT k, percentile_approx(k, 0.5) OVER (ORDER BY k) FROM VALUES (1), (2), (3) v(k) ORDER BY k",
    "SELECT k, approx_percentile(k, 0.5) OVER (PARTITION BY k % 2) FROM VALUES (1), (2), (3) v(k) ORDER BY k",
    "SELECT k, approx_count_distinct(k) OVER (ORDER BY k) FROM VALUES (1), (2), (3) v(k) ORDER BY k",
]


def queries() -> list[str]:
    out = []
    for frame in FRAMES:
        over = f"PARTITION BY g {frame}".strip()
        out += [f"SELECT id, {call} OVER ({over}) FROM t ORDER BY id" for call in CALLS]
    return out + REPROS


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sql(VIEW).collect()
    cases = []
    for q in queries():
        case: dict[str, object] = {"sql": q}
        try:
            case["rows"] = [[str(r[0]), repr(r[1])] for r in spark.sql(q).collect()]
        except Exception as e:  # noqa: BLE001 - Spark's error text is the golden
            case["error"] = str(e).split("JVM stacktrace")[0].strip()[:200]
        cases.append(case)
    version = spark.version
    spark.stop()
    head = {"format_version": FORMAT_VERSION, "generator": GENERATOR, "spark": version, "view": VIEW}
    lines = [json.dumps(head)[:-1] + ', "cases": [']
    lines += [json.dumps(c) + ("," if i + 1 < len(cases) else "") for i, c in enumerate(cases)]
    lines.append("]}")
    Path(a.out).write_text("\n".join(lines) + "\n")
    print("wrote", a.out, len(cases), "cases")


if __name__ == "__main__":
    main()
