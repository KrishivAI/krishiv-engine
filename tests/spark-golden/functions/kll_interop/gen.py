# SPDX-License-Identifier: Apache-2.0
"""Writes kll_interop/fixture.json from a real Spark: KLL sketches of each value type, below and above `k`.

Run in the apache/spark container: spark-submit gen.py <out.json> [<krishiv.json>]
`krishiv.json` (optional, from the Krishiv test's dump) maps `<type>_<size>` -> hex of Krishiv's sketch; Spark then
answers from those bytes, and from their merge with its own, under "krishiv_read_by_spark".
"""

import json
import sys

from pyspark.sql import SparkSession

# 7919 is coprime with both sizes, so `v` is a permutation of 0..n (scaled by an exact binary fraction).
SIZES = {"small": 100, "large": 20_000}
SRC = {
    "bigint": "(id * 7919) % {n} * 3",
    "float": "CAST((id * 7919) % {n} * 0.25D AS FLOAT)",
    "double": "(id * 7919) % {n} * 0.125D",
}
RANKS = [0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0]

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)


def answers(ty, hexes, probes):
    """What Spark answers from a sketch: n, the quantile of each rank, the rank of each probe value."""
    s = f"unhex('{hexes}')"
    cols = [f"CAST(kll_sketch_get_n_{ty}({s}) AS STRING)"]
    cols += [f"CAST(kll_sketch_get_quantile_{ty}({s}, {r}D) AS STRING)" for r in RANKS]
    cols += [
        f"CAST(kll_sketch_get_rank_{ty}({s}, CAST('{p}' AS {ty})) AS STRING)"
        for p in probes
    ]
    row = list(spark.sql("SELECT " + ", ".join(cols)).first())
    return {
        "n": row[0],
        "quantiles": row[1 : 1 + len(RANKS)],
        "ranks": row[1 + len(RANKS) :],
    }


out = {"spark_version": spark.version, "ranks": RANKS, "sketches": {}}
for ty, expr in SRC.items():
    for size, n in SIZES.items():
        src = expr.format(n=n)
        # One partition: the order of the input decides which values a full sketch keeps.
        spark.range(0, n, 1, 1).selectExpr(f"{src} AS v").createOrReplaceTempView("t")
        h = spark.sql(f"SELECT hex(kll_sketch_agg_{ty}(v)) h FROM t").first()["h"]
        probes = list(
            spark.sql(
                "SELECT "
                + ", ".join(
                    f"CAST(CAST(percentile_disc({p}) WITHIN GROUP (ORDER BY v) AS {ty}) AS STRING)"
                    for p in (0.0, 0.3, 0.8, 1.0)
                )
                + " FROM t"
            ).first()
        )
        out["sketches"][f"{ty}_{size}"] = {
            "type": ty,
            "rows": n,
            "expr": src,
            "hex": h,
            "probes": probes,
            **answers(ty, h, probes),
        }
if len(sys.argv) > 2:
    with open(sys.argv[2]) as fh:
        kr = json.load(fh)
    res = {}
    for name, h in kr.items():
        own = out["sketches"][name]
        ty = own["type"]
        m = spark.sql(
            f"SELECT hex(kll_sketch_merge_{ty}(unhex('{h}'), unhex('{own['hex']}'))) m"
        ).first()["m"]
        res[name] = {
            **answers(ty, h, own["probes"]),
            "merged_with_spark": answers(ty, m, own["probes"]),
        }
    out = {"spark_version": spark.version, "krishiv_read_by_spark": res}
with open(sys.argv[1], "w") as fh:
    json.dump(out, fh, indent=1)
    fh.write("\n")
