#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the IVM sum-order fixture (0.4 M1, P4-T040 commit 5: IncAggregateOp's range guard).

Ground truth for how `sum`, `try_sum`, `avg` and `try_avg` behave when an intermediate total leaves the
result type's range and later comes back, which is what an incremental aggregate sees when it applies an
insert and then its retraction. Every value comes from a REAL Spark 4.2.0 run (pyspark 4.2.0, local
mode, one core), never from docs or memory. Three sections:

  ordered      one input partition, rows in the given order: the per-row update path.
  partitioned  rows split over explicit input partitions (one RDD partition per inner list), so each
               partition's partial buffer is merged: decimal `sum` is partition-dependent (an overflow
               inside one partition is sticky, a transient one across a merge is not).
  avg_double   `avg` over BIGINT sums in DOUBLE: the result depends on row order (2^53 rounding), so an
               incremental AVG over a non-decimal input is a float aggregate (recomputed), not linear.

Each case runs with `spark.sql.ansi.enabled` true and false. A result is `{"value", "type"}` (the value
as Spark's `CAST(... AS STRING)`, null for NULL) or `{"error": <error condition>}`.

Usage (run on a machine that may run Spark, see krishiv-internal CLAUDE.md "Spark oracle"; local mode):

    env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      python tests/scripts/gen_ivm_sum_order.py --out tests/fixtures/spark-4.2.0/ivm-sum-order.json

or in the `apache/spark:4.2.0` image (rootless Docker: the host passwd/group for Hadoop's login, and
`-u 0`, which is the host user there):

    docker run --rm -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro -u 0 \
      -v "$PWD/tests:/t" apache/spark:4.2.0 /opt/spark/bin/spark-submit /t/scripts/gen_ivm_sum_order.py \
      --out /t/fixtures/spark-4.2.0/ivm-sum-order.json

(`--out`, not stdout: Spark 4.2's structured logs go to stdout.)
"""

import argparse
import json
from decimal import Decimal

M = 9223372036854775807  # BIGINT max
D = Decimal("9" * 38)  # DECIMAL(38,0) max
ND = Decimal("-" + "9" * 38)  # a literal: unary minus on a Decimal rounds to the context's 28 digits
ONE, NEG_ONE = Decimal(1), Decimal(-1)
# Zeros so avg's result type (decimal(38,4)) can hold the final average.
Z = [Decimal(0)] * 20000

FUNCS = ("try_sum(x)", "try_avg(x)", "sum(x)", "avg(x)")


def cases():
    from pyspark.sql.types import DecimalType, IntegerType, LongType

    long_t, int_t, dec_t = LongType(), IntegerType(), DecimalType(38, 0)
    # name -> (type, partitions); every case is a list of partitions (one RDD partition each).
    ordered = {
        "long_overflow_then_back": (long_t, [[M, 1, -1]]),
        "long_back_then_overflow": (long_t, [[M, -1, 1]]),
        "long_ends_overflowed": (long_t, [[M, 1]]),
        "int_overflow_then_back": (int_t, [[2147483647, 1, -1]]),
        "dec38_overflow_then_back": (dec_t, [[D, ONE, NEG_ONE]]),
        "dec38_back_then_overflow": (dec_t, [[D, NEG_ONE, ONE]]),
        "dec38_two_part_overflow_then_back": (dec_t, [[D, D, ND]]),
        "dec38_ends_overflowed": (dec_t, [[D, ONE]]),
    }
    partitioned = {
        "long_p[M,1][-1]": (long_t, [[M, 1], [-1]]),
        "long_p[M][1,-1]": (long_t, [[M], [1, -1]]),
        "long_p[M][1][-1]": (long_t, [[M], [1], [-1]]),
        "long_p[M,-1][1]": (long_t, [[M, -1], [1]]),
        "dec38_p[D,1][-1]": (dec_t, [[D, ONE], [NEG_ONE]]),
        "dec38_p[D][1,-1]": (dec_t, [[D], [ONE, NEG_ONE]]),
        "dec38_p[D][1][-1]": (dec_t, [[D], [ONE], [NEG_ONE]]),
        "dec38_p[D,D][-D]": (dec_t, [[D, D], [ND]]),
        "dec38_p[D][D][-D]": (dec_t, [[D], [D], [ND]]),
        "dec38_p[D][1]": (dec_t, [[D], [ONE]]),
        "dec38z_1p[D,D,-D,0..]": (dec_t, [[D, D, ND, *Z]]),
        "dec38z_1p[D,-D,D,0..]": (dec_t, [[D, ND, D, *Z]]),
        "dec38z_p[D,D][-D,0..]": (dec_t, [[D, D], [ND, *Z]]),
        "dec38z_p[D][D][-D,0..]": (dec_t, [[D], [D], [ND, *Z]]),
        "dec38z_1p[D,D,0..]": (dec_t, [[D, D, *Z]]),
    }
    avg_double = {
        "long_[2^53,1,1]": (long_t, [[2**53, 1, 1]]),
        "long_[1,1,2^53]": (long_t, [[1, 1, 2**53]]),
    }
    return {"ordered": ordered, "partitioned": partitioned, "avg_double": avg_double}


def run(spark, data_type, parts, func):
    from pyspark.errors import PySparkException
    from pyspark.sql.types import StructField, StructType

    sc = spark.sparkContext
    rdd = sc.union([sc.parallelize([(v,) for v in p], 1) for p in parts])
    assert rdd.getNumPartitions() == len(parts)
    spark.createDataFrame(rdd, StructType([StructField("x", data_type)])).createOrReplaceTempView("t")
    try:
        row = spark.sql(f"SELECT CAST({func} AS STRING) AS v, typeof({func}) AS ty FROM t").collect()[0]
    except PySparkException as e:
        return {"error": e.getCondition()}
    return {"value": row.v, "type": row.ty}


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, help="fixture path to write")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    out = {"spark": spark.version, "sections": {}}
    for section, table in cases().items():
        for ansi in ("true", "false"):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            for name, (data_type, parts) in table.items():
                for func in FUNCS:
                    res = run(spark, data_type, parts, func)
                    out["sections"].setdefault(section, {}).setdefault(f"ansi={ansi}", {}).setdefault(name, {})[
                        func
                    ] = res
    spark.stop()
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=1, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main()
