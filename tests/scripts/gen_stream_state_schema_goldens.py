#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate Spark goldens for the restart checks of a stateful streaming query (S7, design D1 and D2).

Runs a REAL Spark (never from memory) in a throw-away container. Each case starts a base query on a JSON file
source with a checkpoint, lets one `availableNow` batch commit state, adds one more file, and restarts the same
checkpoint with a changed query. It records whether the restart ran, or the error chain (outermost first): the
error class, SQLSTATE and message parameters of every `SparkThrowable` in the cause chain.

- D1 (operator identity): operators are matched by ordinal and kind; a renamed key or alias keeps the match, a
  changed or removed stateful operator gives `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`.
- D2 (stored schemas): key, then value schema; names ignored, types and field counts exact, only nullable to
  not null passes; `spark.sql.streaming.stateStore.stateSchemaCheck = false` skips the comparison.

Usage (from repo root):

    docker run --rm -v "$PWD/tests/scripts:/work:ro" apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit --master 'local[2]' /work/gen_stream_state_schema_goldens.py \
        > tests/fixtures/spark-4.2.0/stream-state-schema.json

The fixture goes to stdout (the container user cannot write the mount); Spark logs go to stderr.
"""

import contextlib
import json
import os
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCHEMA = "k int, k2 int, v long"
ROWS = [
    {"k": 1, "k2": 10, "v": 5},
    {"k": 2, "k2": 20, "v": 7},
    {"k": 1, "k2": 10, "v": None},
]


def agg_count(df):
    return df.groupBy("k").agg(F.count(F.lit(1)).alias("c")), "update"


def agg_count_alias(df):
    return df.groupBy("k").agg(F.count(F.lit(1)).alias("n")), "update"


def agg_count_key_renamed(df):
    return df.groupBy(F.col("k").alias("kk")).agg(F.count(F.lit(1)).alias("c")), "update"


def agg_count_key_not_null(df):
    return df.groupBy(F.coalesce("k", F.lit(0)).alias("k")).agg(F.count(F.lit(1)).alias("c")), "update"


def agg_count_key_long(df):
    return df.groupBy(F.col("k").cast("long").alias("k")).agg(F.count(F.lit(1)).alias("c")), "update"


def agg_count_key_string(df):
    return df.groupBy(F.col("k").cast("string").alias("k")).agg(F.count(F.lit(1)).alias("c")), "update"


def agg_count_two_keys(df):
    return df.groupBy("k", "k2").agg(F.count(F.lit(1)).alias("c")), "update"


def agg_sum(df):
    return df.groupBy("k").agg(F.sum("v").alias("c")), "update"


def agg_sum_double(df):
    return df.groupBy("k").agg(F.sum(F.col("v").cast("double")).alias("c")), "update"


def agg_count_and_sum(df):
    return df.groupBy("k").agg(F.count(F.lit(1)).alias("c"), F.sum("v").alias("s")), "update"


def agg_count_after_filter(df):
    return df.where(F.col("v").isNull() | (F.col("v") > 0)).groupBy("k").agg(F.count(F.lit(1)).alias("c")), "update"


def dedup_k(df):
    return df.dropDuplicates(["k"]), "append"


def dedup_k_k2(df):
    return df.dropDuplicates(["k", "k2"]), "append"


def dedup_then_agg(df):
    return df.dropDuplicates(["k", "k2"]).groupBy("k").agg(F.count(F.lit(1)).alias("c")), "update"


def no_state(df):
    return df.select("k", "v"), "append"


NO_CHECK = {"spark.sql.streaming.stateStore.stateSchemaCheck": "false"}

# (name, design decision, base query, restarted query, session conf for the restart)
CASES = [
    ("same_query", "D1", agg_count, agg_count, {}),
    ("aggregate_alias_renamed", "D1", agg_count, agg_count_alias, {}),
    ("key_renamed", "D1", agg_count, agg_count_key_renamed, {}),
    ("filter_added_before_aggregate", "D1", agg_count, agg_count_after_filter, {}),
    ("aggregate_to_dropDuplicates", "D1", agg_count, dedup_k, {}),
    ("dropDuplicates_to_aggregate", "D1", dedup_k, agg_count, {}),
    ("stateful_operator_removed", "D1", agg_count, no_state, {}),
    ("first_of_two_operators_removed", "D1", dedup_then_agg, agg_count, {}),
    ("key_not_null_to_nullable", "D2", agg_count_key_not_null, agg_count, {}),
    ("key_nullable_to_not_null", "D2", agg_count, agg_count_key_not_null, {}),
    ("value_not_null_to_nullable_count_to_sum", "D2", agg_count, agg_sum, {}),
    ("value_nullable_to_not_null_sum_to_count", "D2", agg_sum, agg_count, {}),
    ("key_int_to_long", "D2", agg_count, agg_count_key_long, {}),
    ("key_int_to_string", "D2", agg_count, agg_count_key_string, {}),
    ("key_field_added", "D2", agg_count, agg_count_two_keys, {}),
    ("value_nullable_field_added", "D2", agg_count, agg_count_and_sum, {}),
    ("value_field_removed", "D2", agg_count_and_sum, agg_count, {}),
    ("value_type_long_to_double", "D2", agg_sum, agg_sum_double, {}),
    ("dropDuplicates_key_added", "D2", dedup_k, dedup_k_k2, {}),
    ("no_check_key_int_to_long", "D2", agg_count, agg_count_key_long, NO_CHECK),
    ("no_check_value_long_to_double", "D2", agg_sum, agg_sum_double, NO_CHECK),
    ("no_check_key_not_null_to_nullable", "D2", agg_count_key_not_null, agg_count, NO_CHECK),
]


def write_file(src, n):
    with open(os.path.join(src, f"part-{n}.json"), "w") as f:
        for row in ROWS:
            f.write(json.dumps(row) + "\n")


def run(spark, query, src, ckpt):
    df = spark.readStream.schema(SCHEMA).json(src)
    out, mode = query(df)
    q = (
        out.writeStream.outputMode(mode)
        .option("checkpointLocation", ckpt)
        .trigger(availableNow=True)
        .foreachBatch(lambda b, _i: b.write.format("noop").mode("overwrite").save())
        .start()
    )
    q.awaitTermination()


def chain(exc):
    """Every SparkThrowable in the JVM cause chain, outermost first."""
    out = []
    j = getattr(exc, "_origin", None)
    seen = 0
    while j is not None and seen < 16:
        seen += 1
        entry = {"java_class": j.getClass().getName()}
        try:
            cond = j.getCondition()
        except Exception:
            cond = None
        if cond is not None:
            entry["error_class"] = cond
            with contextlib.suppress(Exception):
                entry["sqlstate"] = j.getSqlState()
            try:
                params = j.getMessageParameters()
                entry["params"] = {k: params.get(k) for k in sorted(params.keySet().toArray())}
            except Exception:
                pass
        out.append(entry)
        j = j.getCause()
    return [e for e in out if "error_class" in e] or out[:1]


def case(spark, name, decision, base, changed, conf):
    tmp = tempfile.mkdtemp()
    try:
        src, ckpt = os.path.join(tmp, "src"), os.path.join(tmp, "ckpt")
        os.makedirs(src)
        write_file(src, 0)
        run(spark, base, src, ckpt)
        write_file(src, 1)
        for k, v in conf.items():
            spark.conf.set(k, v)
        try:
            run(spark, changed, src, ckpt)
            result = {"outcome": "started"}
        except Exception as e:
            result = {"outcome": "refused", "errors": chain(e)}
        finally:
            for k in conf:
                spark.conf.unset(k)
        return {
            "name": name,
            "decision": decision,
            "base": base.__name__,
            "restart": changed.__name__,
            "conf": conf,
            **result,
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main() -> None:
    spark = (
        SparkSession.builder.appName("stream-state-schema-goldens")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    cases = [case(spark, *c) for c in CASES]
    print(json.dumps({"spark_version": spark.version, "schema": SCHEMA, "cases": cases}, indent=1, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
