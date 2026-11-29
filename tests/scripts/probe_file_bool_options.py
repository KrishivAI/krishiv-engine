# SPDX-License-Identifier: Apache-2.0
"""How Spark reads the boolean options of the Parquet, Avro and text file sources: trimmed or not, which spellings.

For each option and value, a read of a small file: the schema and rows, or the error's condition and first line.
Only options Spark itself defines are probed (Krishiv-only options are Krishiv's own).

Usage (from repo root), once per version (needs Maven Central for spark-avro):

    v=4.2.1; out=tests/fixtures/spark-$v/file-bool-options.json; mkdir -p "$(dirname "$out")"
    docker run --rm -v "$PWD/tests/scripts:/work:ro" apache/spark:$v \\
        /opt/spark/bin/spark-submit --master 'local[1]' --driver-memory 1g \\
        --packages org.apache.spark:spark-avro_2.13:$v --conf spark.jars.ivy=/tmp/ivy \\
        /work/probe_file_bool_options.py > "$out.tmp" && python3 -m json.tool "$out.tmp" > /dev/null && mv "$out.tmp" "$out"
"""

import json
import os
import tempfile
import warnings

from pyspark.sql import SparkSession

warnings.filterwarnings("ignore")

VALUES = [None, "true", "TRUE", " true", "true ", "yes", "1", "false", " false", "falſe"]
OPTIONS = {
    "text": ["wholetext"],
    "parquet": ["mergeSchema", "binaryAsString", "int96AsTimestamp", "nanosAsLong"],
    "avro": ["ignoreExtension", "positionalFieldMatching"],
}


def main():
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    d = tempfile.mkdtemp()
    paths = {
        "text": os.path.join(d, "t"),
        "parquet": os.path.join(d, "p"),
        "avro": os.path.join(d, "a"),
    }
    os.makedirs(paths["text"])
    with open(os.path.join(paths["text"], "a.txt"), "w") as f:
        f.write("x\ny\n")
    df = spark.sql("select 1 as a, cast('s' as binary) as b")
    df.coalesce(1).write.parquet(paths["parquet"])
    df.coalesce(1).write.format("avro").save(paths["avro"])

    out = {"version": spark.version}
    for fmt, opts in OPTIONS.items():
        out[fmt] = {}
        for o in opts:
            for v in VALUES:
                r = spark.read.format(fmt)
                if v is not None:
                    r = r.option(o, v)
                try:
                    got = r.load(paths[fmt])
                    rows = [[None if c is None else str(c) for c in row] for row in got.collect()]
                    res = {"schema": got.schema.simpleString(), "rows": rows}
                except Exception as e:  # noqa: BLE001 - the error is the observation
                    cond = getattr(e, "getCondition", lambda: None)() if hasattr(e, "getCondition") else None
                    msg = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
                    res = {"error": cond, "message": msg[:300]}
                out[fmt][f"{o}={v}"] = res
    print(json.dumps(out, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
