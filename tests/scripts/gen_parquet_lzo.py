# SPDX-License-Identifier: Apache-2.0
"""LZO Parquet files written by Spark, each next to the same rows uncompressed.

Spark names ``com.hadoop.compression.lzo.LzoCodec`` for ``lzo`` and ships no
such class (the usual one is GPL). It does ship aircompressor (Apache-2.0),
whose LZO codec has the same Hadoop framing, so a subclass under that name is
compiled in the container and put on the class path::

    docker run --rm -u root -v "$PWD:/repo" apache/spark:4.2.0 sh -c '
        J=/opt/spark/jars; mkdir -p /tmp/s/com/hadoop/compression/lzo &&
        echo "package com.hadoop.compression.lzo;
              public class LzoCodec extends io.airlift.compress.lzo.LzoCodec {}" \
            > /tmp/s/com/hadoop/compression/lzo/LzoCodec.java &&
        javac -cp "$J/*" -d /tmp/shim /tmp/s/com/hadoop/compression/lzo/LzoCodec.java &&
        /opt/spark/bin/spark-submit --driver-class-path /tmp/shim \
            /repo/tests/scripts/gen_parquet_lzo.py /repo/tests/fixtures/parquet/lzo'

Checked by ``crates/krishiv-io/src/parquet/lzo/tests.rs``.
"""

import glob
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

ROWS = 8000
# `t` without a dictionary is a page of several LZO blocks (256 KiB each).
QUERY = f"""
select id,
       concat('value ', id % 7) s,
       concat('a longer text that repeats, number ', id % 50, ', and its end') t,
       cast(id * 1.5 as decimal(38, 10)) d,
       if(id % 3 = 0, null, cast(id as int)) n,
       if(id % 5 = 0, null, array(cast(id as int), null, 7)) a,
       cast(null as string) z,
       cast(id % 2 as boolean) b
from range(0, {ROWS}, 1, 1)
"""
VARIANTS = {
    "v1": {"parquet.writer.version": "v1"},
    "v1_plain": {"parquet.writer.version": "v1", "parquet.enable.dictionary": "false"},
    "v2": {"parquet.writer.version": "v2"},
    "v2_plain": {"parquet.writer.version": "v2", "parquet.enable.dictionary": "false"},
    "groups": {"parquet.block.size": "65536", "parquet.page.size": "8192", "parquet.block.size.row.check.min": "100"},
}


def main(out: str) -> None:
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    df = spark.sql(QUERY)
    with tempfile.TemporaryDirectory(prefix="lzo-") as work:
        for name, options in VARIANTS.items():
            for codec in ("lzo", "uncompressed"):
                tmp = f"{work}/{name}-{codec}"
                df.write.options(**options).option("compression", codec).parquet(tmp)
                # The vectorized reader of 4.2.0 fails on `d` of the uncompressed
                # `v2_plain` file (NUMERIC_VALUE_OUT_OF_RANGE), which the row
                # reader reads as written.
                back = spark.read.parquet(tmp)
                assert back.count() == ROWS
                assert back.exceptAll(df).count() == 0, tmp
                (part,) = glob.glob(f"{tmp}/part-*")
                shutil.copyfile(part, f"{out}/{name}.{codec}.parquet")
    print("DONE", len(VARIANTS))


if __name__ == "__main__":
    main(sys.argv[1])
