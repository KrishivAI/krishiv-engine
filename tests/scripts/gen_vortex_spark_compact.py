# SPDX-License-Identifier: Apache-2.0
"""What ``vortex.write.compact`` does in vortex-spark, and one file it wrote.

Writes ``OUT/compact.vortex``, a file of the compact layout (Zstd strings, Pco numbers), and ``OUT/compact.json``: for
each way to give the option, whether the file came out as with ``true`` (``compact``), as without it (``default``) or
the error; and a checksum of the rows as Spark reads them. Run it as ``gen_vortex_spark.py`` says, with this script's
name, once per Spark version.
"""

import glob
import json
import os
import shutil
import sys
from collections.abc import Callable

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

ROOT = "/tmp/vortex_compact"
ROWS = """
SELECT id, id * 1.1D + (id * id) % 97 / 7D AS d,
       concat('order ', id * 7919 % 100003, ' shipped to customer ', id * 104729 % 99991) AS s,
       CAST(concat('payload-', id * 15485863 % 1000003, '-', id) AS BINARY) AS b
FROM range(0, 5000, 1, 1)
"""
CHECKSUM = "SELECT count(*) AS n, sum(CAST(xxhash64(id, d, s, b) AS DECIMAL(38,0))) AS h FROM vortex.`{}`"


def size(folder: str) -> int:
    (file,) = glob.glob(os.path.join(ROOT, folder, "*.vortex"))
    return os.path.getsize(file)


def main() -> None:
    out = sys.argv[1]
    shutil.rmtree(ROOT, ignore_errors=True)
    spark = SparkSession.builder.config("spark.sql.warehouse.dir", f"{ROOT}/wh").getOrCreate()
    rows = spark.sql(ROWS).cache()

    def write(folder: str, **options: str) -> int:
        rows.write.format("vortex").options(**options).save(f"{ROOT}/{folder}")
        return size(folder)

    sizes = {write("plain"): "default", write("true", **{"vortex.write.compact": "true"}): "compact"}
    if len(sizes) != 2:
        raise SystemExit("the compact file is as large as the default one")

    def table() -> int:
        spark.sql("CREATE TABLE t USING vortex OPTIONS ('vortex.write.compact' 'true') AS " + ROWS)
        return size("wh/t")

    def conf() -> int:
        spark.conf.set("vortex.write.compact", "true")
        try:
            return write("conf")
        finally:
            spark.conf.unset("vortex.write.compact")

    key = "vortex.write.compact"
    steps: dict[str, Callable[[], int]] = {
        f"value {v}": (lambda v=v, n=n: write(f"v{n}", **{key: v})) for n, v in enumerate(VALUES)
    }
    steps |= {
        "key in upper case": lambda: write("upper", **{key.upper(): "true"}),
        "key compact": lambda: write("short", compact="true"),
        "table option": table,
        "session conf": conf,
    }
    results = {}
    for name, run in steps.items():
        try:
            results[name] = sizes.get(run(), "another size")
        except PySparkException as e:
            results[name] = {"condition": e.getCondition(), "message": str(e).splitlines()[0]}
    (file,) = glob.glob(f"{ROOT}/true/*.vortex")
    shutil.copy(file, os.path.join(out, "compact.vortex"))
    n, h = spark.sql(CHECKSUM.format(f"{ROOT}/true")).first()
    n0, h0 = rows.selectExpr("count(*)", "sum(CAST(xxhash64(id, d, s, b) AS DECIMAL(38,0)))").first()
    found = {"rows": n, "checksum": str(h), "read_equals_written": (n, h) == (n0, h0), "steps": results}
    with open(os.path.join(out, "compact.json"), "w") as f:
        json.dump(found, f, indent=1)
        f.write("\n")


VALUES = ["TRUE", "false", "yes", "1", "abc", ""]

if __name__ == "__main__":
    main()
