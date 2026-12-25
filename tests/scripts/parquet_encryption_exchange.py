#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exchange encrypted Parquet files with a real Spark, both ways.

- `write`: Spark (parquet-java's `PropertiesDrivenCryptoFactory`) writes tests/fixtures/parquet/encrypted/*.parquet.
  krishiv-io's `parquet::encryption` tests read them.
- `read DIR`: Spark reads the files Krishiv wrote to DIR and checks every row. Krishiv writes them with:

      KRISHIV_ENCRYPTED_OUT=DIR cargo nextest run -p krishiv-io --run-ignored only \\
          -E 'test(writes_files_for_spark)'

The master keys are test values (`ParquetTestKms.java`). Usage, from the repo root, with a JDK 17 or 21:

    uv run --no-project --python 3.12 --with pyspark==4.2.1 python -I \\
        tests/scripts/parquet_encryption_exchange.py write
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pyspark
from pyspark.sql import DataFrame, SparkSession

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "fixtures" / "parquet" / "encrypted"
JARS = Path(pyspark.__file__).parent / "jars"
P = "parquet.encryption."
COLUMNS = {P + "footer.key": "kf", P + "column.keys": "kpay:pay"}
CASES: dict[str, dict[str, str]] = {
    "uniform": {P + "uniform.key": "ku"},
    "uniform-single": {P + "uniform.key": "ku", P + "double.wrapping": "false"},
    "uniform-256": {P + "uniform.key": "ku", P + "data.key.length.bits": "256", P + "kek.length.bits": "256"},
    "columns": COLUMNS,
    "complete": {**COLUMNS, P + "complete.columns": "true"},
    "plain-footer": {**COLUMNS, P + "plaintext.footer": "true"},
    # The file names a key service; a reader must never contact it.
    "foreign-kms": {**COLUMNS, P + "kms.instance.id": "other", P + "kms.instance.url": "http://kms.invalid:1/"},
}


def session(classes: str) -> SparkSession:
    javac = ["java", "-m", "jdk.compiler/com.sun.tools.javac.Main"]
    jars = ":".join(str(jar) for jar in JARS.glob("*.jar"))
    subprocess.run(
        [*javac, "-cp", jars, "-d", classes, str(HERE / "ParquetTestKms.java")],
        check=True,
    )
    hadoop = "spark.hadoop.parquet."
    return (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraClassPath", classes)
        .config("spark.sql.warehouse.dir", classes)
        .config(hadoop + "crypto.factory.class", "org.apache.parquet.crypto.keytools.PropertiesDrivenCryptoFactory")
        .config(hadoop + "encryption.kms.client.class", "ParquetTestKms")
        .getOrCreate()
    )


def rows(spark: SparkSession) -> DataFrame:
    return spark.range(0, 2000, 1, 1).selectExpr("id", "concat('canary-plaintext-value-', id) AS name", "id * 7 AS pay")


def write(spark: SparkSession, tmp: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, options in CASES.items():
        rows(spark).write.options(**options).parquet(str(tmp / name))
        (part,) = (tmp / name).glob("*.parquet")
        shutil.copyfile(part, OUT / f"{name}.parquet")
        print(name, part.stat().st_size, "bytes")


def read(spark: SparkSession, folder: Path) -> int:
    expected = rows(spark).collect()
    files = sorted(folder.glob("*.parquet"))
    bad = 0
    for file in files:
        try:
            result = "ok" if spark.read.parquet(str(file)).orderBy("id").collect() == expected else "WRONG ROWS"
        except Exception as e:  # every failure is a finding, reported with its file
            result = f"FAILED: {str(e).splitlines()[0]}"
        bad += result != "ok"
        print(file.name, result)
    print(f"Spark {spark.version}: {len(files) - bad} of {len(files)} files read")
    return 1 if bad or not files else 0


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        spark = session(tmp)
        if sys.argv[1:] == ["write"]:
            write(spark, Path(tmp))
            return read(spark, OUT)
        return read(spark, Path(sys.argv[2]))


if __name__ == "__main__":
    sys.exit(main())
