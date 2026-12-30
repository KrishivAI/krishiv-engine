# SPDX-License-Identifier: Apache-2.0
"""Capture Python UDF VARIANT goldens (F-57) from a real Spark run.

Output: tests/spark-golden/udf-variant/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' --with pandas \
      --with pyarrow tests/scripts/gen_variant_udf_goldens.py
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from pyspark.sql import SparkSession

from variant_udf_cases import cases


def outcome(run) -> dict:
    try:
        return {"rows": run()}
    except Exception as error:
        condition = getattr(error, "getCondition", lambda: None)()
        text = str(error)
        raised = re.findall(r"^\s*((?:\w+\.)*\w*(?:Error|Exception)\b.*)$", text, re.MULTILINE)
        return {"error": condition or type(error).__name__, "raised": raised[-3:]}


def main() -> None:
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    spark.sparkContext.addPyFile(str(Path(__file__).parent / "variant_udf_cases.py"))
    results = {name: outcome(run) for name, run in cases(spark).items()}
    out = Path(__file__).parents[1] / "spark-golden" / "udf-variant" / f"spark-{spark.version}.json"
    out.write_text(json.dumps(results, indent=1, sort_keys=True) + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
