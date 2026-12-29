# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "mlflow==3.19.0",
#   "pandas<3",
#   "pyarrow",
#   "pyspark[connect]==4.2.0",
#   "scikit-learn",
# ]
# ///
# SPDX-License-Identifier: Apache-2.0
"""The examples of `docs/guides/mlflow.md` against `krishiv server` over Spark Connect.

Trains a small model, logs it with a query run and the table it learned from in a local MLflow
store, scores the table with the model in a pandas UDF, and compares with predictions made in this
process. The server needs this environment's interpreter (`--python` prints it) in
`krishiv.python.worker.executables`, so its UDF workers have scikit-learn.

    uv sync --script tests/scripts/mlflow_connect.py
    PY=$(uv python find --script tests/scripts/mlflow_connect.py)
    krishiv server --conf krishiv.python.worker.executables=$PY
    uv run --script tests/scripts/mlflow_connect.py --url sc://127.0.0.1:15002

Exit 0 when every check passes, 1 with the first failure when not.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
import uuid

import mlflow  # ty: ignore[unresolved-import]  # the script's own uv env
import pandas as pd  # ty: ignore[unresolved-import]  # the script's own uv env
from pyspark.sql import SparkSession  # ty: ignore[unresolved-import]
from pyspark.sql.functions import pandas_udf  # ty: ignore[unresolved-import]
from sklearn.linear_model import LinearRegression  # ty: ignore[unresolved-import]

ROWS = 20


def expect(what: str, ok: bool, got: object) -> None:
    if not ok:
        sys.exit(f"FAIL {what}: {got!r}")
    print(f"ok {what}")


def run(spark: SparkSession, table: str) -> None:
    spark.sql(
        f"CREATE TABLE {table} USING parquet AS "
        f"SELECT CAST(id AS DOUBLE) AS x, CAST(2 * id + 1 AS DOUBLE) AS y FROM range({ROWS})"
    )
    mlflow.set_experiment("krishiv-guide")
    with mlflow.start_run() as run:
        # A query run: its text, duration and row count.
        query = f"SELECT x, y FROM {table}"
        start = time.perf_counter()
        train = spark.sql(query).toPandas()
        mlflow.log_text(query, "query.sql")
        mlflow.log_metric("query_seconds", time.perf_counter() - start)
        mlflow.log_metric("query_rows", len(train))
        # The table the model learned from, as the run's dataset.
        mlflow.log_input(mlflow.data.from_spark(spark.table(table), table_name=table), context="training")
        model = LinearRegression().fit(train[["x"]], train["y"])
        uri = mlflow.sklearn.log_model(model, name="model", input_example=train[["x"]].head(2)).model_uri

    logged = mlflow.get_run(run.info.run_id)
    expect("row count", logged.data.metrics["query_rows"] == ROWS, logged.data.metrics)
    datasets = [d.dataset for d in logged.inputs.dataset_inputs]
    expect("dataset", len(datasets) == 1 and table in datasets[0].source, datasets)

    # Score the table: the model is loaded here and travels with the function.
    loaded = mlflow.pyfunc.load_model(uri)

    @pandas_udf("double")
    def score(x: pd.Series) -> pd.Series:
        return pd.Series(loaded.predict(x.to_frame("x")), index=x.index)

    scored = spark.table(table).withColumn("p", score("x")).orderBy("x").toPandas()
    local = loaded.predict(scored[["x"]])
    expect("row count scored", len(scored) == ROWS, len(scored))
    worst = float((scored["p"] - local).abs().max())
    expect("predictions", worst < 1e-9, worst)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="sc://127.0.0.1:15002")
    args = parser.parse_args()
    # `mlflow.data.from_spark` with `table_name` asks PySpark for a session by itself.
    os.environ["SPARK_REMOTE"] = args.url
    with tempfile.TemporaryDirectory() as store:
        mlflow.set_tracking_uri(f"sqlite:///{store}/mlflow.db")
        os.chdir(store)  # local artifacts go to ./mlruns
        spark = SparkSession.builder.remote(args.url).getOrCreate()
        table = f"mlflow_guide_{uuid.uuid4().hex[:8]}"
        try:
            run(spark, table)
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {table}")
            spark.stop()


if __name__ == "__main__":
    main()
