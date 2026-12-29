---
description: "Use MLflow with krishiv server over Spark Connect: log query runs and datasets, and score tables with a model in a pandas UDF."
---

# Use MLflow with Krishiv

[MLflow](https://mlflow.org) runs in your Python program, next to the PySpark client. It reads from `krishiv server`
over Spark Connect and writes to its own tracking store. No Krishiv package or plugin is needed, and no Java.

The examples were run with MLflow 3.19.0 and PySpark 4.2.0
([`tests/scripts/mlflow_connect.py`](https://github.com/KrishivAI/krishiv-engine/blob/main/tests/scripts/mlflow_connect.py)).

## Set up

A UDF that scores with a model runs in the server's Python workers. Give the server an interpreter that has `pyarrow`,
`pyspark` and the model's library:

```bash
python -m venv ml && ml/bin/pip install "mlflow==3.19.0" "pyspark[connect]==4.2.0" scikit-learn
krishiv server --conf krishiv.python.worker.executables=$PWD/ml/bin/python
```

In the client, using the same environment:

<!-- no-run: needs mlflow, scikit-learn and pandas; the nightly mlflow-connect job runs these examples -->
```python
import os
import time

import mlflow
from pyspark.sql import SparkSession

# `mlflow.data.from_spark` asks PySpark for a session by itself.
os.environ["SPARK_REMOTE"] = "sc://127.0.0.1:15002"
spark = SparkSession.builder.remote(os.environ["SPARK_REMOTE"]).getOrCreate()
mlflow.set_tracking_uri("sqlite:///mlflow.db")
spark.sql(
    "CREATE TABLE points USING parquet AS "
    "SELECT CAST(id AS DOUBLE) AS x, CAST(2 * id + 1 AS DOUBLE) AS y FROM range(20)"
)
```

## Log a query run, its dataset and a model

<!-- no-run: needs mlflow, scikit-learn and pandas; the nightly mlflow-connect job runs these examples -->
```python
from sklearn.linear_model import LinearRegression

with mlflow.start_run():
    query = "SELECT x, y FROM points"
    start = time.perf_counter()
    train = spark.sql(query).toPandas()
    mlflow.log_text(query, "query.sql")
    mlflow.log_metric("query_seconds", time.perf_counter() - start)
    mlflow.log_metric("query_rows", len(train))

    mlflow.log_input(mlflow.data.from_spark(spark.table("points"), table_name="points"), context="training")

    model = LinearRegression().fit(train[["x"]], train["y"])
    uri = mlflow.sklearn.log_model(model, name="model", input_example=train[["x"]].head(2)).model_uri
```

`log_input` records the table's name and schema. It does not record which snapshot of an Iceberg or Delta table was
read: to do that, log the version you query, for example with `mlflow.log_param`.

## Score a table

Load the model in the client and use it in a pandas UDF. The model is sent to the server with the function.

<!-- no-run: needs mlflow, scikit-learn and pandas; the nightly mlflow-connect job runs these examples -->
```python
import pandas as pd
from pyspark.sql.functions import pandas_udf

loaded = mlflow.pyfunc.load_model(uri)


@pandas_udf("double")
def score(x: pd.Series) -> pd.Series:
    return pd.Series(loaded.predict(x.to_frame("x")), index=x.index)


spark.table("points").withColumn("prediction", score("x")).show()
```

## Limits

- `mlflow.pyfunc.spark_udf` did not work in our check: the worker failed while it loaded the model. Use a pandas UDF as
  above.
- There is no MLlib: `pyspark.ml` estimators are refused. Train in the client with a Python library.
- The engine logs nothing to MLflow by itself.
- Running a hosted tracking server is outside this guide.
