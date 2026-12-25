# airflow-provider-krishiv

A provider for Apache Airflow 3 that runs SQL and PySpark tasks against a [Krishiv](https://github.com/KrishivAI/krishiv-engine) server. Alpha.

- Connection type `krishiv`, usable by the operators and sensors of `apache-airflow-providers-common-sql` (SQL goes over Arrow Flight SQL).
- `KrishivPySparkOperator` calls a Python function with a PySpark session on the server (Spark Connect; no Java, no `spark-submit`).

## Install

The package is not on PyPI yet. Install it from a checkout into the environment that runs Airflow:

```sh
pip install './integrations/airflow-provider-krishiv[pyspark]'   # leave out [pyspark] for SQL only
```

Setup, examples and limits: [the guide](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/airflow.md).

Apache, Apache Airflow, Airflow, Apache Spark and Spark are trademarks of the Apache Software Foundation. Krishiv is not affiliated with or endorsed by the Apache Software Foundation.
