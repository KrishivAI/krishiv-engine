# dagster-krishiv

A [Dagster](https://dagster.io) resource for a [Krishiv](https://github.com/KrishivAI/krishiv-engine) server. Alpha.

- `execute(sql, parameters)` returns an Arrow table (Arrow Flight SQL).
- `spark_session()` gives a PySpark session on the server (Spark Connect; no Java).

## Install

The package is not on PyPI yet. Install it from a checkout into the environment of your Dagster code:

```sh
pip install './integrations/dagster-krishiv[pyspark]'   # leave out [pyspark] for SQL only
```

Setup, examples and limits: [the guide](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/dagster.md).

Dagster is a trademark of Dagster Labs. Apache Spark and Spark are trademarks of the Apache Software Foundation. Krishiv
is not affiliated with or endorsed by either.
