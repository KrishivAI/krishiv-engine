# prefect-krishiv

[Prefect](https://www.prefect.io/) blocks for [Krishiv](https://krishiv.ai): credentials, a database block for SQL over
Arrow Flight SQL, and a task for PySpark code over Spark Connect.

Alpha, and not on PyPI yet. Install from a checkout:

```sh
pip install './integrations/prefect-krishiv[pyspark]'
prefect block register --module prefect_krishiv
```

The guide, with its limits, is
[docs/guides/prefect.md](https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/prefect.md).

Prefect is a trademark of Prefect Technologies. Apache Spark and Spark are trademarks of the Apache Software Foundation.
Krishiv is not affiliated with or endorsed by either.
