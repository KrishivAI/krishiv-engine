# Global temporary views, Spark 4.2.0

Each `*.py` is a PySpark script run on Spark 4.2.0; the `.out` file beside it is what it printed
(the `->` lines). `crates/krishiv-session/tests/global_temp_views_shared.rs` and
`python/tests/test_global_temp_and_interrupt.py` assert the same results.

- `sharing.py`: `s1` and `s2 = s1.newSession()` read, list, replace and drop each other's global views.
- `already-exists.py`: the `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` names of global and local views.
- `python-udf.py`: a global view over a Python UDF (DataFrame) and over a session function (SQL), read from `s2`.

Regenerate:

```sh
docker run --rm -v "$PWD":/w spark:4.2.0-python3 /opt/spark/bin/spark-submit /w/sharing.py 2>&1 | grep -- '->'
```
