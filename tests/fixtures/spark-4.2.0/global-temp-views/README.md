# Global temporary views, Spark 4.2.0

Each `*.py` is a PySpark script run on Spark 4.2.0; the `.out` file beside it is what it printed
(the `->` lines). `crates/krishiv-session/tests/global_temp_views_shared.rs` and
`python/tests/test_global_temp_and_interrupt.py` assert the same results.

- `sharing.py`: `s1` and `s2 = s1.newSession()` read, list, replace and drop each other's global views.
- `already-exists.py`: the `TEMP_TABLE_OR_VIEW_ALREADY_EXISTS` names of global and local views.
- `python-udf.py`: a global view over a Python UDF (DataFrame) and over a session function (SQL), read from `s2`.
- `local-over-global.py`: a local DataFrame view over `global_temp.g`, made in `s1` or `s2`, still reads `[1, 2]` after
  `s1` drops or replaces `g`.
- `rename.py`: `ALTER VIEW global_temp.g RENAME TO h` run in `s2` renames `s1`'s view; a taken name is
  `TABLE_OR_VIEW_ALREADY_EXISTS`.

Regenerate:

```sh
docker run --rm -v "$PWD":/w spark:4.2.0-python3 /opt/spark/bin/spark-submit /w/sharing.py 2>&1 | grep -- '->' | grep -v ' INFO '
```

The same command with `sharing.py` replaced by `already-exists.py`, `python-udf.py`, `local-over-global.py` or `rename.py`
regenerates the other files (write its output to the `.out` file of the same name).
