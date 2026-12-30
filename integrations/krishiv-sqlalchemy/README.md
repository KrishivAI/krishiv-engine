# krishiv-sqlalchemy

The [SQLAlchemy](https://www.sqlalchemy.org/) dialect for [Krishiv](https://krishiv.ai), a Spark-compatible engine.
It runs on `krishiv.dbapi`, so the engine can run in the Python process or in a `krishiv server`.

It is Alpha and not on PyPI yet: install it from a checkout.

```bash
pip install ./integrations/krishiv-sqlalchemy
```

It needs SQLAlchemy 2.0.57 or later, below 2.2.

## URLs

| URL | What it connects to |
|---|---|
| `krishiv:///` | the engine in this process; `krishiv:///sales` starts in the schema `sales` |
| `krishiv://token:<token>@host:15002/sales` | a server with Arrow Flight SQL, without TLS |
| `krishivs://token:<token>@host:15002/sales` | the same over TLS |

The query parameters are those of `krishiv.dbapi.connect`, such as `?catalog=`. A token is never read from the
environment.

```python
import pandas as pd
import sqlalchemy as sa

engine = sa.create_engine("krishiv:///")
with engine.connect() as connection:
    pd.DataFrame({"id": [1, 2]}).to_sql("ids", connection, index=False)
    print(pd.read_sql(sa.text("SELECT * FROM ids WHERE id > :low"), connection, params={"low": 1}))
```

## What to expect

- **Autocommit only.** `commit()` and `rollback()` do nothing: a statement that has run stays.
- **No primary keys, foreign keys, unique constraints or indexes.** Reflection reports none, and `CREATE INDEX` is
  skipped, so `to_sql` works with its default `index=True`. The ORM needs the primary key of a mapped class to be
  declared in Python, and values for it to be given: there is no autoincrement.
- **`executemany` of an insert is batched** into multi-row `INSERT`s of at most 1,000 rows and about 1 MiB. One insert
  per row would write one file per row.
- **Integer parameters are `INT`** when a column of them fits, as PySpark types them; larger ones are `BIGINT`.
- `krishiv_sqlalchemy` has the Spark types SQLAlchemy lacks: `TINYINT`, `TIMESTAMP_NTZ`, `MAP`, `STRUCT` and
  `VARIANT`. `MAP`, `STRUCT` and `VARIANT` columns are reflected and read; write them with SQL.
- A pooled server connection is checked when it is taken: a lost session is replaced, and a `USE` is undone.

## Tests

`tests/` has this package's tests; `tests/test_remote.py` needs `KRISHIV_BIN`, a `krishiv` binary with `flight-sql`.
SQLAlchemy's compliance suite runs with:

```bash
pytest tests/suite/test_suite.py --dburi krishiv:///
```

`tests/suite/requirements.py` names what Krishiv does not have.

SQLAlchemy is a trademark of Michael Bayer. Apache Spark and Spark are trademarks of the Apache Software Foundation. Krishiv
is not affiliated with or endorsed by either.
