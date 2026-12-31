# Registering and loading Python data sources, recorded from Spark 4.2.0

What `spark.dataSource.register` accepts, how `spark.read.format(name)` finds the source, and which options and schema
reach it. How the partitions are read is in `../python-datasource-partitions/`.

- `oracle.py.txt`: the generator. `classic.json`, `connect.json`: its output, never edited by hand.
- Image `apache/spark:4.2.0`, pyarrow 21.0.0, pandas 2.3.3, `local[2]`; Connect also needs grpcio and grpcio-status
  1.76.0, googleapis-common-protos 1.71.0 and zstandard 0.25.0.
- Run: install the packages in the container, copy the generator to `oracle.py`, then `python3 oracle.py classic OUT.json`,
  or start `sbin/start-connect-server.sh` and pass `connect`.

Each step of a case is recorded alone. `message_head` is the start of the message; the `o149`-like object names in the
classic errors vary between runs.

## What the recording shows (Connect; classic is named where it differs)

- Names match in any letter case. A later registration under the same name replaces the earlier (`register_twice`).
- A DataFrame loaded before a replacement reads the new source (`replaced_under_a_dataframe`). Classic keeps the old one.
- A built-in name is refused at register with `DATA_SOURCE_ALREADY_EXISTS` (42710). Empty, dotted and spaced names are
  accepted. An unknown format fails at load with `DATA_SOURCE_NOT_FOUND` (42K02).
- The registry is per session: another session does not see the name and can register its own under it. In classic, a
  `newSession()` does not find the source either, but registering the name there fails with `DATA_SOURCE_ALREADY_EXISTS`.
- Option names are lower-cased and the last value wins. Values arrive as strings (`"1"`, `"true"`, `"1.5"`), and `None` is
  dropped; classic fails with an internal error on `options(z=None)` (`options.types`).
- `load(p)` gives the option `path`; `load([a, b])` gives `paths`, a JSON list as text. A `path` option together with
  `load(p)` fails with `_LEGACY_ERROR_TEMP_1306`.
- A schema given by the user is used and `schema()` is not called. Without one, an error in `schema()` or `__init__`
  fails the load, and a DDL text that does not parse is `PARSE_SYNTAX_ERROR`.
- A missing `reader()`, or one that returns something else, fails only when the DataFrame is executed.
- A `schema()` that returns a wrong type fails with a raw `NegativeArraySizeException`, a Spark defect.
- SQL sees the name too: `CREATE TEMPORARY VIEW v USING name OPTIONS (...)` reads it and `CREATE TABLE t USING name` is
  accepted (reading that table was not recorded). ``SELECT * FROM name.`path` `` fails with
  `UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY`.
