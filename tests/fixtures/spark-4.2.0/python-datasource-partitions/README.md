# Partitioned Python data source reads, recorded from Spark 4.2.0

How Spark runs the partitions of a Python data source: which process reads which partition, in what order the rows
come out, what state reaches `read()`, when a read stops early and how it fails. Filter pushdown is in
`tests/fixtures/spark-4.3.0/python-datasource-pushdown/`.

- `oracle.py.txt`: the generator. `classic.json`, `connect.json`: its output, never edited by hand.
- Image `apache/spark@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89`, Python 3.10.12, pyarrow 21.0.0, pandas 2.3.3, `local[4]`.
- Run: install the two packages in the container, copy the generator to `oracle.py`, then
  `python3 oracle.py classic OUT.json`, or start `sbin/start-connect-server.sh` and pass `connect`.

In `events`, `pid` is a per-case number for each process and `t` is seconds since the first event. Times and the
order of events of different partitions vary between runs; a test must not compare them exactly.

## What the recording shows (classic and Connect agree)

- `reader()` and `partitions()` run once per DataFrame, in one process; reads run in other processes, up to one per
  core at a time. Rows come out in partition order, whichever partition ends first (`order`).
- `spark_partition_id()` is the position in the list `partitions()` returned (`partition_id`).
- Every read has its own copy of the reader, pickled before `partitions()` ran: nothing `partitions()` or another
  `read()` sets on `self` is visible (`state`).
- A reader that does not pickle fails with `PYTHON_DATA_SOURCE_ERROR` before `partitions()` is called. A partition
  that does not pickle fails with a raw `NegativeArraySizeException`, a Spark defect.
- `LIMIT` starts with partition 0 and reads more partitions only when it needs rows; an endless reader ends
  (`limit_endless`, `limit_across`).
- Unused columns are not pruned: the reader gets the full schema, must return every column with the right type, and
  EXPLAIN's `ReadSchema` is full (`columns*`, `bad_value_in_unused_column`, `only_used_column_returned`).
- An empty partition list reads once with `None` (`empty_list`). A DataFrame used twice in a query is planned once
  and read twice (`union_self`).
