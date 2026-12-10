# Iceberg oracle goldens (0.4 W3, IF-9)

Recorded from real Spark 4.1.0 + `iceberg-spark-runtime-4.1_2.13:1.12.0` (hadoop catalog, `file:` warehouse) by
`tests/scripts/iceberg_oracle_goldens.sh <out-dir>`; two runs are byte-identical. Not yet re-recorded under Spark 4.2
(needs the 4.2 Iceberg runtime artifact). Run-specific values are masked (`<varies>`, `<uuid>`, `<id>`, `<ts>`,
`<warehouse>`).

- `summaries.json`: snapshot operation and summary per statement (CTAS, INSERT, INSERT OVERWRITE, DELETE, UPDATE,
  MERGE) for v2/v3 x copy-on-write/merge-on-read x partitioned/unpartitioned, plus `v4_create` (Iceberg accepts v4;
  Krishiv must refuse it).
- `metadata-tables.json`: schema, DESCRIBE and rows of every metadata table on one fixture.

Consumers (Rust tests comparing Krishiv output) arrive with W3; nothing reads these files yet.
- `w1a-insert.json` (W1 golden (a), `GEN=gen_iceberg_w1a_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>`): INSERT / INSERT OVERWRITE
  static and dynamic, column lists and arity errors, `USE cat.ns`, one- and two-part names, `SET CATALOG`, missing catalog/namespace/table
  errors (class, SQLSTATE, message), per statement. Spark 4.1.0 + Iceberg 1.12.0.
