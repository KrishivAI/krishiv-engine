# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL)
"""Iceberg REST catalog DDL from a real Spark + Iceberg run (0.4 ice-sql-1): CREATE/DROP TABLE, namespaces, TRUNCATE.

Writes ``<out>/rest-ddl.json``: ``[{sql, ok, rows | error}]``, one session, in order. Needs a REST catalog at
``ICEBERG_REST_URL``. Run through ``iceberg_rest_ddl_goldens.sh``.
"""

import json
import os
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

SQL = """
CREATE NAMESPACE r.db
CREATE NAMESPACE r.db
CREATE NAMESPACE IF NOT EXISTS r.db
CREATE NAMESPACE r.props COMMENT 'c' WITH DBPROPERTIES ('k'='v')
DESCRIBE NAMESPACE EXTENDED r.props
ALTER NAMESPACE r.props SET PROPERTIES ('k'='v2', 'n'='1')
DESCRIBE NAMESPACE EXTENDED r.props
ALTER NAMESPACE r.props UNSET PROPERTIES ('n')
ALTER NAMESPACE r.missing SET PROPERTIES ('k'='v')
SHOW NAMESPACES IN r
CREATE TABLE r.db.t (id BIGINT NOT NULL COMMENT 'key', d DATE, s STRING) USING iceberg PARTITIONED BY (days(d)) COMMENT 'tc' TBLPROPERTIES ('k'='v')
CREATE TABLE r.db.t (id BIGINT) USING iceberg
CREATE TABLE IF NOT EXISTS r.db.t (id BIGINT) USING iceberg
CREATE TABLE r.db.noprovider (id INT)
CREATE TABLE r.db.parq (id INT) USING parquet
CREATE TABLE r.missing.t (id INT) USING iceberg
CREATE TABLE r.db.dflt (id INT, v INT DEFAULT 5) USING iceberg
CREATE TABLE r.db.dup (id INT, ID INT) USING iceberg
CREATE TABLE r.db.badpart (id INT) USING iceberg PARTITIONED BY (nope)
CREATE TABLE r.db.empty () USING iceberg
DESCRIBE TABLE EXTENDED r.db.t
SHOW TABLES IN r.db
DESCRIBE NAMESPACE r.db
DESCRIBE TABLE r.db.t
DESCRIBE r.db.t id
DESCRIBE r.db.t d
DESCRIBE EXTENDED r.db.t d
SHOW TBLPROPERTIES r.db.t
SHOW TBLPROPERTIES r.db.t ('k')
SHOW TBLPROPERTIES r.db.t ('nope')
SHOW COLUMNS IN r.db.t
SHOW CREATE TABLE r.db.t
SHOW TABLE EXTENDED IN r.db LIKE 't'
DESCRIBE TABLE r.db.missing
SHOW TBLPROPERTIES r.db.missing
SHOW COLUMNS IN r.db.missing
INSERT INTO r.db.t VALUES (1, DATE'2026-01-02', 'a')
TRUNCATE TABLE r.db.t
SELECT count(*) FROM r.db.t
SELECT operation FROM r.db.t.snapshots ORDER BY committed_at
TRUNCATE TABLE r.db.missing
DROP NAMESPACE r.db
DROP NAMESPACE r.db CASCADE
DROP TABLE r.db.t
DROP TABLE r.db.t
DROP TABLE IF EXISTS r.db.t
CREATE TABLE r.db.p (id INT) USING iceberg
INSERT INTO r.db.p VALUES (1)
DROP TABLE r.db.p PURGE
DROP TABLE r.db.noprovider
DROP NAMESPACE r.missing
DROP NAMESPACE IF EXISTS r.missing
DROP NAMESPACE r.props
CREATE NAMESPACE r.d2
CREATE TABLE r.d2.plain (id INT, s STRING) USING iceberg
DESCRIBE TABLE r.d2.plain
DESCRIBE TABLE EXTENDED r.d2.plain
SHOW CREATE TABLE r.d2.plain
CREATE TABLE r.d2.idp (id INT, region STRING COMMENT 'where', d DATE) USING iceberg PARTITIONED BY (region, d)
DESCRIBE TABLE r.d2.idp
CREATE TABLE r.d2.mixed (id BIGINT, region STRING, ts TIMESTAMP) USING iceberg PARTITIONED BY (region, bucket(4, id), truncate(2, region), months(ts))
DESCRIBE TABLE r.d2.mixed
SHOW CREATE TABLE r.d2.mixed
INSERT INTO r.d2.plain VALUES (1, 'a'), (2, 'b')
DESCRIBE TABLE EXTENDED r.d2.plain
SHOW TABLE EXTENDED IN r.d2 LIKE 'idp'
"""


def stable(text: str, out: str) -> str:
    """The text with the run's warehouse folder replaced, so that the recording does not depend on where it ran."""
    return text.replace(os.path.join(out, "wh"), "$WAREHOUSE")


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-rest-ddl-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.r", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.r.type", "rest")
        .config("spark.sql.catalog.r.uri", os.environ["ICEBERG_REST_URL"])
        .config("spark.sql.catalog.r.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    records = []
    for sql in SQL.strip().splitlines():
        r: dict = {"sql": sql}
        try:
            df = spark.sql(sql)
            r["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
            r["rows"] = [[None if v is None else stable(str(v), out) for v in row] for row in df.collect()]
            r["ok"] = True
        except Exception as e:
            r["ok"] = False
            error = error_record(e)
            error["message"] = stable(error["message"], out)
            error["parameters"] = {k: stable(v, out) for k, v in error["parameters"].items()}
            r["error"] = error
        records.append(r)
    with open(os.path.join(out, "rest-ddl.json"), "w") as f:
        json.dump(records, f, indent=1)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
