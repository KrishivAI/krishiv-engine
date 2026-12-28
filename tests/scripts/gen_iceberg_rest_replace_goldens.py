# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL)
"""REPLACE TABLE and CREATE [OR REPLACE] TABLE AS SELECT on an Iceberg REST catalog, from a real Spark + Iceberg run
(0.4 ice-sql-3).

Writes ``<out>/rest-replace.json``: ``[{sql, ok, rows | error, requests}]``, one session, in order. ``requests`` are the
statement's POST bodies in the order Spark sent them, read by a proxy in this process. Needs a REST catalog at
``ICEBERG_REST_URL``. Run through ``iceberg_rest_ddl_goldens.sh <out-dir> gen_iceberg_rest_replace_goldens.py``.
"""

import json
import os
import re
import sys
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

SQL = """
CREATE NAMESPACE r.db
REPLACE TABLE r.db.missing (id INT) USING iceberg
REPLACE TABLE r.db.missing USING iceberg AS SELECT 1 AS id
CREATE OR REPLACE TABLE r.nons.t (id INT) USING iceberg
CREATE OR REPLACE TABLE r.nons.t USING iceberg AS SELECT 1 AS id
CREATE OR REPLACE TABLE r.db.t (id BIGINT NOT NULL, s STRING) USING iceberg PARTITIONED BY (s) COMMENT 'c1' TBLPROPERTIES ('k'='v', 'old'='1')
INSERT INTO r.db.t VALUES (1, 'a'), (2, 'b')
CREATE OR REPLACE TABLE r.db.t (s STRING, id BIGINT, w STRUCT<a: INT, b: STRING>) USING iceberg PARTITIONED BY (id) TBLPROPERTIES ('k'='v2')
SELECT * FROM r.db.t
INSERT INTO r.db.t VALUES ('x', 5, named_struct('a', 1, 'b', 'y'))
REPLACE TABLE r.db.t USING iceberg AS SELECT CAST(7 AS BIGINT) AS id, named_struct('b', 'z', 'c', 3) AS w
SELECT * FROM r.db.t
SELECT operation, summary['added-records'], summary['total-records'] FROM r.db.t.snapshots ORDER BY committed_at
REPLACE TABLE r.db.t USING iceberg PARTITIONED BY (id) AS SELECT CAST(8 AS BIGINT) AS id WHERE false
SELECT * FROM r.db.t
CREATE OR REPLACE TABLE r.db.t AS SELECT id, id + 1 AS n FROM r.db.t
CREATE OR REPLACE TABLE r.db.fresh USING iceberg AS SELECT 1 AS id
SELECT * FROM r.db.fresh
CREATE OR REPLACE TABLE r.db.fresh USING iceberg AS SELECT id + 1 AS id FROM r.db.fresh
SELECT * FROM r.db.fresh
REPLACE TABLE r.db.fresh USING parquet AS SELECT 1 AS id
REPLACE TABLE r.db.fresh USING csv AS SELECT 1 AS id
REPLACE TABLE r.db.fresh (id INT) USING iceberg PARTITIONED BY (nope)
REPLACE TABLE r.db.fresh USING iceberg AS SELECT 1 AS a, 2 AS A
CREATE OR REPLACE TABLE r.db.fresh (id INT NOT NULL) USING iceberg LOCATION '$WAREHOUSE/elsewhere'
CREATE OR REPLACE TABLE r.db.fresh (id INT) USING iceberg TBLPROPERTIES ('format-version'='3')
CREATE TABLE r.db.v1 (id INT, p INT) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('format-version'='1')
REPLACE TABLE r.db.v1 (id INT, p INT) USING iceberg PARTITIONED BY (id)
"""

requests: list = []


class Proxy(BaseHTTPRequestHandler):
    """Forwards to the fixture and keeps each POST body."""

    def forward(self) -> None:
        size = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(size) if size else None
        if self.command == "POST" and "/metrics" not in self.path:
            requests.append((self.path, json.loads(body) if body else None))
        headers = {
            k: v
            for k, v in self.headers.items()
            if k.lower() not in ("host", "content-length", "connection", "accept-encoding")
        }
        req = urllib.request.Request(
            os.environ["ICEBERG_REST_URL"] + self.path, data=body, headers=headers, method=self.command
        )
        try:
            with urllib.request.urlopen(req) as answer:
                status, kind, data = answer.status, answer.headers.get("Content-Type"), answer.read()
        except urllib.error.HTTPError as e:
            status, kind, data = e.code, e.headers.get("Content-Type"), e.read()
        self.send_response(status)
        if kind:
            self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    do_GET = do_POST = do_DELETE = do_HEAD = forward

    def log_message(self, format: str, *args: object) -> None:
        pass


def stable(text: str, out: str) -> str:
    """The text without what changes from run to run: the warehouse folder and the UUIDs."""
    text = text.replace(os.path.join(out, "wh"), "$WAREHOUSE")
    return re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "$UUID", text)


def main() -> None:
    out = sys.argv[1]
    proxy = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    spark = (
        SparkSession.builder.appName("iceberg-rest-replace-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.r", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.r.type", "rest")
        .config("spark.sql.catalog.r.uri", f"http://127.0.0.1:{proxy.server_address[1]}")
        .config("spark.sql.catalog.r.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    records = []
    for sql in SQL.strip().splitlines():
        r: dict = {"sql": sql}
        requests.clear()
        try:
            df = spark.sql(sql.replace("$WAREHOUSE", os.path.join(out, "wh")))
            r["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
            r["rows"] = [[None if v is None else stable(str(v), out) for v in row] for row in df.collect()]
            r["ok"] = True
        except Exception as e:
            r["ok"] = False
            error = error_record(e)
            error["message"] = stable(error["message"], out)
            error["parameters"] = {k: stable(v, out) for k, v in error["parameters"].items()}
            r["error"] = error
        r["requests"] = [{"path": p, "body": json.loads(stable(json.dumps(b), out))} for p, b in requests]
        records.append(r)
    with open(os.path.join(out, "rest-replace.json"), "w") as f:
        json.dump(records, f, indent=1)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
