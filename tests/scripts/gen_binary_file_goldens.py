#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Goldens for the batch `binaryFile` data source, from a real Spark 4.2.1 and a real Spark 4.3.0 (I4a).

On the host the script starts one throw-away `docker run --rm` per release and runs itself inside it with
`spark-submit`; inside, it lays out the file tree below under a fresh temporary root, runs every case and prints the
fixture. Nothing is mounted writable. Usage (from the repo root):

    python3 tests/scripts/gen_binary_file_goldens.py [--only 4.2.1,4.3.0]

Output: tests/fixtures/spark-<release>/binary-file.json. How to replay a fixture:

* Create a fresh root. For each `tree.files` entry write `hex` (decoded) to `<root>/<path>`, creating parents, and set
  its access and modification time to `mtime_ns` (nanoseconds since the Unix epoch). Create each `tree.dirs` entry as
  an empty directory. Cases that write do not change the tree.
* A `tree.files` entry with `mode` gets that mode (octal) last: a case that succeeds over it did not open the file.
* `<root>` in options, SQL, rows and messages stands for that root (absolute, no trailing slash, no symlinks; Spark
  prints a file as `file:<root>/...`).
* Each case runs in a new session with `tree.base_conf` plus the case's `conf`, and an empty catalog. A `read` is
  `spark.read.options(**options)`, then `.schema(schema)` when given, then `.format("binaryFile").load(paths)`,
  registered as the temporary view `t`; `sql` then runs against it. A case without `read` runs `setup` and `sql`
  only. A `write` case calls `range(1).write.format("binaryFile").save(path)` instead of running SQL.
* `ok` holds the result schema and rows (every query over more than one row has a total ORDER BY). Binary values are
  `{"hex": ...}`, timestamps `YYYY-MM-DD HH:MM:SS.ffffff` in UTC, structs JSON objects. `error` holds the phase
  (`read`: creating the DataFrame for `t`; `analysis`: `spark.sql`; `execution`: collecting the rows) and the Java
  exception chain, outermost first: class, and where Spark gives them condition, SQLSTATE, parameters; plus the first
  line of the message (a `requirement failed` message whole, on one line).
"""

from __future__ import annotations

import argparse
import datetime
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_binary_file_goldens.py"
IMAGES = {
    "4.2.1": "apache/spark:4.2.1@sha256:0cb70cf0193ec81c93c6c47078208512bbe659dd9dc89535dd2773826f0ea2bf",
    "4.3.0": "apache/spark:4.3.0",
}
R = "<root>"
S = 1_000_000_000
T0 = 1_609_459_200 * S  # 2021-01-01 00:00:00 UTC
DAY = 86_400 * S
MAXLEN = "spark.sql.sources.binaryFile.maxLength"
BASE_CONF = {"spark.sql.session.timeZone": "UTC"}


def zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as z:
        for name, data in (("one.txt", b"1"), ("dir/two.txt", b"22")):
            info = zipfile.ZipInfo(name, date_time=(2021, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o644 << 16
            z.writestr(info, data)
    return buf.getvalue()


def tree_files() -> list[tuple[str, bytes, int]]:
    return [
        ("flat/a.bin", b"hello", T0),
        ("flat/b.dat", b"\x00\xff\xfe\x80\n", T0 + DAY + 123_456_789),
        ("flat/empty.bin", b"", T0 + 2 * DAY),
        ("flat/sp ace%20#.bin", b"odd", T0 + 3 * DAY),
        ("flat/\u00fcber.bin", b"u", T0 + 4 * DAY),
        ("flat/_under.bin", b"under", T0),
        ("flat/.dot.bin", b"dot", T0),
        ("flat/_SUCCESS", b"", T0),
        ("flat/c.bin._COPYING_", b"copying", T0),
        ("flat/nested/c.bin", b"nested", T0 + 5 * DAY),
        ("flat/nested/deep/d.txt", b"deep", T0 + 6 * DAY),
        ("flat/nested/_u.bin", b"nu", T0),
        ("flat/_udir/e.bin", b"e", T0),
        ("flat/.ddir/f.bin", b"f", T0),
        ("part/k=1/x.bin", b"x1", T0),
        ("part/k=2/y.bin", b"y22", T0 + DAY),
        ("part/k=__HIVE_DEFAULT_PARTITION__/z.bin", b"z", T0 + 2 * DAY),
        ("part2/year=2020/name=a/p.bin", b"p", T0),
        ("part2/year=2021/name=b%2Fc/q.bin", b"qq", T0 + DAY),
        ("partdeep/k=1/sub/x.bin", b"x", T0),
        ("partmix/k=1/x.bin", b"x", T0),
        ("partmix/top.bin", b"t", T0),
        ("partclash/length=7/a.bin", b"abc", T0),
        ("partpath/path=zz/a.bin", b"abc", T0),
        ("partcontent/content=zz/a.bin", b"abc", T0),
        ("size/s03.bin", b"abc", T0),
        ("size/s10.bin", b"0123456789", T0 + DAY),
        ("size/s20.bin", b"01234567890123456789", T0 + 2 * DAY),
        ("time/before.bin", b"b", T0 - S),
        ("time/exact.bin", b"e", T0),
        ("time/ms.bin", b"m", T0 + 1_000_000),
        ("time/subms.bin", b"s", T0 + 999_999),
        ("time/after.bin", b"a", T0 + S),
        ("time/la.bin", b"l", T0 + 8 * 3600 * S + 30 * 60 * S),
        ("time/la2.bin", b"L", T0 + 16 * 3600 * S + 30 * 60 * S),
        ("locked/locked.bin", b"secret", T0),
        ("onlyhidden/_SUCCESS", b"", T0),
        ("onlyhidden/.x", b"x", T0),
        ("arch/z.zip", zip_bytes(), T0),
        ("arch/plain.bin", b"plain", T0 + DAY),
    ]


DIRS = ["emptydir"]
# Files made unreadable after they are written (mode 000; Spark does not run as root in the image).
UNREADABLE = ["locked/locked.bin"]


def cases() -> list[dict]:
    out: list[dict] = []

    def read(name, path, sql="SELECT * FROM t ORDER BY path", options=None, schema=None, conf=None):
        c = {"name": name, "read": {"paths": path if isinstance(path, list) else [path], "options": options or {}}}
        if schema is not None:
            c["read"]["schema"] = schema
        if conf:
            c["conf"] = conf
        c["sql"] = sql
        out.append(c)

    def sql(name, text, setup=None, conf=None):
        c = {"name": name}
        if setup:
            c["setup"] = setup
        if conf:
            c["conf"] = conf
        c["sql"] = text
        out.append(c)

    flat, part, size, time = f"{R}/flat", f"{R}/part", f"{R}/size", f"{R}/time"
    nocontent = "SELECT path, length, modificationTime FROM t ORDER BY path"
    paths = "SELECT path FROM t ORDER BY path"

    # Schema and rows.
    read("flat: top level, hidden files and the empty file skipped", flat)
    read("flat: describe", flat, "DESCRIBE t")
    read("flat: column order of SELECT", flat, "SELECT content, length, modificationTime, path FROM t ORDER BY path")
    read("modificationTime in milliseconds", time, "SELECT path, unix_micros(modificationTime) FROM t ORDER BY path")
    read("single file path", f"{flat}/a.bin")
    read("two paths", [f"{flat}/a.bin", size])
    read("same file twice", [f"{flat}/a.bin", f"{flat}/a.bin"])
    read("directory and a file inside it", [size, f"{size}/s03.bin"])
    read("glob path", f"{flat}/*.bin")
    read("glob path, no match", f"{flat}/*.nomatch")
    read("underscore file named directly", f"{flat}/_under.bin")
    read("dot file named directly", f"{flat}/.dot.bin")
    read("underscore dir named directly", f"{flat}/_udir")
    read("empty directory", f"{R}/emptydir")
    read("empty directory, count", f"{R}/emptydir", "SELECT count(*) FROM t")
    read("only hidden files", f"{R}/onlyhidden")
    read("missing path", f"{R}/nope")
    read("no paths", [])
    read(
        "empty file named directly is not listed",
        f"{flat}/empty.bin",
        "SELECT length, content IS NULL, length(content) FROM t",
    )
    read("format name lower case via SQL view", flat, "SELECT count(*) FROM t")

    # pathGlobFilter.
    read("pathGlobFilter *.bin", flat, paths, {"pathGlobFilter": "*.bin"})
    read("pathGlobFilter option name upper case", flat, paths, {"PATHGLOBFILTER": "*.dat"})
    read("pathGlobFilter is case sensitive", flat, paths, {"pathGlobFilter": "*.BIN"})
    read(
        "pathGlobFilter matches the file name only",
        flat,
        paths,
        {"pathGlobFilter": "nested/*", "recursiveFileLookup": "true"},
    )
    read("pathGlobFilter alternatives", flat, paths, {"pathGlobFilter": "*.{dat,txt}", "recursiveFileLookup": "true"})
    read("pathGlobFilter matches nothing, count", flat, "SELECT count(*) FROM t", {"pathGlobFilter": "*.none"})
    read("pathGlobFilter and a file named directly", f"{flat}/a.bin", paths, {"pathGlobFilter": "*.dat"})
    read("pathGlobFilter does not unhide", flat, paths, {"pathGlobFilter": "_*"})
    read("pathGlobFilter invalid", flat, paths, {"pathGlobFilter": "["})

    # recursiveFileLookup and nested directories.
    read("recursiveFileLookup true", flat, paths, {"recursiveFileLookup": "true"})
    read("recursiveFileLookup false", flat, paths, {"recursiveFileLookup": "false"})
    read("recursiveFileLookup TRUE", flat, paths, {"recursiveFileLookup": "TRUE"})
    read("recursiveFileLookup invalid", flat, paths, {"recursiveFileLookup": "yes"})
    read("recursiveFileLookup true over partition dirs", part, options={"recursiveFileLookup": "true"})
    read(
        "recursiveFileLookup true over partition dirs, k unknown",
        part,
        "SELECT k FROM t",
        {"recursiveFileLookup": "true"},
    )
    read("nested non-partition dir under a partition, default", f"{R}/partdeep")
    read(
        "nested non-partition dir under a partition, recursive",
        f"{R}/partdeep",
        options={"recursiveFileLookup": "true"},
    )

    # modifiedBefore / modifiedAfter. exact.bin is 2021-01-01T00:00:00Z.
    at = "2021-01-01T00:00:00"
    read("modifiedBefore is strict", time, nocontent, {"modifiedBefore": at})
    read("modifiedAfter is strict", time, nocontent, {"modifiedAfter": at})
    read(
        "modifiedAfter and modifiedBefore",
        time,
        nocontent,
        {"modifiedAfter": "2020-12-31T23:59:59", "modifiedBefore": "2021-01-01T00:00:01"},
    )
    read(
        "modifiedAfter later than modifiedBefore",
        time,
        nocontent,
        {"modifiedAfter": "2021-01-02T00:00:00", "modifiedBefore": at},
    )
    read("modifiedAfter excludes every file", time, "SELECT count(*) FROM t", {"modifiedAfter": "2030-01-01T00:00:00"})
    read("modifiedAfter with fraction", time, nocontent, {"modifiedAfter": "2021-01-01T00:00:00.001"})
    read("modifiedBefore with fraction", time, nocontent, {"modifiedBefore": "2021-01-01T00:00:00.001"})
    read(
        "modifiedAfter in the session time zone",
        time,
        nocontent,
        {"modifiedAfter": "2021-01-01T00:00:00"},
        conf={"spark.sql.session.timeZone": "America/Los_Angeles"},
    )
    read(
        "modifiedBefore in the session time zone",
        time,
        nocontent,
        {"modifiedBefore": "2021-01-01T00:00:00"},
        conf={"spark.sql.session.timeZone": "America/Los_Angeles"},
    )
    read(
        "modifiedAfter in an eastern session time zone",
        time,
        nocontent,
        {"modifiedAfter": "2021-01-01T09:00:00"},
        conf={"spark.sql.session.timeZone": "Asia/Tokyo"},
    )
    read(
        "modifiedAfter with the timeZone option",
        time,
        nocontent,
        {"modifiedAfter": "2021-01-01T00:00:00", "timeZone": "America/Los_Angeles"},
    )
    read("modifiedBefore date only", time, nocontent, {"modifiedBefore": "2021-01-01"})
    read("modifiedBefore with zone suffix", time, nocontent, {"modifiedBefore": "2021-01-01T00:00:00Z"})
    read("modifiedBefore space separator", time, nocontent, {"modifiedBefore": "2021-01-01 00:00:00"})
    read("modifiedAfter garbage", time, nocontent, {"modifiedAfter": "yesterday"})
    read("modifiedAfter empty", time, nocontent, {"modifiedAfter": ""})
    read("modifiedAfter and a file named directly", f"{time}/before.bin", nocontent, {"modifiedAfter": at})

    # Partition columns.
    read("partitions: one column, null partition", part)
    read("partitions: describe", part, "DESCRIBE t")
    read("partitions: filter on partition column", part, "SELECT * FROM t WHERE k = 2")
    read("partitions: only the partition column", part, "SELECT k FROM t ORDER BY k NULLS FIRST")
    read("partitions: two columns, escaped value", f"{R}/part2")
    read("partitions: leaf given without basePath", f"{part}/k=1")
    read("partitions: leaf given with basePath", f"{part}/k=1", options={"basePath": part})
    read("partitions: inference off", part, conf={"spark.sql.sources.partitionColumnTypeInference.enabled": "false"})
    read("partitions: file next to partition dirs", f"{R}/partmix")
    read("partitions: column named length", f"{R}/partclash")
    read("partitions: column named length, describe", f"{R}/partclash", "DESCRIBE t")
    read("partitions: column named path", f"{R}/partpath")
    read("partitions: column named content", f"{R}/partcontent")

    # Column pruning and the max-length config. size/ has files of 3, 10 and 20 bytes.
    lim = {MAXLEN: "10"}
    sql("maxLength: SET shows the default", f"SET {MAXLEN}")
    read("maxLength: file over the limit", size, conf=lim)
    read("maxLength: file at the limit", f"{size}/s10.bin", conf=lim)
    read("maxLength: one byte over", f"{size}/s10.bin", conf={MAXLEN: "9"})
    read("maxLength: zero, empty file", f"{flat}/empty.bin", conf={MAXLEN: "0"})
    read("maxLength: zero, non-empty file", f"{size}/s03.bin", conf={MAXLEN: "0"})
    read("maxLength: negative", f"{size}/s03.bin", conf={MAXLEN: "-1"})
    read("maxLength: not an integer", f"{size}/s03.bin", conf={MAXLEN: "10MB"})
    read("maxLength: over Int.MaxValue", f"{size}/s03.bin", conf={MAXLEN: "2147483648"})
    read("maxLength: content pruned", size, nocontent, conf=lim)
    read("maxLength: count(*)", size, "SELECT count(*) FROM t", conf=lim)
    read("maxLength: count(content)", size, "SELECT count(content) FROM t", conf=lim)
    read("maxLength: length(content)", size, "SELECT sum(length(content)) FROM t", conf=lim)
    read("maxLength: content IS NOT NULL", size, "SELECT path FROM t WHERE content IS NOT NULL ORDER BY path", conf=lim)
    read("maxLength: filtered out by length <=", size, "SELECT * FROM t WHERE length <= 10 ORDER BY path", conf=lim)
    read("maxLength: filtered out by length <", size, "SELECT * FROM t WHERE length < 11 ORDER BY path", conf=lim)
    read("maxLength: filtered out by length =", size, "SELECT * FROM t WHERE length = 3", conf=lim)
    read(
        "maxLength: filtered out by length IN", size, "SELECT * FROM t WHERE length IN (3, 10) ORDER BY path", conf=lim
    )
    read(
        "maxLength: filtered out by length BETWEEN",
        size,
        "SELECT * FROM t WHERE length BETWEEN 1 AND 10 ORDER BY path",
        conf=lim,
    )
    read(
        "maxLength: filtered out by NOT length >",
        size,
        "SELECT * FROM t WHERE NOT (length > 10) ORDER BY path",
        conf=lim,
    )
    read(
        "maxLength: filtered out by length OR length",
        size,
        "SELECT * FROM t WHERE length = 3 OR length = 10 ORDER BY path",
        conf=lim,
    )
    read(
        "maxLength: length OR path",
        size,
        "SELECT * FROM t WHERE length = 3 OR path LIKE '%s10.bin' ORDER BY path",
        conf=lim,
    )
    read("maxLength: length AND path", size, "SELECT * FROM t WHERE length <= 10 AND path LIKE '%s10.bin'", conf=lim)
    read(
        "maxLength: length expression, not pushed",
        size,
        "SELECT * FROM t WHERE length + 0 <= 10 ORDER BY path",
        conf=lim,
    )
    read("maxLength: filtered out by path only", size, "SELECT * FROM t WHERE path LIKE '%s03.bin'", conf=lim)
    read(
        "maxLength: filtered out by modificationTime",
        size,
        "SELECT * FROM t WHERE modificationTime < TIMESTAMP '2021-01-02 12:00:00' ORDER BY path",
        conf=lim,
    )
    read("maxLength: excluded by pathGlobFilter", size, options={"pathGlobFilter": "s03.bin"}, conf=lim)
    read("maxLength: excluded by modifiedBefore", size, options={"modifiedBefore": "2021-01-02T12:00:00"}, conf=lim)

    lk = f"{R}/locked"
    read("unreadable file: content pruned", lk, "SELECT path, length, modificationTime FROM t")
    read("unreadable file: count(*)", lk, "SELECT count(*) FROM t")
    read("unreadable file: content selected", lk, "SELECT content FROM t")
    read("unreadable file: excluded by a length filter", lk, "SELECT content FROM t WHERE length > 100")
    read("unreadable file: over maxLength", lk, "SELECT content FROM t", conf={MAXLEN: "5"})

    # Filters on the file columns.
    for pred in [
        "length = 10",
        "length != 10",
        "length < 10",
        "length <= 10",
        "length > 10",
        "length >= 10",
        "length = 10L",
        "length < 10.5",
        "length > 9.5",
        "length <=> 10",
        "length IS NULL",
        "path LIKE '%s10%'",
        f"path = 'file:{size}/s03.bin'",
        f"path = '{size}/s03.bin'",
        "length > 3 OR path LIKE '%s03%'",
        "NOT (length > 3 AND path LIKE '%s10%')",
    ]:
        read(f"filter: {pred}", size, f"SELECT path, length FROM t WHERE {pred} ORDER BY path")
    for pred in [
        "modificationTime = TIMESTAMP '2021-01-01 00:00:00'",
        "modificationTime < TIMESTAMP '2021-01-01 00:00:00'",
        "modificationTime <= TIMESTAMP '2021-01-01 00:00:00'",
        "modificationTime > TIMESTAMP '2021-01-01 00:00:00'",
        "modificationTime >= TIMESTAMP '2021-01-01 00:00:00'",
        "modificationTime = TIMESTAMP '2021-01-01 00:00:00.0005'",
        "modificationTime < TIMESTAMP '2021-01-01 00:00:00.0005'",
        "modificationTime <= TIMESTAMP '2021-01-01 00:00:00.0005'",
        "modificationTime > TIMESTAMP '2021-01-01 00:00:00.0005'",
        "modificationTime >= TIMESTAMP '2021-01-01 00:00:00.0005'",
        "NOT (modificationTime >= TIMESTAMP '2021-01-01 00:00:00.0005')",
        "modificationTime + INTERVAL '0' SECOND < TIMESTAMP '2021-01-01 00:00:00.0005'",
    ]:
        read(f"filter: {pred}", time, f"SELECT path, unix_micros(modificationTime) FROM t WHERE {pred} ORDER BY path")

    # User-given schema.
    full = "path STRING, modificationTime TIMESTAMP, length LONG, content BINARY"
    for label, schema in [
        ("same", full),
        (
            "not null",
            "path STRING NOT NULL, modificationTime TIMESTAMP NOT NULL, length LONG NOT NULL, content BINARY NOT NULL",
        ),
        ("subset", "path STRING, length LONG"),
        ("content only", "content BINARY"),
        ("reordered", "content BINARY, length LONG, modificationTime TIMESTAMP, path STRING"),
        ("length as int", "path STRING, modificationTime TIMESTAMP, length INT, content BINARY"),
        ("content as string", "path STRING, modificationTime TIMESTAMP, length LONG, content STRING"),
        ("modificationTime as date", "path STRING, modificationTime DATE, length LONG, content BINARY"),
        ("extra column", full + ", extra STRING"),
        ("unknown only", "extra STRING"),
        ("other case", "PATH STRING, MODIFICATIONTIME TIMESTAMP, LENGTH LONG, CONTENT BINARY"),
    ]:
        read(f"schema {label}: select *", size, "SELECT * FROM t", schema=schema)
        read(f"schema {label}: count(*)", size, "SELECT count(*) FROM t", schema=schema)
        read(f"schema {label}: describe", size, "DESCRIBE t", schema=schema)
    read("schema subset: one column", size, "SELECT length FROM t ORDER BY length", schema="path STRING, length LONG")
    read("schema with the partition column", part, "SELECT * FROM t ORDER BY path", schema=full + ", k STRING")
    read("schema with the partition column first", part, "SELECT * FROM t ORDER BY path", schema="k STRING, " + full)
    read("schema without the partition column", part, "SELECT * FROM t ORDER BY path", schema=full)

    # Writes.
    out.append({"name": "write: DataFrame save", "write": f"{R}/out-save"})
    tbl = [f"CREATE TABLE bt USING binaryFile LOCATION '{size}'"]
    sql("write: INSERT INTO", "INSERT INTO bt VALUES ('p', TIMESTAMP '2021-01-01', 1L, X'00')", tbl)
    sql(
        "write: INSERT OVERWRITE DIRECTORY",
        f"INSERT OVERWRITE DIRECTORY '{R}/out-dir' USING binaryFile SELECT 'p' AS path",
    )
    sql("write: CTAS", "CREATE TABLE ct USING binaryFile AS SELECT 'p' AS path")

    # _metadata. A temporary view hides metadata columns, so these read by path.
    m = (
        "_metadata.file_path, _metadata.file_name, _metadata.file_size, _metadata.file_block_start, "
        "_metadata.file_block_length, unix_micros(_metadata.file_modification_time)"
    )
    sql("_metadata: fields", f"SELECT path, {m} FROM binaryFile.`{flat}` ORDER BY path")
    sql("_metadata: struct", f"SELECT _metadata FROM binaryFile.`{flat}/a.bin`")
    sql("_metadata: typeof", f"SELECT typeof(_metadata) FROM binaryFile.`{flat}/a.bin`")
    sql("_metadata: not in SELECT *", f"SELECT * FROM binaryFile.`{flat}/a.bin`")
    sql("_metadata: row_index", f"SELECT _metadata.row_index FROM binaryFile.`{flat}/a.bin`")
    sql("_metadata: with partition", f"SELECT k, _metadata.file_name FROM binaryFile.`{part}` ORDER BY path")
    sql(
        "_metadata: filter on file_name, over-limit file excluded",
        f"SELECT path, content FROM binaryFile.`{size}` WHERE _metadata.file_name = 's03.bin'",
        conf=lim,
    )
    sql(
        "_metadata: filter on file_size, over-limit file excluded",
        f"SELECT path, content FROM binaryFile.`{size}` WHERE _metadata.file_size < 5",
        conf=lim,
    )
    sql("_metadata: table", "SELECT path, _metadata.file_name FROM bt ORDER BY path", tbl)
    read("_metadata: not visible through a temporary view", f"{flat}/a.bin", "SELECT _metadata.file_name FROM t")
    read(
        "input_file_name",
        size,
        "SELECT path = input_file_name(), input_file_name(), input_file_block_start(), input_file_block_length()"
        " FROM t ORDER BY path",
    )

    # SQL on the path, tables, views.
    sql("sql path: directory", f"SELECT * FROM binaryFile.`{size}` ORDER BY path")
    sql("sql path: lower-case format", f"SELECT path FROM binaryfile.`{size}` ORDER BY path")
    sql("sql path: file", f"SELECT * FROM binaryFile.`{flat}/a.bin`")
    sql("sql path: partitions", f"SELECT * FROM binaryFile.`{part}` ORDER BY path")
    sql("sql path: missing", f"SELECT * FROM binaryFile.`{R}/nope`")
    sql("sql path: runSQLOnFiles off", f"SELECT * FROM binaryFile.`{size}`", conf={"spark.sql.runSQLOnFiles": "false"})
    sql(
        "sql path: WITH options",
        f"SELECT path FROM binaryFile.`{size}` WITH ('pathGlobFilter' = 's03.bin') ORDER BY path",
    )
    sql("table: LOCATION", "SELECT * FROM bt ORDER BY path", tbl)
    sql("table: describe", "DESCRIBE bt", tbl)
    sql(
        "table: OPTIONS path",
        "SELECT path FROM bt ORDER BY path",
        [f"CREATE TABLE bt USING binaryFile OPTIONS (path '{size}')"],
    )
    sql(
        "table: OPTIONS pathGlobFilter",
        "SELECT path FROM bt ORDER BY path",
        [f"CREATE TABLE bt USING binaryFile OPTIONS (pathGlobFilter 's1*') LOCATION '{size}'"],
    )
    sql(
        "table: explicit full schema",
        "SELECT * FROM bt ORDER BY path",
        [f"CREATE TABLE bt ({full}) USING binaryFile LOCATION '{size}'"],
    )
    sql(
        "table: explicit subset schema",
        "SELECT * FROM bt",
        [f"CREATE TABLE bt (path STRING) USING binaryFile LOCATION '{size}'"],
    )
    sql("table: no location", "SELECT * FROM bt", ["CREATE TABLE bt USING binaryFile"])
    sql("table: no location, with schema", "SELECT * FROM bt", [f"CREATE TABLE bt ({full}) USING binaryFile"])
    sql(
        "table: partitioned before repair",
        "SELECT * FROM bt ORDER BY path",
        [f"CREATE TABLE bt USING binaryFile LOCATION '{part}'"],
    )
    sql(
        "table: partitioned after repair",
        "SELECT * FROM bt ORDER BY path",
        [f"CREATE TABLE bt USING binaryFile LOCATION '{part}'", "MSCK REPAIR TABLE bt"],
    )
    sql(
        "temp view: USING binaryFile",
        "SELECT path FROM tv ORDER BY path",
        [f"CREATE TEMPORARY VIEW tv USING binaryFile OPTIONS (path '{size}', pathGlobFilter 's2*')"],
    )

    # Archives: one row per archive by default; 4.3.0 can expand them.
    arch = f"{R}/arch"
    aconf = {"spark.sql.files.archive.reader.enabled": "true"}
    read("archive: defaults", arch)
    read("archive: wholeFile=false, conf off", arch, options={"wholeFile": "false"})
    read("archive: conf on, wholeFile default", arch, conf=aconf)
    read("archive: conf on, wholeFile=false", arch, options={"wholeFile": "false"}, conf=aconf)
    read("archive: conf on, wholeFile invalid", arch, options={"wholeFile": "nope"}, conf=aconf)
    read("archive: conf off, wholeFile invalid", arch, options={"wholeFile": "nope"})

    names = [c["name"] for c in out]
    dup = sorted({n for n in names if names.count(n) > 1})
    if dup:
        raise SystemExit(f"duplicate case names: {dup}")
    return out


def inside(release: str) -> None:
    import logging
    import warnings

    from pyspark.sql import SparkSession

    warnings.filterwarnings("ignore")
    os.environ["TZ"] = "UTC"
    root = os.path.realpath(tempfile.mkdtemp(prefix="krishiv-binaryfile-"))
    files = tree_files()
    for rel, data, _ in files:
        p = Path(root, rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    for d in DIRS:
        Path(root, d).mkdir()
    for rel, _, mtime in files:
        os.utime(Path(root, rel), ns=(mtime, mtime))
    for rel in UNREADABLE:
        Path(root, rel).chmod(0)

    base = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", f"{root}-warehouse")
        .getOrCreate()
    )
    base.sparkContext.setLogLevel("OFF")
    logging.getLogger("SQLQueryContextLogger").disabled = True
    if base.version != release:
        raise SystemExit(f"image runs Spark {base.version}, expected {release}")

    def norm(text: str) -> str:
        text = text.replace(f"{root}-warehouse", "<warehouse>").replace(root, R)
        return re.sub(r"@[0-9a-f]{5,}\b", "@<id>", text)

    def sub(text: str) -> str:
        return text.replace(R, root)

    def error(phase: str, e: Exception) -> dict:
        j = getattr(e, "_origin", None) or getattr(e, "java_exception", None)
        chain = []
        if j is None:
            chain.append({"class": f"python:{type(e).__name__}", "message": norm(str(e).splitlines()[0])})
        while j is not None and len(chain) < 8:
            link = {"class": j.getClass().getName()}
            try:
                cond = j.getCondition()
            except Exception:
                cond = None
            if cond is not None:
                link["condition"] = cond
                link["sqlstate"] = j.getSqlState()
                params = dict(j.getMessageParameters())
                link["parameters"] = {k: norm(str(v)) for k, v in sorted(params.items())}
            msg = j.getMessage()
            if msg and msg.startswith("requirement failed"):
                link["message"] = norm(" ".join(msg.split()))
            else:
                link["message"] = norm(msg.splitlines()[0]) if msg and msg.strip() else msg
            chain.append(link)
            j = j.getCause()
        return {"error": {"phase": phase, "chain": chain}}

    def value(v):
        if isinstance(v, (bytes, bytearray)):
            return {"hex": bytes(v).hex()}
        if isinstance(v, datetime.datetime):
            # collect() gives naive datetimes in the Python process's zone, which is UTC here.
            return v.strftime("%Y-%m-%d %H:%M:%S.%f")
        if hasattr(v, "asDict"):
            return {k: value(x) for k, x in v.asDict().items()}
        if isinstance(v, str):
            return norm(v)
        return v

    def reset(spark) -> None:
        for t in spark.catalog.listTables():
            if t.isTemporary:
                spark.catalog.dropTempView(t.name)
            else:
                spark.sql(f"DROP TABLE `{t.name}`")
        shutil.rmtree(f"{root}-warehouse", ignore_errors=True)

    def run(case: dict) -> dict:
        spark = base.newSession()
        reset(spark)
        phase = "analysis"
        try:
            for k, v in {**BASE_CONF, **case.get("conf", {})}.items():
                spark.conf.set(k, v)
            if "write" in case:
                phase = "execution"
                spark.range(1).write.format("binaryFile").save(sub(case["write"]))
                return {"ok": {"schema": [], "rows": []}}
            for s in case.get("setup", []):
                spark.sql(sub(s))
            if "read" in case:
                phase = "read"
                r = case["read"]
                reader = spark.read.options(**{k: sub(v) for k, v in r["options"].items()})
                if "schema" in r:
                    reader = reader.schema(r["schema"])
                reader.format("binaryFile").load([sub(p) for p in r["paths"]]).createOrReplaceTempView("t")
            phase = "analysis"
            df = spark.sql(sub(case["sql"]))
            schema = [
                {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields
            ]
            phase = "execution"
            rows = [[value(v) for v in row] for row in df.collect()]
            return {"ok": {"schema": schema, "rows": rows}}
        except Exception as e:
            return error(phase, e)

    results = [{**c, **run(c)} for c in cases()]
    head = {
        "format_version": FORMAT_VERSION,
        "spark_version": base.version,
        "image": IMAGES[release],
        "generator": GENERATOR,
        "tree": {
            "base_conf": BASE_CONF,
            "dirs": DIRS,
            "files": [
                {"path": p, "hex": d.hex(), "mtime_ns": t, **({"mode": "000"} if p in UNREADABLE else {})}
                for p, d, t in files
            ],
        },
    }
    text = json.dumps(head, indent=1, ensure_ascii=False)[:-2] + ',\n "cases": [\n'
    text += ",\n".join("  " + json.dumps(c, ensure_ascii=False) for c in results) + "\n ]\n}\n"
    sys.stdout.buffer.write(("@@BEGIN\n" + text + "@@END\n").encode())
    base.stop()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default=",".join(IMAGES))
    ap.add_argument("--inside", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.inside:
        inside(args.inside)
        return
    here = Path(__file__).resolve()
    for release in args.only.split(","):
        cmd = [
            *["docker", "run", "--rm", "-e", "TZ=UTC", "-e", "HOME=/tmp", "-v", f"{here.parent}:/work:ro"],
            IMAGES[release],
            *["/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "1g"],
            *["--conf", "spark.ui.enabled=false", f"/work/{here.name}", "--inside", release],
        ]
        run = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", timeout=1800, check=False)
        m = re.search(r"@@BEGIN\n(.*)@@END\n", run.stdout, re.S)
        if run.returncode != 0 or not m:
            sys.exit(f"Spark {release} did not complete:\n{run.stdout[-3000:]}\n{run.stderr[-5000:]}")
        doc = json.loads(m.group(1))
        out = here.parents[1] / "fixtures" / f"spark-{release}" / "binary-file.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(m.group(1), encoding="utf-8")
        print(f"wrote {len(doc['cases'])} cases against Spark {doc['spark_version']} -> {out}")


if __name__ == "__main__":
    main()
