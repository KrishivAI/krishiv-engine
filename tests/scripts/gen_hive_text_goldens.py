# SPDX-License-Identifier: Apache-2.0
"""What Spark reads from Hive text tables: LazySimpleSerDe (`STORED AS TEXTFILE`) and OpenCSVSerde.

Each case is one unpartitioned table over files whose bytes this script chooses. The fixture keeps the DDL, the serde's
parameters as the metastore holds them, the bytes (as latin-1 text, one character per byte), and Spark's schema and
rows in file order, or its error. A scalar is Spark's own `CAST(... AS STRING)`; an array, map or struct is `to_json`
of a struct that holds it as `v`, with NULL fields kept.

Two things Spark does that the DDL does not show: it drops `NULL DEFINED AS` (only the property
`serialization.null.format`, of the serde or the table, changes the NULL text), and it reads a timestamp in the zone of
the JVM, not of the session. So the JVM's zone is pinned here and differs from the session's.

Run in a one-off container, with an embedded Derby metastore that is gone afterwards:

    docker run --rm --network none --hostname localhost --cpus 2 -v $PWD/tests/scripts:/gen:ro -v OUT:/out \
        apache/spark:4.2.0 /opt/spark/bin/spark-submit --driver-java-options -Duser.timezone=Europe/Berlin \
        /gen/gen_hive_text_goldens.py /out/hive-text.json

The output is `tests/fixtures/spark-4.2.0/hive-text.json`, and `tests/fixtures/spark-3.5.9/hive-text.json` for 3.5.9,
which prints some floats and zero decimals differently and names other errors for a refused CREATE TABLE.
"""

import bz2
import gzip
import json
import pathlib
import random
import sys

from pyspark.sql import SparkSession

OUT = pathlib.Path(sys.argv[1])
WH = pathlib.Path("/tmp/wh")

spark = (
    SparkSession.builder.appName("hive-text-goldens")
    .master("local[1]")
    .config("spark.sql.warehouse.dir", str(WH))
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.enabled", "false")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=/tmp/metastore;create=true")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
sql("SHOW DATABASES").collect()
jvm = spark._jvm
conf = jvm.org.apache.hadoop.hive.conf.HiveConf(
    spark._jsc.hadoopConfiguration(), jvm.java.lang.Class.forName("org.apache.hadoop.hive.conf.HiveConf")
)
hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf)

cases = {}


def failure(e):
    condition = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
    if name := condition and condition():
        return {"error": name, "message": str(e).splitlines()[0][:300]}
    cause, classes = getattr(e, "java_exception", None), []
    while cause is not None and len(classes) < 10:
        classes.append(cause.getClass().getName())
        cause = cause.getCause()
    return {"error": type(e).__name__, "causes": classes}


def shown(field):
    if field.dataType.typeName() in ("array", "map", "struct"):
        return f"to_json(named_struct('v', `{field.name}`), map('ignoreNullFields', 'false')) AS `{field.name}`"
    return f"CAST(`{field.name}` AS STRING) AS `{field.name}`"


def case(name, columns, clause, files):
    """`files` is the bytes of the one file, or a dict of file name to bytes."""
    if isinstance(files, bytes):
        files = {"data": files}
    ddl = f"CREATE TABLE {name} ({columns}) {clause}"
    out: dict[str, object] = {"ddl": ddl, "files": {f: b.decode("latin-1") for f, b in files.items()}}
    cases[name] = out
    try:
        sql(ddl)
    except Exception as e:
        out["refused"] = failure(e)
        return
    for file, data in files.items():
        (WH / name / file).write_bytes(data)
    table = hms.getTable("default", name)
    sd = table.getSd()
    kept = ("serialization.", "skip.")
    out["table_parameters"] = {k: v for k, v in sorted(dict(table.getParameters()).items()) if k.startswith(kept)}
    out["input_format"] = sd.getInputFormat()
    out["serde"] = sd.getSerdeInfo().getSerializationLib()
    out["serde_parameters"] = dict(sorted(dict(sd.getSerdeInfo().getParameters()).items()))
    try:
        frame = spark.table(name)
        out["schema"] = [[f.name, f.dataType.simpleString()] for f in frame.schema]
        out["rows"] = [[*r] for r in frame.selectExpr(*[shown(f) for f in frame.schema]).collect()]
    except Exception as e:
        out.update(failure(e))


TEXT = "STORED AS TEXTFILE"


def values(name, type_name, tokens, clause=TEXT):
    """One row per token, after a column that numbers it."""
    lines = [str(n).encode() + b"\x01" + (t if isinstance(t, bytes) else t.encode()) for n, t in enumerate(tokens)]
    case(name, f"n INT, v {type_name}", clause, b"\n".join(lines) + b"\n")


INTEGERS = [
    "0",
    "-0",
    "7",
    "+7",
    "-7",
    " 6",
    "6 ",
    "6.0",
    "6.9",
    "-6.9",
    "6.",
    ".6",
    "6.x",
    "1e2",
    "007",
    "0x1F",
    "",
    "\\N",
]
INTEGERS += ["abc", "+", "-", ".", "--1", "1_000", "1,000", "6L", "\t6", "٣", "null", "NULL", "true", "6\r"]
values("int_tinyint", "TINYINT", [*INTEGERS, "127", "128", "-128", "-129", "300", "127.9", "128.0"])
values("int_smallint", "SMALLINT", [*INTEGERS, "32767", "32768", "-32768", "-32769", "65536"])
values("int_int", "INT", [*INTEGERS, "2147483647", "2147483648", "-2147483648", "-2147483649", "4294967296"])
values(
    "int_bigint",
    "BIGINT",
    [
        *INTEGERS,
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "-9223372036854775809",
        "18446744073709551616",
    ],
)
FLOATS = [
    "0",
    "-0",
    "-0.0",
    "1.5",
    "+1.5",
    " 1.5",
    "1.5 ",
    "\t1.5",
    "1e3",
    "1E3",
    "1e",
    "1e+3",
    ".5",
    "5.",
    ".",
    "",
    "\\N",
]
FLOATS += [
    "NaN",
    "nan",
    "-NaN",
    "+NaN",
    "Infinity",
    "-Infinity",
    "+Infinity",
    "infinity",
    "inf",
    "Inf",
    "1.5f",
    "1.5d",
    "1.5D",
]
FLOATS += ["0x1p3", "0x10", "1e400", "-1e400", "1e-400", "3.4028236e38", "0.1", "1,5", "abc", "1.17549435E-38", "1.5\r"]
FLOATS += ["16777217", "123456789012345678901234567890", "4.9e-324", "\x001.5", "1.5\x0b", " ", "1 5", "NaN ", " NaN"]
values("float_float", "FLOAT", FLOATS)
values("float_double", "DOUBLE", FLOATS)
DECIMALS = [
    "0",
    "-0",
    "1.25",
    "1.255",
    "-1.255",
    "1.245",
    " 1.25",
    "1.25 ",
    "+1.25",
    "1e2",
    "1E-1",
    "12345678.99",
    "123456789",
]
DECIMALS += [
    "99999999.994",
    "99999999.995",
    "",
    "\\N",
    "abc",
    ".5",
    "5.",
    ".",
    "1,5",
    "1.25d",
    "0001.10",
    "1.25\r",
    "\t1",
    "1e999",
]
DECIMALS += ["-", "NaN", "0x1", "0.004", "0.005", "-0.005", "1e-50", "٣", "1" * 39, "0." + "1" * 45]
values("decimal_10_2", "DECIMAL(10,2)", DECIMALS)
values("decimal_38_18", "DECIMAL(38,18)", DECIMALS)
values("decimal_5_0", "DECIMAL(5,0)", [*DECIMALS, "2.5", "3.5", "99999.4", "99999.5"])
values(
    "boolean",
    "BOOLEAN",
    [
        "true",
        "TRUE",
        "True",
        "tRuE",
        "false",
        "FALSE",
        "False",
        " true",
        "true ",
        "t",
        "f",
        "T",
        "F",
        "1",
        "0",
        "yes",
        "no",
        "on",
        "off",
        "",
        "\\N",
        "truee",
        "fals",
        "true\r",
    ],
)
DATES = [
    "2024-01-02",
    "2024-1-2",
    "24-1-2",
    "02024-01-02",
    "2024-02-30",
    "2024-13-01",
    "2024-00-10",
    "2024-01-00",
    " 2024-01-02",
]
DATES += [
    "2024-01-02 ",
    "2024-01-02 03:04:05",
    "2024-01-02T03:04:05",
    "2024/01/02",
    "20240102",
    "",
    "\\N",
    "abc",
    "2024-01",
]
DATES += [
    "2024",
    "0001-01-01",
    "0000-01-01",
    "-0001-01-01",
    "1582-10-04",
    "1582-10-10",
    "1582-10-15",
    "9999-12-31",
    "10000-01-01",
]
DATES += [
    "+2024-01-02",
    "2024-01-02x",
    "2024-01-32",
    "2023-02-29",
    "1900-02-29",
    "2024-01-02\r",
    "2024-001-02",
    "٢٠٢٤-01-02",
]
values("date", "DATE", DATES)
STAMPS = ["2024-01-02 03:04:05", "2024-01-02 03:04:05.1", "2024-01-02 03:04:05.123456", "2024-01-02 03:04:05.123456789"]
STAMPS += ["2024-01-02 03:04:05.1234567891", "2024-01-02T03:04:05", "2024-01-02", "2024-01-02 03:04", "2024-1-2 3:4:5"]
STAMPS += [
    "2024-01-02 03:04:05Z",
    "2024-01-02 03:04:05+01:00",
    "2024-01-02 03:04:05 UTC",
    " 2024-01-02 03:04:05",
    "2024-01-02 03:04:05 ",
]
STAMPS += [
    "2024-02-30 00:00:00",
    "2024-13-01 00:00:00",
    "2024-01-02 24:00:00",
    "2024-01-02 23:59:60",
    "2024-01-02 03:60:00",
    "",
    "\\N",
]
STAMPS += ["1704186245", "1704186245000", "abc", "2024-03-10 02:30:00", "2024-11-03 01:30:00", "0001-01-01 00:00:00"]
STAMPS += [
    "1582-10-10 00:00:00",
    "1582-10-04 00:00:00",
    "1883-11-18 12:00:00",
    "9999-12-31 23:59:59.999999",
    "10000-01-01 00:00:00",
]
STAMPS += [
    "2024-01-02  03:04:05",
    "2024-01-02 03:04:05.",
    "2024-01-02 03:04:05,5",
    "24-01-02 03:04:05",
    "2024-01-02 03:04:05\r",
]
STAMPS += ["1969-12-31 23:59:59.9999999", "0000-01-01 00:00:00", "-0001-01-01 00:00:00", "NULL", "null"]
values("timestamp", "TIMESTAMP", STAMPS)
for label, formats in (
    ("iso", "yyyy-MM-dd'T'HH:mm:ss"),
    ("millis", "millis"),
    ("two", "yyyy-MM-dd'T'HH:mm:ss,MM/dd/yyyy"),
):
    serde = "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' WITH SERDEPROPERTIES "
    values(
        f"timestamp_formats_{label}",
        "TIMESTAMP",
        [*STAMPS[:9], "1704186245123", "01/02/2024", "1", "-1"],
        f"{serde}('timestamp.formats'=\"{formats}\") {TEXT}",
    )
values("timestamp_ntz", "TIMESTAMP_NTZ", ["2024-01-02 03:04:05"])
STRINGS: list[str | bytes] = [
    "a",
    "",
    "\\N",
    "NULL",
    "null",
    " a ",
    '"a"',
    "'a'",
    "a\\",
    "\\",
    "\\\\",
    "\\n",
    "\\t",
    "a\\Nb",
    "\\N ",
    "é",
    "日本",
    "a\rb",
]
STRINGS += [
    b"\xff",
    b"a\xc3",
    b"\xe6\x97",
    b"\xed\xa0\x80",
    b"\xf0\x9f\x98\x80",
    b"a\x00b",
    b"\xef\xbb\xbfa",
    "a\r",
    "\r",
]
values("string", "STRING", STRINGS)
WIDTHS = ["a", "abc", "abcd", "", "\\N", " a", "a  ", "ab   ", "éèê", "éèêë", "😀😀😀", "😀😀😀😀"]
values("char_3", "CHAR(3)", WIDTHS)
values("varchar_3", "VARCHAR(3)", WIDTHS)
values(
    "binary",
    "BINARY",
    ["YWI=", "YWI", "YQ==", "a b", "!!!", "", "\\N", "abc", "YWJj", "YW\\Jj", b"\xff\xfe", "YWJjZA==x"],
)

# Rows and lines.
AB = "a INT, b STRING, c INT"
case("lines_short_and_long", AB, TEXT, b"1\x01x\x012\n1\n1\x01\n\x01\n\n1\x01x\x012\x013\x014\n\x01\x01\x01\n")
case("lines_no_last_newline", AB, TEXT, b"1\x01x\x012\n3\x01y\x014")
case("lines_crlf", AB, TEXT, b"1\x01x\x012\r\n3\x01y\x014\r\n\r\n")
case("lines_cr", AB, TEXT, b"1\x01x\x012\r3\x01y\x014\r\r5\x01z\x016")
case("lines_cr_at_end", AB, TEXT, b"1\x01x\x012\r")
case("lines_empty_single_string", "s STRING", TEXT, b"\n\na\n\n")
case("lines_empty_single_int", "i INT", TEXT, b"\n1\n\n")
case("lines_empty_file", AB, TEXT, b"")
case("lines_only_newline", AB, TEXT, b"\n")
case("lines_bom", AB, TEXT, b"\xef\xbb\xbf1\x01x\x012\n3\x01y\x014\n")
case(
    "lines_header_property",
    AB,
    f"{TEXT} TBLPROPERTIES ('skip.header.line.count'='1', 'skip.footer.line.count'='1')",
    b"a\x01b\x01c\n1\x01x\x012\n3\x01y\x014\n",
)
ROW = b"1\x01x\x012\n"
case("files_hidden_and_others", AB, TEXT, {"a.txt": ROW, "_b": ROW, ".c": ROW, "d.csv": ROW, "e": ROW})
case("files_compressed", AB, TEXT, {"a.gz": gzip.compress(ROW, mtime=0), "b.bz2": bz2.compress(ROW), "c.gzip": ROW})
case("files_not_really_gzip", AB, TEXT, {"a.gz": ROW})

# Delimiters, escapes and NULL text.
D = "ROW FORMAT DELIMITED "
case("delim_comma", AB, f"{D}FIELDS TERMINATED BY ',' {TEXT}", b'1,x,2\n1,"x,y",2\n1,x\\,y,2\n1, x ,2\n')
case("delim_tab", AB, f"{D}FIELDS TERMINATED BY '\\t' {TEXT}", b"1\tx\t2\n")
case("delim_number", AB, f"{D}FIELDS TERMINATED BY '44' {TEXT}", b"1,x,2\n14x42\n")
case("delim_octal", AB, f"{D}FIELDS TERMINATED BY '\\001' {TEXT}", b"1\x01x\x012\n")
case("delim_two_characters", AB, f"{D}FIELDS TERMINATED BY '||' {TEXT}", b"1||x||2\n1|x|2\n")
case("delim_high_byte", AB, f"{D}FIELDS TERMINATED BY '\\u00e9' {TEXT}", "1éxé2\n".encode() + b"1\xe9x\xe92\n")
case("delim_negative_number", AB, f"{D}FIELDS TERMINATED BY '-2' {TEXT}", b"1\xfex\xfe2\n1-x-2\n")
case("delim_empty", AB, f"{D}FIELDS TERMINATED BY '' {TEXT}", b"1x2\n1\x01x\x012\n")
case("delim_line_other", AB, f"{D}FIELDS TERMINATED BY ',' LINES TERMINATED BY '|' {TEXT}", b"1,x,2\n")
ESC = [
    b"a\\,b",
    b"a\\\\b",
    b"\\N",
    b"\\\\N",
    b"a\\nb",
    b"a\\rb",
    b"a\\tb",
    b"a\\",
    b"\\",
    b"\\\\",
    b"a\\xb",
    b"",
    b"\\a",
    b"a\\0b",
]
for label, escape in (("backslash", "\\\\"), ("other", "#"), ("quote", '"')):
    lines = b"".join(b"%d,%s,9\n" % (n, t.replace(b"\\", escape[-1:].encode())) for n, t in enumerate(ESC))
    case(f"escape_{label}", AB, f"{D}FIELDS TERMINATED BY ',' ESCAPED BY '{escape}' {TEXT}", lines)
case(
    "escape_numbers",
    "a INT, b DOUBLE, c DATE, d DECIMAL(5,2), e BOOLEAN",
    f"{D}FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' {TEXT}",
    b"\\1,1\\.5,2024\\-01-02,1\\.5,\\true\n\\N,\\N,\\N,\\N,\\N\n",
)
case(
    "null_defined_as",
    AB,
    f"{D}FIELDS TERMINATED BY ',' NULL DEFINED AS 'nil' {TEXT}",
    b"nil,nil,nil\n1,\\N,2\n1,NIL,2\n1,nil ,2\n",
)
case("null_empty", AB, f"{D}FIELDS TERMINATED BY ',' NULL DEFINED AS '' {TEXT}", b",,\n1,\\N,2\n\n")
case(
    "null_escaped",
    AB,
    f"{D}FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' NULL DEFINED AS 'n,l' {TEXT}",
    b"1,n\\,l,2\n1,n,l,2\n",
)
S = "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' WITH SERDEPROPERTIES "
case(
    "option_last_takes_rest",
    AB.replace("c INT", "c STRING"),
    f"{S}('field.delim'=',', 'serialization.last.column.takes.rest'='true') {TEXT}",
    b"1,x,y,z\n1,x\n",
)
case("option_encoding", AB, f"{S}('field.delim'=',', 'serialization.encoding'='ISO-8859-1') {TEXT}", b"1,\xe9,2\n")
case("option_encoding_gbk", AB, f"{S}('field.delim'=',', 'serialization.encoding'='GBK') {TEXT}", b"1,\xc4\xe3,2\n")
case("option_encoding_unknown", AB, f"{S}('field.delim'=',', 'serialization.encoding'='nope') {TEXT}", b"1,x,2\n")
case(
    "option_extended_boolean",
    "b BOOLEAN",
    f"{S}('hive.lazysimple.extended_boolean_literal'='true') {TEXT}",
    b"t\nT\nf\nF\n1\n0\ntrue\nyes\n",
)
case("option_format_only", AB, f"{S}('serialization.format'=',') {TEXT}", b"1,x,2\n")
case("option_format_and_field", AB, f"{S}('serialization.format'=',', 'field.delim'='|') {TEXT}", b"1|x|2\n1,x,2\n")

# Nested values: \x02 splits items and struct fields, \x03 map keys, deeper levels go on from \x04.
case("nested_array", "v ARRAY<INT>", TEXT, b"1\x022\x023\n\n\\N\n1\n1\x02\x023\n1\x02\\N\x02x\n\x02\n1\x022\x02\n")
case("nested_array_string", "v ARRAY<STRING>", TEXT, b"a\x02b\n\n\\N\n\x02\na\x02\n\\N\x02b\n")
case(
    "nested_map",
    "v MAP<STRING,INT>",
    TEXT,
    b"a\x031\x02b\x032\n\n\\N\na\na\x03\na\x031\x02a\x032\n\\N\x031\n\x031\na\x031\x032\n\x02\na\x031\x02\n\x03\n",
)
case("nested_map_int_key", "v MAP<INT,STRING>", TEXT, b"1\x03a\x02x\x03b\n1\x03a\x0201\x03b\n")
case("nested_struct", "v STRUCT<a:INT,b:STRING>", TEXT, b"1\x02x\n\n\\N\n1\n1\x02\n1\x02x\x02y\nq\x02\\N\n\x02\n")
case(
    "nested_two_levels",
    "v ARRAY<ARRAY<INT>>, w MAP<STRING,ARRAY<INT>>, x STRUCT<a:ARRAY<INT>,m:MAP<STRING,INT>>",
    TEXT,
    b"1\x032\x023\x01k\x031\x042\x02l\x033\x011\x032\x02k\x041\x03l\x042\n\x02\x01k\x01\n",
)
case(
    "nested_own_delimiters",
    "id INT, v ARRAY<INT>, w MAP<STRING,INT>, x STRUCT<a:INT,b:ARRAY<INT>>",
    f"{D}FIELDS TERMINATED BY '|' COLLECTION ITEMS TERMINATED BY ',' MAP KEYS TERMINATED BY ':' {TEXT}",
    b"1|1,2|a:1,b:2|1,2:3\n",
)
case(
    "nested_escaped",
    "v ARRAY<STRING>, w MAP<STRING,STRING>",
    f"{D}FIELDS TERMINATED BY '|' ESCAPED BY '\\\\' COLLECTION ITEMS TERMINATED BY ',' "
    f"MAP KEYS TERMINATED BY ':' {TEXT}",
    b"a\\,b,c\\|d|k\\:1:v\\,1,l:\\N\n",
)
case(
    "nested_null_text",
    "v ARRAY<STRING>, w STRUCT<a:STRING,b:INT>",
    f"{D}FIELDS TERMINATED BY '|' COLLECTION ITEMS TERMINATED BY ',' NULL DEFINED AS 'nil' {TEXT}",
    b"nil,b|nil,nil\nnil|nil\n",
)
DEEP = "INT"
for level in range(1, 10):
    DEEP = f"ARRAY<{DEEP}>"
    if level in (6, 7, 8, 9):
        case(f"nested_depth_{level}", f"v {DEEP}", TEXT, b"1\n")

NIL = "'field.delim'=',', 'collection.delim'=':', 'serialization.null.format'='nil'"
case("null_property_serde", AB, f"{S}({NIL}) {TEXT}", b"nil,nil,nil\n1,\\N,2\n1,,2\n\n")
case(
    "null_property_table",
    AB,
    f"{D}FIELDS TERMINATED BY ',' {TEXT} TBLPROPERTIES ('serialization.null.format'='nil')",
    b"nil,nil,nil\n1,\\N,2\n",
)
case(
    "null_property_both",
    AB,
    f"{S}({NIL}) {TEXT} TBLPROPERTIES ('serialization.null.format'='zip')",
    b"nil,nil,nil\n1,zip,2\n",
)
case("null_property_empty", AB, f"{S}('field.delim'=',', 'serialization.null.format'='') {TEXT}", b",,\n1,\\N,2\n\n")
case(
    "null_property_nested",
    "v ARRAY<STRING>, w STRUCT<a:STRING,b:INT>",
    f"{S}({NIL}) {TEXT}",
    b"nil:b,nil:nil\nnil,nil\n",
)

# OpenCSVSerde.
CSV = "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'"
LINES = b'1,x,2\n"1","x,y","2"\n1,"x""y",2\n1,"x\\"y",2\n1,x\\,y,2\n1,\\N,2\n1,,2\n1,"",2\n1\n\n'
LINES += b'1,x,2,3\n 1 , x , 2 \n1,"x" ,2\n'
LINES += b'1, "x",2\n1,x"y,2\n1,x"y"z,2\n1,\'x\',2\n1,x\\\\y,2\n1,x\\ny,2\n1,\xff,2\n1,"x\n3,y",4\n5,z,6\n1,"open,2\n'
case("csv_default", AB, f"{CSV} {TEXT}", LINES)
case("csv_types", "a INT, b DATE, c ARRAY<INT>", f"{CSV} {TEXT}", b"1,2024-01-02,3\n")
case(
    "csv_own_characters",
    AB,
    f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='|', 'quoteChar'=\"'\", 'escapeChar'='#') {TEXT}",
    b"1|x|2\n'1'|'x|y'|'2'\n1|'x#'y'|2\n1|\"x\"|2\n1|x\\y|2\n1|x''y|2\n",
)
case("csv_tab", AB, f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='\\t') {TEXT}", b"1\tx\t2\n")
case("csv_long_separator", AB, f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='||') {TEXT}", b"1||x||2\n1|x|2\n")
case("csv_empty_separator", AB, f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='') {TEXT}", b"1,x,2\n")
case("csv_quote_is_escape", AB, f"{CSV} WITH SERDEPROPERTIES ('escapeChar'='\"') {TEXT}", b'1,"x""y",2\n1,x\\y,2\n')
case("csv_same_characters", AB, f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='\"') {TEXT}", b'1"x"2\n')
case("csv_header_property", AB, f"{CSV} {TEXT} TBLPROPERTIES ('skip.header.line.count'='1')", b"a,b,c\n1,x,2\n")
case("csv_crlf_and_gzip", AB, f"{CSV} {TEXT}", {"a": b"1,x,2\r\n3,y,4\r\n", "b.gz": gzip.compress(b"5,z,6\n", mtime=0)})

# Corners the reader depends on.
MORE_INTEGERS = ["+.", "-.", "+.0", ".", "..", "1.2.3", "1.-2", "N123", "NUL1", "0000000000000000000000001", "1.\u0663"]
values("more_int", "INT", MORE_INTEGERS)
MORE_FLOATS = [
    "N1.5",
    "NaN\x0b",
    "NaN\t ",
    "Nan1",
    "1f",
    ".f",
    "1.f",
    "1ff",
    "0x1.8p1f",
    "0X1P-2",
    "0x1p",
    "-0x1p1",
    "\u0661",
    "1e5\x01",
    "\x7f1",
]
values("more_float", "FLOAT", MORE_FLOATS)
values("more_double", "DOUBLE", MORE_FLOATS)
NINES = "0." + "004" + "9" * 40
MORE_DECIMALS = [
    NINES,
    "0.0049",
    "0.00" + "4" + "9" * 34,
    "+.5",
    "+",
    "1e",
    "1e+2",
    "1e-2",
    "1.5e1.5",
    "00000000000000000000000000000000000000000000001.5",
    "1.50000000000000000000000000000000000000000000000",
    "1e2147483648",
    "1e-2147483649",
    "0e999",
    "0e99999999999",
    "1.2.3",
    "\x001",
    "12345678901234567890123456789012345678.4",
    "1E+007",
    "1_0",
    "5e-3",
    "0." + "9" * 38,
    "0.5" + "0" * 37,
    "0.4" + "9" * 37,
    "49999999999999999999999999999999999999999e-43",
]
values("more_decimal_10_2", "DECIMAL(10,2)", MORE_DECIMALS)
values("more_decimal_38_0", "DECIMAL(38,0)", MORE_DECIMALS)
values("more_decimal_38_38", "DECIMAL(38,38)", MORE_DECIMALS)
DAYS = ["1582-10-05", "1582-10-14", "1582-10-31", "1582-09-31", "1582-09-30", "1582-02-30", "1500-02-29", "1500-02-30"]
DAYS += ["1581-12-31", "1583-02-29", "1700-02-29", "0004-02-29", "0004-02-30", "0001-02-29", "0000-02-29", "0000-02-30"]
DAYS += ["2024-+1-02", "2024-1-+2", "2024--1-2", "+024-01-02", "-024-01-02", "2024-02-31", "2024-04-31", "2024-12-31"]
DAYS += ["2024-1-", "2024-1", "2024--1", "2024-1-2-", "\x002024-01-02", "9999-02-31"]
values("more_date", "DATE", DAYS)
TIMES = [
    "+3:04:05",
    "-3:04:05",
    "3:-4:05",
    "3:04:-5",
    "100:00:00",
    "3:04:05.+5",
    "3:04:05.5 ",
    "3:04:05.5x",
    "03:04:05:06",
]
TIMES += [
    "3:04",
    "3::5",
    ":4:5",
    "3:4:",
    "2147483647:0:0",
    "3000000000:0:0",
    "03:04:05.000000001",
    "003:0004:00005",
    "\u0663:04:05",
]
MORE_TIMES = [f"{d} 12:00:00" for d in DAYS] + [f"2024-01-02 {t}" for t in TIMES] + ["\t\x002024-01-02 03:04:05\x01"]
values("more_timestamp", "TIMESTAMP", MORE_TIMES)
values(
    "more_binary",
    "BINARY",
    [
        "a",
        "=",
        "==",
        "a=",
        "YW",
        "YWJjZ",
        "YW Jj",
        " ",
        "    ",
        "YWJj\t",
        "YWJj-",
        "YWJj_w",
        "YWJj/w",
        "YW=Jj",
        "Y=WJj",
        "\\",
    ],
)
values("more_boolean", "BOOLEAN", ["trUE", "nULL", "\\Nx", "fALSe", "true ", "\x00true"])
values("more_varchar", "VARCHAR(2)", [b"\xff\xfea", "a\u0301b", "  a", "\\Nab"])
values("more_char", "CHAR(2)", [b"\xff\xfea", "a\u0301b", "   ", "\\Nab"])
ESCAPED = "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' STORED AS TEXTFILE"
case("more_escape_at_end", "a STRING, b STRING", ESCAPED, b"x,a\\\nx,\\\nx,a\\\\\nx\\,\nx,\\\\\\\n")
case("more_escape_binary", "a BINARY, b CHAR(3), c VARCHAR(2)", ESCAPED, b"YW\\Jj,a\\,b,\\,ab\n\\N,\\N,\\N\n")
case("more_escape_map", "a MAP<STRING,STRING>", ESCAPED, b"k\\n\x03v\\\x02w\x02k\\n\x03x\n")
KEYS = "a MAP<DOUBLE,INT>, b MAP<DATE,INT>, c MAP<BOOLEAN,INT>, d MAP<DECIMAL(5,2),INT>, e MAP<CHAR(3),INT>"
KEY_ROW = b"1\x031\x021.0\x032\x02NaN\x033\x02NaN\x034\x020\x035\x02-0\x036\x01"
KEY_ROW += b"2024-1-1\x031\x022024-01-01\x032\x01true\x031\x02TRUE\x032\x02x\x033\x01"
KEY_ROW += b"1\x031\x021.00\x032\x021.001\x033\x01a\x031\x02a \x032\n"
case("more_map_keys", KEYS, TEXT, KEY_ROW)
case(
    "more_last_takes_rest",
    "a INT, b ARRAY<STRING>",
    f"{S}('serialization.last.column.takes.rest'='TRUE') {TEXT}",
    b"1\x01a\x02b\x01c\n1\n",
)
case("more_escape_empty", AB, f"{S}('field.delim'=',', 'escape.delim'='') {TEXT}", b"1,a\\,b,2\n")
case("more_escape_number", AB, f"{S}('field.delim'=',', 'escape.delim'='35') {TEXT}", b"1,a#,b,2\n")
case(
    "more_latin1",
    AB,
    f"{S}('field.delim'='\u00e9', 'serialization.encoding'='ISO-8859-1') {TEXT}",
    b"1\xe9x\xe9\x32\n1,\xc3\xa9,2\n",
)
case("more_utf8_name", AB, f"{S}('field.delim'=',', 'serialization.encoding'='utf-8') {TEXT}", b"1,\xff,2\n")

case("more_float_keys", "a MAP<FLOAT,INT>", TEXT, b"0\x031\x02-0\x032\x02NaN\x033\x02NaN\x034\n-0\x031\x020\x032\n")
case(
    "more_nested_takes_rest",
    "a INT, b STRUCT<x:INT,y:STRING>, c INT",
    f"{S}('serialization.last.column.takes.rest'='true') {TEXT}",
    b"1\x012\x02p\x02q\x013\n",
)

# HiveDecimal's own reading of long digits and exponents.
EXPONENTS = [f"{m}e{e}" for m in ("0", "0.0", "00.10", "1", "12.5") for e in (1, 2, 36, 37, 38, 39, 40, 99, 100, 999)]
EXPONENTS += [
    f"{m}e-{e}" for m in ("0", "1", "5", "9" * 38) for e in (1, 37, 38, 39, 40, 75, 76, 77, 99, 100, 999, 9999)
]
EXPONENTS += [f"1e-{e}" for e in (10000, 99999, 999999999, 2147483647, 2147483648)]
DIGITS = random.Random(7)


def digits(most):
    return "".join(DIGITS.choices("0123456789", k=DIGITS.randint(0, most))) or "0"


def number(whole, fraction, exponent):
    lead = DIGITS.choice(["", "", "-", "0", "000"])
    tail = "." + digits(fraction) if DIGITS.random() < 0.7 else ""
    return lead + digits(whole) + tail + (f"e{DIGITS.randint(-exponent, exponent)}" if DIGITS.random() < 0.6 else "")


EXPONENTS += [number(*DIGITS.choice([(4, 6, 6), (40, 6, 45), (6, 45, 45), (40, 45, 12)])) for _ in range(900)]
values("decimal_soup_38_18", "DECIMAL(38,18)", EXPONENTS)
values("decimal_soup_38_38", "DECIMAL(38,38)", EXPONENTS)
values("decimal_soup_12_3", "DECIMAL(12,3)", EXPONENTS)

# OpenCSVSerde against lines made of its special characters.
RANDOM = random.Random(42)
SOUP = ['"', '"', ",", ",", "\\", " ", "a", "b", "\t", "\u00e9", "\U0001f600"]
SOUP_LINES = ["".join(RANDOM.choices(SOUP, k=RANDOM.randint(1, 14))) for _ in range(1500)]
case("csv_soup", AB, f"{CSV} {TEXT}", ("\n".join(SOUP_LINES) + "\n").encode())
OWN = f"{CSV} WITH SERDEPROPERTIES ('separatorChar'='a', 'quoteChar'='b', 'escapeChar'=',') {TEXT}"
case("csv_soup_own", AB, OWN, ("\n".join(SOUP_LINES[:600]) + "\n").encode())
case("csv_encoding", AB, f"{CSV} WITH SERDEPROPERTIES ('serialization.encoding'='ISO-8859-1') {TEXT}", b"1,\xe9,2\n")
case("csv_null_property", AB, f"{CSV} WITH SERDEPROPERTIES ('serialization.null.format'='x') {TEXT}", b"1,x,2\n")
# LazySimpleSerDe against lines made of its separators.
BITS = [b"\x01", b"\x02", b"\x02", b"\x03", b"\x03", b"\\", b"\\N", b"1", b"2", b"n", b"a"]
BIT_LINES = [b"".join(RANDOM.choices(BITS, k=RANDOM.randint(0, 14))) for _ in range(1500)]
NESTED = "a ARRAY<STRING>, b MAP<STRING,STRING>, c STRUCT<x:INT,y:ARRAY<INT>>"
case("nested_soup", NESTED, TEXT, b"\n".join(BIT_LINES) + b"\n")
ESCAPED_NESTED = f"{S}('escape.delim'='\\\\') {TEXT}"
case("nested_soup_escaped", NESTED, ESCAPED_NESTED, b"\n".join(BIT_LINES) + b"\n")

OUT.write_text(
    json.dumps(
        {
            "format_version": 1,
            "generator": "tests/scripts/gen_hive_text_goldens.py",
            "spark_version": spark.version,
            "session_time_zone": "America/New_York",
            "jvm_time_zone": jvm.java.util.TimeZone.getDefault().getID(),
            "cases": cases,
        },
        indent=1,
        ensure_ascii=True,
    )
    + "\n"
)
print("cases", len(cases))
spark.stop()
