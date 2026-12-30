# SPDX-License-Identifier: Apache-2.0
"""What Spark reads from partitioned Hive text tables whose partitions differ from the table.

`gen_hive_text_goldens.py` covers what a line means, `gen_hive_partition_goldens.py` partitions of Parquet and ORC.
This script covers what only the two together show: a partition with its own delimiters, NULL text, columns, serde or
format, and the values and folders of text partitions. The fixture keeps what the metastore holds (the raw Thrift table
and partitions), the bytes of each text file (as latin-1 text, one character per byte), and Spark's schema and rows,
or its error. Values are Spark's own `CAST(... AS STRING)`.

Run in a one-off container, with an embedded Derby metastore that is gone afterwards:

    docker run --rm --network none --hostname localhost --cpus 2 -v $PWD/tests/scripts:/gen:ro -v OUT:/out \
        apache/spark:4.2.0 /opt/spark/bin/spark-submit --driver-java-options -Duser.timezone=UTC \
        /gen/gen_hive_text_partition_goldens.py /out/hive-text-partitions.json

The output is `tests/fixtures/spark-4.2.0/hive-text-partitions.json`, and the same name under `spark-3.5.9`.
`{WH}` in the JSON stands for the folder that holds `files`.
"""

import gzip
import json
import pathlib
import shutil
import sys

from pyspark.sql import SparkSession

OUT = pathlib.Path(sys.argv[1])
WH = pathlib.Path("/tmp/wh")
NULL_TEXT = "serialization.null.format"
MAPRED = "org.apache.hadoop.mapred"
LAZY = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
CSV = "org.apache.hadoop.hive.serde2.OpenCSVSerde"
PARQUET_IO = "org.apache.hadoop.hive.ql.io.parquet"

spark = (
    SparkSession.builder.appName("hive-text-partition-goldens")
    .master("local[2]")
    .config("spark.sql.warehouse.dir", str(WH))
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=/tmp/metastore;create=true")
    .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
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
FieldSchema = jvm.org.apache.hadoop.hive.metastore.api.FieldSchema

cases = {}


def storage(sd):
    serde = sd.getSerdeInfo()
    return {
        "location": sd.getLocation(),
        "input_format": sd.getInputFormat(),
        "serde": serde.getSerializationLib(),
        "serde_parameters": dict(sorted(dict(serde.getParameters()).items())),
        "columns": [[c.getName(), c.getType()] for c in sd.getCols()],
    }


def kept(parameters):
    keep = ("spark.sql.sources.", "spark.sql.partitionProvider", "serialization.", "field.", "escape.", "quoteChar")
    return {k: v for k, v in sorted(dict(parameters).items()) if k.startswith(keep)}


def metastore(name):
    table = hms.getTable("default", name)
    return {
        "table_type": table.getTableType(),
        "parameters": kept(table.getParameters()),
        "partition_keys": [[c.getName(), c.getType()] for c in table.getPartitionKeys()],
        "storage": storage(table.getSd()),
        "partitions": [
            {"values": list(p.getValues()), "parameters": kept(p.getParameters()), "storage": storage(p.getSd())}
            for p in (hms.listPartitions("default", name, -1) if table.getPartitionKeys() else [])
        ],
    }


def result(query):
    try:
        frame = sql(query)
        shown = frame.selectExpr(*[f"CAST(`{c}` AS STRING) AS `{c}`" for c in frame.columns])
        rows = sorted(([*r] for r in shown.collect()), key=lambda r: [(v is None, v or "") for v in r])
        return {"schema": [[f.name, f.dataType.simpleString(), f.nullable] for f in frame.schema], "rows": rows}
    except Exception as e:
        condition = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        if name := condition and condition():
            return {"error": name, "message": str(e).splitlines()[0][:300]}
        cause, classes = getattr(e, "java_exception", None), []
        while cause is not None and len(classes) < 10:
            classes.append(cause.getClass().getName())
            cause = cause.getCause()
        return {"error": type(e).__name__, "causes": classes}


def record(name, *where):
    """The whole table, and once more per filter."""
    sql(f"REFRESH TABLE {name}")
    queries = [f"SELECT * FROM {name}", *(f"SELECT * FROM {name} WHERE {w}" for w in where)]
    files = {}
    for root in (WH / name, WH / "elsewhere" / name):
        for path in sorted(root.rglob("*")):
            if path.is_file() and path.suffix != ".crc" and path.name != "_SUCCESS":
                files[str(path.relative_to(WH))] = path.read_bytes().decode("latin-1")
    cases[name] = {
        "metastore": metastore(name),
        "files": files,
        "queries": [{"sql": q, **result(q)} for q in queries],
    }


def table(name, columns, clause="", keys="k STRING", properties="", stored="TEXTFILE"):
    more = f"TBLPROPERTIES ({properties})" if properties else ""
    sql(f"CREATE TABLE {name} ({columns}) PARTITIONED BY ({keys}) {clause} STORED AS {stored} {more}")


def write(folder, data):
    """`data` is the bytes of the one file, or a dict of file name to bytes."""
    for file, content in (data if isinstance(data, dict) else {"part-0": data}).items():
        path = folder / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def plain_names(root):
    """Gives the files Spark wrote names without a random part, in the order of their bytes."""
    for folder in {p.parent for p in root.rglob("part-*")}:
        for n, path in enumerate(sorted(folder.glob("part-*"), key=lambda p: p.read_bytes())):
            path.rename(folder / f"part-{n}")


def part(name, value, data):
    write(WH / name / f"k={value}", data)
    sql(f"ALTER TABLE {name} ADD PARTITION (k='{value}')")


def alter(name, value, change):
    """Changes a partition in the metastore as another program would."""
    p = hms.getPartition("default", name, [value])
    change(p)
    hms.alter_partition("default", name, p)


def columns_of(*columns):
    return lambda p: p.getSd().setCols([FieldSchema(n, t, None) for n, t in columns])


def stored_as(input_format, output_format, serde, parameters=None):
    def change(p):
        sd = p.getSd()
        sd.setInputFormat(input_format)
        sd.setOutputFormat(output_format)
        sd.getSerdeInfo().setSerializationLib(serde)
        sd.getSerdeInfo().setParameters(parameters or {})

    return change


COMMA = "ROW FORMAT DELIMITED FIELDS TERMINATED BY ','"
WITH = f"ROW FORMAT SERDE '{LAZY}' WITH SERDEPROPERTIES"
TEXT_IO = (f"{MAPRED}.TextInputFormat", "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
AB = "a INT, b STRING, c STRING"
MIXED = b"1,x;y,z\n2;x,y;z\n"

# Delimiters.
table("own_delimiter", AB, COMMA)
part("own_delimiter", "a", MIXED)
part("own_delimiter", "b", MIXED)
sql("ALTER TABLE own_delimiter PARTITION (k='b') SET SERDEPROPERTIES ('field.delim'=';')")
record("own_delimiter", "k = 'a'", "k = 'b'")

table("table_delimiter_changed", AB, COMMA)
part("table_delimiter_changed", "a", MIXED)
sql("ALTER TABLE table_delimiter_changed SET SERDEPROPERTIES ('field.delim'=';')")
part("table_delimiter_changed", "b", MIXED)
record("table_delimiter_changed")

for name, clause in (("no_delimiter_in_partition", COMMA), ("no_delimiter_in_table", "")):
    table(name, AB, clause)
    part(name, "a", MIXED + b"3\x01x,y\x01z\n")
    given = {} if clause else {"field.delim": ","}
    alter(name, "a", lambda p, given=given: p.getSd().getSerdeInfo().setParameters(given))
    record(name)

table("partition_format_only", AB, f"{WITH} ('serialization.format'=';')")
part("partition_format_only", "a", MIXED)
alter("partition_format_only", "a", lambda p: p.getSd().getSerdeInfo().setParameters({"serialization.format": ","}))
record("partition_format_only")

table("table_field_over_partition_format", AB, COMMA)
part("table_field_over_partition_format", "a", MIXED)
alter(
    "table_field_over_partition_format",
    "a",
    lambda p: p.getSd().getSerdeInfo().setParameters({"serialization.format": ";"}),
)
record("table_field_over_partition_format")

table("escape_in_table_only", AB, f"{COMMA} ESCAPED BY '\\\\'")
part("escape_in_table_only", "a", b"1,a\\,b,c\n")
alter("escape_in_table_only", "a", lambda p: p.getSd().getSerdeInfo().setParameters({"field.delim": ","}))
record("escape_in_table_only")

# The NULL text, from the four places that can hold it. Each file has every spelling.
NULLS = b"1,\\N,t\n2,s,p\n3,q,\\N\n"


def null_text(name, table_property=None, table_serde=None, late=None, serde=None, parameter=None):
    given = f", '{NULL_TEXT}'='{table_serde}'" if table_serde else ""
    properties = f"'{NULL_TEXT}'='{table_property}'" if table_property else ""
    table(name, AB, f"{WITH} ('field.delim'=','{given})", properties=properties)
    part(name, "a", NULLS)
    part(name, "b", NULLS)
    if late:
        sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('{NULL_TEXT}'='{late}')")
    if serde:
        sql(f"ALTER TABLE {name} PARTITION (k='b') SET SERDEPROPERTIES ('{NULL_TEXT}'='{serde}')")
    if parameter:
        alter(name, "b", lambda p: p.putToParameters(NULL_TEXT, parameter))
    record(name)


null_text("null_table", table_property="t")
null_text("null_table_late", late="t")
null_text("null_table_serde", table_serde="s")
null_text("null_table_and_its_serde", table_property="t", table_serde="s")
null_text("null_partition_serde", serde="p")
null_text("null_table_and_partition_serde", table_property="t", serde="p")
null_text("null_partition_parameter", parameter="q")
null_text("null_all", table_property="t", table_serde="s", serde="p", parameter="q")

table("delimiter_in_parameters", AB, "", properties="'field.delim'=','")
part("delimiter_in_parameters", "a", MIXED)
part("delimiter_in_parameters", "b", MIXED)
alter("delimiter_in_parameters", "b", lambda p: p.putToParameters("field.delim", ";"))
record("delimiter_in_parameters")

# The same places for a table without partitions, which has only two of them.
PLAIN = "'field.delim'=';', 'escape.delim'='#', 'serialization.last.column.takes.rest'='true'"
for name, clause in (
    ("unpartitioned_parameters", ""),
    ("unpartitioned_parameters_and_serde", f"{WITH} ('field.delim'=',')"),
    ("unpartitioned_csv_parameters", f"ROW FORMAT SERDE '{CSV}'"),
):
    sql(f"CREATE TABLE {name} ({AB}) {clause} STORED AS TEXTFILE TBLPROPERTIES ({PLAIN}, 'quoteChar'='x')")
    write(WH / name, b"1;a#;b;c;d\n2,xe,fx,g,h\n")
    record(name)
table("csv_parameters", AB, f"ROW FORMAT SERDE '{CSV}'", properties="'quoteChar'='x'")
part("csv_parameters", "a", b"2,xe,fx,g\n")
record("csv_parameters")

# Columns. A partition keeps the ones it was made with.
table("added_column", "a INT, b STRING", COMMA)
part("added_column", "a", b"1,x,old\n2,y\n")
sql("ALTER TABLE added_column ADD COLUMNS (c STRING)")
part("added_column", "b", b"3,z,new\n4\n")
record("added_column")

VALUES = b"007,007,1.255,2024-01-02,true\n 6,6.9,x,2024-1-2,T\nabc,,\\N,2024-02-30,FALSE\n300,1e3,-0.5,x,1\n"
TYPED = "a INT, b STRING, c DECIMAL(5,2), d DATE, e BOOLEAN"
CHANGES = {
    "strings": [("a", "string"), ("b", "string"), ("c", "string"), ("d", "string"), ("e", "string")],
    "string_from_int": [("a", "tinyint"), ("b", "int"), ("c", "double"), ("d", "timestamp"), ("e", "string")],
    "wider": [("a", "bigint"), ("b", "decimal(4,1)"), ("c", "decimal(10,4)"), ("d", "date"), ("e", "boolean")],
    "renamed": [("e", "int"), ("d", "string"), ("x", "decimal(5,2)"), ("y", "date"), ("z", "boolean")],
    "fewer": [("a", "int"), ("b", "string")],
    "more": [("a", "int"), ("b", "string"), ("c", "decimal(5,2)"), ("d", "date"), ("e", "boolean"), ("f", "int")],
    "char": [("a", "int"), ("b", "char(2)"), ("c", "decimal(5,2)"), ("d", "date"), ("e", "boolean")],
}
for label, columns in CHANGES.items():
    name = f"columns_{label}"
    table(name, TYPED, COMMA)
    part(name, "a", VALUES)
    alter(name, "a", columns_of(*columns))
    record(name)

table("columns_char_table", "a CHAR(4), b VARCHAR(2)", COMMA)
part("columns_char_table", "a", b"ab,abc\nabcdef,a\n")
alter("columns_char_table", "a", columns_of(("a", "string"), ("b", "string")))
record("columns_char_table")

table("columns_nested", "a ARRAY<INT>, b STRUCT<x:INT,y:STRING>", COMMA)
part("columns_nested", "a", b"1\x022,3\x02z\n")
alter("columns_nested", "a", columns_of(("a", "array<string>"), ("b", "struct<x:int>")))
record("columns_nested")

# Another serde or format.
table("csv_partition", "a INT, b STRING", COMMA)
part("csv_partition", "a", b'1,"x"\n')
part("csv_partition", "b", b'1,"x"\n" 6",y\n')
alter("csv_partition", "b", stored_as(*TEXT_IO, CSV))
record("csv_partition")

table("csv_table", "a INT, b STRING", f"ROW FORMAT SERDE '{CSV}'")
part("csv_table", "a", b'1,"x"\n')
part("csv_table", "b", b'1,"x"\n')
sql("ALTER TABLE csv_table PARTITION (k='b') SET SERDEPROPERTIES ('quoteChar'='x')")
part("csv_table", "c", b'1,"x"\nz,y\n')
alter("csv_table", "c", stored_as(*TEXT_IO, LAZY, {"field.delim": ","}))
record("csv_table", "k = 'a'", "k = 'b'", "k = 'c'")

PARQUET = (f"{PARQUET_IO}.MapredParquetInputFormat", f"{PARQUET_IO}.MapredParquetOutputFormat")
PARQUET_SERDE = f"{PARQUET_IO}.serde.ParquetHiveSerDe"
table("parquet_partition", "a INT, b STRING", COMMA)
part("parquet_partition", "a", b"1,x\n")
folder = WH / "parquet_partition/k=b"
sql("SELECT 2 AS a, 'y' AS b").coalesce(1).write.parquet(str(folder))
next(folder.glob("part-*")).rename(folder / "part-0.parquet")
sql("ALTER TABLE parquet_partition ADD PARTITION (k='b')")
alter("parquet_partition", "b", stored_as(*PARQUET, PARQUET_SERDE))
record("parquet_partition", "k = 'a'", "k = 'b'")

table("parquet_table", "a INT, b STRING", stored="PARQUET")
part("parquet_table", "a", b"1,x\n")
alter("parquet_table", "a", stored_as(*TEXT_IO, LAZY, {"field.delim": ","}))
record("parquet_table")

# Folders and files.
ONE = b"1,x\n"
table("folder_location", "a INT, b STRING", COMMA)
part("folder_location", "a", ONE)
write(WH / "elsewhere/folder_location/k=zzz", b"2,y\n")
sql(f"ALTER TABLE folder_location ADD PARTITION (k='b') LOCATION 'file:{WH}/elsewhere/folder_location/k=zzz'")
write(WH / "folder_location/k=ghost", ONE)
record("folder_location", "k = 'b'", "k = 'zzz'")

table("folder_shared", "a INT, b STRING", COMMA)
part("folder_shared", "a", ONE)
sql(f"ALTER TABLE folder_shared ADD PARTITION (k='b') LOCATION 'file:{WH}/folder_shared/k=a'")
record("folder_shared", "k = 'b'")

table("folder_missing", "a INT, b STRING", COMMA)
part("folder_missing", "a", ONE)
part("folder_missing", "gone", ONE)
shutil.rmtree(WH / "folder_missing/k=gone")
record("folder_missing", "k = 'a'", "k = 'gone'")

table("folder_nested", "a INT, b STRING", COMMA)
part("folder_nested", "a", {"part-0": ONE, "sub/part-0": b"2,y\n"})
record("folder_nested")

table("folder_hidden_nested", "a INT, b STRING", COMMA)
part("folder_hidden_nested", "a", {"part-0": ONE, "_sub/part-0": b"2,y\n", ".sub/part-0": b"3,z\n"})
record("folder_hidden_nested")

table("folder_files", "a INT, b STRING", COMMA)
FILES = {"part-0": ONE, "_hidden": ONE, ".hidden": ONE, "b.csv": b"2,y\n", "empty": b""}
part("folder_files", "a", {**FILES, "z.gz": gzip.compress(b"3,z\n", mtime=0)})
(WH / "folder_files/k=none").mkdir()
sql("ALTER TABLE folder_files ADD PARTITION (k='none')")
record("folder_files")

table("folder_escaped", "a INT, b STRING", COMMA)
for value in ("A/B", "a=b", "a b", "100%", "\u00e9", "UP"):
    sql(f"INSERT INTO folder_escaped PARTITION (k='{value}') VALUES (1, 'x')")
plain_names(WH / "folder_escaped")
record("folder_escaped")

# (type, literals); the last literal is NULL, which Hive files under __HIVE_DEFAULT_PARTITION__.
TYPES = [
    ("string", ["'a'", "''", "NULL"]),
    ("tinyint", ["1Y", "NULL"]),
    ("smallint", ["1S", "NULL"]),
    ("int", ["-7", "NULL"]),
    ("bigint", ["9223372036854775807", "NULL"]),
    ("boolean", ["true", "false", "NULL"]),
    ("float", ["1.5", "NULL"]),
    ("double", ["1.5", "1e20", "NULL"]),
    ("decimal(10,2)", ["1.5", "-20", "NULL"]),
    ("date", ["DATE'2024-01-02'", "DATE'0001-01-01'", "NULL"]),
    ("timestamp", ["TIMESTAMP'2024-01-02 03:04:05'", "TIMESTAMP'2024-01-02 03:04:05.123456'", "NULL"]),
    ("char(3)", ["'a'", "NULL"]),
    ("varchar(3)", ["'a'", "NULL"]),
    ("binary", ["X'6162'", "NULL"]),
]
for type_name, literals in TYPES:
    name = f"type_{type_name.split('(')[0]}"
    table(name, "a INT", COMMA, keys=f"k {type_name}")
    for n, literal in enumerate(literals):
        sql(f"INSERT INTO {name} SELECT {n}, CAST({literal} AS {type_name})")
    plain_names(WH / name)
    record(name, "k IS NULL", "k IS NOT NULL", f"k = {literals[0]}", f"k <> {literals[0]}", "a = 0")
record("type_string", "k IS NULL", "k = '__HIVE_DEFAULT_PARTITION__'", "k IS NULL AND a = 2", "k IS NULL OR a = 0")

table("type_two_keys", "a INT", COMMA, keys="y INT, r STRING")
sql("INSERT INTO type_two_keys VALUES (1, 2024, 'eu'), (2, 2024, NULL), (3, NULL, 'us')")
plain_names(WH / "type_two_keys")
record("type_two_keys", "y = 2024", "r = 'us'", "y = 2024 AND r IS NULL")

table("type_int_foreign", "a INT", COMMA, keys="k INT")
for value in ("007", "+8", " 9", "abc", "3000000000"):
    p = jvm.org.apache.hadoop.hive.metastore.api.Partition()
    sd = hms.getTable("default", "type_int_foreign").getSd().deepCopy()
    write(WH / "type_int_foreign" / f"v{value.strip()}", b"1\n")
    sd.setLocation(f"file:{WH}/type_int_foreign/v{value.strip()}")
    p.setDbName("default")
    p.setTableName("type_int_foreign")
    p.setValues([value])
    p.setSd(sd)
    p.setParameters({})
    hms.add_partition(p)
    record("type_int_foreign")
    cases[f"type_int_foreign_{value.strip()}"] = cases.pop("type_int_foreign")
    hms.dropPartition("default", "type_int_foreign", [value], False)

text = json.dumps(
    {
        "format_version": 1,
        "generator": "tests/scripts/gen_hive_text_partition_goldens.py",
        "spark_version": spark.version,
        "cases": dict(sorted(cases.items())),
    },
    indent=1,
    ensure_ascii=True,
)
OUT.write_text(text.replace(f"file:{WH}", "{WH}").replace(str(WH), "{WH}") + "\n")
print("cases", len(cases))
spark.stop()
