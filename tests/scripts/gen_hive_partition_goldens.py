# SPDX-License-Identifier: Apache-2.0
"""What Spark reads from partitioned Parquet and ORC tables registered in a Hive metastore.

Each case is one table. The fixture keeps what the metastore holds (the raw Thrift table and partitions, not Spark's
view of them), the data files, and Spark's schema and rows, or its error. Values are Spark's own `CAST(... AS STRING)`.

Run in a one-off container, with an embedded Derby metastore that is gone afterwards:

    docker run --rm --network none --hostname localhost --cpus 2 -v $PWD/tests/scripts:/gen:ro -v OUT:/out \
        apache/spark:4.2.0 /opt/spark/bin/spark-submit /gen/gen_hive_partition_goldens.py /out

`/out` gets `goldens.json` and `data/`. `{WH}` in the JSON stands for the folder `data/`.

The 4.2.0 output is `tests/fixtures/spark-4.2.0/hive-partitions/`; 4.0.0 and 4.1.0 give the same schemas, rows and
errors. The JSON of 3.5.9 is `tests/fixtures/spark-3.5.9/hive-partitions.json`, for the same data files: it differs
where ANSI mode, off by default there, decides (`*_bad_value`), in the causes of one failure (`parquet_wide_file`) and
in the message that refuses a `timestamp_ntz` key. The JSON is the same on every run, the bytes of the data files are
not.
"""

import json
import pathlib
import re
import shutil
import sys

from pyspark.sql import SparkSession

OUT = pathlib.Path(sys.argv[1])
WH = pathlib.Path("/tmp/wh")
FORMATS = ("parquet", "orc")

spark = (
    SparkSession.builder.appName("hive-partition-goldens")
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
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql
sql("SHOW DATABASES").collect()
jvm = spark._jvm
conf = jvm.org.apache.hadoop.hive.conf.HiveConf(
    spark._jsc.hadoopConfiguration(), jvm.java.lang.Class.forName("org.apache.hadoop.hive.conf.HiveConf")
)
hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf)

cases: dict[str, dict] = {}


def tidy(root):
    """Drops checksum and marker files and gives data files names without a random part."""
    for crc in [*root.rglob("*.crc"), *root.rglob("_SUCCESS")]:
        crc.unlink()
    for folder in {p.parent for p in root.rglob("part-*")}:
        # The random part differs between runs, the row it holds does not: one file is written per insert and folder.
        for n, part in enumerate(sorted(folder.glob("part-*-*"), key=lambda p: p.stat().st_mtime_ns)):
            part.rename(folder / f"part-{n}{part.suffix}")


def storage(sd):
    serde = sd.getSerdeInfo()
    return {
        "location": sd.getLocation(),
        "input_format": sd.getInputFormat(),
        "serde": serde.getSerializationLib(),
        "serde_parameters": dict(sorted(dict(serde.getParameters()).items())),
        "columns": [[c.getName(), c.getType()] for c in sd.getCols()],
    }


def metastore(name):
    table = hms.getTable("default", name)
    keep = ("spark.sql.sources.", "spark.sql.partitionProvider")
    return {
        "table_type": table.getTableType(),
        "parameters": {k: v for k, v in sorted(dict(table.getParameters()).items()) if k.startswith(keep)},
        "partition_keys": [[c.getName(), c.getType()] for c in table.getPartitionKeys()],
        "storage": storage(table.getSd()),
        "partitions": [
            {"values": list(p.getValues()), "storage": storage(p.getSd())}
            for p in hms.listPartitions("default", name, -1)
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
        # A failure without a condition: the classes of the Java exceptions, outermost first.
        cause, classes = getattr(e, "java_exception", None), []
        while cause is not None and len(classes) < 10:
            classes.append(cause.getClass().getName())
            cause = cause.getCause()
        return {"error": type(e).__name__, "causes": classes}


def record(name, *queries):
    sql(f"REFRESH TABLE {name}")
    queries = queries or (f"SELECT * FROM {name}",)
    cases[name] = {"metastore": metastore(name), "queries": [{"sql": q, **result(q)} for q in queries]}


def add_raw_partition(name, values, folder):
    """Registers a partition as another program would: the metastore checks nothing about the value."""
    table = hms.getTable("default", name)
    sd = table.getSd().deepCopy()
    sd.setLocation(f"file:{folder}")
    part = jvm.org.apache.hadoop.hive.metastore.api.Partition()
    part.setDbName("default")
    part.setTableName(name)
    part.setValues(values)
    part.setSd(sd)
    part.setParameters(jvm.java.util.HashMap())
    hms.add_partition(part)


# (name, type, literals); the last literal is NULL, which Hive files under __HIVE_DEFAULT_PARTITION__.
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
    ("timestamp_ntz", ["TIMESTAMP_NTZ'2024-01-02 03:04:05.5'", "NULL"]),
    ("char(3)", ["'a'", "NULL"]),
    ("varchar(3)", ["'a'", "NULL"]),
    ("binary", ["X'6162'", "NULL"]),
]

for fmt in FORMATS:
    for kind, clause in (
        ("ds", f"USING {fmt} PARTITIONED BY (k)"),
        ("hive", f"PARTITIONED BY (k STRING) STORED AS {fmt}"),
    ):
        columns = "id INT, k STRING" if kind == "ds" else "id INT"
        make = f"({columns}) {clause}"

        name = f"{fmt}_{kind}_unregistered"
        sql(f"CREATE TABLE {name} {make}")
        sql(f"INSERT INTO {name} PARTITION (k='a') VALUES (1)")
        tidy(WH / name)
        shutil.copytree(WH / name / "k=a", WH / name / "k=ghost")
        record(name)

        name = f"{fmt}_{kind}_location"
        sql(f"CREATE TABLE {name} {make}")
        sql(f"INSERT INTO {name} PARTITION (k='a') VALUES (1)")
        sql(f"ALTER TABLE {name} ADD PARTITION (k='b') LOCATION 'file:{WH}/elsewhere/{name}/k=zzz'")
        sql(f"INSERT INTO {name} PARTITION (k='b') VALUES (2)")
        tidy(WH / name)
        tidy(WH / "elsewhere" / name)
        record(
            name,
            f"SELECT * FROM {name}",
            f"SELECT * FROM {name} WHERE k = 'b'",
            f"SELECT * FROM {name} WHERE k = 'zzz'",
        )

        name = f"{fmt}_{kind}_escaped"
        sql(f"CREATE TABLE {name} {make}")
        for n, value in enumerate(["A/B", "a=b", "a b", "100%", "é", "x:y", "%2F", "UP"]):
            sql(f"INSERT INTO {name} PARTITION (k='{value}') VALUES ({n})")
        tidy(WH / name)
        record(name)

        name = f"{fmt}_{kind}_missing"
        sql(f"CREATE TABLE {name} {make}")
        sql(f"INSERT INTO {name} PARTITION (k='a') VALUES (1)")
        sql(f"INSERT INTO {name} PARTITION (k='gone') VALUES (2)")
        shutil.rmtree(WH / name / "k=gone")
        tidy(WH / name)
        record(name, f"SELECT * FROM {name}", f"SELECT * FROM {name} WHERE k = 'gone'")

        name = f"{fmt}_{kind}_ignored_files"
        sql(f"CREATE TABLE {name} {make}")
        sql(f"INSERT INTO {name} PARTITION (k='a') VALUES (1)")
        tidy(WH / name)
        folder = WH / name / "k=a"
        data = next(folder.glob("part-*"))
        for other in ("_hidden", ".hidden", "sub/part-0", "x=1/part-0"):
            (folder / other).parent.mkdir(exist_ok=True)
            shutil.copy(data, folder / f"{other}{data.suffix}")
        shutil.copy(data, folder / "no_suffix")
        record(name)

        name = f"{fmt}_{kind}_added_column"
        sql(f"CREATE TABLE {name} {make}")
        sql(f"INSERT INTO {name} PARTITION (k='a') VALUES (1)")
        sql(f"ALTER TABLE {name} ADD COLUMNS (extra STRING)")
        sql(f"INSERT INTO {name} PARTITION (k='b') VALUES (2, 'new')")
        tidy(WH / name)
        record(name)

    name = f"{fmt}_two_keys"
    sql(f"CREATE TABLE {name} (id INT) PARTITIONED BY (Year INT, region STRING) STORED AS {fmt}")
    sql(f"INSERT INTO {name} PARTITION (Year=2024, region='eu') VALUES (1)")
    sql(f"INSERT INTO {name} PARTITION (Year=2023, region) VALUES (2, 'us'), (3, NULL)")
    tidy(WH / name)
    record(name, f"SELECT * FROM {name}", f"SELECT id FROM {name} WHERE year = 2023 AND region IS NULL")

    # Files whose columns differ from the table's: other letter case, other order, another integer width.
    name = f"{fmt}_file_schema"
    sql(f"CREATE TABLE {name} (id INT, name STRING) PARTITIONED BY (k STRING) STORED AS {fmt}")
    for value, select in (
        ("case", "SELECT 1 AS ID, 'a' AS Name"),
        ("order", "SELECT 'b' AS name, 2 AS id"),
        ("absent", "SELECT 3 AS id"),
        ("surplus", "SELECT 4 AS id, 'd' AS name, 5 AS more"),
    ):
        folder = WH / name / f"k={value}"
        sql(select).coalesce(1).write.format(fmt).save(str(folder))
        sql(f"ALTER TABLE {name} ADD PARTITION (k='{value}')")
    tidy(WH / name)
    record(name)

    name = f"{fmt}_wide_file"
    sql(f"CREATE TABLE {name} (id INT) PARTITIONED BY (k STRING) STORED AS {fmt}")
    sql("SELECT 5L AS id UNION ALL SELECT 4294967297L").coalesce(1).write.format(fmt).save(str(WH / name / "k=a"))
    sql(f"ALTER TABLE {name} ADD PARTITION (k='a')")
    tidy(WH / name)
    record(name)

    # Values that another program registered and Spark would not have spelled this way.
    name = f"{fmt}_foreign_values"
    sql(f"CREATE TABLE {name} (id INT) PARTITIONED BY (k INT) STORED AS {fmt}")
    sql(f"INSERT INTO {name} PARTITION (k=1) VALUES (1)")
    tidy(WH / name)
    for n, value in enumerate(["007", "+8", " 9"]):
        folder = WH / name / f"foreign-{n}"
        shutil.copytree(WH / name / "k=1", folder)
        add_raw_partition(name, [value], folder)
    record(name)

    name = f"{fmt}_bad_value"
    sql(f"CREATE TABLE {name} (id INT) PARTITIONED BY (k INT) STORED AS {fmt}")
    sql(f"INSERT INTO {name} PARTITION (k=1) VALUES (1)")
    tidy(WH / name)
    shutil.copytree(WH / name / "k=1", WH / name / "foreign")
    add_raw_partition(name, ["abc"], WH / name / "foreign")
    # No query with a filter on k: this metastore's embedded Derby fails on it, which says nothing about Spark.
    record(name)

# ORC files written by old Hive versions name their columns _col0, _col1, ...
sql("CREATE TABLE orc_positional (id INT, name STRING) PARTITIONED BY (k STRING) STORED AS orc")
sql("SELECT 1 AS _col0, 'a' AS _col1").coalesce(1).write.format("orc").save(str(WH / "orc_positional/k=all"))
sql("SELECT 2 AS _col0, 'b' AS name").coalesce(1).write.format("orc").save(str(WH / "orc_positional/k=some"))
sql("SELECT 3 AS _col0").coalesce(1).write.format("orc").save(str(WH / "orc_positional/k=fewer"))
for value in ("all", "some", "fewer"):
    sql(f"ALTER TABLE orc_positional ADD PARTITION (k='{value}')")
tidy(WH / "orc_positional")
record("orc_positional", *[f"SELECT * FROM orc_positional WHERE k = '{v}'" for v in ("all", "some", "fewer")])

for type_name, literals in TYPES:
    label = type_name.split("(")[0]
    for kind in ("ds", "hive"):
        name = f"type_{label}_{kind}"
        try:
            if kind == "ds":
                sql(f"CREATE TABLE {name} (id INT, k {type_name}) USING parquet PARTITIONED BY (k)")
            else:
                sql(f"CREATE TABLE {name} (id INT) PARTITIONED BY (k {type_name}) STORED AS parquet")
            for n, literal in enumerate(literals):
                sql(f"INSERT INTO {name} SELECT {n}, CAST({literal} AS {type_name})")
        except Exception as e:
            cases[name] = {"refused": str(e).splitlines()[0][:300]}
            continue
        tidy(WH / name)
        record(name)

data = OUT / "data"
data.mkdir(parents=True, exist_ok=True)
for entry in WH.iterdir():
    shutil.copytree(entry, data / entry.name, dirs_exist_ok=True)
# Windows cannot check out a name that ends in a space (a CHAR key's padding). The location is only where the files
# are: the partition's value is in its `values`.
for folder in [f for f in data.rglob("* ") if f.is_dir()]:
    folder.rename(folder.with_name(folder.name.rstrip(" ")))
text = json.dumps(
    {
        "format_version": 1,
        "generator": "tests/scripts/gen_hive_partition_goldens.py",
        "spark_version": spark.version,
        "cases": dict(sorted(cases.items())),
    },
    indent=1,
    ensure_ascii=False,
)
text = re.sub(r'("location": "[^"]*?) +"', r'\1"', text)
(OUT / "goldens.json").write_text(text.replace(f"file:{WH}", "{WH}").replace(str(WH), "{WH}") + "\n")
spark.stop()
