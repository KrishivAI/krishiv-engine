# SPDX-License-Identifier: Apache-2.0
"""What Spark's SCD type 1 Auto CDC makes of its microbatches, one record per case.

The batches go through Spark's own handler (`Scd1ForeachBatchHandler`), which a pipeline calls for each microbatch. The
tables are those of the in-memory catalog of Spark's tests, as no table format that takes a `MERGE` is published for
4.3.0. Run with Spark 4.3.0:

    spark-submit --master 'local[2]' --jars spark-catalyst_2.13-4.3.0-tests.jar \
        tests/scripts/gen_auto_cdc_scd1_goldens.py OUT.json

Each record has the flow, its batches as SQL text, and after each batch the rows of the target and of the auxiliary
table as JSON, or the error. A case never gives one key two rows of one sequence in one batch: Spark leaves that open.
"""

import json
import random
import sys

from py4j.protocol import Py4JJavaError  # ty: ignore[unresolved-import]  # comes with pyspark
from pyspark.errors import PySparkException
from pyspark.errors.exceptions.captured import convert_exception
from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

CATALOG = "cdc"
META = "__spark_autocdc_metadata"
# Timestamps to the microsecond; the default stops at the millisecond.
JSON_OPTIONS = {"ignoreNullFields": "false", "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"}


def rows(names, *values):
    return f"SELECT * FROM VALUES {', '.join(values)} AS t({names})"


def case(name, batches, keys=("id",), seq="seq", delete="op = 'D'", columns=None, except_columns=("op",)):
    return {
        "name": name,
        "keys": list(keys),
        "sequence_by": seq,
        "delete_when": delete,
        "columns": list(columns) if columns else None,
        "except_columns": list(except_columns) if except_columns and not columns else None,
        "batches": batches,
    }


N = "id, v, seq, op"


def random_case(seed, keys, events, batches):
    """Events of distinct sequences in any order, split at random."""
    rng = random.Random(seed)
    seqs = list(range(events))
    rng.shuffle(seqs)
    split = [[] for _ in range(batches)]
    for seq in seqs:
        op = "D" if rng.random() < 0.3 else "U"
        split[rng.randrange(batches)].append(f"({rng.randrange(keys)}, 'v{seq}', {seq}, '{op}')")
    return case(f"random events {seed}", [rows(N, *batch) for batch in split if batch])


CASES = [
    case(
        "upserts, deletes and late rows",
        [
            rows(N, "(1, 'a', 1, 'U')", "(2, 'b', 1, 'U')", "(1, 'a2', 2, 'U')", "(3, 'x', 5, 'D')"),
            rows(N, "(1, 'late', 1, 'U')", "(2, 'gone', 2, 'D')", "(3, 'old', 4, 'U')"),
            rows(N, "(3, 'new', 6, 'U')", "(2, 'late', 1, 'U')", "(1, 'late', 1, 'D')"),
            rows(N, "(1, 'end', 9, 'D')", "(2, 'back', 3, 'U')", "(3, 'end', 7, 'D')"),
        ],
    ),
    case("an upsert at the sequence of the stored upsert", [rows(N, f"(1, '{v}', 1, 'U')") for v in "abA"]),
    case(
        "a delete at the sequence of the stored upsert",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 1, 'D')"), rows(N, "(1, 'c', 1, 'U')")],
    ),
    case(
        "an upsert at the sequence of the tombstone",
        [rows(N, "(1, 'a', 1, 'D')"), rows(N, "(1, 'b', 1, 'U')"), rows(N, "(1, 'c', 1, 'D')")],
    ),
    case(
        "deletes only",
        [
            rows(N, "(1, 'a', 3, 'D')"),
            rows(N, "(1, 'b', 3, 'D')"),
            rows(N, "(1, 'c', 2, 'D')"),
            rows(N, "(1, 'd', 4, 'D')"),
        ],
    ),
    case(
        "a batch again",
        [rows(N, "(1, 'a', 1, 'U')", "(2, 'b', 2, 'U')")]
        + [rows(N, "(1, 'c', 3, 'D')", "(2, 'd', 4, 'U')", "(3, 'e', 1, 'U')")] * 2,
    ),
    case(
        "a delete condition that is null",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 2, CAST(NULL AS STRING))"), rows(N, "(1, 'c', 3, 'D')")],
    ),
    case("no delete condition", [rows(N, "(1, 'a', 1, 'D')"), rows(N, "(1, 'b', 2, 'D')")], delete=None),
    case(
        "no column selection",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 2, 'U')")],
        except_columns=None,
    ),
    case(
        "columns in another order",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 2, 'U')", "(2, 'c', 1, 'D')")],
        columns=("v", "id"),
    ),
    case(
        "names in another letter case",
        [rows("Id, V, Seq, Op", "(1, 'a', 1, 'U')"), rows("Id, V, Seq, Op", "(1, 'b', 2, 'U')", "(2, 'c', 1, 'D')")],
        keys=("ID",),
        except_columns=("OP",),
    ),
    case(
        "two keys",
        [
            rows("a, b, v, seq, op", "(1, 'x', 10, 1, 'U')", "(1, 'y', 11, 1, 'U')", "(2, 'x', 12, 1, 'D')"),
            rows("a, b, v, seq, op", "(1, 'x', 20, 2, 'D')", "(1, 'y', 21, 0, 'U')", "(2, 'x', 22, 2, 'U')"),
        ],
        keys=("b", "a"),
    ),
    case(
        "a sequence of two columns",
        [
            rows("id, v, s1, s2, op", "(1, 'a', 1, 5, 'U')", "(1, 'b', 1, 6, 'U')", "(2, 'c', 2, 0, 'U')"),
            rows(
                "id, v, s1, s2, op", "(1, 'd', 2, 0, 'D')", "(2, 'e', 1, 9, 'D')", "(3, 'f', 1, CAST(NULL AS INT), 'U')"
            ),
            rows("id, v, s1, s2, op", "(3, 'g', 1, 0, 'U')", "(2, 'h', 2, CAST(NULL AS INT), 'U')"),
        ],
        seq="struct(s1, s2)",
    ),
    case(
        "a sequence that is an expression",
        [rows(N, "(1, 'a', '10', 'U')"), rows(N, "(1, 'b', '9', 'U')"), rows(N, "(1, 'c', '11', 'D')")],
        seq="CAST(seq AS INT)",
    ),
    case(
        "a timestamp as the sequence",
        [
            rows(N, "(1, 'a', TIMESTAMP_NTZ '2026-01-01 00:00:01', 'U')"),
            rows(N, "(1, 'b', TIMESTAMP_NTZ '2026-01-01 00:00:00.999999', 'U')"),
            rows(N, "(1, 'c', TIMESTAMP_NTZ '2026-01-01 00:00:01.000001', 'D')"),
        ],
    ),
    case(
        "a double as the sequence",
        [
            rows(N, "(1, 'a', DOUBLE('-0.0'), 'U')", "(2, 'a', DOUBLE('NaN'), 'U')"),
            rows(N, "(1, 'b', DOUBLE('0.0'), 'U')", "(2, 'b', DOUBLE('Infinity'), 'D')"),
            rows(N, "(1, 'c', DOUBLE('-0.0'), 'D')", "(2, 'c', DOUBLE('NaN'), 'U')"),
        ],
    ),
    case(
        "a double as the key",
        [
            rows(N, "(DOUBLE('-0.0'), 'a', 1, 'U')", "(DOUBLE('NaN'), 'a', 1, 'U')"),
            rows(N, "(DOUBLE('0.0'), 'b', 2, 'U')", "(DOUBLE('NaN'), 'b', 2, 'D')"),
        ],
    ),
    case(
        "nulls in the values",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, CAST(NULL AS STRING), 2, 'U')")],
    ),
    case(
        "an empty batch",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 2, 'U')") + " WHERE false"],
    ),
    case(
        "a null sequence",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(1, 'b', 2, 'U')", "(2, 'c', CAST(NULL AS INT), 'U')")],
    ),
    case(
        "null keys",
        [
            rows("a, b, seq, op", "(1, 'x', 1, 'U')"),
            rows(
                "a, b, seq, op", "(CAST(NULL AS INT), 'x', 2, 'U')", "(CAST(NULL AS INT), CAST(NULL AS STRING), 2, 'D')"
            ),
        ],
        keys=("a", "b"),
    ),
    case(
        "a null key and a null sequence",
        [rows(N, "(1, 'a', 1, 'U')"), rows(N, "(CAST(NULL AS INT), 'b', CAST(NULL AS INT), 'U')")],
    ),
    case("a sequence without an order", [rows(N, "(1, 'a', map(1, 2), 'U')")]),
    *(random_case(seed, 6, 120, 8) for seed in range(4)),
]


class Runner:
    def __init__(self, spark):
        self.spark = spark
        self.jvm = spark._jvm
        self.cdc = self.jvm.org.apache.spark.sql.pipelines.autocdc

    def new(self, name, *args):
        """Calls the only constructor of a class of the Auto CDC package, nested ones too."""
        loader = self.jvm.java.lang.Thread.currentThread().getContextClassLoader()
        cls = self.jvm.java.lang.Class.forName(f"org.apache.spark.sql.pipelines.autocdc.{name}", True, loader)
        array = self.spark.sparkContext._gateway.new_array(self.jvm.java.lang.Object, len(args))
        for i, arg in enumerate(args):
            array[i] = arg
        return cls.getDeclaredConstructors()[0].newInstance(array)

    def batch(self, text):
        """The rows of a batch, each column nullable: that is how a source gives them, and a `VALUES` list does not."""
        frame = self.spark.sql(text)._jdf
        return self.spark._jsparkSession.createDataFrame(frame.javaRDD(), frame.schema().asNullable())

    def seq(self, values):
        return self.jvm.PythonUtils.toSeq(values)

    def names(self, values):
        return self.seq([self.cdc.UnqualifiedColumnName(v) for v in values])

    def option(self, value):
        return self.jvm.scala.Option.apply(value)

    def change_args(self, case):
        selection = None
        if case["columns"]:
            selection = self.new("ColumnSelection$IncludeColumns", self.names(case["columns"]))
        elif case["except_columns"]:
            selection = self.new("ColumnSelection$ExcludeColumns", self.names(case["except_columns"]))
        delete = case["delete_when"]
        return self.cdc.ChangeArgs(
            self.names(case["keys"]),
            sf.expr(case["sequence_by"])._jc,
            self.new("ScdType$Type1$"),
            self.option(sf.expr(delete)._jc if delete else None),
            self.option(selection),
            self.option(None),
        )

    def table(self, name):
        ident = self.jvm.org.apache.spark.sql.catalyst.TableIdentifier
        return ident(name, self.option("ns"), self.option(CATALOG))

    def content(self, name):
        frame = self.spark.table(f"{CATALOG}.ns.{name}")
        text = frame.select(sf.to_json(sf.struct("*"), JSON_OPTIONS))
        return sorted(row[0] for row in text.collect())

    def run(self, n, case):
        args = self.change_args(case)
        first = self.batch(case["batches"][0])
        sequence = first.select(self.jvm.PythonUtils.toSeq([args.sequencing()])).schema().apply(0).dataType()
        processor = self.cdc.Scd1BatchProcessor(args, sequence)
        target, aux = f"t{n}", f"__spark_autocdc_aux_state_t{n}"
        # The tables as the pipeline makes them: the selected columns or the keys, and the metadata.
        shaped = (
            processor.projectTargetColumnsOntoMicrobatch(
                processor.extendMicrobatchRowsWithCdcMetadata(processor.deduplicateMicrobatch(first))
            )
            if sequence.typeName() != "map"
            else None
        )
        steps = []
        if shaped is not None:
            ddl = shaped.schema().toDDL()
            self.spark.sql(f"CREATE TABLE {CATALOG}.ns.{target} ({ddl})")
            fields = [shaped.schema().apply(i) for i in range(shaped.schema().length())]
            wanted = [k.lower() for k in case["keys"]]
            keys = sorted(
                (f for f in fields if f.name().lower() in wanted), key=lambda f: wanted.index(f.name().lower())
            )
            metadata = [f for f in fields if f.name() == META]
            self.spark.sql(f"CREATE TABLE {CATALOG}.ns.{aux} ({', '.join(f.toDDL() for f in keys + metadata)})")
        handler = self.cdc.Scd1ForeachBatchHandler(processor, self.table(aux), self.table(target))
        for batch_id, text in enumerate(case["batches"]):
            step = {}
            try:
                handler.execute(self.batch(text), batch_id)
            except (Py4JJavaError, PySparkException) as e:
                step["error"] = error(e)
            if shaped is not None:
                step["target"] = self.content(target)
                step["auxiliary"] = self.content(aux)
            steps.append(step)
        if shaped is not None:
            case["target_schema"] = self.spark.table(f"{CATALOG}.ns.{target}").schema.simpleString()
            case["auxiliary_schema"] = self.spark.table(f"{CATALOG}.ns.{aux}").schema.simpleString()
        return {**case, "steps": steps}


def error(e):
    if isinstance(e, Py4JJavaError):
        e = convert_exception(e.java_exception)
    return {
        "condition": e.getCondition(),
        "sqlstate": e.getSqlState(),
        "parameters": dict(sorted((e.getMessageParameters() or {}).items())),
    }


def session():
    spark = (
        SparkSession.builder.config(
            f"spark.sql.catalog.{CATALOG}",
            "org.apache.spark.sql.connector.catalog.SharedTablesInMemoryRowLevelOperationTableCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql(f"CREATE NAMESPACE {CATALOG}.ns")
    return spark


def main(out):
    spark = session()
    runner = Runner(spark)
    records = [runner.run(n, case) for n, case in enumerate(CASES)]
    with open(out, "w", encoding="utf-8") as file:
        json.dump({"spark": spark.version, "cases": records}, file, indent=1, ensure_ascii=False)
        file.write("\n")


if __name__ == "__main__":
    main(sys.argv[1])
