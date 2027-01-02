# SPDX-License-Identifier: Apache-2.0
"""What Spark's SCD type 2 Auto CDC makes of its microbatches, one record per case.

The batches go through Spark's own handler (`Scd2ForeachBatchHandler`), which a pipeline calls for each microbatch. Run
it like `gen_auto_cdc_scd1_goldens.py`, whose runner and whose record form it shares:

    spark-submit --master 'local[2]' --jars spark-catalyst_2.13-4.3.0-tests.jar \
        tests/scripts/gen_auto_cdc_scd2_goldens.py OUT.json

A record has besides the columns whose history is tracked, the id each batch is run under, and the steps that stop
between the merge into the auxiliary table and the one into the target, as a crash there does. A case never gives one
key two upserts, or two deletes of different values, at one sequence in one batch: Spark leaves those open.
"""

import json
import random
import sys

from py4j.protocol import Py4JJavaError  # ty: ignore[unresolved-import]  # comes with pyspark
from pyspark.errors import PySparkException

from gen_auto_cdc_scd1_goldens import CATALOG, Runner, case, error, rows, session

N = "id, v, w, seq, op"


def history(name, batches, track=None, track_except=None, ids=None, stops=(), **options):
    """A case of type 2. `stops` are the steps that end after the auxiliary table's merge."""
    return {
        **case(name, batches, **options),
        "track_columns": None if track is None else list(track),
        "track_except_columns": None if track_except is None else list(track_except),
        "batch_ids": list(ids) if ids else list(range(len(batches))),
        "stops": list(stops),
    }


def events(seed, keys, count, batches):
    """Events of distinct sequences in any order, split at random; few values, so that runs of equal ones appear."""
    rng = random.Random(seed)
    seqs = list(range(count))
    rng.shuffle(seqs)
    split = [[] for _ in range(batches)]
    for seq in seqs:
        op = "D" if rng.random() < 0.25 else "U"
        split[rng.randrange(batches)].append(f"({rng.randrange(keys)}, 'v{rng.randrange(2)}', {seq}, {seq}, '{op}')")
    return [rows(N, *batch) for batch in split if batch]


def one(*values):
    return [rows(N, value) for value in values]


LATE = [
    rows(N, "(1, 'a', 1, 10, 'U')", "(2, 'a', 1, 10, 'U')", "(3, 'a', 1, 10, 'U')"),
    rows(N, "(1, 'b', 2, 20, 'U')", "(2, 'b', 2, 20, 'D')", "(3, 'a', 2, 20, 'U')"),
    rows(N, "(1, 'c', 3, 15, 'U')", "(2, 'c', 3, 15, 'U')", "(3, 'c', 3, 15, 'U')"),
    rows(N, "(1, 'd', 4, 5, 'U')", "(2, 'd', 4, 12, 'D')", "(3, 'd', 4, 17, 'D')"),
]
ALICE = [
    rows(N, "(1, 'Alice', 1, 5, 'U')", "(1, 'Alice', 2, 10, 'U')", "(1, 'Alice', 3, 15, 'U')"),
    rows(N, "(1, 'Charlie', 4, 20, 'U')"),
    rows(N, "(1, 'Bob', 5, 12, 'U')"),
    rows(N, "(1, 'Alice', 6, 12, 'D')"),
]

CASES = [
    history(
        "upserts and deletes in order",
        [
            rows(N, "(1, 'a', 1, 1, 'U')", "(2, 'b', 1, 1, 'U')"),
            rows(N, "(1, 'a2', 2, 2, 'U')", "(2, 'b', 2, 2, 'D')"),
            rows(N, "(1, 'a3', 3, 3, 'D')", "(2, 'back', 3, 5, 'U')", "(3, 'c', 1, 1, 'U')", "(3, 'd', 2, 2, 'U')"),
        ],
    ),
    history("late rows", LATE),
    history("late rows, one column tracked", LATE, track=("v",)),
    history("a run that a late row splits", ALICE, track=("v",)),
    history("a run that a late row splits, a column left out", ALICE, track_except=("w",)),
    history(
        "no column tracked", ALICE + one("(1, 'x', 9, 30, 'D')", "(1, 'y', 9, 40, 'U')"), track_except=("v", "w", "seq")
    ),
    history("no change but the sequence", one(*(f"(1, 'a', 1, {seq}, 'U')" for seq in (10, 30, 20, 5)))),
    history(
        "nulls in the tracked columns",
        one(
            "(1, CAST(NULL AS STRING), 1, 1, 'U')",
            "(1, CAST(NULL AS STRING), 1, 2, 'U')",
            "(1, 'a', 1, 3, 'U')",
            "(1, CAST(NULL AS STRING), 1, 4, 'U')",
        ),
    ),
    history(
        "deletes first",
        one(
            "(1, 'x', 0, 20, 'D')",
            "(1, 'y', 0, 30, 'D')",
            "(1, 'a', 1, 10, 'U')",
            "(1, 'b', 2, 25, 'U')",
            "(1, 'c', 3, 40, 'U')",
        ),
    ),
    history(
        "a late delete inside a closed interval",
        [rows(N, "(1, 'a', 1, 10, 'U')", "(1, 'b', 2, 30, 'U')"), *one("(1, 'x', 0, 20, 'D')", "(1, 'c', 3, 25, 'U')")],
    ),
    history(
        "a late row before a delete that closed an interval",
        [
            rows(N, "(1, 'a', 1, 10, 'U')", "(1, 'x', 0, 20, 'D')"),
            *one("(1, 'y', 0, 15, 'D')", "(1, 'b', 2, 17, 'U')", "(1, 'c', 2, 5, 'U')"),
        ],
    ),
    history(
        "an upsert at the sequence of a stored upsert",
        one("(1, 'a', 1, 10, 'U')", "(1, 'b', 2, 10, 'U')", "(1, 'c', 3, 20, 'U')", "(1, 'd', 4, 10, 'U')"),
    ),
    history(
        "a delete at the sequence of a stored upsert",
        one("(1, 'a', 1, 10, 'U')", "(1, 'b', 2, 10, 'D')", "(1, 'c', 3, 5, 'U')"),
    ),
    history(
        "an upsert at the sequence of a stored delete",
        one("(1, 'a', 1, 10, 'D')", "(1, 'b', 2, 10, 'U')", "(1, 'c', 3, 5, 'U')", "(1, 'd', 4, 10, 'U')"),
    ),
    history(
        "an upsert and a delete at one sequence in one batch",
        [
            rows(N, "(1, 'a', 1, 10, 'U')", "(1, 'b', 2, 10, 'D')"),
            rows(N, "(1, 'c', 3, 5, 'U')", "(1, 'd', 4, 20, 'D')", "(1, 'e', 5, 20, 'U')"),
        ],
    ),
    history("a batch again under its id", [LATE[0], LATE[1], LATE[2], LATE[2], LATE[3]], ids=(0, 1, 2, 2, 3)),
    history("a batch again under the next id", [LATE[0], LATE[1], LATE[2], LATE[2], LATE[3]]),
    *(
        history(
            f"a stop between the merges, batch {n}{', one column tracked' if track else ''}",
            LATE[: n + 1] + LATE[n:],
            ids=[*range(n + 1), *range(n, len(LATE))],
            stops=(n,),
            track=track,
        )
        for n in range(len(LATE))
        for track in (None, ("v",))
    ),
    history(
        "a stop between the merges that takes rows out of the auxiliary table",
        [*ALICE[:3], ALICE[2], ALICE[3], ALICE[3]],
        ids=(0, 1, 2, 2, 3, 3),
        stops=(2, 4),
        track=("v",),
    ),
    history(
        "a delete condition that is null",
        one("(1, 'a', 1, 1, 'U')", "(1, 'b', 2, 2, CAST(NULL AS STRING))", "(1, 'c', 3, 3, 'D')"),
    ),
    history("no delete condition", one("(1, 'a', 1, 1, 'D')", "(1, 'b', 2, 2, 'D')"), delete=None),
    history("no column selection", one("(1, 'a', 1, 1, 'U')", "(1, 'a', 1, 2, 'U')"), except_columns=None),
    history(
        "columns in another order",
        [rows(N, "(1, 'a', 1, 1, 'U')"), rows(N, "(1, 'b', 2, 2, 'U')", "(2, 'c', 3, 1, 'D')")],
        columns=("v", "id"),
    ),
    history(
        "names in another letter case",
        [
            rows("Id, V, W, Seq, Op", "(1, 'a', 1, 1, 'U')", "(1, 'a', 2, 2, 'U')"),
            rows("Id, V, W, Seq, Op", "(1, 'b', 2, 3, 'U')", "(2, 'c', 1, 1, 'D')"),
        ],
        keys=("ID",),
        except_columns=("OP",),
        track=("v",),
    ),
    history(
        "two keys",
        [
            rows("a, b, v, seq, op", "(1, 'x', 10, 1, 'U')", "(1, 'y', 11, 1, 'U')", "(2, 'x', 12, 1, 'D')"),
            rows("a, b, v, seq, op", "(1, 'x', 20, 2, 'D')", "(1, 'y', 21, 0, 'U')", "(2, 'x', 22, 2, 'U')"),
        ],
        keys=("b", "a"),
    ),
    history(
        "a sequence of two columns",
        [
            rows("id, v, s1, s2, op", "(1, 'a', 1, 5, 'U')", "(1, 'b', 1, 6, 'U')", "(2, 'c', 2, 0, 'U')"),
            rows(
                "id, v, s1, s2, op", "(1, 'd', 2, 0, 'D')", "(2, 'e', 1, 9, 'D')", "(3, 'f', 1, CAST(NULL AS INT), 'U')"
            ),
            rows("id, v, s1, s2, op", "(3, 'g', 1, 0, 'U')", "(2, 'h', 2, CAST(NULL AS INT), 'U')"),
        ],
        seq="struct(s1, s2)",
        except_columns=("op", "s1", "s2"),
    ),
    history(
        "a sequence that is an expression",
        one("(1, 'a', 1, '10', 'U')", "(1, 'b', 1, '9', 'U')", "(1, 'c', 1, '11', 'D')"),
        seq="CAST(seq AS INT)",
    ),
    history(
        "a timestamp as the sequence",
        one(
            "(1, 'a', 1, TIMESTAMP_NTZ '2026-01-01 00:00:01', 'U')",
            "(1, 'b', 1, TIMESTAMP_NTZ '2026-01-01 00:00:00.999999', 'U')",
            "(1, 'c', 1, TIMESTAMP_NTZ '2026-01-01 00:00:01.000001', 'D')",
        ),
    ),
    history(
        "a double as the sequence",
        one(
            "(1, 'a', 1, DOUBLE('-0.0'), 'U')",
            "(1, 'b', 1, DOUBLE('0.0'), 'U')",
            "(1, 'c', 1, DOUBLE('NaN'), 'U')",
            "(1, 'd', 1, DOUBLE('Infinity'), 'D')",
        ),
    ),
    history(
        "a double as the key and as a tracked value",
        [
            rows("id, v, seq, op", "(DOUBLE('-0.0'), DOUBLE('NaN'), 1, 'U')", "(DOUBLE('NaN'), DOUBLE('0.0'), 1, 'U')"),
            rows("id, v, seq, op", "(DOUBLE('0.0'), DOUBLE('NaN'), 2, 'U')", "(DOUBLE('NaN'), DOUBLE('-0.0'), 2, 'U')"),
        ],
        except_columns=("op", "seq"),
    ),
    history(
        "an array and a struct as tracked values",
        [
            rows("id, v, seq, op", "(1, struct(1 AS a, array(1, 2) AS b), 1, 'U')"),
            rows("id, v, seq, op", "(1, struct(1 AS a, array(1, 2) AS b), 2, 'U')"),
            rows("id, v, seq, op", "(1, struct(1 AS a, array(2, 1) AS b), 3, 'U')"),
        ],
        except_columns=("op", "seq"),
    ),
    history(
        "a column that later batches do not have",
        [
            rows(N, "(1, 'a', 1, 10, 'U')", "(2, 'a', 1, 10, 'U')"),
            rows("id, v, seq, op", "(1, 'a', 20, 'U')", "(2, 'a', 5, 'U')"),
            rows("id, v, seq, op", "(1, 'a', 15, 'U')", "(2, 'b', 7, 'D')"),
        ],
    ),
    history("an empty batch", [LATE[0], LATE[1] + " WHERE false", LATE[2]]),
    history(
        "a null sequence",
        [rows(N, "(1, 'a', 1, 1, 'U')"), rows(N, "(1, 'b', 1, 2, 'U')", "(2, 'c', 1, CAST(NULL AS INT), 'U')")],
    ),
    history("a null key", one("(1, 'a', 1, 1, 'U')", "(CAST(NULL AS INT), 'b', 1, 2, 'U')")),
    history("a sequence without an order", one("(1, 'a', 1, map(1, 2), 'U')")),
    history("a key as a tracked column", one("(1, 'a', 1, 1, 'U')"), track=("id", "v")),
    history("a tracked column that does not exist", one("(1, 'a', 1, 1, 'U')"), track_except=("nope",)),
    history("a tracked column that is not selected", one("(1, 'a', 1, 1, 'U')"), track=("op",)),
    *(
        history(f"random events {seed}", events(seed, 4, 100, 8), track=("v",), except_columns=("op", "seq"))
        for seed in range(4)
    ),
    *(history(f"random events {seed}, all tracked", events(seed, 4, 60, 6)) for seed in range(4, 6)),
]


class HistoryRunner(Runner):
    def change_args(self, case):
        args = super().change_args(case)
        track = None
        if case["track_columns"] is not None:
            track = self.new("ColumnSelection$IncludeColumns", self.names(case["track_columns"]))
        elif case["track_except_columns"] is not None:
            track = self.new("ColumnSelection$ExcludeColumns", self.names(case["track_except_columns"]))
        return self.cdc.ChangeArgs(
            args.keys(),
            args.sequencing(),
            self.new("ScdType$Type2$"),
            args.deleteCondition(),
            args.columnSelection(),
            self.option(track),
        )

    def step(self, handler, processor, aux, frame, batch_id, stop):
        if not stop:
            handler.execute(frame, batch_id)
            return
        made = handler.reconcileMicrobatch(frame, batch_id)
        processor.mergeRowsIntoAuxiliaryTable(
            made.reconciledAndRoutedDf(), made.affectedRowsFromAuxiliaryTable(), self.table(aux), batch_id
        )

    def run(self, n, case):
        args = self.change_args(case)
        first = self.batch(case["batches"][0])
        sequence = first.select(self.seq([args.sequencing()])).schema().apply(0).dataType()
        processor = self.cdc.Scd2BatchProcessor(args, sequence)
        target, aux = f"t{n}", f"__spark_autocdc_aux_state_t{n}"
        ordered = sequence.typeName() != "map"
        if ordered:
            # The tables as the pipeline makes them: the auxiliary one has the target's columns and the batch's mark.
            ddl = processor.preprocessMicrobatch(first).schema().toDDL()
            self.spark.sql(f"CREATE TABLE {CATALOG}.ns.{target} ({ddl})")
            self.spark.sql(f"CREATE TABLE {CATALOG}.ns.{aux} ({ddl}, __spark_autocdc_deleted_by_batch_id BIGINT)")
            case["target_schema"] = self.spark.table(f"{CATALOG}.ns.{target}").schema.simpleString()
            case["auxiliary_schema"] = self.spark.table(f"{CATALOG}.ns.{aux}").schema.simpleString()
        handler = self.cdc.Scd2ForeachBatchHandler(processor, self.table(aux), self.table(target))
        steps = []
        for i, (batch_id, text) in enumerate(zip(case["batch_ids"], case["batches"], strict=True)):
            step = {}
            try:
                self.step(handler, processor, aux, self.batch(text), batch_id, i in case["stops"])
            except (Py4JJavaError, PySparkException) as e:
                step["error"] = error(e)
            if ordered:
                step["target"] = self.content(target)
                step["auxiliary"] = self.content(aux)
            steps.append(step)
        return {**case, "steps": steps}


def main(out):
    spark = session()
    runner = HistoryRunner(spark)
    records = [runner.run(n, case) for n, case in enumerate(CASES)]
    with open(out, "w", encoding="utf-8") as file:
        json.dump({"spark": spark.version, "cases": records}, file, indent=1, ensure_ascii=False)
        file.write("\n")


if __name__ == "__main__":
    main(sys.argv[1])
