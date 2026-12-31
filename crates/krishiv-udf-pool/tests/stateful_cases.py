# SPDX-License-Identifier: Apache-2.0
"""Runs the cases of tests/scripts/gen_streaming_stateful_python_goldens.py without Spark, for
tests/stateful_goldens.rs.

Usage: stateful_cases.py SCRIPTS_DIR OUT_DIR. Every query a case starts is recorded in place of being run: the user's
pickled code, what the calls around it were given, and the input files there were. OUT_DIR/cases.json holds the
queries of each case and the value the case returned, with `{"$run": i}` where Spark's result of query `i` belongs.
"""

from __future__ import annotations

import json
import pathlib
import sys

out = pathlib.Path(sys.argv[2])
sys.path.insert(0, sys.argv[1])

import gen_streaming_stateful_python_goldens as cases  # noqa: E402
from pyspark import cloudpickle  # noqa: E402
from pyspark.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils  # noqa: E402
from pyspark.sql.types import LongType, StringType, StructType  # noqa: E402
from streaming_golden_lib import Env  # noqa: E402

# The workers cannot import the generator.
cloudpickle.register_pickle_by_value(cases)

TYPES = {"STRING": StringType(), "LONG": LongType()}


def struct(ddl: str) -> StructType:
    """The type of a DDL text; PySpark's own parser asks a running Spark."""
    fields = StructType()
    for field in ddl.split(","):
        name, kind = field.split()
        fields.add(name, TYPES[kind])
    return fields


class Frame:
    """A DataFrame: what the generator built, as data."""

    def __init__(self, **facts):
        self.facts = facts

    def withWatermark(self, _column, delay):
        return Frame(**self.facts, watermark=delay)

    def coalesce(self, _n):
        return self

    def selectExpr(self, *_expressions):
        return self

    def groupBy(self, _key):
        return self

    def query(self, function, output, eval_type, **facts):
        return Frame(
            **self.facts,
            **facts,
            command=cloudpickle.dumps((function, struct(output))),
            eval_type=eval_type,
        )

    def transformWithStateInPandas(self, processor, output, mode, time_mode, initial=None):
        utils = TransformWithStateInPandasUdfUtils(processor, time_mode)
        with_initial = initial is not None
        function = utils.transformWithStateWithInitStateUDF if with_initial else utils.transformWithStateUDF
        rows = initial.facts["rows"] if with_initial else None
        eval_type = 212 if with_initial else 211
        return self.query(function, output, eval_type, operator_mode=mode, time_mode=time_mode, initial=rows)

    def applyInPandasWithState(self, function, output, state, mode, timeout):
        assert state == "n LONG"
        return self.query(function, output, 208, operator_mode=mode, timeout=timeout)


class Reader:
    def schema(self, _ddl):
        return self

    def option(self, _key, _value):
        return self

    def json(self, _path):
        return Frame()


class Conf:
    def set(self, _key, _value):
        pass


class Spark:
    readStream = Reader()
    conf = Conf()

    def createDataFrame(self, rows, _ddl):
        return Frame(rows=rows)


class Recorder:
    def __init__(self):
        self.queries = []

    def record(self, env, df, **facts):
        facts = {**df.facts, **facts}
        at = len(self.queries)
        path = env.work / f"command-{at}"
        path.write_bytes(facts.pop("command"))
        files = sorted(str(p) for p in env.input.iterdir())
        self.queries.append({**facts, "command": str(path), "files": files})
        return {"$run": at}

    def run(self, env, df, mode="update", batches=None):
        return self.record(env, df, mode=mode, batches=batches, checkpoint=env.ckpt)

    def collect(self, env, df):
        return self.record(env, df)


def main():
    recorded = []
    for case_id, case in cases.CASES.items():
        recorder = Recorder()
        cases.run, cases.collect = recorder.run, recorder.collect
        observed = case(Env(Spark(), out / case_id))
        recorded.append({"id": case_id, "queries": recorder.queries, "observed": observed})
    python = "{}.{}".format(*sys.version_info[:2])
    (out / "cases.json").write_text(json.dumps({"python": python, "cases": recorded}))


main()
