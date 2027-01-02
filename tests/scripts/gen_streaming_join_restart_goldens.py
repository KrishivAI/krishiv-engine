# SPDX-License-Identifier: Apache-2.0
"""Capture what Spark does when a stream-stream join restarts from its checkpoint with another definition (0.4 row S3).

Output: tests/spark-golden/streaming/join-restart/spark-<ver>.json. Every value in it is observed from the run.

Usage: the command of tests/spark-golden/streaming/join/README.md, with this script.

Each case runs two steps with the first definition and three with the second, over the inputs and in the way of
gen_streaming_join_goldens.py: a step writes one file per side, then the query runs once with
`trigger(availableNow=True)` from the same checkpoint. The first failure ends a case. `control-*` cases do not change
the definition: a changed query's rows are read against the control of its second definition.
"""

from __future__ import annotations

import gen_streaming_join_goldens as joins
from gen_streaming_join_goldens import L, R
from streaming_golden_lib import error_of, main

INTERVAL = "interval_between"
# Conditions the join goldens do not have; the first two only widen and narrow INTERVAL.
CONDS = {
    "interval_wider": "lk = rk AND lt BETWEEN rt - INTERVAL 60 SECONDS AND rt + INTERVAL 60 SECONDS",
    "interval_narrower": "lk = rk AND lt BETWEEN rt - INTERVAL 1 SECONDS AND rt + INTERVAL 1 SECONDS",
    "interval_residual": f"{joins.COND[INTERVAL]} AND lv <> rv",
    "interval_other_key": "lv = rv AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
    "interval_two_keys": f"{joins.COND[INTERVAL]} AND lv = rv",
    "interval_long_key": (
        "CAST(lk AS LONG) = CAST(rk AS LONG) AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS"
    ),
}
joins.COND.update(CONDS)

# Steps 0 and 1 run with the first definition. Stored at the change: "pair" on both sides, already matched; "nol", "nor"
# without a partner; "later", "wide" and "vkey" on the left, whose partners arrive in step 2.
STEPS = [
    [[L("pair", 15), L("nol", 16)], [R("pair", 15), R("nor", 17)]],
    [[L("later", 24), L("wide", 24), L("vkey", 24, "k")], [R("x", 24, "z")]],
    # "later" matches by either interval, "wide" only by the wider one, "vkey" only by the value.
    [[L("nor", 18), L("new", 26)], [R("later", 24), R("wide", 40), R("other", 24, "k"), R("pair", 16), R("new", 26)]],
    [[L("far", 300)], [R("far", 300)]],
    [[L("end", 500)], [R("end", 500)]],
]
CHANGE_AT = 2


def definition(how="inner", cond=INTERVAL, wm="both", **edits):
    return {"how": how, "cond": cond, "wm": wm, **edits}


def build(F, sources, d):
    left, right = joins.sides(F, sources, d["cond"], d["wm"])
    if d.get("add_column"):
        left = left.withColumn("extra", F.lit(1))
    if d.get("drop_column"):
        # `lv` is neither in the condition nor in the output, so the state no longer has it.
        left = left.drop("lv")
    if d.get("swap"):
        return right.join(left, F.expr(joins.COND[d["cond"]]), d["how"])
    return left.join(right, F.expr(joins.COND[d["cond"]]), d["how"])


def restart(first, second):
    def case(env):
        from pyspark.sql import functions as F

        dirs = [env.work / f"in{i}" for i in range(2)]
        for path in dirs:
            path.mkdir()
        steps = []
        for n, step in enumerate(STEPS):
            joins.write_step(dirs, step, n)
            sources = [env.spark.readStream.schema(joins.SCHEMAS[i]).json(str(d)) for i, d in enumerate(dirs)]
            emitted = {}
            out = {"definition": "first" if n < CHANGE_AT else "second", "batches": []}
            steps.append(out)
            query = None
            try:
                query = (
                    build(F, sources, first if n < CHANGE_AT else second)
                    .writeStream.foreachBatch(lambda df, i, emitted=emitted: emitted.update({i: joins.rows_of(df)}))
                    .outputMode("append")
                    .option("checkpointLocation", env.ckpt)
                    .trigger(availableNow=True)
                    .start()
                )
                query.awaitTermination()
            except Exception as exc:
                out["error"] = error_of(exc, str(env.work))
            for p in query.recentProgress if query else []:
                if p["batchId"] in emitted:
                    out["batches"].append({**joins.progress_entry(p), "emitted": emitted.pop(p["batchId"])})
            if "error" in out:
                break
        return {"first": first, "second": second, "steps": steps}

    return case


INNER = definition()
CASES = {}
for how in ("inner", "left_outer", "right_outer", "full_outer", "left_semi"):
    CASES[f"control-{how}"] = restart(definition(how), definition(how))
for cond in ("equi_only", *CONDS):
    CASES[f"control-inner-{cond}"] = restart(definition(cond=cond), definition(cond=cond))
# The join type.
for a, b in (
    ("inner", "left_outer"),
    ("inner", "right_outer"),
    ("inner", "full_outer"),
    ("inner", "left_semi"),
    ("left_outer", "inner"),
    ("left_outer", "right_outer"),
    ("left_outer", "full_outer"),
    ("full_outer", "inner"),
    ("left_semi", "inner"),
    ("left_semi", "left_outer"),
):
    CASES[f"type-{a}-to-{b}"] = restart(definition(a), definition(b))
# The condition: its interval, a residual, the key columns, their number and type, and no interval at all.
for cond in ("equi_only", *CONDS):
    CASES[f"cond-inner-to-{cond}"] = restart(INNER, definition(cond=cond))
CASES["cond-inner-equi_only-to-interval"] = restart(definition(cond="equi_only"), INNER)
for cond in ("interval_narrower", "interval_wider"):
    CASES[f"cond-left_outer-to-{cond}"] = restart(definition("left_outer"), definition("left_outer", cond))
# The inputs: a watermark that is gone, a column more or less in the state, and the sides exchanged.
CASES["input-watermark-right-only"] = restart(INNER, definition(wm="right"))
CASES["input-add-column"] = restart(INNER, definition(add_column=True))
CASES["input-drop-column"] = restart(INNER, definition(drop_column=True))
CASES["input-swap-sides"] = restart(INNER, definition(swap=True))

if __name__ == "__main__":
    main("join-restart", CASES)
