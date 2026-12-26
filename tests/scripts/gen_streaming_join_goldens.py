# SPDX-License-Identifier: Apache-2.0
"""Capture Spark stream-stream and stream-static join goldens (0.4 row S13, step 0) from a real Spark run.

Output: tests/spark-golden/streaming/join/spark-<ver>.json. Every value in it is observed from the run.

Usage (inside the pinned apache/spark image, see the README next to the output; with a JDK on the host):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_join_goldens.py --version 4.2.0

Inputs are JSON file source directories, left `(lk, lt, lv)` and right `(rk, rt, rv)`. Scripted runs work as in the S5
watermark goldens: a step writes at most one file per side, then the query runs once with `trigger(availableNow=True)`
from the same checkpoint. Per batch that ran the generator records the progress (input rows, event-time block, per
stateful operator rows total, updated, removed and dropped by the watermark), the rows the batch emitted (sorted), per
run the output schema, and after each step the join node of the executed plan, which prints the state watermark
predicates Spark derived for each side. Checkpoint paths, run ids and expression ids are scrubbed from the plan text.
Event times are seconds after 2026-01-01 00:00:00 UTC; session and process time zone UTC.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "tests" / "spark-golden" / "streaming" / "join"
FORMAT_VERSION = 1
SCHEMA_L = "lk STRING, lt TIMESTAMP, lv STRING"
SCHEMA_R = "rk STRING, rt TIMESTAMP, rv STRING"
SCHEMAS = [SCHEMA_L, SCHEMA_R]


def ts(sec: float | None) -> str | None:
    """Event time `sec` seconds after 2026-01-01 00:00:00 UTC; None stays None (a NULL event time)."""
    if sec is None:
        return None
    whole = int(sec)
    frac = f"{sec - whole:.6f}"[1:] if sec != whole else ""
    return f"2026-01-01 00:{whole // 60:02d}:{whole % 60:02d}{frac}"


def L(k, sec, v="x"):
    return {"lk": k, "lt": ts(sec), "lv": v}


def R(k, sec, v="x"):
    return {"rk": k, "rt": ts(sec), "rv": v}


def error_of(exc: BaseException) -> dict:
    get = lambda name: getattr(exc, name)() if hasattr(exc, name) else None  # noqa: E731
    cond = get("getCondition") or get("getErrorClass")
    msg = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
    # Query ids, run ids and expression ids change on every run: scrub them, as in the plans.
    params = get("getMessageParameters")
    if params:
        params = {k: scrub(v) if isinstance(v, str) else v for k, v in params.items()}
    return {
        "kind": "error",
        "python_type": type(exc).__name__,
        "condition": cond,
        "sqlstate": get("getSqlState"),
        "parameters": params,
        "message": scrub(msg),
    }


def scrub(text: str) -> str:
    return _EXPR_ID.sub("#N", _UUID.sub("<uuid>", text))


def progress_entry(p: dict) -> dict:
    return {
        "batchId": p["batchId"],
        "numInputRows": p["numInputRows"],
        "eventTime": p.get("eventTime", {}),
        "stateOperators": [
            {
                "operatorName": s.get("operatorName"),
                "numRowsTotal": s.get("numRowsTotal"),
                "numRowsUpdated": s.get("numRowsUpdated"),
                "numRowsRemoved": s.get("numRowsRemoved"),
                "numRowsDroppedByWatermark": s.get("numRowsDroppedByWatermark"),
            }
            for s in p.get("stateOperators", [])
        ],
    }


def cell(v) -> str | None:
    if v is None:
        return None
    if hasattr(v, "start") and hasattr(v, "end"):
        return f"{cell(v.start)}/{cell(v.end)}"
    if hasattr(v, "isoformat"):
        return v.isoformat(sep=" ")
    return str(v)


def rows_of(df) -> list:
    rows = [[cell(v) for v in r] for r in df.collect()]
    return sorted(rows, key=lambda r: [x or "" for x in r])


def schema_of(df) -> list[dict]:
    """The output columns: name, `simpleString` type and nullability."""
    return [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields]


def one_schema(planned: list[dict], batches: list[list[dict]]) -> list[dict]:
    """The schema of the query, which every batch it emitted must have, a batch without rows too."""
    for got in batches:
        if got != planned:
            raise SystemExit(f"a batch has the schema {got}, the query {planned}")
    return planned


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_EXPR_ID = re.compile(r"#\d+L?")


def join_plan_lines(q, work: pathlib.Path) -> list[str]:
    """The join node(s) of the last executed plan, with paths, run ids and expression ids scrubbed."""
    try:
        text = q._jsq.explainInternal(True)
    except Exception as exc:
        return [f"<explain failed: {type(exc).__name__}>"]
    out = []
    for line in text.splitlines():
        if "StreamingSymmetricHashJoin" in line or "stateWatermark" in line or "state cleanup" in line:
            line = line.replace(str(work), "<work>").replace("file:<work>", "<work>")
            line = scrub(line)
            out.append(line.strip())
    # The physical and executed sections repeat the node; keep each distinct line once, in order.
    return list(dict.fromkeys(out))


# ---- conditions and query shapes ----------------------------------------------------------------------------

# Equi key plus a time condition (SQL over l and r's columns).
COND = {
    "equi_only": "lk = rk",
    "interval_between": "lk = rk AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
    "interval_gt_lt": "lk = rk AND lt > rt - INTERVAL 5 SECONDS AND lt < rt + INTERVAL 15 SECONDS",
    "interval_ge_le": "lk = rk AND lt >= rt AND lt <= rt + INTERVAL 1 MINUTE",
    "interval_arith_both": "lk = rk AND lt + INTERVAL 5 SECONDS > rt AND lt < rt + INTERVAL 10 SECONDS",
    "interval_cast_long": ("lk = rk AND CAST(lt AS LONG) BETWEEN CAST(rt AS LONG) - 5 AND CAST(rt AS LONG) + 15"),
    "lower_only": "lk = rk AND lt > rt - INTERVAL 8 SECONDS",
    "upper_only": "lk = rk AND lt < rt + INTERVAL 8 SECONDS",
    "equal_time": "lk = rk AND lt = rt",
    "window_key": "lk = rk AND lw = rw",
    "non_time_residual": "lk = rk AND lv <> rv",
    "one_sided_pred": "lk = rk AND lv = 'keep' AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
    "null_safe_key": "lk <=> rk AND lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 15 SECONDS",
}

HOWS = ["inner", "left_outer", "right_outer", "full_outer", "left_semi", "left_anti"]


def sides(F, s, cond: str, wm: str):
    """The two inputs, with watermarks per `wm` ('both', 'left', 'right', 'none') and window columns if needed."""
    left, right = s[0], s[1]
    if wm in ("both", "left"):
        left = left.withWatermark("lt", "10 seconds")
    if wm in ("both", "right"):
        right = right.withWatermark("rt", "10 seconds")
    if cond == "window_key":
        # The window is the side's only event-time column (Spark allows one per stream).
        left = left.withColumn("lw", F.window("lt", "10 seconds")).drop("lt")
        right = right.withColumn("rw", F.window("rt", "10 seconds")).drop("rt")
    return left, right


def make_join(F, s, how: str, cond: str, wm: str = "both"):
    left, right = sides(F, s, cond, wm)
    return left.join(right, F.expr(COND[cond]), how)


def chain_join_agg(F, s):
    j = make_join(F, s, "inner", "interval_between")
    return j.groupBy(F.window("lt", "10 seconds")).count()


def chain_join_join(F, s):
    j = make_join(F, s, "inner", "interval_between")
    third = (
        s[1]
        .withWatermark("rt", "10 seconds")
        .select(F.col("rk").alias("tk"), F.col("rt").alias("tt"), F.col("rv").alias("tv"))
    )
    return j.join(third, F.expr("lk = tk AND tt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS"), "inner")


# ---- scripted runs ------------------------------------------------------------------------------------------

# Steps for one condition: rows that match within an epoch, across epochs, a late row on each side, rows that
# never match on either side, and a watermark advance that evicts them.
STEPS_INTERVAL = [
    # epoch 0: a pair inside one step; l "a" at 15 and r "a" at 15 also below a later eviction bound.
    [[L("a", 15), L("nol", 16)], [R("a", 15), R("nor", 17)]],
    # epoch 1: r "a" at 20 matches the stored l "a" (15 in [15, 35]); "b" arrives on the left only.
    [[L("b", 30)], [R("a", 20)]],
    # epoch 2: the right side matches the stored l "b"; the left watermark moves to 50.
    [[L("c", 60)], [R("b", 28), R("c", 58)]],
    # epoch 3: late rows on both sides (below 50 / below the right watermark), and a far advance.
    [[L("late", 12), L("d", 120)], [R("late", 11), R("d", 121)]],
    # epoch 4: nothing new below; moves both watermarks far ahead so everything evicts.
    [[L("e", 300)], [R("e", 300)]],
]


def steps_old_rows(wm: str) -> list:
    """Rows at a time the state watermark has passed, on the side that has no watermark and so no late rows."""
    w, o = (L, R) if wm == "left" else (R, L)

    def step(watermarked, other):
        return [watermarked, other] if wm == "left" else [other, watermarked]

    return [
        # epoch 0: the watermark becomes 14; "a" (15) and "live" (24) wait on the watermarked side.
        step([w("a", 15), w("live", 24)], [o("q", 16)]),
        # epoch 1: the watermark becomes 17, which evicts "a" and "q".
        step([w("w", 27)], []),
        # epoch 2: "a" is not late here, as its side has no watermark, but its partner is gone; "live" has one.
        step([w("q", 16)], [o("a", 15), o("live", 24)]),
        step([w("far", 300)], [o("far", 300)]),
    ]


def steps_held_back(wm: str) -> list:
    """Without no-data batches: a batch whose late rows go by an older watermark than its eviction does."""
    w, o = (R, L) if wm == "right" else (L, R)

    def step(watermarked, other):
        return [other, watermarked] if wm == "right" else [watermarked, other]

    ahead = [o("w", 27)] if wm == "both" else []
    start = [o("live", 24)] if wm == "both" else []
    return [
        step([w("a", 15), w("live", 24)], [o("q", 16), *start]),
        step([w("w", 27)], ahead),
        # epoch 2: rows are late up to 14 and state is evicted up to 17. "c" is a pair in between that arrives here,
        # "a" and "q" are the partners of stored rows in between, and "x" and "y" have no partner.
        step([w("c", 15), w("q", 16), w("x", 16)], [o("c", 15), o("a", 15), o("y", 17)]),
        # epoch 3: the partners of "x" and "y", when both are gone (and are late on a side with a watermark).
        step([w("y", 17), w("far", 300)], [o("x", 16), o("far", 300)]),
        step([w("z", 400)], [o("z", 400)]),
        step([w("z", 500)], [o("z", 500)]),
    ]


STEPS_NULLS = [
    # NULL `=` keys and a NULL event time on each side, plus one ordinary match.
    [[L(None, 15), L("a", 15), L("nt", None)], [R(None, 15), R("a", 16), R("nt", None)]],
    [[L("f", 200)], [R("f", 200)]],
    [[L("g", 400)], [R("g", 400)]],
]

STEPS_ONE_SIDED = [
    # lv = 'keep' is a left-only predicate: the "drop" row fails it.
    [[L("a", 15, "keep"), L("a", 16, "drop"), L("b", 17, "drop")], [R("a", 15)]],
    [[L("f", 200, "keep")], [R("f", 200)]],
    [[L("g", 400, "keep")], [R("g", 400)]],
]

STEPS_SEMI_TWICE = [
    # A stored left row matched by right rows in two later epochs: how many times is it emitted?
    [[L("a", 15)], []],
    [[], [R("a", 16)]],
    [[], [R("a", 17)]],
    [[L("z", 300)], [R("z", 300)]],
]

STEPS_ONE_SIDE_BOUND = [
    [[L("a", 15), L("b", 16)], [R("a", 30), R("c", 18)]],
    [[L("a", 40)], [R("a", 10), R("b", 50)]],
    [[L("x", 200)], [R("x", 200)]],
    [[L("y", 400)], [R("y", 400)]],
]

STEPS_WINDOW_KEY = [
    [[L("a", 11), L("b", 12)], [R("a", 19)]],
    [[L("a", 25)], [R("a", 21), R("b", 29)]],
    [[L("x", 200)], [R("x", 200)]],
]

STEPS_DUP = [
    # Duplicate (key, event time) rows on both sides across epochs.
    [[L("a", 15), L("a", 15)], [R("a", 15)]],
    [[L("a", 15)], [R("a", 15), R("a", 15)]],
    [[L("z", 300)], [R("z", 300)]],
]

STEPS_NULL_TIME = [
    # A NULL event time on the left ("n") whose key matches right rows in two epochs, plus an ordinary pair; then
    # watermark advances far past every bound. Does the NULL-time row match, stay in state, or get null-extended?
    # Right values are "y" so that `lv <> rv` holds for every key match.
    [[L("a", 15), L("n", None)], [R("a", 15, "y"), R("n", 16, "y")]],
    [[], [R("n", 30, "y")]],
    [[L("f", 200)], [R("f", 200, "y")]],
    [[L("g", 400)], [R("g", 400, "y")]],
]

RUNS: list[dict] = []
for how in HOWS:
    RUNS.append({"id": f"{how}-interval", "how": how, "cond": "interval_between", "steps": STEPS_INTERVAL})
for how in ("left_outer", "right_outer", "full_outer", "left_semi", "left_anti", "inner"):
    RUNS.append({"id": f"{how}-nulls", "how": how, "cond": "interval_between", "steps": STEPS_NULLS})
for how in ("inner", "left_outer"):
    RUNS.append({"id": f"{how}-null-safe-key", "how": how, "cond": "null_safe_key", "steps": STEPS_NULLS})
for how in ("left_outer", "inner", "right_outer"):
    RUNS.append({"id": f"{how}-one-sided-pred", "how": how, "cond": "one_sided_pred", "steps": STEPS_ONE_SIDED})
for how in ("left_semi", "left_outer", "inner"):
    RUNS.append({"id": f"{how}-matched-twice", "how": how, "cond": "interval_between", "steps": STEPS_SEMI_TWICE})
for cond in ("lower_only", "upper_only"):
    for how in ("inner", "left_outer", "right_outer", "full_outer"):
        RUNS.append({"id": f"{how}-{cond}", "how": how, "cond": cond, "steps": STEPS_ONE_SIDE_BOUND})
for how in ("inner", "left_outer", "full_outer", "left_semi"):
    RUNS.append({"id": f"{how}-window-key", "how": how, "cond": "window_key", "steps": STEPS_WINDOW_KEY})
for how in ("inner", "left_outer"):
    RUNS.append({"id": f"{how}-duplicates", "how": how, "cond": "interval_between", "steps": STEPS_DUP})
# State watermark derivation (golden 3): the plan's predicates per condition, on an inner join.
for cond in COND:
    if cond in ("interval_between",):
        continue
    RUNS.append({"id": f"derive-{cond}", "how": "inner", "cond": cond, "steps": STEPS_INTERVAL[:3]})
# Raw event-time key (`lt = rt`) with a watermark on one side only (golden 3, design S13 D4 `KeyWatermark`): the state
# watermark of each side, and which outer joins start and evict.
for wm in ("left", "right"):
    RUNS.append(
        {"id": f"derive-equal_time-wm-{wm}", "how": "inner", "cond": "equal_time", "wm": wm, "steps": STEPS_INTERVAL}
    )
    for how in ("left_outer", "right_outer", "full_outer"):
        RUNS.append(
            {"id": f"{how}-equal_time-wm-{wm}", "how": how, "cond": "equal_time", "wm": wm, "steps": STEPS_INTERVAL}
        )
# The same key where a row of the side without a watermark is below the state watermark, and where rows arrive between
# the late watermark and the state watermark of their batch.
NO_DATA_BATCHES_OFF = {"spark.sql.streaming.noDataMicroBatches.enabled": "false"}
for how in ("inner", "left_semi", "left_outer", "right_outer", "full_outer"):
    for wm in ("left", "right"):
        RUNS.append(
            {"id": f"{how}-old-rows-wm-{wm}", "how": how, "cond": "equal_time", "wm": wm, "steps": steps_old_rows(wm)}
        )
    for wm in ("both", "left", "right"):
        RUNS.append(
            {
                "id": f"{how}-held-back-wm-{wm}",
                "how": how,
                "cond": "equal_time",
                "wm": wm,
                "conf": NO_DATA_BATCHES_OFF,
                "steps": steps_held_back(wm),
            }
        )
# NULL event times where the condition has no time conjunct on that side, or the event time is the join key
# (golden 15's limits, design S13 D3 step 1 and D4): equi-only and `lv <> rv` inner joins with watermarks, and a left
# outer join on `lt = rt` and on a window key.
for how, cond in (
    ("inner", "equi_only"),
    ("left_outer", "equi_only"),
    ("inner", "non_time_residual"),
    ("inner", "equal_time"),
    ("left_outer", "equal_time"),
    ("inner", "window_key"),
    ("left_outer", "window_key"),
):
    RUNS.append({"id": f"{how}-{cond}-null-time", "how": how, "cond": cond, "steps": STEPS_NULL_TIME})
RUNS.append({"id": "chain-join-agg", "shape": "chain_join_agg", "mode": "append", "steps": STEPS_INTERVAL})
RUNS.append({"id": "chain-join-join", "shape": "chain_join_join", "mode": "append", "steps": STEPS_INTERVAL})
RUNS.append(
    {"id": "chain-join-join-one-time", "shape": "chain_join_join_one_time", "mode": "append", "steps": STEPS_INTERVAL}
)


def chain_join_join_one_time(F, s):
    """join -> join where the first join keeps one event-time column (lt), so the second may use it."""
    j = make_join(F, s, "inner", "interval_between").drop("rt")
    third = (
        s[1]
        .withWatermark("rt", "10 seconds")
        .select(F.col("rk").alias("tk"), F.col("rt").alias("tt"), F.col("rv").alias("tv"))
    )
    return j.join(third, F.expr("lk = tk AND tt BETWEEN lt - INTERVAL 5 SECONDS AND lt + INTERVAL 5 SECONDS"), "inner")


CHAINS = {
    "chain_join_agg": chain_join_agg,
    "chain_join_join": chain_join_join,
    "chain_join_join_one_time": chain_join_join_one_time,
}


def write_step(dirs, step, n):
    for i, rows in enumerate(step):
        if not rows:
            continue
        path = dirs[i] / f"part-{n:04d}.json"
        tmp = dirs[i] / f".tmp-{n:04d}"
        tmp.write_text("".join(json.dumps(r) + "\n" for r in rows))
        tmp.rename(path)


def build(F, sources, run):
    if "shape" in run:
        return CHAINS[run["shape"]](F, sources)
    return make_join(F, sources, run["how"], run["cond"], run.get("wm", "both"))


def run_scripted(spark, F, run, work: pathlib.Path) -> dict:
    dirs = [work / run["id"] / f"in{i}" for i in range(2)]
    for d in dirs:
        d.mkdir(parents=True)
    ckpt = str(work / run["id"] / "ckpt")
    emitted: dict[int, list] = {}
    schemas: list[list[dict]] = []

    def on_batch(df, batch_id):
        schemas.append(schema_of(df))
        emitted[batch_id] = rows_of(df)

    conf = run.get("conf", {})
    for key, value in conf.items():
        spark.conf.set(key, value)
    try:
        steps_out = []
        schema: list[dict] = []
        for n, step in enumerate(run["steps"]):
            write_step(dirs, step, n)
            sources = [spark.readStream.schema(SCHEMAS[i]).json(str(d)) for i, d in enumerate(dirs)]
            df = build(F, sources, run)
            schema = schema_of(df)
            q = (
                df.writeStream.foreachBatch(on_batch)
                .outputMode(run.get("mode", "append"))
                .option("checkpointLocation", ckpt)
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
            batches = []
            for p in q.recentProgress:
                if p["batchId"] in emitted and all(b["batchId"] != p["batchId"] for b in batches):
                    batches.append({**progress_entry(p), "emitted": emitted[p["batchId"]]})
            steps_out.append({"input": step, "batches": batches, "join_plan": join_plan_lines(q, work)})
        return {"kind": "steps", "schema": one_schema(schema, schemas), "steps": steps_out}
    except Exception as exc:
        return error_of(exc)
    finally:
        for key in conf:
            spark.conf.unset(key)


# ---- support matrix (goldens 1-2) ---------------------------------------------------------------------------

MATRIX_CONDS = [
    ("equi_only", "both"),
    ("interval_between", "both"),
    ("interval_between", "left"),
    ("interval_between", "right"),
    ("interval_between", "none"),
    ("interval_cast_long", "both"),
    ("interval_cast_long", "left"),
    ("interval_cast_long", "right"),
    ("lower_only", "both"),
    ("upper_only", "both"),
    ("window_key", "both"),
    ("equal_time", "both"),
    ("equal_time", "left"),
    ("equal_time", "right"),
    ("equal_time", "none"),
    ("non_time_residual", "both"),
]


def try_start(spark, F, name: str, mode: str, make, work: pathlib.Path) -> dict:
    dirs = [work / "matrix" / f"{name}-{mode}-in{i}" for i in range(2)]
    for d in dirs:
        d.mkdir(parents=True)
    sources = [spark.readStream.schema(SCHEMAS[i]).json(str(d)) for i, d in enumerate(dirs)]
    try:
        df = make(sources)
        q = df.writeStream.format("memory").queryName(f"m_{abs(hash((name, mode)))}").outputMode(mode).start()
        q.stop()
        return {"kind": "started"}
    except Exception as exc:
        return error_of(exc)


def static_df(spark, work: pathlib.Path, side: int):
    d = work / "static" / f"side{side}"
    if not d.exists():
        d.mkdir(parents=True)
        rows = [L("a", 15)] if side == 0 else [R("a", 15)]
        (d / "part-0.json").write_text("".join(json.dumps(r) + "\n" for r in rows))
    return spark.read.schema(SCHEMAS[side]).json(str(d))


def matrix(spark, F, work: pathlib.Path) -> list[dict]:
    out: list[dict] = []
    for how in HOWS:
        for cond, wm in MATRIX_CONDS:
            for mode in ("append", "update", "complete"):
                name = f"ss-{how}-{cond}-{wm}"
                make = lambda s, how=how, cond=cond, wm=wm: make_join(F, s, how, cond, wm)  # noqa: E731
                out.append(
                    {
                        "streams": "both",
                        "how": how,
                        "cond": cond,
                        "watermark": wm,
                        "mode": mode,
                        "observed": try_start(spark, F, name, mode, make, work),
                    }
                )
        for static_side in (0, 1):
            for mode in ("append", "update", "complete"):
                name = f"st-{how}-{static_side}"

                def make(s, how=how, static_side=static_side):
                    left = static_df(spark, work, 0) if static_side == 0 else s[0]
                    right = static_df(spark, work, 1) if static_side == 1 else s[1]
                    return left.join(right, F.expr(COND["equi_only"]), how)

                out.append(
                    {
                        "streams": "left" if static_side == 1 else "right",
                        "how": how,
                        "cond": "equi_only",
                        "mode": mode,
                        "observed": try_start(spark, F, name, mode, make, work),
                    }
                )
    return out


# ---- stream-static refresh (golden 7) -----------------------------------------------------------------------


def static_refresh(spark, F, work: pathlib.Path) -> dict:
    """One running query: does a batch after a change to the static side's files see the new rows?"""
    sdir = work / "refresh" / "static"
    ldir = work / "refresh" / "in0"
    sdir.mkdir(parents=True)
    ldir.mkdir(parents=True)
    (sdir / "part-0.json").write_text(json.dumps(R("a", 15, "v1")) + "\n")
    emitted: dict[int, list] = {}
    schemas: list[list[dict]] = []

    def on_batch(df, batch_id):
        schemas.append(schema_of(df))
        emitted[batch_id] = rows_of(df)

    static = spark.read.schema(SCHEMA_R).json(str(sdir))
    stream = spark.readStream.schema(SCHEMA_L).json(str(ldir))
    joined = stream.join(static, F.expr("lk = rk"), "left_outer")
    q = joined.writeStream.foreachBatch(on_batch).option("checkpointLocation", str(work / "refresh" / "ckpt")).start()

    def change_static_add_b():
        (sdir / "part-1.json").write_text(json.dumps(R("b", 15, "v1")) + "\n")

    def change_static_rewrite_a():
        tmp = sdir / ".tmp"
        tmp.write_text(json.dumps(R("a", 15, "v2")) + "\n")
        tmp.rename(sdir / "part-0.json")

    actions = [
        ("left a, b", None, [L("a", 1), L("b", 2)]),
        ("static gains b (a new file); left a, b", change_static_add_b, [L("a", 3), L("b", 4)]),
        ("static file of a rewritten (v1 -> v2); left a", change_static_rewrite_a, [L("a", 5)]),
    ]
    steps = []
    try:
        for n, (label, change, rows) in enumerate(actions):
            if change is not None:
                change()
            # Before the input is written: the running query may take it at once.
            before = set(emitted)
            write_step([ldir], [rows], n)
            q.processAllAvailable()
            new_ids = sorted(set(emitted) - before)
            steps.append({"action": label, "batches": [{"batchId": b, "emitted": emitted[b]} for b in new_ids]})
        return {"kind": "steps", "schema": one_schema(schema_of(joined), schemas), "steps": steps}
    except Exception as exc:
        return error_of(exc)
    finally:
        q.stop()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    ap.add_argument("--only", help="run only the scripted runs whose id contains this text (for debugging)")
    args = ap.parse_args()
    os.environ["TZ"] = "UTC"
    time.tzset()

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("krishiv-join-goldens")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    if spark.version != args.version:
        raise SystemExit(f"Spark is {spark.version}, expected {args.version}")
    spark.sparkContext.setLogLevel("ERROR")

    work = pathlib.Path(tempfile.mkdtemp(prefix="krishiv-join-"))
    try:
        runs: list[dict] = []
        for run in RUNS:
            if args.only and args.only not in run["id"]:
                continue
            print("run", run["id"], flush=True)
            runs.append({**run, "observed": run_scripted(spark, F, run, work)})
        if args.only:
            for r in runs:
                obs = r["observed"]
                print(r["id"], obs.get("condition") or "")
                for st in obs.get("steps", []):
                    print("  plan", st["join_plan"])
                    for b in st["batches"]:
                        ops = [
                            (o["numRowsTotal"], o["numRowsRemoved"], o["numRowsDroppedByWatermark"])
                            for o in b["stateOperators"]
                        ]
                        print("  batch", b["batchId"], b["eventTime"].get("watermark"), ops, b["emitted"])
            return
        print("matrix", flush=True)
        support = matrix(spark, F, work)
        print("static refresh", flush=True)
        refresh = static_refresh(spark, F, work)
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = {
        "format_version": FORMAT_VERSION,
        "spark_version": args.version,
        "status": "oracle",
        "generator": "tests/scripts/gen_streaming_join_goldens.py",
        "mode": "local[2], in-memory catalog, session time zone UTC, shuffle partitions 2",
        "conditions": COND,
        "runs": runs,
        "support_matrix": support,
        "static_refresh": refresh,
    }
    path = OUT_DIR / f"spark-{args.version}.json"
    path.write_text(json.dumps(out, indent=1, sort_keys=False) + "\n")
    print("wrote", path)


if __name__ == "__main__":
    main()
