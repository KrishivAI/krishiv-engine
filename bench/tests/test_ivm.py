# SPDX-License-Identifier: Apache-2.0
"""The refresh benchmark's SQL, its gates and its report; the engine is not run."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv_bench import ivm
from krishiv_bench.runner import load_queries


def step(rate: float, changes: float, full: float = 100.0, reason: str = "", equal: bool | None = True) -> dict:
    return {"rate": rate, "views": {"q01": {"changes_s": changes, "full_s": full, "reason": reason, "equal": equal}}}


def cost(*steps: dict) -> dict:
    return ivm.cost_gates(steps, ["q01"])["q01"]


def test_batches_do_not_overlap_and_fit():
    assert ivm.batch_ranges([0.001, 0.01, 0.001]) == [(0, 1000), (1000, 11000), (11000, 12000)]
    with pytest.raises(ValueError, match="use fewer or smaller steps"):
        ivm.batch_ranges([0.4] * 3)


def test_a_changed_table_is_partitioned_by_batch():
    sql = ivm.create_table_sql("orders", [(0, 10), (10, 20)])
    assert "PARTITIONED BY (batch)" in sql
    assert "WHEN pmod(hash(o_orderkey), 1000000) >= 10 AND pmod(hash(o_orderkey), 1000000) < 20 THEN 2" in sql
    assert "batch" not in ivm.create_table_sql("nation", [(0, 10)])


def test_an_insert_shifts_only_the_order_key():
    sql = ivm.insert_sql("lineitem", ["l_orderkey", "l_partkey"], (0, 10), 7, 700)
    assert sql.startswith("INSERT INTO lineitem SELECT l_orderkey + 700, l_partkey, 7 FROM src_lineitem WHERE")


def test_the_cost_gates_hold_for_a_cheap_linear_refresh():
    gate = cost(step(0.0001, 1), step(0.001, 2), step(0.01, 20), step(0.1, 200))
    assert gate["share"] == 0.02
    assert gate["growth"] == pytest.approx(1)
    assert gate["pass"]


@pytest.mark.parametrize(
    "steps",
    [
        [step(0.001, 6), step(0.01, 7)],  # over 5% of the recompute
        [step(0.001, 1), step(0.01, 21)],  # over twice linear
        [step(0.001, 1), step(0.01, 15), step(0.1, 225)],  # each pair under twice linear, the whole range over
        [step(0.001, 1), step(0.01, 2, reason="cost")],  # recomputed
        [step(0.001, 1), step(0.01, 2, equal=False)],  # other rows
        [step(0.01, 1), step(0.1, 2)],  # the gated rate was not run
        [step(0.001, 1)],  # no growth to judge
    ],
)
def test_a_missed_cost_gate_fails(steps: list[dict]):
    assert not cost(*steps)["pass"]


def test_a_refresh_without_changed_rows_is_not_a_recompute():
    gate = cost(step(0.001, 1, reason=ivm.UNCHANGED), step(0.01, 2, reason=ivm.UNCHANGED))
    assert gate["recomputed"] == {}
    assert gate["pass"]


def test_every_column_of_a_view_has_a_name():
    q18 = next(q.sql for q in load_queries("tpch", "krishiv", ["q18"]))
    assert "sum(l_quantity) AS sum_quantity" in ivm.view_sql(q18)
    assert ivm.view_sql("SELECT a, sum(b) AS s FROM t;\n") == "SELECT a, sum(b) AS s FROM t"


def churn(late: float = 1.0, late_bytes: int = 100, **last) -> dict:
    steps = [{**step(0.001, 1), "state_bytes": 100} for _ in range(6)]
    steps += [{**step(0.001, late, **last), "state_bytes": late_bytes} for _ in range(2)]
    return ivm.churn_gates(steps, ["q01"])


def test_churn_gates():
    assert churn()["pass"]
    assert not churn(late=1.6)["pass"]
    assert not churn(late_bytes=126)["pass"]
    assert not churn(late_bytes=0)["pass"]  # no saved state found: nothing was measured
    assert not churn(equal=False)["pass"]
    assert not churn(reason="missing_operator_state")["pass"]
    with pytest.raises(ValueError, match="at least four"):
        ivm.churn_gates([], ["q01"])


def test_a_churn_run_that_compared_nothing_fails():
    steps = [{**step(0.001, 1, equal=None), "state_bytes": 1} for _ in range(8)]
    assert not ivm.churn_gates(steps, ["q01"])["pass"]


def test_the_report_names_the_refused_queries_and_why_a_view_failed():
    steps = [step(0.001, 1), step(0.01, 2, reason="cost")]
    record = {
        "kind": "ivm-cost",
        "dataset": {"scale_factor": 1},
        "load_at_start": 0.5,
        "steps": steps,
        "gates": ivm.cost_gates(steps, ["q01"]),
        "refused": {"q15": "no"},
    }
    text = ivm.markdown(record)
    assert "| q01 | 1,000 | 2,000 | 100,000 | 1.0% | 0.20 | FAIL: recomputed, cost |" in text
    assert "No view of q15: no" in text


def test_tree_bytes(tmp_path: Path):
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "x").write_bytes(b"123")
    assert ivm.tree_bytes(tmp_path) == 3


def test_a_run_without_the_gate_rate_is_not_judged():
    gate = {"equal": True, "recomputed": {}, "share": None, "pass": False}
    assert ivm._verdict(gate) == "not judged: no step at 0.1%"
    assert ivm._verdict({**gate, "share": 0.5}) == "FAIL"


def test_only_the_state_of_the_refreshed_views_counts(tmp_path: Path):
    for view, size in (("q01_changes", 3), ("q01_full", 50), ("q02_changes", 700)):
        state = tmp_path / "db" / view / "_krishiv_state" / "1" / "state"
        state.mkdir(parents=True)
        (state / "x").write_bytes(b"1" * size)
    assert ivm.state_bytes(tmp_path, ["q01"]) == 3
