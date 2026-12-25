# SPDX-License-Identifier: Apache-2.0
import pytest

from krishiv_bench import large_program as lp


def test_generate_is_deterministic_for_a_seed():
    assert lp.generate(300, seed=7) == lp.generate(300, seed=7)
    assert lp.generate(300, seed=7) != lp.generate(300, seed=8)


def test_generated_shape_stays_within_the_limits():
    program = lp.generate(1_000)
    assert len(program.views) == 1_000
    assert len(program.tables) == 100
    seen: set[str] = set()
    for view in program.views:
        assert view.parent is None or view.parent in seen
        assert 2 <= len(view.tables) + (view.parent is not None) <= 8
        assert 1 <= view.depth <= lp.MAX_DEPTH
        seen.add(view.name)
    assert all(v.depth >= lp.MIN_DEPTH for v in program.chain_ends()[:-1])


def test_generate_rejects_an_empty_program():
    with pytest.raises(ValueError, match="at least 1"):
        lp.generate(0)


def test_view_sql_joins_the_parent_and_the_tables():
    view = lp.View("v1", "v0", ("t0",), 2)
    assert lp.view_sql(view) == (
        "CREATE TEMPORARY VIEW v1 AS\nSELECT j0.k, j0.m + j1.m AS m\nFROM v0 AS j0\n  JOIN t0 AS j1 ON j0.k = j1.k"
    )


def test_dbt_project_uses_refs_sources_and_a_macro(tmp_path):
    program = lp.generate(20)
    lp.write_dbt_project(program, tmp_path)
    child = next(v for v in program.views if v.parent)
    model = (tmp_path / "models" / f"{child.name}.sql").read_text()
    assert f"{{{{ ref('{child.parent}') }}}}" in model
    assert f"{{{{ from_raw('{child.tables[0]}') }}}}" in model
    assert "source('raw'" in (tmp_path / "macros" / "from_raw.sql").read_text()
    assert f"- name: {program.tables[0]}" in (tmp_path / "models" / "sources.yml").read_text()


def test_a_smaller_dbt_project_replaces_a_larger_one(tmp_path):
    lp.write_dbt_project(lp.generate(20), tmp_path)
    for name in ("vendors", "v1"):
        (tmp_path / "models" / f"{name}.sql").write_text("SELECT 1")
    small = lp.generate(5)
    lp.write_dbt_project(small, tmp_path)
    models = {path.stem for path in (tmp_path / "models").glob("*.sql")}
    assert models == {view.name for view in small.views} | {"vendors", "v1"}


class _Session:
    def __init__(self):
        self.statements: list[str] = []
        self.collected: list[str] = []

    def sql(self, statement):
        self.statements.append(statement)
        return self

    def collect(self):
        self.collected.append(self.statements[-1])
        return []


def test_measure_step_runs_every_phase():
    program = lp.generate(100)
    session = _Session()
    step = lp.measure_step(session, program)
    counts = {name: phase["statements"] for name, phase in step["phases"].items()}
    assert counts == {"create_tables": 10, "create_views": 100, "explain": len(program.chain_ends())}
    assert len(session.statements) == sum(counts.values())
    assert session.collected == session.statements


def test_growth_names_the_phases_that_are_faster_than_linear():
    steps = [
        {"views": n, "phases": {"linear": {"seconds": n * 0.01}, "square": {"seconds": n * n * 0.01}}}
        for n in (100, 1_000, 10_000)
    ]
    got = lp.growth(steps)
    assert got["slopes"] == pytest.approx({"linear": 1.0, "square": 2.0})
    assert got["superlinear"] == ["square"]


def test_slope_needs_two_sizes():
    assert lp.slope([100], [1.0]) is None
