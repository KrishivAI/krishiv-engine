# SPDX-License-Identifier: Apache-2.0
"""``krishiv.ml``: plans, batches, resume and refusals. The tests of ``torch_dataset`` need PyTorch, which CI
installs on its coverage leg; the others read the DLPack capsules with numpy."""

from __future__ import annotations

import pickle
import stat
import subprocess
import sys
from itertools import chain
from types import SimpleNamespace
from typing import Any

import pytest

from krishiv import _native
from krishiv.ml import LoaderPlan, loader_plan, torch_dataset

np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROWS = 4096
GROUP = 128


class _Capsule:
    """A DLPack capsule as numpy takes it."""

    def __init__(self, capsule: Any) -> None:
        self._capsule = capsule

    def __dlpack__(self, **_: Any) -> Any:
        return self._capsule

    def __dlpack_device__(self) -> tuple[int, int]:
        return (1, 0)


def _array(capsule: Any) -> Any:
    return np.from_dlpack(_Capsule(capsule))


@pytest.fixture
def spark():
    from krishiv.sql.session import SparkSession

    return SparkSession(_native.Session([]), [])


@pytest.fixture
def table(tmp_path):
    folder = tmp_path / "table"
    folder.mkdir()
    for part in range(2):
        ids = np.arange(part * ROWS // 2, (part + 1) * ROWS // 2, dtype=np.int64)
        vectors = pa.FixedSizeListArray.from_arrays(pa.array(np.repeat(ids, 3).astype(np.float32)), 3)
        rows = pa.table({"id": ids, "x": ids / 2, "v": vectors, "name": [f"n{i}" for i in ids]})
        pq.write_table(rows, folder / f"part-{part}.parquet", row_group_size=GROUP)
    return folder


def _plan(spark, table, **settings: Any) -> LoaderPlan:
    settings = {"global_batch_size": 64, "lanes": 4, "window_units": 2, "seed": 7} | settings
    return loader_plan(spark.read.parquet(str(table)).select("id", "x"), **settings)


def _open(plan: LoaderPlan, rank: int = 0, ranks: int = 1) -> Any:
    loader, _ = _native.MlLoader.open(
        plan._native,
        plan._session._native,
        rank=rank,
        ranks=ranks,
        prefetch_batches=2,
        decode_threads=None,
        local_world_size=ranks,
    )
    return loader


def _ids(loader: Any, limit: int | None = None) -> list[list[int]]:
    generation = loader.begin()
    batches = []
    while limit is None or len(batches) < limit:
        batch = loader.next_batch(generation)
        if batch is None:
            break
        batches.append(_array(batch["id"]).tolist())
    return batches


def _steps(plan: LoaderPlan, ranks: int) -> list[list[int]]:
    """Each step's ids, the parts of the ranks in rank order."""
    parts = [_ids(_open(plan, rank, ranks)) for rank in range(ranks)]
    return [list(chain.from_iterable(step)) for step in zip(*parts, strict=True)]


def test_an_epoch_reads_every_row_once(spark, table):
    steps = _ids(_open(_plan(spark, table)))
    ids = list(chain.from_iterable(steps))
    assert {len(step) for step in steps} == {64}
    assert len(ids) == len(set(ids))
    # `epoch_end="drop"` leaves out less than a step of each lane.
    assert ROWS - 4 * 64 < len(ids) <= ROWS
    assert ids != sorted(ids)


def test_a_step_holds_the_same_rows_on_every_rank_count(spark, table):
    plan = _plan(spark, table)
    one = [sorted(step) for step in _steps(plan, 1)]
    for ranks in (2, 4):
        assert [sorted(step) for step in _steps(plan, ranks)] == one


@pytest.mark.parametrize(("lanes", "before", "after"), [(4, 1, 2), (4, 4, 1), (16, 16, 8)])
def test_a_run_resumes_from_a_state_on_another_rank_count(spark, table, lanes, before, after):
    plan = _plan(spark, table, lanes=lanes)
    whole = [sorted(step) for step in _steps(plan, 1)]
    assert len(whole) > 5
    states = []
    for rank in range(before):
        loader = _open(plan, rank, before)
        assert len(_ids(loader, limit=5)) == 5
        states.append(loader.state_dict())
    assert all(state == states[0] for state in states)
    rest = []
    for rank in range(after):
        loader = _open(plan, rank, after)
        loader.load_state_dict(states[0])
        assert loader.state_dict() == states[0]
        rest.append(_ids(loader))
    assert [sorted(chain.from_iterable(step)) for step in zip(*rest, strict=True)] == whole[5:]


_PLAN_ELSEWHERE = """
import sys
from krishiv import _native
from krishiv.ml import loader_plan
from krishiv.sql.session import SparkSession

df = SparkSession(_native.Session([]), []).read.parquet(sys.argv[1]).select("id", "x")
print(loader_plan(df, global_batch_size=64, lanes=4, window_units=2, seed=7).plan_hash)
"""


def test_two_processes_compute_the_same_plan_hash(spark, table):
    run = subprocess.run(
        [sys.executable, "-c", _PLAN_ELSEWHERE, str(table)], capture_output=True, text=True, check=False, timeout=120
    )
    assert run.returncode == 0, run.stderr
    assert run.stdout.strip() == _plan(spark, table).plan_hash


def test_epochs_differ_and_repeat(spark, table):
    loader = _open(_plan(spark, table))
    zero = _ids(loader)
    assert loader.set_epoch(1) == []
    one = _ids(loader)
    assert one != zero
    assert loader.set_epoch(0) == []
    assert _ids(loader) == zero


def test_a_state_of_another_plan_is_refused(spark, table):
    state = _open(_plan(spark, table)).state_dict()
    with pytest.raises(Exception, match="KRISHIV_ML_LOADER"):
        _open(_plan(spark, table, seed=8)).load_state_dict(state)


def test_a_saved_plan_gives_the_same_order(spark, table, tmp_path):
    plan = _plan(spark, table)
    assert isinstance(plan._native.to_bytes(), bytes)
    file = tmp_path / "run.plan"
    plan.save(file)
    if sys.platform != "win32":  # Windows has no POSIX permission bits
        assert stat.S_IMODE(file.stat().st_mode) == 0o600
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".")] == []
    loaded = LoaderPlan.load(spark, file)
    assert loaded.plan_hash == plan.plan_hash
    assert _ids(_open(loaded)) == _ids(_open(plan))
    damaged = bytearray(file.read_bytes())
    damaged[len(damaged) // 2] ^= 1
    file.write_bytes(damaged)
    with pytest.raises(Exception, match="KRISHIV_ML_LOADER"):
        LoaderPlan.load(spark, file)


def test_a_rewritten_or_missing_file_stops_the_run(spark, table):
    plan = _plan(spark, table)
    part = table / "part-1.parquet"
    pq.write_table(pq.read_table(part).slice(1), part, row_group_size=GROUP)
    with pytest.raises(Exception, match="KRISHIV_ML_LOADER"):
        _ids(_open(plan))
    part.unlink()
    with pytest.raises(Exception, match="KRISHIV_ML_LOADER"):
        _ids(_open(plan))


def test_vectors_become_rows_of_a_matrix_and_strings_stay_arrow(spark, table):
    df = spark.read.parquet(str(table)).select("id", "v", "name")
    plan = loader_plan(df, global_batch_size=64, lanes=4, window_units=2, keep_arrow=["name"])
    loader = _open(plan)
    batch = loader.next_batch(loader.begin())
    ids, vectors = _array(batch["id"]), _array(batch["v"])
    assert vectors.shape == (64, 3)
    assert vectors.dtype == np.float32
    assert (vectors == ids[:, None]).all()
    assert batch["name"].to_pylist() == [f"n{i}" for i in ids]


@pytest.mark.parametrize("merge", ["false", "true"])
def test_a_file_with_other_vectors_added_later_does_not_stop_the_run(spark, table, merge):
    df = spark.read.option("mergeSchema", merge).parquet(str(table)).select("id", "v")
    tensors = loader_plan(df, global_batch_size=64, lanes=4, window_units=2)
    arrays = loader_plan(df, global_batch_size=64, lanes=4, window_units=2, keep_arrow=["v"])
    running = _open(tensors)
    vectors = pa.FixedSizeListArray.from_arrays(pa.array(np.zeros(20, np.float32)), 2)
    rows = pa.table({"id": np.arange(10), "x": np.zeros(10), "v": vectors, "name": ["new"] * 10})
    pq.write_table(rows, table / "a-new.parquet")

    warnings = running.set_epoch(1)
    assert any("1 files were added" in w for w in warnings)
    for loader in (running, _open(tensors)):
        batch = loader.next_batch(loader.begin())
        assert _array(batch["v"]).shape == (64, 3)
    loader = _open(arrays)
    assert loader.next_batch(loader.begin())["v"].type.list_size == 3


def test_a_file_written_again_with_other_vectors_is_named(spark, table):
    df = spark.read.parquet(str(table)).select("id", "v")
    plan = loader_plan(df, global_batch_size=64, lanes=4, window_units=2)
    for part in table.iterdir():
        ids = pq.read_table(part)["id"]
        vectors = pa.FixedSizeListArray.from_arrays(pa.array(np.zeros(2 * len(ids), np.float32)), 2)
        rows = pa.table({"id": ids, "x": np.zeros(len(ids)), "v": vectors, "name": ["n"] * len(ids)})
        pq.write_table(rows, part, row_group_size=GROUP)
    with pytest.raises(Exception, match="UNIT_CHANGED"):
        _open(plan)


def test_a_tensor_outlives_its_loader(spark, table):
    loader = _open(_plan(spark, table))
    batch = loader.next_batch(loader.begin())
    ids, halves = _array(batch["id"]), _array(batch["x"])
    del batch, loader
    assert (halves == ids / 2).all()


def test_refusals_name_the_reason(spark, table):
    df = spark.read.parquet(str(table))
    with pytest.raises(Exception, match="name"):
        loader_plan(df.select("id", "name"), global_batch_size=64)
    with pytest.raises(Exception, match="KRISHIV"):
        loader_plan(df.groupBy("id").count(), global_batch_size=64)
    with pytest.raises(Exception, match="KRISHIV"):
        loader_plan(df.select("id").limit(5), global_batch_size=64)
    with pytest.raises(Exception, match="global_batch_size"):
        loader_plan(df.select("id"))
    with pytest.raises(TypeError, match="keep_arrow"):
        loader_plan(df.select("id"), global_batch_size=64, keep_arrow="id")
    with pytest.raises(Exception, match="KRISHIV_ML_LOADER"):
        _open(_plan(spark, table), 0, 3)


@pytest.mark.parametrize(
    "build",
    [
        lambda df: df.join(df.withColumnRenamed("x", "y"), "id").select("x", "y"),
        lambda df: df.select("id").union(df.select("id")),
        lambda df: df.select("id").orderBy("id"),
        lambda df: df.select("id").distinct(),
        lambda df: df.selectExpr("explode(array(id, id)) AS id"),
        lambda df: df.selectExpr("sum(id) OVER (PARTITION BY x) AS s"),
        lambda df: df.selectExpr("rand(1) AS r"),
        lambda df: df.where("current_date() > DATE'2020-01-01'").select("id"),
        lambda df: df.selectExpr("hour(timestamp_micros(id)) AS h"),
    ],
    ids=["join", "union", "sort", "distinct", "explode", "window", "rand", "clock", "time zone"],
)
def test_a_query_that_is_not_one_fixed_row_per_row_is_refused(spark, table, build):
    with pytest.raises(Exception, match="KRISHIV"):
        loader_plan(build(spark.read.parquet(str(table))), global_batch_size=64)


def test_a_dataset_works_in_a_torch_data_loader(spark, table):
    torch = pytest.importorskip("torch")
    plan = _plan(spark, table)
    dataset = torch_dataset(plan)
    batches = list(torch.utils.data.DataLoader(dataset, batch_size=None))
    assert [b["id"].tolist() for b in batches] == _ids(_open(plan))
    assert len(dataset) == len(batches)
    assert dataset.state_dict()["step"] == len(batches)
    with pytest.raises(Exception, match="num_workers=0"):
        list(torch.utils.data.DataLoader(dataset, batch_size=None, num_workers=1))


def _torch_ids(batches: Any) -> list[list[int]]:
    return [batch["id"].tolist() for batch in batches]


def test_a_dataset_hands_over_tensors_and_arrow_columns(spark, table):
    torch = pytest.importorskip("torch")
    df = spark.read.parquet(str(table)).select("id", "v", "name")
    batch = next(iter(torch_dataset(loader_plan(df, global_batch_size=64, lanes=4, keep_arrow=["name"]))))
    assert (batch["id"].dtype, batch["v"].dtype) == (torch.int64, torch.float32)
    assert batch["v"].shape == (64, 3)
    assert torch.equal(batch["v"], batch["id"].float()[:, None].expand(64, 3))
    assert batch["name"].to_pylist() == [f"n{i}" for i in batch["id"].tolist()]


def test_a_dataset_resumes_and_moves_to_another_epoch(spark, table):
    pytest.importorskip("torch")
    plan = _plan(spark, table)
    dataset = torch_dataset(plan)
    whole = _torch_ids(dataset)
    rows = iter(dataset)
    first = [next(rows) for _ in range(5)]
    assert _torch_ids(first) == whole[:5]
    other = torch_dataset(plan)
    other.load_state_dict(dataset.state_dict())
    assert _torch_ids(other) == whole[5:]
    pq.write_table(pq.read_table(table / "part-0.parquet"), table / "part-2.parquet")
    with pytest.warns(UserWarning, match="1 files were added"):
        dataset.set_epoch(1)
    moved = _torch_ids(dataset)
    assert len(moved) == len(whole)
    assert moved != whole


def test_a_dataset_is_refused_in_a_worker_process(spark, table, monkeypatch):
    data = pytest.importorskip("torch.utils.data")
    with pytest.raises(Exception, match="num_workers=0"):
        pickle.dumps(torch_dataset(_plan(spark, table)))
    monkeypatch.setattr(data, "get_worker_info", lambda: SimpleNamespace(id=0))
    with pytest.raises(Exception, match="num_workers=0"):
        iter(torch_dataset(_plan(spark, table)))


def test_the_process_group_gives_rank_and_ranks(spark, table, monkeypatch):
    pytest.importorskip("torch.utils.data")
    plan = _plan(spark, table)
    group = SimpleNamespace(
        is_available=lambda: True, is_initialized=lambda: True, get_rank=lambda: 1, get_world_size=lambda: 2
    )
    monkeypatch.setitem(sys.modules, "torch.distributed", group)
    monkeypatch.setenv("LOCAL_WORLD_SIZE", "2")  # as torchrun sets it
    assert _torch_ids(torch_dataset(plan)) == _ids(_open(plan, 1, 2))
    assert _torch_ids(torch_dataset(plan, rank=0, ranks=2)) == _ids(_open(plan, 0, 2))


def test_rank_and_ranks_belong_together(spark, table):
    plan = _plan(spark, table)
    for given in ({"rank": 0}, {"ranks": 1}):
        with pytest.raises(ValueError, match="rank and ranks together"):
            torch_dataset(plan, **given)


def test_a_dataset_without_torch_names_the_package(spark, table, monkeypatch):
    monkeypatch.setitem(sys.modules, "torch.utils.data", None)
    with pytest.raises(ImportError, match="install the package torch"):
        torch_dataset(_plan(spark, table))


def test_a_plan_shows_its_settings_and_does_not_change(spark, table):
    plan = _plan(spark, table, shuffle=False)
    settings = {"global_batch_size": 64, "lanes": 4, "window_units": 2, "seed": 7, "shuffle": False}
    assert {name: getattr(plan, name) for name in settings} == settings
    assert repr(plan) == "LoaderPlan(global_batch_size=64, lanes=4, window_units=2, seed=7, shuffle=False)"
    assert "64" in plan.describe()
    for name in (*settings, "plan_hash"):
        with pytest.raises(AttributeError):
            setattr(plan, name, 1)


def test_a_failed_save_leaves_no_file(spark, table, tmp_path):
    folder = tmp_path / "plans"
    (folder / "run.plan").mkdir(parents=True)
    with pytest.raises((IsADirectoryError, PermissionError)):  # the second on Windows
        _plan(spark, table).save(folder / "run.plan")
    assert [path.name for path in folder.iterdir()] == ["run.plan"]
    with pytest.raises(ValueError, match="local path"):
        _plan(spark, table).save("s3://bucket/run.plan")


def test_the_ranks_on_this_machine_come_from_torchrun(spark, table, monkeypatch):
    monkeypatch.setenv("LOCAL_WORLD_SIZE", "2")
    assert _plan(spark, table, ranks=2).lanes == 4
    for wrong in ("0", "two"):
        monkeypatch.setenv("LOCAL_WORLD_SIZE", wrong)
        with pytest.raises(ValueError, match="LOCAL_WORLD_SIZE"):
            _plan(spark, table)


def test_other_sessions_and_private_names_are_refused():
    import krishiv.ml

    connect: Any = SimpleNamespace(sparkSession=object())
    with pytest.raises(Exception, match="Spark Connect session"):
        loader_plan(connect, global_batch_size=64)
    with pytest.raises(AttributeError, match="_missing"):
        krishiv.ml._missing  # noqa: B018
