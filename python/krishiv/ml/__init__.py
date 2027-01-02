# SPDX-License-Identifier: Apache-2.0
"""Feed a query over Parquet files to a PyTorch training loop, in a fixed order that can be resumed.

:func:`loader_plan` turns a DataFrame into a :class:`LoaderPlan`: the files it reads, the order of the rows and
the settings of that order. :func:`torch_dataset` opens the plan on one rank. The MLlib API is not provided: its
names raise ``KRISHIV_UNSUPPORTED_FEATURE``.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import warnings
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from krishiv import _native
from krishiv.errors import unsupported_attribute, unsupported_feature, unsupported_module

if TYPE_CHECKING:
    from importlib.machinery import ModuleSpec

    from krishiv.sql.dataframe import DataFrame
    from krishiv.sql.session import SparkSession

__all__ = ["LoaderPlan", "loader_plan", "torch_dataset"]


class LoaderPlan:
    """The rows a training run reads and their order. Made by :func:`loader_plan` or :meth:`load`.

    Every rank of a run, and every restart of it, opens the same plan. A saved plan names the files of the table
    and holds the query with its literals: protect the file as you protect the table.
    """

    def __init__(self, native: _native.MlLoaderPlan, session: SparkSession) -> None:
        self._native = native
        self._session = session

    @classmethod
    def load(cls, spark: SparkSession, path: str | os.PathLike[str]) -> LoaderPlan:
        """Reads a plan that :meth:`save` wrote. The table is checked when a rank opens the plan."""
        return cls(_native.MlLoaderPlan.from_bytes(_local(path).read_bytes()), _embedded(spark))

    def save(self, path: str | os.PathLike[str]) -> None:
        """Writes the plan to a local file, readable by its owner only. The file appears whole or not at all."""
        target = _local(path)
        handle, name = tempfile.mkstemp(prefix=f".{target.name}.", dir=target.parent)
        try:
            with os.fdopen(handle, "wb") as out:
                out.write(self._native.to_bytes())
                out.flush()
                os.fsync(out.fileno())
            Path(name).replace(target)
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise

    def describe(self) -> str:
        """The order settings, the rows an epoch leaves out or repeats, and per rank count the calculated memory limit
        and the bytes read before the first batch. Both are calculated from the row groups, not measured."""
        return self._native.describe()

    @property
    def plan_hash(self) -> str:
        """The identity of the order. A state is accepted only by a plan with the same hash."""
        return self._native.plan_hash

    @property
    def global_batch_size(self) -> int:
        """Rows in one step, over all ranks."""
        return self._native.global_batch_size

    @property
    def lanes(self) -> int:
        """The lanes the order is cut into. The number of ranks must divide it."""
        return self._native.lanes

    @property
    def window_units(self) -> int:
        """Row groups of a lane that are shuffled together."""
        return self._native.window_units

    @property
    def seed(self) -> int:
        """The seed of the shuffle."""
        return self._native.seed

    @property
    def shuffle(self) -> bool:
        """Whether rows are shuffled."""
        return self._native.shuffle

    def __repr__(self) -> str:
        return (
            f"LoaderPlan(global_batch_size={self.global_batch_size}, lanes={self.lanes}, "
            f"window_units={self.window_units}, seed={self.seed}, shuffle={self.shuffle})"
        )


def loader_plan(
    df: DataFrame,
    *,
    global_batch_size: int | None = None,
    lanes: int | None = None,
    window_units: int | None = None,
    seed: int | None = None,
    shuffle: bool | None = None,
    epoch_end: str | None = None,
    ranks: int | None = None,
    keep_arrow: Sequence[str] = (),
    like: LoaderPlan | None = None,
) -> LoaderPlan:
    """Plans the order in which a training run reads ``df``.

    ``df`` reads Parquet files and may select, filter and compute columns row by row. Joins, aggregates, sorts and
    limits are refused, and so are Delta and Iceberg tables: write the result to Parquet first.

    :param global_batch_size: rows in one step over all ranks. Required, unless ``like`` is given.
    :param lanes: the lanes of the order. The run may use any number of ranks that divides it.
    :param window_units: row groups of a lane that are shuffled together. More mix better and need more memory.
    :param seed: the seed of the shuffle, 0 by default.
    :param shuffle: ``False`` keeps the order of the files within each lane.
    :param epoch_end: ``"drop"`` (the default) leaves out the rows that do not fill a last step, ``"pad"`` repeats
        rows to fill it.
    :param ranks: the ranks the run starts with. By default those of the ``torch.distributed`` process group if one
        is initialised, else 1.
    :param keep_arrow: columns handed over as ``pyarrow`` arrays and not as tensors, such as strings.
    :param like: take the order settings of this plan, for the same data after a change of the table or query.
    """
    session = _embedded(df.sparkSession)
    if isinstance(keep_arrow, str):
        raise TypeError("keep_arrow takes a list of column names, not one string")
    group = _process_group()
    native, notes = _native.MlLoaderPlan.create(
        session._native,
        df._df,
        global_batch_size=global_batch_size,
        lanes=lanes,
        window_units=window_units,
        seed=seed,
        shuffle=shuffle,
        epoch_end=epoch_end,
        ranks=ranks if ranks is not None else (group[1] if group else 1),
        keep_arrow=list(keep_arrow),
        like=None if like is None else like._native,
        local_world_size=_local_world_size(),
    )
    _warn(notes)
    return LoaderPlan(native, session)


def torch_dataset(
    plan: LoaderPlan,
    *,
    rank: int | None = None,
    ranks: int | None = None,
    prefetch_batches: int = 2,
    decode_threads: int | None = None,
) -> Any:
    """Opens ``plan`` on this rank as a ``torch.utils.data.IterableDataset`` of ready batches.

    Each item is a ``dict`` from column name to tensor and holds this rank's part of one step, so pass the dataset to
    ``DataLoader(dataset, batch_size=None)``. Reading and decoding run on the session's own threads:
    ``num_workers`` must stay 0.

    The dataset has ``set_epoch(epoch)``, ``state_dict()`` and ``load_state_dict(state)``. The state is equal on all
    ranks and counts the batches handed out; it can be loaded with another number of ranks. Iterating again without
    ``set_epoch`` repeats the epoch.

    :param rank: this process's rank. By default that of the ``torch.distributed`` process group, else 0.
    :param ranks: the number of ranks. Give it together with ``rank``.
    :param prefetch_batches: batches made ready ahead of the training loop.
    :param decode_threads: threads that read and decode, chosen from the session's parallelism by default.
    """
    if (rank is None) != (ranks is None):
        raise ValueError("give rank and ranks together, or neither")
    if rank is None or ranks is None:
        rank, ranks = _process_group() or (0, 1)
    try:
        from torch.utils.data import IterableDataset, get_worker_info
        from torch.utils.dlpack import from_dlpack
    except ImportError as error:
        raise ImportError("krishiv.ml.torch_dataset needs PyTorch: install the package torch") from error

    loader, notes = _native.MlLoader.open(
        plan._native,
        _embedded(plan._session)._native,
        rank=rank,
        ranks=ranks,
        prefetch_batches=prefetch_batches,
        decode_threads=decode_threads,
        local_world_size=_local_world_size(),
    )
    _warn(notes)
    arrow = frozenset(plan._native.keep_arrow)

    class KrishivDataset(IterableDataset):
        """One rank's batches of a :class:`LoaderPlan`."""

        def __iter__(self) -> Iterator[dict[str, Any]]:
            if get_worker_info() is not None:
                raise _workers()
            return self._batches(loader.begin())

        def _batches(self, generation: int) -> Iterator[dict[str, Any]]:
            while (batch := loader.next_batch(generation)) is not None:
                yield {name: value if name in arrow else from_dlpack(value) for name, value in batch.items()}

        def __len__(self) -> int:
            return loader.steps

        def __reduce__(self) -> Any:
            raise _workers()

        def set_epoch(self, epoch: int) -> None:
            """Moves to the start of ``epoch``, which has an order of its own. Checks the table again."""
            _warn(loader.set_epoch(epoch))

        def state_dict(self) -> dict[str, Any]:
            """The position after the last batch handed out."""
            state: dict[str, Any] = json.loads(loader.state_dict())
            return state

        def load_state_dict(self, state_dict: Mapping[str, Any]) -> None:
            """Continues at a position that :meth:`state_dict` returned, on any number of ranks."""
            loader.load_state_dict(json.dumps(dict(state_dict)))

    return KrishivDataset()


def _workers() -> Exception:
    return unsupported_feature(
        "a krishiv.ml dataset in a DataLoader worker process (use num_workers=0: the session reads on its own threads)"
    )


def _embedded(session: Any) -> SparkSession:
    from krishiv.sql.session import SparkSession

    if not isinstance(session, SparkSession):
        raise unsupported_feature("krishiv.ml with a Spark Connect session (use an embedded krishiv.SparkSession)")
    return session


def _local(path: str | os.PathLike[str]) -> Path:
    text = os.fspath(path)
    if "://" in text:
        raise ValueError("a loader plan is saved to and loaded from a local path, not a URL")
    return Path(text)


def _process_group() -> tuple[int, int] | None:
    """The rank and size of an initialised process group. Never imports torch."""
    distributed = sys.modules.get("torch.distributed")
    if distributed is None or not distributed.is_available() or not distributed.is_initialized():
        return None
    return distributed.get_rank(), distributed.get_world_size()


def _local_world_size() -> int | None:
    """The ranks on this machine, as ``torchrun`` tells them."""
    text = os.environ.get("LOCAL_WORLD_SIZE")
    if not text:
        return None
    if not text.isdecimal() or int(text) == 0:
        raise ValueError(f"the environment variable LOCAL_WORLD_SIZE is not a positive number: {text!r}")
    return int(text)


def _warn(notes: list[str]) -> None:
    for note in notes:
        warnings.warn(note, UserWarning, stacklevel=3)


_MLLIB = "krishiv.ml.{}, a name of the MLlib API (there is no machine-learning library)"


class _MllibModules:
    """Refuses ``krishiv.ml.feature`` and the other MLlib modules by name, also for ``from krishiv.ml import``."""

    @staticmethod
    def find_spec(fullname: str, path: object = None, target: object = None) -> ModuleSpec | None:
        if fullname.startswith("krishiv.ml."):
            raise unsupported_module(_MLLIB.format(fullname.removeprefix("krishiv.ml.")))
        return None


if not any(getattr(finder, "__name__", "") == "_MllibModules" for finder in sys.meta_path):
    sys.meta_path.append(_MllibModules)


def __getattr__(name: str) -> Any:
    if name.startswith("_"):
        raise AttributeError(f"module 'krishiv.ml' has no attribute {name!r}")
    raise unsupported_attribute(_MLLIB.format(name))
