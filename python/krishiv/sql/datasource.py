# SPDX-License-Identifier: Apache-2.0
"""The Python Data Source API (batch), shaped like ``pyspark.sql.datasource`` of Spark 4.3.0.

A user subclasses :class:`DataSource` (and :class:`DataSourceReader`, :class:`DataSourceWriter` or
:class:`DataSourceArrowWriter`), registers the class with ``spark.dataSource.register(cls)`` and then
reads with ``spark.read.format(name)`` and writes with ``df.write.format(name)``.

How it runs here:

* The schema is fixed when ``load`` is called (Spark's ``create_data_source`` step).
* The reader's ``partitions()`` runs once per ``load``, when the first scan runs (planning and ``EXPLAIN`` read
  nothing). Every scan without pushed filters shares that list, in later actions and within one query, as in Spark: a
  source that lists files sees new ones after a new ``load``. A scan with pushed filters plans its own read, so a
  filtered DataFrame used twice in one query plans twice. ``read()`` runs on every scan. Partitions are read in
  parallel, one task each, on threads of this process; a pure-Python ``read`` still shares the interpreter lock. Rows
  come in partition order and ``spark_partition_id()`` is the position in the list.
* The reader is pickled before ``partitions()`` runs and each partition is read by its own copy, as in Spark: state
  set in ``partitions()`` or by another partition's ``read`` is not seen. A reader or partition that does not
  pickle fails the query.
* Batches are handed over one at a time, so a source may be larger than memory.
* ``read`` may yield tuples, ``Row`` objects, lists or ``pyarrow.RecordBatch`` objects; they are cast to
  the declared schema.
* A write runs as one task over every row of the DataFrame, then ``commit`` (or ``abort`` when the task
  failed, with ``None`` for the failed task's message). A ``commit`` that raises is followed by ``abort``.
* Filter pushdown: ``spark.sql.python.filterPushdown.enabled`` is off by default, as in Spark 4.3.0; a
  reader that overrides ``pushFilters`` then fails with ``DATA_SOURCE_PUSHDOWN_DISABLED``. With the switch on,
  ``pushFilters`` gets the filters Spark would offer, and the engine applies those it hands back.
* The ``DataSource`` instance is created once by ``load`` and reused by every plan of the DataFrame.
  Spark pickles the instance once ``load`` has its schema and unpickles that copy for each planning, so state
  that ``reader()`` sets on the instance does not reach the next action. Krishiv calls ``reader()`` on the same
  instance for each planning, so there it does. Do not rely on it.
* The streaming classes (``DataSourceStreamReader``, ``SimpleDataSourceStreamReader``,
  ``DataSourceStreamWriter``, ``DataSourceStreamArrowWriter``) are P4: ``streamReader`` and
  ``streamWriter`` raise ``NOT_IMPLEMENTED``.
"""

from __future__ import annotations

import contextlib
import inspect
import io
import pickle
import weakref
from abc import ABC, abstractmethod
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from types import FunctionType, ModuleType
from typing import TYPE_CHECKING, Any

from krishiv.errors import (
    AnalysisException,
    PySparkAssertionError,
    PySparkException,
    PySparkNotImplementedError,
    PySparkRuntimeError,
    PySparkTypeError,
    PythonException,
)
from krishiv.sql.types import DataType, StructType

if TYPE_CHECKING:
    from krishiv.sql.dataframe import DataFrame
    from krishiv.sql.session import SparkSession

__all__ = [
    "CaseInsensitiveDict",
    "DataSource",
    "DataSourceArrowWriter",
    "DataSourceReader",
    "DataSourceRegistration",
    "DataSourceWriter",
    "EqualNullSafe",
    "EqualTo",
    "Filter",
    "GreaterThan",
    "GreaterThanOrEqual",
    "In",
    "InputPartition",
    "IsNotNull",
    "IsNull",
    "LessThan",
    "LessThanOrEqual",
    "Not",
    "StringContains",
    "StringEndsWith",
    "StringStartsWith",
    "WriterCommitMessage",
]

#: The conf that lets the engine call ``DataSourceReader.pushFilters`` (internal in Spark 4.3.0, off by default).
PUSHDOWN_CONF = "spark.sql.python.filterPushdown.enabled"
#: Rows per Arrow batch a read hands the engine (Spark's ``spark.sql.execution.arrow.maxRecordsPerBatch``).
MAX_BATCH_ROWS = 10_000

ColumnPath = tuple[str, ...]


class CaseInsensitiveDict(dict):  # type: ignore[type-arg]
    """The options of a data source: ``options["Path"]`` and ``options["path"]`` are one key."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        self.update(*args, **kwargs)

    def __setitem__(self, key: str, value: Any) -> None:
        super().__setitem__(key.lower(), value)

    def __getitem__(self, key: str) -> Any:
        return super().__getitem__(key.lower())

    def __delitem__(self, key: str) -> None:
        super().__delitem__(key.lower())

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and super().__contains__(key.lower())

    def get(self, key: str, default: Any = None) -> Any:  # ty: ignore[invalid-method-override]
        return super().get(key.lower(), default)

    def pop(self, key: str, *default: Any) -> Any:  # ty: ignore[invalid-method-override]
        return super().pop(key.lower(), *default)

    def setdefault(self, key: str, default: Any = None) -> Any:
        return super().setdefault(key.lower(), default)

    def update(self, *args: Any, **kwargs: Any) -> None:
        # Pairs are applied in order, so of ``Path`` then ``path`` the later one wins.
        for arg in args:
            for key, value in arg.items() if hasattr(arg, "items") else arg:
                self[key] = value
        for key, value in kwargs.items():
            self[key] = value

    def copy(self) -> CaseInsensitiveDict:
        return CaseInsensitiveDict(self)


# ---- the filters ``pushFilters`` receives (Spark 4.1+) ----------------------------------------------


@dataclass(frozen=True)
class Filter(ABC):  # noqa: B024  (an abstract marker, as in Spark)
    """The base class of the filters a reader may be offered."""


@dataclass(frozen=True)
class EqualTo(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class EqualNullSafe(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class GreaterThan(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class GreaterThanOrEqual(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class LessThan(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class LessThanOrEqual(Filter):
    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class In(Filter):
    attribute: ColumnPath
    value: tuple[Any, ...]


@dataclass(frozen=True)
class IsNull(Filter):
    attribute: ColumnPath


@dataclass(frozen=True)
class IsNotNull(Filter):
    attribute: ColumnPath


@dataclass(frozen=True)
class Not(Filter):
    child: Filter


@dataclass(frozen=True)
class StringStartsWith(Filter):
    attribute: ColumnPath
    value: str


@dataclass(frozen=True)
class StringEndsWith(Filter):
    attribute: ColumnPath
    value: str


@dataclass(frozen=True)
class StringContains(Filter):
    attribute: ColumnPath
    value: str


# ---- the API classes ------------------------------------------------------------------------------


class InputPartition:
    """A partition of a read: ``value`` is anything picklable that ``read`` needs to read it."""

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        attributes = ", ".join(f"{k}={v!r}" for k, v in self.__dict__.items())
        return f"{self.__class__.__name__}({attributes})"


class WriterCommitMessage:
    """What one write task returns to ``commit`` or ``abort``."""


class DataSource(ABC):  # noqa: B024  (Spark's methods all have defaults)
    """The entry point: a name, a schema, a reader and optionally a writer."""

    def __init__(self, options: dict[str, str]) -> None:
        self.options = options

    @classmethod
    def name(cls) -> str:
        """The short name of the source, as in ``spark.read.format(name)`` (default: the class name)."""
        return cls.__name__

    def schema(self) -> StructType | str:
        """The source's schema: a :class:`StructType` or a DDL string."""
        raise PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": "schema"})

    def reader(self, schema: StructType) -> DataSourceReader:
        raise PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": "reader"})

    def writer(self, schema: StructType, overwrite: bool) -> DataSourceWriter:
        raise PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": "writer"})

    def streamReader(self, schema: StructType) -> Any:
        raise PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": "streamReader"})

    def streamWriter(self, schema: StructType, overwrite: bool) -> Any:
        raise PySparkNotImplementedError(errorClass="NOT_IMPLEMENTED", messageParameters={"feature": "streamWriter"})


class DataSourceReader(ABC):
    """Reads one source: ``partitions`` cuts it, ``read`` reads a partition."""

    def pushFilters(self, filters: list[Filter]) -> Iterable[Filter]:
        """Takes the filters it can handle and returns the ones it cannot (the default takes none)."""
        return filters

    def partitions(self) -> Sequence[InputPartition]:
        """The partitions of a read (the default is one ``InputPartition(None)``)."""
        return [InputPartition(None)]

    @abstractmethod
    def read(self, partition: InputPartition) -> Iterator[tuple[Any, ...]] | Iterator[Any]:
        """The rows of ``partition``: an iterator of tuples, ``Row`` objects or ``pyarrow.RecordBatch``."""
        ...


class DataSourceWriter(ABC):
    """Writes rows: ``write`` per task, then ``commit`` once, or ``abort`` once."""

    @abstractmethod
    def write(self, iterator: Iterator[Any]) -> WriterCommitMessage:
        """Writes the ``Row`` objects of one task and returns its commit message."""
        ...

    def commit(self, messages: list[WriterCommitMessage | None]) -> None:  # noqa: B027
        """Called once when every task succeeded."""

    def abort(self, messages: list[WriterCommitMessage | None]) -> None:  # noqa: B027
        """Called once when a task failed; a failed task's message is ``None``."""


class DataSourceArrowWriter(DataSourceWriter):
    """A writer that takes ``pyarrow.RecordBatch`` objects instead of rows."""


# ---- running them ---------------------------------------------------------------------------------


def _described(error: BaseException) -> str:
    """``error`` as the worker's ``handle_worker_exception`` writes it: the formatted traceback, its last line
    ``Type: message`` (``[CLASS] message`` for an errors-package error)."""
    import traceback

    return "".join(traceback.format_exception(type(error), error, error.__traceback__))


def _source_error(action: str, kind: str, error: BaseException | str) -> AnalysisException:
    """``PYTHON_DATA_SOURCE_ERROR`` (SQLSTATE 38000), an ``AnalysisException`` as Spark's
    ``QueryCompilationErrors`` raises it: "Failed to <action> Python data source <type>: <msg>"."""
    message = error if isinstance(error, str) else _described(error)
    return AnalysisException(
        errorClass="PYTHON_DATA_SOURCE_ERROR",
        messageParameters={"action": action, "type": kind, "msg": message},
        sqlState="38000",
    )


def _mismatch(error_class: str, **parameters: str) -> PySparkRuntimeError:
    """A PySpark-side class of the data source worker, its text from the class's template."""
    return PySparkRuntimeError(errorClass=error_class, messageParameters=parameters)


def _guard(action: str, kind: str, call: Any) -> Any:
    """``call()`` with every exception of the user's code (and the worker's own checks) raised once as
    ``PYTHON_DATA_SOURCE_ERROR`` of Spark's ``action`` and ``kind`` (``UserDefinedPythonDataSource.scala``)."""
    try:
        return call()
    except Exception as error:
        raise _source_error(action, kind, error) from error


def _instance_of(entry: _Registered, options: dict[str, str]) -> DataSource:
    """A new instance of the registered class, after the check Spark's workers make when they load it (a class
    whose ``name`` is a static method registers, and fails at its first read or write)."""
    name = entry.cls.name
    if not inspect.ismethod(name):
        raise PySparkTypeError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "'name()' method to be a classmethod",
                "actual": f"'{type(name).__name__}'",
            },
        )
    return entry.cls(options=CaseInsensitiveDict(options))


def _struct_of(schema: StructType | str) -> StructType:
    if isinstance(schema, StructType):
        return schema
    if isinstance(schema, str):
        parsed = DataType.fromDDL(schema)
        if isinstance(parsed, StructType):
            return parsed
        return StructType().add("value", parsed)
    raise PySparkTypeError(
        errorClass="NOT_EXPECTED_TYPE",
        messageParameters={
            "arg_name": "schema",
            "expected_type": "StructType or str",
            "arg_type": type(schema).__name__,
        },
    )


class _Registered:
    """A registered class and the version the registration has (a re-registration bumps it)."""

    __slots__ = ("cls", "name", "version")

    def __init__(self, cls: type[DataSource], name: str, version: int) -> None:
        self.cls = cls
        self.name = name
        self.version = version


class DataSourceRegistration:
    """``spark.dataSource``: registers Python data source classes for the session."""

    def __init__(self, session: SparkSession) -> None:
        self._session = session

    def register(self, dataSource: type[DataSource]) -> None:
        """Registers ``dataSource`` under its ``name()``; a later registration of the name replaces it. The name
        of a built-in source is refused (``DATA_SOURCE_ALREADY_EXISTS``), as in Spark."""
        if not (isinstance(dataSource, type) and issubclass(dataSource, DataSource)):
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "arg_name": "dataSource",
                    "expected_type": "a subclass of DataSource",
                    "arg_type": type(dataSource).__name__,
                },
            )
        # Runs in the caller, as in PySpark: what `name()` raises reaches the caller unchanged.
        name = dataSource.name()
        if not isinstance(name, str):
            raise _mismatch("DATA_SOURCE_TYPE_MISMATCH", expected="name() to return a string", actual=repr(name))
        if _is_builtin(name):
            raise AnalysisException(
                errorClass="DATA_SOURCE_ALREADY_EXISTS",
                messageParameters={"provider": name},
                sqlState="42710",
            )
        registry = _registry(self._session)
        old = registry.get(name.lower())
        registry[name.lower()] = _Registered(dataSource, name, (old.version + 1) if old else 1)


def _registry(session: SparkSession) -> dict[str, _Registered]:
    registry = getattr(session, "_python_sources", None)
    if registry is None:
        registry = {}
        session._python_sources = registry  # type: ignore[attr-defined]  # ty: ignore[unresolved-attribute]
    return registry


# The short names of Spark 4.3's `DataSourceRegister` services (sql/core, avro, kafka, hive, mllib) and the
# `org.apache.spark.` class names `lookupDataSource` resolves first. Checked by hand against the module list:
# re-diff the service files when the supported Spark version moves.
_BUILTIN_FORMATS = frozenset(
    {
        "parquet",
        "orc",
        "avro",
        "json",
        "csv",
        "text",
        "xml",
        "jdbc",
        "binaryfile",
        "image",
        "libsvm",
        "kafka",
        "hive",
        "noop",
        "console",
        "rate",
        "rate-micro-batch",
        "socket",
        "statestore",
        "state-metadata",
    }
)

# `DataSource.backwardCompatibilityMap` (v4.3.0): the class names Spark maps to a built-in source, lower-cased.
_BACKWARD_COMPATIBLE = frozenset(
    {
        "org.apache.spark.sql.jdbc",
        "org.apache.spark.sql.jdbc.defaultsource",
        "org.apache.spark.sql.execution.datasources.jdbc",
        "org.apache.spark.sql.execution.datasources.jdbc.defaultsource",
        "org.apache.spark.sql.execution.datasources.json",
        "org.apache.spark.sql.execution.datasources.json.defaultsource",
        "org.apache.spark.sql.execution.datasources.parquet",
        "org.apache.spark.sql.execution.datasources.parquet.defaultsource",
        "org.apache.spark.sql.parquet",
        "org.apache.spark.sql.hive.orc.defaultsource",
        "org.apache.spark.sql.hive.orc",
        "org.apache.spark.sql.execution.datasources.orc.defaultsource",
        "org.apache.spark.sql.execution.datasources.orc",
        "org.apache.spark.ml.source.libsvm.defaultsource",
        "org.apache.spark.ml.source.libsvm",
        "org.apache.spark.sql.execution.streaming.textsocketsourceprovider",
        "org.apache.spark.sql.execution.streaming.ratesourceprovider",
        "com.databricks.spark.csv",
        "com.databricks.spark.xml",
        "com.databricks.spark.avro",
    }
)


def _is_builtin(name: str) -> bool:
    """Whether ``name`` (any letter case) is one of Spark's own sources."""
    lowered = name.lower()
    return lowered in _BUILTIN_FORMATS or lowered in _BACKWARD_COMPATIBLE


def registered(session: SparkSession, name: str) -> _Registered | None:
    """The class registered under ``name`` (any letter case), if any; never a built-in name, which
    ``register`` refuses."""
    return _registry(session).get(name.lower())


def _read_partitions(reader: DataSourceReader) -> list[InputPartition]:
    """``reader.partitions()`` as Spark's planner takes it: one ``InputPartition(None)`` for a reader that
    does not implement it or returns an empty list; anything but a list of ``InputPartition`` is refused."""
    try:
        partitions = reader.partitions()
    except NotImplementedError:
        return [InputPartition(None)]
    if not isinstance(partitions, list):
        raise _mismatch(
            "DATA_SOURCE_TYPE_MISMATCH",
            expected="'partitions' to return a list",
            actual=f"'{type(partitions).__name__}'",
        )
    if not all(isinstance(p, InputPartition) for p in partitions):
        raise _mismatch(
            "DATA_SOURCE_TYPE_MISMATCH",
            expected="elements in 'partitions' to be of type 'InputPartition'",
            actual=", ".join(f"'{type(p).__name__}'" for p in partitions),
        )
    return partitions or [InputPartition(None)]


def _batches_of(pa: Any, output: Any, schema: StructType, source: DataSource) -> Iterator[Any]:
    """``reader.read``'s output as Arrow batches of the declared schema (Spark's ``records_to_arrow_batches``:
    the first element decides between the Arrow path, which only checks the schema, and the row path)."""
    from itertools import chain, islice

    from krishiv.sql import _rowconv
    from krishiv.sql.row import Row
    from krishiv.sql.session import _pa_schema

    arrow_schema = _pa_schema(schema, pa)
    names = schema.fieldNames()
    width = len(names)
    position = {name: i for i, name in enumerate(names)}

    def flush(rows: list[tuple[Any, ...]]) -> Any:
        columns = []
        for i, field in enumerate(schema.fields):
            values = [_rowconv.convert(r[i], field.dataType, None) for r in rows]
            columns.append(pa.array(values, type=_rowconv.pa_type(field.dataType, pa)))
        if not columns:
            # No array carries a length, so a batch without columns would lose its rows.
            return pa.RecordBatch.from_struct_array(pa.array([{} for _ in rows], type=pa.struct([])))
        return pa.RecordBatch.from_arrays(columns, schema=arrow_schema)

    try:
        first = next(output)
    except StopIteration:
        return
    if isinstance(first, pa.RecordBatch):
        if first.num_columns != width:
            raise _mismatch("DATA_SOURCE_RETURN_SCHEMA_MISMATCH", expected=str(width), actual=str(first.num_columns))
        for name in names:
            if name not in first.schema.names:
                raise _mismatch(
                    "DATA_SOURCE_RETURN_SCHEMA_MISMATCH", expected=str(names), actual=str(first.schema.names)
                )
        if not arrow_schema.equals(first.schema):
            raise _mismatch("DATA_SOURCE_RETURN_SCHEMA_MISMATCH", expected=str(arrow_schema), actual=str(first.schema))
        yield first
        yield from output
        return

    iterator = chain([first], output)
    while batch := list(islice(iterator, MAX_BATCH_ROWS)):
        rows: list[tuple[Any, ...]] = []
        for item in batch:
            if hasattr(item, "__len__") and len(item) != width:
                raise _mismatch("DATA_SOURCE_RETURN_SCHEMA_MISMATCH", expected=str(width), actual=str(len(item)))
            if not isinstance(item, list | tuple):
                raise _mismatch(
                    "DATA_SOURCE_INVALID_RETURN_TYPE",
                    type=type(item).__name__,
                    name=source.name(),
                    supported_types="tuple, list, `pyspark.sql.types.Row`, `pyarrow.RecordBatch`",
                )
            if isinstance(item, Row) and hasattr(item, "__fields__"):
                # A named Row is placed by field name, not by position.
                if set(item.__fields__) != set(names):
                    raise _mismatch(
                        "DATA_SOURCE_RETURN_SCHEMA_MISMATCH", expected=str(names), actual=str(item.__fields__)
                    )
                values: list[Any] = [None] * width
                for name in names:
                    values[position[name]] = item[name]
            else:
                values = list(item)
            _rowconv.verify(values, schema)
            rows.append(tuple(values))
        yield flush(rows)


class _Frozen(pickle.Pickler):
    """Pickles a value as Spark does before it ships a reader, but keeps classes, functions and modules by reference:
    the partitions are read in this process, so there is nothing to copy them to."""

    def __init__(self, file: io.BytesIO, shared: list[Any]) -> None:
        super().__init__(file, protocol=pickle.HIGHEST_PROTOCOL)
        self._shared = shared

    def persistent_id(self, obj: Any) -> int | None:
        if isinstance(obj, type | FunctionType | ModuleType):
            self._shared.append(obj)
            return len(self._shared) - 1
        return None


class _Thawed(pickle.Unpickler):
    """Reads what :class:`_Frozen` wrote."""

    def __init__(self, file: io.BytesIO, shared: list[Any]) -> None:
        super().__init__(file)
        self._shared = shared

    def persistent_load(self, pid: Any) -> Any:
        return self._shared[pid]


def _freeze(value: Any) -> tuple[bytes, list[Any]]:
    shared: list[Any] = []
    file = io.BytesIO()
    _Frozen(file, shared).dump(value)
    return file.getvalue(), shared


def _thaw(frozen: tuple[bytes, list[Any]]) -> Any:
    data, shared = frozen
    return _Thawed(io.BytesIO(data), shared).load()


class _Settings:
    """The setting a source's reads take from the session that loaded it. What the engine keeps of a source lives in
    the native catalog, which the session owns, so the session is held weakly. A global temporary view may outlive that
    session: its reads then go on with the last value seen."""

    def __init__(self, session: SparkSession) -> None:
        self._session = weakref.ref(session)
        self._pushdown = False
        self.pushdown()

    def pushdown(self) -> bool:
        """``spark.sql.python.filterPushdown.enabled``."""
        # A stopped session may refuse the question: the last value stays.
        with contextlib.suppress(Exception):
            if (session := self._session()) is not None:
                self._pushdown = str(session.conf.get(PUSHDOWN_CONF, "false")).lower() == "true"
        return self._pushdown


class _PlannedRead:
    """The partitions of one planned scan. The engine calls ``open(i)`` once for each partition it reads, several at
    the same time, and pulls the batches one by one. Every partition is read by its own copy of the reader."""

    def __init__(
        self,
        pa: Any,
        reader: tuple[bytes, list[Any]],
        partitions: list[tuple[bytes, list[Any]]],
        schema: StructType,
    ) -> None:
        self.count = len(partitions)
        self._pa = pa
        self._reader = reader
        self._partitions = partitions
        self._schema = schema

    def open(self, index: int) -> Iterator[Any]:
        """The batches of partition ``index``."""
        reader, source = _thaw(self._reader)
        output = reader.read(_thaw(self._partitions[index]))
        if not isinstance(output, Iterator):
            raise _mismatch(
                "DATA_SOURCE_INVALID_RETURN_TYPE",
                type=type(output).__name__,
                name=source.name(),
                supported_types="iterator",
            )
        return _batches_of(self._pa, output, self._schema, source)


def _plan_and_read(
    settings: _Settings,
    source: DataSource,
    schema: StructType,
    label: str,
    filters: list[Filter] | None = None,
    pushdown: bool | None = None,
) -> tuple[list[bool], Any]:
    """One scan's planning and read: ``reader()``, ``pushFilters(filters)`` when there are filters,
    ``partitions()``; returns ``(pushed, read)``: per filter whether the reader took it (so the engine does
    not apply it again) and a callable that returns the :class:`_PlannedRead`, whose partitions are opened one by one.

    Planning failures (``reader()``, its type, ``pushFilters``, its answer, ``partitions()``) are raised once as
    ``PYTHON_DATA_SOURCE_ERROR`` of Spark's pairs; what ``read`` raises is not wrapped here (the engine
    raises it as ``PYTHON_EXCEPTION``, as a failed read task)."""
    from krishiv.sql import _convert

    pa = _convert.require_pyarrow("a Python data source read")
    offered = filters or []
    pushed = [False] * len(offered)
    # One planning call uses one setting: the caller's reading when it made one.
    pushdown_on = settings.pushdown() if pushdown is None else pushdown

    def initialize() -> DataSourceReader:
        reader = source.reader(schema)
        if not isinstance(reader, DataSourceReader):
            raise PySparkAssertionError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an instance of DataSourceReader",
                    "actual": f"'{type(reader).__name__}'",
                },
            )
        if getattr(reader.pushFilters, "__func__", None) is not DataSourceReader.pushFilters:
            if not pushdown_on:
                raise PySparkAssertionError(
                    errorClass="DATA_SOURCE_PUSHDOWN_DISABLED",
                    messageParameters={"type": type(reader).__name__, "conf": PUSHDOWN_CONF},
                )
            if offered:
                rejected = reader.pushFilters(list(offered))
                kept = list(rejected) if rejected is not None else []
                offered_ids = {id(f) for f in offered}
                kept_ids = {id(r) for r in kept}
                if any(id(r) not in offered_ids for r in kept):
                    raise PySparkAssertionError(
                        errorClass="DATA_SOURCE_EXTRANEOUS_FILTERS",
                        messageParameters={"type": type(reader).__name__},
                    )
                for i, f in enumerate(offered):
                    pushed[i] = id(f) not in kept_ids
        return reader

    def initialize_and_freeze() -> tuple[DataSourceReader, tuple[bytes, list[Any]]]:
        reader = initialize()
        # Spark ships the reader as it is before `partitions()`: what that call sets on it reaches no read.
        # Spark pickles the source with the reader too (`data_source_read_func` closes over both).
        return reader, _freeze((reader, source))

    reader, frozen = _guard("initialize", "reader", initialize_and_freeze)
    partitions = _guard("generate", "read partitions", lambda: [_freeze(p) for p in _read_partitions(reader)])
    planned = _PlannedRead(pa, frozen, partitions, schema)
    return pushed, lambda: planned


_FILTERS: dict[str, type[Filter]] = {
    cls.__name__: cls
    for cls in (
        EqualTo,
        EqualNullSafe,
        GreaterThan,
        GreaterThanOrEqual,
        LessThan,
        LessThanOrEqual,
        In,
        IsNull,
        IsNotNull,
        StringStartsWith,
        StringEndsWith,
        StringContains,
    )
}


def _filter_of(spec: tuple[Any, ...]) -> Filter:
    """A filter object from the engine's ``(kind, attribute path, value)``."""
    kind, attribute, value = spec
    if kind == "Not":
        return Not(_filter_of(value))
    cls: Any = _FILTERS[kind]
    made: Filter = cls(attribute) if kind in ("IsNull", "IsNotNull") else cls(attribute, value)
    return made


def load(session: SparkSession, entry: _Registered, options: dict[str, str], user_schema: Any) -> DataFrame:
    """``spark.read.format(name).load()`` over a registered Python source."""
    from krishiv.sql import _convert
    from krishiv.sql.dataframe import DataFrame
    from krishiv.sql.session import _pa_schema

    pa = _convert.require_pyarrow("a Python data source read")
    source = _guard("create", "instance", lambda: _instance_of(entry, options))
    if user_schema is not None:
        schema = _struct_of(user_schema)
    else:
        schema = _struct_of(_guard("create", "instance", source.schema))
    empty = pa.Table.from_batches([], schema=_pa_schema(schema, pa))
    settings = _Settings(session)

    def read() -> Any:
        return _plan_and_read(settings, source, schema, entry.name)[1]()

    def plan(specs: list[tuple[Any, ...]]) -> tuple[list[bool], Any | None]:
        enabled = settings.pushdown()
        if not enabled:
            # Nothing is offered (Spark raises DATA_SOURCE_PUSHDOWN_DISABLED at the action, not at explain()).
            # None: the read without filters, whose partitions stay those of the load.
            return [False] * len(specs), None
        return _plan_and_read(settings, source, schema, entry.name, [_filter_of(spec) for spec in specs], enabled)

    native = session._native.register_python_source(entry.name, empty, read, plan)
    return DataFrame(native, session)


def save(session: SparkSession, entry: _Registered, df: DataFrame, mode: str, options: dict[str, str]) -> None:
    """``df.write.format(name).mode(mode).save()`` through a registered Python source's writer."""
    import traceback

    from krishiv.sql import _convert

    lowered = mode.lower()
    if lowered in ("error", "errorifexists", "default", "ignore"):
        # Spark's `AnalysisException`, its `createMode` the `SaveMode` name.
        raise AnalysisException(
            errorClass="UNSUPPORTED_DATA_SOURCE_SAVE_MODE",
            messageParameters={
                "source": entry.name,
                "createMode": "Ignore" if lowered == "ignore" else "ErrorIfExists",
            },
            sqlState="0A000",
        )
    if lowered not in ("append", "overwrite"):
        raise PySparkRuntimeError(
            f'[INVALID_SAVE_MODE] The specified save mode "{mode}" is invalid.',
            errorClass="INVALID_SAVE_MODE",
            messageParameters={"mode": mode},
        )
    overwrite = lowered == "overwrite"
    struct = df.schema
    # One step in Spark's worker too: a constructor that raises is a writer that could not be initialized.
    writer = _guard("initialize", "writer", lambda: _writer_of(_instance_of(entry, options), struct, overwrite))
    arrow_writer = isinstance(writer, DataSourceArrowWriter)
    message: WriterCommitMessage | None = None
    failure: BaseException | None = None
    user_failure = False
    try:
        table = df.toArrow()
        data = iter(table.to_batches()) if arrow_writer else iter(_convert.rows_of(table))
        try:
            message = writer.write(data)
            if not isinstance(message, WriterCommitMessage):
                raise _mismatch(
                    "DATA_SOURCE_TYPE_MISMATCH",
                    expected="'WriterCommitMessage' as the return type of the `write` method",
                    actual=type(message).__name__,
                )
        except Exception:
            user_failure = True
            raise
    except BaseException as error:  # the task failed: abort, then raise
        failure = error
        traced = traceback.format_exc()
    if failure is not None:
        _abort(writer, [None], failure)
        if not user_failure:
            raise failure  # an engine error or an interrupt reaches the caller unchanged
        raise PythonException(
            errorClass="PYTHON_EXCEPTION",
            messageParameters={"msg": "An exception was thrown from the Python worker", "traceback": traced},
            sqlState="38000",
        ) from failure
    try:
        _guard("commit or abort", "write", lambda: writer.commit([message]))
    except AnalysisException as error:
        _abort(writer, [message], error)  # a commit that failed is aborted, with the messages it was given
        raise


def _abort(writer: DataSourceWriter, messages: list[WriterCommitMessage | None], cause: BaseException) -> None:
    """``writer.abort(messages)`` after ``cause`` failed the write. If it raises too, Spark's "Writing job failed."
    with ``cause`` as its cause, so the first error is not lost (``V2TableWriteExec.writeWithV2``)."""
    try:
        writer.abort(messages)
    except Exception as error:
        cause.add_note(f"abort() failed as well: {_described(error)}")
        raise PySparkException("Writing job failed.", errorClass="_LEGACY_ERROR_TEMP_2070") from cause


def _writer_of(source: DataSource, schema: StructType, overwrite: bool) -> DataSourceWriter:
    writer = source.writer(schema, overwrite)
    if not isinstance(writer, DataSourceWriter):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={"expected": "an instance of DataSourceWriter", "actual": f"'{type(writer).__name__}'"},
        )
    return writer
