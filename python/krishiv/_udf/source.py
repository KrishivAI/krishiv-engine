# SPDX-License-Identifier: Apache-2.0
"""A Spark Connect client's Python data source in a pool worker (design ``P3-T040-part2-pushfilters-connect.md``
§5.3): the three steps Spark runs in workers of their own, each a pure function of bytes and a JSON request.

- :func:`create` (``pyspark/sql/worker/create_data_source.py``, v4.2.0): the class and its options to an instance
  and its schema.
- :func:`plan` (``plan_data_source_read.py`` and ``data_source_pushdown_filters.py``): the instance and the offered
  filters to the reader, its partitions and which filters it took. It reads no rows.
- :func:`read` (the read function those return): every partition, one after the other, as one Arrow stream.

Between steps everything is pickled, as in Spark, so each step may run in another worker, and a partition's read
gets a reader of its own: what ``partitions()`` or another partition's ``read`` changed on the reader is not seen.

The worker only: the user's class subclasses ``pyspark.sql.datasource.DataSource``, so the classes come from
``pyspark``, never from ``krishiv.sql.datasource`` (the embedded host's).
"""

from __future__ import annotations

import datetime
import decimal
import inspect
import json
import os
from collections.abc import Iterator
from itertools import chain, islice
from typing import Any

#: What Spark's JVM side calls a failure of each step (``UserDefinedPythonDataSource.scala``).
CREATE = ("create", "instance")
INITIALIZE = ("initialize", "reader")
PARTITIONS = ("generate", "read partitions")

PUSHDOWN_CONF = "spark.sql.python.filterPushdown.enabled"


class SourceError(Exception):
    """A failure of :func:`create` or :func:`plan`, its cause the user's exception: the server raises
    ``PYTHON_DATA_SOURCE_ERROR`` with the step's action and type and the cause's traceback."""

    def __init__(self, step: tuple[str, str]) -> None:
        super().__init__(f"{step[0]} {step[1]}")
        self.step = step


class SourceLimitError(Exception):
    """A read over the server's limit: the server raises ``KRISHIV_PYTHON_DATA_SOURCE_LIMIT``."""

    def __init__(self, held: int) -> None:
        super().__init__(f"{held} bytes")
        self.held = held


def _mismatch(error: Any, expected: str, actual: str) -> Exception:
    made: Exception = error(
        errorClass="DATA_SOURCE_TYPE_MISMATCH", messageParameters={"expected": expected, "actual": actual}
    )
    return made


def create(load: Any, request: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
    """The instance of the class ``load()`` gives, made with ``request``'s ``options`` (``[[key, value]]``) for the
    provider ``name``, and its schema: the user's (``schema``, Spark's JSON) or the instance's own, which is
    ``{"ddl": text}`` when it is a string (the server parses it, as Spark's JVM does)."""
    try:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only
        from pyspark.errors import (  # ty: ignore[unresolved-import]
            PySparkAssertionError,
            PySparkTypeError,
        )
        from pyspark.sql.datasource import (  # ty: ignore[unresolved-import]
            CaseInsensitiveDict,
            DataSource,
        )

        cls = load()
        if not (isinstance(cls, type) and issubclass(cls, DataSource)):
            raise _mismatch(PySparkAssertionError, "a subclass of DataSource", f"'{type(cls).__name__}'")
        if not inspect.ismethod(cls.name):
            raise _mismatch(PySparkTypeError, "'name()' method to be a classmethod", f"'{type(cls.name).__name__}'")
        name, provider = cls.name(), str(request["name"])
        if provider.lower() != name.lower():
            raise _mismatch(PySparkAssertionError, f"provider with name {name}", f"'{provider}'")
        options = CaseInsensitiveDict()
        for key, value in request["options"]:
            options[key] = value
        source = cls(options=options)
        if request.get("schema") is not None:
            answer = {"json": request["schema"]}
        else:
            schema = source.schema()
            assert schema is not None
            answer = {"ddl": schema} if isinstance(schema, str) else {"json": schema.json()}
        return answer, cloudpickle.dumps(source)
    except BaseException as error:  # Spark's `worker_run` reports every exception, `SystemExit` too
        raise SourceError(CREATE) from error


def _value(spec: Any) -> Any:
    """A filter's value from its ``[type, text]`` (or plain JSON) form."""
    if not isinstance(spec, list):
        return spec
    kind, text = spec
    if kind == "float":
        return float(text)
    if kind == "decimal":
        return decimal.Decimal(text)
    if kind == "binary":
        return bytes.fromhex(text)
    if kind == "date":
        return datetime.date.fromordinal(text + 719_163)
    delta = datetime.timedelta(microseconds=text)
    if kind == "timestamp_ntz":
        return datetime.datetime(1970, 1, 1) + delta
    import zoneinfo

    return datetime.datetime(1970, 1, 1, tzinfo=zoneinfo.ZoneInfo("UTC")) + delta


def _filter(module: Any, spec: list[Any]) -> Any:
    """A filter object from the server's ``[kind, attribute path, value]`` (``sources.rs``)."""
    kind, path, value = spec
    if kind == "Not":
        return module.Not(_filter(module, value))
    cls = getattr(module, kind)
    if kind in ("IsNull", "IsNotNull"):
        return cls(tuple(path))
    made = tuple(_value(v) for v in value) if kind == "In" else _value(value)
    return cls(tuple(path), made)


def _reader(module: Any, source: Any, request: dict[str, Any]) -> tuple[Any, list[int]]:
    """``source.reader()``, offered ``request``'s ``filters``, and the positions of those it took."""
    from pyspark.errors import (  # ty: ignore[unresolved-import]
        PySparkAssertionError,
        PySparkValueError,
    )

    reader = source.reader(schema=_schema(request))
    if not isinstance(reader, module.DataSourceReader):
        raise _mismatch(PySparkAssertionError, "an instance of DataSourceReader", f"'{type(reader).__name__}'")
    # PySpark before 4.1 has no `pushFilters`: nothing to offer, and nothing a disabled setting refuses.
    base = getattr(module.DataSourceReader, "pushFilters", None)
    if base is None:
        return reader, []
    if not request["pushdown"]:
        if getattr(reader.pushFilters, "__func__", None) is not base:
            raise PySparkAssertionError(
                errorClass="DATA_SOURCE_PUSHDOWN_DISABLED",
                messageParameters={"type": type(reader).__name__, "conf": PUSHDOWN_CONF},
            )
        return reader, []
    if not request["filters"]:
        return reader, []
    offered = [_filter(module, spec) for spec in request["filters"]]
    # By identity, as Spark's `FilterRef`: two equal filters are two filters.
    kept = {id(f): f for f in reader.pushFilters(list(offered))}
    pushed = [i for i, f in enumerate(offered) if kept.pop(id(f), None) is None]
    if kept:
        raise PySparkValueError(
            errorClass="DATA_SOURCE_EXTRANEOUS_FILTERS",
            messageParameters={
                "type": type(reader).__name__,
                "input": str(offered),
                "extraneous": str(list(kept.values())),
            },
        )
    return reader, pushed


def _schema(request: dict[str, Any]) -> Any:
    from pyspark.sql.types import StructType  # ty: ignore[unresolved-import]

    return StructType.fromJson(json.loads(request["schema"]))


def _partitions(module: Any, reader: Any) -> list[Any]:
    from pyspark.errors import PySparkRuntimeError  # ty: ignore[unresolved-import]

    try:
        partitions = reader.partitions()
    except NotImplementedError:
        partitions = [module.InputPartition(None)]
    if not isinstance(partitions, list):
        raise _mismatch(PySparkRuntimeError, "'partitions' to return a list", f"'{type(partitions).__name__}'")
    if not all(isinstance(p, module.InputPartition) for p in partitions):
        raise _mismatch(
            PySparkRuntimeError,
            "elements in 'partitions' to be of type 'InputPartition'",
            ", ".join(f"'{type(p).__name__}'" for p in partitions),
        )
    return partitions or [module.InputPartition(None)]


def plan(instance: bytes, request: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
    """Plans a read of the pickled ``instance``: ``{"pushed": [position]}`` and the pickled reader with its pickled
    partitions, for :func:`read`."""
    step = INITIALIZE
    try:
        import pyspark.sql.datasource as module  # ty: ignore[unresolved-import]  # pool workers only
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]

        source = cloudpickle.loads(instance)
        reader, pushed = _reader(module, source, request)
        # Before `partitions()`, as Spark writes the read function first.
        function = cloudpickle.dumps((reader, source))
        step = PARTITIONS
        partitions = [cloudpickle.dumps(p) for p in _partitions(module, reader)]
        return {"pushed": pushed}, cloudpickle.dumps((function, partitions))
    except BaseException as error:
        raise SourceError(step) from error


def _batches(output: Any, schema: Any, arrow_schema: Any, max_rows: int, source: Any) -> Iterator[Any]:
    """``records_to_arrow_batches`` (``plan_data_source_read.py``, v4.2.0): the first element decides between
    batches, each passed on once its schema is checked, and rows, converted ``max_rows`` at a time."""
    import pyarrow as pa
    from pyspark.sql.types import Row  # ty: ignore[unresolved-import]

    from krishiv._udf._host import PySparkRuntimeError
    from krishiv._udf.conversion import LocalDataToArrowConversion

    def unlike(expected: Any, actual: Any) -> Exception:
        error: Exception = PySparkRuntimeError(
            errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
            messageParameters={"expected": str(expected), "actual": str(actual)},
        )
        return error

    names = schema.fieldNames()
    try:
        first = next(output)
    except StopIteration:
        return
    if isinstance(first, pa.RecordBatch):

        def checked(batch: Any) -> Any:
            # Every batch, not only the first: the worker rebuilds each one under the declared names by position,
            # so a later batch with its columns swapped would otherwise reach the engine under the wrong names.
            if not isinstance(batch, pa.RecordBatch):
                raise PySparkRuntimeError(
                    errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
                    messageParameters={
                        "type": type(batch).__name__,
                        "name": source.name(),
                        "supported_types": "`pyarrow.RecordBatch`",
                    },
                )
            if batch.num_columns != len(names):
                raise unlike(len(names), batch.num_columns)
            for name in names:
                if name not in batch.schema.names:
                    raise unlike(names, batch.schema.names)
            if not arrow_schema.equals(batch.schema):
                raise unlike(arrow_schema, batch.schema)
            return batch

        yield checked(first)
        for batch in output:
            yield checked(batch)
        return

    converters = [LocalDataToArrowConversion._create_converter(f.dataType) for f in schema.fields]
    position = {name: i for i, name in enumerate(names)}
    rows = chain([first], output)
    while taken := list(islice(rows, max_rows)):
        columns: list[list[Any]] = [[] for _ in names]
        for row in taken:
            if hasattr(row, "__len__") and len(row) != len(names):
                raise unlike(len(names), len(row))
            if not isinstance(row, list | tuple):
                raise PySparkRuntimeError(
                    errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
                    messageParameters={
                        "type": type(row).__name__,
                        "name": source.name(),
                        "supported_types": "tuple, list, `pyspark.sql.types.Row`, `pyarrow.RecordBatch`",
                    },
                )
            if isinstance(row, Row) and hasattr(row, "__fields__"):
                # A named Row is placed by field name, not by position.
                if set(row.__fields__) != set(names):
                    raise unlike(names, row.__fields__)
                for name in names:
                    i = position[name]
                    columns[i].append(converters[i](row[name]))
            else:
                for i, convert in enumerate(converters):
                    columns[i].append(convert(row[i]))
        if names:
            yield pa.RecordBatch.from_arrays(
                [pa.array(c, type=f.type) for c, f in zip(columns, arrow_schema, strict=True)], schema=arrow_schema
            )
        else:
            # No array carries a length, so a batch without columns would lose its rows.
            yield pa.RecordBatch.from_struct_array(pa.array([{} for _ in taken], type=pa.struct([])))


def read(planned: bytes, request: dict[str, Any], fd: int) -> int:
    """Reads what :func:`plan` planned into file ``fd`` as one uncompressed Arrow stream and returns its length.
    The source is asked for no more once the stream holds over ``request``'s ``max`` bytes. The user's exceptions
    propagate: the server raises them as a failed task's (``PYTHON_EXCEPTION``)."""
    import pyarrow as pa
    from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

    from krishiv._udf._host import PySparkRuntimeError
    from krishiv._udf.pandas_types import to_arrow_schema
    from krishiv._udf.worker import _engine_arrow_type, _to_engine

    schema = _schema(request)
    arrow_schema = to_arrow_schema(schema, timezone="UTC")
    # Batches are checked in Spark's Arrow forms and sent in the engine's (strings and binaries as views).
    sent = pa.schema([f.with_type(_engine_arrow_type(f.type)) for f in arrow_schema])
    function, partitions = cloudpickle.loads(planned)
    limit = int(request["max"])
    with os.fdopen(os.dup(fd), "wb") as file, pa.PythonFile(file, "w") as sink:
        with pa.ipc.new_stream(sink, sent) as writer:
            for partition in partitions:
                reader, source = cloudpickle.loads(function)
                output = reader.read(cloudpickle.loads(partition))
                if not isinstance(output, Iterator):
                    raise PySparkRuntimeError(
                        errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
                        messageParameters={
                            "type": type(output).__name__,
                            "name": source.name(),
                            "supported_types": "iterator",
                        },
                    )
                for batch in _batches(output, schema, arrow_schema, int(request["max_rows"]), source):
                    if batch.num_columns:
                        columns = [_to_engine(c, f.type) for c, f in zip(batch.columns, sent, strict=True)]
                        batch = pa.RecordBatch.from_arrays(columns, schema=sent)
                    writer.write_batch(batch)
                    if sink.tell() > limit:
                        raise SourceLimitError(sink.tell())
        length: int = sink.tell()
    if length > limit:
        raise SourceLimitError(length)
    return length
