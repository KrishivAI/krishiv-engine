# SPDX-License-Identifier: Apache-2.0
"""The streaming writer of a Spark Connect client's Python data source in a pool worker, after PySpark's
``pyspark/sql/worker/write_into_data_source.py`` and ``python_streaming_sink_runner.py`` (v4.2.0).

Three steps per batch of a query, each in any worker: :func:`make` makes the batch's writer, :func:`write` writes one
partition with a copy of it, and :func:`finish` commits or aborts the batch with a writer of its own.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

from krishiv._udf.source import SourceError, _mismatch, _schema
from krishiv._udf.stream_source import StreamError

INITIALIZE = ("initialize", "writer")


def make(instance: bytes, request: dict[str, Any]) -> bytes:
    """The pickled ``streamWriter`` of the pickled ``instance``."""
    try:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only
        from pyspark.errors import PySparkAssertionError  # ty: ignore[unresolved-import]
        from pyspark.sql import datasource  # ty: ignore[unresolved-import]

        writer = cloudpickle.loads(instance).streamWriter(_schema(request), request["overwrite"])
        # PySpark 4.2's `DataSourceStreamArrowWriter` is a `DataSourceStreamWriter`.
        if not isinstance(writer, datasource.DataSourceStreamWriter):
            arrow = " or DataSourceStreamArrowWriter" if hasattr(datasource, "DataSourceStreamArrowWriter") else ""
            raise _mismatch(
                PySparkAssertionError,
                f"an instance of DataSourceStreamWriter{arrow}",
                f"'{type(writer).__name__}'",
            )
        return cloudpickle.dumps(writer)
    except BaseException as error:
        raise SourceError(INITIALIZE) from error


def write(pickled: bytes, request: dict[str, Any], frames: Callable[[], tuple[Any, ...]]) -> bytes:
    """Writes one partition with the ``pickled`` writer and returns its pickled commit message. ``frames`` gives the
    partition's batches, asked for as the writer iterates. The user's exceptions propagate, as a failed task's."""
    from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only
    from pyspark.errors import PySparkRuntimeError  # ty: ignore[unresolved-import]
    from pyspark.sql import datasource  # ty: ignore[unresolved-import]

    writer = cloudpickle.loads(pickled)
    arrow = getattr(datasource, "DataSourceStreamArrowWriter", None)
    batches = _batches(frames)
    by_batch = arrow is not None and isinstance(writer, arrow)
    message = writer.write(batches if by_batch else _rows(batches, _schema(request)))
    if not isinstance(message, datasource.WriterCommitMessage):
        raise _mismatch(
            PySparkRuntimeError,
            "'WriterCommitMessage' as the return type of the `write` method",
            type(message).__name__,
        )
    return cloudpickle.dumps(message)


def _batches(frames: Callable[[], tuple[Any, ...]]) -> Iterator[Any]:
    """The partition's batches in Spark's Arrow forms, zoned timestamps in the session's time zone."""
    import pyarrow as pa

    from krishiv._udf.worker import _runner_conf, _to_spark

    timezone = _runner_conf().timezone
    while (frame := frames())[0] == "batch":
        batch = frame[2]
        if batch.num_columns:
            columns = [_to_spark(c, timezone) for c in batch.columns]
            batch = pa.RecordBatch.from_arrays(columns, names=batch.schema.names)
        yield batch


def _rows(batches: Iterator[Any], schema: Any) -> Iterator[Any]:
    from pyspark.sql.types import _create_row  # ty: ignore[unresolved-import]  # pool workers only

    from krishiv._udf.conversion import ArrowTableToRowsConversion
    from krishiv._udf.worker import _runner_conf

    binary_as_bytes = _runner_conf().binary_as_bytes
    converters = [
        ArrowTableToRowsConversion._create_converter(f.dataType, binary_as_bytes=binary_as_bytes) for f in schema.fields
    ]
    names = schema.fieldNames()
    for batch in batches:
        columns = [ArrowTableToRowsConversion._to_pylist(c) for c in batch.columns]
        for i in range(batch.num_rows):
            yield _create_row(names, [convert(c[i]) for convert, c in zip(converters, columns, strict=True)])


def finish(planned: bytes, request: dict[str, Any]) -> None:
    """Commits the batch ``request["batch"]``, or aborts it when ``request["abort"]``. ``planned`` is the pickled
    instance, ``request["instance"]`` bytes long, followed by the commit messages, whose lengths are
    ``request["messages"]``; ``None`` stands for a partition that has none."""
    action = "abort" if request["abort"] else "commit"
    try:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        at = int(request["instance"])
        writer = cloudpickle.loads(planned[:at]).streamWriter(schema=_schema(request), overwrite=request["overwrite"])
        messages: list[Any] = []
        for length in request["messages"]:
            if length is None:
                messages.append(None)
                continue
            messages.append(cloudpickle.loads(planned[at : at + length]))
            at += length
        (writer.abort if request["abort"] else writer.commit)(messages, request["batch"])
    except BaseException as error:
        raise StreamError(action) from error
