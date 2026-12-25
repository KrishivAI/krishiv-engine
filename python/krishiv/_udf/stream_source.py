# SPDX-License-Identifier: Apache-2.0
"""The streaming reader of a Spark Connect client's Python data source in a pool worker, after PySpark's
``pyspark/sql/streaming/python_streaming_source_runner.py`` (v4.2.0).

:class:`Planner` is the reader a query plans with: Spark keeps one object for the whole query, and sources keep
state on it, so the server keeps its worker for as long. :func:`read` reads one partition, in any worker, with a
reader of its own.

Offsets travel as the text ``json.dumps`` gives, unchanged: the server stores that text and never reads it.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterator
from typing import Any

from krishiv._udf.source import SourceError, _schema, output_batches

#: Spark's names, as its message has them: "Failed to plan Python data source initialize source".
INITIALIZE = ("plan", "initialize source")


class StreamError(Exception):
    """A failure of a :class:`Planner` call, its cause the user's exception: the server raises
    ``PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR`` with Spark's name of the call and the cause's traceback."""

    def __init__(self, action: str) -> None:
        super().__init__(action)
        self.action = action


def _limits() -> Any:
    """PySpark's read limits, which came with 4.2; ``None`` before."""
    try:
        from pyspark.sql.streaming import datasource  # ty: ignore[unresolved-import]  # pool workers only
    except ImportError:
        return None
    return datasource if hasattr(datasource, "ReadAllAvailable") else None


class Planner:
    """The planning reader of one query. After a failed call the reader is stopped, as in Spark, and the planner
    is of no more use."""

    def __init__(self, instance: bytes, request: dict[str, Any]) -> None:
        self.request = request
        #: What a simple reader read ahead for the batch planned last: its offsets, and the batches.
        self.fetched: tuple[str, str, list[Any]] | None = None
        try:
            from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only
            from pyspark.sql.datasource_internal import (  # ty: ignore[unresolved-import]
                _SimpleStreamReaderWrapper,
                _streamReader,
            )

            self.source = cloudpickle.loads(instance)
            self.schema = _schema(request)
            self.reader = _streamReader(self.source, self.schema)
            self.simple = isinstance(self.reader, _SimpleStreamReaderWrapper)
        except BaseException as error:
            raise SourceError(INITIALIZE) from error
        #: The limit each ``latestOffset`` gets; ``None`` for a reader whose ``latestOffset`` takes no arguments.
        self.limit: Any = None
        limits = _limits()
        if limits is None:
            return
        trigger = request["trigger"]
        user = self.reader.simple_reader if self.simple else self.reader
        available_now = trigger == "available_now" and isinstance(user, limits.SupportsTriggerAvailableNow)
        if available_now:
            self._guard("prepareForTriggerAvailableNow", user.prepareForTriggerAvailableNow)
        if not inspect.signature(self.reader.latestOffset).parameters:
            return
        default = self._guard("getDefaultReadLimit", self.reader.getDefaultReadLimit)
        # Trigger.Once, and AvailableNow over a reader that does not support it, take all there is in one batch.
        self.limit = default if available_now or trigger == "processing_time" else limits.ReadAllAvailable()

    def _guard(self, action: str, call: Any) -> Any:
        try:
            return call()
        except BaseException as error:
            try:
                self.reader.stop()
            except BaseException as stopping:  # Spark stops in a `finally`: this error replaces the first
                raise StreamError(action) from stopping
            raise StreamError(action) from error

    def call(self, request: dict[str, Any]) -> tuple[dict[str, Any], bytes]:
        """Runs one call of the reader: ``{"offset": text}`` for an offset, ``{"count", "fetched"}`` and the
        pickled partitions behind a table of their lengths (as ``source.plan``, the first piece empty) for
        ``partitions``, nothing for ``commit``."""
        name = request["call"]
        if name == "initialOffset":
            return self._guard(name, lambda: {"offset": json.dumps(self.reader.initialOffset())}), b""
        if name == "latestOffset":
            return self._guard(name, lambda: {"offset": json.dumps(self._latest(request["start"]))}), b""
        if name == "partitions":
            return self._guard("planPartitions", lambda: self._partitions(request["start"], request["end"]))
        if name == "commit":
            self._guard("commitSource", lambda: self.reader.commit(json.loads(request["end"])))
            return {}, b""
        raise ValueError(f"no such call of a stream reader: {name!r}")

    def _latest(self, start: str) -> Any:
        if self.limit is None:
            return self.reader.latestOffset()
        return self.reader.latestOffset(json.loads(start), self.limit)

    def _partitions(self, start: str, end: str) -> tuple[dict[str, Any], bytes]:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        self.fetched = None
        first, last = json.loads(start), json.loads(end)
        partitions = self.reader.partitions(first, last)
        count = len(partitions)
        pieces = [b"", *(cloudpickle.dumps(p) for p in partitions)]
        if self.simple:
            rows = self.reader.getCache(first, last)
            if rows is not None:
                # Converted here, as in Spark, so rows unlike the schema fail the planning call.
                self.fetched = (start, end, list(output_batches(rows, self.source, self.schema, self.request)))
        lengths = b"".join(len(p).to_bytes(8, "little") for p in pieces)
        return {"count": count, "fetched": self.fetched is not None}, b"".join([lengths, *pieces])

    def rows(self, request: dict[str, Any]) -> Iterator[Any]:
        """The batches a simple reader read ahead for the batch from ``start`` to ``end``; read again from the
        source when another batch was planned since."""
        start, end = request["start"], request["end"]
        if self.fetched is not None and self.fetched[:2] == (start, end):
            yield from self.fetched[2]
            return
        rows = self.reader.simple_reader.readBetweenOffsets(json.loads(start), json.loads(end))
        yield from output_batches(rows, self.source, self.schema, self.request)


def read(planned: bytes, request: dict[str, Any]) -> Iterator[Any]:
    """The batches of one partition: ``planned`` is the pickled instance, ``request["reader"]`` bytes long, followed
    by the partition. The user's exceptions propagate, as a failed task's (``PYTHON_EXCEPTION``)."""
    from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only
    from pyspark.sql.datasource import InputPartition  # ty: ignore[unresolved-import]
    from pyspark.sql.datasource_internal import _streamReader  # ty: ignore[unresolved-import]

    split = int(request["reader"])
    source = cloudpickle.loads(planned[:split])
    schema = _schema(request)
    reader = _streamReader(source, schema)
    partition = cloudpickle.loads(planned[split:])
    # Spark before 4.2 let None through to `read`.
    if not isinstance(partition, InputPartition) and (partition is not None or _limits() is not None):
        raise AssertionError(
            f"Expected the partition value to be of type 'InputPartition', but found '{type(partition).__name__}'."
        )
    yield from output_batches(reader.read(partition), source, schema, request)
