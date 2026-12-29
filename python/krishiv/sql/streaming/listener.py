# SPDX-License-Identifier: Apache-2.0
"""``StreamingQueryListener`` and ``StreamingQueryProgress``, as ``pyspark.sql.streaming.listener``."""

from __future__ import annotations

import json
import uuid
from abc import ABC, abstractmethod
from datetime import UTC, datetime
from typing import Any


class StreamingQueryListener(ABC):
    """The interface of a streaming query listener.

    The engine sends no listener events yet, so ``spark.streams.addListener`` refuses one instead of
    never calling it. The class is here so that a module which defines a listener can be imported.
    """

    @abstractmethod
    def onQueryStarted(self, event: Any) -> None:
        """Called when a query has started."""

    @abstractmethod
    def onQueryProgress(self, event: Any) -> None:
        """Called when a query has made progress."""

    def onQueryIdle(self, event: Any) -> None:  # noqa: B027 (optional, as in PySpark)
        """Called when a query is idle and waits for new data."""

    @abstractmethod
    def onQueryTerminated(self, event: Any) -> None:
        """Called when a query has ended, with or without an error."""


class StreamingQueryProgress(dict[str, Any]):
    """The progress of one epoch: a ``dict`` with PySpark's properties for the fields the engine reports.

    The engine reports the epoch and its duration. It does not count the rows of the sources and the
    sink yet, so those fields are absent instead of zero.
    """

    @classmethod
    def _of(cls, native: tuple[str, str, str | None, int, int, int]) -> StreamingQueryProgress:
        query_id, run_id, name, timestamp_ms, batch_id, duration_ms = native
        at = datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC)
        # Spark's `ProgressReporter` format: ISO 8601 in UTC, with milliseconds and a `Z`.
        timestamp = f"{at:%Y-%m-%dT%H:%M:%S}.{timestamp_ms % 1000:03d}Z"
        return cls(
            id=query_id,
            runId=run_id,
            name=name,
            timestamp=timestamp,
            batchId=batch_id,
            batchDuration=duration_ms,
        )

    @property
    def id(self) -> uuid.UUID:
        """The query's id, the same after a restart from its checkpoint."""
        return uuid.UUID(self["id"])

    @property
    def runId(self) -> uuid.UUID:
        """The id of this run of the query."""
        return uuid.UUID(self["runId"])

    @property
    def name(self) -> str | None:
        """The query's name, or ``None``."""
        value: str | None = self["name"]
        return value

    @property
    def timestamp(self) -> str:
        """When the epoch started, in UTC."""
        value: str = self["timestamp"]
        return value

    @property
    def batchId(self) -> int:
        """The epoch's number."""
        value: int = self["batchId"]
        return value

    @property
    def batchDuration(self) -> int:
        """How long the epoch took, in milliseconds."""
        value: int = self["batchDuration"]
        return value

    @property
    def json(self) -> str:
        """The progress as compact JSON."""
        return json.dumps(self, separators=(",", ":"))

    @property
    def prettyJson(self) -> str:
        """The progress as indented JSON."""
        return json.dumps(self, indent=4)

    def __str__(self) -> str:
        return self.prettyJson
