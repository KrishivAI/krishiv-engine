# SPDX-License-Identifier: Apache-2.0
"""Structured streaming, as ``pyspark.sql.streaming``: ``spark.readStream``, ``df.writeStream``,
:class:`StreamingQuery` and ``spark.streams``.

What the engine cannot run yet fails when the query starts, with ``KRISHIV_UNSUPPORTED_FEATURE``.
"""

from krishiv.errors import StreamingQueryException
from krishiv.sql.streaming.listener import StreamingQueryListener
from krishiv.sql.streaming.query import StreamingQuery, StreamingQueryManager
from krishiv.sql.streaming.readwriter import DataStreamReader, DataStreamWriter
from krishiv.sql.streaming.stateful_processor import StatefulProcessor, StatefulProcessorHandle

__all__ = [
    "DataStreamReader",
    "DataStreamWriter",
    "StatefulProcessor",
    "StatefulProcessorHandle",
    "StreamingQuery",
    "StreamingQueryException",
    "StreamingQueryListener",
    "StreamingQueryManager",
]
