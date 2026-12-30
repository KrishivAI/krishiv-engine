# SPDX-License-Identifier: Apache-2.0
"""``DataStreamReader`` (``spark.readStream``) and ``DataStreamWriter`` (``df.writeStream``).

As in PySpark, a builder method changes its builder and returns it. The arguments are checked here with
PySpark's errors; formats, options, output modes and what the engine can run are checked by the engine.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from krishiv import _native
from krishiv.errors import (
    IllegalArgumentException,
    PySparkAttributeError,
    PySparkValueError,
    not_expected_type,
    not_implemented,
)
from krishiv.sql import _convert
from krishiv.sql.dataframe import _STREAMS_READ, DataFrame
from krishiv.sql.readwriter import _option_text, _refuse_jdbc, _schema_type_error
from krishiv.sql.row import Row
from krishiv.sql.streaming.query import StreamingQuery, _stop_at_exit
from krishiv.sql.types import StructType

if TYPE_CHECKING:
    from krishiv.sql.session import SparkSession

_SOURCE_NAME = re.compile(r"^[a-zA-Z0-9_]+$")


def _non_empty(name: str, value: object) -> str:
    """``value``, or PySpark's ``VALUE_NOT_NON_EMPTY_STR``."""
    if not isinstance(value, str) or not value.strip():
        raise PySparkValueError(
            errorClass="VALUE_NOT_NON_EMPTY_STR",
            messageParameters={"arg_name": name, "arg_value": str(value)},
        )
    return value


class DataStreamReader:
    """Reads a stream into a DataFrame: ``spark.readStream.format(...).option(...).load()``."""

    def __init__(self, session: SparkSession) -> None:
        self._session = session
        self._format: str | None = None
        self._options: list[tuple[str, str]] = []
        # The user's schema as (JSON of a StructType, DDL string): one of them, or neither.
        self._schema: tuple[str | None, str | None] = (None, None)

    def format(self, source: str) -> DataStreamReader:
        """Sets the source's format (``rate-micro-batch``, ``parquet``, ``json`` ...)."""
        _refuse_jdbc(source)
        self._format = source
        return self

    def schema(self, schema: StructType | str) -> DataStreamReader:
        """The input schema: a :class:`StructType` or a DDL string. File sources need one."""
        if isinstance(schema, StructType):
            self._schema = (schema.json(), None)
        elif isinstance(schema, str):
            self._schema = (None, schema)
        else:
            raise _schema_type_error(schema)
        return self

    def option(self, key: str, value: object) -> DataStreamReader:
        """Adds one source option; ``None`` leaves the option out."""
        if value is not None:
            self._options.append((key, _option_text(value)))
        return self

    def options(self, **options: object) -> DataStreamReader:
        """Adds several source options."""
        for key, value in options.items():
            self.option(key, value)
        return self

    def name(self, source_name: str) -> DataStreamReader:
        """Not available: the engine does not name streaming sources yet (``NOT_IMPLEMENTED``)."""
        if not isinstance(source_name, str):
            raise not_expected_type("source_name", "str", source_name)
        if not _SOURCE_NAME.match(source_name):
            raise PySparkValueError(
                errorClass="INVALID_STREAMING_SOURCE_NAME",
                messageParameters={"source_name": source_name},
            )
        raise not_implemented("DataStreamReader.name")

    def load(
        self,
        path: str | None = None,
        format: str | None = None,
        schema: StructType | str | None = None,
        **options: object,
    ) -> DataFrame:
        """The stream as a DataFrame; ``path`` is for sources that read files."""
        if format is not None:
            self.format(format)
        if schema is not None:
            self.schema(schema)
        self.options(**options)
        if path is not None:
            _non_empty("path", path)
        _STREAMS_READ.set()
        native = _native._stream_read(self._session._native, self._format, path, self._options, *self._schema)
        return DataFrame(native, self._session)

    def table(self, tableName: str) -> DataFrame:
        """The stream of a table's new rows."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        _STREAMS_READ.set()
        native = _native._stream_read_table(self._session._native, tableName, self._options, *self._schema)
        return DataFrame(native, self._session)

    def changes(self, tableName: str) -> DataFrame:
        """Not available: the engine does not stream a table's changes yet (``NOT_IMPLEMENTED``)."""
        raise not_implemented("DataStreamReader.changes")

    def _files(self, format: str, path: str, schema: StructType | str | None, **options: object) -> DataFrame:
        if not isinstance(path, str):
            raise not_expected_type("path", "str", path)
        return self.load(path, format=format, schema=schema, **options)

    def json(
        self,
        path: str,
        schema: StructType | str | None = None,
        primitivesAsString: bool | str | None = None,
        prefersDecimal: bool | str | None = None,
        allowComments: bool | str | None = None,
        allowUnquotedFieldNames: bool | str | None = None,
        allowSingleQuotes: bool | str | None = None,
        allowNumericLeadingZero: bool | str | None = None,
        allowBackslashEscapingAnyCharacter: bool | str | None = None,
        mode: str | None = None,
        columnNameOfCorruptRecord: str | None = None,
        dateFormat: str | None = None,
        timestampFormat: str | None = None,
        multiLine: bool | str | None = None,
        allowUnquotedControlChars: bool | str | None = None,
        lineSep: str | None = None,
        locale: str | None = None,
        dropFieldIfAllNull: bool | str | None = None,
        encoding: str | None = None,
        pathGlobFilter: bool | str | None = None,
        recursiveFileLookup: bool | str | None = None,
        allowNonNumericNumbers: bool | str | None = None,
        useUnsafeRow: bool | str | None = None,
    ) -> DataFrame:
        """Streams the JSON files that appear under ``path``. Options as in ``spark.read.json``."""
        return self._files(
            "json",
            path,
            schema,
            primitivesAsString=primitivesAsString,
            prefersDecimal=prefersDecimal,
            allowComments=allowComments,
            allowUnquotedFieldNames=allowUnquotedFieldNames,
            allowSingleQuotes=allowSingleQuotes,
            allowNumericLeadingZero=allowNumericLeadingZero,
            allowBackslashEscapingAnyCharacter=allowBackslashEscapingAnyCharacter,
            mode=mode,
            columnNameOfCorruptRecord=columnNameOfCorruptRecord,
            dateFormat=dateFormat,
            timestampFormat=timestampFormat,
            multiLine=multiLine,
            allowUnquotedControlChars=allowUnquotedControlChars,
            lineSep=lineSep,
            locale=locale,
            dropFieldIfAllNull=dropFieldIfAllNull,
            encoding=encoding,
            pathGlobFilter=pathGlobFilter,
            recursiveFileLookup=recursiveFileLookup,
            allowNonNumericNumbers=allowNonNumericNumbers,
            useUnsafeRow=useUnsafeRow,
        )

    def orc(
        self,
        path: str,
        mergeSchema: bool | None = None,
        pathGlobFilter: bool | str | None = None,
        recursiveFileLookup: bool | str | None = None,
    ) -> DataFrame:
        """Streams the ORC files that appear under ``path``."""
        return self._files(
            "orc",
            path,
            None,
            mergeSchema=mergeSchema,
            pathGlobFilter=pathGlobFilter,
            recursiveFileLookup=recursiveFileLookup,
        )

    def parquet(
        self,
        path: str,
        mergeSchema: bool | None = None,
        pathGlobFilter: bool | str | None = None,
        recursiveFileLookup: bool | str | None = None,
        datetimeRebaseMode: bool | str | None = None,
        int96RebaseMode: bool | str | None = None,
    ) -> DataFrame:
        """Streams the Parquet files that appear under ``path``."""
        return self._files(
            "parquet",
            path,
            None,
            mergeSchema=mergeSchema,
            pathGlobFilter=pathGlobFilter,
            recursiveFileLookup=recursiveFileLookup,
            datetimeRebaseMode=datetimeRebaseMode,
            int96RebaseMode=int96RebaseMode,
        )

    def text(
        self,
        path: str,
        wholetext: bool = False,
        lineSep: str | None = None,
        pathGlobFilter: bool | str | None = None,
        recursiveFileLookup: bool | str | None = None,
    ) -> DataFrame:
        """Streams the lines of the text files that appear under ``path``."""
        return self._files(
            "text",
            path,
            None,
            wholetext=wholetext,
            lineSep=lineSep,
            pathGlobFilter=pathGlobFilter,
            recursiveFileLookup=recursiveFileLookup,
        )

    def csv(
        self,
        path: str,
        schema: StructType | str | None = None,
        sep: str | None = None,
        encoding: str | None = None,
        quote: str | None = None,
        escape: str | None = None,
        comment: str | None = None,
        header: bool | str | None = None,
        inferSchema: bool | str | None = None,
        ignoreLeadingWhiteSpace: bool | str | None = None,
        ignoreTrailingWhiteSpace: bool | str | None = None,
        nullValue: str | None = None,
        nanValue: str | None = None,
        positiveInf: str | None = None,
        negativeInf: str | None = None,
        dateFormat: str | None = None,
        timestampFormat: str | None = None,
        maxColumns: int | str | None = None,
        maxCharsPerColumn: int | str | None = None,
        maxMalformedLogPerPartition: int | str | None = None,
        mode: str | None = None,
        columnNameOfCorruptRecord: str | None = None,
        multiLine: bool | str | None = None,
        charToEscapeQuoteEscaping: bool | str | None = None,
        enforceSchema: bool | str | None = None,
        emptyValue: str | None = None,
        locale: str | None = None,
        lineSep: str | None = None,
        pathGlobFilter: bool | str | None = None,
        recursiveFileLookup: bool | str | None = None,
        unescapedQuoteHandling: str | None = None,
    ) -> DataFrame:
        """Streams the CSV files that appear under ``path``. Options as in ``spark.read.csv``."""
        return self._files(
            "csv",
            path,
            schema,
            sep=sep,
            encoding=encoding,
            quote=quote,
            escape=escape,
            comment=comment,
            header=header,
            inferSchema=inferSchema,
            ignoreLeadingWhiteSpace=ignoreLeadingWhiteSpace,
            ignoreTrailingWhiteSpace=ignoreTrailingWhiteSpace,
            nullValue=nullValue,
            nanValue=nanValue,
            positiveInf=positiveInf,
            negativeInf=negativeInf,
            dateFormat=dateFormat,
            timestampFormat=timestampFormat,
            maxColumns=maxColumns,
            maxCharsPerColumn=maxCharsPerColumn,
            maxMalformedLogPerPartition=maxMalformedLogPerPartition,
            mode=mode,
            columnNameOfCorruptRecord=columnNameOfCorruptRecord,
            multiLine=multiLine,
            charToEscapeQuoteEscaping=charToEscapeQuoteEscaping,
            enforceSchema=enforceSchema,
            emptyValue=emptyValue,
            locale=locale,
            lineSep=lineSep,
            pathGlobFilter=pathGlobFilter,
            recursiveFileLookup=recursiveFileLookup,
            unescapedQuoteHandling=unescapedQuoteHandling,
        )

    def xml(
        self,
        path: str,
        rowTag: str | None = None,
        schema: StructType | str | None = None,
        excludeAttribute: bool | str | None = None,
        attributePrefix: str | None = None,
        valueTag: str | None = None,
        ignoreSurroundingSpaces: bool | str | None = None,
        rowValidationXSDPath: str | None = None,
        ignoreNamespace: bool | str | None = None,
        wildcardColName: str | None = None,
        encoding: str | None = None,
        inferSchema: bool | str | None = None,
        nullValue: str | None = None,
        dateFormat: str | None = None,
        timestampFormat: str | None = None,
        mode: str | None = None,
        columnNameOfCorruptRecord: str | None = None,
        multiLine: bool | str | None = None,
        samplingRatio: float | str | None = None,
        locale: str | None = None,
    ) -> DataFrame:
        """Streams the XML files that appear under ``path``. Options as in ``spark.read.xml``."""
        return self._files(
            "xml",
            path,
            schema,
            rowTag=rowTag,
            excludeAttribute=excludeAttribute,
            attributePrefix=attributePrefix,
            valueTag=valueTag,
            ignoreSurroundingSpaces=ignoreSurroundingSpaces,
            rowValidationXSDPath=rowValidationXSDPath,
            ignoreNamespace=ignoreNamespace,
            wildcardColName=wildcardColName,
            encoding=encoding,
            inferSchema=inferSchema,
            nullValue=nullValue,
            dateFormat=dateFormat,
            timestampFormat=timestampFormat,
            mode=mode,
            columnNameOfCorruptRecord=columnNameOfCorruptRecord,
            multiLine=multiLine,
            samplingRatio=samplingRatio,
            locale=locale,
        )


class _RowWriter:
    """One task's writer of ``foreach``, driven by the engine: ``open``, then ``rows`` for each batch and
    ``process`` for each of its rows, then ``close``."""

    def __init__(self, f: Any, spatial_schema: Callable[[], StructType] | None) -> None:
        self._spatial_schema = spatial_schema
        self._rows: list[Row] = []
        self._error: BaseException | None = None
        self._opened = False
        self._process: Callable[[Row], Any]
        self._open: Callable[[int, int], Any] | None = None
        self._close: Callable[[BaseException | None], Any] | None = None
        if callable(f):
            self._process = f
        else:
            self._process = f.process
            self._open = getattr(f, "open", None)
            self._close = getattr(f, "close", None)

    def open(self, partition_id: int, epoch_id: int) -> bool:
        accepts = self._open is None or bool(self._open(partition_id, epoch_id))
        # As in PySpark, a writer whose `open` raised is not closed.
        self._opened = True
        return accepts

    def rows(self, stream: _native.ArrowStream) -> None:
        try:
            pa = _convert.require_pyarrow("foreach")
            self._rows = _convert.rows_of(pa.table(stream), self._spatial_schema)
        except BaseException as e:
            self._error = e
            raise

    def process(self, index: int) -> None:
        try:
            self._process(self._rows[index])
        except BaseException as e:
            self._error = e
            raise

    def close(self, error: str | None) -> None:
        # `error` is the engine's text; the user's `close` gets the exception itself.
        if self._close is not None and self._opened:
            self._close(self._error)


def _check_foreach(f: Any) -> None:
    """PySpark's checks of a ``foreach`` object that is not itself a function."""
    if callable(f):
        return
    for name, required in (("process", True), ("open", False), ("close", False)):
        if not required and not hasattr(f, name):
            continue
        if not callable(getattr(f, name, None)):
            raise PySparkAttributeError(
                errorClass="ATTRIBUTE_NOT_CALLABLE",
                messageParameters={"attr_name": name, "obj_name": "f"},
            )


class DataStreamWriter:
    """Writes a streaming DataFrame: ``df.writeStream.format(...).trigger(...).start()``."""

    def __init__(self, df: DataFrame) -> None:
        self._df = df
        self._format: str | None = None
        self._options: list[tuple[str, str]] = []
        self._output_mode: str | None = None
        self._query_name: str | None = None
        self._partition_by: list[str] | None = None
        self._trigger: tuple[str, int] | None = None
        self._foreach: Callable[[], _RowWriter] | None = None
        self._foreach_batch: Callable[[_native.DataFrame, int], None] | None = None

    def outputMode(self, outputMode: str) -> DataStreamWriter:
        """How rows reach the sink: ``append``, ``complete`` or ``update``."""
        self._output_mode = _non_empty("outputMode", outputMode)
        return self

    def format(self, source: str) -> DataStreamWriter:
        """Sets the sink's format (``memory``, ``console``, ``noop``, ``parquet`` ...)."""
        _refuse_jdbc(source)
        self._format = source
        # As in Spark, the last of `format`, `foreach` and `foreachBatch` names the sink.
        self._foreach = None
        self._foreach_batch = None
        return self

    def option(self, key: str, value: object) -> DataStreamWriter:
        """Adds one sink option; ``None`` leaves the option out."""
        if value is not None:
            self._options.append((key, _option_text(value)))
        return self

    def options(self, **options: object) -> DataStreamWriter:
        """Adds several sink options."""
        for key, value in options.items():
            self.option(key, value)
        return self

    def partitionBy(self, *cols: str | list[str] | tuple[str, ...]) -> DataStreamWriter:
        """The columns a file sink partitions its directories by."""
        names = cols[0] if len(cols) == 1 and isinstance(cols[0], list | tuple) else cols
        for name in names:
            if not isinstance(name, str):
                raise not_expected_type("cols", "str", name)
        self._partition_by = [str(name) for name in names]
        return self

    def clusterBy(self, *cols: str | list[str] | tuple[str, ...]) -> DataStreamWriter:
        """Not available: the engine writes no clustered streaming tables yet (``NOT_IMPLEMENTED``)."""
        raise not_implemented("DataStreamWriter.clusterBy")

    def queryName(self, queryName: str) -> DataStreamWriter:
        """Names the query; no two active queries of a session have the same name."""
        self._query_name = _non_empty("queryName", queryName)
        return self

    def trigger(
        self,
        *,
        processingTime: str | None = None,
        once: bool | None = None,
        continuous: str | None = None,
        availableNow: bool | None = None,
        realTime: str | None = None,
    ) -> DataStreamWriter:
        """When the query runs an epoch: exactly one of the arguments.

        ``processingTime``, ``continuous`` and ``realTime`` take interval text such as ``"10 seconds"``,
        ``once`` and ``availableNow`` take ``True``. Without a trigger, epochs run one after another.
        """
        given = {
            "processingTime": processingTime,
            "once": once,
            "continuous": continuous,
            "availableNow": availableNow,
            "realTime": realTime,
        }
        given = {name: value for name, value in given.items() if value is not None}
        if len(given) != 1:
            raise PySparkValueError(errorClass="ONLY_ALLOW_SINGLE_TRIGGER", messageParameters={})
        [(kind, value)] = given.items()
        if kind in ("once", "availableNow"):
            if value is not True:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_ALLOWED",
                    messageParameters={"arg_name": kind, "allowed_values": "[True]"},
                )
            self._trigger = (kind, 0)
            return self
        ms = _native._stream_interval_ms(_non_empty(kind, value).strip())
        # Spark's `Trigger` constructors check the milliseconds with Scala's `require`.
        if kind == "realTime" and ms <= 0:
            raise IllegalArgumentException("requirement failed: the batch duration should not be negative")
        if ms < 0:
            raise IllegalArgumentException("requirement failed: the interval of trigger should not be negative")
        self._trigger = (kind, ms)
        return self

    def foreach(self, f: Callable[[Row], None] | Any) -> DataStreamWriter:
        """Hands every row to ``f``: a function, or an object with ``process(row)`` and, if it needs them,
        ``open(partition_id, epoch_id)`` and ``close(error)``.

        ``f`` runs in this process, on the query's thread, so it is not pickled as in PySpark.
        """
        _check_foreach(f)
        _convert.require_pyarrow("foreach")
        # The schema, not the bound method: the running query holds this callback, and a reference to the
        # DataFrame would keep an abandoned session alive (as in `foreachBatch`).
        schema = self._df._spatial_schema()
        self._foreach = lambda: _RowWriter(f, lambda: schema)
        self._foreach_batch = None
        return self

    def foreachBatch(self, func: Callable[[DataFrame, int], None]) -> DataStreamWriter:
        """Calls ``func(batch_df, epoch_id)`` with each epoch's rows as a batch DataFrame.

        An epoch can run again after a failure, with the same id: use it to write each epoch once.
        """
        # The running query holds this callback, and the session stops its queries when it goes away: a strong
        # reference here would keep an abandoned session, and so its query, alive until the process ends.
        session = weakref.ref(self._df._session)

        def call(native: Any, epoch_id: int) -> None:
            alive = session()
            if alive is None:
                raise RuntimeError("the session of this streaming query is gone")
            func(DataFrame(native, alive), epoch_id)

        self._foreach_batch = call
        self._foreach = None
        return self

    def _start(
        self,
        path: str | None,
        table: str | None,
        format: str | None,
        outputMode: str | None,
        partitionBy: str | list[str] | None,
        queryName: str | None,
        options: dict[str, Any],
    ) -> StreamingQuery:
        self.options(**options)
        if outputMode is not None:
            self.outputMode(outputMode)
        if partitionBy is not None:
            self.partitionBy(partitionBy)
        if format is not None:
            self.format(format)
        if queryName is not None:
            self.queryName(queryName)
        native = _native._stream_start(
            self._df._df,
            self._options,
            format=self._format,
            output_mode=self._output_mode,
            query_name=self._query_name,
            partition_by=self._partition_by,
            trigger=self._trigger,
            foreach=self._foreach,
            foreach_batch=self._foreach_batch,
            path=path,
            table=table,
        )
        _stop_at_exit(native)
        return StreamingQuery(native)

    def start(
        self,
        path: str | None = None,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | list[str] | None = None,
        queryName: str | None = None,
        **options: Any,
    ) -> StreamingQuery:
        """Starts the query and returns its handle; ``path`` is for sinks that write files."""
        return self._start(path, None, format, outputMode, partitionBy, queryName, options)

    def toTable(
        self,
        tableName: str,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | list[str] | None = None,
        queryName: str | None = None,
        **options: Any,
    ) -> StreamingQuery:
        """Starts the query with a table as its sink and returns its handle."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        return self._start(None, tableName, format, outputMode, partitionBy, queryName, options)
