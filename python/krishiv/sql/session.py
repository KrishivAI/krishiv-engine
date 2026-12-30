# SPDX-License-Identifier: Apache-2.0
"""``SparkSession``: the entry point, as ``pyspark.sql.SparkSession`` (embedded: no server)."""

from __future__ import annotations

import sys
import threading
import warnings
from typing import TYPE_CHECKING, Any

from krishiv import _native
from krishiv._context import SparkConf, SparkContext
from krishiv._context import _lock as _context_lock
from krishiv.errors import (
    AnalysisException,
    PySparkRuntimeError,
    PySparkTypeError,
    PySparkValueError,
    connect_only_attribute,
    not_expected_type,
    not_implemented,
    not_implemented_attribute,
    only_with_connect,
    unsupported_attribute,
    unsupported_feature,
)
from krishiv.sql import _rowconv
from krishiv.sql.catalog import CatalogMetadata, Column, Database, Function, Table, TablePartition
from krishiv.sql.column import _operand
from krishiv.sql.conf import RuntimeConfig, _warn_if_cluster_setting
from krishiv.sql.dataframe import DataFrame
from krishiv.sql.readwriter import DataFrameReader
from krishiv.sql.tvf import TableValuedFunction
from krishiv.sql.types import DataType, StructField, StructType, TimestampNTZType, TimestampType, _parse_datatype_string
from krishiv.storagelevel import StorageLevel

# The class's `_native` property hides the module in annotations written inside it.
_NativeSession = _native.Session

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import tzinfo

    from krishiv._console import Console
    from krishiv._udf.profiler import Profile
    from krishiv.pipelines import Pipelines
    from krishiv.sql.datasource import DataSourceRegistration
    from krishiv.sql.streaming import DataStreamReader, StreamingQueryManager
    from krishiv.sql.udf import UDFRegistration

#: The Spark version this engine is compatible with.
SPARK_VERSION = "4.3.0"


_lock = threading.Lock()
_active: SparkSession | None = None


class SparkSession:
    """An embedded session. Create one with ``SparkSession.builder.getOrCreate()``."""

    class Builder:
        def __init__(self) -> None:
            self._config: dict[str, str] = {}

        def config(
            self,
            key: str | None = None,
            value: Any = None,
            *,
            conf: SparkConf | None = None,
            map: dict[str, Any] | None = None,
        ) -> SparkSession.Builder:
            if conf is not None:
                # As PySpark: with ``conf`` the other arguments are not read.
                for k, v in conf.getAll():
                    self._put(k, v)
                return self
            if map is not None:
                for k, v in map.items():
                    self._put(k, v)
            if key is not None:
                self._put(key, value)
            return self

        def _put(self, key: str, value: Any) -> None:
            """Stores one option. Every public setter calls this directly, so the cluster-setting
            warning is raised at the same depth (the user's line) for each of them."""
            self._config[key] = ("true" if value else "false") if isinstance(value, bool) else str(value)
            _warn_if_cluster_setting(key, self._config[key], stacklevel=3)

        def appName(self, name: str) -> SparkSession.Builder:
            self._put("spark.app.name", name)
            return self

        def master(self, master: str) -> SparkSession.Builder:
            self._put("spark.master", master)
            return self

        def enableHiveSupport(self) -> SparkSession.Builder:
            """Not supported: there is no Hive metastore in Krishiv (``KRISHIV_UNSUPPORTED_FEATURE``)."""
            raise unsupported_feature("SparkSession.Builder.enableHiveSupport (there is no Hive metastore)")

        def remote(self, url: str) -> SparkSession.Builder:
            raise not_implemented("remote sessions")

        def getOrCreate(self) -> SparkSession:
            """The active session (with this builder's options applied to it), or a new one."""
            # Bound to its context before the caller has it: a session bound at its first use could
            # take the context of a session made later, and stop that one. The context lock is taken
            # before the session lock, as when a context stops.
            with _context_lock:
                session = self._get_or_create()
                SparkContext._of(session)
                return session

        def _get_or_create(self) -> SparkSession:
            """``getOrCreate`` without the context, which ``SparkContext()`` sets itself."""
            global _active
            with _lock:
                if _active is None:
                    _active = SparkSession(_native.Session(list(self._config.items())), list(self._config.items()))
                else:
                    skipped = [k for k in self._config if not _active._native.conf_is_modifiable(k)]
                    if skipped:
                        warnings.warn(
                            "Using an existing Spark session; only runtime SQL configurations will take effect "
                            f"(ignored: {', '.join(skipped)}).",
                            UserWarning,
                            stacklevel=3,
                        )
                    for k, v in self._config.items():
                        if k not in skipped:
                            _active.conf._set(k, v)  # the builder warned when the option was given
                return _active

        def create(self) -> SparkSession:
            """A new session, which does not become the active one."""
            session = SparkSession(_native.Session(list(self._config.items())), list(self._config.items()))
            SparkContext._of(session)  # as in getOrCreate
            return session

    class _BuilderProperty:
        """``SparkSession.builder``: a fresh Builder per access, so options do not leak between callers."""

        def __get__(self, instance: object, owner: type | None = None) -> SparkSession.Builder:
            return SparkSession.Builder()

    # Typed as Builder (what attribute access gives); the descriptor below provides it.
    builder: Builder = _BuilderProperty()  # type: ignore[assignment]  # ty: ignore[invalid-assignment]

    def __init__(self, native: _NativeSession, config: list[tuple[str, str]] | None = None) -> None:
        self._base_native = native
        # `addTag`'s tags are per thread, as in Spark: each thread's frames carry its own.
        self._tag_state = threading.local()
        from krishiv._udf.profiler import Registry

        self._profile_registry = Registry()
        # The options the session was built with: `newSession` starts from them.
        self._config = list(config or [])
        # The `SparkContext` this session showed, kept so that it shows the same one after `stop`.
        self._context: SparkContext | None = None
        # The session's web console once `krishiv.ui()` has started one; `stop` stops it.
        self._console: Console | None = None
        # Held to read and to change `_console`, here and by `krishiv.ui()`.
        self._console_lock = threading.Lock()

    @property
    def _native(self) -> _NativeSession:
        """The engine session: a handle carrying this thread's tags (``addTag``) when it has any."""
        tags = self.getTags()
        if not tags:
            return self._base_native
        key = tuple(sorted(tags))
        cached = getattr(self._tag_state, "handle", None)
        if cached is None or cached[0] != key:
            cached = (key, self._base_native.tagged(list(key)))
            self._tag_state.handle = cached
        return cached[1]

    @property
    def version(self) -> str:
        return SPARK_VERSION

    def interruptAll(self) -> list[str]:
        """Cancels every running query of this session; the operation ids it cancelled."""
        return self._base_native.interrupt_all()

    def interruptTag(self, tag: str) -> list[str]:
        """Cancels the running queries that carry ``tag`` (see :meth:`addTag`); their operation ids."""
        # As Spark Connect: a tag no query carries (an invalid one included) cancels nothing.
        return self._base_native.interrupt_tag(tag) if isinstance(tag, str) else []

    def interruptOperation(self, op_id: str) -> list[str]:
        """Cancels the running query with operation id ``op_id``; its id in a list, or an empty list."""
        if not isinstance(op_id, str):
            raise not_expected_type("op_id", "str", op_id)
        return self._base_native.interrupt_operation(op_id)

    def addTag(self, tag: str) -> None:
        """Tags the queries this thread starts from now on, until :meth:`removeTag`; :meth:`interruptTag` cancels them.

        A frame keeps the tags it was made with: tag before the ``spark.sql``, ``spark.table``, ``spark.read``
        or ``spark.range`` call, not before the action.
        """
        self._check_tag(tag)
        self._tags().add(tag)

    def removeTag(self, tag: str) -> None:
        """Stops tagging with ``tag`` (no error when this thread has not added it)."""
        self._check_tag(tag)
        self._tags().discard(tag)

    def getTags(self) -> set[str]:
        """This thread's tags."""
        return self._tags()

    def clearTags(self) -> None:
        """Removes every tag of this thread."""
        self._tags().clear()

    def _tags(self) -> set[str]:
        tags = getattr(self._tag_state, "tags", None)
        if tags is None:
            tags = self._tag_state.tags = set()
        return tags

    @staticmethod
    def _check_tag(tag: str) -> None:
        if tag is None:
            raise PySparkValueError(errorClass="CANNOT_BE_NONE", messageParameters={"arg_name": "Spark Connect tag"})
        if not isinstance(tag, str):
            raise not_expected_type("tag", "str", tag)
        if "," in tag:
            raise PySparkValueError(
                errorClass="VALUE_ALLOWED",
                messageParameters={"arg_name": "Spark Connect tag", "disallowed_value": ","},
            )
        if not tag:
            raise PySparkValueError(
                errorClass="VALUE_NOT_NON_EMPTY_STR",
                messageParameters={"arg_name": "Spark Connect tag", "arg_value": tag},
            )

    @property
    def sparkContext(self) -> SparkContext:
        """A view of the session for setup code (``appName``, ``getConf``, ``setLogLevel``, ...); no RDDs."""
        return SparkContext._of(self)

    @property
    def conf(self) -> RuntimeConfig:
        # Made on each access: a configuration the session kept would close a reference cycle, and a
        # stopped session (its threads and memory) would live until the cycle collector ran.
        return RuntimeConfig(self._base_native, self)

    @property
    def profile(self) -> Profile:
        """The UDF profiles of this session (``spark.sql.pyspark.udf.profiler`` = ``perf`` or ``memory``):
        ``show``, ``dump`` and ``clear``, as ``pyspark.sql.profiler.Profile``."""
        from krishiv._udf.profiler import Profile

        return Profile(self._profile_registry)

    @property
    def read(self) -> DataFrameReader:
        return DataFrameReader(self)

    @property
    def dataSource(self) -> DataSourceRegistration:
        """``spark.dataSource.register(cls)``: registers a Python data source class (see
        :mod:`krishiv.sql.datasource`)."""
        from krishiv.sql.datasource import DataSourceRegistration

        return DataSourceRegistration(self)

    @property
    def udf(self) -> UDFRegistration:
        """The :class:`UDFRegistration` of this session (``spark.udf.register(name, f, returnType)``)."""
        from krishiv.sql.udf import UDFRegistration

        return UDFRegistration(self)

    @property
    def pipelines(self) -> Pipelines:
        """Declarative pipelines: loads, runs and shows them (see :mod:`krishiv.pipelines`)."""
        from krishiv.pipelines import Pipelines

        return Pipelines(self)

    @property
    def catalog(self) -> Catalog:
        """The catalog of temporary views, as ``pyspark.sql.catalog.Catalog``.

        The embedded engine has no databases: every view is temporary and
        listed under the ``default`` database.
        """
        return Catalog(self)

    def _sql_frame(self, native: Any, statement: str) -> DataFrame:
        frame = DataFrame(native, self)
        frame._statement = statement
        return frame

    def sql(self, sqlQuery: str, args: dict[str, Any] | list[Any] | None = None, **kwargs: Any) -> DataFrame:
        """Parses and analyzes ``sqlQuery`` now.

        ``args`` binds parameter markers: a ``dict`` the named ones (``:name``), a ``list`` the positional ones
        (``?``). Each value is a literal, or a Column of literals and ``array``/``map``/``struct`` calls.
        Keyword arguments fill the replacement fields of the text first: a DataFrame (a temporary view for
        this call), a plain column (its name), a ``str`` (a quoted literal), any other value as ``str.format``
        writes it.

        Examples
        --------
        >>> spark.sql("select :a + id as x from {t}", args={"a": 10}, t=spark.range(2)).show()
        +---+
        |  x|
        +---+
        | 10|
        | 11|
        +---+
        """
        if not isinstance(sqlQuery, str):
            raise not_expected_type("sqlQuery", "str", sqlQuery)
        if not kwargs:
            # Text `args=` bound is already substituted: native substitution must not run on it again.
            return self._sql_frame(self._native.sql(self._bound_text(sqlQuery, args), bool(args)), sqlQuery)
        from krishiv.sql._formatter import SQLStringFormatter

        formatter = SQLStringFormatter(self)
        try:
            text = self._bound_text(formatter.format(sqlQuery, **kwargs), args)
            frames = [(name, frame._df) for frame, name in formatter.views]
            substituted = bool(args)
            native = self._native.sql_over(text, frames, substituted) if frames else self._native.sql(text, substituted)
            return self._sql_frame(native, text)
        finally:
            formatter.clear()

    def _bound_text(self, text: str, args: Any) -> str:
        """``text`` with its parameter markers bound to ``args``."""
        if args is not None and not isinstance(args, dict | list):
            raise PySparkTypeError(
                errorClass="INVALID_TYPE", messageParameters={"arg_name": "args", "arg_type": type(args).__name__}
            )
        if not args:
            return text
        named: list[tuple[str, Any]] = []
        positional: list[Any] = []
        if isinstance(args, dict):
            for key, value in args.items():
                if not isinstance(key, str):
                    raise not_expected_type("args key", "str", key)
                named.append((key, _operand(value)))
        else:
            positional = [_operand(value) for value in args]
        return self._native.bind_sql(text, positional, named)

    def table(self, tableName: str) -> DataFrame:
        return DataFrame(self._native.table(tableName), self)

    def range(
        self,
        start: int,
        end: int | None = None,
        step: int = 1,
        numPartitions: int | None = None,
    ) -> DataFrame:
        """A :class:`DataFrame` with a single ``bigint`` column ``id``, holding
        ``start`` (inclusive) to ``end`` (exclusive) by ``step``.

        With one argument it is the end (from 0); ``numPartitions`` is
        accepted and ignored (one node has nothing to partition).

        Examples
        --------
        >>> spark.range(1, 7, 2).show()
        +---+
        | id|
        +---+
        |  1|
        |  3|
        |  5|
        +---+

        >>> spark.range(3).show()
        +---+
        | id|
        +---+
        |  0|
        |  1|
        |  2|
        +---+
        """
        if end is None:
            start, end = 0, start
        for name, value in (("start", start), ("end", end), ("step", step)):
            if not isinstance(value, int) or isinstance(value, bool):
                raise not_expected_type(name, "int", value)
        if step == 0:
            raise ValueError("step cannot be 0")
        if numPartitions is not None and (not isinstance(numPartitions, int) or isinstance(numPartitions, bool)):
            raise not_expected_type("numPartitions", "int", numPartitions)
        from krishiv.sql import _convert

        pa = _convert.require_pyarrow("range")
        ids = range(start, end, step)
        chunk = 1 << 20
        table = pa.table(
            {"id": pa.chunked_array([ids[i : i + chunk] for i in range(0, len(ids), chunk)], type=pa.int64())},
            schema=pa.schema([pa.field("id", pa.int64(), nullable=False)]),
        )
        return DataFrame(self._native.create_dataframe(table), self)

    def createDataFrame(
        self,
        data: Any,
        schema: Any = None,
        samplingRatio: float | None = None,
        verifySchema: bool = True,
    ) -> DataFrame:
        """A DataFrame of ``data``: an object with ``__arrow_c_stream__`` or
        ``__arrow_c_array__`` (a pyarrow Table, a Polars or DuckDB result, ...),
        a pandas DataFrame, a one- or two-dimensional NumPy array, or rows (tuples, lists, dicts, :class:`Row`) with
        an explicit ``schema``.

        ``schema`` is a :class:`StructType`, a DDL string (``"a int, b string"``),
        a list of column names (types are inferred from the rows as PySpark does:
        each value by its Python type, the rows merged, so an ``int`` and a ``float`` in
        one column raise ``CANNOT_MERGE_TYPE``), or a single atomic type (values become
        one ``value`` column). With ``verifySchema``
        (the default), every row is checked against the schema first;
        ``samplingRatio`` is accepted and ignored (it only affects RDD input,
        which the embedded session does not take).

        Examples
        --------
        >>> spark.createDataFrame([("Alice", 1)], ["name", "age"]).show()
        +-----+---+
        | name|age|
        +-----+---+
        |Alice|  1|
        +-----+---+

        >>> schema = StructType([StructField("name", StringType(), True), StructField("age", IntegerType(), True)])
        >>> spark.createDataFrame([("Alice", 1)], schema).show()
        +-----+---+
        | name|age|
        +-----+---+
        |Alice|  1|
        +-----+---+

        >>> spark.createDataFrame([("Alice", 1)], "name: string, age: int").show()
        +-----+---+
        | name|age|
        +-----+---+
        |Alice|  1|
        +-----+---+
        """
        from krishiv.sql.row import Row

        if isinstance(data, DataFrame):
            raise TypeError("createDataFrame does not take a DataFrame")
        if _is_numpy(data):
            return self._from_numpy(data, schema)
        if _is_pandas(data):
            # pandas also speaks the Arrow capsule protocol: check it first so
            # an explicit schema applies, as in PySpark.
            return self._from_pandas(data, schema)
        if hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__"):
            from krishiv.sql import _convert

            pa = _convert.require_pyarrow("createDataFrame")
            # PySpark casts a ``pyarrow.Table`` to a struct schema before it renames anything, so the names
            # must be the table's. Other Arrow producers are matched by position.
            by_name = isinstance(data, pa.Table) and _is_struct_schema(schema)
            return self._from_arrow(pa.table(data), schema, pa, by_position=not by_name)
        rows = list(data)
        if schema is None or isinstance(schema, list | tuple):
            return self._create_from_rows(rows, schema, verifySchema)
        return self._from_rows(rows, schema, verifySchema, Row, null_on_error=not verifySchema)

    def _from_pandas(self, data: Any, schema: Any) -> DataFrame:
        from krishiv.sql import _convert

        pa = _convert.require_pyarrow("createDataFrame")
        explicit = schema is not None and not isinstance(schema, list | tuple)
        if (data.shape[0] == 0 and not explicit) or data.shape[1] == 0:
            raise PySparkValueError(errorClass="CANNOT_INFER_EMPTY_SCHEMA")
        if explicit and isinstance(schema, str):
            schema = _parse_datatype_string(schema, self._prefers_ntz())
        if isinstance(schema, DataType) and not isinstance(schema, StructType):
            raise _atomic_pandas_schema(schema)
        struct = self._explicit_schema(schema) if explicit else None
        if struct is not None and data.shape[0] == 0:
            return self.createDataFrame([], struct)  # no values to convert, whatever the columns hold
        table = self._pandas_table(data, struct, pa)
        # Column labels that are not strings (``0``, ``1``) are named by their text.
        table = table.rename_columns([str(n) for n in table.column_names])
        if explicit:
            return self._from_arrow(table, struct, pa, ambiguous="latest")
        # An inferred schema reads a datetime column as ``timestamp`` whatever the session prefers, and nested
        # naive datetimes as ``timestamp_ntz``.
        instants = frozenset(i for i, t in enumerate(data.dtypes) if getattr(t, "kind", None) == "M")
        return self._from_arrow(table, schema, pa, infer_ntz=True, instants=instants, ambiguous="latest")

    def _pandas_table(self, data: Any, struct: StructType | None, pa: Any) -> Any:
        """``data`` as an Arrow table. With an explicit schema ``struct``, each column is converted to its field's
        type as PySpark's Connect client converts it, and columns past the last field are dropped. A map, or a
        ``timestamp`` inside a container, is converted value by value: Arrow would take the dicts of a map for a
        struct and would not read a nested naive datetime in the session zone."""
        from krishiv.sql import _convert

        if struct is None:
            return pa.Table.from_pandas(data, preserve_index=False)

        def zone() -> tzinfo:
            return _convert.session_zone(_session_zone(self))

        safe = (self.conf.get(_SAFE_CONVERSION, "false") or "").strip().lower() == "true"
        columns, names = [], []
        for i, field in zip(range(data.shape[1]), struct.fields, strict=False):
            series = data.iloc[:, i]
            if getattr(series.dtype, "categories", None) is not None:
                series = series.astype(series.dtype.categories.dtype)
            data_type = field.dataType
            names.append(field.name)
            if _rowconv.converts_by_value(data_type):
                objects = series.astype(object)
                values = [_rowconv.pandas_value(v, data_type, zone) for v in objects.where(objects.notna(), None)]
                column = _pandas_array(values, _rowconv.pa_type(data_type, pa), data.columns[i], "object", safe, pa)
            elif isinstance(data_type, TimestampType | TimestampNTZType) and series.dtype.kind == "M":
                # Localized (or not) with the other naive timestamps, in :meth:`_from_arrow`.
                column = pa.array(series, from_pandas=True)
            else:
                arrow_type = _rowconv.pa_type(data_type, pa)
                column = _pandas_array(series, arrow_type, data.columns[i], series.dtype, safe, pa)
            columns.append(column)
        return pa.table(columns, names=names)

    def _from_numpy(self, data: Any, schema: Any) -> DataFrame:
        """A DataFrame of a one- or two-dimensional NumPy array, as PySpark's Connect client builds it: one
        column is ``value``, several are ``_1``, ``_2``, ..., unless ``schema`` names them. Datetimes are
        ``timestamp_ntz``, and a struct or atomic ``schema`` casts the columns as :meth:`DataFrame.to` does (the
        client sends the array as it is and the server applies the schema)."""
        from krishiv.sql import _convert

        pa = _convert.require_pyarrow("createDataFrame")
        if data.ndim not in (1, 2):
            raise PySparkValueError(errorClass="INVALID_NDARRAY_DIMENSION", messageParameters={"dimensions": "1 or 2"})
        names = list(schema) if isinstance(schema, list | tuple) else None
        struct = self._explicit_schema(schema) if schema is not None and names is None else None
        if len(data) == 0:
            if schema is None or names is not None:
                raise PySparkValueError(errorClass="CANNOT_INFER_EMPTY_SCHEMA")
            return self.createDataFrame([], schema)
        width = 1 if data.ndim == 1 else data.shape[1]
        if names is not None:
            if not all(isinstance(n, str) for n in names):
                raise not_expected_type("schema", "list of str", schema)
            if len(names) != width:
                raise _axis_length_mismatch(len(names), width)
        elif struct is not None and len(struct.fields) != width:
            raise _axis_length_mismatch(len(struct.fields), width)
        elif width == 1:
            names = ["value"]
        else:
            names = [f"_{i + 1}" for i in range(width)]
        vectors = [data] if data.ndim == 1 else [data[:, i] for i in range(width)]
        table = pa.table([pa.array(v) for v in vectors], names=names)
        inferred = self._from_arrow(table, None, pa, infer_ntz=True)
        if struct is None:
            return inferred
        finals = [f.name for f in struct.fields]
        # Cast under the array's own column names, then rename: ``to`` matches columns by name, ignoring case.
        target = StructType(
            [StructField(n, f.dataType, f.nullable, f.metadata) for n, f in zip(names, struct.fields, strict=True)]
        )
        return inferred.to(target).toDF(*finals)

    def _from_arrow(
        self,
        table: Any,
        schema: Any,
        pa: Any,
        by_position: bool = True,
        infer_ntz: bool = False,
        instants: frozenset[int] = frozenset(),
        ambiguous: str = "raise",
    ) -> DataFrame:
        """A DataFrame of an Arrow table: its columns taken as Spark types (see
        :func:`krishiv.sql._rowconv.normalize_arrow_table`), then renamed by a list of
        names or cast to an explicit schema, whose fields name the columns by position unless
        ``by_position`` is off (then pyarrow refuses names that differ). Naive timestamps are inferred as
        ``timestamp_ntz`` with ``infer_ntz`` (except in the columns at ``instants``) or with
        ``spark.sql.timestampType=TIMESTAMP_NTZ``. A naive wall time that the session zone skips raises; one that
        occurs twice raises too unless ``ambiguous`` is ``latest``."""
        ntz = infer_ntz or self._prefers_ntz()
        targets: list[DataType | None] = [TimestampType() if i in instants else None for i in range(table.num_columns)]
        if schema is not None and not isinstance(schema, list | tuple):
            struct = self._explicit_schema(schema)
            _refuse_duplicate_names([f.name for f in struct.fields])
            if len(struct.fields) == table.num_columns:
                targets = [f.dataType for f in struct.fields]
                # An explicit target is applied to an unsigned source column first (Spark casts to the target's
                # Arrow type without inferring the source); with no target an unsigned column is refused.
                target = _pa_schema(struct, pa)
                table = pa.table(
                    [
                        c.cast(target.field(i).type) if pa.types.is_unsigned_integer(c.type) else c
                        for i, c in enumerate(table.columns)
                    ],
                    names=table.column_names,
                )
        table = _rowconv.normalize_arrow_table(table, pa, _session_zone(self), targets, ntz, ambiguous)
        table = _truncated_times(table, targets, pa)
        if isinstance(schema, list | tuple):
            _refuse_duplicate_names([str(n) for n in schema])
        elif schema is None:
            _refuse_duplicate_names(table.column_names)
        if schema is None:
            return DataFrame(self._native.create_dataframe(table), self)
        if isinstance(schema, list | tuple):
            if len(schema) != table.num_columns or not all(isinstance(n, str) for n in schema):
                raise not_expected_type("schema", "list of str", schema)
            return DataFrame(self._native.create_dataframe(table.rename_columns(list(schema))), self)
        struct = self._explicit_schema(schema)
        if by_position and len(struct.fields) == table.num_columns:
            table = table.rename_columns([f.name for f in struct.fields])
        try:
            return DataFrame(self._native.create_dataframe(table.cast(_pa_schema(struct, pa))), self)
        except pa.ArrowNotImplementedError:
            # e.g. a column of dicts for a ``map`` (Arrow reads them as structs): through Python values.
            from krishiv.sql.row import Row

            columns = [[_arrow_map_to_dict(v, column.type, pa) for v in column.to_pylist()] for column in table.columns]
            rows = list(zip(*columns, strict=True)) if columns else [() for _ in range(table.num_rows)]
            return self._from_rows(rows, struct, False, Row)

    def _from_rows(
        self, rows: list[Any], schema: Any, verify: bool, Row: Any, null_on_error: bool = False
    ) -> DataFrame:
        from krishiv.sql import _convert

        pa = _convert.require_pyarrow("createDataFrame")
        struct = self._explicit_schema(schema)
        if not _is_struct_schema(schema):
            rows = [(row,) for row in rows]  # an atomic schema: one ``value`` column, one value per row
        elif verify:
            for row in rows:
                if not isinstance(row, dict | list | tuple):
                    raise _rowconv.unacceptable(None, struct, row)
        named = [f.name for f in struct.fields]
        _refuse_duplicate_names(named)
        width = len(named)
        valued = [_row_values(row, named, Row) for row in rows]
        if verify:
            for values in valued:
                _rowconv.verify(values, struct)
        for values in valued:
            if len(values) != width:
                raise _axis_length_mismatch(width, len(values))
        zone = lambda: _convert.session_zone(_session_zone(self))  # noqa: E731
        columns = []
        for i, field in enumerate(struct.fields):
            arrow_type = _rowconv.pa_type(field.dataType, pa)
            values = []
            for v in valued:
                try:
                    values.append(_rowconv.convert(v[i], field.dataType, zone))
                except (TypeError, ValueError, OverflowError):
                    # An unexpected container (``42`` for an array) is NULL when verification is off, as the
                    # JVM conversion of classic PySpark leaves it.
                    if not null_on_error:
                        raise
                    values.append(None)
            columns.append(_rowconv.arrow_array(values, arrow_type, pa, null_on_error))
        table = pa.table(columns, schema=_pa_schema(struct, pa))
        return DataFrame(self._native.create_dataframe(table), self)

    def _explicit_schema(self, schema: Any) -> StructType:
        if isinstance(schema, StructType):
            return schema
        if isinstance(schema, str):
            parsed = _parse_datatype_string(schema, self._prefers_ntz())
            if isinstance(parsed, StructType):
                return parsed
            return StructType().add("value", parsed)
        if isinstance(schema, DataType):
            return StructType().add("value", schema)
        raise not_expected_type("schema", "StructType, str, list of str or DataType", schema)

    def _prefers_ntz(self) -> bool:
        """Whether ``spark.sql.timestampType`` makes ``timestamp`` mean ``timestamp_ntz``."""
        return (self.conf.get("spark.sql.timestampType", "TIMESTAMP_LTZ") or "").strip().upper() == "TIMESTAMP_NTZ"

    def emptyDataFrame(self, schema: StructType | str) -> DataFrame:
        """An empty :class:`DataFrame` with ``schema`` (a :class:`StructType`
        or a DDL string), as ``pyspark.sql.SparkSession.emptyDataFrame``.

        Examples
        --------
        >>> df = spark.emptyDataFrame("name STRING, age INT")
        >>> df.printSchema()
        root
         |-- name: string (nullable = true)
         |-- age: integer (nullable = true)
        <BLANKLINE>
        >>> df.count()
        0
        """
        if not isinstance(schema, StructType | str):
            raise not_expected_type("schema", "StructType or str", schema)
        return self.createDataFrame([], schema)

    def newSession(self) -> SparkSession:
        """A new session with separate SQL configuration and temporary views,
        as ``pyspark.sql.SparkSession.newSession``: it starts from the options
        this session was built with, not from later ``conf.set`` changes, and
        shares this session's engine: its catalog, warehouse and global
        temporary views."""
        session = SparkSession(self._native.new_session(), self._config)
        session._context = self.sparkContext
        return session

    def _create_from_rows(
        self, data: list[Any], schema: list[Any] | tuple[Any, ...] | None, verify: bool = True
    ) -> DataFrame:
        """A DataFrame of Python rows with column names, or none: names come from ``schema``,
        else the first ``Row`` or dict, else ``_1``, ``_2``, ...; the types are PySpark's
        inference over every row (see :mod:`krishiv.sql._infer`), converted like an explicit schema."""
        from functools import reduce

        from krishiv.sql._infer import has_nulltype, infer_row, merge_type
        from krishiv.sql.row import Row

        names: list[str] | None = None
        if schema is not None:
            names = list(schema)
            for name in names:
                if not isinstance(name, str):
                    raise not_expected_type("schema", "list of str", name)
        for row in data:
            if not isinstance(row, Row | tuple | list | dict):
                raise PySparkTypeError(
                    errorClass="CANNOT_INFER_SCHEMA_FOR_TYPE",
                    messageParameters={"data_type": type(row).__name__},
                    sqlState="42K09",
                )
        if not data:
            raise PySparkValueError(errorClass="CANNOT_INFER_EMPTY_SCHEMA")
        timestamp_ntz = self._prefers_ntz()
        # PySpark's ``_infer_schema`` per row (a dict by its sorted keys, a ``Row`` or named tuple by its
        # fields, any other tuple by ``names`` then ``_1``, ``_2``, ...), the rows merged as ``_merge_type``.
        inferred: list[DataType] = []
        for row in data:
            if isinstance(row, dict):
                row_names = sorted(row)
                values = [row[k] for k in row_names]
            else:
                values = list(row)
                row_names = list(getattr(row, "__fields__", None) or getattr(row, "_fields", None) or [])
                if not row_names:
                    given = (names or [])[: len(values)]
                    row_names = given + [f"_{i + 1}" for i in range(len(given), len(values))]
            inferred.append(infer_row(values, row_names, timestamp_ntz))
        merged = reduce(merge_type, inferred)
        if not isinstance(merged, StructType) or has_nulltype(merged):
            raise PySparkValueError(errorClass="CANNOT_DETERMINE_TYPE")
        # The merged row type is renamed by position: fewer names keep the inferred ones for the rest,
        # more names fail.
        pre = [f.name for f in merged.fields]
        width = len(pre)
        final = pre
        if names is not None:
            if len(names) > width:
                raise _axis_length_mismatch(len(names), width)
            final = names + pre[len(names) :]
        valued: list[list[Any]] = []
        for row in data:
            if isinstance(row, dict):
                valued.append([row.get(name) for name in pre])
                continue
            if len(row) != width:
                if hasattr(row, "__fields__"):
                    raise PySparkValueError(
                        errorClass="STRUCT_ARRAY_LENGTH_MISMATCH",
                        messageParameters={"expected": str(width), "actual": str(len(row))},
                        sqlState="2201E",
                    )
                raise _axis_length_mismatch(width, len(row))
            valued.append(list(row))
        struct = StructType([StructField(n, f.dataType, f.nullable) for n, f in zip(final, merged.fields, strict=True)])
        return self._from_rows(valued, struct, False, Row, null_on_error=not verify)

    @classmethod
    def getActiveSession(cls) -> SparkSession | None:
        """The session ``getOrCreate`` made and ``stop`` has not ended, or ``None``."""
        with _lock:
            return _active

    @classmethod
    def active(cls) -> SparkSession:
        """The active session; fails with ``NO_ACTIVE_OR_DEFAULT_SESSION`` when there is none, as PySpark."""
        session = cls.getActiveSession()
        if session is None:
            raise PySparkRuntimeError(errorClass="NO_ACTIVE_OR_DEFAULT_SESSION", messageParameters={})
        return session

    @property
    def readStream(self) -> DataStreamReader:
        """Reads a stream as a streaming :class:`DataFrame`, as ``pyspark.sql.SparkSession.readStream``."""
        from krishiv.sql.streaming import DataStreamReader

        return DataStreamReader(self)

    @property
    def streams(self) -> StreamingQueryManager:
        """The streaming queries of this session, as ``pyspark.sql.SparkSession.streams``."""
        from krishiv.sql.streaming import StreamingQueryManager

        return StreamingQueryManager(_native._streams(self._native))

    @property
    def tvf(self) -> TableValuedFunction:
        """The table-valued functions as methods that return a :class:`DataFrame`: ``spark.tvf.explode(...)``."""
        return TableValuedFunction(self)

    @property
    def udtf(self) -> Any:
        """Not available: Python table functions (UDTF) are not supported yet (``KRISHIV_UNSUPPORTED_FEATURE``)."""
        raise unsupported_attribute("SparkSession.udtf (Python table functions)")

    @property
    def client(self) -> Any:
        """Spark Connect only: raises ``ONLY_SUPPORTED_WITH_SPARK_CONNECT``, as a classic Spark session does."""
        raise connect_only_attribute("SparkSession.client")

    def addArtifacts(self, *path: str, pyfile: bool = False, archive: bool = False, file: bool = False) -> None:
        """Not available: sending files to the Python workers (``NOT_IMPLEMENTED``). At most one of
        ``pyfile``, ``archive`` and ``file`` may be true, as in Spark
        (``INVALID_MULTIPLE_ARGUMENT_CONDITIONS``)."""
        if sum([file, pyfile, archive]) > 1:
            raise PySparkValueError(
                errorClass="INVALID_MULTIPLE_ARGUMENT_CONDITIONS",
                messageParameters={"arg_names": "'pyfile', 'archive' and/or 'file'", "condition": "True together"},
            )
        raise not_implemented("SparkSession.addArtifacts")

    addArtifact = addArtifacts

    def copyFromLocalToFs(self, local_path: str, dest_path: str) -> None:
        """Spark Connect only (``ONLY_SUPPORTED_WITH_SPARK_CONNECT``)."""
        raise only_with_connect("SparkSession.copyFromLocalToFs")

    def registerProgressHandler(self, handler: Callable[..., None]) -> None:
        """Spark Connect only (``ONLY_SUPPORTED_WITH_SPARK_CONNECT``)."""
        raise only_with_connect("SparkSession.registerProgressHandler")

    def removeProgressHandler(self, handler: Callable[..., None]) -> None:
        """Spark Connect only (``ONLY_SUPPORTED_WITH_SPARK_CONNECT``)."""
        raise only_with_connect("SparkSession.removeProgressHandler")

    def clearProgressHandlers(self) -> None:
        """Spark Connect only (``ONLY_SUPPORTED_WITH_SPARK_CONNECT``)."""
        raise only_with_connect("SparkSession.clearProgressHandlers")

    @staticmethod
    def _drop_active(context: SparkContext) -> None:
        """No active session any more when the active one is bound to ``context``, which has stopped."""
        global _active
        with _lock:
            if _active is not None and _active._context is context:
                _active = None

    def stop(self) -> None:
        """Ends this session and its ``SparkContext``; the next ``getOrCreate`` makes a new one."""
        self.sparkContext._mark_stopped()
        with self._console_lock:
            console, self._console = self._console, None
        if console is not None:
            console.stop()


def _is_numpy(data: Any) -> bool:
    # As for pandas: an array means NumPy is already imported.
    np = sys.modules.get("numpy")
    return np is not None and isinstance(data, np.ndarray)


def _is_pandas(data: Any) -> bool:
    # A pandas DataFrame means pandas is already imported; never import it here.
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(data, pd.DataFrame)


_pa_type = _rowconv.pa_type


def _arrow_map_to_dict(value: Any, arrow_type: Any, pa: Any) -> Any:
    """``value`` (from ``to_pylist``) with each Arrow map, which Python reads as a list of key/value pairs, turned
    into a ``dict``, at any depth; nulls stay ``None``."""
    if value is None:
        return None
    if pa.types.is_map(arrow_type):
        return {
            _arrow_map_to_dict(k, arrow_type.key_type, pa): _arrow_map_to_dict(v, arrow_type.item_type, pa)
            for k, v in value
        }
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        return [_arrow_map_to_dict(v, arrow_type.value_type, pa) for v in value]
    if pa.types.is_struct(arrow_type):
        return {f.name: _arrow_map_to_dict(value[f.name], f.type, pa) for f in arrow_type}
    return value


def _pa_schema(struct: StructType, pa: Any) -> Any:
    return _rowconv.pa_schema(struct, pa)


def _refuse_duplicate_names(names: list[str]) -> None:
    """The engine reads a registered table's columns by name, so duplicate names (which Spark
    allows) are refused up front instead of failing at the first action."""
    seen: set[str] = set()
    for name in names:
        if name.lower() in seen:
            raise unsupported_feature(f"createDataFrame with the duplicate column name `{name}`")
        seen.add(name.lower())


def _is_struct_schema(schema: Any) -> bool:
    """Whether ``schema`` (a ``StructType`` or a DDL string) describes rows rather than one value."""
    if isinstance(schema, StructType):
        return True
    if isinstance(schema, str):
        return isinstance(DataType.fromDDL(schema), StructType)
    return False


def _row_values(row: Any, names: list[str] | None, Row: Any) -> list[Any]:
    """One row of ``createDataFrame`` data as its values: a tuple, list or ``Row`` (named or
    not) in order, as PySpark converts rows against an explicit schema; a dict by field name
    (missing keys are NULL); any other value is a single-column row."""
    if isinstance(row, Row):
        return list(row)
    if isinstance(row, dict):
        return list(row.values()) if names is None else [row.get(n) for n in names]
    if isinstance(row, list | tuple):
        return list(row)
    return [row]


_SAFE_CONVERSION = "spark.sql.execution.pandas.convertToArrowArraySafely"


def _pandas_array(values: Any, arrow_type: Any, name: Any, dtype: Any, safe: bool, pa: Any) -> Any:
    """``values`` (the pandas column ``name`` of ``dtype``, or its converted values) as Arrow, as PySpark's Connect
    client converts them, with its errors: unless ``safe``, a float into an integer is truncated."""
    # An Arrow-backed pandas array carries its own nulls, and Arrow takes no mask with it.
    series = getattr(values, "array", None)
    mask = None if series is None or hasattr(series, "__arrow_array__") else values.isnull()
    try:
        return pa.array(values, mask=mask, type=arrow_type, from_pandas=True, safe=safe)
    except (TypeError, ValueError) as e:
        error = PySparkTypeError if isinstance(e, TypeError) else PySparkValueError
        advice = ""
        if safe and error is PySparkValueError:
            advice = (
                " It can be caused by overflows or other unsafe conversions warned by Arrow. Arrow safe type "
                f"check can be disabled by using SQL config `{_SAFE_CONVERSION}`."
            )
        raise error(
            f"Exception thrown when converting pandas.Series ({dtype}) with name '{name}' to Arrow Array "
            f"({arrow_type}).{advice} {e}"
        ) from e


def _atomic_pandas_schema(data_type: DataType) -> PySparkTypeError:
    return PySparkTypeError(
        errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW", messageParameters={"data_type": str(data_type)}
    )


def _axis_length_mismatch(expected: int, actual: int) -> PySparkValueError:
    """PySpark's error for rows whose length differs from the schema's."""
    return PySparkValueError(
        errorClass="AXIS_LENGTH_MISMATCH",
        messageParameters={"expected_length": str(expected), "actual_length": str(actual)},
    )


def _session_zone(session: SparkSession) -> str:
    return session.conf.get("spark.sql.session.timeZone", "UTC") or "UTC"


def _qualified(name: str, db: str | None, *, global_temp_bare: bool = False) -> str:
    """``name``, or ``db`` and ``name`` each quoted as one part: Spark reads neither argument of the
    two-argument forms as a dotted name. An explicit ``db`` is a database of ``spark_catalog`` (as Spark 4.2
    prefixes it), so ``builtin`` and ``session`` name no function or view namespace here; ``tableExists``
    alone keeps ``global_temp`` unprefixed (``global_temp_bare``)."""
    if db is None:
        return name
    parts = (db, name) if global_temp_bare and db.lower() == "global_temp" else ("spark_catalog", db, name)
    return ".".join("`" + part.replace("`", "``") + "`" for part in parts)


def _check_str(name: str, value: Any) -> None:
    if not isinstance(value, str):
        raise not_expected_type(name, "str", value)


def _sql_str(text: str) -> str:
    """A SQL string literal for ``text``."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


class Catalog:
    """The catalog API, as ``pyspark.sql.catalog.Catalog``; the lists are Python lists of named tuples.

    ``spark_catalog`` is the only catalog this API lists or accepts; its ``default`` database holds the
    temporary views and the tables ``CREATE TABLE`` made.
    """

    def __init__(self, session: SparkSession) -> None:
        self._session = session

    @property
    def _n(self) -> Any:
        return self._session._native

    def currentCatalog(self) -> str:
        """The current catalog's name."""
        return str(self._n.catalog_current_catalog())

    def setCurrentCatalog(self, catalogName: str) -> None:
        """Makes ``catalogName`` the current catalog; only ``spark_catalog`` is accepted.

        SQL ``USE system`` still reaches the system tables.
        """
        if not isinstance(catalogName, str):
            raise not_expected_type("catalogName", "str", catalogName)
        self._n.catalog_set_current_catalog(catalogName)

    def listCatalogs(self, pattern: str | None = None) -> list[CatalogMetadata]:
        """The catalogs, filtered by the ``|``-separated glob ``pattern``.

        Only ``spark_catalog`` is listed; the system tables stay reachable through SQL ``USE system``.
        """
        if pattern is not None and not isinstance(pattern, str):
            raise not_expected_type("pattern", "str", pattern)
        names = [str(n) for n in self._n.catalog_list_catalogs()]
        if pattern is not None:
            names = [n for n in names if _glob_match(pattern, n)]
        return [CatalogMetadata(name=n, description=None) for n in names]

    def currentDatabase(self) -> str:
        """The current database's name."""
        return str(self._n.catalog_current_database())

    def setCurrentDatabase(self, dbName: str) -> None:
        """Makes ``dbName`` the current database."""
        if not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        self._n.catalog_set_current_database(dbName)

    def listDatabases(self, pattern: str | None = None) -> list[Database]:
        """The databases, filtered by the ``|``-separated glob ``pattern``."""
        if pattern is not None and not isinstance(pattern, str):
            raise not_expected_type("pattern", "str", pattern)
        return [Database(*row) for row in self._n.catalog_list_databases(pattern)]

    def getDatabase(self, dbName: str) -> Database:
        """The database ``dbName``; ``SCHEMA_NOT_FOUND`` when there is none."""
        if not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        return Database(*self._n.catalog_get_database(dbName))

    def databaseExists(self, dbName: str) -> bool:
        """Whether the database ``dbName`` exists."""
        if not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        return bool(self._n.catalog_database_exists(dbName))

    def listTables(self, dbName: str | None = None, pattern: str | None = None) -> list[Table]:
        """The tables and views of ``dbName`` (default: the current database), filtered by ``pattern``.

        Local temporary views are included in the current database, as in Spark; the tables that hold
        ``createDataFrame`` data are not.
        """
        if dbName is not None and not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        if pattern is not None and not isinstance(pattern, str):
            raise not_expected_type("pattern", "str", pattern)
        rows = self._n.catalog_list_tables(dbName, pattern)
        return [Table(*row) for row in rows if not _native.Session.is_dataframe_table(row[0])]

    def getTable(self, tableName: str) -> Table:
        """The table or view ``tableName``; ``TABLE_OR_VIEW_NOT_FOUND`` when there is none."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        _refuse_hidden_table(tableName)
        return Table(*self._n.catalog_get_table(tableName))

    def tableExists(self, tableName: str, dbName: str | None = None) -> bool:
        """Whether the table or view ``tableName`` exists (in ``dbName`` when given)."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        if dbName is not None and not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        if _is_hidden_table(tableName):
            return False
        return bool(self._n.catalog_table_exists(_qualified(tableName, dbName, global_temp_bare=True)))

    def listColumns(self, tableName: str, dbName: str | None = None) -> list[Column]:
        """The columns of ``tableName`` (in ``dbName`` when given)."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        if dbName is not None and not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        _refuse_hidden_table(tableName)
        return [Column(*row) for row in self._n.catalog_list_columns(_qualified(tableName, dbName))]

    def listFunctions(self, dbName: str | None = None, pattern: str | None = None) -> list[Function]:
        """The built-in and temporary functions and the stored ones of ``dbName`` (the current
        database when omitted), filtered by ``pattern``."""
        if dbName is not None and not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        if pattern is not None and not isinstance(pattern, str):
            raise not_expected_type("pattern", "str", pattern)
        return [Function(*row) for row in self._n.catalog_list_functions(pattern, dbName)]

    def getFunction(self, functionName: str) -> Function:
        """The function ``functionName``; ``UNRESOLVED_ROUTINE`` when there is none."""
        if not isinstance(functionName, str):
            raise not_expected_type("functionName", "str", functionName)
        return Function(*self._n.catalog_get_function(functionName))

    def functionExists(self, functionName: str, dbName: str | None = None) -> bool:
        """Whether the function ``functionName`` exists."""
        if not isinstance(functionName, str):
            raise not_expected_type("functionName", "str", functionName)
        if dbName is not None and not isinstance(dbName, str):
            raise not_expected_type("dbName", "str", dbName)
        return bool(self._n.catalog_function_exists(_qualified(functionName, dbName)))

    def dropTempView(self, viewName: str) -> bool:
        """Drops the temporary view ``viewName``; whether it existed."""
        if not isinstance(viewName, str):
            raise not_expected_type("viewName", "str", viewName)
        return self._session._native.drop_temp_view(viewName)

    def dropGlobalTempView(self, viewName: str) -> bool:
        """Drops the global temporary view ``viewName`` (of ``global_temp``); whether it existed."""
        if not isinstance(viewName, str):
            raise not_expected_type("viewName", "str", viewName)
        qualified = f"global_temp.{viewName}"
        if not self._session.catalog.tableExists(qualified):
            return False
        self._session.sql(f"DROP VIEW {qualified}")
        return True

    def createTable(
        self,
        tableName: str,
        path: str | None = None,
        source: str | None = None,
        schema: StructType | None = None,
        description: str | None = None,
        **options: str,
    ) -> DataFrame:
        """Creates a table over the data at ``path`` (an external table) or, with no ``path``, an empty managed
        one, and returns it as a DataFrame. ``source`` defaults to ``spark.sql.sources.default``; ``schema``
        gives the columns, else the source infers them. An existing table fails as ``CREATE TABLE`` does."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        if path is not None and not isinstance(path, str):
            raise not_expected_type("path", "str", path)
        if source is not None and not isinstance(source, str):
            raise not_expected_type("source", "str", source)
        if schema is not None and not isinstance(schema, StructType):
            raise not_expected_type("schema", "StructType", schema)
        if description is not None and not isinstance(description, str):
            raise not_expected_type("description", "str", description)

        def quote(text: str) -> str:
            return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"

        fmt = source or self._session.conf.get("spark.sql.sources.default", "parquet")
        columns = ""
        if schema is not None:
            cols = ", ".join(
                "`" + f.name.replace("`", "``") + "` " + f.dataType.simpleString() + ("" if f.nullable else " NOT NULL")
                for f in schema.fields
            )
            columns = f" ({cols})"
        opts = ""
        if options:
            opts = " OPTIONS (" + ", ".join(f"{quote(str(k))} {quote(str(v))}" for k, v in options.items()) + ")"
        location = f" LOCATION {quote(path)}" if path is not None else ""
        comment = f" COMMENT {quote(description)}" if description is not None else ""
        self._session.sql(f"CREATE TABLE {tableName}{columns} USING {fmt}{opts}{comment}{location}")
        return self._session.table(tableName)

    def createExternalTable(
        self,
        tableName: str,
        path: str | None = None,
        source: str | None = None,
        schema: StructType | None = None,
        **options: str,
    ) -> DataFrame:
        """Deprecated alias of :meth:`createTable` (deprecated since Spark 2.2)."""
        warnings.warn(
            "createExternalTable is deprecated since Spark 2.2, use createTable instead.", FutureWarning, stacklevel=2
        )
        return self.createTable(tableName, path, source, schema, None, **options)

    def dropTable(self, tableName: str, ifExists: bool = False, purge: bool = False) -> None:
        """Drops a persistent table (``DROP TABLE``); temporary views stay (:meth:`dropTempView`)."""
        _check_str("tableName", tableName)
        self._session.sql(f"DROP TABLE{' IF EXISTS' if ifExists else ''} {tableName}{' PURGE' if purge else ''}")

    def dropView(self, viewName: str, ifExists: bool = False) -> None:
        """Drops a persistent view (``DROP VIEW``)."""
        _check_str("viewName", viewName)
        self._session.sql(f"DROP VIEW{' IF EXISTS' if ifExists else ''} {viewName}")

    def createDatabase(self, dbName: str, ifNotExists: bool = False, properties: dict[str, str] | None = None) -> None:
        """Creates a namespace (``CREATE NAMESPACE``); ``properties`` become its ``WITH DBPROPERTIES``."""
        _check_str("dbName", dbName)
        props = ""
        if properties:
            props = (
                " WITH DBPROPERTIES ("
                + ", ".join(f"{self._literal(k)} = {self._literal(v)}" for k, v in properties.items())
                + ")"
            )
        self._session.sql(f"CREATE NAMESPACE{' IF NOT EXISTS' if ifNotExists else ''} {dbName}{props}")

    def dropDatabase(self, dbName: str, ifExists: bool = False, cascade: bool = False) -> None:
        """Drops a namespace (``DROP NAMESPACE``); ``cascade`` also drops its tables."""
        _check_str("dbName", dbName)
        self._session.sql(f"DROP NAMESPACE{' IF EXISTS' if ifExists else ''} {dbName}{' CASCADE' if cascade else ''}")

    def listPartitions(self, tableName: str) -> list[TablePartition]:
        """The partitions of ``tableName`` (``SHOW PARTITIONS``), each as its spec string."""
        _check_str("tableName", tableName)
        return [
            TablePartition(partition=str(r[0])) for r in self._session.sql(f"SHOW PARTITIONS {tableName}").collect()
        ]

    def _literal(self, text: str) -> str:
        """``text`` as a SQL literal under the session's string-escaping mode."""
        escaped = self._session.conf.get("spark.sql.parser.escapedStringLiterals", "false") or ""
        if escaped.strip().lower() == "true" and ("\\" in text or "'" in text):
            what = "A catalog value holding a quote or backslash under spark.sql.parser.escapedStringLiterals"
            raise PySparkValueError(errorClass="UNSUPPORTED_OPERATION", messageParameters={"operation": what})
        return _sql_str(text)

    def listViews(self, dbName: str | None = None, pattern: str | None = None) -> list[Table]:
        """The views of ``dbName`` (default: the current database), filtered by the ``LIKE`` ``pattern``."""
        if dbName is not None:
            _check_str("dbName", dbName)
        if pattern is not None:
            _check_str("pattern", pattern)
        if pattern is not None and dbName is None:
            dbName = self.currentDatabase()
        clause = f" IN {dbName}" if dbName is not None else ""
        like = f" LIKE {self._literal(pattern)}" if pattern is not None else ""
        names = {str(r["viewName"]) for r in self._session.sql(f"SHOW VIEWS{clause}{like}").collect()}
        # A table may share its name with a temporary view, so the type is checked as well.
        return [
            t
            for t in self.listTables(dbName)
            if t.name in names and t.tableType in ("VIEW", "METRIC_VIEW", "TEMPORARY")
        ]

    def getTableProperties(self, tableName: str) -> dict[str, str]:
        """The properties of the table or view (``SHOW TBLPROPERTIES``)."""
        _check_str("tableName", tableName)
        return {str(r[0]): str(r[1]) for r in self._session.sql(f"SHOW TBLPROPERTIES {tableName}").collect()}

    def getCreateTableString(self, tableName: str, asSerde: bool = False) -> str:
        """The ``SHOW CREATE TABLE`` DDL of a table or view; ``asSerde`` asks for the Hive serde form."""
        _check_str("tableName", tableName)
        rows = self._session.sql(f"SHOW CREATE TABLE {tableName}{' AS SERDE' if asSerde else ''}").collect()
        return str(rows[0][0]) if rows else ""

    def truncateTable(self, tableName: str) -> None:
        """Removes all rows of a table (``TRUNCATE TABLE``); views are refused."""
        _check_str("tableName", tableName)
        self._session.sql(f"TRUNCATE TABLE {tableName}")

    def analyzeTable(self, tableName: str, noScan: bool = False) -> None:
        """Computes table statistics (``ANALYZE TABLE ... COMPUTE STATISTICS``); ``noScan`` skips reading the data."""
        _check_str("tableName", tableName)
        self._session.sql(f"ANALYZE TABLE {tableName} COMPUTE STATISTICS{' NOSCAN' if noScan else ''}")

    def recoverPartitions(self, tableName: str) -> None:
        """Recovers all the partitions of the table found in its location (``MSCK REPAIR TABLE``)."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        self._session.sql(f"MSCK REPAIR TABLE {tableName}")

    def registerFunction(self, name: str, f: Any, returnType: Any = None) -> Any:
        """An alias for ``spark.udf.register`` (deprecated since 2.3.0, ``pyspark/sql/catalog.py:1272``)."""
        warnings.warn("Deprecated in 2.3.0. Use spark.udf.register instead.", FutureWarning, stacklevel=2)
        return self._session.udf.register(name, f, returnType)

    def clearCache(self) -> None:
        """Drops every cached relation: later actions run uncached."""
        self._session._native.clear_cache()

    def uncacheTable(self, tableName: str) -> None:
        """Drops the cached relations reading ``tableName``."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        self._session._native.uncache_table(tableName)

    def refreshTable(self, tableName: str) -> DataFrame:
        """Drops the cached relations reading ``tableName``, so the next action reads the
        table again, and returns the table."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        self._session._native.refresh_table(tableName)
        return self._session.table(tableName)

    def refreshByPath(self, path: str) -> None:
        """Drops the cached relations reading files by path, so the next action lists the
        files again."""
        if not isinstance(path, str):
            raise not_expected_type("path", "str", path)
        self._session._native.refresh_files()

    def isCached(self, tableName: str) -> bool:
        """Whether the table ``tableName`` is cached now."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        try:
            return self._session.table(tableName).is_cached
        except AnalysisException:
            return False

    def cacheTable(self, tableName: str, storageLevel: StorageLevel | None = None) -> None:
        """Caches ``tableName`` at ``storageLevel`` (default ``MEMORY_AND_DISK``), eagerly:
        the table is read now."""
        if not isinstance(tableName, str):
            raise not_expected_type("tableName", "str", tableName)
        level = storageLevel if storageLevel is not None else StorageLevel.MEMORY_AND_DISK
        if not isinstance(level, StorageLevel):
            raise not_expected_type("storageLevel", "StorageLevel", storageLevel)
        self._session.table(tableName).persist(level).count()


def _is_hidden_table(name: str) -> bool:
    """Whether ``name`` is one of the tables that hold ``createDataFrame`` data (listed nowhere)."""
    return bool(_native.Session.is_dataframe_table(_last_part(name)))


def _last_part(name: str) -> str:
    """The last dot-separated part of ``name``; a backquoted part may hold dots (a doubled backquote is one)."""
    parts: list[str] = []
    cur: list[str] = []
    quoted = False
    i = 0
    while i < len(name):
        ch = name[i]
        if ch == "`":
            if quoted and name[i + 1 : i + 2] == "`":
                cur.append("`")
                i += 1
            else:
                quoted = not quoted
        elif ch == "." and not quoted:
            parts.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
        i += 1
    parts.append("".join(cur))
    return parts[-1]


def _refuse_hidden_table(name: str) -> None:
    """``TABLE_OR_VIEW_NOT_FOUND`` for a ``createDataFrame`` table, as for any table the catalog does not show."""
    if _is_hidden_table(name):
        raise AnalysisException(
            errorClass="TABLE_OR_VIEW_NOT_FOUND",
            messageParameters={"relationName": f"`{name}`"},
            sqlState="42P01",
        )


def _glob_match(pattern: str, name: str) -> bool:
    """Spark's ``|``-separated, ``*``-wildcard, case-insensitive name pattern."""
    import fnmatch

    return any(fnmatch.fnmatchcase(name.lower(), p.strip().lower()) for p in pattern.split("|"))


def _truncated_times(table: Any, targets: list[DataType | None], pa: Any) -> Any:
    """``table`` with its times cut to the precision of the explicit schema's type at each position."""
    import pyarrow.compute as pc

    for index, target in enumerate(targets):
        if target is not None:
            column = _rowconv.truncate_times(table.column(index), target, pa, pc)
            table = table.set_column(index, table.schema.field(index), column)
    return table
