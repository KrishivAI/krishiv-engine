# SPDX-License-Identifier: Apache-2.0
"""``DataFrame``: a lazily evaluated query, as ``pyspark.sql.DataFrame``.

Transformations and analysis build and check plans; actions (``collect``, ``show``, ``toArrow``, ``toPandas``,
``count``, ``__arrow_c_stream__``) run the query in-process with the GIL released."""

from __future__ import annotations

import contextlib
import importlib
import json
import random
import re
import sys
import threading
import zlib
from collections.abc import Callable, Iterable, Iterator, Sequence
from functools import reduce
from typing import TYPE_CHECKING, Any, cast

from krishiv import _native
from krishiv.errors import (
    AnalysisException,
    IllegalArgumentException,
    PySparkAttributeError,
    PySparkException,
    PySparkTypeError,
    PySparkValueError,
    classic_only_attribute,
    not_expected_type,
    unsupported_attribute,
    unsupported_feature,
)
from krishiv.sql import _convert, _stats, _transpose
from krishiv.sql.column import Column, _literal, _named
from krishiv.sql.group import GroupedData
from krishiv.sql.na import _NO_VALUE, DataFrameNaFunctions
from krishiv.sql.observation import Observation, _pyspark_error
from krishiv.sql.profile_view import ProfileView
from krishiv.sql.row import Row
from krishiv.sql.stat import DataFrameStatFunctions
from krishiv.sql.types import (
    ArrayType,
    DataType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    _parse_datatype_json_string,
    _parse_datatype_json_value,
)
from krishiv.storagelevel import StorageLevel

if TYPE_CHECKING:
    from krishiv.sql.merge import MergeIntoWriter
    from krishiv.sql.plot import PySparkPlotAccessor
    from krishiv.sql.readwriter import DataFrameWriter, DataFrameWriterV2
    from krishiv.sql.session import SparkSession
    from krishiv.sql.streaming import DataStreamWriter

_HOW = {
    "": "inner",
    "inner": "inner",
    "cross": "cross",
    "outer": "full",
    "full": "full",
    "fullouter": "full",
    "full_outer": "full",
    "left": "left",
    "leftouter": "left",
    "left_outer": "left",
    "right": "right",
    "rightouter": "right",
    "right_outer": "right",
    "semi": "semi",
    "leftsemi": "semi",
    "left_semi": "semi",
    "anti": "anti",
    "leftanti": "anti",
    "left_anti": "anti",
}


#: The most rows ``show`` prints, as Spark: ``ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH - 1``.
_SHOW_MAX = 2**31 - 17

#: Set by the first `spark.readStream` read of the process: before it no frame is a stream, so
#: `observe` need not analyse a batch frame to find out.
_STREAMS_READ = threading.Event()

_OBSERVATION_ON_STREAM = (
    "Observation does not support streaming Datasets."  # Spark's text has no space here.
    "This is because there will be multiple observed metrics as microbatches are constructed. "
    "Please register a StreamingQueryListener and get the metric for each microbatch in "
    "QueryProgressEvent.progress, or use query.lastProgress or query.recentProgress."
)

#: The session key of the notebook preview size, as Spark's ``spark.sql.repl.eagerEval.maxNumRows``.
EAGER_MAX_ROWS_KEY = "spark.sql.repl.eagerEval.maxNumRows"
#: The session key that turns the notebook preview on, as Spark's ``spark.sql.repl.eagerEval.enabled`` (off by default).
EAGER_ENABLED_KEY = "spark.sql.repl.eagerEval.enabled"

#: The preview size when the key is unset or not a number, as Spark's default of 20.
EAGER_DEFAULT_MAX_ROWS = 20

ColumnOrName = Column | str
ColumnsOrNames = ColumnOrName | list[ColumnOrName] | tuple[ColumnOrName, ...]


def _flatten(cols: tuple[Any, ...]) -> list[Any]:
    """``f("a", "b")`` and ``f(["a", "b"])`` are the same call."""
    if len(cols) == 1 and isinstance(cols[0], list | tuple):
        return list(cols[0])
    return list(cols)


class _RegexColumn(Column):
    """What :meth:`DataFrame.colRegex` returns: ``select`` expands it to the matching columns."""

    def __init__(self, names: list[str], text: str, qualifier: str | None = None) -> None:
        super().__init__(_native.col(_regex_ref(names[0], qualifier) if names else "*"))
        self._names = names
        self._text = text
        self._qualifier = qualifier

    def _expand(self) -> list[Column]:
        return [Column(_native.col(_regex_ref(n, self._qualifier))) for n in self._names]

    def __repr__(self) -> str:
        return f"Column<'unresolvedregex({self._text})'>"


def _regex_ref(name: str, qualifier: str | None) -> str:
    """A reference to column ``name`` (literal, backquoted), under ``qualifier`` (a DataFrame alias) when given."""
    quoted = "`" + name.replace("`", "``") + "`"
    return quoted if qualifier is None else f"{qualifier}.{quoted}"


def _quoted(name: str) -> Column:
    """A reference to the output column literally named ``name``: backquoted, so dots and
    backquotes in it are not parsed as a nested path."""
    return Column(_native.col("`" + name.replace("`", "``") + "`"))


def _case_sensitive(session: SparkSession) -> bool:
    """Whether names match case-sensitively, from ``spark.sql.caseSensitive`` (``false`` by default)."""
    return (session.conf.get("spark.sql.caseSensitive", "false") or "false").lower() == "true"


def _same(left: str, right: str, case_sensitive: bool) -> bool:
    """Whether the column name ``left`` matches ``right`` under the session's resolver."""
    return left == right if case_sensitive else left.lower() == right.lower()


def _subset_names(subset: Any) -> list[str]:
    """The column names of a ``subset`` argument, refused as PySpark refuses them."""
    if isinstance(subset, str) or not isinstance(subset, Iterable):
        raise not_expected_type("subset", "list or tuple", subset)
    names = list(subset)
    for name in names:
        if not isinstance(name, str):
            raise not_expected_type("subset", "str", name)
    return names


def _has_duplicates(columns: list[str], case_sensitive: bool) -> bool:
    """Whether two output columns share a name (as a join can leave them), under the session's
    case sensitivity: ``["A", "a"]`` collides only when matching is case-insensitive."""
    return len({c if case_sensitive else c.lower() for c in columns}) != len(columns)


_TRANSPOSE_MAX_VALUES_KEY = "spark.sql.transposeMaxValues"

#: The first words of a statement that is a query, not a command.
_QUERY_WORDS = frozenset({"select", "with", "from", "table", "map", "reduce", ""})


def _first_word(statement: str) -> str:
    """The first keyword of a SQL text in lower case, after comments and opening parentheses."""
    lead = re.match(r"(?:\s|\(|--[^\n]*(?:\n|$)|/\*.*?\*/)*", statement, re.DOTALL)
    word = re.match(r"[A-Za-z]*", statement[lead.end() if lead else 0 :])
    return word.group().lower() if word else ""


def _invalid_transpose_index(reason: str) -> AnalysisException:
    return AnalysisException(
        errorClass="TRANSPOSE_INVALID_INDEX_COLUMN", messageParameters={"reason": reason}, sqlState="42804"
    )


def _check_partitions(count: int) -> None:
    """PySpark's check of a ``repartition``/``coalesce`` partition count."""
    if count <= 0:
        raise PySparkValueError(
            errorClass="VALUE_NOT_POSITIVE",
            messageParameters={"arg_name": "numPartitions", "arg_value": str(count)},
        )


def _eager_max_rows(session: SparkSession) -> int:
    """The notebook preview size: ``spark.sql.repl.eagerEval.maxNumRows`` (default 20). Unset,
    empty or non-numeric values give the default; negatives give no rows."""
    raw = session.conf.get(EAGER_MAX_ROWS_KEY, str(EAGER_DEFAULT_MAX_ROWS))
    if raw is None:
        return EAGER_DEFAULT_MAX_ROWS
    try:
        rows = int(raw.strip())
    except ValueError:
        return EAGER_DEFAULT_MAX_ROWS
    return min(max(rows, 0), _SHOW_MAX)


def _tolerant_type(value: Any) -> DataType:
    """The type of a JSON type value, where a leaf the schema parser lacks (``time(6)``) is a string and
    its siblings keep their types: a geometry nested beside it stays a geometry."""
    if isinstance(value, dict):
        kind = value.get("type")
        if kind == "array":
            return ArrayType(_tolerant_type(value["elementType"]), value.get("containsNull", True))
        if kind == "map":
            return MapType(
                _tolerant_type(value["keyType"]),
                _tolerant_type(value["valueType"]),
                value.get("valueContainsNull", True),
            )
        if kind == "struct":
            return StructType(
                [StructField(f["name"], _tolerant_type(f["type"]), f.get("nullable", True)) for f in value["fields"]]
            )
    try:
        return _parse_datatype_json_value(value)
    except Exception:
        return StringType()


class DataFrame:
    """A query over a session's data. Transformations return a new DataFrame."""

    def __init__(self, native: _native.DataFrame, session: SparkSession) -> None:
        self._df = native
        self._session = session
        #: The text ``spark.sql`` ran for this frame; a transformed frame has none.
        self._statement: str | None = None

    @property
    def sparkSession(self) -> SparkSession:
        """The session that created this DataFrame."""
        return self._session

    # Analysis (no execution).
    @property
    def schema(self) -> StructType:
        """The result schema, by analysis."""
        return StructType(
            [
                StructField(n, _parse_datatype_json_string(t), nullable, json.loads(metadata) if metadata else None)
                for n, t, nullable, metadata in self._df.schema_json()
            ]
        )

    def _spatial_schema(self) -> StructType:
        """The schema for reading geometry and geography values out of a result: only a field whose type text
        names one is parsed, so a column of another type the schema parser lacks (``time(6)``) cannot fail a
        ``collect()`` that holds no spatial value there."""
        fields = []
        for n, t, nullable, _ in self._df.schema_json():
            kind: DataType = StringType()
            if "geometry" in t.lower() or "geography" in t.lower():
                with contextlib.suppress(Exception):
                    kind = _tolerant_type(json.loads(t))
            fields.append(StructField(n, kind, nullable))
        return StructType(fields)

    @property
    def columns(self) -> list[str]:
        """The column names, in order."""
        return [name for name, _, _ in self._df.schema()]

    @property
    def dtypes(self) -> list[tuple[str, str]]:
        """The ``(name, type)`` pair of each column, the type as its SQL name."""
        return [(name, type_) for name, type_, _ in self._df.schema()]

    def printSchema(self, level: int | None = None) -> None:
        """Prints the schema as a tree, as Spark does (``long``, ``integer`` type names, nested
        fields, a final empty line); a positive ``level`` limits the depth."""
        try:
            print(self.schema.treeString(level or 0))
        except Exception:  # a type the schema parser lacks (``time(6)``, ``geometry(0)``): the flat form
            print("root")
            for name, type_, nullable in self._df.schema():
                print(f" |-- {name}: {type_} (nullable = {str(nullable).lower()})")
            print()

    # Column access.
    def __getitem__(self, item: Any) -> Any:
        if isinstance(item, str):
            return Column(self._df.col(item), item)
        if isinstance(item, Column):
            return self.filter(item)
        if isinstance(item, list | tuple):
            return self.select(*item)
        if isinstance(item, int):
            return Column(self._df.col(self.columns[item]), self.columns[item])
        raise not_expected_type("item", "int, str, Column, list or tuple", item)

    def __getattr__(self, name: str) -> Column:
        # As in Spark, `rdd` is the RDD even when a column has that name. It is answered here, not by
        # a property: a property that raises `AttributeError` falls through to this method, which
        # would then hide the message.
        if name == "rdd":
            raise unsupported_attribute("DataFrame.rdd (RDDs; use the DataFrame API)")
        if name == "executionInfo":  # likewise
            raise classic_only_attribute("queryExecution")
        if name.startswith("_") or name not in self.columns:
            raise PySparkAttributeError(
                errorClass="ATTRIBUTE_NOT_SUPPORTED",
                messageParameters={"attr_name": name},
            )
        return Column(self._df.col(name), name)

    # Transformations.
    def _new(self, native: _native.DataFrame) -> DataFrame:
        return DataFrame(native, self._session)

    def __repr__(self) -> str:
        """``DataFrame[a: int, b: string]``: the columns with their types, by analysis only
        (the query does not run)."""
        fields = ", ".join(f"{name}: {type_}" for name, type_ in self.dtypes)
        return f"DataFrame[{fields}]"

    def _repr_html_(self) -> str | None:
        """With ``spark.sql.repl.eagerEval.enabled`` on (off by default, as in Spark; otherwise ``None``
        and the notebook shows :meth:`__repr__`), the first ``spark.sql.repl.eagerEval.maxNumRows`` rows
        (default 20) as an HTML table, for notebooks: column names and types in the header, HTML-escaped values. Without
        pyarrow there is no preview, so ``None`` (the notebook falls back to :meth:`__repr__`)."""
        enabled = self._session.conf.get(EAGER_ENABLED_KEY, "false")
        if enabled is None or enabled != "true":
            return None
        try:
            _convert.require_pyarrow("_repr_html_")
        except ImportError:
            return None
        rows = _eager_max_rows(self._session)
        shown = self.limit(rows)._shown()
        cells = _convert.table_cells(shown._arrow("_repr_html_"), self._session_zone(), shown._spatial_schema)
        columns = [(name, type_) for name, type_ in self.dtypes]
        return _convert.repr_html_string(columns, cells)

    def select(self, *cols: ColumnsOrNames) -> DataFrame:
        """Projects ``cols`` (names, Columns or ``"*"``) into a new DataFrame.

        Examples
        --------
        >>> df.select("name", (F.col("age") + 1).alias("next_age")).collect()
        [Row(name='Alice', next_age=3), Row(name='Bob', next_age=6)]
        """
        picked: list[Any] = []
        for c in _flatten(cols):
            if isinstance(c, _RegexColumn):
                picked.extend(q._c for q in c._expand())
            else:
                picked.append(_named(c, "col"))
        return self._new(self._df.select(picked))

    def selectExpr(self, *expr: str | list[str]) -> DataFrame:
        """Projects a set of SQL expressions, as ``pyspark.sql.DataFrame.selectExpr``: each string
        holds one expression with an optional alias, so ``AS`` aliases and ``*`` work as they do
        in a ``SELECT`` list (``df.selectExpr("a", "b AS c")``)."""
        exprs = _flatten(expr)
        for e in exprs:
            if not isinstance(e, str):
                raise not_expected_type("expr", "str", e)
        return self._new(self._df.select_expr(list(exprs)))

    def filter(self, condition: Column | str) -> DataFrame:
        """Rows where ``condition`` is true; a string parses as a SQL expression, as PySpark's
        ``filter``."""
        if isinstance(condition, str):
            return self._new(self._df.filter_expr(condition))
        if not isinstance(condition, Column):
            raise not_expected_type("condition", "Column or str", condition)
        return self._new(self._df.filter(condition._c))

    where = filter

    def withColumn(self, colName: str, col: Column) -> DataFrame:
        """Adds the column ``colName`` computed by ``col``, or replaces the one of that name.

        Examples
        --------
        >>> df.withColumn("age2", F.col("age") * 2).collect()
        [Row(age=2, name='Alice', age2=4), Row(age=5, name='Bob', age2=10)]
        """
        if not isinstance(col, Column):
            raise not_expected_type("col", "Column", col)
        return self._new(self._df.with_column(colName, col._c))

    def alias(self, alias: str) -> DataFrame:
        """Returns this DataFrame under the name ``alias``, for qualifying columns in a join."""
        return self._new(self._df.alias(alias))

    def cache(self) -> DataFrame:
        """Caches the data in memory (``MEMORY_AND_DISK``): the next action materializes the
        plan into the session's relation cache, and later actions with the same result read
        the snapshot instead of recomputing it.

        Returns
        -------
        :class:`DataFrame`
            This DataFrame, marked as cached (as in PySpark, the call acts on the frame itself).

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.cache()
        DataFrame[age: bigint, name: string]
        >>> df.count()
        2
        """
        self._df = self._df.cache()
        return self

    def persist(self, storageLevel: StorageLevel = StorageLevel.MEMORY_AND_DISK) -> DataFrame:
        """Caches the data at ``storageLevel``: every level maps to memory for now (disk
        levels spill there later).

        Parameters
        ----------
        storageLevel : :class:`krishiv.storagelevel.StorageLevel`
            The storage level (default ``MEMORY_AND_DISK``).

        Returns
        -------
        :class:`DataFrame`
            This DataFrame, marked as persisted.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.persist(StorageLevel.DISK_ONLY_2)
        DataFrame[age: bigint, name: string]
        >>> df.count()
        2
        """
        if not isinstance(storageLevel, StorageLevel):
            raise not_expected_type("storageLevel", "StorageLevel", storageLevel)
        self._df = self._df.persist(
            storageLevel.useDisk,
            storageLevel.useMemory,
            storageLevel.useOffHeap,
            storageLevel.deserialized,
            storageLevel.replication,
        )
        return self

    def unpersist(self, blocking: bool = False) -> DataFrame:
        """Drops this frame's cached snapshot, if any, returning the pool memory to baseline.

        Parameters
        ----------
        blocking : bool, optional
            Accepted for compatibility; the entry is always dropped before this returns.

        Returns
        -------
        :class:`DataFrame`
            This DataFrame, uncached.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.cache()
        DataFrame[age: bigint, name: string]
        >>> df.unpersist()
        DataFrame[age: bigint, name: string]
        """
        self._df = self._df.unpersist(blocking)
        return self

    def checkpoint(self, eager: bool = True) -> DataFrame:
        """Returns a checkpointed version of this :class:`DataFrame`: the rows are fixed (now, or
        at the first action when ``eager`` is false) and later changes to the sources are not
        seen. Needs ``spark.checkpoint.dir`` (set with ``spark.conf.set``); the files are
        deleted when the result is garbage collected.

        Parameters
        ----------
        eager : bool, optional
            Whether to checkpoint now (default) or at the first action.

        Returns
        -------
        :class:`DataFrame`
            The checkpointed frame.
        """
        if not isinstance(eager, bool):
            raise not_expected_type("eager", "bool", eager)
        return self._new(self._df.checkpoint(eager))

    def localCheckpoint(self, eager: bool = True, storageLevel: StorageLevel | None = None) -> DataFrame:
        """Returns a locally checkpointed version of this :class:`DataFrame`: as
        :meth:`checkpoint`, held by the session, no directory needed.

        Parameters
        ----------
        eager : bool, optional
            Whether to checkpoint now (default) or at the first action.
        storageLevel : :class:`krishiv.storagelevel.StorageLevel`, optional
            The storage level; accepted, the rows are held in the session's memory.

        Returns
        -------
        :class:`DataFrame`
            The checkpointed frame.
        """
        if not isinstance(eager, bool):
            raise not_expected_type("eager", "bool", eager)
        level = None
        if storageLevel is not None:
            if not isinstance(storageLevel, StorageLevel):
                raise not_expected_type("storageLevel", "StorageLevel", storageLevel)
            level = (
                storageLevel.useDisk,
                storageLevel.useMemory,
                storageLevel.useOffHeap,
                storageLevel.deserialized,
                storageLevel.replication,
            )
        return self._new(self._df.local_checkpoint(eager, level))

    @property
    def storageLevel(self) -> StorageLevel:
        """This frame's effective storage level (all false when uncached): what the session
        registered, which is not always what this frame asked for."""
        disk, memory, off_heap, deserialized, replication = self._df.storage_level()
        return StorageLevel(disk, memory, off_heap, deserialized, replication)

    @property
    def is_cached(self) -> bool:
        """Whether this frame's plan is cached now."""
        return self._df.is_cached()

    def groupBy(self, *cols: ColumnsOrNames) -> GroupedData:
        """Groups the DataFrame by ``cols`` (names or Columns) so aggregates can be applied; with no columns the
        whole DataFrame is one group.

        Examples
        --------
        >>> df.groupBy("name").agg(F.avg("age")).orderBy("name").collect()
        [Row(name='Alice', avg(age)=2.0), Row(name='Bob', avg(age)=5.0)]
        """
        flat = _flatten(cols)
        keys = [_named(c) for c in flat]
        grouped = GroupedData(self._df.group_by(keys), self, keys)
        grouped._key_cols = tuple(Column(_named(k), k) if isinstance(k, str) else k for k in flat)
        return grouped

    def mapInPandas(self, func: Any, schema: Any, barrier: bool = False, profile: Any = None) -> DataFrame:
        """Maps an iterator of batches of this frame using a Python native function that takes and outputs
        ``pandas.DataFrame`` iterators (``pyspark/sql/pandas/map_ops.py`` 4.2.1 ``mapInPandas``)."""
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        return self._map_in_python(
            pandas_udf(func, returnType=schema, functionType=PythonEvalType.SQL_MAP_PANDAS_ITER_UDF),
            barrier,
            profile,
        )

    def mapInArrow(self, func: Any, schema: Any, barrier: bool = False, profile: Any = None) -> DataFrame:
        """As :meth:`mapInPandas`, over iterators of ``pyarrow.RecordBatch`` (``map_ops.py`` ``mapInArrow``)."""
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        return self._map_in_python(
            pandas_udf(func, returnType=schema, functionType=PythonEvalType.SQL_MAP_ARROW_ITER_UDF),
            barrier,
            profile,
        )

    def _map_in_python(self, udf: Any, barrier: bool, profile: Any) -> DataFrame:
        if barrier:
            raise unsupported_feature("barrier execution mode of mapInPandas and mapInArrow")
        if profile is not None:
            raise unsupported_feature("stage-level scheduling resource profiles")
        return DataFrame(self._df.map_in_python(udf._unwrapped._handle, False), self._session)

    def asTable(self) -> Any:
        """This DataFrame as a table argument of a Python table function; refused, as the package has none yet."""
        raise unsupported_feature("DataFrame.asTable (Python table functions)")

    groupby = groupBy

    def agg(self, *exprs: Column) -> DataFrame:
        """Aggregates the whole DataFrame as one group (shorthand for ``df.groupBy().agg(...)``).

        Examples
        --------
        >>> df.agg(F.max("age")).collect()
        [Row(max(age)=5)]
        """
        return self.groupBy().agg(*exprs)

    def join(
        self,
        other: DataFrame,
        on: str | list[str] | Column | list[Column] | None = None,
        how: str | None = None,
    ) -> DataFrame:
        """Joins this DataFrame with ``other`` on ``on`` (a column name, a list of names or a condition) using the
        join type ``how`` (``inner`` by default).

        Examples
        --------
        >>> other = spark.createDataFrame([("Alice", "NL")], ["name", "country"])
        >>> df.join(other, on="name", how="left").orderBy("name").collect()
        [Row(name='Alice', age=2, country='NL'), Row(name='Bob', age=5, country=None)]
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        kind = _HOW.get((how or "inner").lower())
        if kind is None:
            raise PySparkValueError(
                errorClass="VALUE_NOT_ALLOWED",
                messageParameters={"arg_name": "how", "allowed_values": ", ".join(sorted(_HOW))},
            )
        if on is not None and kind == "cross":
            kind = "inner"  # Spark: a cross join with a condition is an inner join
        if on is None:
            if kind not in ("inner", "cross"):
                raise PySparkValueError("a join without a condition must be inner or cross")
            return self._new(self._df.join(other._df, how="cross"))
        items = list(on) if isinstance(on, list | tuple) else [on]
        if all(isinstance(i, str) for i in items):
            return self._new(self._df.join(other._df, using=cast("list[str]", items), how=kind))
        if all(isinstance(i, Column) for i in items):
            condition: Column = reduce(lambda a, b: a & b, cast("list[Column]", items))
            return self._new(self._df.join(other._df, on=condition._c, how=kind))
        raise PySparkTypeError(
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "arg_name": "on",
                "expected_type": "str, Column or a list of one kind",
                "arg_type": "mixed list",
            },
        )

    def lateralJoin(self, other: DataFrame, on: Column | None = None, how: str | None = None) -> DataFrame:
        """Joins each row with the rows ``other`` gives for it; ``other`` reads this DataFrame's columns through
        :meth:`Column.outer`. ``how`` is ``inner`` (the default), ``cross`` or ``left_outer``.

        Examples
        --------
        >>> from krishiv.sql import functions as F
        >>> older = spark.range(1).select((F.col("age").outer() + 1).alias("next_age"))
        >>> df.lateralJoin(older).select("name", "next_age").orderBy("name").collect()
        [Row(name='Alice', next_age=3), Row(name='Bob', next_age=6)]
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        if on is not None and not isinstance(on, Column):
            raise not_expected_type("on", "Column", on)
        kind = "inner" if how is None else how.lower().replace("_", "")
        if kind not in ("inner", "cross", "left", "leftouter"):
            raise AnalysisException(
                errorClass="UNSUPPORTED_JOIN_TYPE",
                messageParameters={
                    "typ": cast("str", how),
                    "supported": "'inner', 'leftouter', 'left', 'left_outer', 'cross'",
                },
            )
        condition = None if on is None else on._c
        return self._new(self._df.lateral_join(other._df, condition, outer=kind.startswith("left")))

    def nearestByJoin(
        self,
        other: DataFrame,
        rankingExpression: Column,
        numResults: int,
        mode: str,
        direction: str,
        *,
        joinType: str = "inner",
    ) -> DataFrame:
        """Joins each row with the ``numResults`` rows of ``other`` (1 to 100,000) nearest to it by
        ``rankingExpression``. ``direction`` is ``similarity`` (the largest value is the nearest) or ``distance`` (the
        smallest is); ``mode`` is ``exact`` or ``approx``, and both give the exact result; ``joinType`` is ``inner`` or
        ``leftouter``, which keeps the rows without a match.

        Examples
        --------
        >>> from krishiv.sql import functions as F
        >>> sizes = spark.createDataFrame([("S", 1), ("M", 4), ("L", 9)], ["size", "fits"])
        >>> near = df.nearestByJoin(sizes, F.abs(df.age - sizes.fits), 1, "exact", "distance")
        >>> near.select("name", "size").orderBy("name").collect()
        [Row(name='Alice', size='S'), Row(name='Bob', size='M')]
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        if not isinstance(rankingExpression, Column):
            raise not_expected_type("rankingExpression", "Column", rankingExpression)
        return self._new(
            self._df.nearest_by_join(other._df, rankingExpression._c, int(numResults), mode, direction, joinType)
        )

    def zip(self, other: DataFrame) -> DataFrame:
        """The columns of this DataFrame beside those of ``other``, row by row (PySpark 4.3). Both must select from the
        same DataFrame.

        Examples
        --------
        >>> df.select("name").zip(df.select("age")).orderBy("name").collect()
        [Row(name='Alice', age=2), Row(name='Bob', age=5)]
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.zip(other._df))

    def scalar(self) -> Column:
        """This DataFrame of one column as a value: ``NULL`` without a row, an error with more than one. It may
        read the columns of the DataFrame it is used in through :meth:`Column.outer`.

        Examples
        --------
        >>> from krishiv.sql import functions as F
        >>> df.where(F.col("age") == df.select(F.max("age")).scalar()).collect()
        [Row(age=5, name='Bob')]
        """
        return Column(self._df.scalar())

    def exists(self) -> Column:
        """Whether this DataFrame has a row, as a condition. It may read the columns of the DataFrame it is used in
        through :meth:`Column.outer`.

        Examples
        --------
        >>> from krishiv.sql import functions as F
        >>> named = spark.createDataFrame([("Bob",)], ["who"]).where(F.col("who") == F.col("name").outer())
        >>> df.where(named.exists()).collect()
        [Row(age=5, name='Bob')]
        """
        return Column(self._df.exists())

    def crossJoin(self, other: DataFrame) -> DataFrame:
        """The Cartesian product of this DataFrame and ``other``."""
        return self.join(other, how="cross")

    def orderBy(self, *cols: ColumnsOrNames, ascending: bool | list[bool] = True) -> DataFrame:
        """Sorts by ``cols`` (names or Columns); ``ascending`` is a bool or one bool per column.

        Examples
        --------
        >>> df.orderBy(F.col("age").desc()).collect()
        [Row(age=5, name='Bob'), Row(age=2, name='Alice')]
        """
        keys = _flatten(cols)
        orders = ascending if isinstance(ascending, list) else [ascending] * len(keys)
        if len(orders) != len(keys):
            raise PySparkValueError("ascending must have one value per sort column")
        ordered = [
            _named(k) if asc else _named(k).sort_order(False, False) for k, asc in zip(keys, orders, strict=True)
        ]
        return self._new(self._df.order_by(ordered))

    sort = orderBy

    def observe(self, observation: Observation | str, *exprs: Column) -> DataFrame:
        """Observes named metrics (aggregate expressions) of this DataFrame as the first action runs
        (``DataFrame.observe``). With an :class:`~krishiv.sql.Observation` they are read from
        ``observation.get``; with a name only, the metrics are computed with the query."""
        if not isinstance(observation, Observation | str):
            raise not_expected_type("observation", "Observation or str", observation)
        if len(exprs) == 0:
            raise PySparkValueError(errorClass="CANNOT_BE_EMPTY", messageParameters={"item": "exprs"})
        if not all(isinstance(c, Column) for c in exprs):
            raise PySparkTypeError(
                errorClass="NOT_LIST_OF_COLUMN", messageParameters={"arg_name": "exprs", "arg_type": "tuple"}
            )
        try:
            if isinstance(observation, Observation) and _STREAMS_READ.is_set() and self.isStreaming:
                raise IllegalArgumentException(_OBSERVATION_ON_STREAM)
            if isinstance(observation, str):
                # The engine's analysis refuses an empty name (INVALID_OBSERVED_METRICS.MISSING_NAME, as
                # classic Spark's string form does), so no client-side check here.
                named = Observation.__new__(Observation)
                named._native = _native.Observation(observation)
                observation = named
            return self._new(self._df.observe(observation._native, [c._c for c in exprs]))
        except PySparkException as e:
            raise _pyspark_error(e) from e

    def limit(self, num: int) -> DataFrame:
        """Keeps the first ``num`` rows."""
        if not isinstance(num, int):
            raise not_expected_type("num", "int", num)
        return self._new(self._df.limit(num))

    def offset(self, num: int) -> DataFrame:
        """Returns a new :class:`DataFrame` by skipping the first ``n`` rows.

        Parameters
        ----------
        num : int
            Number of records to skip.

        Returns
        -------
        :class:`DataFrame`
            Subset of the records

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])
        >>> df.offset(1).show()
        +---+-----+
        |age| name|
        +---+-----+
        | 23|Alice|
        | 16|  Bob|
        +---+-----+
        >>> df.offset(10).show()
        +---+----+
        |age|name|
        +---+----+
        +---+----+
        """
        if not isinstance(num, int):
            raise not_expected_type("num", "int", num)
        return self._new(self._df.offset(num))

    def distinct(self) -> DataFrame:
        """Returns a new :class:`DataFrame` containing the distinct rows in this :class:`DataFrame`.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with distinct records.

        See Also
        --------
        DataFrame.dropDuplicates : Remove duplicate rows from this DataFrame.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (23, "Alice")], ["age", "name"])
        >>> df.distinct().sort("age").show()
        +---+-----+
        |age| name|
        +---+-----+
        | 14|  Tom|
        | 23|Alice|
        +---+-----+

        >>> df.distinct().count()
        2
        """
        return self._new(self._df.distinct())

    def dropDuplicates(self, subset: list[str] | tuple[str, ...] | None = None) -> DataFrame:
        """Return a new :class:`DataFrame` with duplicate rows removed,
        optionally only considering certain columns.

        :func:`drop_duplicates` is an alias for :func:`dropDuplicates`.

        Parameters
        ----------
        subset : list of column names, optional
            List of columns to use for duplicate comparison (default All columns).

        Returns
        -------
        :class:`DataFrame`
            DataFrame without duplicates.

        Examples
        --------
        >>> from krishiv.sql import Row
        >>> df = spark.createDataFrame([
        ...     Row(name='Alice', age=5, height=80),
        ...     Row(name='Alice', age=5, height=80),
        ...     Row(name='Alice', age=10, height=80),
        ... ])

        Deduplicate the same rows.

        >>> df.dropDuplicates().sort("age").show()
        +-----+---+------+
        | name|age|height|
        +-----+---+------+
        |Alice|  5|    80|
        |Alice| 10|    80|
        +-----+---+------+

        Deduplicate values on 'name' and 'height' columns.

        >>> df.dropDuplicates(['name', 'height']).sort("age").show()
        +-----+---+------+
        | name|age|height|
        +-----+---+------+
        |Alice|  5|    80|
        +-----+---+------+
        """
        if subset is None:
            return self._new(self._df.distinct())
        keys = _subset_names(subset)
        if not keys and not self.isStreaming:
            # No key: every row is in one group, of which one row stays. Spark starts a stream like this and fails its
            # first batch.
            return self.limit(1)
        return self._new(self._df.drop_duplicates(keys))

    drop_duplicates = dropDuplicates

    def dropDuplicatesWithinWatermark(self, subset: list[str] | tuple[str, ...] | None = None) -> DataFrame:
        """Return a new streaming :class:`DataFrame` with duplicate rows removed,
        optionally only considering certain columns, within the watermark.

        A row is a duplicate when a row with the same key arrived before it and the
        watermark has not passed the first row's event time by the watermark's delay.
        Rows that are later than the watermark are dropped. The :class:`DataFrame` must
        be a stream with :func:`withWatermark`; a batch :class:`DataFrame` is refused.

        Parameters
        ----------
        subset : list of column names, optional
            List of columns to use for duplicate comparison (default All columns).

        Returns
        -------
        :class:`DataFrame`
            DataFrame without duplicates.

        Examples
        --------
        >>> df = spark.readStream.format("rate").load()
        >>> df = df.withWatermark("timestamp", "10 minutes")
        >>> df.dropDuplicatesWithinWatermark(["value"]).isStreaming  # doctest: +SKIP
        True
        """
        # An empty list is not None: Spark starts such a query and fails its first batch.
        keys = None if subset is None else _subset_names(subset)
        return self._new(self._df.drop_duplicates_within_watermark(keys))

    def drop(self, *cols: ColumnOrName) -> DataFrame:
        """Returns a new :class:`DataFrame` without specified columns.
        This is a no-op if the schema doesn't contain the given column name(s).

        Parameters
        ----------
        cols: str or :class:`Column`
            A name of the column, or the :class:`Column` to be dropped.

        Returns
        -------
        :class:`DataFrame`
            A new :class:`DataFrame` without the specified columns.

        Notes
        -----
        - When an input is a column name, it is treated literally without further interpretation.
          Otherwise, it will try to match the equivalent expression.
          So dropping a column by its name `drop(colName)` has a different semantic
          with directly dropping the column `drop(col(colName))`.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])
        >>> df.drop('age').show()
        +-----+
        | name|
        +-----+
        |  Tom|
        |Alice|
        |  Bob|
        +-----+

        >>> df.drop(df.age).show()
        +-----+
        | name|
        +-----+
        |  Tom|
        |Alice|
        |  Bob|
        +-----+
        """
        names: list[str] = []
        exprs: list[Column] = []
        for c in cols:
            if isinstance(c, str):
                names.append(c)
            elif isinstance(c, Column):
                exprs.append(c)
            else:
                raise not_expected_type("col", "Column or str", c)
        case_sensitive = _case_sensitive(self._session)
        doomed = {c for c in self.columns if any(_same(c, n, case_sensitive) for n in names)}
        for e in exprs:
            try:
                hits = self.select(e).columns
            except Exception as err:
                get_condition = getattr(err, "getCondition", None)
                condition = get_condition() if callable(get_condition) else None
                if isinstance(condition, str) and condition.startswith("UNRESOLVED"):
                    continue  # a column that resolves to nothing drops nothing, as Spark
                raise
            # Matched by output name: an aliased expression resolving to a same-named column
            # drops it, where Spark's expression-identity check would not.
            doomed.update(h for h in hits if h in self.columns)
        if not doomed:
            return self._new(self._df)
        columns = self.columns
        if _has_duplicates(columns, case_sensitive):
            # A name select would be ambiguous: give every column a unique name by
            # position, keep the survivors, and restore their names.
            staged = self.toDF(*[f"_{i}" for i in range(len(columns))])
            kept = [i for i, c in enumerate(columns) if c not in doomed]
            return staged.select([_quoted(f"_{i}") for i in kept]).toDF(*[columns[i] for i in kept])
        return self.select([_quoted(c) for c in columns if c not in doomed])

    def withColumnRenamed(self, existing: str, new: str) -> DataFrame:
        """Returns a new :class:`DataFrame` by renaming an existing column.
        This is a no-op if the schema doesn't contain the given column name.

        Parameters
        ----------
        existing : str
            The name of the existing column to be renamed.
        new : str
            The new name to be assigned to the column.

        Returns
        -------
        :class:`DataFrame`
            A new DataFrame with renamed column.

        See Also
        --------
        DataFrame.withColumnsRenamed

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])

        Rename a single column

        >>> df.withColumnRenamed("age", "age2").show()
        +----+-----+
        |age2| name|
        +----+-----+
        |   2|Alice|
        |   5|  Bob|
        +----+-----+

        Rename a column that does not exist (no-op)

        >>> df.withColumnRenamed("non_existing", "new_name").show()
        +---+-----+
        |age| name|
        +---+-----+
        |  2|Alice|
        |  5|  Bob|
        +---+-----+
        """
        return self.withColumnsRenamed({existing: new})

    def withColumnsRenamed(self, colsMap: dict[str, str]) -> DataFrame:
        """Returns a new :class:`DataFrame` by renaming multiple columns.
        This is a no-op if the schema doesn't contain the given column names.

        Parameters
        ----------
        colsMap : dict
            A dict of existing column names and corresponding desired column names.
            Currently, only a single map is supported.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with renamed columns.

        See Also
        --------
        DataFrame.withColumnRenamed

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])

        Rename a single column

        >>> df.withColumnsRenamed({"age": "age2"}).show()
        +----+-----+
        |age2| name|
        +----+-----+
        |   2|Alice|
        |   5|  Bob|
        +----+-----+

        Rename multiple columns

        >>> df.withColumnsRenamed({"age": "age2", "name": "name2"}).show()
        +----+-----+
        |age2|name2|
        +----+-----+
        |   2|Alice|
        |   5|  Bob|
        +----+-----+

        Rename non-existing column (no-op)

        >>> df.withColumnsRenamed({"non_existing": "new_name"}).show()
        +---+-----+
        |age| name|
        +---+-----+
        |  2|Alice|
        |  5|  Bob|
        +---+-----+

        Rename with an empty dictionary (no-op)

        >>> df.withColumnsRenamed({}).show()
        +---+-----+
        |age| name|
        +---+-----+
        |  2|Alice|
        |  5|  Bob|
        +---+-----+
        """
        if not isinstance(colsMap, dict):
            raise not_expected_type("colsMap", "dict", colsMap)
        for k, v in colsMap.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise not_expected_type("colsMap", "dict[str, str]", colsMap)
        case_sensitive = _case_sensitive(self._session)
        if not colsMap or not any(_same(c, k, case_sensitive) for c in self.columns for k in colsMap):
            return self._new(self._df)

        def renamed(c: str) -> str:
            for k, v in colsMap.items():
                if _same(c, k, case_sensitive):
                    return v
            return c

        if _has_duplicates(self.columns, case_sensitive):
            # A name select would be ambiguous: rename by position.
            return self.toDF(*[renamed(c) for c in self.columns])
        return self.select([_quoted(c).alias(renamed(c)) for c in self.columns])

    def union(self, other: DataFrame) -> DataFrame:
        """Return a new :class:`DataFrame` containing the union of rows in this and another
        :class:`DataFrame`.

        Parameters
        ----------
        other : :class:`DataFrame`
            Another :class:`DataFrame` that needs to be unioned.

        Returns
        -------
        :class:`DataFrame`
            A new :class:`DataFrame` containing the combined rows with corresponding columns.

        See Also
        --------
        DataFrame.unionAll

        Notes
        -----
        This method performs a SQL-style set union of the rows from both `DataFrame` objects,
        with no automatic deduplication of elements.

        Use the `distinct()` method to perform deduplication of rows.

        The method resolves columns by position (not by name), following the standard behavior
        in SQL.

        Examples
        --------
        >>> df1 = spark.createDataFrame([(1, 'A'), (2, 'B')], ['id', 'value'])
        >>> df2 = spark.createDataFrame([(3, 'C'), (4, 'D')], ['id', 'value'])
        >>> df3 = df1.union(df2)
        >>> df3.sort("id").show()
        +---+-----+
        | id|value|
        +---+-----+
        |  1|    A|
        |  2|    B|
        |  3|    C|
        |  4|    D|
        +---+-----+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.union(other._df))

    def unionAll(self, other: DataFrame) -> DataFrame:
        """:func:`unionAll` is an alias for :func:`union`."""
        return self.union(other)

    def unionByName(self, other: DataFrame, allowMissingColumns: bool = False) -> DataFrame:
        """Returns a new :class:`DataFrame` containing union of rows in this and another
        :class:`DataFrame`.

        This method performs a union operation on both input DataFrames, resolving columns by
        name (rather than position). When `allowMissingColumns` is True, missing columns will
        be filled with null.

        Parameters
        ----------
        other : :class:`DataFrame`
            Another :class:`DataFrame` that needs to be combined.
        allowMissingColumns : bool, optional, default False
           Specify whether to allow missing columns.

        Returns
        -------
        :class:`DataFrame`
            A new :class:`DataFrame` containing the combined rows with corresponding
            columns of the two given DataFrames.

        Examples
        --------
        >>> df1 = spark.createDataFrame([[1, 2, 3]], ["col0", "col1", "col2"])
        >>> df2 = spark.createDataFrame([[4, 5, 6]], ["col1", "col2", "col0"])
        >>> df1.unionByName(df2).show()
        +----+----+----+
        |col0|col1|col2|
        +----+----+----+
        |   1|   2|   3|
        |   6|   4|   5|
        +----+----+----+

        >>> df1 = spark.createDataFrame([[1, 2, 3]], ["col0", "col1", "col2"])
        >>> df2 = spark.createDataFrame([[4, 5, 6]], ["col1", "col2", "col3"])
        >>> df1.unionByName(df2, allowMissingColumns=True).show()
        +----+----+----+----+
        |col0|col1|col2|col3|
        +----+----+----+----+
        |   1|   2|   3|NULL|
        |NULL|   4|   5|   6|
        +----+----+----+----+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.union_by_name(other._df, allowMissingColumns))

    def intersect(self, other: DataFrame) -> DataFrame:
        """Return a new :class:`DataFrame` containing rows only in
        both this :class:`DataFrame` and another :class:`DataFrame`.
        Note that any duplicates are removed. To preserve duplicates
        use :func:`intersectAll`.

        Parameters
        ----------
        other : :class:`DataFrame`
            Another :class:`DataFrame` that needs to be combined.

        Returns
        -------
        :class:`DataFrame`
            Combined DataFrame.

        Notes
        -----
        This is equivalent to `INTERSECT` in SQL.

        Examples
        --------
        >>> df1 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3), ("c", 4)], ["C1", "C2"])
        >>> df2 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3)], ["C1", "C2"])
        >>> df1.intersect(df2).sort("C1", "C2").show()
        +---+---+
        | C1| C2|
        +---+---+
        |  a|  1|
        |  b|  3|
        +---+---+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.intersect(other._df))

    def intersectAll(self, other: DataFrame) -> DataFrame:
        """Return a new :class:`DataFrame` containing rows in both this :class:`DataFrame`
        and another :class:`DataFrame` while preserving duplicates.

        This is equivalent to `INTERSECT ALL` in SQL. As standard in SQL, this function
        resolves columns by position (not by name).

        Returns
        -------
        :class:`DataFrame`
            Combined DataFrame.

        Examples
        --------
        >>> df1 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3), ("c", 4)], ["C1", "C2"])
        >>> df2 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3)], ["C1", "C2"])
        >>> df1.intersectAll(df2).sort("C1", "C2").show()
        +---+---+
        | C1| C2|
        +---+---+
        |  a|  1|
        |  a|  1|
        |  b|  3|
        +---+---+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.intersect_all(other._df))

    def exceptAll(self, other: DataFrame) -> DataFrame:
        """Return a new :class:`DataFrame` containing rows in this :class:`DataFrame` but
        not in another :class:`DataFrame` while preserving duplicates.

        This is equivalent to `EXCEPT ALL` in SQL.
        As standard in SQL, this function resolves columns by position (not by name).

        Parameters
        ----------
        other : :class:`DataFrame`
            The other :class:`DataFrame` to compare to.

        Returns
        -------
        :class:`DataFrame`

        See Also
        --------
        DataFrame.subtract : Similar to `exceptAll`, but eliminates duplicates.

        Examples
        --------
        >>> df1 = spark.createDataFrame(
        ...         [("a", 1), ("a", 1), ("a", 1), ("a", 2), ("b",  3), ("c", 4)], ["C1", "C2"])
        >>> df2 = spark.createDataFrame([("a", 1), ("b", 3)], ["C1", "C2"])
        >>> df1.exceptAll(df2).sort("C1", "C2").show()
        +---+---+
        | C1| C2|
        +---+---+
        |  a|  1|
        |  a|  1|
        |  a|  2|
        |  c|  4|
        +---+---+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.except_all(other._df))

    def subtract(self, other: DataFrame) -> DataFrame:
        """Return a new :class:`DataFrame` containing rows in this :class:`DataFrame`
        but not in another :class:`DataFrame`.

        Parameters
        ----------
        other : :class:`DataFrame`
            Another :class:`DataFrame` that needs to be subtracted.

        Returns
        -------
        :class:`DataFrame`
            Subtracted DataFrame.

        Notes
        -----
        This is equivalent to `EXCEPT DISTINCT` in SQL.

        See Also
        --------
        DataFrame.exceptAll : Similar to `subtract`, but preserves duplicates.

        Examples
        --------
        >>> df1 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3), ("c", 4)], ["C1", "C2"])
        >>> df2 = spark.createDataFrame([("a", 1), ("a", 1), ("b", 3)], ["C1", "C2"])
        >>> df1.subtract(df2).sort("C1", "C2").show()
        +---+---+
        | C1| C2|
        +---+---+
        |  c|  4|
        +---+---+
        """
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._new(self._df.subtract(other._df))

    def sample(
        self,
        withReplacement: bool | float | None = None,
        fraction: float | None = None,
        seed: int | None = None,
    ) -> DataFrame:
        """Returns a sampled subset of this :class:`DataFrame`.

        Parameters
        ----------
        withReplacement : bool, optional
            Sample with replacement or not (default ``False``). Sampling with replacement is not
            supported: it fails with ``KRISHIV_UNSUPPORTED_FEATURE``.
        fraction : float, optional
            Fraction of rows to generate, range [0.0, 1.0].
        seed : int, optional
            Seed for sampling (default a random seed).

        Returns
        -------
        :class:`DataFrame`
            Sampled rows from given DataFrame.

        Notes
        -----
        This is not guaranteed to provide exactly the fraction specified of the total
        count of the given :class:`DataFrame`.

        `fraction` is required and, `withReplacement` and `seed` are optional.

        Each row draws one number from Spark's ``XORShiftRandom`` stream (``rand(seed)``) and is kept when
        it is below ``fraction``, so on one partition the rows are the ones Spark keeps for the same seed. An
        explicit ``seed`` is always honoured, also in ``df.sample(0.3, seed=1)``, where PySpark (4.2.0) drops
        it and samples at random. The result depends on the order of the rows and on how they are partitioned.

        Examples
        --------
        >>> df = spark.range(20)
        >>> df.sample(0.3, 1).count()
        7
        """
        if isinstance(withReplacement, bool) and isinstance(fraction, float):
            replace, frac, sampled_seed = withReplacement, fraction, seed
        elif withReplacement is None and isinstance(fraction, float):
            replace, frac, sampled_seed = False, fraction, seed
        elif isinstance(withReplacement, float):
            # ``sample(0.3, 1)``: the seed is the second positional argument, or the keyword.
            replace, frac, sampled_seed = False, float(withReplacement), seed if fraction is None else int(fraction)
        else:
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "expected_type": "bool, float or int",
                    "arg_name": "withReplacement (optional), fraction (required) and seed (optional)",
                    "arg_type": ", ".join(type(a).__name__ for a in (withReplacement, fraction, seed)),
                },
            )
        sampled = int(sampled_seed) if sampled_seed is not None else random.randint(0, sys.maxsize)
        return _stats.sample(self, replace, frac, sampled)

    def randomSplit(self, weights: list[float], seed: int | None = None) -> list[DataFrame]:
        """Randomly splits this :class:`DataFrame` with the provided weights.

        Parameters
        ----------
        weights : list
            list of doubles as weights with which to split the :class:`DataFrame`.
            Weights will be normalized if they don't sum up to 1.0.
        seed : int, optional
            The seed for sampling.

        Notes
        -----
        The rows are ordered by every sortable column first, so a split does not depend on the order of the
        input; each split is the rows whose draw of ``rand(seed)`` falls in its slice of the weights, so the
        splits are disjoint and together are the input.

        Examples
        --------
        >>> df = spark.range(20)
        >>> splits = df.randomSplit([1.0, 2.0, 3.0], 11)
        >>> [s.count() for s in splits]
        [6, 5, 9]
        """
        for w in weights:
            if w < 0.0:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_POSITIVE", messageParameters={"arg_name": "weights", "arg_value": str(w)}
                )
        chosen = int(seed) if seed is not None else random.randint(0, sys.maxsize)
        return _stats.random_split(self, [float(w) for w in weights], chosen)

    @property
    def na(self) -> DataFrameNaFunctions:
        """Functionality for working with missing data (:class:`DataFrameNaFunctions`)."""
        return DataFrameNaFunctions(self)

    @property
    def stat(self) -> DataFrameStatFunctions:
        """Functionality for statistic functions (:class:`DataFrameStatFunctions`)."""
        return DataFrameStatFunctions(self)

    @property
    def plot(self) -> PySparkPlotAccessor:
        """Plotting (:class:`PySparkPlotAccessor`): ``df.plot(kind="line", ...)`` or ``df.plot.line(...)``.

        Returns plotly figures; needs ``plotly`` and ``pandas`` (``krishiv[plotly]``).
        """
        from krishiv.sql.plot import PySparkPlotAccessor

        return PySparkPlotAccessor(self)

    def dropna(
        self,
        how: str | None = "any",
        thresh: int | None = None,
        subset: str | tuple[str, ...] | list[str] | None = None,
    ) -> DataFrame:
        """Returns a new :class:`DataFrame` omitting rows with null or NaN values.
        :func:`DataFrame.dropna` and :func:`DataFrameNaFunctions.drop` are
        aliases of each other.

        Parameters
        ----------
        how : str, optional, the values that can be 'any' or 'all', default 'any'.
            If 'any', drop a row if it contains any nulls.
            If 'all', drop a row only if all its values are null.
        thresh: int, optional, default None.
            If specified, drop rows that have less than `thresh` non-null values.
            This overwrites the `how` parameter.
        subset : str, tuple or list, optional
            optional list of column names to consider.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with null only rows excluded.

        Examples
        --------
        >>> from krishiv.sql import Row
        >>> df = spark.createDataFrame([
        ...     Row(age=10, height=80.0, name="Alice"),
        ...     Row(age=5, height=float("nan"), name="Bob"),
        ...     Row(age=None, height=None, name="Tom"),
        ...     Row(age=None, height=float("nan"), name=None),
        ... ])

        Example 1: Drop the row if it contains any null or NaN.

        >>> df.na.drop().show()
        +---+------+-----+
        |age|height| name|
        +---+------+-----+
        | 10|  80.0|Alice|
        +---+------+-----+

        Example 2: Drop the row only if all its values are null or NaN.

        >>> df.na.drop(how='all').show()
        +----+------+-----+
        | age|height| name|
        +----+------+-----+
        |  10|  80.0|Alice|
        |   5|   NaN|  Bob|
        |NULL|  NULL|  Tom|
        +----+------+-----+

        Example 3: Drop rows that have less than `thresh` non-null and non-NaN values.

        >>> df.na.drop(thresh=2).show()
        +---+------+-----+
        |age|height| name|
        +---+------+-----+
        | 10|  80.0|Alice|
        |  5|   NaN|  Bob|
        +---+------+-----+

        Example 4: Drop rows with null and NaN values in the specified columns.

        >>> df.na.drop(subset=['age', 'name']).show()
        +---+------+-----+
        |age|height| name|
        +---+------+-----+
        | 10|  80.0|Alice|
        |  5|   NaN|  Bob|
        +---+------+-----+
        """
        return self.na.drop(how, thresh, subset)

    def fillna(
        self,
        value: float | str | bool | dict[str, Any],
        subset: str | tuple[str, ...] | list[str] | None = None,
    ) -> DataFrame:
        """Returns a new :class:`DataFrame` which null values are filled with new value.
        :func:`DataFrame.fillna` and :func:`DataFrameNaFunctions.fill` are
        aliases of each other.

        Parameters
        ----------
        value : int, float, string, bool or dict, the value to replace null values with.
            If the value is a dict, then `subset` is ignored and `value` must be a mapping
            from column name (string) to replacement value. The replacement value must be
            an int, float, boolean, or string.
        subset : str, tuple or list, optional
            optional list of column names to consider.
            Columns specified in subset that do not have matching data types are ignored.
            For example, if `value` is a string, and subset contains a non-string column,
            then the non-string column is simply ignored.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with replaced null values.

        .. note:: The string examples need string columns the engine can compare with
            a string literal (Arrow ``string_view``); ``Utf8`` columns built from
            Python rows do not match yet.

        Examples
        --------
        >>> df = spark.createDataFrame([
        ...     (10, 80.5, "Alice", None),
        ...     (5, None, "Bob", None),
        ...     (None, None, "Tom", None),
        ...     (None, None, None, True)],
        ...     schema=["age", "height", "name", "bool"])

        Example 1: Fill all null values with 50 for numeric columns.

        >>> df.na.fill(50).show()
        +---+------+-----+----+
        |age|height| name|bool|
        +---+------+-----+----+
        | 10|  80.5|Alice|NULL|
        |  5|  50.0|  Bob|NULL|
        | 50|  50.0|  Tom|NULL|
        | 50|  50.0| NULL|true|
        +---+------+-----+----+

        Example 2: Fill all null values with ``False`` for boolean columns.

        >>> df.na.fill(False).show()
        +----+------+-----+-----+
        | age|height| name| bool|
        +----+------+-----+-----+
        |  10|  80.5|Alice|false|
        |   5|  NULL|  Bob|false|
        |NULL|  NULL|  Tom|false|
        |NULL|  NULL| NULL| true|
        +----+------+-----+-----+

        Example 3: Fill all null values with to 50 and "unknown" for
            'age' and 'name' column respectively.

        >>> df.na.fill({'age': 50, 'name': 'unknown'}).show()
        +---+------+-------+----+
        |age|height|   name|bool|
        +---+------+-------+----+
        | 10|  80.5|  Alice|NULL|
        |  5|  NULL|    Bob|NULL|
        | 50|  NULL|    Tom|NULL|
        | 50|  NULL|unknown|true|
        +---+------+-------+----+

        Example 4: Fill all null values with "Spark" for 'name' column.

        >>> df.na.fill(value = 'Spark', subset = 'name').show()
        +----+------+-----+----+
        | age|height| name|bool|
        +----+------+-----+----+
        |  10|  80.5|Alice|NULL|
        |   5|  NULL|  Bob|NULL|
        |NULL|  NULL|  Tom|NULL|
        |NULL|  NULL|Spark|true|
        +----+------+-----+----+
        """
        return self.na.fill(value, subset)

    def replace(
        self,
        to_replace: Any,
        value: Any = _NO_VALUE,
        subset: str | tuple[str, ...] | list[str] | None = None,
    ) -> DataFrame:
        """Returns a new :class:`DataFrame` replacing a value with another value.
        :func:`DataFrame.replace` and :func:`DataFrameNaFunctions.replace` are
        aliases of each other.
        Values to_replace and value must have the same type and can only be numerics, booleans,
        or strings. Value can have None. When replacing, the new value will be cast
        to the type of the existing column.
        For numeric replacements all values to be replaced should have unique
        floating point representation. In case of conflicts (for example with `{42: -1, 42.0: 1}`)
        and arbitrary replacement will be used.

        Parameters
        ----------
        to_replace : bool, int, float, string, list or dict, the value to be replaced.
            If the value is a dict, then `value` is ignored or can be omitted, and `to_replace`
            must be a mapping between a value and a replacement.
        value : bool, int, float, string or None, optional
            The replacement value must be a bool, int, float, string or None. If `value` is a
            list, `value` should be of the same length and type as `to_replace`.
            If `value` is a scalar and `to_replace` is a sequence, then `value` is
            used as a replacement for each item in `to_replace`.
        subset : list, optional
            optional list of column names to consider.
            Columns specified in subset that do not have matching data types are ignored.
            For example, if `value` is a string, and subset contains a non-string column,
            then the non-string column is simply ignored.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with replaced values.

        .. note:: The string examples need string columns the engine can compare with
            a string literal (Arrow ``string_view``); ``Utf8`` columns built from
            Python rows do not match yet.

        Examples
        --------
        >>> df = spark.createDataFrame([
        ...     (10, 80, "Alice"),
        ...     (5, None, "Bob"),
        ...     (None, 10, "Tom"),
        ...     (None, None, None)],
        ...     schema=["age", "height", "name"])

        Example 1: Replace 10 to 20 in all columns.

        >>> df.na.replace(10, 20).show()
        +----+------+-----+
        | age|height| name|
        +----+------+-----+
        |  20|    80|Alice|
        |   5|  NULL|  Bob|
        |NULL|    20|  Tom|
        |NULL|  NULL| NULL|
        +----+------+-----+

        Example 2: Replace 'Alice' to null in all columns.

        >>> df.na.replace('Alice', None).show()
        +----+------+----+
        | age|height|name|
        +----+------+----+
        |  10|    80|NULL|
        |   5|  NULL| Bob|
        |NULL|    10| Tom|
        |NULL|  NULL|NULL|
        +----+------+----+

        Example 3: Replace 'Alice' to 'A', and 'Bob' to 'B' in the 'name' column.

        >>> df.na.replace(['Alice', 'Bob'], ['A', 'B'], 'name').show()
        +----+------+----+
        | age|height|name|
        +----+------+----+
        |  10|    80|   A|
        |   5|  NULL|   B|
        |NULL|    10| Tom|
        |NULL|  NULL|NULL|
        +----+------+----+

        Example 4: Replace 10 to 18 in the 'age' column.

        >>> df.na.replace(10, 18, 'age').show()
        +----+------+-----+
        | age|height| name|
        +----+------+-----+
        |  18|    80|Alice|
        |   5|  NULL|  Bob|
        |NULL|    10|  Tom|
        |NULL|  NULL| NULL|
        +----+------+-----+
        """
        return self.na.replace(to_replace, value, subset)

    def crosstab(self, col1: str, col2: str) -> DataFrame:
        """Computes a pair-wise frequency table of the given columns. Also known as a contingency
        table.
        The first column of each row will be the distinct values of `col1` and the column names
        will be the distinct values of `col2`. The name of the first column will be `$col1_$col2`.
        Pairs that have no occurrences will have zero as their counts.
        :func:`DataFrame.crosstab` and :func:`DataFrameStatFunctions.crosstab` are aliases.

        Parameters
        ----------
        col1 : str
            The name of the first column. Distinct items will make the first item of
            each row.
        col2 : str
            The name of the second column. Distinct items will make the column names
            of the :class:`DataFrame`.

        Returns
        -------
        :class:`DataFrame`
            Frequency matrix of two columns.

        Notes
        -----
        The distinct values of `col2` are read when this is called, to name the columns, as Spark
        does for a pivot; at most ``spark.sql.pivotMaxValues`` (10000) are allowed.

        Examples
        --------
        >>> df = spark.createDataFrame([(1, 11), (1, 11), (3, 10), (4, 8), (4, 8)], ["c1", "c2"])
        >>> df.crosstab("c1", "c2").sort("c1_c2").show()
        +-----+---+---+---+
        |c1_c2| 10| 11|  8|
        +-----+---+---+---+
        |    1|  0|  2|  0|
        |    3|  1|  0|  0|
        |    4|  0|  0|  2|
        +-----+---+---+---+
        """
        return self.stat.crosstab(col1, col2)

    def sampleBy(self, col: ColumnOrName, fractions: dict[Any, float], seed: int | None = None) -> DataFrame:
        """Returns a stratified sample without replacement based on the
        fraction given on each stratum.

        Parameters
        ----------
        col : :class:`Column` or str
            column that defines strata
        fractions : dict
            sampling fraction for each stratum. If a stratum is not
            specified, we treat its fraction as zero.
        seed : int, optional
            random seed

        Returns
        -------
        a new :class:`DataFrame` that represents the stratified sample

        Notes
        -----
        As Spark, each row draws ``rand(seed)`` and is kept when the draw is below its stratum's fraction.
        """
        return self.stat.sampleBy(col, fractions, seed)

    def describe(self, *cols: str | list[str]) -> DataFrame:
        """Computes basic statistics for numeric and string columns: count, mean, stddev, min and max.

        This includes count, mean, stddev, min, and max. If no columns are given, this function computes
        statistics for all numerical or string columns. Other columns are left out.

        Parameters
        ----------
        cols : str, list, optional
             Column name or list of column names to describe by (default All columns).

        Notes
        -----
        The statistics are computed when this is called (one engine aggregate) and the result is a local
        :class:`DataFrame` of strings.
        """
        names = cols[0] if len(cols) == 1 and isinstance(cols[0], list) else cols
        for name in names:
            if not isinstance(name, str):
                raise not_expected_type("cols", "str", name)
        return _stats.describe_frame(self, tuple(cast("tuple[str, ...]", names)))

    def summary(self, *statistics: str | list[str]) -> DataFrame:
        """Computes the given statistics (count, mean, stddev, min, max and percentiles such as
        ``75%``) for numeric and string columns.

        Parameters
        ----------
        statistics : str, optional
             The statistics to calculate (default count, mean, stddev, min, 25%, 50%, 75%, max).
             Also ``count_distinct`` and ``approx_count_distinct``, and any ``<number>%``.

        Notes
        -----
        The statistics are computed when this is called (one engine aggregate) and the result is a local
        :class:`DataFrame` of strings. A percentile is the exact nearest-rank value up to 10000 rows.
        """
        names = statistics[0] if len(statistics) == 1 and isinstance(statistics[0], list) else statistics
        for name in names:
            if not isinstance(name, str):
                raise not_expected_type("statistics", "list[str]", name)
        return _stats.summary_frame(self, tuple(cast("tuple[str, ...]", names)) or _stats.DEFAULT_SUMMARY)

    def corr(self, col1: str, col2: str, method: str | None = None) -> float:
        """The Pearson correlation of two columns as a double value (see :meth:`DataFrameStatFunctions.corr`)."""
        return self.stat.corr(col1, col2, method)

    def cov(self, col1: str, col2: str) -> float:
        """The sample covariance of two columns as a double value."""
        return self.stat.cov(col1, col2)

    def freqItems(self, cols: list[str] | tuple[str, ...], support: float | None = None) -> DataFrame:
        """The frequent items of columns, possibly with false positives (see
        :meth:`DataFrameStatFunctions.freqItems`)."""
        return self.stat.freqItems(cols, support)

    def approxQuantile(
        self,
        col: str | list[str] | tuple[str, ...],
        probabilities: list[float] | tuple[float, ...],
        relativeError: float,
    ) -> list[Any]:
        """The approximate quantiles of numeric columns (see :meth:`DataFrameStatFunctions.approxQuantile`)."""
        return self.stat.approxQuantile(col, probabilities, relativeError)

    def repartition(self, numPartitions: int | ColumnOrName, *cols: ColumnOrName) -> DataFrame:
        """Returns a new :class:`DataFrame` partitioned by the given partitioning expressions.

        .. note:: Embedded Krishiv runs on one node: the rows never change and
            ``spark_partition_id`` is not available. One partition shapes a write (one output
            file); other counts and the columns are accepted and set nothing, but a later
            ``repartition`` ends an earlier request for one partition.

        Parameters
        ----------
        numPartitions : int
            can be an int to specify the target number of partitions or a Column.
            If it is a Column, it will be used as the first partitioning column. If not specified,
            the default number of partitions is used.
        cols : str or :class:`Column`
            partitioning columns.

        Returns
        -------
        :class:`DataFrame`
            Repartitioned DataFrame.
        """
        if isinstance(numPartitions, int):
            targets: tuple[ColumnOrName, ...] = cols
        elif isinstance(numPartitions, str | Column):
            targets = (numPartitions, *cols)
        else:
            raise not_expected_type("numPartitions", "Column or str", numPartitions)
        for c in targets:
            if not isinstance(c, str | Column):
                raise not_expected_type("cols", "Column or str", c)
        if isinstance(numPartitions, int):
            _check_partitions(numPartitions)
            return self.hint("REPARTITION", int(numPartitions))
        # By columns only: no count, so the output is no longer asked to be one partition.
        return self.hint("REPARTITION")

    def coalesce(self, numPartitions: int) -> DataFrame:
        """Returns a new :class:`DataFrame` with exactly ``numPartitions`` partitions.

        .. note:: Embedded Krishiv runs on one node: the rows never change. A count of 1
            shapes a write (one output file); other counts are accepted and ignored.

        Parameters
        ----------
        numPartitions : int
            specify the target number of partitions

        Returns
        -------
        :class:`DataFrame`
        """
        if not isinstance(numPartitions, int):
            raise not_expected_type("numPartitions", "int", numPartitions)
        _check_partitions(numPartitions)
        if numPartitions == 1:
            return self.hint("COALESCE", 1)
        return self._new(self._df)

    def hint(self, name: str, *parameters: Any) -> DataFrame:
        """Specifies some hint on the current :class:`DataFrame`.

        Parameters
        ----------
        name : str
            A name of the hint.
        parameters : str, list, float or int
            Optional parameters.

        Returns
        -------
        :class:`DataFrame`
            Hinted DataFrame

        Notes
        -----
        A hint the engine cannot follow (an unknown hint, a hint naming no relation, or a
        partitioning hint other than one partition, which only shapes a write) comes back as
        a warning, as Spark logs it. Use ``explain`` to see the recorded hint.

        No hint changes the rows, except Krishiv's ``approx_nearest``: with it, a
        nearest-neighbour query (``ORDER BY`` a vector distance with a limit) over a table
        with a vector index may return approximate neighbours. An optional parameter is the
        wanted recall, above 0 and at most 1, for example ``df.hint("approx_nearest", 0.95)``.
        """
        params: Sequence[Any] = (
            parameters[0] if len(parameters) == 1 and isinstance(parameters[0], list) else parameters
        )
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        allowed = (str, float, int, Column, list)
        primitives = (str, float, int)
        allowed_repr = ", ".join([t.__name__ for t in allowed[:-1]] + [f"list[{t.__name__}]" for t in primitives])
        converted: list[Any] = []
        for p in params:
            if not isinstance(p, allowed):
                raise PySparkTypeError(
                    errorClass="DISALLOWED_TYPE_FOR_CONTAINER",
                    messageParameters={
                        "arg_name": "parameters",
                        "arg_type": type(params).__name__,
                        "allowed_types": allowed_repr,
                        "item_type": type(p).__name__,
                    },
                )
            if isinstance(p, list):
                if not all(isinstance(e, primitives) for e in p):
                    raise PySparkTypeError(
                        errorClass="DISALLOWED_TYPE_FOR_CONTAINER",
                        messageParameters={
                            "arg_name": "parameters",
                            "arg_type": type(params).__name__,
                            "allowed_types": allowed_repr,
                            "item_type": type(p).__name__ + "[" + type(p[0]).__name__ + "]",
                        },
                    )
                # The engine has no array literal: each element becomes its own parameter.
                converted.extend(_literal(e) for e in p)
            elif isinstance(p, Column):
                converted.append(p._c)
            else:
                converted.append(_literal(p))
        return self._new(self._df.hint(name, converted))

    def unpivot(
        self,
        ids: ColumnOrName | list[ColumnOrName] | tuple[ColumnOrName, ...],
        values: ColumnOrName | list[ColumnOrName] | tuple[ColumnOrName, ...] | None,
        variableColumnName: str,
        valueColumnName: str,
    ) -> DataFrame:
        """Unpivot a DataFrame from wide format to long format, optionally leaving
        identifier columns set.

        Parameters
        ----------
        ids : str, Column, tuple, list
            Column(s) to use as identifiers. Can be a single column or column name,
            or a list or tuple for multiple columns.
        values : str, Column, tuple, list, optional
            Column(s) to unpivot. Can be a single column or column name, or a list or tuple
            for multiple columns. If specified, must not be empty. If not specified, uses all
            columns that are not set as `ids`.
        variableColumnName : str
            Name of the variable column.
        valueColumnName : str
            Name of the value column.

        Returns
        -------
        :class:`DataFrame`
            Unpivoted DataFrame.

        See Also
        --------
        DataFrame.melt

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(1, 11, 1.1), (2, 12, 1.2)],
        ...     ["id", "int", "double"],
        ... )
        >>> df.unpivot("id", ["int", "double"], "var", "val").sort("id", "var").show()
        +---+------+----+
        | id|   var| val|
        +---+------+----+
        |  1|double| 1.1|
        |  1|   int|11.0|
        |  2|double| 1.2|
        |  2|   int|12.0|
        +---+------+----+
        """
        assert ids is not None, "ids must not be None"
        if not isinstance(variableColumnName, str):
            raise not_expected_type("variableColumnName", "str", variableColumnName)
        if not isinstance(valueColumnName, str):
            raise not_expected_type("valueColumnName", "str", valueColumnName)
        id_list = ids if isinstance(ids, list | tuple) else [ids]
        for c in id_list:
            if not isinstance(c, str | Column):
                raise not_expected_type("ids", "Column or str", c)
        id_cols = [_named(c) if isinstance(c, str) else c._c for c in id_list]
        if values is None:
            case_sensitive = _case_sensitive(self._session)
            id_names = {c for c in id_list if isinstance(c, str)}
            for c in id_list:
                if not isinstance(c, str):
                    id_names.update(n for n in self.select(c).columns if n in self.columns)
            pairs = [(c, _quoted(c)._c) for c in self.columns if not any(_same(c, n, case_sensitive) for n in id_names)]
        else:
            value_list = values if isinstance(values, list | tuple) else [values]
            pairs = []
            for c in value_list:
                if isinstance(c, str):
                    pairs.append((c, _named(c)))
                elif isinstance(c, Column):
                    (label,) = self.select(c).columns
                    pairs.append((label, c._c))
                else:
                    raise not_expected_type("values", "Column or str", c)
        return self._new(self._df.unpivot(id_cols, pairs, variableColumnName, valueColumnName))

    def melt(
        self,
        ids: ColumnOrName | list[ColumnOrName] | tuple[ColumnOrName, ...],
        values: ColumnOrName | list[ColumnOrName] | tuple[ColumnOrName, ...] | None,
        variableColumnName: str,
        valueColumnName: str,
    ) -> DataFrame:
        """:func:`melt` is an alias for :func:`unpivot`.

        See Also
        --------
        DataFrame.unpivot
        """
        return self.unpivot(ids, values, variableColumnName, valueColumnName)

    def transform(self, func: Any, *args: Any, **kwargs: Any) -> DataFrame:
        """Returns a new :class:`DataFrame`. Concise syntax for chaining custom transformations.

        Parameters
        ----------
        func : function
            a function that takes and returns a :class:`DataFrame`.
        *args
            Positional arguments to pass to func.
        **kwargs
            Keyword arguments to pass to func.

        Returns
        -------
        :class:`DataFrame`
            Transformed DataFrame.

        Examples
        --------
        >>> from krishiv.sql import functions as F
        >>> df = spark.createDataFrame([(1, 1.0), (2, 2.0)], ["int", "float"])
        >>> def cast_all_to_int(input_df):
        ...     return input_df.select([F.col(c).cast("int") for c in input_df.columns])
        ...
        >>> df.transform(cast_all_to_int).sort("int").show()
        +---+-----+
        |int|float|
        +---+-----+
        |  1|    1|
        |  2|    2|
        +---+-----+
        """
        result = func(self, *args, **kwargs)
        assert isinstance(result, DataFrame), (
            f"Func returned an instance of type [{type(result)}], should have been DataFrame."
        )
        return result

    def toDF(self, *cols: str) -> DataFrame:
        """Returns a new :class:`DataFrame` with new specified column names

        Parameters
        ----------
        *cols : tuple
            a tuple of string new column name. The length of the
            list needs to be the same as the number of columns in the initial
            :class:`DataFrame`

        Returns
        -------
        :class:`DataFrame`
            DataFrame with new column names.

        Examples
        --------
        >>> df = spark.createDataFrame([(14, "Tom"), (23, "Alice"),
        ...     (16, "Bob")], ["age", "name"])
        >>> df.toDF('f1', 'f2').sort("f1").show()
        +---+-----+
        | f1|   f2|
        +---+-----+
        | 14|  Tom|
        | 16|  Bob|
        | 23|Alice|
        +---+-----+
        """
        for c in cols:
            if not isinstance(c, str):
                raise not_expected_type("cols", "list[str]", c)
        return self._new(self._df.to_df(list(cols)))

    def toLocalIterator(self, prefetchPartitions: bool = False) -> Iterator[Row]:
        """Returns an iterator that contains all of the rows in this :class:`DataFrame`.

        .. note:: Embedded Krishiv runs on one node: ``prefetchPartitions`` is accepted and
            ignored.

        Parameters
        ----------
        prefetchPartitions : bool, optional
            If Spark should pre-fetch the next partition before it is needed.

        Returns
        -------
        Iterator
            Iterator of rows.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])
        >>> list(df.toLocalIterator())
        [Row(age=14, name='Tom'), Row(age=23, name='Alice'), Row(age=16, name='Bob')]
        """
        return iter(self.collect())

    def toJSON(self, use_unicode: bool = True) -> DataFrame:
        """Converts a :class:`DataFrame` into one of JSON strings, one row per document, in a
        single ``string`` column ``value`` (Spark Connect's form; classic PySpark returns an
        ``RDD``): ``to_json(struct(*))`` of each row, so null fields are left out as Spark does.
        """
        from krishiv.sql import functions as F

        return self.select(F.to_json(F.struct(*[_quoted(c) for c in self.columns])).alias("value"))

    def tail(self, num: int) -> list[Row]:
        """Returns the last ``num`` rows as a :class:`list` of :class:`Row`.

        Parameters
        ----------
        num : int
            Number of records to return. Will return this number of records
            or all records if the DataFrame contains less than this number of records.

        Returns
        -------
        list
            List of rows

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])

        >>> df.tail(2)
        [Row(age=23, name='Alice'), Row(age=16, name='Bob')]
        """
        if not isinstance(num, int):
            raise not_expected_type("num", "int", num)
        if num < 0:
            raise AnalysisException(
                errorClass="INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE",
                messageParameters={"expr": f'"{num}"', "name": "tail", "v": str(num)},
            )
        rows = self.collect()
        return rows[len(rows) - num :] if num else []

    # Actions: each runs the query again (as each PySpark action does), with the GIL released.
    def __arrow_c_stream__(self, requested_schema: object = None) -> object:
        """The result as an Arrow C stream capsule (the Arrow PyCapsule interface), so pyarrow, Polars and
        DuckDB read it directly. The query runs now; its batches are computed as the consumer reads them,
        and releasing the stream cancels it."""
        return self._df.execute().__arrow_c_stream__(requested_schema)

    def _session_zone(self) -> Any:
        return _convert.session_zone(self._session.conf.get("spark.sql.session.timeZone", "UTC") or "UTC")

    def toArrow(self) -> Any:
        """The result as a ``pyarrow.Table`` (needs pyarrow). As PySpark's Connect client, it refuses a year-month or
        calendar interval at any depth, by its Spark type. Strings and binaries are ``string`` and ``binary``
        columns, as in PySpark; ``__arrow_c_stream__`` hands out the engine's own types, which may be Arrow views."""
        table = self._arrow()
        if any(_convert.not_collectable_arrow(f.type) for f in table.schema):
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION",
                messageParameters={"data_type": repr(_convert.not_collectable(self.schema))},
            )
        return _convert.without_views(table)

    def _arrow(self, action: str = "toArrow") -> Any:
        """The result as a ``pyarrow.Table``, whatever its types; ``action`` names the caller in the
        message when pyarrow is missing."""
        pa = _convert.require_pyarrow(action)
        stream = self._df.execute()
        stream.use_placeholder_names()
        try:
            table = pa.table(stream)
            # A column name with a NUL cannot cross the C data interface: the stream exports a placeholder name.
            if table.column_names != (names := stream.names()):
                table = table.rename_columns(names)
        except Exception:
            # The C stream carries only an Arrow error message: raise the engine's own error if that was the cause.
            stream.check_error()
            raise
        stream.check_error()
        return table

    def toPandas(self) -> Any:
        """The result as a ``pandas.DataFrame``, converted from Arrow (needs pyarrow and pandas). Instants are
        wall-clock times in the session time zone without a zone, as Spark's ``toPandas``."""
        table = self._arrow("toPandas")
        try:
            importlib.import_module("pandas")  # pandas itself is optional: only checked here
        except ImportError as e:
            raise ImportError("toPandas needs pandas; install it with `pip install krishiv[pandas]`") from e
        return _convert.to_pandas(_convert.session_local(table, self._session_zone()), self._spatial_schema)

    def collect(self) -> list[Row]:
        """All result rows (needs pyarrow). As PySpark's Connect client, it refuses a year-month or calendar interval
        at any depth, by its Arrow type."""
        table = self._arrow("collect")
        for f in table.schema:
            if (name := _convert.not_collectable_arrow(f.type)) is not None:
                raise PySparkTypeError(
                    errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION",
                    messageParameters={"data_type": name},
                )
        return _convert.rows_of(table, self._spatial_schema)

    def take(self, num: int) -> list[Row]:
        """The first ``num`` rows as a list."""
        return self.limit(num).collect()

    def head(self, n: int | None = None) -> Row | list[Row] | None:
        """The first ``n`` rows: a single :class:`Row` (or ``None``) when ``n`` is omitted, else a list."""
        if n is None:
            rows = self.take(1)
            return rows[0] if rows else None
        return self.take(n)

    def first(self) -> Row | None:
        """The first row, or ``None`` when the DataFrame is empty."""
        return cast("Row | None", self.head())

    def count(self) -> int:
        """The number of rows."""
        return self._df.count()

    def show(self, n: int = 20, truncate: bool | int = True, vertical: bool = False) -> None:
        """Prints the first ``n`` rows as a table (needs pyarrow)."""
        if not isinstance(n, int) or isinstance(n, bool):
            raise not_expected_type("n", "int", n)
        if not isinstance(truncate, bool | int):
            raise not_expected_type("truncate", "bool or int", truncate)
        rows = min(max(n, 0), _SHOW_MAX)  # Spark's bounds: MAX_ROUNDED_ARRAY_LENGTH - 1
        shown = self.limit(rows + 1)._shown()
        cells = _convert.table_cells(shown._arrow("show"), self._session_zone(), shown._spatial_schema)
        print(_convert.show_string(self.columns, cells, rows, truncate, vertical))

    def _shown(self) -> DataFrame:
        """This frame with its interval columns as text, cast by the engine, which knows their fields."""
        types = [t for _, t in self.dtypes]
        if not any(_convert.holds_interval(t) for t in types):
            return self
        names = [f"_{i}" for i in range(len(types))]
        return self.toDF(*names).selectExpr(
            *(
                f"CAST({n} AS STRING) AS {n}" if _convert.holds_interval(t) else n
                for n, t in zip(names, types, strict=True)
            )
        )

    def explain(
        self,
        extended: bool | str | None = None,
        mode: str | None = None,
        *,
        analyze: bool = False,
        verbose: bool = False,
    ) -> None:
        """Prints the query's plans, as PySpark's ``explain`` (``extended`` or ``mode``: ``simple``,
        ``extended``, ``codegen``, ``cost``, ``formatted``).

        Krishiv extensions (keyword only): ``analyze=True`` runs the query and prints the physical
        plan with each operator's metrics (``EXPLAIN ANALYZE``); ``verbose=True`` prints the logical
        plan after each optimizer rule that changed it (``EXPLAIN VERBOSE``). Use
        :meth:`explainString` for the text or the JSON document instead of printing.
        """
        print(self.explainString(extended, mode, analyze=analyze, verbose=verbose))

    def profile(self) -> ProfileView:
        """Runs the query and returns its profile as a viewer (``EXPLAIN ANALYZE``): leave it as
        the last expression of a notebook cell, or call ``.save("profile.html")``. Krishiv extension."""
        return ProfileView(self.explainString(analyze=True, json=True))

    def explainString(
        self,
        extended: bool | str | None = None,
        mode: str | None = None,
        *,
        analyze: bool = False,
        verbose: bool = False,
        json: bool = False,
    ) -> str:
        """What :meth:`explain` prints; with ``json=True`` (``analyze`` or ``verbose`` only) the
        versioned JSON document (``krishiv.query-profile`` or ``krishiv.explain-verbose``;
        experimental: may change before 1.0)."""
        if extended is not None and mode is not None:
            raise PySparkValueError(
                errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "extended and mode"}
            )
        for name, flag in (("analyze", analyze), ("verbose", verbose), ("json", json)):
            if not isinstance(flag, bool):
                raise not_expected_type(name, "bool", flag)
        if extended is not None and not isinstance(extended, bool | str):
            raise not_expected_type("extended", "bool or str", extended)
        if mode is not None and not isinstance(mode, str):
            raise not_expected_type("mode", "str", mode)
        chosen = mode if mode is not None else extended if isinstance(extended, str) else None
        if analyze or verbose:
            if analyze and verbose:
                raise PySparkValueError(
                    errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "analyze and verbose"}
                )
            if extended is not None or mode is not None:
                raise PySparkValueError(
                    errorClass="CANNOT_SET_TOGETHER",
                    messageParameters={"arg_list": "analyze or verbose and extended or mode"},
                )
            return self._df.explain("analyze" if analyze else "verbose", json)
        if json:
            raise PySparkValueError(
                errorClass="CANNOT_SET_TOGETHER", messageParameters={"arg_list": "json and a Spark explain mode"}
            )
        if chosen is None:
            chosen = "extended" if extended is True else "simple"
        chosen = chosen.lower()
        # Only Spark's modes here: Krishiv's run through the keywords above.
        if chosen not in ("simple", "extended", "codegen", "cost", "formatted"):
            raise PySparkValueError(f"Unknown explain mode: {chosen}")
        return self._df.explain(chosen, False)

    def createOrReplaceTempView(self, name: str) -> None:
        """Registers this DataFrame as the temporary view ``name`` (views of reads by path only, so far)."""
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        self._df.create_or_replace_temp_view(name)

    def createTempView(self, name: str) -> None:
        """Registers this DataFrame as the temporary view ``name``; fails with
        ``TEMP_TABLE_OR_VIEW_ALREADY_EXISTS`` when a view of that name exists."""
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        self._df.create_temp_view(name)

    def createGlobalTempView(self, name: str) -> None:
        """Registers this DataFrame as ``global_temp.<name>``; fails when that view exists."""
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        self._df.create_global_temp_view(name, False)

    def createOrReplaceGlobalTempView(self, name: str) -> None:
        """Registers this DataFrame as ``global_temp.<name>``, replacing a view of that name."""
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        self._df.create_global_temp_view(name, True)

    def registerTempTable(self, name: str) -> None:
        """Deprecated alias of :meth:`createOrReplaceTempView` (deprecated since Spark 2.0)."""
        self.createOrReplaceTempView(name)

    # More of the PySpark DataFrame API.
    @property
    def isStreaming(self) -> bool:
        """Whether this :class:`DataFrame` reads a stream (:attr:`SparkSession.readStream`)."""
        # A build without the `streaming` feature has no streaming DataFrames.
        is_streaming = getattr(_native, "_stream_is_streaming", None)
        return is_streaming is not None and is_streaming(self._df)

    def isEmpty(self) -> bool:
        """Whether this :class:`DataFrame` has no rows."""
        return self.limit(1).count() == 0

    def rollup(self, *cols: ColumnsOrNames) -> GroupedData:
        """Groups by ``cols`` and their prefixes (a key a row is rolled up over reads ``NULL``)."""
        grouped = GroupedData(self._df.rollup([_named(c) for c in _flatten(cols)]), self)
        grouped._multi_grouping = True
        return grouped

    def cube(self, *cols: ColumnsOrNames) -> GroupedData:
        """Groups by every subset of ``cols`` (a key a row is rolled up over reads ``NULL``)."""
        grouped = GroupedData(self._df.cube([_named(c) for c in _flatten(cols)]), self)
        grouped._multi_grouping = True
        return grouped

    def groupingSets(self, groupingSets: Sequence[Sequence[ColumnOrName]], *cols: ColumnOrName) -> GroupedData:
        """Groups by each of ``groupingSets`` (a key a set does not group by reads ``NULL``); ``cols``
        are the grouping columns of the result."""
        if not isinstance(groupingSets, list | tuple) or not all(isinstance(g, list | tuple) for g in groupingSets):
            raise not_expected_type("groupingSets", "list of lists of Column or str", groupingSets)
        sets = [[_named(c) for c in g] for g in groupingSets]
        grouped = GroupedData(self._df.grouping_sets(sets, [_named(c) for c in _flatten(cols)]), self)
        grouped._multi_grouping = True
        return grouped

    def withColumns(self, colsMap: dict[str, Column | str]) -> DataFrame:
        """Adds or replaces columns by name (a replaced column keeps its place); every expression
        sees the columns of this DataFrame, not those added in the same call."""
        if not isinstance(colsMap, dict):
            raise not_expected_type("colsMap", "dict", colsMap)
        values: dict[str, Column] = {}
        for name, value in colsMap.items():
            if not isinstance(name, str):
                raise not_expected_type("colsMap", "dict of str to Column", name)
            if isinstance(value, str):
                values[name] = Column(_named(value))
            elif isinstance(value, Column):
                values[name] = value
            else:
                raise not_expected_type("col", "Column or str", value)
        if not values:
            return self
        case_sensitive = _case_sensitive(self._session)
        names = list(values)
        for i, n in enumerate(names):
            if any(_same(n, m, case_sensitive) for m in names[:i]):
                raise ValueError(
                    f"[COLUMN_ALREADY_EXISTS] The column `{n}` already exists. "
                    "Choose another name or rename the existing column."
                )
        taken: set[str] = set()
        picked: list[Column] = []
        for c in self.columns:
            match = next((n for n in values if _same(n, c, case_sensitive)), None)
            if match is None:
                picked.append(_quoted(c))
            else:
                picked.append(values[match].alias(match))
                taken.add(match)
        picked.extend(v.alias(n) for n, v in values.items() if n not in taken)
        return self.select(*picked)

    def withMetadata(self, columnName: str, metadata: dict[str, Any]) -> DataFrame:
        """This DataFrame with ``metadata`` as the metadata of the column ``columnName``, in place of
        what the column had (its comment included). An unknown column is an analysis error."""
        if not isinstance(metadata, dict):
            raise not_expected_type("metadata", "dict", metadata)
        return DataFrame(self._df.with_metadata(columnName, json.dumps(metadata)), self._session)

    def metadataColumn(self, colName: str) -> Column:
        """The metadata column ``colName`` of this DataFrame, such as the ``_metadata`` struct of a DataFrame read from
        files: never a data column, and found after a ``select`` that left it out. A name that is not a metadata column
        is an analysis error when the DataFrame is used. Unlike in Spark, files with a data column ``_metadata`` have
        no metadata column.

        Examples
        --------
        >>> df.write.mode("overwrite").parquet("/tmp/krishiv-doc-metadata")  # doctest: +SKIP
        >>> files = spark.read.parquet("/tmp/krishiv-doc-metadata")  # doctest: +SKIP
        >>> files.select("name", files.metadataColumn("_metadata").file_name)  # doctest: +SKIP
        """
        if not isinstance(colName, str):
            raise not_expected_type("colName", "str", colName)
        return Column(self._df.metadata_column(colName), colName)

    def colRegex(self, colName: str) -> Column:
        """The columns whose names match the regular expression ``colName`` (in backquotes,
        optionally qualified by a DataFrame alias, which then selects the columns of that alias), for
        ``select``: ``df.select(df.colRegex("`^a.*`"))``. It is only meaningful as a ``select`` argument
        (anywhere else it stands for its first match). Matching is case-insensitive unless
        ``spark.sql.caseSensitive`` is true."""
        if not isinstance(colName, str):
            raise not_expected_type("colName", "str", colName)
        match = re.fullmatch(r"(?:([^`]*)\.)?`((?:[^`]|``)*)`", colName)
        if match is None:
            return cast("Column", self[colName])  # not a backquoted pattern: a plain column, as Spark
        qualifier = match.group(1)
        pattern = match.group(2).replace("``", "`")
        flags = 0 if _case_sensitive(self._session) else re.IGNORECASE
        names = [c for c in self.columns if re.fullmatch(pattern, c, flags)]
        if qualifier:
            # Keep the names the qualifier can resolve (a joined frame lists a name once per side).
            names = [n for n in dict.fromkeys(names) if self._resolves(_regex_ref(n, qualifier))]
        return _RegexColumn(names, colName, qualifier or None)

    def _resolves(self, ref: str) -> bool:
        try:
            self._new(self._df.select([_native.col(ref)])).schema  # noqa: B018  (analysis raises when unresolved)
        except AnalysisException:
            return False
        return True

    def sortWithinPartitions(self, *cols: ColumnsOrNames, ascending: bool | list[bool] = True) -> DataFrame:
        """Sorts each partition; the embedded engine has one partition, so this is :meth:`orderBy`."""
        return self.orderBy(*cols, ascending=ascending)

    def repartitionByRange(self, numPartitions: int | ColumnOrName, *cols: ColumnOrName) -> DataFrame:
        """Partitions by ranges of ``cols``; accepted and ignored on one node, as :meth:`repartition`."""
        if isinstance(numPartitions, int):
            targets: tuple[ColumnOrName, ...] = cols
            _check_partitions(numPartitions)
        elif isinstance(numPartitions, str | Column):
            targets = (numPartitions, *cols)
        else:
            raise not_expected_type("numPartitions", "int, Column or str", numPartitions)
        if not targets:
            raise PySparkValueError(errorClass="CANNOT_BE_EMPTY", messageParameters={"item": "partition-by expression"})
        for c in targets:
            if not isinstance(c, str | Column):
                raise not_expected_type("cols", "Column or str", c)
        return self._new(self._df)

    def inputFiles(self) -> list[str]:
        """The URIs of the files this DataFrame reads, each once (``file:///dir/f`` for a local file).

        The files are listed, not read, and no filter prunes them. A cached DataFrame has none, and the files of
        Iceberg and Delta tables are not listed.
        """
        return self._df.input_files()

    @property
    def executionInfo(self) -> Any:
        """Spark Connect only: raises ``CLASSIC_OPERATION_NOT_SUPPORTED_ON_DF``, as a classic Spark frame does."""
        raise classic_only_attribute("queryExecution")

    def isLocal(self) -> bool:
        """Whether :meth:`collect` and :meth:`take` run without executors, as Spark's ``isLocal``: ``True``
        for the result of a command (``spark.sql("SHOW TABLES")``) and for a query that is only a
        ``VALUES`` list. Any other DataFrame, one from ``createDataFrame`` too, gives ``False``."""
        if self._statement is None:
            return False
        word = _first_word(self._statement)
        if word != "values":
            return word not in _QUERY_WORDS
        # The parsed plan keeps the list and a table alias as nodes; analysis turns the list into projections.
        parsed = self._plan_text().split("== Parsed Logical Plan ==", 1)[-1].split("\n== ", 1)[0]
        nodes = [line for line in parsed.splitlines() if line.strip()]
        return len(nodes) == 1 and nodes[0].startswith("InlineTable")

    def repartitionById(self, numPartitions: int, partitionIdCol: ColumnOrName) -> DataFrame:
        """Partitions by the id in ``partitionIdCol``, an ``int`` column; accepted and ignored on one node,
        as :meth:`repartition`."""
        if not isinstance(numPartitions, int):
            raise not_expected_type("numPartitions", "int", numPartitions)
        _check_partitions(numPartitions)
        if not isinstance(partitionIdCol, str | Column):
            raise not_expected_type("col", "Column or str", partitionIdCol)
        (field,) = self.select(partitionIdCol).schema.fields
        if not isinstance(field.dataType, IntegerType | NullType):
            raise AnalysisException(
                errorClass="DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
                messageParameters={
                    "sqlExpr": f'"direct_shuffle_partition_id({field.name})"',
                    "paramIndex": "first",
                    "requiredType": '"INT"',
                    "inputSql": f'"{field.name}"',
                    "inputType": f'"{_transpose.sql_type_name(field.dataType)}"',
                },
                sqlState="42K09",
            )
        return self._new(self._df)

    def zipWithIndex(self, indexColName: str = "index") -> DataFrame:
        """Appends the column ``indexColName`` (``bigint``) numbering the rows ``0, 1, ...`` in the
        DataFrame's current row order, as Spark 4.2's ``zipWithIndex``. A column that already has
        that name is kept."""
        from krishiv.sql import functions as F
        from krishiv.sql.window import Window

        if not isinstance(indexColName, str):
            raise not_expected_type("indexColName", "str", indexColName)
        order = Window.orderBy(F.monotonically_increasing_id())
        return self.select("*", (F.row_number().over(order).cast("bigint") - F.lit(1)).alias(indexColName))

    def transpose(self, indexColumn: ColumnOrName | None = None) -> DataFrame:
        """Swaps rows and columns around ``indexColumn`` (default: the first column), as Spark 4.0's
        ``transpose``: each index value becomes a column, in the order of the values, and each other
        column becomes a row named in the ``key`` column.

        Rows whose index value is null are left out. The other columns must share a common type
        (``TRANSPOSE_NO_LEAST_COMMON_TYPE``), and at most ``spark.sql.transposeMaxValues`` (500) rows are
        allowed (``TRANSPOSE_EXCEED_ROW_LIMIT``). The rows are read when ``transpose`` is called."""
        from krishiv.sql import functions as F

        if indexColumn is not None and not isinstance(indexColumn, str | Column):
            raise not_expected_type("col", "Column or str", indexColumn)
        fields = self.schema.fields
        if not fields:
            return self._session.createDataFrame([], StructType([]))
        index = 0 if indexColumn is None else self._transpose_index(indexColumn)
        if not _transpose.is_atomic(fields[index].dataType):
            found = _transpose.catalyst_type_name(fields[index].dataType)
            raise _invalid_transpose_index(f"Index column must be of atomic type, but found: {found}")
        others = [i for i in range(len(fields)) if i != index]
        case_sensitive = _case_sensitive(self._session)
        common: DataType = StringType()
        for n, i in enumerate(others):
            right = _transpose.value_type(fields[i].dataType)
            wider = right if n == 0 else _transpose.common_type(common, right, case_sensitive)
            if wider is None:
                raise AnalysisException(
                    errorClass="TRANSPOSE_NO_LEAST_COMMON_TYPE",
                    messageParameters={
                        "dt1": f'"{_transpose.sql_type_name(common)}"',
                        "dt2": f'"{_transpose.sql_type_name(right)}"',
                    },
                    sqlState="42K09",
                )
            common = wider
        # A timestamp crosses Python as microseconds: a local datetime is ambiguous when clocks go back.
        as_micros = bool(others) and isinstance(common, TimestampType)

        def value(i: int) -> Column:
            column = F.col(f"c{i}")
            if fields[i].dataType != common:
                column = column.cast(common)
            return (F.unix_micros(column) if as_micros else column).alias(f"v{i}")

        limit = int(str(self._session.conf.get(_TRANSPOSE_MAX_VALUES_KEY, "500")))
        # Positional names: the frame's own may repeat.
        numbered = self.toDF(*[f"c{i}" for i in range(len(fields))])
        ordered = numbered.filter(F.col(f"c{index}").isNotNull()).orderBy(f"c{index}").limit(limit + 1)
        rows = ordered.select(F.col(f"c{index}").cast("string").alias("name"), *[value(i) for i in others]).collect()
        if len(rows) > limit:
            raise AnalysisException(
                errorClass="TRANSPOSE_EXCEED_ROW_LIMIT",
                messageParameters={"maxValues": str(limit), "config": _TRANSPOSE_MAX_VALUES_KEY},
                sqlState="54006",
            )
        stored = LongType() if as_micros else common
        schema = StructType(
            [StructField("key", StringType(), False), *[StructField(row[0], stored, True) for row in rows]]
        )
        data = [(fields[i].name, *[row[n + 1] for row in rows]) for n, i in enumerate(others)]
        # Positional names here too: `createDataFrame` refuses names that repeat, which `transpose` may give.
        plain = StructType([StructField(f"c{n}", f.dataType, f.nullable) for n, f in enumerate(schema.fields)])
        values = [
            (F.timestamp_micros(f"c{n + 1}") if as_micros else F.col(f"c{n + 1}")).alias(row[0])
            for n, row in enumerate(rows)
        ]
        return self._session.createDataFrame(data, plain).select(F.col("c0").alias("key"), *values)

    def _transpose_index(self, column: ColumnOrName) -> int:
        """The position of the column that ``transpose`` turns into column names."""
        reference = (Column(_native.col(column)) if isinstance(column, str) else column)._c.plain_reference_sql()
        if reference is None:
            raise _invalid_transpose_index("Index column must be an atomic attribute")
        _ = self.select(column).schema  # an unknown or ambiguous name fails here
        parts = _transpose.name_parts(reference)
        case_sensitive = _case_sensitive(self._session)
        if len(parts) > 1 and any(_same(c, parts[0], case_sensitive) for c in self.columns):
            raise _invalid_transpose_index("Index column must be an atomic attribute")
        matches = [i for i, c in enumerate(self.columns) if _same(c, parts[-1], case_sensitive)]
        if len(matches) != 1:
            raise AnalysisException(
                errorClass="AMBIGUOUS_REFERENCE",
                messageParameters={
                    "name": f"`{parts[-1]}`",
                    "referenceNames": "[" + ", ".join(f"`{self.columns[i]}`" for i in matches) + "]",
                },
                sqlState="42704",
            )
        return matches[0]

    def _plan_text(self) -> str:
        return self._df.explain("extended", False)

    def sameSemantics(self, other: DataFrame) -> bool:
        """Whether this and ``other`` have the same logical plan (compared by their ``explain``
        text, so ``True`` is reliable and ``False`` may miss equivalent plans, as in Spark)."""
        if not isinstance(other, DataFrame):
            raise not_expected_type("other", "DataFrame", other)
        return self._plan_text() == other._plan_text()

    def semanticHash(self) -> int:
        """A 32-bit hash of the plan, equal for DataFrames :meth:`sameSemantics` calls the same."""
        value = zlib.crc32(self._plan_text().encode())
        return value - 2**32 if value >= 2**31 else value

    def to(self, schema: StructType) -> DataFrame:
        """Reconciles each row with ``schema`` as Spark's ``Dataset.to``: columns are matched by name,
        reordered (inside structs too) and cast where store assignment allows; see
        :mod:`krishiv.sql._to_schema` for the errors. (Spark 4.x: the method is new in 3.4.)"""
        from krishiv.sql._to_schema import to_schema

        if not isinstance(schema, StructType):
            raise not_expected_type("schema", "StructType", schema)
        return to_schema(self, schema, _case_sensitive(self._session))

    def foreach(self, f: Callable[[Row], None]) -> None:
        """Applies ``f`` to every row (in this process, as there are no executors), streaming the result."""
        for row in self.toLocalIterator():
            f(row)

    def foreachPartition(self, f: Callable[[Iterator[Row]], None]) -> None:
        """Applies ``f`` to an iterator over all the rows (the one partition of an embedded session)."""
        f(self.toLocalIterator())

    @property
    def writeStream(self) -> DataStreamWriter:
        """Writes this streaming :class:`DataFrame`, as ``pyspark.sql.DataFrame.writeStream``.

        A batch :class:`DataFrame` raises ``WRITE_STREAM_NOT_ALLOWED``.
        """
        from krishiv.sql.streaming import DataStreamWriter

        if not self.isStreaming:
            raise AnalysisException(
                "[WRITE_STREAM_NOT_ALLOWED] `writeStream` can be called only on streaming Dataset/DataFrame. "
                "SQLSTATE: 42601",
                errorClass="WRITE_STREAM_NOT_ALLOWED",
                messageParameters={},
                sqlState="42601",
            )
        return DataStreamWriter(self)

    def withWatermark(self, eventTime: str, delayThreshold: str) -> DataFrame:
        """Defines an event time watermark for this :class:`DataFrame`: the point in time before which
        no more late rows are expected, as ``pyspark.sql.DataFrame.withWatermark``.

        Parameters
        ----------
        eventTime : str
            the name of the column that holds the event time of the row.
        delayThreshold : str
            how late a row may arrive, relative to the latest event time seen, as an interval
            (``"1 minute"``, ``"5 hours"``).

        Notes
        -----
        Only a streaming query uses the watermark; on a batch :class:`DataFrame` it changes nothing.
        """
        if not eventTime or type(eventTime) is not str:
            raise not_expected_type("eventTime", "str", eventTime)
        if not delayThreshold or type(delayThreshold) is not str:
            raise not_expected_type("delayThreshold", "str", delayThreshold)
        return self._new(self._df.with_watermark(eventTime, delayThreshold))

    @property
    def write(self) -> DataFrameWriter:
        """Writes this :class:`DataFrame`'s rows to files, as ``pyspark.sql.DataFrame.write``."""
        from krishiv.sql.readwriter import DataFrameWriter

        return DataFrameWriter(self)

    def writeTo(self, table: str) -> DataFrameWriterV2:
        """Writes this :class:`DataFrame`'s rows to the table ``table``, as
        ``pyspark.sql.DataFrame.writeTo``."""
        from krishiv.sql.readwriter import DataFrameWriterV2

        if not isinstance(table, str):
            raise not_expected_type("table", "str", table)
        return DataFrameWriterV2(self, table)

    def mergeInto(self, table: str, condition: Column) -> MergeIntoWriter:
        """Merges this :class:`DataFrame`'s rows into the table ``table``, as
        ``pyspark.sql.DataFrame.mergeInto``: ``condition`` says when a source row matches a target
        row, the clauses of the returned writer what then happens."""
        from krishiv.sql.merge import MergeIntoWriter

        if not isinstance(table, str):
            raise not_expected_type("table", "str", table)
        return MergeIntoWriter(self, table, condition)
