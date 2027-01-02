# SPDX-License-Identifier: Apache-2.0
"""``GroupedData``: a DataFrame grouped by key columns, as ``pyspark.sql.GroupedData``.

Aggregations reuse the group-by aggregation the engine already runs; the
shortcuts and the dict form of ``agg`` build the same expressions the SQL
equivalents build. ``pivot`` builds the plan node SQL's ``PIVOT`` lowers to.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from krishiv import _native
from krishiv.errors import UnsupportedOperationException, not_expected_type, not_implemented
from krishiv.sql import functions as F
from krishiv.sql.column import Column

if TYPE_CHECKING:
    from krishiv.sql.dataframe import DataFrame

#: Engine simple types that ``sum``/``avg``/``min``/``max`` aggregate, as Spark:
#: the integral and floating-point types and decimals.
_NUMERIC = ("tinyint", "smallint", "int", "bigint", "float", "double")


def _numeric(names: list[str], dtypes: list[tuple[str, str]], strict: bool) -> list[str]:
    """The ``names`` that hold numeric values: unknown names pass through
    (analysis reports them, as Spark does). Known non-numeric ones are
    skipped when every column is taken (``strict`` off), and named
    explicitly they fail with ``NOT_NUMERIC_COLUMNS``, as in PySpark."""
    by_name = dict(dtypes)
    out = []
    invalid = []
    for n in names:
        t = by_name.get(n)
        if t is None or t in _NUMERIC or t.startswith("decimal"):
            out.append(n)
        else:
            invalid.append(n)
    if strict and invalid:
        from krishiv.errors import PySparkTypeError

        raise PySparkTypeError(errorClass="NOT_NUMERIC_COLUMNS", messageParameters={"invalid_columns": str(invalid)})
    return out


def _truncated(items: list[str], more: str) -> str:
    """Spark's ``truncatedString`` with two entries shown: ``a, b ... 1 more field(s)``."""
    if len(items) <= 2:
        return ", ".join(items)
    return f"{', '.join(items[:2])} ... {len(items) - 2} more {more}"


class GroupedData:
    """The result of :meth:`DataFrame.groupBy`, :meth:`DataFrame.rollup` or :meth:`DataFrame.cube`.

    Apply aggregates with :meth:`agg` or the shorthands (``count``, ``sum``, ``avg`` ...).
    """

    def __init__(self, native: _native.GroupedData, df: DataFrame, keys: list[Any] | None = None) -> None:
        self._grouped = native
        self._source = df
        self._pivoted = False
        self._multi_grouping = False  # rollup, cube or groupingSets: pivot is refused after it
        # The grouping columns, which a cogroup needs again (the native handle keeps them to itself).
        self._keys = [] if keys is None else keys
        self._key_cols: tuple[Any, ...] = ()  # the grouping expressions, for ``repr``

    def applyInPandas(self, func: Any, schema: Any) -> DataFrame:
        """Maps each group of the current :class:`DataFrame` using a pandas UDF and returns the result as a
        :class:`DataFrame` (``pyspark/sql/pandas/group_ops.py`` 4.2.1 ``applyInPandas``).

        ``func`` takes a ``pandas.DataFrame`` (or ``(key, pandas.DataFrame)``, or an iterator of them) and
        returns a ``pandas.DataFrame``; ``schema`` is its result's :class:`StructType` or DDL string.
        """
        import warnings

        from krishiv._udf.typehints import infer_group_pandas_eval_type_from_func
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        eval_type: int | None = None
        try:
            eval_type = infer_group_pandas_eval_type_from_func(func)
        except Exception as e:
            warnings.warn(f"Cannot infer the eval type from type hints: {e}", UserWarning, stacklevel=2)
        if eval_type is None:
            eval_type = PythonEvalType.SQL_GROUPED_MAP_PANDAS_UDF
        return self._apply(pandas_udf(func, returnType=schema, functionType=eval_type))

    def applyInArrow(self, func: Any, schema: Any) -> DataFrame:
        """Maps each group using a ``pyarrow.Table`` function (``group_ops.py`` ``applyInArrow``)."""
        import warnings

        from krishiv._udf.typehints import infer_group_arrow_eval_type_from_func
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        eval_type: int | None = None
        try:
            eval_type = infer_group_arrow_eval_type_from_func(func)
        except Exception:
            warnings.warn("Cannot infer the eval type from type hints. ", UserWarning, stacklevel=2)
        if eval_type is None:
            eval_type = PythonEvalType.SQL_GROUPED_MAP_ARROW_UDF
        return self._apply(pandas_udf(func, returnType=schema, functionType=eval_type))

    def applyInPandasWithState(
        self,
        func: Any,
        outputStructType: Any,
        stateStructType: Any,
        outputMode: str,
        timeoutConf: str,
    ) -> DataFrame:
        """Calls ``func`` once per group and micro-batch with the group's own state, in a streaming query
        (``pyspark/sql/pandas/group_ops.py`` 4.2.0 ``applyInPandasWithState``).

        ``func`` takes ``(key, iterator of pandas.DataFrame, GroupState)`` and yields ``pandas.DataFrame``s of
        ``outputStructType``; ``GroupState.update`` keeps a tuple of ``stateStructType`` for the next call.
        ``outputMode`` is ``"append"`` or ``"update"`` and must be the query's; ``timeoutConf`` is a value of
        :class:`krishiv.sql.streaming.state.GroupStateTimeout`. New code should use :meth:`transformWithState`.
        """
        from krishiv.sql.dataframe import DataFrame
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.streaming.state import GroupStateTimeout
        from krishiv.sql.types import _parse_datatype_string
        from krishiv.sql.udf import PythonEvalType, _engine_ddl

        assert timeoutConf in [
            GroupStateTimeout.NoTimeout,
            GroupStateTimeout.ProcessingTimeTimeout,
            GroupStateTimeout.EventTimeTimeout,
        ]
        if isinstance(stateStructType, str):
            stateStructType = _parse_datatype_string(stateStructType)
        udf = pandas_udf(
            func, returnType=outputStructType, functionType=PythonEvalType.SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE
        )
        native = self._grouped.apply_in_pandas_with_state(
            udf._unwrapped._handle, _engine_ddl(stateStructType, not_null=True), outputMode, timeoutConf
        )
        return DataFrame(native, self._source._session)

    def transformWithStateInPandas(
        self,
        statefulProcessor: Any,
        outputStructType: Any,
        outputMode: str,
        timeMode: str,
        initialState: GroupedData | None = None,
        eventTimeColumnName: str = "",
    ) -> DataFrame:
        """Runs a :class:`krishiv.sql.streaming.StatefulProcessor` over each group (``group_ops.py`` 4.2.0
        ``transformWithStateInPandas``): ``handleInputRows`` takes an iterator of
        ``pandas.DataFrame`` and yields ``pandas.DataFrame``s of ``outputStructType``. See :meth:`transformWithState`.
        """
        return self._transform_with_state(
            statefulProcessor, outputStructType, outputMode, timeMode, True, initialState, eventTimeColumnName
        )

    def transformWithState(
        self,
        statefulProcessor: Any,
        outputStructType: Any,
        outputMode: str,
        timeMode: str,
        initialState: GroupedData | None = None,
        eventTimeColumnName: str = "",
    ) -> DataFrame:
        """Runs a :class:`krishiv.sql.streaming.StatefulProcessor` over each group (``group_ops.py`` 4.2.0
        ``transformWithState``): ``handleInputRows`` takes an iterator of :class:`Row` and yields :class:`Row`s
        of ``outputStructType``.

        The processor declares its state variables in ``init`` through the handle; they live as long as the
        streaming query, and for the one run of a batch query. ``timeMode`` (``"None"``, ``"ProcessingTime"`` or
        ``"EventTime"``) says which timers it may set. ``initialState`` is a grouped DataFrame whose rows go to
        ``handleInitialState`` in the first batch. ``eventTimeColumnName`` is not supported yet.
        """
        return self._transform_with_state(
            statefulProcessor, outputStructType, outputMode, timeMode, False, initialState, eventTimeColumnName
        )

    def _transform_with_state(
        self,
        processor: Any,
        output: Any,
        output_mode: str,
        time_mode: str,
        use_pandas: bool,
        initial: GroupedData | None,
        event_time_column: str,
    ) -> DataFrame:
        from krishiv.sql.dataframe import DataFrame
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils
        from krishiv.sql.udf import PythonEvalType

        if initial is not None:
            assert isinstance(initial, GroupedData)
        if event_time_column:
            raise not_implemented("GroupedData.transformWithState with eventTimeColumnName")
        utils = TransformWithStateInPandasUdfUtils(processor, time_mode)
        if initial is None:
            func: Any = utils.transformWithStateUDF
            eval_type = (
                PythonEvalType.SQL_TRANSFORM_WITH_STATE_PANDAS_UDF
                if use_pandas
                else PythonEvalType.SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF
            )
        else:
            func = utils.transformWithStateWithInitStateUDF
            eval_type = (
                PythonEvalType.SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF
                if use_pandas
                else PythonEvalType.SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF
            )
        udf = pandas_udf(func, returnType=output, functionType=eval_type)
        native = self._grouped.transform_with_state_in_python(
            udf._unwrapped._handle, output_mode, time_mode, None if initial is None else initial._grouped
        )
        return DataFrame(native, self._source._session)

    def _apply(self, udf: Any) -> DataFrame:
        from krishiv.sql.dataframe import DataFrame

        # PySpark builds the call over every column of the frame; the engine's task sees the frame itself.
        return DataFrame(self._grouped.apply_in_python(udf._unwrapped._handle), self._source._session)

    def cogroup(self, other: GroupedData) -> PandasCogroupedOps:
        """Cogroups this group with another by common keys, for ``applyInPandas``/``applyInArrow``."""
        return PandasCogroupedOps(self, other)

    def __repr__(self) -> str:
        """``GroupedData[grouping expressions: [name], value: [name: string, age: bigint], type: GroupBy]``."""
        names = [k._text if isinstance(k, Column) and k._text is not None else str(k) for k in self._key_cols]
        fields = [f"{name}: {type_}" for name, type_ in self._source.dtypes]
        keys = _truncated(names, "field(s)")
        values = _truncated(fields, "field" if len(fields) == 3 else "fields")
        return f"GroupedData[grouping expressions: [{keys}], value: [{values}], type: GroupBy]"

    def agg(self, *exprs: Column | dict[str, str]) -> DataFrame:
        """Computes aggregates and returns the result as a :class:`DataFrame`.

        Either a single dict from column name to aggregate function name
        (``{"age": "max", "*": "count"}``), or aggregate :class:`Column`
        expressions.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (3, "Alice"), (5, "Bob")], ["age", "name"])
        >>> df.groupBy("name").agg({"*": "count"}).sort("name").show()
        +-----+--------+
        | name|count(1)|
        +-----+--------+
        |Alice|       2|
        |  Bob|       1|
        +-----+--------+

        >>> df.groupBy("name").agg(F.min(df.age)).sort("name").show()
        +-----+--------+
        | name|min(age)|
        +-----+--------+
        |Alice|       2|
        |  Bob|       5|
        +-----+--------+
        """
        result = self._agg(*exprs)
        if self._pivoted:
            self._analyze_now(result)
        return result

    def _analyze_now(self, result: DataFrame) -> None:
        """Spark analyses a pivot when ``agg`` is called, so its errors come from there; the message of the
        non-aggregate error names the column as written (the engine's relation name is not Spark's)."""
        from krishiv.errors import PySparkException

        try:
            _ = result.schema
        except PySparkException as error:
            if error.getCondition() == "_LEGACY_ERROR_TEMP_1006":
                text = re.sub(r"'__krishiv_\w+?\.", "'", error.getMessage())
                raise type(error)(
                    text,
                    errorClass=error.getCondition(),
                    messageParameters=error.getMessageParameters(),
                    sqlState=error.getSqlState(),
                ) from None
            raise

    def _agg(self, *exprs: Column | dict[str, str]) -> DataFrame:
        from krishiv.sql.dataframe import DataFrame

        if not exprs:
            raise ValueError("exprs should not be empty")
        if len(exprs) == 1 and isinstance(exprs[0], dict):
            columns: list[Column] = []
            for key, func in exprs[0].items():
                if not isinstance(key, str):
                    raise not_expected_type("key", "str", key)
                if not isinstance(func, str):
                    raise not_expected_type("value", "str", func)
                if key == "*" and func == "count":
                    columns.append(F.count("*"))
                elif func.lower() == "product":
                    columns.append(F.product(key))  # DataFrame only: SQL has no `product`
                else:
                    columns.append(F.call_function(func, F.col(key)))
            return DataFrame(self._grouped.agg([c._c for c in columns]), self._source._session)
        checked: list[Column] = []
        for e in exprs:
            if not isinstance(e, Column):
                raise not_expected_type("exprs", "Column", e)
            checked.append(e)
        return DataFrame(self._grouped.agg([e._c for e in checked]), self._source._session)

    def count(self) -> DataFrame:
        """The number of rows per group, as ``pyspark.sql.GroupedData.count``.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (3, "Alice"), (5, "Bob")], ["age", "name"])
        >>> df.groupBy("name").count().sort("name").show()
        +-----+-----+
        | name|count|
        +-----+-----+
        |Alice|    2|
        |  Bob|    1|
        +-----+-----+
        """
        return self.agg(F.count(F.lit(1)).alias("count"))

    def _shortcut(self, func: Any, cols: tuple[str, ...]) -> DataFrame:
        for c in cols:
            if not isinstance(c, str):
                raise not_expected_type("cols", "str", c)
        if cols:
            names = _numeric(list(cols), self._source.dtypes, strict=True)
        else:
            # No columns: every numeric column, as Spark aggregates those.
            names = _numeric(self._source.columns, self._source.dtypes, strict=False)
        return self.agg(*[func(F.col(n)) for n in names])

    def sum(self, *cols: str) -> DataFrame:
        """The sum per group of each numeric column, as ``pyspark.sql.GroupedData.sum``.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice", 80), (3, "Alice", 100), (5, "Bob", 120)],
        ...     ["age", "name", "height"])
        >>> df.groupBy("name").sum("age").sort("name").show()
        +-----+--------+
        | name|sum(age)|
        +-----+--------+
        |Alice|       5|
        |  Bob|       5|
        +-----+--------+
        """
        return self._shortcut(F.sum, cols)

    def avg(self, *cols: str) -> DataFrame:
        """The average per group of each numeric column, as ``pyspark.sql.GroupedData.avg``.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice", 80), (3, "Alice", 100), (5, "Bob", 120)],
        ...     ["age", "name", "height"])
        >>> df.groupBy("name").avg("age").sort("name").show()
        +-----+--------+
        | name|avg(age)|
        +-----+--------+
        |Alice|     2.5|
        |  Bob|     5.0|
        +-----+--------+
        """
        return self._shortcut(F.avg, cols)

    mean = avg

    def min(self, *cols: str) -> DataFrame:
        """The minimum per group of each numeric column, as ``pyspark.sql.GroupedData.min``.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice", 80), (3, "Alice", 100), (5, "Bob", 120)],
        ...     ["age", "name", "height"])
        >>> df.groupBy("name").min("age").sort("name").show()
        +-----+--------+
        | name|min(age)|
        +-----+--------+
        |Alice|       2|
        |  Bob|       5|
        +-----+--------+
        """
        return self._shortcut(F.min, cols)

    def max(self, *cols: str) -> DataFrame:
        """The maximum per group of each numeric column, as ``pyspark.sql.GroupedData.max``.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice", 80), (3, "Alice", 100), (5, "Bob", 120)],
        ...     ["age", "name", "height"])
        >>> df.groupBy("name").max("age").sort("name").show()
        +-----+--------+
        | name|max(age)|
        +-----+--------+
        |Alice|       3|
        |  Bob|       5|
        +-----+--------+
        """
        return self._shortcut(F.max, cols)

    def pivot(self, pivot_col: str, values: list[Any] | None = None) -> GroupedData:
        """Pivots a column of the DataFrame and performs the specified aggregation, as
        ``pyspark.sql.GroupedData.pivot``.

        Parameters
        ----------
        pivot_col : str
            Name of the column to pivot.
        values : list, optional
            List of values that will be translated to columns in the output DataFrame. When omitted
            the distinct values are read from the DataFrame first, sorted ascending with NULL first
            (at most ``spark.sql.pivotMaxValues``, default 10000).

        Notes
        -----
        An output column is named by the value (``2012``), or, with several aggregates, by the value and the
        aggregate (``2012_sum(x)``, ``2012_s`` for an alias). A group with no row for a value has NULL there
        (``count`` too) when every aggregate is a numeric one; a pivot that also holds an aggregate such as
        ``collect_list`` is computed per value with a conditional aggregate, where ``count`` gives 0 and
        ``collect_list`` an empty array.

        Examples
        --------
        >>> df = spark.createDataFrame([(2012, "Java", 20000), (2012, "dotNET", 5000), (2013, "Java", 30000)],
        ...     ["year", "course", "earnings"])
        >>> df.groupBy("year").pivot("course", ["Java", "dotNET"]).sum("earnings").sort("year").show()
        +----+-----+------+
        |year| Java|dotNET|
        +----+-----+------+
        |2012|20000|  5000|
        |2013|30000|  NULL|
        +----+-----+------+
        """
        from krishiv.errors import AnalysisException

        if self._multi_grouping:
            raise UnsupportedOperationException(
                "[UNSUPPORTED_FEATURE.PIVOT_AFTER_GROUP_BY] The feature is not supported: PIVOT clause following a "
                "GROUP BY clause. Consider pushing the GROUP BY into a subquery. SQLSTATE: 0A000",
                errorClass="UNSUPPORTED_FEATURE.PIVOT_AFTER_GROUP_BY",
                messageParameters={},
                sqlState="0A000",
            )
        if not isinstance(pivot_col, str):
            raise not_expected_type("pivot_col", "str", pivot_col)
        if values is not None:
            if not isinstance(values, list):
                raise not_expected_type("values", "list", values)
            for v in values:
                if v is not None and not isinstance(v, bool | int | float | str):
                    raise not_expected_type("values", "list of bool, int, float or str", v)
        if self._pivoted:
            raise AnalysisException(
                "[REPEATED_CLAUSE] The PIVOT clause may be used at most once per SUBQUERY operation. SQLSTATE: 42614",
                errorClass="REPEATED_CLAUSE",
                messageParameters={"clause": "PIVOT", "operation": "SUBQUERY"},
                sqlState="42614",
            )
        column = F.col(pivot_col)
        literals = self._distinct_values(pivot_col) if values is None else [F.lit(v) for v in values]
        pivoted = GroupedData(self._grouped.pivot(column._c, [v._c for v in literals]), self._source)
        pivoted._pivoted = True
        return pivoted

    def _distinct_values(self, pivot_col: str) -> list[Column]:
        """The values of ``pivot_col``, ascending with NULL first, as Spark's ``collectPivotValues``."""
        from krishiv.errors import AnalysisException
        from krishiv.sql.stat import PIVOT_MAX_VALUES_KEY, _pivot_max_values

        df = self._source
        limit = _pivot_max_values(df.sparkSession)
        column = F.col(pivot_col)
        # Sorted by the projected column's own name, so a qualified ``s.p`` still resolves after DISTINCT.
        name = "__krishiv_pivot_value"
        rows = df.select(column.alias(name)).distinct().limit(limit + 1).sort(F.col(name)).collect()
        if len(rows) > limit:
            raise AnalysisException(
                f"[_LEGACY_ERROR_TEMP_1324] The pivot column {pivot_col} has more than {limit} distinct values, "
                f"this could indicate an error. If this was intended, set {PIVOT_MAX_VALUES_KEY} to at least "
                "the number of distinct values of the pivot column.",
                errorClass="_LEGACY_ERROR_TEMP_1324",
                messageParameters={"pivotColumn": pivot_col, "maxValues": str(limit), "config": PIVOT_MAX_VALUES_KEY},
            )
        out: list[Column] = []
        seen_zero = seen_nan = False
        for (value,) in rows:
            # -0.0 and 0.0 are one value, and so are the NaNs.
            if isinstance(value, float) and value == 0.0:
                if seen_zero:
                    continue
                seen_zero = True
                value = 0.0
            elif isinstance(value, float) and value != value:
                if seen_nan:
                    continue
                seen_nan = True
            out.append(F.lit(value))
        return out

    # --- pyspark/sql/pandas/group_ops.py 4.2.1 `apply` ---
    def apply(self, udf: Any) -> DataFrame:
        """Applies a grouped-map ``pandas_udf`` (``PandasUDFType.GROUPED_MAP``) to each group: an alias of
        :meth:`applyInPandas` taking the UDF instead of a plain function (deprecated in Spark, which warns)."""
        import warnings

        from krishiv.errors import PySparkTypeError
        from krishiv.sql.udf import PythonEvalType

        # Columns are special because hasattr always return True
        if (
            isinstance(udf, Column)
            or not hasattr(udf, "func")
            or (udf.evalType != PythonEvalType.SQL_GROUPED_MAP_PANDAS_UDF)
        ):
            raise PySparkTypeError(
                errorClass="INVALID_UDF_EVAL_TYPE",
                messageParameters={"eval_type": "SQL_GROUPED_MAP_PANDAS_UDF"},
            )

        warnings.warn(
            "It is preferred to use 'applyInPandas' over this "
            "API. This API will be deprecated in the future releases. See SPARK-28264 for "
            "more details.",
            UserWarning,
            stacklevel=2,
        )

        return self.applyInPandas(udf.func, schema=udf.returnType)


class PandasCogroupedOps:
    """Two :class:`GroupedData` cogrouped by their keys (``pyspark/sql/pandas/group_ops.py``)."""

    def __init__(self, gd1: GroupedData, gd2: GroupedData) -> None:
        self._gd1 = gd1
        self._gd2 = gd2

    def applyInPandas(self, func: Any, schema: Any) -> DataFrame:
        """Applies ``func(left, right)`` (or ``func(key, left, right)``) to each key's two ``pandas.DataFrame``s."""
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        return self._apply(
            pandas_udf(func, returnType=schema, functionType=PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF)
        )

    def applyInArrow(self, func: Any, schema: Any) -> DataFrame:
        """Applies ``func(left, right)`` (or ``func(key, left, right)``) to each key's two ``pyarrow.Table``s."""
        from krishiv.sql.pandas.functions import pandas_udf
        from krishiv.sql.udf import PythonEvalType

        return self._apply(pandas_udf(func, returnType=schema, functionType=PythonEvalType.SQL_COGROUPED_MAP_ARROW_UDF))

    def _apply(self, udf: Any) -> DataFrame:
        from krishiv.sql.dataframe import DataFrame

        left, right = self._gd1, self._gd2
        native = left._source._df.cogroup_apply_in_python(
            right._source._df,
            list(left._keys),
            list(right._keys),
            udf._unwrapped._handle,
        )
        return DataFrame(native, left._source._session)
