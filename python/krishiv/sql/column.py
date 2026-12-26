# SPDX-License-Identifier: Apache-2.0
"""``Column``: a column expression, as ``pyspark.sql.Column`` (a thin wrapper on the native handle).

Every method builds the same engine expression the SQL path builds, resolved
by the analyzer when the query runs. Nothing is evaluated in Python: where
the engine has no equivalent yet (bitwise operators, ``isnan``), the method
builds the node the SQL equivalent builds, so it fails with the engine's own
error, as the SQL does.
"""

from __future__ import annotations

import datetime
import decimal
import json
from typing import TYPE_CHECKING, Any

from krishiv import _native
from krishiv._udf._localtime import _naive_to_utc
from krishiv.errors import (
    PySparkAttributeError,
    PySparkTypeError,
    PySparkValueError,
    not_expected_type,
)
from krishiv.sql.types import DataType, _simple_string_of

if TYPE_CHECKING:
    from collections.abc import Callable

    from krishiv.sql.window import WindowSpec


_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_MICROSECOND = datetime.timedelta(microseconds=1)


def _decimal_literal(value: decimal.Decimal) -> _native.Column:
    """``decimal(max(p, s), s)`` of the digits, as Spark's ``Literal(BigDecimal)``: a negative exponent is
    the scale, a positive one is folded into the digits (``1E+3`` is ``1000``, ``decimal(4,0)``)."""
    if not value.is_finite():
        raise PySparkValueError(f"a decimal literal must be finite, got {value}")
    sign, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)  # finite: never 'n', 'N' or 'F'
    precision = len(digits) + exponent if exponent > 0 else max(len(digits), -exponent)
    if precision > 38 and (any(digits) or exponent < 0):
        # Refused from the digit count: `1E+100000000` is never expanded, and a coefficient past Python's
        # integer string limit is never converted.
        return _native.typed_literal("decimal", "0", min(precision, 2**32 - 1), 0)
    unscaled = int("".join(map(str, digits)) or "0")
    if exponent > 0:
        if unscaled:
            unscaled *= 10**exponent
        exponent = 0
    scale = -exponent
    precision = max(len(str(unscaled)), scale, 1)
    return _native.typed_literal("decimal", str(-unscaled if sign else unscaled), precision, scale)


def _literal(value: Any) -> _native.Column:
    """The native column for a Python value used as a literal, typed as PySpark's ``lit`` types it: a
    ``date`` is a ``DATE``, a ``datetime`` a ``TIMESTAMP`` (a naive one in the local time zone), a
    ``timedelta`` an ``INTERVAL DAY TO SECOND``, ``bytes`` a ``BINARY``, a ``Decimal`` a ``DECIMAL`` and a
    ``list`` the ``array`` of its elements."""
    # bool is an int subclass; the native side tells them apart.
    if value is None or isinstance(value, bool | int | float | str):
        try:
            return _native.lit(value)
        except OverflowError as e:
            raise PySparkValueError(f"integer literal out of the 64-bit range: {value}") from e
    # datetime is a date subclass: test it first. A naive datetime is always a TIMESTAMP, as classic PySpark's
    # `lit` types it; PySpark Connect's `lit` gives TIMESTAMP_NTZ when `spark.sql.timestampType` is TIMESTAMP_NTZ.
    if isinstance(value, datetime.datetime):
        instant = value if value.tzinfo is not None else _naive_to_utc(value)
        return _native.typed_literal("timestamp", (instant - _EPOCH) // _MICROSECOND)
    if isinstance(value, datetime.date):
        return _native.typed_literal("date", value.toordinal() - _EPOCH.date().toordinal())
    if isinstance(value, datetime.timedelta):
        return _native.typed_literal("day_time_interval", value // _MICROSECOND)
    if isinstance(value, bytes | bytearray):
        return _native.typed_literal("binary", bytes(value))
    if isinstance(value, decimal.Decimal):
        return _decimal_literal(value)
    if isinstance(value, list):
        if any(isinstance(e, Column) for e in value):
            raise PySparkValueError(errorClass="COLUMN_IN_LIST", messageParameters={"func_name": "lit"})
        return _native.call_function("array", [_literal(e) for e in value])
    raise not_expected_type(
        "value", "None, bool, int, float, str, date, datetime, timedelta, Decimal, bytes or list", value
    )


def _operand(value: Any) -> _native.Column:
    """A Column stays one; any other value is a literal (``col == "x"`` compares with a string)."""
    return value._c if isinstance(value, Column) else _literal(value)


def _named(value: Any, arg: str = "cols") -> _native.Column:
    """A Column stays one; a ``str`` names a column (``"*"`` is all of them)."""
    if isinstance(value, Column):
        return value._c
    if isinstance(value, str):
        return _native.col(value)
    raise not_expected_type(arg, "Column or str", value)


def _call(name: str, *cols: Any) -> Column:
    """A call of the engine function ``name`` with column or literal arguments
    (a ``str`` is a literal here, not a column name), resolved when analyzed."""
    return Column(_native.call_function(name, [_operand(c) for c in cols]))


class Column:
    """A column expression. Build one with ``F.col``, ``df["name"]`` or an operator."""

    __slots__ = ("_c", "_text")
    # `==` builds an expression (as in PySpark), so instances are unhashable.
    __hash__: None = None  # type: ignore[assignment]  # object defines __hash__ as a method

    def __init__(self, native: _native.Column, text: str | None = None) -> None:
        self._c = native
        self._text = text  # Spark's text of the expression, for ``repr``; ``None`` when not tracked

    def _binary(self, native: _native.Column, symbol: str, other: Any, reverse: bool = False) -> Column:
        """``self <symbol> other`` (or ``other <symbol> self``). Its ``repr`` stays ``Column<...>``: Spark 3.5 and
        4.x print different text for an operator (``(a + 1)`` and ``+(a, 1)``), so none is tracked yet."""
        del symbol, other, reverse
        return Column(native)

    # Arithmetic.
    def __add__(self, other: Any) -> Column:
        return self._binary(self._c.add(_operand(other)), "+", other)

    def __radd__(self, other: Any) -> Column:
        return self._binary(_operand(other).add(self._c), "+", other, reverse=True)

    def __sub__(self, other: Any) -> Column:
        return self._binary(self._c.sub(_operand(other)), "-", other)

    def __rsub__(self, other: Any) -> Column:
        return self._binary(_operand(other).sub(self._c), "-", other, reverse=True)

    def __mul__(self, other: Any) -> Column:
        return self._binary(self._c.mul(_operand(other)), "*", other)

    def __rmul__(self, other: Any) -> Column:
        return self._binary(_operand(other).mul(self._c), "*", other, reverse=True)

    def __truediv__(self, other: Any) -> Column:
        return self._binary(self._c.div(_operand(other)), "/", other)

    def __rtruediv__(self, other: Any) -> Column:
        return self._binary(_operand(other).div(self._c), "/", other, reverse=True)

    def __mod__(self, other: Any) -> Column:
        return self._binary(self._c.rem(_operand(other)), "%", other)

    def __rmod__(self, other: Any) -> Column:
        return self._binary(_operand(other).rem(self._c), "%", other, reverse=True)

    def __pow__(self, other: Any) -> Column:
        """``self ** other``: the registry's ``power`` (``pow``), as ``pyspark.sql.Column.__pow__``."""
        return _call("power", self, other)

    def __rpow__(self, other: Any) -> Column:
        return _call("power", other, self)

    def __neg__(self) -> Column:
        return Column(self._c.neg())

    # Comparison and logic.
    # `==` builds an expression (as in PySpark), not a bool.
    def __eq__(self, other: object) -> Column:  # type: ignore[override]  # ty: ignore[invalid-method-override]
        return self._binary(self._c.eq(_operand(other)), "=", other)

    def __ne__(self, other: object) -> Column:  # type: ignore[override]  # ty: ignore[invalid-method-override]
        return Column(self._c.ne(_operand(other)))

    def __lt__(self, other: Any) -> Column:
        return self._binary(self._c.lt(_operand(other)), "<", other)

    def __le__(self, other: Any) -> Column:
        return self._binary(self._c.le(_operand(other)), "<=", other)

    def __gt__(self, other: Any) -> Column:
        return self._binary(self._c.gt(_operand(other)), ">", other)

    def __ge__(self, other: Any) -> Column:
        return self._binary(self._c.ge(_operand(other)), ">=", other)

    def __and__(self, other: Any) -> Column:
        return self._binary(self._c.and_(_operand(other)), "AND", other)

    def __rand__(self, other: Any) -> Column:
        return self._binary(_operand(other).and_(self._c), "AND", other, reverse=True)

    def __or__(self, other: Any) -> Column:
        return self._binary(self._c.or_(_operand(other)), "OR", other)

    def __ror__(self, other: Any) -> Column:
        return self._binary(_operand(other).or_(self._c), "OR", other, reverse=True)

    def __invert__(self) -> Column:
        return Column(self._c.invert())

    def __bool__(self) -> bool:
        raise PySparkValueError(errorClass="CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def __iter__(self) -> Any:
        raise PySparkTypeError("Column is not iterable")

    def __repr__(self) -> str:
        return f"Column<'{self._text}'>" if self._text is not None else "Column<...>"

    def __getattr__(self, item: Any) -> Column:
        # Only missing attributes reach here, so methods and `_c` are safe.
        if item.startswith("__"):
            raise PySparkAttributeError(f"'Column' object has no attribute '{item}'")
        return self.getField(item)

    def __getitem__(self, k: Any) -> Column:
        if isinstance(k, slice):
            if k.step is not None:
                raise PySparkValueError(errorClass="SLICE_WITH_STEP")
            return self.substr(k.start, k.stop)
        return self.getItem(k)

    def eqNullSafe(self, other: Any) -> Column:
        return Column(self._c.eq_null_safe(_operand(other)))

    def isNull(self) -> Column:
        return Column(self._c.is_null())

    def isNotNull(self) -> Column:
        return Column(self._c.is_not_null())

    def isNaN(self) -> Column:
        """Whether the value is NaN, as ``pyspark.sql.Column.isNaN``.

        .. note:: The engine has no ``isnan`` function yet: this builds the
            node ``SELECT isnan(x)`` builds, so it fails with the engine's
            own ``KRISHIV_UNSUPPORTED_FEATURE`` error, as the SQL does.

        Examples
        --------
        >>> df = spark.createDataFrame([(1.0,), (float("nan"),)], ["x"])
        >>> df.select(df.x.isNaN()).collect()
        [Row(isnan(x)=False), Row(isnan(x)=True)]
        """
        return _call("isnan", self)

    def like(self, other: str) -> Column:
        if not isinstance(other, str):
            raise not_expected_type("other", "str", other)
        return Column(self._c.like(other))

    def rlike(self, other: str) -> Column:
        """Whether the string matches the regex, as ``pyspark.sql.Column.rlike``.

        .. note:: The engine resolves ``rlike`` but cannot run it yet:
            collecting fails with ``KRISHIV_UNSUPPORTED_FEATURE``.

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.filter(df.name.rlike("ice$")).collect()
        [Row(name='Alice')]
        """
        if not isinstance(other, str):
            raise not_expected_type("other", "str", other)
        return _call("rlike", self, other)

    def ilike(self, other: str) -> Column:
        """Whether the string matches the pattern ignoring case, as
        ``pyspark.sql.Column.ilike``.

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.filter(df.name.ilike("%ICE")).collect()
        [Row(name='Alice')]
        """
        if not isinstance(other, str):
            raise not_expected_type("other", "str", other)
        return _call("ilike", self, other)

    def contains(self, other: Any) -> Column:
        """Whether the string holds ``other``, as ``pyspark.sql.Column.contains``.

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.filter(df.name.contains("o")).collect()
        [Row(name='Bob')]
        """
        return _call("contains", self, other)

    def startswith(self, other: Any) -> Column:
        """Whether the string starts with ``other``, as ``pyspark.sql.Column.startswith``.

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.filter(df.name.startswith("Al")).collect()
        [Row(name='Alice')]
        """
        return _call("startswith", self, other)

    def endswith(self, other: Any) -> Column:
        """Whether the string ends with ``other``, as ``pyspark.sql.Column.endswith``.

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.filter(df.name.endswith("ice")).collect()
        [Row(name='Alice')]
        """
        return _call("endswith", self, other)

    def substr(self, startPos: Any, length: Any) -> Column:
        """The substring from ``startPos`` of ``length`` characters, as
        ``pyspark.sql.Column.substr`` (positions start at 1).

        Examples
        --------
        >>> df = spark.createDataFrame([("Alice",), ("Bob",)], ["name"])
        >>> df.select(df.name.substr(1, 3).alias("col")).collect()
        [Row(col='Ali'), Row(col='Bob')]
        """
        if type(startPos) is not type(length):
            raise PySparkTypeError(
                errorClass="NOT_SAME_TYPE",
                messageParameters={
                    "arg_name1": "startPos",
                    "arg_name2": "length",
                    "arg_type1": type(startPos).__name__,
                    "arg_type2": type(length).__name__,
                },
            )
        if isinstance(startPos, int) and isinstance(length, int):
            return _call("substr", self, startPos, length)
        if isinstance(startPos, Column) and isinstance(length, Column):
            return _call("substr", self, startPos, length)
        raise not_expected_type("startPos", "Column or int", startPos)

    def bitwiseOR(self, other: Any) -> Column:
        """The bitwise OR with ``other``, as ``pyspark.sql.Column.bitwiseOR``.

        .. note:: The engine has no bitwise operators yet: this builds the
            node ``SELECT a | b`` builds, so it fails with the engine's own
            ``KRISHIV_UNSUPPORTED_FEATURE`` error, as the SQL does.

        Examples
        --------
        >>> df = spark.createDataFrame([(170, 75)], ["a", "b"])
        >>> df.select(df.a.bitwiseOR(df.b)).collect()
        [Row((a | b)=235)]
        """
        return _call("|", self, other)

    def bitwiseAND(self, other: Any) -> Column:
        """The bitwise AND with ``other``, as ``pyspark.sql.Column.bitwiseAND``.

        .. note:: The engine has no bitwise operators yet: this builds the
            node ``SELECT a & b`` builds, so it fails with the engine's own
            ``KRISHIV_UNSUPPORTED_FEATURE`` error, as the SQL does.

        Examples
        --------
        >>> df = spark.createDataFrame([(170, 75)], ["a", "b"])
        >>> df.select(df.a.bitwiseAND(df.b)).collect()
        [Row((a & b)=10)]
        """
        return _call("&", self, other)

    def bitwiseXOR(self, other: Any) -> Column:
        """The bitwise XOR with ``other``, as ``pyspark.sql.Column.bitwiseXOR``.

        .. note:: The engine has no bitwise operators yet: this builds the
            node ``SELECT a ^ b`` builds, so it fails with the engine's own
            ``KRISHIV_UNSUPPORTED_FEATURE`` error, as the SQL does.

        Examples
        --------
        >>> df = spark.createDataFrame([(170, 75)], ["a", "b"])
        >>> df.select(df.a.bitwiseXOR(df.b)).collect()
        [Row((a ^ b)=225)]
        """
        return _call("^", self, other)

    def getItem(self, key: Any) -> Column:
        """The element at ``key`` of an array, or by key of a map, as
        ``pyspark.sql.Column.getItem`` (``col[key]``, SQL's ``col[key]``): an array index is 0-based,
        and a string key of a struct names a field.

        Examples
        --------
        >>> df = spark.createDataFrame([([1, 2],)], ["l"])
        >>> df.select(df.l.getItem(0)).collect()
        [Row(value=1)]
        """
        if isinstance(key, Column):
            import warnings

            warnings.warn(
                "A column as 'key' in getItem is deprecated as of Spark 3.0, and will not "
                "be supported in the future release. Use `column[key]` or `column.key` syntax "
                "instead.",
                FutureWarning,
                stacklevel=2,
            )
        return Column(_native.call_function("__subscript", [self._c, _operand(key)]))

    def getField(self, name: Any) -> Column:
        """The field ``name`` of a struct, as ``pyspark.sql.Column.getField``.

        Examples
        --------
        >>> df = spark.sql("SELECT named_struct('a', 1, 'b', 'x') AS r")
        >>> df.select(df.r.getField("b")).show()
        +---+
        |r.b|
        +---+
        |  x|
        +---+
        >>> df.select(df.r.a).show()
        +---+
        |r.a|
        +---+
        |  1|
        +---+
        """
        if isinstance(name, Column):
            import warnings

            warnings.warn(
                "A column as 'name' in getField is deprecated as of Spark 3.0, and will not "
                "be supported in the future release. Use `column[name]` or `column.name` syntax "
                "instead.",
                FutureWarning,
                stacklevel=2,
            )
        if not isinstance(name, str):
            raise not_expected_type("name", "str", name)
        return Column(self._c.get_field(name))

    def withField(self, fieldName: str, col: Column) -> Column:
        """The struct with field ``fieldName`` added or replaced, as
        ``pyspark.sql.Column.withField``: a matching field is replaced in
        place, otherwise the field is appended last.

        Examples
        --------
        >>> from krishiv.sql.functions import lit
        >>> df = spark.sql("SELECT named_struct('b', 1, 'c', 2) AS a")
        >>> df.withColumn('a', df['a'].withField('b', lit(3))).select('a.b').show()
        +---+
        |  b|
        +---+
        |  3|
        +---+
        >>> df.withColumn('a', df['a'].withField('d', lit(4))).select('a.d').show()
        +---+
        |  d|
        +---+
        |  4|
        +---+
        """
        if not isinstance(fieldName, str):
            raise not_expected_type("fieldName", "str", fieldName)
        if not isinstance(col, Column):
            raise not_expected_type("col", "Column", col)
        return Column(self._c.with_field(fieldName, col._c))

    def dropFields(self, *fieldNames: str) -> Column:
        """The struct without the named fields, as
        ``pyspark.sql.Column.dropFields``: names that match nothing are a
        no-op.

        Examples
        --------
        >>> df = spark.sql("SELECT named_struct('b', 1, 'c', 2, 'd', 3) AS a")
        >>> df.withColumn('a', df['a'].dropFields('b')).show()
        +------+
        |     a|
        +------+
        |{2, 3}|
        +------+
        >>> df.withColumn('a', df['a'].dropFields('b', 'c')).show()
        +---+
        |  a|
        +---+
        |{3}|
        +---+
        """
        for name in fieldNames:
            if not isinstance(name, str):
                raise not_expected_type("fieldNames", "str", name)
        return Column(self._c.drop_fields(list(fieldNames)))

    def isin(self, *cols: Any) -> Column:
        """Whether this value is one of ``cols``: values, one list of them, or a DataFrame whose rows are the
        values (``struct(a, b).isin(df)`` compares ``a`` and ``b`` with its two columns)."""
        from krishiv.sql.dataframe import DataFrame

        if len(cols) == 1 and isinstance(cols[0], DataFrame):
            return Column(self._c.isin_query(cols[0]._df))
        values = cols[0] if len(cols) == 1 and isinstance(cols[0], list | tuple | set) else cols
        return Column(self._c.isin([_operand(v) for v in values]))

    def outer(self) -> Column:
        """This column, marked as one of the outer query for a subquery or a lateral join. A name the inner query
        has wins over the outer one, so give the outer DataFrame an alias when both have it."""
        return Column(self._c, self._text)

    def between(self, lowerBound: Any, upperBound: Any) -> Column:
        return Column(self._c.between(_operand(lowerBound), _operand(upperBound)))

    def when(self, condition: Column, value: Any) -> Column:
        """Appends a ``WHEN condition THEN value`` branch, as
        ``pyspark.sql.Column.when``: only on a ``when`` chain without an
        ``ELSE`` (``INVALID_WHEN_USAGE`` otherwise, as in PySpark).

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
        >>> from krishiv.sql import functions as F
        >>> df.select(df.name, F.when(df.age > 4, 1).when(df.age < 3, -1).otherwise(0)).show()
        +-----+------------------------------------------------------------+
        | name|CASE WHEN (age > 4) THEN 1 WHEN (age < 3) THEN -1 ELSE 0 END|
        +-----+------------------------------------------------------------+
        |Alice|                                                          -1|
        |  Bob|                                                           1|
        +-----+------------------------------------------------------------+
        """
        if not isinstance(condition, Column):
            raise not_expected_type("condition", "Column", condition)
        if not isinstance(self, _WhenColumn) or self._else is not None:
            raise PySparkTypeError(errorClass="INVALID_WHEN_USAGE", messageParameters={})
        return _WhenColumn([*self._branches, (condition._c, _operand(value))])

    def otherwise(self, value: Any) -> Column:
        """Sets the ``ELSE`` value of a ``when`` chain, as
        ``pyspark.sql.Column.otherwise``. Only a column built by
        :func:`krishiv.sql.functions.when` (or chained :meth:`when`) has an
        ``ELSE`` to set, and only once.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], ["age", "name"])
        >>> from krishiv.sql import functions as F
        >>> df.select(df.name, F.when(df.age > 3, 1).otherwise(0)).show()
        +-----+-------------------------------------+
        | name|CASE WHEN (age > 3) THEN 1 ELSE 0 END|
        +-----+-------------------------------------+
        |Alice|                                    0|
        |  Bob|                                    1|
        +-----+-------------------------------------+
        """
        if not isinstance(self, _WhenColumn) or self._else is not None:
            raise PySparkTypeError("otherwise() can only be applied once on a Column previously generated by when()")
        return _WhenColumn(self._branches, _operand(value))

    def alias(self, *alias: str, **kwargs: Any) -> Column:
        """This column named ``alias``. With one name, ``metadata=`` (a dict) sets the metadata of the
        resulting column; several names are for a generator."""
        metadata = kwargs.pop("metadata", None)
        if kwargs:
            raise PySparkValueError(
                errorClass="UNSUPPORTED_OPERATION",
                messageParameters={"operation": f"alias argument(s) {sorted(kwargs)}"},
            )
        if not alias:
            raise PySparkValueError(
                errorClass="ARGUMENT_REQUIRED",
                messageParameters={"arg_name": "alias", "condition": "alias() is called"},
            )
        for name in alias:
            if not isinstance(name, str):
                raise not_expected_type("alias", "str", name)
        if len(alias) > 1:
            if metadata is not None:
                raise PySparkValueError(
                    errorClass="ONLY_ALLOWED_FOR_SINGLE_COLUMN",
                    messageParameters={"arg_name": "metadata"},
                )
            # Several names are for a generator (``explode(m).alias("k", "v")``).
            return Column(self._c.alias_all(list(alias)))
        text = None if self._text is None else f"{self._text} AS {alias[0]}"
        if metadata is not None:
            return Column(self._c.alias_with_metadata(alias[0], json.dumps(metadata)), text)
        return Column(self._c.alias(alias[0]), text)

    name = alias

    def cast(self, dataType: DataType | str) -> Column:
        return Column(self._c.cast(_simple_string_of(dataType)))

    def try_cast(self, dataType: DataType | str) -> Column:
        """Casts to ``dataType``, with invalid input as NULL instead of an
        error, as ``pyspark.sql.Column.try_cast``.

        Examples
        --------
        >>> df = spark.createDataFrame([("123",), ("Bob",), (None,)], ["name"])
        >>> df.select(df.name.try_cast("int")).collect()
        [Row(name=123), Row(name=None), Row(name=None)]
        """
        return Column(self._c.try_cast(_simple_string_of(dataType)))

    astype = cast

    def transform(self, f: Callable[[Column], Column]) -> Column:
        """``f`` applied to this column, so that functions of a column chain, as
        ``pyspark.sql.Column.transform``.

        Examples
        --------
        >>> df = spark.createDataFrame([("  hello  ",)], ["t"])
        >>> df.select(df.t.transform(sf.trim).transform(sf.upper).alias("r")).collect()
        [Row(r='HELLO')]
        """
        return f(self)

    # Sort orders: Spark's defaults are nulls first ascending, nulls last descending.
    def asc(self) -> Column:
        return Column(self._c.sort_order(True, True))

    def asc_nulls_first(self) -> Column:
        return self.asc()

    def asc_nulls_last(self) -> Column:
        return Column(self._c.sort_order(True, False))

    def desc(self) -> Column:
        return Column(self._c.sort_order(False, False))

    def desc_nulls_first(self) -> Column:
        return Column(self._c.sort_order(False, True))

    def desc_nulls_last(self) -> Column:
        return self.desc()

    def over(self, window: WindowSpec) -> Column:
        """Evaluates this column as a window function over ``window``, as
        ``pyspark.sql.Column.over``: the same window expression the SQL
        ``function OVER (...)`` builds, checked when the query runs.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(1, "a"), (1, "a"), (2, "a"), (1, "b"), (2, "b"), (3, "b")], ["id", "category"])
        >>> from krishiv.sql import Window, functions as sf
        >>> window = Window.partitionBy("category").orderBy("id")
        >>> df.withColumn("row_number", sf.row_number().over(window)).show()
        +---+--------+----------+
        | id|category|row_number|
        +---+--------+----------+
        |  1|       a|         1|
        |  1|       a|         2|
        |  2|       a|         3|
        |  1|       b|         1|
        |  2|       b|         2|
        |  3|       b|         3|
        +---+--------+----------+
        """
        from krishiv.sql.window import WindowSpec

        if not isinstance(window, WindowSpec):
            raise not_expected_type("window", "WindowSpec", window)
        return Column(self._c.over(window._s))


class _WhenColumn(Column):
    """A ``CASE WHEN`` chain: ``branches`` of ``(condition, value)`` native
    columns and an optional ``ELSE`` native column. Chained :meth:`when`
    appends a branch (before the ``ELSE``, if set); :meth:`otherwise` sets
    the ``ELSE``. The native expression is rebuilt from the branches every
    time, so it is exactly the node the SQL ``CASE WHEN`` builds."""

    __slots__ = ("_branches", "_else")

    def __init__(
        self, branches: list[tuple[_native.Column, _native.Column]], else_: _native.Column | None = None
    ) -> None:
        parts: list[_native.Column] = [c for pair in branches for c in pair]
        if else_ is not None:
            parts.append(else_)
        super().__init__(_native.call_function("when", parts))
        self._branches = branches
        self._else = else_
