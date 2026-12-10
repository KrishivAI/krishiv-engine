# SPDX-License-Identifier: Apache-2.0
"""Statistics and sampling built from the engine's own aggregates and functions.

``describe``/``summary``, ``approxQuantile``, ``corr``, ``cov`` and ``freqItems`` run one engine aggregate
and finish in Python (the result is a handful of values, or a local frame of them); they follow Spark's
``StatFunctions`` and ``FrequentItems``. Sampling draws one ``rand(seed)`` per row, Spark's
``XORShiftRandom`` stream, and keeps the rows whose draw is in ``[lower, upper)`` as
``SampleExec`` does, so on one partition the rows are the ones Spark keeps for the same seed.
"""

from __future__ import annotations

import math
from decimal import Decimal
from itertools import pairwise
from typing import TYPE_CHECKING, Any

from krishiv.errors import (
    AnalysisException,
    IllegalArgumentException,
    NumberFormatException,
    PySparkValueError,
    SparkRuntimeException,
    unsupported_feature,
)
from krishiv.sql import functions as F
from krishiv.sql.column import Column

if TYPE_CHECKING:
    from krishiv.sql.dataframe import DataFrame

#: The most rows ``freqItems`` reads for a column: it counts them in the driver, one Python step per row.
FREQ_ITEMS_MAX_ROWS = 10_000_000
_INT_MAX = 2**31 - 1
_LONG_MIN, _LONG_MAX = -(2**63), 2**63 - 1
_NUMERIC = ("tinyint", "smallint", "int", "bigint", "float", "double")
DEFAULT_SUMMARY = ("count", "mean", "stddev", "min", "25%", "50%", "75%", "max")
_DEFAULT_DESCRIBE = ("count", "mean", "stddev", "min", "max")
_NAMED = ("count", "count_distinct", "approx_count_distinct", "mean", "stddev", "min", "max")
_SAMPLE_COLUMN = "__krishiv_sample_rand"
_SPARK_TYPE = {
    "string": "StringType",
    "boolean": "BooleanType",
    "binary": "BinaryType",
    "date": "DateType",
    "timestamp": "TimestampType",
    "timestamp_ntz": "TimestampNTZType",
    "int": "IntegerType",
    "bigint": "LongType",
    "smallint": "ShortType",
    "tinyint": "ByteType",
    "double": "DoubleType",
    "float": "FloatType",
}


def _is_numeric(dtype: str) -> bool:
    return dtype in _NUMERIC or dtype.startswith("decimal")


def _is_string(dtype: str) -> bool:
    """A string column, collated (``string collate UTF8_LCASE``) or not."""
    return dtype == "string" or dtype.startswith("string ")


def _is_orderable(dtype: str) -> bool:
    """Whether a column of this type may be a sort key. Spark orders every type but map, variant and calendar
    interval; the engine also sorts no array or struct key yet, so those are left out of the key too."""
    bad = ("map<", "array<", "struct<", "variant", "calendar")
    return not any(b in dtype for b in bad) and dtype not in ("interval", "map")


def _spark_type(dtype: str) -> str:
    return _SPARK_TYPE.get(dtype, dtype)


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _require(message: str) -> IllegalArgumentException:
    return IllegalArgumentException(f"requirement failed: {message}")


def _java_double(value: float) -> str:
    """A double as Java's ``Double.toString`` prints it (the shortest digits; ``1.5E7`` outside [1e-3, 1e7))."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0 or 1e-3 <= abs(value) < 1e7:
        return repr(value)
    # Digits and exponent straight from the tuple: ``normalize()`` rounds under the caller's decimal context.
    sign, digits, exponent = Decimal(repr(value)).as_tuple()
    if not isinstance(exponent, int):  # NaN / Infinity carry a letter; the finite check above rules them out
        return repr(value)
    kept = list(digits)
    while len(kept) > 1 and kept[-1] == 0:
        kept.pop()
        exponent += 1
    text = "".join(map(str, kept))
    return f"{'-' if sign else ''}{text[0]}.{text[1:] or '0'}E{int(exponent) + len(kept) - 1}"


def _decimal_percentile(value: float | None) -> str | None:
    """A percentile of a decimal column as Spark's ``summary`` prints it: the plain digits of
    ``BigDecimal.valueOf(double)``, not the column's scale (``1.0``, ``15000000``, ``0.00000010``)."""
    return None if value is None else format(Decimal(_java_double(value)), "f")


# ---- describe / summary -----------------------------------------------------------------------------------


def _percentile(statistic: str) -> float | None:
    """The fraction a ``<number>%`` statistic names, ``None`` for any other name."""
    if not statistic.endswith("%"):
        return None
    text = statistic[:-1]
    if "_" in text or not text.strip():
        raise _unrecognized(statistic)
    try:
        return float(text) / 100.0
    except ValueError:
        raise _unrecognized(statistic) from None


def _unrecognized(statistic: str) -> IllegalArgumentException:
    return IllegalArgumentException(
        f"[UNRECOGNIZED_STATISTIC] The statistic '{statistic}' is not recognized. Valid statistics include "
        "`count`, `count_distinct`, `approx_count_distinct`, `mean`, `stddev`, `min`, `max`, and percentile "
        "values. Percentile must be a numeric value followed by '%', within the range 0% to 100%. SQLSTATE: 42704",
        errorClass="UNRECOGNIZED_STATISTIC",
        messageParameters={"stats": f"'{statistic}'"},
        sqlState="42704",
    )


def _check_statistics(statistics: tuple[str, ...], last_win: bool = False) -> None:
    percentiles = [p for s in statistics if (p := _percentile(s)) is not None]
    if not all(0.0 <= p <= 1.0 for p in percentiles):
        raise _require("Percentiles must be in the range [0, 1]")
    for s in statistics:
        if _percentile(s) is None and s.lower() not in _NAMED:
            raise _unrecognized(s)
    for i, s in enumerate(statistics):
        if not last_win and s in statistics[:i]:
            raise SparkRuntimeException(
                f"[DUPLICATED_MAP_KEY] Duplicate map key {s} was found, please check the input data.\n"
                'If you want to remove the duplicated keys, you can set "spark.sql.mapKeyDedupPolicy" to '
                '"LAST_WIN" so that the key inserted at last takes precedence. SQLSTATE: 23505',
                errorClass="DUPLICATED_MAP_KEY",
                messageParameters={"key": s, "mapKeyDedupPolicy": '"spark.sql.mapKeyDedupPolicy"'},
                sqlState="23505",
            )


def _statistic_column(statistic: str, name: str, dtype: str) -> Column:
    """The aggregate of ``statistic`` over column ``name`` of type ``dtype``, as a string. As Spark, the moments
    and percentiles of a string column read it as a double that is NULL where it is not a number."""
    column = F.col(_quote(name))
    as_double = column.try_cast("double") if _is_string(dtype) else column
    lowered = statistic.lower()
    fraction = _percentile(statistic)
    if fraction is not None:
        base = column if _is_numeric(dtype) else column.cast("double")
        if _is_string(dtype):
            base = as_double
        agg = F.percentile_approx(base, fraction, 10000)
    elif lowered == "count":
        agg = F.count(column)
    elif lowered == "count_distinct":
        agg = F.countDistinct(column)
    elif lowered == "approx_count_distinct":
        agg = F.approx_count_distinct(column, 0.05)
    elif lowered == "mean":
        agg = F.avg(as_double)
    elif lowered == "stddev":
        agg = F.stddev(as_double)
    elif lowered == "min":
        agg = F.min(column)
    else:
        agg = F.max(column)
    # A percentile of a decimal column is formatted from the double once collected (`_decimal_percentile`).
    return agg.cast("double" if fraction is not None and dtype.startswith("decimal") else "string")


def summary_frame(df: DataFrame, statistics: tuple[str, ...]) -> DataFrame:
    """``df.summary(*statistics)``: a ``summary`` column of the statistic names and one string column for each
    numeric or string column, evaluated now (one engine aggregate) into a local frame."""
    from krishiv.sql.types import StringType, StructField, StructType

    policy = df.sparkSession.conf.get("spark.sql.mapKeyDedupPolicy", "EXCEPTION") or "EXCEPTION"
    last_win = policy.upper() == "LAST_WIN"
    _check_statistics(statistics, last_win=last_win)
    dtypes = [(n, t) for n, t in df.dtypes if _is_numeric(t) or _is_string(t)]
    schema = StructType(
        [StructField("summary", StringType(), True)] + [StructField(n, StringType(), True) for n, _ in dtypes]
    )
    rows: list[tuple[Any, ...]]
    if dtypes and statistics:
        width = len(dtypes)
        cells: dict[tuple[int, int], Any] = {}
        # The engine's rewrite of several DISTINCT aggregates does not take `approx_count_distinct` beside
        # them, so `count_distinct` is aggregated on its own.
        for distinct in (False, True):
            batch = [
                (i, j, _statistic_column(s, n, t).alias(f"c{i}_{j}"))
                for i, s in enumerate(statistics)
                for j, (n, t) in enumerate(dtypes)
                if (s.lower() == "count_distinct") == distinct
            ]
            if batch:
                values = df.agg(*[c for _, _, c in batch]).collect()[0]
                for k, (i, j, _) in enumerate(batch):
                    value = values[k]
                    cells[(i, j)] = _decimal_percentile(value) if isinstance(value, float) else value
        rows = [(s, *[cells[(i, j)] for j in range(width)]) for i, s in enumerate(statistics)]
    else:
        rows = [(s, *[None] * len(dtypes)) for s in statistics]
    return df.sparkSession.createDataFrame(rows, schema)


def describe_frame(df: DataFrame, cols: tuple[str, ...]) -> DataFrame:
    """``df.describe(*cols)``: ``summary`` of count, mean, stddev, min and max over the named columns."""
    if cols:
        from krishiv.sql.dataframe import _case_sensitive

        case_sensitive = _case_sensitive(df.sparkSession)
        keyed = [c if case_sensitive else c.lower() for c in cols]
        for c in cols:
            if keyed.count(c if case_sensitive else c.lower()) > 1:
                raise AnalysisException(
                    f"[AMBIGUOUS_REFERENCE] Reference `{c}` is ambiguous, could be: [`{c}`, `{c}`]. SQLSTATE: 42704",
                    errorClass="AMBIGUOUS_REFERENCE",
                    messageParameters={"name": f"`{c}`", "referenceNames": f"[`{c}`, `{c}`]"},
                    sqlState="42704",
                )
        df = df.select(*cols)
    return summary_frame(df, _DEFAULT_DESCRIBE)


# ---- approxQuantile / corr / cov --------------------------------------------------------------------------


def approx_quantile(
    df: DataFrame, columns: list[str], probabilities: list[float], relative_error: float
) -> list[list[float]]:
    """The quantiles of each of ``columns`` (a list of values for each column), as Spark's
    ``StatFunctions.multipleApproxQuantiles``: NULL and NaN are skipped."""
    if not probabilities:
        raise PySparkValueError(
            "[CANNOT_BE_EMPTY] approxQuantile needs at least one probability; `probabilities` is empty. "
            "(Spark fails with a NullPointerException here.)",
            errorClass="CANNOT_BE_EMPTY",
            messageParameters={"item": "probabilities"},
        )
    for name in columns:
        dtype = _dtype_of(df, name)
        if dtype is not None and not _is_numeric(dtype):
            raise _require(
                f"Quantile calculation for column {name} with data type {_spark_type(dtype)} is not supported."
            )
    if not columns:
        return []
    accuracy = (
        _INT_MAX
        if relative_error == 0
        else int(min(float(_INT_MAX), math.ceil(min(1.0 / relative_error, float(_INT_MAX)))))
    )
    # One scalar aggregate for each column and probability (the engine takes no array of percentages).
    aggregates = []
    for i, name in enumerate(columns):
        value = F.col(name).cast("double")
        usable = F.when(~F.isnan(value), value)
        for j, p in enumerate(probabilities):
            aggregates.append(F.percentile_approx(usable, float(p), accuracy).alias(f"q{i}_{j}"))
    row = df.agg(*aggregates).collect()[0]
    width = len(probabilities)
    result = []
    for i in range(len(columns)):
        values = [row[i * width + j] for j in range(width)]
        result.append([] if any(v is None for v in values) else [float(v) for v in values])
    return result


def _dtype_of(df: DataFrame, name: str) -> str | None:
    """The type of column ``name``, matched as the session's resolver matches names (case-insensitively
    unless ``spark.sql.caseSensitive`` is on), else of the reference resolved as a column expression; ``None``
    when it does not resolve."""
    case_sensitive = (df.sparkSession.conf.get("spark.sql.caseSensitive", "false") or "false").lower() == "true"
    for column, dtype in df.dtypes:
        if column == name or (not case_sensitive and column.lower() == name.lower()):
            return dtype
    try:  # a qualified, nested or quoted reference: resolve it with a schema-only projection
        return df.select(F.col(name)).dtypes[0][1]
    except Exception:  # an unresolved name is reported by the caller's own query
        return None


def _require_numeric(df: DataFrame, name: str, what: str) -> None:
    dtype = _dtype_of(df, name)
    if dtype is not None and not _is_numeric(dtype):
        raise _require(f"Currently {what} calculation for columns with dataType {dtype} not supported.")


def _filled(name: str) -> Column:
    """The column as a double, with NULL read as 0.0 (Spark replaces NULL before ``corr`` and ``cov``)."""
    return F.coalesce(F.col(name).cast("double"), F.lit(0.0))


def corr(df: DataFrame, col1: str, col2: str) -> float:
    """The Pearson correlation of two numeric columns, NaN where it is undefined; NULL values count as 0.0."""
    _require_numeric(df, col1, "correlation")
    _require_numeric(df, col2, "correlation")
    value = df.agg(F.corr(_filled(col1), _filled(col2)).alias("v")).collect()[0][0]
    return math.nan if value is None else float(value)


def cov(df: DataFrame, col1: str, col2: str) -> float:
    """The sample covariance of two numeric columns, 0.0 where it is undefined; NULL values count as 0.0."""
    _require_numeric(df, col1, "covariance")
    _require_numeric(df, col2, "covariance")
    value = df.agg(F.covar_samp(_filled(col1), _filled(col2)).alias("v")).collect()[0][0]
    return 0.0 if value is None else float(value)


# ---- freqItems ------------------------------------------------------------------------------------------------


class _Nan:
    """A NaN key: NaN never equals itself in Spark's counter map, so each one is its own key."""


_NESTED_NAN = ("float", "nan")  # NaN inside an array: equal arrays hold equal NaNs (GenericArrayData.equals)


def _hashable(value: Any, nested: bool = False) -> Any:
    if isinstance(value, float) and math.isnan(value):
        return _NESTED_NAN if nested else _Nan()
    if isinstance(value, list | tuple):
        return (type(value).__name__, *[_hashable(v, True) for v in value])
    if isinstance(value, dict):
        return ("dict", *[(repr(k), _hashable(v, True)) for k, v in value.items()])
    return value


def _count_item(counts: dict[Any, int], originals: dict[Any, Any], value: Any, size: int) -> None:
    """One row of Spark's ``CollectFrequentItems.add`` (a count of one)."""
    key = _hashable(value)
    if key in counts:
        counts[key] += 1
    elif len(counts) < size:
        counts[key] = 1
        originals[key] = value
    else:
        smallest = min(counts.values()) if counts else 0
        if 1 - smallest >= 0:
            counts[key] = 1
            originals[key] = value
            for gone in [k for k, v in counts.items() if v <= smallest]:
                del counts[gone]
                del originals[gone]
            for k in counts:
                counts[k] -= smallest
        else:
            for k in counts:
                counts[k] -= 1


def frequent_items(df: DataFrame, cols: list[str], support: float) -> DataFrame:
    """``freqItems``: Spark's ``CollectFrequentItems`` counting (Karp, Schenker and Papadimitriou) over each
    column in row order, so on one partition the items are those Spark keeps (the order of the items is not
    Spark's hash order). The column is read into Python; the result is a local one-row frame."""
    from krishiv.sql.types import ArrayType, StructField, StructType

    if not (1e-4 <= support <= 1.0):
        raise _require(f"Support must be in [1e-4, 1], but got {_java_double(support)}.")
    size = int(1 / support)
    fields = []
    result: list[Any] = []
    plain = True
    for name in cols:
        column = df.select(F.col(name))
        fields.append(StructField(f"{name}_freqItems", ArrayType(column.schema.fields[0].dataType, True), False))
        counts: dict[Any, int] = {}
        originals: dict[Any, Any] = {}
        # Read one row past the cap, so an input over it is refused without collecting all of it.
        rows = column.limit(FREQ_ITEMS_MAX_ROWS + 1).collect()
        if len(rows) > FREQ_ITEMS_MAX_ROWS:
            raise unsupported_feature(
                f"DataFrame.freqItems over more than {FREQ_ITEMS_MAX_ROWS} rows (it counts in the driver, "
                "one Python step per row)"
            )
        for (value,) in rows:
            _count_item(counts, originals, value, size)
        result.append(list(originals.values()))
        plain = plain and all(v is None or isinstance(v, bool | int | float | str) for v in originals.values())
    if plain:
        # One row of array literals, cast to the columns' types (the array literal of no items is untyped).
        items = [
            F.array(*[F.lit(v) for v in values]).cast(f.dataType.simpleString()).alias(f.name)
            for values, f in zip(result, fields, strict=True)
        ]
        return df.sparkSession.range(1).select(*items)
    return df.sparkSession.createDataFrame([tuple(result)], StructType(fields))


# ---- sampling ---------------------------------------------------------------------------------------------------


def check_seed(seed: int) -> int:
    """``seed`` as a 64-bit integer; Spark parses it as a Scala ``Long``."""
    if not _LONG_MIN <= seed <= _LONG_MAX:
        raise NumberFormatException(f'For input string: "{seed}"')
    return seed


def _sample_column(df: DataFrame) -> str:
    """A name for the temporary draw column that no column of ``df`` has, under the session's case rule."""
    from krishiv.sql.dataframe import _case_sensitive

    fold = (lambda n: n) if _case_sensitive(df.sparkSession) else str.lower
    taken = {fold(c) for c in df.columns}
    name = _SAMPLE_COLUMN
    while fold(name) in taken:
        name += "_"
    return name


def sample_range(df: DataFrame, lower: float, upper: float, seed: int) -> DataFrame:
    """The rows whose ``rand(seed)`` draw is in ``[lower, upper)``: Spark's ``SampleExec`` without replacement.
    The draw comes from ``XORShiftRandom(seed + partition)``, one per row in row order."""
    sample = _sample_column(df)
    drawn = df.select(F.col("*"), F.rand(check_seed(seed)).alias(sample))
    draw = F.col(f"`{sample}`")
    keep = (draw >= F.lit(lower)) & (draw < F.lit(upper)) if lower > 0.0 else draw < F.lit(upper)
    if upper - lower <= 0.0:
        keep = F.lit(False)
    return drawn.filter(keep).drop(sample)


def sample(df: DataFrame, with_replacement: bool, fraction: float, seed: int) -> DataFrame:
    """``DataFrame.sample`` after its arguments are parsed."""
    eps = 1e-6
    if with_replacement:
        if not fraction >= 0.0:
            raise _require(f"Sampling fraction ({_java_double(fraction)}) must be nonnegative with replacement")
        raise unsupported_feature(
            "DataFrame.sample with replacement (Spark's per-row Poisson draw is not reproduced, "
            "and an approximation would give a different row multiset silently)"
        )
    if not (fraction >= 0.0 - eps and fraction <= 1.0 + eps):
        raise _require(f"Sampling fraction ({_java_double(fraction)}) must be on interval [0, 1] without replacement")
    return sample_range(df, 0.0, fraction, seed)


def _key_kind(key: Any) -> str:
    """``string``, ``boolean`` or ``number``: the kind of a stratum key (Python's ``bool`` is an ``int``, so it is
    tested first)."""
    if isinstance(key, bool):
        return "boolean"
    return "string" if isinstance(key, str) else "number"


def _column_kind(dtype: str) -> str:
    """The kind of a stratum column's type name, as :func:`_key_kind` names a key's."""
    if _is_string(dtype):
        return "string"
    return "boolean" if dtype == "boolean" else "number"


def stratified_sample(df: DataFrame, strata: Column, fractions: list[tuple[Any, float]], seed: int) -> DataFrame:
    """``sampleBy``: a row is kept when its ``rand(seed)`` draw is below its stratum's fraction (0 for a stratum
    that is not listed); every row consumes one draw whatever its stratum, as Spark's."""
    fraction: Column | None = None
    # Spark looks the stratum up in a typed map: a string column matches only string keys, any other only
    # numbers (SQL's `=` would coerce `'1'` and `1`).
    kind = df.select(strata.alias("__krishiv_stratum")).dtypes[0][1]
    key_kind = _column_kind(kind)
    fractions = [(k, f) for k, f in fractions if _key_kind(k) == key_kind]
    for stratum, wanted in fractions:
        hit = strata == F.lit(stratum)
        fraction = F.when(hit, F.lit(wanted)) if fraction is None else fraction.when(hit, F.lit(wanted))
    chosen = F.lit(0.0) if fraction is None else fraction.otherwise(F.lit(0.0))
    sample = _sample_column(df)
    drawn = df.select(F.col("*"), F.rand(check_seed(seed)).alias(sample))
    return drawn.filter(F.col(f"`{sample}`") < chosen).drop(sample)


def random_split(df: DataFrame, weights: list[float], seed: int) -> list[DataFrame]:
    """``randomSplit``: the rows ordered within each partition by every sortable column (so a split does not
    depend on the input order), each split the rows whose one shared draw falls in its slice of the normalised
    weights."""
    if any(math.isnan(w) or math.isinf(w) for w in weights):
        raise _require(f"Weights must be finite, but got [{','.join(_java_double(float(w)) for w in weights)}]")
    # Scaled by the largest weight, so finite weights whose sum would overflow still normalise.
    scale = max(weights, default=0.0)
    if scale > 0.0:
        weights = [w / scale for w in weights]
    total = sum(weights)
    if not total > 0.0:
        shown = ",".join(_java_double(float(w)) for w in weights)
        raise _require(f"Sum of weights must be positive, but got [{shown}]")
    bounds = [0.0]
    for w in weights:
        bounds.append(bounds[-1] + w / total)
    sortable = [n for n, t in df.dtypes if _is_orderable(t)]
    # Spark sorts within each partition (no exchange); a column list of none is cached instead.
    ordered = (
        df._new(df._df.sort_within_partitions([F.col(_quote(n))._c for n in sortable])) if sortable else df.cache()
    )
    return [sample_range(ordered, lo, hi, seed) for lo, hi in pairwise(bounds)]


__all__ = [
    "approx_quantile",
    "corr",
    "cov",
    "describe_frame",
    "frequent_items",
    "random_split",
    "sample",
    "stratified_sample",
    "summary_frame",
]
