# SPDX-License-Identifier: Apache-2.0
"""The Python UDF facades (design P2-T059 unit 2c): ``udf``, ``pandas_udf``, ``arrow_udf``,
``UserDefinedFunction`` and ``spark.udf.register``, over the embedded runtime.

Spark facts are cited from the PySpark 4.2.0 sdist (``pyspark/...:line``). The pandas cases need the
``pandas`` extra (``uv run --group dev --extra pandas pytest``) and skip without it; without pandas, Spark's
``udf`` falls back to ``SQL_BATCHED_UDF`` with a ``RuntimeWarning`` (``sql/udf.py:114-124``), which Krishiv runs
Arrow-batched (the documented divergence).
"""

from __future__ import annotations

import datetime
import importlib.util
import subprocess
import sys
import textwrap
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from krishiv.errors import PySparkException, PySparkTypeError
from krishiv.sql import SparkSession
from krishiv.sql import functions as F
from krishiv.sql.types import (
    ArrayType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from krishiv.sql.udf import UserDefinedFunction

HAVE_PANDAS = importlib.util.find_spec("pandas") is not None
if HAVE_PANDAS:
    # At module level: the UDFs' string annotations (`from __future__ import annotations`) resolve in the
    # module's globals (`typing.get_type_hints`, `sql/pandas/functions.py:934-939`).
    import pandas as pd
needs_pandas = pytest.mark.skipif(not HAVE_PANDAS, reason="the pandas extra is not installed")

pytestmark = [
    # Without pandas `udf` warns once, naming the missing package; Krishiv says it
    # runs the pickled kind Arrow-batched; both are covered by their own tests below.
    pytest.mark.filterwarnings("ignore:Krishiv runs Python UDFs on the Arrow path only:UserWarning"),
]


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    # The UDF pool is process-wide and sized by the session making the first call: 4 threads, as in
    # `test_python_udf_runtime.py`, whose `thread_safe` control needs more than one. The session is the
    # active one while the module runs, as `udf` reads the active session's conf (`sql/udf.py:101-110`).
    from krishiv import _native
    from krishiv.sql import session as _session

    config = [("krishiv.python.udf.threads", "4")]
    created = SparkSession(_native.Session(config), config)
    previous, _session._active = _session._active, created
    try:
        yield created
    finally:
        _session._active = previous


def _values(rows: list[Any]) -> list[Any]:
    return [r[0] for r in rows]


# --- the facade forms and their column names ---


def test_the_decorator_forms_and_their_column_names(spark: SparkSession) -> None:
    # `sql/functions/builtin.py:30489-30507`: `slen(name)` (aliased there), `to_upper(name)`, `add_one(age)`.
    slen = F.udf(lambda s: len(s), IntegerType())

    @F.udf
    def to_upper(s: Any) -> Any:
        if s is not None:
            return s.upper()

    @F.udf(returnType=IntegerType())
    def add_one(x: Any) -> Any:
        if x is not None:
            return x + 1

    @F.udf("int")
    def times_two(x: Any) -> Any:
        return None if x is None else x * 2

    df = spark.sql("SELECT 1 AS id, 'John Doe' AS name, 21 AS age")
    out = df.select(slen("name").alias("slen(name)"), to_upper("name"), add_one("age"), times_two(df.age))
    assert out.columns == ["slen(name)", "to_upper(name)", "add_one(age)", "times_two(age)"]
    assert [tuple(r) for r in out.collect()] == [(8, "JOHN DOE", 22, 42)]


def test_a_lambda_is_named_lambda(spark: SparkSession) -> None:
    # The name is `func.__name__` (`sql/udf.py:204-206`), so `<lambda>` for a lambda.
    f = F.udf(lambda x: x + 1, LongType())
    assert f.__name__ == "<lambda>"
    df = spark.range(3).select(f("id"))
    assert df.columns == ["<lambda>(id)"]
    assert sorted(_values(df.collect())) == [1, 2, 3]


def test_return_type_defaults_to_string_and_takes_a_ddl_string_or_a_data_type(spark: SparkSession) -> None:
    # `udf`'s `returnType` defaults to `StringType()` (`sql/functions/builtin.py:30453-30458`); a DDL
    # string is parsed when `returnType` is first read (`sql/udf.py:391-402`).
    default = F.udf(lambda x: x)
    assert default.returnType == StringType()
    as_string = F.udf(lambda x: x, "array<int>")
    assert as_string.returnType == ArrayType(IntegerType())
    as_type = F.udf(lambda x: x, DoubleType())
    assert as_type.returnType == DoubleType()
    # A default-string UDF over a number returns its text (`LocalDataToArrowConversion`'s string
    # coercion, `sql/conversion.py:744-760`).
    assert sorted(_values(spark.range(2).select(default("id")).collect())) == ["0", "1"]


def test_udf_attributes_are_sparks(spark: SparkSession) -> None:
    # `_wrapped` (`sql/udf.py:515-548`) carries func, returnType, evalType, deterministic,
    # asNondeterministic and _unwrapped.
    def plus(x: Any) -> Any:
        return x + 1

    f = F.udf(plus, "bigint")
    assert f.func is plus
    assert f.deterministic is True
    assert f.evalType == (101 if HAVE_PANDAS else 100)
    assert isinstance(f._unwrapped, UserDefinedFunction)
    explicit = F.udf(plus, "bigint", useArrow=True)
    assert explicit.evalType == (101 if HAVE_PANDAS else 100)


def test_use_arrow_false_keeps_sparks_eval_type_and_warns_of_the_divergence(spark: SparkSession) -> None:
    # `useArrow=False` is `SQL_BATCHED_UDF` (`sql/udf.py:137-143`); Krishiv runs it Arrow-batched.
    with pytest.warns(UserWarning, match="Arrow path only"):
        f = F.udf(lambda x: x * 3, "bigint", useArrow=False)
    assert f.evalType == 100
    assert sorted(_values(spark.range(3).select(f("id")).collect())) == [0, 3, 6]


def test_arrow_disabled_by_conf_gives_the_batched_kind(spark: SparkSession) -> None:
    # `spark.sql.execution.pythonUDF.arrow.enabled=false` with `useArrow=None` (`sql/udf.py:101-110`).
    spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", "false")
    try:
        with pytest.warns(UserWarning, match="Arrow path only"):
            f = F.udf(lambda x: -x, "bigint")
        assert f.evalType == 100
        assert sorted(_values(spark.range(2).select(f("id")).collect())) == [-1, 0]
    finally:
        spark.conf.unset("spark.sql.execution.pythonUDF.arrow.enabled")


def test_as_nondeterministic_clears_deterministic(spark: SparkSession) -> None:
    # `asNondeterministic` (`sql/udf.py:550-560`, exposed by `_wrapped`, `:544-546`).
    f = F.udf(lambda x: x, "bigint")
    g = f.asNondeterministic()
    assert g.deterministic is False
    assert f.deterministic is True
    assert sorted(_values(spark.range(2).select(g("id")).collect())) == [0, 1]


# Named arguments: column names and errors are from Spark 4.0.0, 4.1.0 and 4.2.0 runs.


def test_keyword_arguments_reach_the_function_by_name(spark: SparkSession) -> None:
    def minus(a: Any, b: Any = 0) -> Any:
        return a - b

    f = spark.udf.register("kw_minus", minus, "bigint")
    df = spark.sql("SELECT 1L AS k, 10L AS v")
    out = df.select(f("k", "v"), f(b="k", a="v"), f("k", b="v"), f(a="v"))
    assert out.columns == ["kw_minus(k, v)", "kw_minus(b => k, a => v)", "kw_minus(k, b => v)", "kw_minus(a => v)"]
    assert [tuple(r) for r in out.collect()] == [(-9, 9, -9, 10)]
    out = spark.sql("SELECT kw_minus(b => k, a => v), kw_minus(k, b => v) FROM (SELECT 1L AS k, 10L AS v)")
    assert [tuple(r) for r in out.collect()] == [(9, -9)]


def test_kwargs_keep_the_call_order_and_the_case_of_names(spark: SparkSession) -> None:
    f = F.udf(lambda *args, **kwargs: f"{args} {list(kwargs.items())}", "string")
    df = spark.sql("SELECT 1 AS k, 2 AS v").select(f("k", Zz="v", b="k"))
    assert _values(df.collect()) == ["(1,) [('Zz', 2), ('b', 1)]"]


def test_keyword_arguments_of_an_arrow_udf(spark: SparkSession) -> None:
    f = F.arrow_udf(lambda a, b: pc.subtract(a, b), "bigint", F.ArrowUDFType.SCALAR)  # ty: ignore[unresolved-attribute]
    df = spark.sql("SELECT 1L AS k, 10L AS v").select(f(b="k", a="v"))
    assert _values(df.collect()) == [9]


@needs_pandas
def test_keyword_arguments_of_pandas_udfs(spark: SparkSession) -> None:
    df = spark.sql("SELECT * FROM VALUES (1L, 10L), (2L, 20L) AS t(k, v)")
    scalar = F.pandas_udf(lambda a, b: a - b, "bigint", F.PandasUDFType.SCALAR)
    assert sorted(_values(df.select(scalar(b="k", a="v")).collect())) == [9, 18]
    total = F.pandas_udf(lambda a, b: int(a.sum() - b.sum()), "bigint", F.PandasUDFType.GROUPED_AGG)
    assert _values(df.agg(total(b="k", a="v")).collect()) == [27]


def test_wrong_keyword_arguments_fail_as_in_spark(spark: SparkSession) -> None:
    f = F.udf(lambda a, b=0: a, "bigint")
    df = spark.range(1)
    with pytest.raises(PySparkException, match="unexpected keyword argument 'c'"):
        df.select(f("id", c="id")).collect()
    with pytest.raises(PySparkException, match="multiple values for argument 'a'"):
        df.select(f("id", a="id")).collect()
    spark.udf.register("kw_first", f)
    with pytest.raises(PySparkException, match="DOUBLE_NAMED_ARGUMENT_REFERENCE"):
        spark.sql("SELECT kw_first(a => id, a => id) FROM range(1)").collect()
    with pytest.raises(PySparkException, match="UNEXPECTED_POSITIONAL_ARGUMENT"):
        spark.sql("SELECT kw_first(a => id, id) FROM range(1)").collect()


# --- spark.udf.register ---


def test_register_a_function_then_sql_and_the_dataframe(spark: SparkSession) -> None:
    # `sql/udf.py:621-631`: string by default; `stringLengthString(test)` and `stringLengthString(text)`.
    strlen = spark.udf.register("stringLengthString", lambda x: len(x))
    df = spark.sql("SELECT stringLengthString('test')")
    assert df.columns == ["stringLengthString(test)"]
    assert _values(df.collect()) == ["4"]
    df = spark.sql("SELECT 'foo' AS text").select(strlen("text"))
    assert df.columns == ["stringLengthString(text)"]
    assert _values(df.collect()) == ["3"]
    spark.udf.register("stringLengthInt", lambda x: len(x), IntegerType())
    assert _values(spark.sql("SELECT stringLengthInt('test')").collect()) == [4]


def test_register_a_udf_keeps_its_type_and_determinism(spark: SparkSession) -> None:
    # `sql/udf.py:644-657`.
    slen = F.udf(lambda s: len(s), IntegerType())
    registered = spark.udf.register("slen", slen)
    assert _values(spark.sql("SELECT slen('test')").collect()) == [4]
    assert registered.returnType == IntegerType()
    nondet = spark.udf.register("nondet_id", F.udf(lambda x: x, "bigint").asNondeterministic())
    assert nondet.deterministic is False
    assert sorted(_values(spark.sql("SELECT nondet_id(id) FROM range(2)").collect())) == [0, 1]


def test_register_a_udf_with_a_return_type_is_refused(spark: SparkSession) -> None:
    # `CANNOT_SPECIFY_RETURN_TYPE_FOR_UDF` (`sql/udf.py:681-686`).
    with pytest.raises(PySparkTypeError) as caught:
        spark.udf.register("x", F.udf(lambda s: s), "int")
    assert caught.value.getCondition() == "CANNOT_SPECIFY_RETURN_TYPE_FOR_UDF"


def test_an_unregistered_udf_is_not_callable_from_sql(spark: SparkSession) -> None:
    # Only `spark.udf.register` makes a name SQL-callable (`sql/udf.py:726`).
    def not_registered_plus(x: Any) -> Any:
        return x + 1

    f = F.udf(not_registered_plus, "bigint")
    assert _values(spark.range(1).select(f("id")).collect()) == [1]
    for query in ("SELECT not_registered_plus(id) FROM range(1)", "SELECT `<lambda>`(id) FROM range(1)"):
        with pytest.raises(PySparkException) as caught:
            spark.sql(query).collect()
        assert caught.value.getCondition() == "UNRESOLVED_ROUTINE", query


def test_a_udf_runs_in_another_session(spark: SparkSession) -> None:
    f = F.udf(lambda x: x * 10, "bigint")
    other = spark.newSession()
    assert sorted(_values(other.range(2).select(f("id")).collect())) == [0, 10]
    assert sorted(_values(spark.range(2).select(f("id")).collect())) == [0, 10]


# --- each eval type over each type, nulls in and out ---

_TYPES_QUERY = """
SELECT * FROM (
  SELECT 1 AS i, 'x' AS s, 1.5D AS d, CAST(1.25 AS DECIMAL(10,2)) AS dec, DATE'2024-01-02' AS dt,
         TIMESTAMP'2024-01-02 03:04:05' AS ts, array(1, 2) AS arr, named_struct('a', 1, 'b', 'y') AS st, 0 AS k
  UNION ALL
  SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1
) ORDER BY k
"""

_COLUMNS = [
    ("i", IntegerType()),
    ("s", StringType()),
    ("d", DoubleType()),
    ("dec", DecimalType(10, 2)),
    ("dt", DateType()),
    ("ts", TimestampType()),
    ("arr", ArrayType(IntegerType())),
    ("st", StructType([StructField("a", IntegerType()), StructField("b", StringType())])),
]

_EXPECTED = [
    1,
    "x",
    1.5,
    Decimal("1.25"),
    datetime.date(2024, 1, 2),
    datetime.datetime(2024, 1, 2, 3, 4, 5),
    [1, 2],
    (1, "y"),
]


def _check_identity(spark: SparkSession, make: Any, null_struct: Any = None) -> None:
    df = spark.sql(_TYPES_QUERY)
    for (name, data_type), expected in zip(_COLUMNS, _EXPECTED, strict=True):
        f = make(data_type)
        rows = df.select(f(name)).collect()
        got = _values(rows)
        first = tuple(got[0]) if isinstance(got[0], tuple) else got[0]
        assert first == expected, (name, got)
        if name == "st" and null_struct is not None:
            assert tuple(got[1]) == null_struct, (name, got)
        else:
            assert got[1] is None, (name, got)


def test_arrow_batched_round_trips_every_type_and_null(spark: SparkSession) -> None:
    _check_identity(spark, lambda t: F.udf(lambda v: v, t))


def test_arrow_udf_round_trips_every_type_and_null(spark: SparkSession) -> None:
    _check_identity(spark, lambda t: F.arrow_udf(lambda a: a, t))


@needs_pandas
def test_pandas_udf_round_trips_every_type_and_null(spark: SparkSession) -> None:
    # A struct reaches a pandas UDF as a DataFrame (`worker.py:2467-2475`, `df_for_struct`), where a NULL
    # struct is a row of NULL fields: it comes back as a struct of NULLs, not a NULL struct.
    _check_identity(spark, lambda t: F.pandas_udf(lambda s: s, t), null_struct=(None, None))


def test_arrow_batched_converts_results_to_the_declared_type(spark: SparkSession) -> None:
    struct = F.udf(lambda i: {"a": i, "b": str(i)}, "struct<a:bigint,b:string>")
    rows = spark.range(2).select(struct("id")).collect()
    assert sorted(tuple(r[0]) for r in rows) == [(0, "0"), (1, "1")]
    as_dict = F.udf(lambda i: {str(i): i}, "map<string,bigint>")
    assert sorted(_values(spark.range(2).select(as_dict("id")).collect()), key=str) == [{"0": 0}, {"1": 1}]


def test_a_zero_argument_udf_gives_one_value_per_row(spark: SparkSession) -> None:
    seven = F.udf(lambda: 7, "int")
    assert _values(spark.range(3).select(seven()).collect()) == [7, 7, 7]


# --- the arrow and pandas kinds ---


def test_arrow_udf_works_on_whole_arrays(spark: SparkSession) -> None:
    @F.arrow_udf("bigint")
    def plus_one(a: pa.Array) -> pa.Array:
        return pc.call_function("add", [a, 1])

    assert plus_one.evalType == 250
    df = spark.range(3).select(plus_one("id"))
    assert df.columns == ["plus_one(id)"]
    assert sorted(_values(df.collect())) == [1, 2, 3]


def test_arrow_udf_gets_sparks_string_type_not_a_view(spark: SparkSession) -> None:
    seen: list[Any] = []

    def kind(a: pa.Array) -> pa.Array:
        seen.append(a.type)
        return pc.call_function("utf8_upper", [a])

    f = F.arrow_udf(kind, "string")
    assert _values(spark.sql("SELECT 'ab' AS s").select(f("s")).collect()) == ["AB"]
    assert seen == [pa.string()]


def test_arrow_udf_returning_no_pyarrow_array_is_refused(spark: SparkSession) -> None:
    # Krishiv imports pyarrow's own arrays only (design "Trusted producer").
    f = F.arrow_udf(lambda a: set(a.to_pylist()), "bigint")
    with pytest.raises(PySparkException, match="UDF_RETURN_TYPE") as caught:
        spark.range(3).select(f("id")).collect()
    assert caught.value.getCondition() == "PYTHON_EXCEPTION"


def test_arrow_udf_returning_an_ndarray_subclass_is_refused(spark: SparkSession) -> None:
    np = pytest.importorskip("numpy")

    class Exporting(np.ndarray):
        def __arrow_array__(self, type: Any = None) -> Any:
            raise AssertionError("a subclass's own Arrow export must not run")

    f = F.arrow_udf(lambda a: np.array(a.to_pylist()).view(Exporting), "bigint")
    with pytest.raises(PySparkException, match="UDF_RETURN_TYPE"):
        spark.range(3).select(f("id")).collect()


def test_a_udf_inferred_from_arrow_type_hints_is_an_arrow_udf(spark: SparkSession) -> None:
    # `udf` with `pa.Array -> pa.Array` hints is `ArrowUDFType.SCALAR` (`sql/functions/builtin.py:30558-30565`,
    # `sql/pandas/typehints.py:380-403`). Inferring tries pandas first, so it needs pandas.
    @F.udf(returnType=IntegerType())
    def pa_calc(a: pa.Array, b: pa.Array) -> pa.Array:
        return pc.call_function("add", [a, pc.call_function("multiply", [b, 10])])

    if HAVE_PANDAS:
        assert pa_calc.evalType == F.ArrowUDFType.SCALAR
    df = spark.sql("SELECT 1 AS a, 2 AS b").select(pa_calc("a", "b"))
    assert _values(df.collect()) == [21]


def test_pandas_udf_needs_a_return_type() -> None:
    # `CANNOT_BE_NONE` (`sql/pandas/functions.py:817-821`), checked after pandas is found.
    if not HAVE_PANDAS:
        with pytest.raises(PySparkException) as caught:
            F.pandas_udf(lambda s: s, "int")
        assert caught.value.getCondition() == "PACKAGE_NOT_INSTALLED"
        return
    with pytest.raises(PySparkTypeError) as caught:
        F.pandas_udf(lambda s: s)
    assert caught.value.getCondition() == "CANNOT_BE_NONE"


@needs_pandas
def test_pandas_udf_over_a_series(spark: SparkSession) -> None:
    @F.pandas_udf("bigint")
    def add_one(s: pd.Series) -> pd.Series:
        assert isinstance(s, pd.Series)
        return s + 1

    assert add_one.evalType == F.PandasUDFType.SCALAR
    spark.udf.register("add_one_pd", add_one)
    # `sql/udf.py:661-667`: `add_one(id)` = 1, 2, 3.
    rows = spark.sql("SELECT add_one_pd(id) FROM range(3)").collect()
    assert sorted(_values(rows)) == [1, 2, 3]
    df = spark.range(3).select(add_one("id"))
    assert df.columns == ["add_one(id)"]
    assert sorted(_values(df.collect())) == [1, 2, 3]


@needs_pandas
def test_pandas_udf_of_the_wrong_length_fails(spark: SparkSession) -> None:
    # `SCHEMA_MISMATCH_FOR_PANDAS_UDF` (`worker.py:394-403`).
    f = F.pandas_udf(lambda s: s.iloc[:1], "bigint")
    with pytest.raises(PySparkException, match="SCHEMA_MISMATCH_FOR_PANDAS_UDF"):
        spark.range(3).select(f("id")).collect()


def test_an_arrow_udf_of_the_wrong_length_fails(spark: SparkSession) -> None:
    f = F.arrow_udf(lambda a: pa.array([1]), "bigint")
    with pytest.raises(PySparkException, match="SCHEMA_MISMATCH_FOR_PANDAS_UDF"):
        spark.range(3).select(f("id")).collect()


# --- stream export ---


def _read_stream_in_a_child(get_next_type: str, on_thread: bool, subinterpreter: bool = False) -> None:
    # Reads a UDF query's C stream through ctypes in a child process (a hang there cannot hang this one), the
    # get_next call typed `get_next_type`, on a second thread while the main thread runs Python if `on_thread`.
    code = (
        textwrap.dedent(
            """
        import ctypes
        import pyarrow.compute as pc
        from krishiv.sql import SparkSession, functions as F

        class ArrowArray(ctypes.Structure):
            pass

        ArrowArray._fields_ = [
            ("length", ctypes.c_int64), ("null_count", ctypes.c_int64), ("offset", ctypes.c_int64),
            ("n_buffers", ctypes.c_int64), ("n_children", ctypes.c_int64), ("buffers", ctypes.c_void_p),
            ("children", ctypes.c_void_p), ("dictionary", ctypes.c_void_p),
            ("release", ctypes.CFUNCTYPE(None, ctypes.POINTER(ArrowArray))), ("private_data", ctypes.c_void_p),
        ]

        class Stream(ctypes.Structure):
            pass

        Stream._fields_ = [
            ("get_schema", ctypes.c_void_p),
            ("get_next", ctypes.GET_NEXT_TYPE(ctypes.c_int, ctypes.POINTER(Stream), ctypes.POINTER(ArrowArray))),
            ("get_last_error", ctypes.c_void_p),
            ("release", ctypes.PYFUNCTYPE(None, ctypes.POINTER(Stream))),
            ("private_data", ctypes.c_void_p),
        ]

        if SUBINTERPRETER:
            try:
                import _interpreters as subinterpreters
            except ImportError:
                import _xxsubinterpreters as subinterpreters
            subinterpreters.create()  # from now on PyGILState_Check answers 1 on every thread
        spark = SparkSession.builder.getOrCreate()
        spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "50")
        plus = F.arrow_udf(lambda a: pc.call_function("add", [a, 1]), "bigint")
        capsule = spark.range(0, 100000, 1, 4).select(plus("id")).__arrow_c_stream__()
        get = ctypes.pythonapi.PyCapsule_GetPointer
        get.restype = ctypes.c_void_p
        get.argtypes = [ctypes.py_object, ctypes.c_char_p]
        stream = ctypes.cast(get(capsule, b"arrow_array_stream"), ctypes.POINTER(Stream))
        result = {}

        def read():
            rows = 0
            while True:
                out = ArrowArray()
                assert stream.contents.get_next(stream, ctypes.byref(out)) == 0
                if not out.release:
                    break
                rows += out.length
                out.release(ctypes.byref(out))
                _ = [str(i) for i in range(64)]
            result["rows"] = rows

        if ON_THREAD:
            import threading
            import time

            reader = threading.Thread(target=read)
            reader.start()
            spins, deadline = 0, time.monotonic() + 60
            while reader.is_alive() and time.monotonic() < deadline:
                # This thread holds the GIL between switch intervals and churns objects: two threads running
                # Python at once (a detach that released a GIL this reader did not hold) corrupts refcounts.
                spins += len({i: [i] * 4 for i in range(64)})
            reader.join(60)
        else:
            read()
        assert result.get("rows") == 100000, result
        print("ok")
        """
        )
        .replace("GET_NEXT_TYPE", get_next_type)
        .replace("ON_THREAD", str(on_thread))
        .replace("SUBINTERPRETER", str(subinterpreter))
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.strip() == "ok"


def test_a_stream_read_with_the_gil_held_finishes() -> None:
    # Design §2.5 "Stream export": the C stream's get_next, called from a thread holding the GIL (a ctypes
    # PYFUNCTYPE call keeps it), must not block the UDF pool. Run in a child process: without the detach the
    # holder never lets go of the GIL, so nothing in this process could time it out.
    _read_stream_in_a_child("PYFUNCTYPE", on_thread=False)


def test_a_stream_read_with_the_gil_released_while_another_thread_holds_it_finishes() -> None:
    # Review 2c B1: get_next on a thread that released the GIL (a CFUNCTYPE call releases it) while the main
    # thread runs Python. The detach must see that this thread is not attached and leave the other thread's
    # state alone (on 3.11 the current thread state is process-global).
    _read_stream_in_a_child("CFUNCTYPE", on_thread=True)


@pytest.mark.skipif(
    sys.version_info < (3, 12), reason="3.11's probe is PyGILState_Check, which a subinterpreter defeats"
)
def test_a_stream_read_with_the_gil_released_after_a_subinterpreter_was_created_finishes() -> None:
    # T098b I1: once any subinterpreter exists PyGILState_Check answers 1 on every thread (measured on
    # 3.11-3.14), so the probe must not rely on it where the thread state is per thread (3.12+).
    _read_stream_in_a_child("CFUNCTYPE", on_thread=True, subinterpreter=True)


# --- unit 3a: bugs the adapted PySpark tests found ---


def test_catalog_register_function_is_the_deprecated_alias_of_udf_register(spark: SparkSession) -> None:
    # `pyspark/sql/catalog.py:1272-1287`: a FutureWarning, then `spark.udf.register`.
    with pytest.warns(FutureWarning, match="Deprecated in 2.3.0"):
        f = spark.catalog.registerFunction("cat_reg_plus", lambda x: x + 1, LongType())
    assert sorted(_values(spark.sql("SELECT cat_reg_plus(id) FROM range(3)").collect())) == [1, 2, 3]
    assert sorted(_values(spark.range(3).select(f("id")).collect())) == [1, 2, 3]


@needs_pandas
@pytest.mark.parametrize("kind", ["pandas", "arrow"])
def test_vectorized_udfs_see_timestamps_in_the_session_time_zone(spark: SparkSession, kind: str) -> None:
    # Spark sends `timestamp[us, tz=<session zone>]`; the engine sends UTC, so the same instants arrive in
    # the session zone (`pyspark/worker.py` `local_timestamp` in `ArrowBatchTransformer.to_pandas`). An aware
    # input names the instant whatever the client's zone, so the session zone is the only zone set (and the
    # test runs on Windows, which has no `time.tzset`).
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        utc = datetime.datetime(2020, 2, 2, 20, 15, 16, tzinfo=datetime.UTC)  # 12:15:16 in Los Angeles
        df = spark.createDataFrame([(utc,)], ["ts"])
        if kind == "pandas":
            f = F.pandas_udf(lambda s: s.astype(str), "string")
        else:
            f = F.arrow_udf(lambda a: pa.array([str(a.type)] * len(a)), "string")
        got = _values(df.select(f("ts")).collect())[0]
        assert (
            got.startswith("2020-02-02 12:15:16")
            if kind == "pandas"
            else got == "timestamp[us, tz=America/Los_Angeles]"
        )
    finally:
        spark.conf.unset("spark.sql.session.timeZone")


@needs_pandas
def test_a_scalar_iterator_pandas_udf_runs_batch_by_batch(spark: SparkSession) -> None:
    """QA2-8: Spark's `Iterator[pd.Series] -> Iterator[pd.Series]` and `Iterator[Tuple[..]]` forms run."""

    @F.pandas_udf("long")  # type: ignore[call-overload]
    def plus_one(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for s in batches:
            yield s + 1

    @F.pandas_udf("long")  # type: ignore[call-overload]
    def multiply(batches: Iterator[tuple[pd.Series, pd.Series]]) -> Iterator[pd.Series]:
        for a, b in batches:
            yield a * b

    df = spark.createDataFrame([(1, 10), (2, 20), (3, 30)], "a long, b long")
    rows = df.select(plus_one("a").alias("p"), multiply("a", "b").alias("m")).orderBy("p").collect()
    assert [(r["p"], r["m"]) for r in rows] == [(2, 10), (3, 40), (4, 90)]


@needs_pandas
def test_a_scalar_iterator_pandas_udf_keeps_state_across_batches(spark: SparkSession) -> None:
    """The iterator runs once per task: state set up before the loop spans every batch."""
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "2")
    try:

        @F.pandas_udf("long")  # type: ignore[call-overload]
        def running(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
            total = 0
            for s in batches:
                out = s.cumsum() + total
                total += int(s.sum())
                yield out

        df = spark.range(1, 7).coalesce(1)
        rows = df.select(F.col("id"), running("id").alias("r")).orderBy("id").collect()
        assert [r["r"] for r in rows] == [1, 3, 6, 10, 15, 21]
    finally:
        spark.conf.unset("spark.sql.execution.arrow.maxRecordsPerBatch")


def test_a_scalar_iterator_arrow_udf_runs(spark: SparkSession) -> None:
    @F.arrow_udf("long")  # type: ignore[call-overload]
    def plus_one(batches: Iterator[pa.Array]) -> Iterator[pa.Array]:
        for a in batches:
            yield pc.call_function("add", [a, 1])

    rows = spark.range(1, 4).select(plus_one("id").alias("p")).orderBy("p").collect()
    assert [r["p"] for r in rows] == [2, 3, 4]


@needs_pandas
def test_a_scalar_iterator_udf_may_yield_a_batch_in_two_halves_and_be_registered(spark: SparkSession) -> None:
    @F.pandas_udf("long")  # type: ignore[call-overload]
    def halves(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for s in batches:
            h = len(s) // 2
            yield s.iloc[:h] * 2
            yield s.iloc[h:] * 2

    spark.udf.register("halves", halves)
    rows = spark.range(1, 6).selectExpr("halves(id) AS d").orderBy("d").collect()
    assert [r["d"] for r in rows] == [2, 4, 6, 8, 10]


@needs_pandas
def test_a_scalar_iterator_udf_may_return_a_struct(spark: SparkSession) -> None:
    @F.pandas_udf("n long, s string")  # type: ignore[call-overload]
    def pair(batches: Iterator[pd.Series]) -> Iterator[pd.DataFrame]:
        for s in batches:
            yield pd.DataFrame({"n": s * 2, "s": s.astype(str)})

    rows = spark.range(1, 4).select(pair("id").alias("p")).selectExpr("p.n", "p.s").orderBy("n").collect()
    assert [(r["n"], r["s"]) for r in rows] == [(2, "1"), (4, "2"), (6, "3")]


@needs_pandas
def test_a_scalar_iterator_udf_with_an_empty_input_returns_no_rows(spark: SparkSession) -> None:
    @F.pandas_udf("long")  # type: ignore[call-overload]
    def skip_empty(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for s in batches:
            if len(s):
                yield s + 1

    assert spark.range(0).select(skip_empty("id")).collect() == []


@pytest.mark.parametrize(
    ("body", "error_class"),
    [
        ("short", "RESULT_ROWS_MISMATCH"),
        ("long", "OUTPUT_EXCEEDS_INPUT_ROWS"),
        ("unread", "INPUT_NOT_FULLY_CONSUMED"),
    ],
)
@needs_pandas
def test_a_scalar_iterator_udf_with_the_wrong_row_count_fails_as_in_spark(
    spark: SparkSession, body: str, error_class: str
) -> None:
    @F.pandas_udf("long")  # type: ignore[call-overload]
    def bad(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        if body == "unread":
            return
            yield  # a generator that reads nothing and yields nothing
        for s in batches:
            yield s.iloc[:-1] if body == "short" else pd.concat([s, s])

    with pytest.raises(PySparkException, match=error_class):
        spark.range(3).coalesce(1).select(bad("id")).collect()


def test_missing_pandas_gives_one_warning_naming_the_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """A basic UDF without pandas warns once, with the package and the extra to install (CDX-7)."""
    import warnings

    from krishiv._udf import pandas_utils

    def _no_pandas() -> None:
        raise ImportError("[PACKAGE_NOT_INSTALLED] Pandas >= 2.2.0 must be installed; however, it was not found.")

    monkeypatch.setattr(pandas_utils, "require_minimum_pandas_version", _no_pandas)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        F.udf(lambda x: x, "double", useArrow=True)
    messages = [str(w.message) for w in seen]
    assert len(messages) == 1, messages
    assert "Pandas" in messages[0]
    assert "krishiv[pandas]" in messages[0]
