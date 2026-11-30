# SPDX-License-Identifier: Apache-2.0
"""``createDataFrame`` inputs and ``toArrow`` types (acceptance S4-F-1, S4-F-4, S4-F-5).

Expected rows, types and error classes are those of ``pyspark-client`` 4.3.0 against
``apache/spark:4.3.0``, session time zone UTC unless a test names another.
"""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from krishiv.errors import AnalysisException, PySparkTypeError, PySparkValueError
from krishiv.sql import Row, SparkSession
from krishiv.sql.types import LongType


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def kolkata(spark):
    """The session time zone ``Asia/Kolkata``: no machine running these tests needs it for its own zone."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
    yield spark
    spark.conf.set("spark.sql.session.timeZone", before)


def _values(df):
    return df.dtypes, df.collect()


def _texts(df, *expressions):
    """The first row of ``expressions`` cast to strings by the engine, so no Python time zone takes part."""
    return list(df.selectExpr(*[f"CAST({e} AS STRING)" for e in expressions]).collect()[0])


def test_numpy_vector_is_one_value_column(spark):
    np = pytest.importorskip("numpy")
    assert _values(spark.createDataFrame(np.array([1, 2, 3]))) == (
        [("value", "bigint")],
        [Row(value=1), Row(value=2), Row(value=3)],
    )
    # One column of a matrix is named the same way.
    assert spark.createDataFrame(np.array([[1], [2]])).columns == ["value"]
    assert spark.createDataFrame(np.array([1, 2]), ["n"]).columns == ["n"]
    assert spark.createDataFrame(np.array([1, 2]), LongType()).dtypes == [("value", "bigint")]


def test_numpy_matrix_columns(spark):
    np = pytest.importorskip("numpy")
    matrix = np.array([[1, 2], [3, 4]])
    assert _values(spark.createDataFrame(matrix)) == (
        [("_1", "bigint"), ("_2", "bigint")],
        [Row(_1=1, _2=2), Row(_1=3, _2=4)],
    )
    assert spark.createDataFrame(matrix, ["a", "b"]).collect() == [Row(a=1, b=2), Row(a=3, b=4)]
    assert _values(spark.createDataFrame(np.array([[1.5, 2.0]]), "a double, b double")) == (
        [("a", "double"), ("b", "double")],
        [Row(a=1.5, b=2.0)],
    )


@pytest.mark.parametrize(
    ("shape", "schema", "expected", "actual"),
    [
        ((2, 2), LongType(), 1, 2),
        ((2, 2), "a long, b long, c long", 3, 2),
        ((2,), "a long, b long", 2, 1),
        ((2, 2), "a long", 1, 2),
        ((0, 2), "a long", 1, 2),
    ],
)
def test_numpy_schema_of_another_width(spark, shape, schema, expected, actual):
    np = pytest.importorskip("numpy")
    if shape[0] == 0:
        # An empty array has no columns to count: the schema alone shapes the result.
        assert spark.createDataFrame(np.zeros(shape), schema).collect() == []
        return
    with pytest.raises(PySparkValueError) as raised:
        spark.createDataFrame(np.zeros(shape, dtype="int64"), schema)
    assert raised.value.getCondition() == "AXIS_LENGTH_MISMATCH"
    assert raised.value.getMessageParameters() == {"expected_length": str(expected), "actual_length": str(actual)}


def test_numpy_datetimes_are_wall_clock_times(kolkata):
    np = pytest.importorskip("numpy")
    noon = np.array(["2024-01-01T12:00:00.120"], dtype="datetime64[us]")
    df = kolkata.createDataFrame(noon)
    assert df.dtypes == [("value", "timestamp_ntz")]
    assert _texts(df, "value") == ["2024-01-01 12:00:00.12"]
    assert _texts(kolkata.createDataFrame(noon, "string"), "value") == ["2024-01-01 12:00:00.12"]
    assert _texts(kolkata.createDataFrame(noon, "x timestamp_ntz"), "x") == ["2024-01-01 12:00:00.12"]
    local = kolkata.createDataFrame(noon, "timestamp")
    assert local.dtypes == [("value", "timestamp")]
    # Noon in the session zone.
    assert local.selectExpr("unix_micros(value)").collect()[0][0] == 1_704_090_600_120_000
    matrix = np.array([["2024-01-01T12:00:00", "2024-06-01T00:00:00"]], dtype="datetime64[us]")
    assert kolkata.createDataFrame(matrix).dtypes == [("_1", "timestamp_ntz"), ("_2", "timestamp_ntz")]
    assert kolkata.createDataFrame(noon, ["x"]).dtypes == [("x", "timestamp_ntz")]


@pytest.mark.parametrize("unit", ["s", "ms", "ns"])
def test_numpy_datetimes_in_other_units(kolkata, unit):
    # Spark refuses these units (known differences); here they are wall-clock times in microseconds.
    np = pytest.importorskip("numpy")
    df = kolkata.createDataFrame(np.array(["2024-01-01T12:00:00", "NaT"], dtype=f"datetime64[{unit}]"))
    assert df.dtypes == [("value", "timestamp_ntz")]
    assert [row[0] for row in df.selectExpr("CAST(value AS STRING)").collect()] == ["2024-01-01 12:00:00", None]


def test_numpy_schema_casts_as_the_server_does(kolkata):
    np = pytest.importorskip("numpy")
    cdf = kolkata.createDataFrame
    assert cdf(np.array([1.5, 2.0]), "int").collect() == [Row(value=1), Row(value=2)]
    assert _texts(cdf(np.array([2.0]), "string"), "value") == ["2.0"]
    assert cdf(np.array([1], dtype="int32"), "decimal(10,2)").dtypes == [("value", "decimal(10,2)")]
    day = np.array(["2024-01-01"], dtype="datetime64[D]")
    assert _texts(cdf(day, "timestamp"), "value") == ["2024-01-01 00:00:00"]
    for values, target in (
        (np.array([1]), "boolean"),
        (np.array([1]), "timestamp"),
        (np.array(["1"]), "int"),
        (day, "int"),
    ):
        with pytest.raises(AnalysisException) as raised:
            cdf(values, target)
        assert raised.value.getCondition() == "INVALID_COLUMN_OR_FIELD_DATA_TYPE"


@pytest.mark.parametrize(
    ("shape", "schema", "error"),
    [
        ((1, 1, 1), None, "INVALID_NDARRAY_DIMENSION"),
        ((), None, "INVALID_NDARRAY_DIMENSION"),
        ((2, 2), ["a"], "AXIS_LENGTH_MISMATCH"),
        ((2,), ["a", "b"], "AXIS_LENGTH_MISMATCH"),
        ((0, 2), None, "CANNOT_INFER_EMPTY_SCHEMA"),
        ((0,), ["a"], "CANNOT_INFER_EMPTY_SCHEMA"),
    ],
)
def test_numpy_refusals(spark, shape, schema, error):
    np = pytest.importorskip("numpy")
    with pytest.raises(PySparkValueError) as raised:
        spark.createDataFrame(np.zeros(shape), schema)
    assert raised.value.getCondition() == error


def test_numpy_schema_names_do_not_match_columns(spark):
    np = pytest.importorskip("numpy")
    matrix = np.array([[1, 2]])
    assert spark.createDataFrame(matrix, "a long, A long").columns == ["a", "A"]
    assert spark.createDataFrame(matrix, "_2 long, _1 long").collect() == [Row(_2=1, _1=2)]
    assert spark.createDataFrame(matrix, "`a.b` long, c long").columns == ["a.b", "c"]
    repeated = spark.createDataFrame(matrix, "a long, a long")
    assert (repeated.columns, [tuple(row) for row in repeated.collect()]) == (["a", "a"], [(1, 2)])
    with pytest.raises(AnalysisException) as raised:
        spark.createDataFrame(matrix, "a long not null, b long")
    assert raised.value.getCondition() == "NULLABLE_COLUMN_OR_FIELD"


def test_empty_numpy_with_a_struct_schema(spark):
    np = pytest.importorskip("numpy")
    df = spark.createDataFrame(np.zeros((0, 2)), "a double, b double")
    assert _values(df) == ([("a", "double"), ("b", "double")], [])


def test_pandas_dicts_into_a_map_keep_only_their_keys(spark):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"m": [{"k": 1}, {"j": 2}, None, {}], "n": [1, 2, 3, 4]})
    df = spark.createDataFrame(frame, "m map<string,bigint>, n bigint")
    assert df.dtypes == [("m", "map<string,bigint>"), ("n", "bigint")]
    assert df.collect() == [Row(m={"k": 1}, n=1), Row(m={"j": 2}, n=2), Row(m=None, n=3), Row(m={}, n=4)]


def test_pandas_maps_inside_arrays_and_structs(spark):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"a": [[{"k": 1}, {"j": 2}]], "s": [{"m": {"x": "y"}}]})
    df = spark.createDataFrame(frame, "a array<map<string,int>>, s struct<m: map<string,string>>")
    assert df.collect() == [Row(a=[{"k": 1}, {"j": 2}], s=Row(m={"x": "y"}))]


@pytest.mark.parametrize(
    ("cells", "schema", "error"),
    [
        ([{"k": 1}, {"j": "two"}], "m map<string,string>", PySparkTypeError),
        ([{"k": 1}], "m map<string,string>", PySparkTypeError),
        ([{1: 1}], "m map<string,bigint>", PySparkTypeError),
        ([5], "m map<string,bigint>", PySparkTypeError),
        ([[{"k": 1}]], "m array<map<string,string>>", PySparkTypeError),
        ([{"k": "x"}], "m map<string,bigint>", PySparkValueError),
    ],
)
def test_pandas_map_values_arrow_does_not_convert(spark, cells, schema, error):
    # Spark hands the cells to Arrow as they are: no ``str()`` of a number for a string.
    pd = pytest.importorskip("pandas")
    with pytest.raises(error, match=r"Exception thrown when converting pandas.Series \(object\) with name 'm'"):
        spark.createDataFrame(pd.DataFrame({"m": cells}), schema)


def test_pandas_numbers_into_a_map(spark):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"i": [{"k": 1.5}], "d": [{"k": 1}], "n": [{"k": 1}]})
    df = spark.createDataFrame(frame, "i map<string,bigint>, d map<string,double>, n map<string,decimal(10,2)>")
    assert df.collect() == [Row(i={"k": 1}, d={"k": 1.0}, n={"k": Decimal("1.00")})]


def test_pandas_nested_naive_datetimes_are_session_local(kolkata):
    pd = pytest.importorskip("pandas")
    noon = dt.datetime(2024, 1, 1, 12)
    frame = pd.DataFrame(
        {
            "s": [{"t": noon}],
            "a": [[noon]],
            "m": [{"k": noon}],
            "n": [{"t": noon, "m": {"k": noon}}],
            "w": [{"t": noon, "m": {"k": noon}}],
        }
    )
    df = kolkata.createDataFrame(
        frame,
        "s struct<t: timestamp>, a array<timestamp>, m map<string,timestamp>, "
        "n struct<t: timestamp, m: map<string,timestamp>>, w struct<t: timestamp_ntz, m: map<string,timestamp_ntz>>",
    )
    paths = ["s.t", "a[0]", "m['k']", "n.t", "n.m['k']", "w.t", "w.m['k']"]
    assert _texts(df, *paths) == ["2024-01-01 12:00:00"] * len(paths)
    assert df.selectExpr("unix_micros(s.t)").collect()[0][0] == 1_704_090_600_000_000


def test_pandas_nested_datetimes_of_every_kind(kolkata):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    aware = dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC)
    array = np.array(["2024-01-01T12:00:00", "NaT"], dtype="datetime64[ns]")
    frame = pd.DataFrame(
        {"a": [array], "m": [{"aware": aware, "stamp": pd.Timestamp("2024-01-01 12:00"), "none": pd.NaT}]}
    )
    df = kolkata.createDataFrame(frame, "a array<timestamp>, m map<string,timestamp>")
    assert _texts(df, "a[0]", "a[1]", "m['aware']", "m['stamp']", "m['none']") == [
        "2024-01-01 12:00:00",
        None,
        "2024-01-01 17:30:00",
        "2024-01-01 12:00:00",
        None,
    ]


def test_polars_categorical(spark):
    pl = pytest.importorskip("polars")
    frame = pl.DataFrame({"c": pl.Series(["a", "b", None, "a"], dtype=pl.Categorical)})
    df = spark.createDataFrame(frame)
    assert _values(df) == ([("c", "string")], [Row(c="a"), Row(c="b"), Row(c=None), Row(c="a")])


def test_polars_categorical_inside_lists_and_structs(spark):
    pl = pytest.importorskip("polars")
    lists = pl.DataFrame({"l": pl.Series([["a", "b"], None, []], dtype=pl.List(pl.Categorical))})
    assert _values(spark.createDataFrame(lists)) == (
        [("l", "array<string>")],
        [Row(l=["a", "b"]), Row(l=None), Row(l=[])],
    )
    flat = pl.DataFrame({"c": pl.Series(["a", None], dtype=pl.Categorical)})
    df = spark.createDataFrame(flat.select(pl.struct("c").alias("s")))
    assert _values(df) == ([("s", "struct<c:string>")], [Row(s=Row(c="a")), Row(s=Row(c=None))])


def test_dictionary_of_views_inside_a_map(spark):
    keys = pa.DictionaryArray.from_arrays(pa.array([0], pa.uint32()), pa.array(["k"], pa.string_view()))
    items = pa.DictionaryArray.from_arrays(pa.array([0], pa.uint32()), pa.array([b"v"], pa.binary_view()))
    column = pa.MapArray.from_arrays(pa.array([0, 1], pa.int32()), keys, items)
    assert spark.createDataFrame(pa.table({"m": column})).collect() == [Row(m={"k": b"v"})]


@pytest.mark.parametrize("values", [pa.string_view(), pa.binary_view()])
def test_dictionary_of_views(spark, values):
    data = ["a", "b"] if values == pa.string_view() else [b"a", b"b"]
    column = pa.DictionaryArray.from_arrays(pa.array([1, None, 0], pa.uint32()), pa.array(data, values))
    df = spark.createDataFrame(pa.table({"c": column}))
    assert [row.c for row in df.collect()] == [data[1], None, data[0]]


def test_arrow_table_schema_must_use_the_column_names(spark):
    table = pa.table({"i": [1, 2], "s": ["a", "b"]})
    with pytest.raises(ValueError, match="field names are not matching"):
        spark.createDataFrame(table, "x bigint, y string")
    assert spark.createDataFrame(table, "i bigint, s string").columns == ["i", "s"]
    # A list of names renames, and a pandas frame is matched by position.
    assert spark.createDataFrame(table, ["x", "y"]).columns == ["x", "y"]
    pd = pytest.importorskip("pandas")
    renamed = spark.createDataFrame(pd.DataFrame({"i": [1], "s": ["a"]}), "x BIGINT, y STRING")
    assert renamed.collect() == [Row(x=1, y="a")]


def test_to_arrow_has_no_view_types(spark, tmp_path):
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"s": ["a", None], "b": pa.array([b"x", None])}), path)
    read = spark.read.parquet(path)
    assert read.toArrow().schema.types == [pa.string(), pa.binary()]
    assert read.toArrow().to_pylist() == [{"s": "a", "b": b"x"}, {"s": None, "b": None}]
    nested = read.selectExpr(
        "array(s) AS a", "named_struct('s', s, 'd', DATE'2024-01-02') AS t", "map('k', b) AS m"
    ).toArrow()
    assert nested.schema.field("a").type.value_type == pa.string()
    assert nested.schema.field("t").type.field("s").type == pa.string()
    assert nested.schema.field("m").type.item_type == pa.binary()
    assert nested.to_pylist()[0] == {
        "a": ["a"],
        "t": {"s": "a", "d": dt.date(2024, 1, 2)},
        "m": [("k", b"x")],
    }
