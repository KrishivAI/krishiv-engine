# SPDX-License-Identifier: Apache-2.0
"""``createDataFrame`` inputs and ``toArrow`` types (acceptance S4-F-1, S4-F-4, S4-F-5).

Expected rows, types and error classes are those of ``pyspark-client`` 4.3.0 against
``apache/spark:4.3.0``, session time zone UTC unless a test names another.
"""

import datetime as dt
import re
from zoneinfo import ZoneInfo
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from krishiv.errors import AnalysisException, PySparkTypeError, PySparkValueError, UnsupportedOperationException
from krishiv.sql import Row, SparkSession
from krishiv.sql.types import DataType, LongType, StructField, StructType, TimestampType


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


NOON = dt.datetime(2024, 1, 1, 12)
# NOON read in Asia/Kolkata, and read as it stands, both shown in the session zone.
LOCAL = "2024-01-01 12:00:00"
AS_UTC = "2024-01-01 17:30:00"


@pytest.fixture
def prefers_ntz(kolkata):
    kolkata.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
    yield kolkata
    kolkata.conf.unset("spark.sql.timestampType")


@pytest.mark.parametrize("schema", [None, "s struct<t: timestamp, u: array<timestamp>, m: map<string, timestamp>>"])
def test_arrow_nested_naive_timestamps_are_read_in_the_session_zone(kolkata, schema):
    t = pa.timestamp("us")
    kind = pa.struct([("t", t), ("u", pa.list_(t)), ("m", pa.map_(pa.string(), t))])
    column = pa.array(
        [{"t": dt.datetime(2000, 1, 1), "u": [], "m": []}, None, {"t": NOON, "u": [None, NOON], "m": [("k", NOON)]}],
        kind,
    )
    # Sliced, so the rebuilt parents must keep their offsets.
    df = kolkata.createDataFrame(pa.table({"s": column}).slice(1), schema)
    assert df.dtypes == [("s", "struct<t:timestamp,u:array<timestamp>,m:map<string,timestamp>>")]
    assert df.filter("s IS NULL").count() == 1
    row = df.filter("s IS NOT NULL")
    assert _texts(row, "s.t", "s.u[1]", "s.m['k']") == [LOCAL] * 3
    assert _texts(row, "s.u[0]") == [None]


@pytest.mark.parametrize(
    ("column", "element"),
    [
        (pa.array([[dt.datetime(2000, 1, 1)], None, [NOON]], pa.list_(pa.timestamp("us"))), "s[0]"),
        (
            pa.array([[(dt.datetime(2000, 1, 1), 1)], None, [(NOON, 2)]], pa.map_(pa.timestamp("us"), pa.int64())),
            "map_keys(s)[0]",
        ),
    ],
)
def test_arrow_sliced_list_and_map_timestamps(kolkata, column, element):
    df = kolkata.createDataFrame(pa.table({"s": column}).slice(1))
    assert df.filter("s IS NULL").count() == 1
    assert _texts(df.filter("s IS NOT NULL"), element) == [LOCAL]


@pytest.mark.parametrize(
    ("column", "element"),
    [
        (pa.array([[NOON]], pa.large_list(pa.timestamp("us"))), "s[0]"),
        (pa.array([[NOON]], pa.list_(pa.timestamp("us"), 1)), "s[0]"),
        (pa.array([NOON], pa.timestamp("us")).dictionary_encode(), "s"),
    ],
)
def test_arrow_timestamps_the_client_does_not_localize_are_utc(kolkata, column, element):
    df = kolkata.createDataFrame(pa.table({"s": column}))
    assert "timestamp_ntz" not in df.dtypes[0][1]
    assert _texts(df, element) == [AS_UTC]


def test_ntz_preference_applies_to_schema_strings_only(prefers_ntz):
    spark = prefers_ntz
    table = pa.table({"s": pa.array([{"t": NOON}])})
    df = spark.createDataFrame(table, "s struct<t: timestamp>")
    assert df.dtypes == [("s", "struct<t:timestamp_ntz>")]
    assert _texts(df, "s.t") == [LOCAL]
    explicit = StructType([StructField("s", StructType([StructField("t", TimestampType())]))])
    df = spark.createDataFrame(table, explicit)
    assert df.dtypes == [("s", "struct<t:timestamp>")]
    assert _texts(df, "s.t") == [LOCAL]
    assert spark.createDataFrame([(NOON,)], "t timestamp").dtypes == [("t", "timestamp_ntz")]
    assert spark.createDataFrame([(NOON,)], "t timestamp_ltz").dtypes == [("t", "timestamp")]
    assert spark.createDataFrame([NOON], "timestamp").dtypes == [("value", "timestamp_ntz")]
    assert spark.createDataFrame([], "a array<timestamp>").dtypes == [("a", "array<timestamp_ntz>")]
    assert DataType.fromDDL("t timestamp").simpleString() == "struct<t:timestamp_ntz>"


@pytest.mark.parametrize("names", [None, ["t"]])
def test_pandas_inferred_datetime_column_is_timestamp_under_ntz_preference(prefers_ntz, names):
    pd = pytest.importorskip("pandas")
    df = prefers_ntz.createDataFrame(pd.DataFrame({"t": [NOON]}), names)
    assert df.dtypes == [("t", "timestamp")]
    assert _texts(df, "t") == [LOCAL]


@pytest.mark.parametrize(
    ("values", "target", "error"),
    [
        ([1, 2], "string", PySparkTypeError),
        ([True], "string", PySparkTypeError),
        ([NOON], "string", PySparkTypeError),
        (["1", "x"], "date", PySparkTypeError),
        (["1", None], "bigint", PySparkValueError),
        ([1], "decimal(10,1)", PySparkValueError),
    ],
)
def test_pandas_columns_are_converted_to_the_schema_type(spark, values, target, error):
    pd = pytest.importorskip("pandas")
    # pandas 3 would hold the strings in an Arrow array, which converts itself.
    frame = pd.DataFrame({"c": pd.Series(values, dtype=object) if isinstance(values[0], str) else values})
    with pytest.raises(error, match="Exception thrown when converting pandas"):
        spark.createDataFrame(frame, f"c {target}")


def test_pandas_float_into_integer_follows_the_safe_conversion_conf(spark):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"c": [1.5, None]})
    key = "spark.sql.execution.pandas.convertToArrowArraySafely"
    assert spark.conf.get(key) == "true"
    with pytest.raises(PySparkValueError, match=re.escape(key)):
        spark.createDataFrame(frame, "c bigint")
    spark.conf.set(key, "false")
    try:
        assert spark.createDataFrame(frame, "c bigint").collect() == [Row(c=1), Row(c=None)]
    finally:
        spark.conf.unset(key)


def test_arrow_nested_aware_timestamps_in_another_zone(kolkata):
    zoned = pa.timestamp("us", "America/New_York")
    instant = dt.datetime(2024, 1, 1, 6, 30, tzinfo=dt.UTC)
    table = pa.table(
        {"s": pa.array([{"t": instant, "a": [instant]}], pa.struct([("t", zoned), ("a", pa.list_(zoned))]))}
    )
    assert _texts(kolkata.createDataFrame(table), "s.t", "s.a[0]") == [LOCAL] * 2


def test_pandas_schema_shapes(spark):
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"a": [1], "b": ["x"]})
    assert spark.createDataFrame(frame, "n long").collect() == [Row(n=1)]
    assert spark.createDataFrame(frame.iloc[:0], "a string, b long").dtypes == [("a", "string"), ("b", "bigint")]
    for schema in ("long", LongType()):
        with pytest.raises(PySparkTypeError) as error:
            spark.createDataFrame(frame, schema)
        assert error.value.getCondition() == "UNSUPPORTED_DATA_TYPE_FOR_ARROW"
    with pytest.raises(UnsupportedOperationException, match="duplicate column name"):
        spark.createDataFrame(frame, "a long, a string")


@pytest.fixture
def new_york(spark):
    """The session time zone ``America/New_York``, which skips 02:30 on 2024-03-10 and repeats 01:30 on 11-03."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    yield spark
    spark.conf.set("spark.sql.session.timeZone", before)


SKIPPED, REPEATED = dt.datetime(2024, 3, 10, 2, 30), dt.datetime(2024, 11, 3, 1, 30)
LATER = 1730615400  # 01:30 EST (06:30 UTC), the later of the two instants


@pytest.mark.parametrize("unit", ["us", "ns"])
@pytest.mark.parametrize("schema", [None, "t timestamp"])
def test_pandas_repeated_wall_time_is_the_later(new_york, unit, schema):
    # PySpark localizes a pandas column with ``ambiguous=False``: standard time.
    pd = pytest.importorskip("pandas")
    column = pd.Series(pd.to_datetime([REPEATED])).astype(f"datetime64[{unit}]")
    df = new_york.createDataFrame(pd.DataFrame({"t": column}), schema)
    assert df.selectExpr("unix_timestamp(t)").collect()[0][0] == LATER


def pandas_error(pd, wall):
    """The error pandas raises for ``wall`` in New York, which is the Connect client's (its class differs by
    pandas version)."""
    try:
        pd.Timestamp(wall).tz_localize("America/New_York")
    except Exception as error:
        return type(error)
    raise AssertionError(f"{wall} is not skipped or repeated")


@pytest.mark.parametrize("unit", ["us", "ns"])
@pytest.mark.parametrize("schema", [None, "t timestamp"])
def test_pandas_skipped_wall_time_raises(new_york, unit, schema):
    pd = pytest.importorskip("pandas")
    column = pd.Series(pd.to_datetime([SKIPPED])).astype(f"datetime64[{unit}]")
    with pytest.raises(pandas_error(pd, SKIPPED), match="2024-03-10 02:30:00"):
        new_york.createDataFrame(pd.DataFrame({"t": column}), schema)


@pytest.mark.parametrize("kind", ["datetime", "Timestamp"])
@pytest.mark.parametrize("wall", [SKIPPED, REPEATED])
@pytest.mark.parametrize(
    ("column", "schema"),
    [
        (lambda t: {"t": t}, "c struct<t: timestamp>"),
        (lambda t: [t], "c array<timestamp>"),
        (lambda t: {"k": t}, "c map<string, timestamp>"),
    ],
)
def test_pandas_nested_dst_times_raise(new_york, kind, wall, column, schema):
    pd = pytest.importorskip("pandas")
    cell = wall if kind == "datetime" else pd.Timestamp(wall)
    with pytest.raises(pandas_error(pd, wall)):
        new_york.createDataFrame(pd.DataFrame({"c": [column(cell)]}), schema)


@pytest.mark.parametrize("wall", [SKIPPED, REPEATED])
@pytest.mark.parametrize("schema", [None, "c timestamp"])
def test_arrow_dst_times_raise(new_york, wall, schema):
    with pytest.raises(pa.ArrowInvalid, match="America/New_York"):
        new_york.createDataFrame(pa.table({"c": pa.array([wall])}), schema)


@pytest.mark.parametrize("wall", [SKIPPED, REPEATED])
@pytest.mark.parametrize(
    "array",
    [
        lambda t: pa.array([{"t": t}]),
        lambda t: pa.array([[t]]),
        lambda t: pa.array([[("k", t)]], pa.map_(pa.string(), pa.timestamp("us"))),
    ],
)
def test_arrow_nested_dst_times_raise(new_york, wall, array):
    with pytest.raises(pa.ArrowInvalid, match="America/New_York"):
        new_york.createDataFrame(pa.table({"c": array(wall)}))


def _null_map_with_hidden_entry():
    """A map column whose null row still owns the entry ("k", SKIPPED) in its child storage."""
    kind = pa.map_(pa.string(), pa.timestamp("us"))
    entries = pa.StructArray.from_arrays(
        [pa.array(["k", "ok"]), pa.array([SKIPPED, dt.datetime(2024, 3, 11, 12, 0)])], names=["key", "value"]
    )
    offsets = pa.array([0, 1, 2], pa.int32())
    return pa.MapArray.from_arrays(offsets, entries.field(0), entries.field(1), mask=pa.array([True, False]))


def test_arrow_null_parent_and_sliced_rows_hide_skipped_times(new_york):
    ok = dt.datetime(2024, 3, 11, 12, 0)
    struct = pa.array([{"t": SKIPPED}, {"t": ok}], pa.struct([("t", pa.timestamp("us"))]))
    hidden = pa.StructArray.from_arrays([pa.array([SKIPPED, ok])], names=["t"], mask=pa.array([True, False]))
    hidden_list = pa.ListArray.from_arrays(
        pa.array([0, 1, 2], pa.int32()), pa.array([SKIPPED, ok]), mask=pa.array([True, False])
    )
    sliced = pa.array([[SKIPPED], [ok]]).slice(1)
    sliced_map = pa.array([[("k", SKIPPED)], [("k", ok)]], pa.map_(pa.string(), pa.timestamp("us"))).slice(1)
    cases = {
        "struct": (hidden, [None, {"t": ok}]),
        "list": (hidden_list, [None, [ok]]),
        "map": (_null_map_with_hidden_entry(), [None, {"ok": ok}]),
        "sliced list": (sliced, [[ok]]),
        "sliced map": (sliced_map, [{"k": ok}]),
    }
    for name, (column, expected) in cases.items():
        rows = new_york.createDataFrame(pa.table({"c": column})).collect()
        got = [r[0] for r in rows]
        # the kept values are the session-zone instants of the wall times: compare their wall clock
        assert len(got) == len(expected), name
        for g, e in zip(got, expected, strict=True):
            assert _wall(g) == e, name
    with pytest.raises(pa.ArrowInvalid, match="America/New_York"):
        new_york.createDataFrame(pa.table({"c": struct}))


def _wall(value):
    """``value`` with every aware datetime inside it turned into the naive wall clock of America/New_York."""
    if isinstance(value, dt.datetime):
        return value.astimezone(ZoneInfo("America/New_York")).replace(tzinfo=None)
    if isinstance(value, Row):
        return {k: _wall(v) for k, v in value.asDict().items()}
    if isinstance(value, dict):
        return {k: _wall(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_wall(v) for v in value]
    return value


def test_dst_times_that_stay_timestamp_ntz_are_kept(new_york):
    table = pa.table({"t": pa.array([SKIPPED, REPEATED])})
    df = new_york.createDataFrame(table, "t timestamp_ntz")
    assert [r[0] for r in df.collect()] == [SKIPPED, REPEATED]
