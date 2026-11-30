# SPDX-License-Identifier: Apache-2.0
"""``createDataFrame`` inputs and ``toArrow`` types (acceptance S4-F-1, S4-F-4, S4-F-5).

Expected rows, types and error classes are those of ``pyspark-client`` 4.3.0 against
``apache/spark:4.3.0``, session time zone UTC.
"""

import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from krishiv.errors import PySparkValueError
from krishiv.sql import Row, SparkSession
from krishiv.sql.types import LongType


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


def _values(df):
    return df.dtypes, df.collect()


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


def test_pandas_map_values_of_mixed_python_types(spark):
    # Arrow cannot infer one type for this column; the explicit map schema converts it.
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"m": [{"k": 1}, {"j": "two"}]})
    df = spark.createDataFrame(frame, "m map<string,string>")
    assert df.collect() == [Row(m={"k": "1"}), Row(m={"j": "two"})]


def test_polars_categorical(spark):
    pl = pytest.importorskip("polars")
    frame = pl.DataFrame({"c": pl.Series(["a", "b", None, "a"], dtype=pl.Categorical)})
    df = spark.createDataFrame(frame)
    assert _values(df) == ([("c", "string")], [Row(c="a"), Row(c="b"), Row(c=None), Row(c="a")])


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
