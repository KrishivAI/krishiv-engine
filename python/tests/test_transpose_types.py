# SPDX-License-Identifier: Apache-2.0
"""The type rules of ``DataFrame.transpose`` against a recorded Spark 4.2.1 run."""

import json
from pathlib import Path

import pytest

from krishiv.sql._transpose import (
    catalyst_type_name,
    common_type,
    is_atomic,
    name_parts,
    sql_type_name,
    value_type,
)
from krishiv.sql.types import (
    ArrayType,
    BooleanType,
    ByteType,
    CalendarIntervalType,
    CharType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
    VariantType,
    YearMonthIntervalType,
)
from krishiv.sql.types import BinaryType as Binary

SPARK = json.loads((Path(__file__).parent / "fixtures" / "transpose_types_spark_4.2.1.json").read_text())
TYPES: dict[str, DataType] = {
    "array<bigint>": ArrayType(LongType()),
    "array<int>": ArrayType(IntegerType()),
    "bigint": LongType(),
    "binary": Binary(),
    "boolean": BooleanType(),
    "char(3)": CharType(3),
    "date": DateType(),
    "decimal(10,0)": DecimalType(10, 0),
    "decimal(2,1)": DecimalType(2, 1),
    "decimal(20,0)": DecimalType(20, 0),
    "decimal(38,18)": DecimalType(38, 18),
    "double": DoubleType(),
    "float": FloatType(),
    "int": IntegerType(),
    "interval day": DayTimeIntervalType(0, 0),
    "interval day to second": DayTimeIntervalType(0, 3),
    "interval month": YearMonthIntervalType(1, 1),
    "interval year": YearMonthIntervalType(0, 0),
    "interval year to month": YearMonthIntervalType(0, 1),
    "map<string,int>": MapType(StringType(), IntegerType()),
    "smallint": ShortType(),
    "string": StringType(),
    "struct<a:bigint>": StructType([StructField("a", LongType())]),
    "struct<a:int>": StructType([StructField("a", IntegerType())]),
    "timestamp": TimestampType(),
    "timestamp_ntz": TimestampNTZType(),
    "tinyint": ByteType(),
    "variant": VariantType(),
    "void": NullType(),
}


def test_every_pair_widens_as_in_spark():
    wrong = {}
    for left, a in TYPES.items():
        for right, b in TYPES.items():
            pair = f"{left}|{right}"
            if pair in SPARK["spark_internal_error"]:
                continue
            got = common_type(a, b)
            if (got and got.simpleString()) != SPARK["common"].get(pair):
                wrong[pair] = got
    assert wrong == {}


def test_error_names_of_the_types():
    names = {t: sql_type_name(value_type(TYPES[t])) for t in SPARK["error_names"]}
    assert names == SPARK["error_names"]


def test_struct_fields_match_by_name():
    lower = StructType([StructField("a", IntegerType(), False)])
    upper = StructType([StructField("A", LongType())])
    other = StructType([StructField("b", LongType(), False)])
    assert common_type(lower, upper) == StructType([StructField("a", LongType())])
    assert common_type(lower, upper, case_sensitive=True) is None
    assert common_type(lower, other) is None
    assert common_type(lower, StructType([])) is None
    assert sql_type_name(other) == "STRUCT<b: BIGINT NOT NULL>"


@pytest.mark.parametrize(
    ("data_type", "name"),
    [
        (ArrayType(IntegerType()), "ArrayType(IntegerType,true)"),
        (ArrayType(DecimalType(2, 1), False), "ArrayType(DecimalType(2,1),false)"),
        (MapType(StringType(), IntegerType(), False), "MapType(StringType,IntegerType,false)"),
        (StructType([StructField("f", StringType(), False)]), "StructType(StructField(f,StringType,false))"),
        (CalendarIntervalType(), "CalendarIntervalType"),
        (NullType(), "NullType"),
    ],
)
def test_types_that_cannot_be_the_index(data_type, name):
    assert not is_atomic(data_type)
    assert catalyst_type_name(data_type) == name


def test_name_parts():
    assert name_parts("k") == ["k"]
    assert name_parts("t.`a.b`") == ["t", "a.b"]
    assert name_parts("`a``b`") == ["a`b"]
