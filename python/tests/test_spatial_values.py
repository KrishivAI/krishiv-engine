# SPDX-License-Identifier: Apache-2.0
"""Geometry and geography columns of an embedded session (QA3-29): the schema, and ``collect`` and
``toPandas`` giving Spark's value classes, as PySpark 4.3.0 does over Spark Connect."""

from __future__ import annotations

import pytest

import krishiv
from krishiv.errors import IllegalArgumentException, PySparkValueError
from krishiv.sql.row import Row
from krishiv.sql.types import (
    ArrayType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    StructType,
    _parse_datatype_json_value,
)

WKB = bytes.fromhex("0101000000000000000000F03F0000000000000040")
POINT = f"X'{WKB.hex()}'"


def test_schema_and_collect() -> None:
    df = krishiv.session().sql(
        f"select st_geomfromwkb({POINT}, 4326) g, st_geogfromwkb({POINT}) h, cast(null as geometry(4326)) n,"
        f" array(st_geomfromwkb({POINT}, 3857), null) a, named_struct('p', st_geomfromwkb({POINT}, 4326)) s,"
        f" map('k', st_geomfromwkb({POINT}, 4326)) m"
    )
    assert [f.dataType for f in df.schema.fields[:4]] == [
        GeometryType(4326),
        GeographyType(4326),
        GeometryType(4326),
        ArrayType(GeometryType(3857), True),
    ]
    assert df.schema.fields[0].dataType.jsonValue() == "geometry(OGC:CRS84)"
    assert df.schema.fields[1].dataType.jsonValue() == "geography(OGC:CRS84, SPHERICAL)"
    assert df.schema.fields[3].dataType.simpleString() == "array<geometry(3857)>"
    [row] = df.collect()
    point = Geometry(WKB, 4326)
    assert row.g == point
    assert row.h == Geography(WKB, 4326)
    assert row.n is None
    assert row.a == [Geometry(WKB, 3857), None]
    assert row.s == Row(p=point)
    assert row.m == {"k": point}
    assert next(iter(df.toLocalIterator())).g == point


def test_to_pandas() -> None:
    pytest.importorskip("pandas")
    df = krishiv.session().sql(f"select st_geomfromwkb({POINT}, 4326) g, array(st_geomfromwkb({POINT}, 4326)) a, 1 i")
    frame = df.toPandas()
    assert frame["g"][0] == Geometry(WKB, 4326)
    assert frame["a"][0] == [Geometry(WKB, 4326)]
    assert frame["i"][0] == 1


def test_a_user_struct_of_the_same_shape_stays_a_row() -> None:
    [row] = krishiv.session().sql("select named_struct('srid', 1, 'wkb', X'00') s").collect()
    assert isinstance(row.s, Row)
    assert row.s.srid == 1


def test_values() -> None:
    g = Geometry.fromWKB(WKB, 4326)
    assert (g.getBytes(), g.getSrid()) == (WKB, 4326)
    assert repr(g) == f"Geometry({WKB!r}, 4326)"
    assert g != Geography.fromWKB(WKB, 4326)


@pytest.mark.parametrize(
    ("name", "expected", "simple"),
    [
        ("geometry", GeometryType(4326), "geometry(4326)"),
        ("geometry(SRID:ANY)", GeometryType("ANY"), "geometry(any)"),
        ("geometry(EPSG:4326)", GeometryType(4326), "geometry(4326)"),
        ("geometry(SRID:0)", GeometryType(0), "geometry(0)"),
        ("geography", GeographyType(4326), "geography(4326)"),
        ("geography(SPHERICAL)", GeographyType(4326), "geography(4326)"),
        ("geography(OGC:CRS27)", GeographyType(4267), "geography(4267)"),
        ("geography(any)", GeographyType("ANY"), "geography(any)"),
    ],
)
def test_type_names(name: str, expected: object, simple: str) -> None:
    parsed = _parse_datatype_json_value(name)
    assert parsed.simpleString() == simple == expected.simpleString()  # ty: ignore[unresolved-attribute]
    assert type(parsed) is type(expected)
    round_trip = _parse_datatype_json_value(parsed.jsonValue())
    assert round_trip.jsonValue() == parsed.jsonValue()
    schema = {"type": "struct", "fields": [{"name": "g", "type": name, "nullable": True, "metadata": {}}]}
    assert StructType.fromJson(schema).fields[0].dataType.simpleString() == simple


@pytest.mark.parametrize(
    ("make", "error_class"),
    [
        (lambda: GeometryType(99999999), "ST_INVALID_SRID_VALUE"),
        (lambda: GeometryType(2**40), "ST_INVALID_SRID_VALUE"),
        (lambda: GeometryType("4326"), "ST_INVALID_SRID_VALUE"),
        (lambda: GeographyType(3857), "ST_INVALID_SRID_VALUE"),
        (lambda: _parse_datatype_json_value("geometry(nowhere)"), "CANNOT_PARSE_DATATYPE"),
        (lambda: GeographyType._from_crs("OGC:CRS84", "VINCENTY"), "ST_INVALID_ALGORITHM_VALUE"),
        (lambda: GeometryType._from_crs("nowhere"), "ST_INVALID_CRS_VALUE"),
    ],
)
def test_refusals(make: object, error_class: str) -> None:
    with pytest.raises((IllegalArgumentException, PySparkValueError)) as raised:
        make()  # ty: ignore[call-non-callable]
    assert raised.value.getCondition() == error_class


def test_show_prints_spatial_values_as_spark_does(capsys: pytest.CaptureFixture[str]) -> None:
    # The hashes are those apache/spark:4.2.0 and 4.3.0 print for these values (QA3-36).
    a, b = (f"org.apache.spark.unsafe.types.BinaryView@{h}" for h in ("15dc1861", "fc4ac8a6"))
    krishiv.session().sql(
        f"select st_geomfromwkb({POINT}, 4326) g, array(st_geomfromwkb({POINT}, 3857), null) a,"
        f" map('k', st_geogfromwkb({POINT})) m, named_struct('srid', 1, 'wkb', X'01') s"
    ).show(truncate=False)
    row = capsys.readouterr().out.splitlines()[3]
    assert row.split("|")[1:-1] == [a, f"[{b}, NULL]".ljust(len(b) + 8), f"{{k -> {a}}}".ljust(len(a) + 7), "{1, [01]}"]


@pytest.mark.parametrize(("key", "printed"), [("named_struct('a', 1)", "{1}"), ("array(1)", "[1]")])
def test_show_prints_a_spatial_map_under_a_nested_key(
    key: str, printed: str, capsys: pytest.CaptureFixture[str]
) -> None:
    krishiv.session().sql(f"select map({key}, st_geomfromwkb({POINT}, 4326)) m").show(truncate=False)
    row = capsys.readouterr().out.splitlines()[3]
    assert row == f"|{{{printed} -> org.apache.spark.unsafe.types.BinaryView@15dc1861}}|"


def test_show_hashes_tail_bytes_with_the_sign_bit_as_the_sql_hash_does(capsys: pytest.CaptureFixture[str]) -> None:
    # POINT (1 -2): the last coordinate byte is 0xC0, the one byte after the last whole word of SRID and WKB.
    wkb = "X'0101000000000000000000F03F00000000000000C0'"
    session = krishiv.session()
    session.sql(f"select st_geomfromwkb({wkb}, 4326) g").show(truncate=False)
    printed = capsys.readouterr().out.splitlines()[3].strip("|")
    (hashed,) = session.sql(f"select hash(concat(X'E6100000', {wkb})) h").collect()[0]
    assert printed == f"org.apache.spark.unsafe.types.BinaryView@{hashed & 0xFFFFFFFF:x}"


def test_a_type_the_schema_parser_lacks_does_not_fail_a_result_with_a_user_struct() -> None:
    """A struct shaped like the geometry carrier asks for the schema; a `time(6)` column beside it must not break."""
    df = krishiv.session().sql("select named_struct('srid', 1, 'wkb', X'00') s, TIME '12:00:00' t")
    [row] = df.collect()
    assert (row.s["srid"], bytes(row.s["wkb"])) == (1, b"\x00")


def test_a_geometry_beside_a_type_the_schema_parser_lacks_in_one_struct_stays_a_geometry(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Only the unparsed leaf (`time(6)`) falls back; the geometry in the same struct keeps its type."""
    pytest.importorskip("pandas")
    df = krishiv.session().sql(f"select named_struct('g', st_geomfromwkb({POINT}, 4326), 't', TIME '12:00:00') s")
    [row] = df.collect()
    assert isinstance(row.s["g"], Geometry)
    assert isinstance(df.toPandas().iloc[0, 0]["g"], Geometry)
    df.show(truncate=False)
    assert "BinaryView@" in capsys.readouterr().out
