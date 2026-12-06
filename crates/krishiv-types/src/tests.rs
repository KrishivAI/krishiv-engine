// SPDX-License-Identifier: Apache-2.0
//! Tests for the Spark data types: Arrow mapping, DDL names, coercion and equality.
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, TimeUnit};
use krishiv_common::error::ErrorClass;

use crate::arrow::{
    SPARK_METADATA_KEY, SPARK_TYPE_METADATA_KEY, canonical_arrow_type, client_arrow_type,
    edge_arrow_type, normalize_ingest_type,
};
use crate::{
    ArrayType, DataType, DecimalStorage, DecimalType, MapType, Metadata, Srid, StructField,
    StructType, TypeGrammar, UdtType, parse_data_type, parse_data_type_in,
};

fn dec(p: u32, s: u32) -> DataType {
    match DecimalType::try_new(p, s) {
        Ok(d) => DataType::Decimal(d),
        Err(e) => panic!("decimal({p},{s}): {e}"),
    }
}

/// One instance of every in-scope type, decimals at the storage boundary.
fn all_types() -> Vec<DataType> {
    "boolean tinyint smallint int bigint float double string binary decimal(0,0) decimal(10,2) \
     decimal(18,18) decimal(19,0) decimal(38,38) date timestamp timestamp_ntz time(0) time(3) \
     time(6) geometry(0) geometry(3857) geometry(4326) geometry(any) geography(4326) geography(any)"
        .split(' ')
        .map(|s| parse_data_type(s).unwrap_or_else(|e| panic!("{s}: {e}")))
        .collect()
}

/// Types whose canonical Arrow type alone reads back as another type.
fn needs_tag(t: &DataType) -> bool {
    *t == dec(0, 0)
        || matches!(
            t,
            DataType::Time { precision: 0..=5 }
                | DataType::Geometry { .. }
                | DataType::Geography { .. }
        )
}

#[test]
fn spark_to_arrow_to_spark_round_trips_every_type() {
    for t in all_types() {
        let field = t.to_arrow_field("c", true);
        assert_eq!(DataType::from_arrow_field(&field).as_ref(), Ok(&t), "{t}");
        assert!(t.is_valid_storage(&t.to_arrow()), "{t}");
        assert_eq!(field.metadata().is_empty(), !needs_tag(&t), "{t}");
        if !needs_tag(&t) {
            assert_eq!(DataType::from_arrow(&t.to_arrow()), Ok(t.clone()), "{t}");
            assert!(field.metadata().is_empty(), "{t}");
        }
    }
}

#[test]
fn canonical_arrow_types() {
    let ts = |tz: Option<&str>| ArrowType::Timestamp(TimeUnit::Microsecond, tz.map(Arc::from));
    let cases = [
        (DataType::Null, ArrowType::Null),
        (DataType::Boolean, ArrowType::Boolean),
        (DataType::Byte, ArrowType::Int8),
        (DataType::Short, ArrowType::Int16),
        (DataType::Integer, ArrowType::Int32),
        (DataType::Long, ArrowType::Int64),
        (DataType::Float, ArrowType::Float32),
        (DataType::Double, ArrowType::Float64),
        (DataType::String, ArrowType::Utf8View),
        (DataType::Binary, ArrowType::BinaryView),
        (dec(10, 2), ArrowType::Decimal64(10, 2)),
        (dec(38, 38), ArrowType::Decimal128(38, 38)),
        (DataType::Date, ArrowType::Date32),
        (DataType::Timestamp, ts(Some("UTC"))),
        (DataType::TimestampNtz, ts(None)),
        (
            DataType::Time { precision: 2 },
            ArrowType::Time64(TimeUnit::Nanosecond),
        ),
    ];
    for (t, arrow) in cases {
        assert_eq!(t.to_arrow(), arrow, "{t}");
    }
    let spatial = ArrowType::Struct(
        vec![
            Field::new("srid", ArrowType::Int32, false),
            Field::new("wkb", ArrowType::BinaryView, false),
        ]
        .into(),
    );
    for srid in [Srid::Fixed(0), Srid::Any] {
        assert_eq!(DataType::Geometry { srid }.to_arrow(), spatial);
        assert_eq!(DataType::Geography { srid }.to_arrow(), spatial);
    }
}

#[test]
fn time_arrow_mapping() {
    let ns = ArrowType::Time64(TimeUnit::Nanosecond);
    assert_eq!(
        DataType::from_arrow(&ns),
        Ok(DataType::Time { precision: 6 })
    );
    // Any precision is stored as nanoseconds; other units are not a time.
    assert!(DataType::Time { precision: 0 }.is_valid_storage(&ns));
    for a in [
        ArrowType::Time64(TimeUnit::Microsecond),
        ArrowType::Time32(TimeUnit::Millisecond),
        ArrowType::Time32(TimeUnit::Second),
    ] {
        assert!(!DataType::Time { precision: 6 }.is_valid_storage(&a), "{a}");
        let e = DataType::from_arrow(&a).map_err(|e| e.error_class());
        assert_eq!(e, Err(ErrorClass::KrishivUnsupportedFeature), "{a}");
    }
    let field = DataType::Time { precision: 3 }.to_arrow_field("t", false);
    assert_eq!(
        field
            .metadata()
            .get(SPARK_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("time(3)")
    );
}

#[test]
fn spatial_fields_need_their_tag() {
    let g = DataType::Geometry { srid: Srid::Any };
    let field = g.to_arrow_field("g", true);
    assert_eq!(
        field
            .metadata()
            .get(SPARK_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("geometry(any)")
    );
    // An untagged struct is not a spatial type: it reads as a plain struct.
    let plain = DataType::from_arrow(field.data_type()).unwrap_or_else(|e| panic!("{e}"));
    assert_ne!(plain, g);
    assert_eq!(plain.simple_string(), "struct<srid:int,wkb:binary>");
    let binary_child = ArrowType::Struct(
        vec![
            Field::new("srid", ArrowType::Int32, false),
            Field::new("wkb", ArrowType::Binary, false),
        ]
        .into(),
    );
    assert!(!g.is_valid_storage(&binary_child));
    assert!(!g.is_valid_storage(&ArrowType::BinaryView));
    let retagged =
        Field::new("g", ArrowType::BinaryView, true).with_metadata(field.metadata().clone());
    assert_eq!(
        DataType::from_arrow_field(&retagged).map_err(|e| e.error_class()),
        Err(ErrorClass::KrishivUnsupportedFeature)
    );
}

/// A user's type string under `spark.sql.timestampType = TIMESTAMP_NTZ` (Spark
/// `DataTypeAstBuilder.visitPrimitiveDataType`): a bare `TIMESTAMP`, at any depth, and 4.3's
/// `TIMESTAMP(6)` (`06` too) are `TIMESTAMP_NTZ`; `TIMESTAMP_LTZ` and the multi-word forms keep
/// their type; the canonical parse keeps `timestamp` LTZ.
#[test]
fn a_bare_timestamp_follows_the_session_timestamp_type() {
    let ntz = |s: &str, g| crate::parse_data_type_with(s, g, true);
    assert_eq!(
        ntz("timestamp", TypeGrammar::V4_2),
        Ok(DataType::TimestampNtz)
    );
    assert_eq!(
        ntz("TIMESTAMP(6)", TypeGrammar::V4_3),
        Ok(DataType::TimestampNtz)
    );
    assert_eq!(
        ntz("timestamp(06)", TypeGrammar::V4_3),
        Ok(DataType::TimestampNtz)
    );
    assert_eq!(
        ntz("timestamp_ltz", TypeGrammar::V4_3),
        Ok(DataType::Timestamp)
    );
    assert_eq!(
        ntz("timestamp with local time zone", TypeGrammar::V4_3),
        Ok(DataType::Timestamp)
    );
    assert_eq!(
        ntz("array<timestamp>", TypeGrammar::V4_3),
        parse_data_type("array<timestamp_ntz>")
    );
    assert_eq!(
        ntz("struct<a: map<string, timestamp>>", TypeGrammar::V4_3),
        parse_data_type("struct<a: map<string, timestamp_ntz>>")
    );
    assert!(ntz("timestamp(6)", TypeGrammar::V4_2).is_err());
    assert_eq!(
        crate::parse_data_type_with("timestamp", TypeGrammar::V4_3, false),
        Ok(DataType::Timestamp)
    );
    assert_eq!(parse_data_type("timestamp"), Ok(DataType::Timestamp));
}

/// The type grammar of a release (R3 review findings 7, 14, 15): 4.2 caps `TIME` at 6 and has no
/// timestamp precision; 4.3 takes `TIME(0..=9)` and `TIMESTAMP_NTZ(6)`, refuses 7..=9, and words
/// the range as `[0, 9]`.
#[test]
fn the_nanos_grammar_builds_the_nanosecond_timestamps() {
    let nanos = |s: &str| parse_data_type_in(s, TypeGrammar::V4_3.with_nanos(true));
    assert_eq!(nanos("timestamp_ntz(9)"), DataType::timestamp_ntz(9));
    assert_eq!(nanos("timestamp_ltz(7)"), DataType::timestamp_ltz(7));
    assert_eq!(nanos("timestamp(8)"), DataType::timestamp_ltz(8));
    assert_eq!(nanos("timestamp_ntz(6)"), Ok(DataType::TimestampNtz));
    assert!(nanos("timestamp_ntz(10)").is_err());
    assert!(parse_data_type_in("timestamp_ntz(9)", TypeGrammar::V4_3).is_err());
    assert_eq!(TypeGrammar::V4_2.with_nanos(true), TypeGrammar::V4_2);
}

#[test]
fn the_type_grammar_follows_the_release() {
    let class = |r: crate::error::Result<DataType>| r.err().map(|e| e.error_class());
    let v42 = |s: &str| parse_data_type_in(s, TypeGrammar::V4_2);
    let v43 = |s: &str| parse_data_type_in(s, TypeGrammar::V4_3);
    assert_eq!(v43("time(9)"), Ok(DataType::Time { precision: 9 }));
    assert_eq!(
        class(v42("time(7)")),
        Some(ErrorClass::UnsupportedTimePrecision)
    );
    assert!(
        v42("time(7)")
            .unwrap_err()
            .to_string()
            .contains("range [0, 6]")
    );
    assert!(
        v43("time(10)")
            .unwrap_err()
            .to_string()
            .contains("range [0, 9]")
    );
    assert_eq!(v43("timestamp_ntz(6)"), Ok(DataType::TimestampNtz));
    assert_eq!(v43("timestamp_ltz(06)"), Ok(DataType::Timestamp));
    assert_eq!(
        class(v43("timestamp_ntz(9)")),
        Some(ErrorClass::KrishivUnsupportedFeature)
    );
    assert_eq!(
        class(v43("timestamp_ntz(3)")),
        Some(ErrorClass::InvalidTimestampPrecision)
    );
    assert_eq!(
        class(v42("timestamp_ntz(6)")),
        Some(ErrorClass::UnsupportedDatatype)
    );
    // Schema JSON: 6 is the microsecond type, 7..=9 refused, anything else malformed.
    let field = |t: &str| {
        format!(
            r#"{{"type":"struct","fields":[{{"name":"a","type":"{t}","nullable":true,"metadata":{{}}}}]}}"#
        )
    };
    let ntz = DataType::from_json(&field("timestamp_ntz(6)")).unwrap();
    assert_eq!(ntz.simple_string(), "struct<a:timestamp_ntz>");
    assert_eq!(
        DataType::from_json(&field("timestamp_ltz(9)"))
            .unwrap()
            .simple_string(),
        "struct<a:timestamp_ltz(9)>"
    );
    assert_eq!(
        class(DataType::from_json(&field("timestamp_ntz(2)"))),
        Some(ErrorClass::InvalidTimestampPrecision)
    );
    assert_eq!(
        class(DataType::from_json(&field("timestamp_ntz(x)"))),
        Some(ErrorClass::InvalidJsonDataType)
    );
    // Spark 4.2.0's `nameToType` has no `timestamp_ntz(p)` / `timestamp_ltz(p)`: under 4.2 every
    // such name is `INVALID_JSON_DATA_TYPE` naming it, but `(6)`, which Krishiv still reads.
    for name in [
        "timestamp_ntz(9)",
        "timestamp_ltz(7)",
        "timestamp_ntz(3)",
        "timestamp_ltz(0)",
    ] {
        let e = DataType::from_json_in(&field(name), TypeGrammar::V4_2).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InvalidJsonDataType, "{name}");
        assert_eq!(
            e.message_parameters(),
            [("invalidType", name.to_owned())],
            "{name}"
        );
    }
    let ntz = DataType::from_json_in(&field("timestamp_ntz(6)"), TypeGrammar::V4_2).unwrap();
    assert_eq!(ntz.simple_string(), "struct<a:timestamp_ntz>");
    assert!(DataType::from_json_in(&field("timestamp_ntz(9)"), TypeGrammar::V4_3).is_ok());
    // A `time(9)` read under 4.2 is refused with 4.2's text.
    let t9 = DataType::from_json_in(&field("time(9)"), TypeGrammar::V4_2).unwrap_err();
    assert!(t9.to_string().contains("range [0, 6]"));
    assert!(DataType::from_json_in(&field("time(9)"), TypeGrammar::V4_3).is_ok());
    // A `time(10)` parse error is worded as the selected release words it.
    let t10 = DataType::from_json_in(&field("time(10)"), TypeGrammar::V4_2).unwrap_err();
    assert!(t10.to_string().contains("range [0, 6]"), "{t10}");
    let t10 = DataType::from_json_in(&field("time(10)"), TypeGrammar::V4_3).unwrap_err();
    assert!(t10.to_string().contains("range [0, 9]"), "{t10}");
}

#[test]
fn time_precision_bounds_follow_spark() {
    for p in 0..=9 {
        let t = DataType::time(p);
        assert_eq!(
            t.as_ref().map(DataType::simple_string),
            Ok(format!("time({p})"))
        );
    }
    let e = DataType::time(10).err();
    assert_eq!(
        e.map(|e| e.to_string()).as_deref(),
        Some(
            "[UNSUPPORTED_TIME_PRECISION] The seconds precision 10 of the TIME data type is out \
             of the supported range [0, 9]. SQLSTATE: 0A001"
        )
    );
    assert!(DataType::time(u32::MAX).is_err());
    assert_eq!(parse_data_type("time"), Ok(DataType::Time { precision: 6 }));
    assert_eq!(
        parse_data_type("time(2) without time zone"),
        Ok(DataType::Time { precision: 2 })
    );
}

#[test]
fn srids_follow_spark() {
    assert_eq!(
        DataType::geometry(Srid::Fixed(3857)),
        Ok(DataType::Geometry {
            srid: Srid::Fixed(3857)
        })
    );
    assert!(DataType::geography(Srid::Any).is_ok());
    for (srid, geographic) in [
        (1, false),
        (-1, false),
        (0, true),
        (3857, true),
        (9999, true),
    ] {
        let t = if geographic {
            DataType::geography(Srid::Fixed(srid))
        } else {
            DataType::geometry(Srid::Fixed(srid))
        };
        let e = t.err();
        assert_eq!(
            e.as_ref()
                .map(krishiv_common::error::KrishivError::error_class),
            Some(ErrorClass::StInvalidSridValue),
            "{srid}"
        );
        assert_eq!(
            e.map(|e| e.message_parameters().to_vec()),
            Some(vec![("srid", srid.to_string())])
        );
    }
    assert_eq!(Srid::crs(0, false), Some("SRID:0"));
    assert_eq!(Srid::crs(3857, false), Some("EPSG:3857"));
    assert_eq!(Srid::crs(4326, false), Some("OGC:CRS84"));
    assert_eq!(Srid::crs(4326, true), Some("OGC:CRS84"));
    assert_eq!(Srid::crs(3857, true), None);
    for s in [Srid::Any, Srid::Fixed(0), Srid::Fixed(4326)] {
        assert_eq!(Srid::from_i32(s.to_i32()), s);
    }
    assert_eq!(Srid::Any.to_i32(), -1);
    // `ANY` must close the argument list and end the type.
    for s in ["geometry(any", "geometry(any,1)", "geography(any) int"] {
        let e = parse_data_type(s).map_err(|e| e.error_class());
        assert_eq!(e, Err(ErrorClass::ParseSyntaxError), "{s}");
    }
}

#[test]
fn time_and_spatial_types_round_trip_through_json() {
    // Spark's JSON names from the type-string fixture.
    let cases = [
        (DataType::Time { precision: 0 }, "\"time(0)\""),
        (DataType::Time { precision: 6 }, "\"time(6)\""),
        (
            DataType::Geometry {
                srid: Srid::Fixed(0),
            },
            "\"geometry(SRID:0)\"",
        ),
        (
            DataType::Geometry {
                srid: Srid::Fixed(3857),
            },
            "\"geometry(EPSG:3857)\"",
        ),
        (
            DataType::Geometry {
                srid: Srid::Fixed(4326),
            },
            "\"geometry(OGC:CRS84)\"",
        ),
        (
            DataType::Geometry { srid: Srid::Any },
            "\"geometry(SRID:ANY)\"",
        ),
        (
            DataType::Geography {
                srid: Srid::Fixed(4326),
            },
            "\"geography(OGC:CRS84, SPHERICAL)\"",
        ),
        (
            DataType::Geography { srid: Srid::Any },
            "\"geography(SRID:ANY, SPHERICAL)\"",
        ),
    ];
    for (t, json) in cases {
        assert_eq!(t.json(), json, "{t}");
        assert_eq!(DataType::from_json(&t.json()).as_ref(), Ok(&t), "{t}");
    }
    // Nested under arrays, maps and structs too.
    let nested: DataType = ArrayType::new(
        MapType::new(
            DataType::Time { precision: 3 },
            DataType::Geometry { srid: Srid::Any },
            true,
        )
        .into(),
        true,
    )
    .into();
    assert_eq!(DataType::from_json(&nested.json()).as_ref(), Ok(&nested));
    let class = |s: &str| DataType::from_json(s).map_err(|e| e.error_class());
    // `time(7)` is Spark 4.3's (the default grammar); Spark 4.2 refuses it.
    assert_eq!(class("\"time(7)\""), Ok(DataType::Time { precision: 7 }));
    assert_eq!(
        DataType::from_json_in("\"time(7)\"", TypeGrammar::V4_2).map_err(|e| e.error_class()),
        Err(ErrorClass::UnsupportedTimePrecision)
    );
    assert_eq!(
        class("\"geography(SRID:0, SPHERICAL)\""),
        Err(ErrorClass::StInvalidSridValue)
    );
    assert_eq!(
        class("\"geometry(SRID:1)\""),
        Err(ErrorClass::InvalidJsonDataType)
    );
}

#[test]
fn decimal_i64_fast_path_up_to_precision_18() {
    for p in 0..=38_u32 {
        let DataType::Decimal(d) = dec(p, 0) else {
            panic!("not a decimal");
        };
        assert_eq!(d.storage() == DecimalStorage::I64, p <= 18, "p={p}");
        // The carrier follows the precision; every carrier is valid storage.
        let p8 = d.precision().max(1);
        let carrier = if p <= 18 {
            ArrowType::Decimal64(p8, 0)
        } else {
            ArrowType::Decimal128(p8, 0)
        };
        assert_eq!(DataType::Decimal(d).to_arrow(), carrier);
        assert!(DataType::Decimal(d).is_valid_storage(&ArrowType::Decimal64(p8, 0)));
        assert!(DataType::Decimal(d).is_valid_storage(&ArrowType::Decimal128(p8, 0)));
    }
    assert!(!dec(10, 2).is_valid_storage(&ArrowType::Decimal128(10, 3)));
    assert_eq!(
        DataType::from_arrow(&ArrowType::Decimal64(9, 2)),
        Ok(dec(9, 2))
    );
    assert_eq!(
        DataType::from_arrow(&ArrowType::Decimal32(9, 2)),
        Ok(dec(9, 2))
    );
}

#[test]
fn decimal_0_0_is_stored_as_precision_1_with_a_tag() {
    use arrow_array::{Array, Decimal64Array, Decimal128Array};
    let t = dec(0, 0);
    let field = t.to_arrow_field("z", true);
    assert_eq!(field.data_type(), &ArrowType::Decimal64(1, 0));
    assert_eq!(
        field
            .metadata()
            .get(SPARK_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("decimal(0,0)")
    );
    assert_eq!(DataType::from_arrow_field(&field), Ok(t.clone()));
    // A real array of the field's type (Arrow rejects precision 0).
    let array = Decimal64Array::from(vec![Some(0), None]).with_precision_and_scale(1, 0);
    let array = array.unwrap_or_else(|e| panic!("{e}"));
    assert!(array.validate_decimal_precision(1).is_ok());
    assert_eq!(array.data_type(), field.data_type());
    assert!(
        Decimal128Array::from(vec![Some(0)])
            .with_precision_and_scale(0, 0)
            .is_err()
    );
    // Untagged Decimal128(0, 0) input still reads as decimal(0,0).
    assert_eq!(DataType::from_arrow(&ArrowType::Decimal128(0, 0)), Ok(t));
}

#[test]
fn timestamps_distinguish_ltz_and_ntz() {
    let any_zone = ArrowType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+05:30")));
    assert_eq!(DataType::from_arrow(&any_zone), Ok(DataType::Timestamp));
    let none = ArrowType::Timestamp(TimeUnit::Microsecond, None);
    assert_eq!(DataType::from_arrow(&none), Ok(DataType::TimestampNtz));
    assert!(!DataType::Timestamp.is_valid_storage(&none));
    assert!(!DataType::TimestampNtz.is_valid_storage(&any_zone));
    // Any zone label (even "") is a timestamp; ingest re-labels it to UTC.
    let empty = ArrowType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("")));
    assert_eq!(DataType::from_arrow(&empty), Ok(DataType::Timestamp));
    assert!(!DataType::Timestamp.is_valid_storage(&any_zone));
    for a in [&any_zone, &empty] {
        assert_eq!(normalize_ingest_type(a), DataType::Timestamp.to_arrow());
    }
    assert_eq!(normalize_ingest_type(&none), none);
    assert_eq!(normalize_ingest_type(&ArrowType::Utf8), ArrowType::Utf8);
    assert_eq!(
        DataType::from_arrow(&ArrowType::Timestamp(TimeUnit::Nanosecond, None)),
        Ok(DataType::TimestampNtzNanos { precision: 9 })
    );
    for unit in [TimeUnit::Second, TimeUnit::Millisecond] {
        let e = DataType::from_arrow(&ArrowType::Timestamp(unit, None));
        assert_eq!(
            e.map_err(|e| e.error_class()),
            Err(ErrorClass::KrishivUnsupportedFeature)
        );
    }
}

#[test]
fn arrow_storage_alternatives() {
    for a in [ArrowType::Utf8, ArrowType::LargeUtf8, ArrowType::Utf8View] {
        assert_eq!(DataType::from_arrow(&a), Ok(DataType::String));
    }
    for a in [
        ArrowType::Binary,
        ArrowType::LargeBinary,
        ArrowType::BinaryView,
    ] {
        assert_eq!(DataType::from_arrow(&a), Ok(DataType::Binary));
        assert!(DataType::String.is_valid_storage(&a));
        assert!(!DataType::Binary.is_valid_storage(&ArrowType::Utf8));
    }
    for a in [
        ArrowType::Date64,
        ArrowType::UInt32,
        ArrowType::Float16,
        ArrowType::Decimal256(10, 2),
    ] {
        let e = DataType::from_arrow(&a).map_err(|e| e.error_class());
        assert_eq!(e, Err(ErrorClass::KrishivUnsupportedFeature), "{a}");
    }
}

#[test]
fn arrow_decimal_bounds_follow_spark() {
    let class = |a: ArrowType| DataType::from_arrow(&a).map_err(|e| e.error_class());
    assert_eq!(class(ArrowType::Decimal128(38, 38)), Ok(dec(38, 38)));
    assert_eq!(
        class(ArrowType::Decimal128(39, 0)),
        Err(ErrorClass::DecimalPrecisionExceedsMaxPrecision)
    );
    assert_eq!(
        class(ArrowType::Decimal128(10, -2)),
        Err(ErrorClass::NegativeScaleDisallowed)
    );
    assert_eq!(
        class(ArrowType::Decimal128(5, 6)),
        Err(ErrorClass::LegacyErrorTemp1228)
    );
}

#[test]
fn binary_safe_string_field_carries_spark_type() {
    let f = DataType::String.to_arrow_field_with_storage("s", ArrowType::BinaryView, true);
    let f = f.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(f.data_type(), &ArrowType::BinaryView);
    assert_eq!(
        f.metadata()
            .get(SPARK_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("string")
    );
    assert_eq!(DataType::from_arrow_field(&f), Ok(DataType::String));

    // Storage that already reads back as the type carries no tag.
    let f = DataType::String.to_arrow_field_with_storage("s", ArrowType::Utf8, false);
    assert!(f.is_ok_and(|f| f.metadata().is_empty()));

    let bad = DataType::Integer.to_arrow_field_with_storage("i", ArrowType::Int64, true);
    assert_eq!(
        bad.map_err(|e| e.error_class()),
        Err(ErrorClass::KrishivUnsupportedFeature)
    );
    let tagged = |tag: &str, arrow: ArrowType| {
        let f = Field::new("x", arrow, true).with_metadata(
            [(SPARK_TYPE_METADATA_KEY.to_owned(), tag.to_owned())]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
        );
        DataType::from_arrow_field(&f).map_err(|e| e.error_class())
    };
    assert_eq!(
        tagged("int", ArrowType::Utf8),
        Err(ErrorClass::KrishivUnsupportedFeature)
    );
    assert_eq!(
        tagged("int(", ArrowType::Int32),
        Err(ErrorClass::ParseSyntaxError)
    );
}

#[test]
fn decimal_bounds_follow_spark() {
    // Spark's messages and parameters are checked against the fixture in
    // tests/spark_type_strings.rs.
    assert!(DecimalType::try_new(38, 38).is_ok() && DecimalType::try_new(0, 0).is_ok());
    let class = |p, s| DecimalType::try_new(p, s).map_err(|e| e.error_class());
    assert_eq!(
        class(39, 0),
        Err(ErrorClass::DecimalPrecisionExceedsMaxPrecision)
    );
    assert_eq!(class(39, 40), Err(ErrorClass::LegacyErrorTemp1228));
    assert_eq!(class(10, 0), Ok(DecimalType::USER_DEFAULT));
    assert_eq!(
        DataType::from(DecimalType::SYSTEM_DEFAULT).sql(),
        "DECIMAL(38,18)"
    );
}

#[test]
fn every_decimal_prints_and_reparses() {
    for p in 0..=38 {
        for s in 0..=p {
            let t = dec(p, s);
            for text in [
                t.simple_string(),
                t.catalog_string(),
                t.sql(),
                t.type_name(),
            ] {
                assert_eq!(parse_data_type(&text), Ok(t.clone()), "{text}");
            }
            assert_eq!(t.to_string().parse::<DataType>(), Ok(t));
        }
    }
}

#[test]
fn every_type_prints_and_reparses() {
    for t in all_types() {
        for text in [t.simple_string(), t.catalog_string(), t.sql()] {
            assert_eq!(parse_data_type(&text), Ok(t.clone()), "{text}");
            assert_eq!(
                parse_data_type(&format!(" \t{text}\n")),
                Ok(t.clone()),
                "{text}"
            );
            assert_eq!(
                parse_data_type(&text.to_ascii_uppercase()),
                Ok(t.clone()),
                "{text}"
            );
        }
    }
}

#[test]
fn parser_never_panics_on_token_soup() {
    let pieces: Vec<&str> = "int|decimal|timestamp|with|local|time|zone|(|)|,|38|39|-|1.5|`|<|>|\
         array|string|collate| |é|\u{0}|999999999999|\t|dec|numeric|without|:|struct|geometry|\
         geography|any|4326|3857|0|6|7"
        .split('|')
        .collect();
    // Deterministic xorshift generator: the same inputs on every run.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let n = u64::try_from(pieces.len()).unwrap_or(1);
    for _ in 0..20_000 {
        let mut s = String::new();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        for _ in 0..(state % 8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let i = usize::try_from(state % n).unwrap_or(0);
            s.push_str(pieces.get(i).copied().unwrap_or(""));
        }
        if let Ok(t) = parse_data_type(&s) {
            assert_eq!(parse_data_type(&t.simple_string()), Ok(t), "{s:?}");
        }
    }
}

#[test]
fn parser_error_classes() {
    let class = |s: &str| parse_data_type(s).map_err(|e| e.error_class());
    assert_eq!(class(" \t"), Err(ErrorClass::ParseEmptyStatement));
    assert_eq!(class("foo"), Err(ErrorClass::UnsupportedDatatype));
    assert_eq!(class("`int`"), Err(ErrorClass::UnsupportedDatatype));
    assert_eq!(class("int int"), Err(ErrorClass::ParseSyntaxError));
    assert_eq!(class("int /* x"), Err(ErrorClass::UnclosedBracketedComment));
    assert_eq!(class("inté"), Err(ErrorClass::InvalidIdentifier));
    assert_eq!(class("int /* a /* b */ */ -- c"), Ok(DataType::Integer));
    let e = parse_data_type("decimal(5,0099999999999)").err();
    let params = e
        .as_ref()
        .map(krishiv_common::error::KrishivError::message_parameters);
    assert_eq!(
        params,
        Some(
            &[
                ("scale", "99999999999".to_owned()),
                ("precision", "5".to_owned())
            ][..]
        )
    );
    assert_eq!(class("decimal(5,6)"), Err(ErrorClass::LegacyErrorTemp1228));
    assert_eq!(
        class("array<char(3)>"),
        Err(ErrorClass::KrishivUnsupportedFeature)
    );
    // Spark 4.2 has no timestamp precision; 4.3 (the default grammar) takes only 6 and 7..=9.
    let e = parse_data_type_in("timestamp(3)", TypeGrammar::V4_2).err();
    assert_eq!(
        e.map(|e| e.to_string()).as_deref(),
        Some("[UNSUPPORTED_DATATYPE] Unsupported data type \"TIMESTAMP(3)\". SQLSTATE: 0A000")
    );
    assert_eq!(
        parse_data_type("timestamp(3)").map_err(|e| e.error_class()),
        Err(ErrorClass::InvalidTimestampPrecision)
    );
}

#[test]
fn trailing_unrecognized_character_gets_the_extra_input_hint() {
    // Spark's lexer has no token for `#`, `@`, `$`, `{` or `}`, so a trailing
    // one is UNRECOGNIZED and reported as extra input; a recognized
    // punctuation character is not.
    for c in ['#', '@', '$', '{', '}'] {
        let e = parse_data_type(&format!("int{c}")).unwrap_err();
        assert!(
            e.to_string().contains(&format!("extra input '{c}'")),
            "{c}: {e}"
        );
    }
    let e = parse_data_type("int;").unwrap_err();
    assert!(!e.to_string().contains("extra input"), "{e}");
}

#[test]
fn void_is_spark_null_type() {
    let t = DataType::Null;
    assert_eq!(t.simple_string(), "void");
    assert_eq!(t.sql(), "VOID");
    assert_eq!(t.type_name(), "void");
    assert_eq!(crate::parse_data_type("VOID"), Ok(DataType::Null));
    assert_eq!(DataType::from_arrow(&ArrowType::Null), Ok(DataType::Null));
}

fn ty(s: &str) -> DataType {
    parse_data_type(s).unwrap_or_else(|e| panic!("{s}: {e}"))
}

/// Nested types up to depth 4, with every nullability flag, metadata and
/// children that need an Arrow type tag.
fn nested_types() -> Vec<DataType> {
    let mut out: Vec<DataType> = [
        "array<int>",
        "array<array<array<array<int>>>>",
        "map<string,array<double>>",
        "map<map<int,int>,int>",
        "struct<>",
        "struct<a:int not null,b:string comment 'c',`x y`:binary>",
        "array<struct<a:int,b:map<string,array<decimal(0,0)>>>>",
        "map<string,struct<a:array<map<int,struct<b:timestamp_ntz not null>>>>>",
        "struct<a:struct<b:struct<c:struct<d:decimal(38,38)>>>>",
    ]
    .into_iter()
    .map(ty)
    .collect();
    out.push(ArrayType::new(DataType::Long, false).into());
    out.push(MapType::new(DataType::String, DataType::Date, false).into());
    out
}

#[test]
fn nested_types_round_trip_through_arrow_json_and_ddl() {
    for t in nested_types() {
        assert_eq!(DataType::from_arrow(&t.to_arrow()).as_ref(), Ok(&t), "{t}");
        let field = t.to_arrow_field("c", false);
        assert!(field.metadata().is_empty(), "{t}");
        assert_eq!(DataType::from_arrow_field(&field).as_ref(), Ok(&t), "{t}");
        assert_eq!(DataType::from_json(&t.json()).as_ref(), Ok(&t), "{t}");
        // `sql` keeps nullability, quoting and comments; DDL defaults only
        // the array and map flags.
        let defaults = !matches!(&t, DataType::Array(a) if !a.contains_null())
            && !matches!(&t, DataType::Map(m) if !m.value_contains_null());
        if defaults {
            assert_eq!(parse_data_type(&t.sql()).as_ref(), Ok(&t), "{t}");
        }
    }
    assert_eq!(ty("array<array<array<array<int>>>>").nesting_depth(), 4);
    assert_eq!(DataType::Integer.nesting_depth(), 0);
}

#[test]
fn nested_arrow_layout_follows_spark_arrow_utils() {
    let list = |f: Field| ArrowType::List(Arc::new(f));
    assert_eq!(
        ty("array<int>").to_arrow(),
        list(Field::new("element", ArrowType::Int32, true))
    );
    let ArrowType::Map(entries, sorted) = ty("map<string,int>").to_arrow() else {
        panic!("not a map");
    };
    assert!(!sorted && !entries.is_nullable());
    assert_eq!(entries.name(), "entries");
    let ArrowType::Struct(kv) = entries.data_type() else {
        panic!("map entries are not a struct");
    };
    assert_eq!((kv[0].name().as_str(), kv[0].is_nullable()), ("key", false));
    assert_eq!(
        (kv[1].name().as_str(), kv[1].is_nullable()),
        ("value", true)
    );
    // A child that needs a tag carries it, as a column would.
    let ArrowType::List(child) = ty("array<decimal(0,0)>").to_arrow() else {
        panic!("not a list");
    };
    assert_eq!(
        child
            .metadata()
            .get(SPARK_TYPE_METADATA_KEY)
            .map(String::as_str),
        Some("decimal(0,0)")
    );
    // Other layouts read too: `LargeList`, any child names.
    let large = ArrowType::LargeList(Arc::new(Field::new("item", ArrowType::Utf8, false)));
    assert_eq!(
        DataType::from_arrow(&large),
        Ok(ArrayType::new(DataType::String, false).into())
    );
    let commented = ty("struct<a:int comment 'c'>").to_arrow();
    let ArrowType::Struct(fields) = &commented else {
        panic!("not a struct");
    };
    assert_eq!(
        fields[0]
            .metadata()
            .get(SPARK_METADATA_KEY)
            .map(String::as_str),
        Some(r#"{"comment":"c"}"#)
    );
}

#[test]
fn nesting_deeper_than_the_limit_is_refused_everywhere() {
    let deep = |n: usize| format!("{}int{}", "array<".repeat(n), ">".repeat(n));
    let max = DataType::MAX_NESTING_DEPTH;
    let ok = ty(&deep(max));
    assert_eq!(ok.nesting_depth(), max);
    let class =
        |r: Result<DataType, krishiv_common::error::KrishivError>| r.map_err(|e| e.error_class());
    assert_eq!(
        class(parse_data_type(&deep(max + 1))),
        Err(ErrorClass::FailedToParseTooComplex)
    );
    assert_eq!(class(DataType::from_arrow(&ok.to_arrow())), Ok(ok.clone()));
    let too_deep: DataType = ArrayType::new(ok.clone(), true).into();
    assert_eq!(
        class(DataType::from_arrow(&too_deep.to_arrow())),
        Err(ErrorClass::FailedToParseTooComplex)
    );
    assert_eq!(class(DataType::from_json(&ok.json())), Ok(ok));
    assert_eq!(
        class(DataType::from_json(&too_deep.json())),
        Err(ErrorClass::FailedToParseTooComplex)
    );
    // Far deeper input fails cleanly, without exhausting the stack.
    assert!(parse_data_type(&deep(100_000)).is_err());
    assert!(DataType::from_json(&"[".repeat(100_000)).is_err());
}

#[test]
fn json_that_is_no_type_is_invalid_json_data_type() {
    for json in [
        "",
        "{}",
        r#""int""#,
        r#""bigint""#,
        r#"{"type":"array","elementType":"integer"}"#,
        r#"{"type":"array","elementType":"integer","containsNull":true,"x":1}"#,
        r#"{"type":"map","keyType":"integer","valueType":"integer","valueContainsNull":1}"#,
        r#"{"type":"struct","fields":[{"name":"a","type":"integer"}]}"#,
        r#"{"type":"struct","fields":[{"name":"a","type":"integer","nullable":true,"metadata":[]}]}"#,
        r#""decimal(1.5,0)""#,
    ] {
        let class = DataType::from_json(json).map_err(|e| e.error_class());
        assert_eq!(class, Err(ErrorClass::InvalidJsonDataType), "{json}");
    }
    let json = |s: &str| DataType::from_json(s).map_err(|e| e.error_class());
    assert_eq!(
        json(r#""decimal""#),
        Ok(DataType::Decimal(DecimalType::USER_DEFAULT))
    );
    assert_eq!(json(r#""decimal( 10 , 2 )""#), Ok(dec(10, 2)));
    assert_eq!(
        json(r#""decimal(10,-1)""#),
        Err(ErrorClass::NegativeScaleDisallowed)
    );
    assert_eq!(
        json(r#""char(3)""#),
        Err(ErrorClass::KrishivUnsupportedFeature)
    );
    // Metadata is optional, as in Spark.
    assert_eq!(
        json(r#"{"type":"struct","fields":[{"name":"a","type":"long","nullable":false}]}"#),
        Ok(StructType::new([StructField::new("a", DataType::Long, false)]).into())
    );
}

#[test]
fn spark_type_equalities() {
    let a = ty("struct<a:array<int>,b:map<string,int>>");
    let nullability: DataType = StructType::new([
        StructField::new("a", ArrayType::new(DataType::Integer, false).into(), false),
        StructField::new(
            "b",
            MapType::new(DataType::String, DataType::Integer, false).into(),
            true,
        )
        .with_metadata(Metadata::with_comment("c")),
    ])
    .into();
    assert_ne!(a, nullability);
    assert!(a.equals_ignore_nullability(&nullability));
    let upper = ty("struct<A:array<int>,b:map<string,int>>");
    assert!(!a.equals_ignore_nullability(&upper));
    assert!(a.equals_ignore_case_and_nullability(&upper));
    let renamed = ty("struct<x:array<int>,y:map<string,int>>");
    assert!(!a.equals_ignore_case_and_nullability(&renamed));
    assert!(a.equals_structurally(&renamed, false));
    assert!(!a.equals_structurally(&nullability, false));
    assert!(a.equals_structurally(&nullability, true));
    assert!(!a.equals_structurally(&ty("struct<a:array<bigint>,b:map<string,int>>"), true));
    // Union: the first side's names and metadata, either side's nulls.
    let merged = nullability.union_like_merge(&renamed);
    assert_eq!(
        merged.json(),
        r#"{"type":"struct","fields":[{"name":"a","type":{"type":"array","elementType":"integer","containsNull":true},"nullable":true,"metadata":{}},{"name":"b","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":true},"nullable":true,"metadata":{"comment":"c"}}]}"#
    );
}

#[test]
fn struct_strings_quote_names_and_escape_comments_as_spark() {
    let t = ty(r"struct<`a b`:int comment 'it\'s', `select`:string not null, _x1:int>");
    assert_eq!(t.simple_string(), "struct<a b:int,select:string,_x1:int>");
    assert_eq!(
        t.sql(),
        r"STRUCT<`a b`: INT COMMENT 'it\'s', select: STRING NOT NULL, _x1: INT>"
    );
    assert_eq!(parse_data_type(&t.sql()).as_ref(), Ok(&t));
    // The empty struct parses as `<>` and as `< >`.
    assert_eq!(ty("struct<>"), ty("struct< >"));
}

/// Metadata keys print sorted whatever order they arrive in: the JSON form,
/// and so the plan codec's bytes, must not depend on serde_json's map
/// (`preserve_order` enabled by any crate would change it).
#[test]
fn metadata_prints_with_sorted_keys() {
    let t = DataType::from_json(
        r#"{"type":"struct","fields":[{"name":"a","type":"integer","nullable":true,"metadata":{"z":1,"comment":"c","b":[true]}}]}"#,
    )
    .unwrap();
    assert!(
        t.json()
            .contains(r#""metadata":{"b":[true],"comment":"c","z":1}"#),
        "{}",
        t.json()
    );
}

#[test]
fn field_names_compare_as_java_ignores_case() {
    use crate::equals_ignore_case as eq;
    assert!(eq("abc", "ABC") && eq("é", "É") && eq("straße", "STRAßE"));
    assert!(!eq("straße", "STRASSE") && !eq("a", "b") && !eq("a", "aa"));
    let t = ty("struct<`é`:int>");
    assert!(t.equals_ignore_case_and_nullability(&ty("struct<`É`:int>")));
}

#[test]
fn a_type_tag_counts_towards_the_nesting_limit() {
    let inner = format!(
        "{}int{}",
        "array<".repeat(DataType::MAX_NESTING_DEPTH),
        ">".repeat(DataType::MAX_NESTING_DEPTH)
    );
    let tagged = Field::new("element", ArrowType::Int32, true).with_metadata(
        std::collections::HashMap::from([(SPARK_TYPE_METADATA_KEY.to_owned(), inner)]),
    );
    let outer = ArrowType::List(Arc::new(tagged));
    assert_eq!(
        DataType::from_arrow(&outer).map_err(|e| e.error_class()),
        Err(ErrorClass::FailedToParseTooComplex)
    );
}

/// A malformed WKB value is Spark's `WKB_PARSE_ERROR` with the problem and
/// the byte position.
#[test]
fn malformed_wkb_is_a_wkb_parse_error() {
    use crate::geo::{ByteOrder, SpatialKind, rewrite};
    let e = rewrite(&[], SpatialKind::Geometry, ByteOrder::Ndr).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::WkbParseError);
    assert_eq!(
        e.message_parameters().to_vec(),
        vec![
            ("parseError", "WKB data is empty or null".to_owned()),
            ("pos", "0".to_owned())
        ]
    );
}

/// `geometry(any)` and `geography(any)` nest like any other type: the token
/// after `(any)` is the enclosing type's, and only at the top level is more
/// input an error.
#[test]
fn any_srid_spatial_types_nest() {
    for (ddl, want) in [
        ("array<geometry(any)>", "array<geometry(any)>"),
        ("map<string,geography(any)>", "map<string,geography(any)>"),
        (
            "struct<a:geometry(any) not null,b:int>",
            "struct<a:geometry(any),b:int>",
        ),
    ] {
        let t = parse_data_type(ddl).unwrap_or_else(|e| panic!("{ddl}: {e}"));
        assert_eq!(t.simple_string(), want, "{ddl}");
    }
    let e = parse_data_type("geography(any) int").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ParseSyntaxError);
}

#[test]
fn decimal_carriers_map_through_nested_types() {
    let item = |t: ArrowType| Arc::new(Field::new("item", t, true));
    let list = |t| ArrowType::List(item(t));
    let row = |t| ArrowType::Struct(vec![Field::new("d", t, true)].into());
    assert_eq!(
        canonical_arrow_type(&row(list(ArrowType::Decimal128(18, 2)))),
        row(list(ArrowType::Decimal64(18, 2)))
    );
    assert_eq!(
        canonical_arrow_type(&ArrowType::Decimal32(5, 2)),
        ArrowType::Decimal64(5, 2)
    );
    assert_eq!(
        canonical_arrow_type(&ArrowType::Decimal128(19, 2)),
        ArrowType::Decimal128(19, 2)
    );
    assert_eq!(
        client_arrow_type(&row(list(ArrowType::Decimal64(18, 2)))),
        row(list(ArrowType::Decimal128(18, 2)))
    );
    let map = ArrowType::Map(item(row(ArrowType::Decimal64(3, 0))), false);
    assert_eq!(
        client_arrow_type(&map),
        ArrowType::Map(item(row(ArrowType::Decimal128(3, 0))), false)
    );
    let large = ArrowType::LargeList(item(ArrowType::Decimal64(3, 0)));
    assert_eq!(
        client_arrow_type(&large),
        ArrowType::LargeList(item(ArrowType::Decimal128(3, 0)))
    );
    // A fixed-size list of decimals is no vector carrier (design P3-T075): it enters a query as a plain list.
    let fixed = ArrowType::FixedSizeList(item(ArrowType::Decimal128(3, 0)), 2);
    assert_eq!(
        canonical_arrow_type(&fixed),
        ArrowType::List(item(ArrowType::Decimal64(3, 0)))
    );
    assert_eq!(client_arrow_type(&ArrowType::Int32), ArrowType::Int32);
}

#[test]
fn interval_arrow_mapping_keeps_fields_in_the_tag() {
    use crate::arrow::SPARK_TYPE_METADATA_KEY;
    use crate::{DayTimeField as D, YearMonthField as Y};
    use arrow_schema::{IntervalUnit, TimeUnit};
    let month = DataType::YearMonthInterval {
        start: Y::Month,
        end: Y::Month,
    };
    let hour_to_second = DataType::day_time_interval(D::Hour, D::Second).unwrap();
    for (t, carrier, tagged) in [
        (
            DataType::DEFAULT_YEAR_MONTH_INTERVAL,
            ArrowType::Interval(IntervalUnit::YearMonth),
            false,
        ),
        (
            month.clone(),
            ArrowType::Interval(IntervalUnit::YearMonth),
            true,
        ),
        (
            DataType::DEFAULT_DAY_TIME_INTERVAL,
            ArrowType::Duration(TimeUnit::Microsecond),
            false,
        ),
        (
            hour_to_second,
            ArrowType::Duration(TimeUnit::Microsecond),
            true,
        ),
        (
            DataType::CalendarInterval,
            crate::arrow::calendar_struct(),
            false,
        ),
    ] {
        assert_eq!(t.to_arrow(), carrier, "{t}");
        let field = t.to_arrow_field("i", true);
        assert_eq!(
            field.metadata().contains_key(SPARK_TYPE_METADATA_KEY),
            tagged,
            "{t}"
        );
        assert_eq!(DataType::from_arrow_field(&field).unwrap(), t);
    }
    // Arrow alone gives the default fields, as Spark's `fromArrowType` does.
    assert_eq!(
        DataType::from_arrow(&month.to_arrow()).unwrap(),
        DataType::DEFAULT_YEAR_MONTH_INTERVAL
    );
}

#[test]
fn interval_constructors_refuse_fields_that_decrease() {
    use crate::{DayTimeField as D, YearMonthField as Y};
    use krishiv_common::error::ErrorClass;
    let class = ErrorClass::InvalidIntervalFormatUnsupportedFromToExpression;
    assert_eq!(
        DataType::year_month_interval(Y::Month, Y::Year)
            .unwrap_err()
            .error_class(),
        class
    );
    assert_eq!(
        DataType::day_time_interval(D::Second, D::Hour)
            .unwrap_err()
            .error_class(),
        class
    );
    assert_eq!(
        DataType::year_month_interval(Y::Year, Y::Year).unwrap(),
        DataType::YearMonthInterval {
            start: Y::Year,
            end: Y::Year
        }
    );
}

#[test]
fn calendar_intervals_ride_a_marked_struct_and_month_day_nano_only_at_the_edges() {
    use crate::arrow::{
        calendar_struct, canonical_arrow_type, edge_arrow_type, is_calendar_struct,
    };
    use crate::calendar::{
        CalendarValue, Calendars, calendar_array, from_month_day_nano, to_month_day_nano,
    };
    let mdn = ArrowType::Interval(arrow_schema::IntervalUnit::MonthDayNano);
    assert!(is_calendar_struct(&DataType::CalendarInterval.to_arrow()));
    assert_eq!(
        DataType::from_arrow(&calendar_struct()).unwrap(),
        DataType::CalendarInterval
    );
    assert_eq!(
        DataType::from_arrow(&mdn).unwrap(),
        DataType::CalendarInterval
    );
    // A user struct with the same names and types is a struct, not an interval.
    let plain = ArrowType::Struct(arrow_schema::Fields::from(vec![
        arrow_schema::Field::new("months", ArrowType::Int32, false),
        arrow_schema::Field::new("days", ArrowType::Int32, false),
        arrow_schema::Field::new("microseconds", ArrowType::Int64, false),
    ]));
    assert!(!is_calendar_struct(&plain));
    assert!(matches!(
        DataType::from_arrow(&plain).unwrap(),
        DataType::Struct(_)
    ));
    // The edges: struct to MonthDayNano and back, nested too.
    let list = |t: ArrowType| {
        ArrowType::List(std::sync::Arc::new(arrow_schema::Field::new(
            "element", t, true,
        )))
    };
    assert_eq!(edge_arrow_type(&list(calendar_struct())), list(mdn.clone()));
    assert_eq!(canonical_arrow_type(&list(mdn)), list(calendar_struct()));
    let a = calendar_array([
        Some(CalendarValue::new(1, 2, 3)),
        None,
        Some(CalendarValue::new(0, 0, i64::MAX)),
    ]);
    let c = Calendars::of(a.as_ref()).unwrap();
    assert_eq!(to_month_day_nano(&c), Err(2));
    let small = calendar_array([Some(CalendarValue::new(1, 2, -3)), None]);
    let m = to_month_day_nano(&Calendars::of(small.as_ref()).unwrap()).unwrap();
    assert_eq!(m.value(0).nanoseconds, -3_000);
    let back = from_month_day_nano(&m);
    assert_eq!(
        Calendars::of(back.as_ref())
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(CalendarValue::new(1, 2, -3)), None]
    );
}

/// The INDETERMINATE collation (`string collate null`) of a mixed expression's type reads back
/// through `from_canonical_json` at any depth, as a struct field's `__COLLATIONS` entry too;
/// Spark's `fromJson` (`from_json`) still refuses it.
#[test]
fn canonical_json_reads_the_indeterminate_collation_back() {
    use crate::Collation;
    let null = DataType::collated_string(Collation::INDETERMINATE);
    let lcase = DataType::collated_string(Collation::UTF8_LCASE);
    let types: Vec<DataType> = vec![
        MapType::new(null.clone(), null.clone(), true).into(),
        ArrayType::new(null.clone(), false).into(),
        StructType::new(vec![
            StructField::new("a", null.clone(), true),
            StructField::new("b", ArrayType::new(null.clone(), true).into(), false),
            StructField::new("c", lcase.clone(), true),
        ])
        .into(),
        MapType::new(lcase, DataType::String, false).into(),
    ];
    for t in types {
        let json = t.json();
        let back = DataType::from_canonical_json(&json);
        assert_eq!(back.as_ref(), Ok(&t), "{json}");
        assert_eq!(back.map(|b| b.json()).as_deref(), Ok(json.as_str()));
    }
    assert_eq!(
        DataType::from_canonical_json("\"string collate null\""),
        Ok(null)
    );
    let indeterminate: DataType = MapType::new(
        DataType::collated_string(Collation::INDETERMINATE),
        DataType::String,
        true,
    )
    .into();
    assert!(DataType::from_json(&indeterminate.json()).is_err());
    assert!(DataType::from_canonical_json("\"string collate nope\"").is_err());
}

/// A fixed-length list is a stored carrier of `array<T>` (design P3-T075): the length is not part of the Spark type,
/// `containsNull` follows the child field, and the canonical Arrow type stays `List`.
#[test]
fn a_fixed_size_list_is_an_array_stored_with_a_length() {
    let fixed = |n, nullable| {
        ArrowType::FixedSizeList(
            Arc::new(Field::new("item", ArrowType::Float32, nullable)),
            n,
        )
    };
    let float_array =
        |contains_null| DataType::from(ArrayType::new(DataType::Float, contains_null));
    assert_eq!(
        DataType::from_arrow(&fixed(4, false)),
        Ok(float_array(false))
    );
    assert_eq!(
        DataType::from_arrow(&fixed(768, true)),
        Ok(float_array(true))
    );
    // Two lengths are one Spark type, and the canonical carrier is still a `List`.
    assert_eq!(
        DataType::from_arrow(&fixed(3, true)),
        DataType::from_arrow(&fixed(4, true))
    );
    assert!(matches!(float_array(true).to_arrow(), ArrowType::List(_)));
    assert!(float_array(true).is_valid_storage(&fixed(4, true)));
    // The element type still decides: a vector of strings is not storage for `array<float>`.
    let strings = ArrowType::FixedSizeList(Arc::new(Field::new("item", ArrowType::Utf8, true)), 4);
    assert!(!float_array(true).is_valid_storage(&strings));
    // Nested fixed-size lists count toward the nesting limit like lists.
    let mut deep = fixed(2, true);
    for _ in 0..=DataType::MAX_NESTING_DEPTH {
        deep = ArrowType::FixedSizeList(Arc::new(Field::new("item", deep, true)), 2);
    }
    assert_eq!(
        DataType::from_arrow(&deep).unwrap_err().error_class(),
        ErrorClass::FailedToParseTooComplex
    );
}

/// Design P3-T075 §3: only a top-level `FixedSizeList` of floats, `1..=65,536` long, enters a query as a vector
/// carrier; any other becomes a plain list, and every client edge reads a plain list.
#[test]
fn only_a_top_level_float_vector_stays_a_carrier_and_edges_read_lists() {
    let fixed =
        |t: ArrowType, n| ArrowType::FixedSizeList(Arc::new(Field::new("item", t, true)), n);
    let list = |t: ArrowType| ArrowType::List(Arc::new(Field::new("item", t, true)));
    for keep in [
        fixed(ArrowType::Float32, 1),
        fixed(ArrowType::Float64, 768),
        fixed(ArrowType::Float32, 65_536),
    ] {
        assert_eq!(canonical_arrow_type(&keep), keep);
    }
    for (becomes, from) in [
        (list(ArrowType::Int32), fixed(ArrowType::Int32, 4)),
        (list(ArrowType::Float32), fixed(ArrowType::Float32, 0)),
        (list(ArrowType::Float32), fixed(ArrowType::Float32, 65_537)),
        (list(ArrowType::Float32), fixed(ArrowType::Float32, -1)),
        (
            list(list(ArrowType::Float32)),
            fixed(fixed(ArrowType::Float32, 2), 2),
        ),
    ] {
        assert_eq!(canonical_arrow_type(&from), becomes, "{from}");
    }
    // Nested in a list: a plain list of plain lists.
    assert_eq!(
        canonical_arrow_type(&list(fixed(ArrowType::Float32, 4))),
        list(list(ArrowType::Float32))
    );
    // The edge reads Spark's list whatever the carrier.
    assert_eq!(
        edge_arrow_type(&fixed(ArrowType::Float32, 4)),
        list(ArrowType::Float32)
    );
}

fn udt(py: &str, storage: DataType) -> DataType {
    DataType::Udt(Arc::new(UdtType::jvm(storage, py.to_owned(), None)))
}

/// P3-T079: a UDT is equal to another by its class, computes as its storage type, and is not its storage type.
#[test]
fn a_udt_is_equal_by_class_and_stored_as_its_sql_type() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let a = udt("pyspark.ml.linalg.VectorUDT", storage.clone());
    assert_eq!(a, udt("pyspark.ml.linalg.VectorUDT", storage.clone()));
    assert_ne!(a, udt("pyspark.ml.linalg.MatrixUDT", storage.clone()));
    assert_ne!(a, storage);
    assert_eq!(a.to_arrow(), storage.to_arrow());
    let set: std::collections::HashSet<DataType> =
        [a, udt("pyspark.ml.linalg.VectorUDT", storage)].into();
    assert_eq!(set.len(), 1);
}

/// Spark 4.2.0, real run (a PySpark UDT over `array<double>`): `simpleString`/`DESCRIBE` show the type name,
/// `catalogString` and `sql` the storage type.
#[test]
fn a_udt_renders_as_spark_does() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let u = DataType::Udt(Arc::new(UdtType::jvm(
        storage,
        "org.apache.spark.sql.test.ExamplePointUDT".to_owned(),
        Some("pyspark.sql.tests.ExamplePointUDT".to_owned()),
    )));
    assert_eq!(u.simple_string(), "examplepoint");
    assert_eq!(u.catalog_string(), "array<double>");
    assert_eq!(u.sql(), "ARRAY<DOUBLE>");
}

/// Spark 4.2.0's JSON of a UDT (`tests/spark-golden/udt`): `type`, `class`, `pyClass`, `sqlType`, and it parses back.
#[test]
fn a_udt_json_round_trips_in_sparks_key_order() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let u = DataType::Udt(Arc::new(UdtType::jvm(
        storage,
        "org.apache.spark.sql.test.ExamplePointUDT".to_owned(),
        Some("pyspark.testing.objects.ExamplePointUDT".to_owned()),
    )));
    let json = u.json();
    assert_eq!(
        json,
        r#"{"type":"udt","class":"org.apache.spark.sql.test.ExamplePointUDT","pyClass":"pyspark.testing.objects.ExamplePointUDT","sqlType":{"type":"array","elementType":"double","containsNull":false}}"#
    );
    assert_eq!(DataType::from_json(&json).unwrap(), u);
    assert!(DataType::from_json(r#"{"type":"udt","class":"x"}"#).is_err());
    assert!(DataType::from_json(r#"{"type":"udt","sqlType":"integer","extra":1}"#).is_err());
}

/// Spark 4.2.0 (`tests/spark-golden/udt/spark-4.2.0-probe.txt`): a JVM UDT with no Python class writes
/// `"pyClass":null` and parses back; a Python-only UDT is `PythonUserDefinedType` (`pyClass`, `serializedClass`),
/// named `pythonuserdefined`; `fromJson` refuses a JVM UDT with no `pyClass` key and a Python one with no
/// `serializedClass`, so Krishiv writes neither.
#[test]
fn a_jvm_only_and_a_python_only_udt_use_sparks_exact_json_forms() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let sql = r#"{"type":"array","elementType":"double","containsNull":false}"#;
    let jvm = format!(
        r#"{{"type":"udt","class":"org.apache.spark.sql.test.ExamplePointUDT","pyClass":null,"sqlType":{sql}}}"#
    );
    let parsed = DataType::from_json(&jvm).unwrap();
    assert_eq!(
        parsed,
        DataType::Udt(Arc::new(UdtType::jvm(
            storage.clone(),
            "org.apache.spark.sql.test.ExamplePointUDT".to_owned(),
            None
        )))
    );
    assert_eq!(parsed.json(), jvm);
    assert_eq!(parsed.simple_string(), "examplepoint");

    let py = format!(
        r#"{{"type":"udt","pyClass":"__main__.PyOnlyUDT","serializedClass":"gAWV","sqlType":{sql}}}"#
    );
    let parsed = DataType::from_json(&py).unwrap();
    assert_eq!(
        parsed,
        DataType::Udt(Arc::new(UdtType::python(
            storage,
            "__main__.PyOnlyUDT".to_owned(),
            "gAWV".to_owned()
        )))
    );
    assert_eq!(parsed.json(), py);
    assert_eq!(parsed.simple_string(), "pythonuserdefined");
    assert_eq!(parsed.catalog_string(), "array<double>");
}

/// Spark 4.2.0's `fromJson` refuses every shape but its two (`spark-4.2.0-probe.txt`); so does Krishiv's reader.
#[test]
fn a_udt_json_with_any_other_key_set_does_not_parse() {
    for json in [
        r#"{"type":"udt","sqlType":"integer"}"#,
        r#"{"type":"udt","class":"c","serializedClass":"s","sqlType":"integer"}"#,
        r#"{"type":"udt","class":"c","sqlType":"integer"}"#,
        r#"{"type":"udt","pyClass":"p","sqlType":"integer"}"#,
        r#"{"type":"udt","class":null,"pyClass":null,"sqlType":"integer"}"#,
        r#"{"type":"udt","class":"c","pyClass":"p","serializedClass":"s","sqlType":"integer"}"#,
        r#"{"type":"udt","pyClass":null,"serializedClass":"s","sqlType":"integer"}"#,
        r#"{"type":"udt","pyClass":"p","serializedClass":null,"sqlType":"integer"}"#,
    ] {
        assert!(DataType::from_json(json).is_err(), "{json}");
    }
    for json in [
        r#"{"type":"udt","class":"c","pyClass":"p","sqlType":"integer"}"#,
        r#"{"type":"udt","class":"c","pyClass":null,"sqlType":"integer"}"#,
        r#"{"type":"udt","pyClass":"p","serializedClass":"s","sqlType":"integer"}"#,
    ] {
        assert_eq!(DataType::from_json(json).unwrap().json(), json);
    }
}

/// Two JVM UDTs of one class are equal whatever Python class they carry (Spark compares the JVM class).
#[test]
fn a_jvm_udt_is_equal_by_its_jvm_class_alone() {
    let a = DataType::Udt(Arc::new(UdtType::jvm(
        DataType::Integer,
        "c.PointUDT".to_owned(),
        Some("p.One".to_owned()),
    )));
    let b = DataType::Udt(Arc::new(UdtType::jvm(
        DataType::Integer,
        "c.PointUDT".to_owned(),
        None,
    )));
    assert_eq!(a, b);
}

/// A UDT inside a struct that needs a tag for another reason keeps its class: the tag is the whole type's JSON.
#[test]
fn a_udt_inside_a_tagged_struct_reads_back_as_the_udt() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let u = udt("pkg.PointUDT", storage.clone());
    let outer = DataType::Struct(StructType::new(vec![
        StructField::new("s", DataType::String, true),
        StructField::new("p", u, true),
    ]));
    let arrow = ArrowType::Struct(
        vec![
            Field::new("s", ArrowType::Binary, true),
            Field::new("p", storage.to_arrow(), true),
        ]
        .into(),
    );
    let field = outer.to_arrow_field_with_storage("c", arrow, true).unwrap();
    assert_eq!(DataType::from_arrow_field(&field).unwrap(), outer);
}

/// Spark 4.2.0 (`tests/spark-golden/udt/spark-4.2.0-collated-probe.txt`): a collation under a UDT is written inline
/// in the UDT's `sqlType`, also when the UDT is a struct field (whose own metadata stays empty), and reads back.
#[test]
fn a_collation_under_a_udt_in_a_struct_field_survives_the_json() {
    let lcase = DataType::CollatedString(crate::Collation::parse("UTF8_LCASE").unwrap());
    let array = DataType::Array(Arc::new(ArrayType::new(lcase.clone(), false)));
    for storage in [lcase, array] {
        let outer = DataType::Struct(StructType::new(vec![StructField::new(
            "p",
            udt("pkg.TextUDT", storage),
            true,
        )]));
        let json = outer.json();
        assert!(!json.contains("__COLLATIONS"), "{json}");
        assert!(json.contains("collate UTF8_LCASE"), "{json}");
        assert_eq!(DataType::from_json(&json).unwrap(), outer, "{json}");
    }
}

/// A UDT at any depth is its storage type to the engine.
#[test]
fn without_udts_replaces_a_udt_at_any_depth_by_its_storage_type() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let nested = DataType::Struct(StructType::new(vec![StructField::new(
        "p",
        DataType::Array(Arc::new(ArrayType::new(
            udt("pkg.PointUDT", storage.clone()),
            true,
        ))),
        true,
    )]));
    let expected = DataType::Struct(StructType::new(vec![StructField::new(
        "p",
        DataType::Array(Arc::new(ArrayType::new(storage, true))),
        true,
    )]));
    assert_eq!(nested.without_udts(), expected);
}

/// A collated string inside a UDT's storage counts.
#[test]
fn a_udt_over_a_collated_string_contains_a_collation() {
    let lcase = DataType::CollatedString(crate::Collation::parse("UTF8_LCASE").unwrap());
    assert!(udt("pkg.TextUDT", lcase).contains_collation());
    assert!(!udt("pkg.TextUDT", DataType::String).contains_collation());
}

/// A UDT field is stored as its SQL type and reads back as the UDT through the field tag.
#[test]
fn a_udt_field_reads_back_as_the_udt() {
    let storage = DataType::Array(Arc::new(ArrayType::new(DataType::Double, false)));
    let u = DataType::Udt(Arc::new(UdtType::jvm(
        storage.clone(),
        "pkg.PointUDT".to_owned(),
        None,
    )));
    let field = u.to_arrow_field("p", true);
    assert_eq!(field.data_type(), &storage.to_arrow());
    assert_eq!(DataType::from_arrow_field(&field).unwrap(), u);
    // Without the tag the column is just its storage type.
    let bare = Field::new("p", storage.to_arrow(), true);
    assert_eq!(DataType::from_arrow_field(&bare).unwrap(), storage);
    // A UDT nested in an array keeps its class too.
    let nested = DataType::Array(Arc::new(ArrayType::new(u, true)));
    assert_eq!(
        DataType::from_arrow_field(&nested.to_arrow_field("a", true)).unwrap(),
        nested
    );
}

/// A JVM UDT and a Python-only one with the same class name and storage are different types (Spark's
/// `PythonUserDefinedType` is its own class), and a hash set keeps both.
#[test]
fn a_jvm_and_a_python_only_udt_of_one_class_name_are_not_equal() {
    let jvm = udt("pkg.PointUDT", DataType::Integer);
    let python = DataType::Udt(Arc::new(UdtType::python(
        DataType::Integer,
        "pkg.PointUDT".to_owned(),
        "gAWV".to_owned(),
    )));
    assert_ne!(jvm, python);
    let set: std::collections::HashSet<DataType> = [jvm, python].into_iter().collect();
    assert_eq!(set.len(), 2);
}

/// The field tag of a UDT over an INDETERMINATE collation reads back (`string collate null`).
#[test]
fn a_udt_over_an_indeterminate_collation_reads_back_from_its_arrow_field() {
    let t = udt(
        "pkg.TextUDT",
        DataType::CollatedString(crate::Collation::INDETERMINATE),
    );
    let field = t.to_arrow_field("p", true);
    assert_eq!(DataType::from_arrow_field(&field).unwrap(), t);
}

#[test]
fn nanosecond_timestamps_follow_the_precision() {
    assert_eq!(DataType::timestamp_ntz(6).unwrap(), DataType::TimestampNtz);
    assert_eq!(DataType::timestamp_ltz(0).unwrap(), DataType::Timestamp);
    let ntz = DataType::timestamp_ntz(8).unwrap();
    assert_eq!(ntz, DataType::TimestampNtzNanos { precision: 8 });
    assert_ne!(ntz, DataType::timestamp_ntz(9).unwrap());
    assert_eq!(
        ntz.to_arrow(),
        ArrowType::Timestamp(TimeUnit::Nanosecond, None)
    );
    assert!(ntz.is_valid_storage(&ntz.to_arrow()));
    let ltz = DataType::timestamp_ltz(9).unwrap();
    assert!(ltz.is_valid_storage(&ltz.to_arrow()));
    assert!(!ltz.is_valid_storage(&ntz.to_arrow()));
    assert!(DataType::timestamp_ltz(10).is_err());
}

/// A default collation reaches a plain `STRING` inside a map's key and value and a struct's
/// fields, keeping nullability; a string that names a collation keeps its own.
#[test]
fn a_default_collation_reaches_strings_inside_maps_and_structs() {
    use crate::Collation;
    let lcase = DataType::collated_string(Collation::UTF8_LCASE);
    let unicode = DataType::collated_string(Collation::parse("UNICODE").unwrap());
    let map: DataType = MapType::new(DataType::String, unicode.clone(), false).into();
    assert_eq!(
        map.with_default_collation(Collation::UTF8_LCASE),
        MapType::new(lcase.clone(), unicode, false).into()
    );
    let st: DataType = StructType::new(vec![
        StructField::new("a", DataType::String, false),
        StructField::new("b", ArrayType::new(DataType::String, true).into(), true),
        StructField::new("c", DataType::Long, true),
    ])
    .into();
    assert_eq!(
        st.with_default_collation(Collation::UTF8_LCASE),
        StructType::new(vec![
            StructField::new("a", lcase.clone(), false),
            StructField::new("b", ArrayType::new(lcase, true).into(), true),
            StructField::new("c", DataType::Long, true),
        ])
        .into()
    );
}
