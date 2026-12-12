// SPDX-License-Identifier: Apache-2.0
//! `from_csv` and `to_csv` bindings: options, modes, quoting and errors.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields};
use krishiv_common::error::ErrorClass;

use super::{bind_scalar, col, lit};
use super::{owned, strs, text};
use crate::scalar::{BindArg, BindOptions};

/// A one-row `MAP<STRING, STRING>` literal from pairs.
fn map_lit(pairs: &[(&str, &str)]) -> ArrayRef {
    use arrow_array::builder::{MapBuilder, StringBuilder};
    let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for (k, v) in pairs {
        builder.keys().append_value(k);
        builder.values().append_value(v);
    }
    builder.append(true).unwrap();
    Arc::new(builder.finish())
}

/// Binds `from_csv` and returns the function plus its literal args for invoke.
fn bind_from_csv(
    csv: &ArrayRef,
    schema: &str,
    options: Option<&ArrayRef>,
) -> (
    Arc<dyn crate::scalar::ScalarFunction>,
    ArrayRef,
    Option<ArrayRef>,
) {
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some(schema)]));
    let mut bind_args = vec![
        BindArg::Column {
            ty: csv.data_type().clone(),
            nullable: true,
        },
        BindArg::Literal(Arc::clone(&schema_arr)),
    ];
    let opt_clone = options.map(Arc::clone);
    if let Some(o) = &opt_clone {
        bind_args.push(BindArg::Literal(Arc::clone(o)));
    }
    let f = bind_scalar("from_csv", &bind_args, &BindOptions::new()).unwrap();
    (f, schema_arr, opt_clone)
}

/// The struct rows of `from_csv` as debug strings.
fn struct_debug(a: &ArrayRef) -> Vec<String> {
    let s = a.as_struct();
    let names = s.column_names();
    (0..s.len())
        .map(|i| {
            if s.is_null(i) {
                return "NULL".to_owned();
            }
            let mut parts = Vec::new();
            for (k, name) in names.iter().enumerate() {
                let column = s.column(k);
                if column.is_null(i) {
                    parts.push(format!("{name}:NULL"));
                } else {
                    match column.data_type() {
                        DataType::Int32 => parts.push(format!(
                            "{name}:{}",
                            column
                                .as_primitive::<arrow_array::types::Int32Type>()
                                .value(i)
                        )),
                        DataType::Float32 => parts.push(format!(
                            "{name}:{}",
                            column
                                .as_primitive::<arrow_array::types::Float32Type>()
                                .value(i)
                        )),
                        DataType::Float64 => parts.push(format!(
                            "{name}:{}",
                            column
                                .as_primitive::<arrow_array::types::Float64Type>()
                                .value(i)
                        )),
                        DataType::Utf8 => {
                            parts.push(format!("{name}:{}", column.as_string::<i32>().value(i)));
                        }
                        DataType::Utf8View => {
                            parts.push(format!("{name}:{}", column.as_string_view().value(i)));
                        }
                        DataType::Boolean => {
                            parts.push(format!("{name}:{}", column.as_boolean().value(i)));
                        }
                        _ => parts.push(format!("{name}:?")),
                    }
                }
            }
            parts.join(",")
        })
        .collect()
}

#[test]
fn from_csv_basic_and_nulls() {
    let csv = strs(&[Some("1, 3.14"), Some(""), None]);
    let (f, schema, _) = bind_from_csv(&csv, "a INT, f FLOAT", None);
    assert!(matches!(f.return_type(), DataType::Struct(_)));
    let out = f.invoke(&[col(&csv), lit(&schema)], 3).unwrap();
    assert_eq!(struct_debug(&out), ["a:1,f:3.14", "a:NULL,f:NULL", "NULL"]);
}

#[test]
fn from_csv_wrong_arity_and_types() {
    // The binding (not the unknown-function fallback) reports the bad shape:
    // its message names `from_csv` with the argument types.
    for args in [
        vec![],
        vec![
            DataType::Utf8.into(),
            BindArg::Literal(strs(&[Some("a INT")])),
            BindArg::Literal(strs(&[Some("x")])),
            BindArg::Literal(strs(&[Some("y")])),
        ],
        vec![
            DataType::Int32.into(),
            BindArg::Literal(strs(&[Some("a INT")])),
        ],
    ] {
        let err = bind_scalar("from_csv", &args, &BindOptions::new()).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
        assert!(err.to_string().contains("from_csv("), "{err}");
    }
}

#[test]
fn to_csv_basic_and_nulls() {
    let fields: Fields = vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
    ]
    .into();
    let mut a = arrow_array::builder::Int32Builder::new();
    a.append_value(1);
    a.append_null();
    a.append_value(3);
    let mut b = arrow_array::builder::Int32Builder::new();
    b.append_value(2);
    b.append_null();
    b.append_null();
    let input: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(a.finish()) as ArrayRef, Arc::new(b.finish())],
        None,
    ));
    let f = bind_scalar(
        "to_csv",
        &[BindArg::Column {
            ty: input.data_type().clone(),
            nullable: true,
        }],
        &BindOptions::new(),
    )
    .unwrap();
    assert_eq!(f.return_type(), &DataType::Utf8);
    let out = f.invoke(&[col(&input)], 3).unwrap();
    assert_eq!(text(&out), owned(&[Some("1,2"), Some(","), Some("3,")]));
}

#[test]
fn to_csv_quoting_and_empty() {
    let fields: Fields = vec![Field::new("v", DataType::Utf8View, true)].into();
    let input: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(arrow_array::StringViewArray::from(vec![
            Some("a,b"),
            Some("a\"b"),
            Some(""),
            None,
        ])) as ArrayRef],
        None,
    ));
    let f = bind_scalar(
        "to_csv",
        &[BindArg::Column {
            ty: input.data_type().clone(),
            nullable: true,
        }],
        &BindOptions::new(),
    )
    .unwrap();
    let out = f.invoke(&[col(&input)], 4).unwrap();
    assert_eq!(
        text(&out),
        owned(&[Some("\"a,b\""), Some("\"a\\\"b\""), Some("\"\""), Some("")])
    );
}

#[test]
fn from_csv_quoted_fields_with_delimiters_and_newlines() {
    let csv = strs(&[Some("\"a,b\",c"), Some("\"a\nb\",d")]);
    let (f, schema, _) = bind_from_csv(&csv, "x STRING, y STRING", None);
    let out = f.invoke(&[col(&csv), lit(&schema)], 2).unwrap();
    let s = out.as_struct();
    assert_eq!(s.column(0).as_string_view().value(0), "a,b");
    assert_eq!(s.column(1).as_string_view().value(0), "c");
    assert_eq!(s.column(0).as_string_view().value(1), "a\nb");
}

#[test]
fn from_csv_modes() {
    // PERMISSIVE with a corrupt column keeps the raw record.
    let csv = strs(&[Some("1,abc"), Some("notanint,xyz")]);
    let (f, schema, _) = bind_from_csv(&csv, "a INT, _corrupt_record STRING", None);
    let out = f.invoke(&[col(&csv), lit(&schema)], 2).unwrap();
    let s = out.as_struct();
    assert!(
        s.column(0)
            .as_primitive::<arrow_array::types::Int32Type>()
            .is_valid(0)
    );
    assert!(
        s.column(0)
            .as_primitive::<arrow_array::types::Int32Type>()
            .is_null(1)
    );
    assert_eq!(s.column(1).as_string_view().value(1), "notanint,xyz");
    // DROPMALFORMED is refused at bind (Spark: PARSE_MODE_UNSUPPORTED).
    let opts = map_lit(&[("mode", "DROPMALFORMED")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("a INT")]));
    let err = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&schema_arr)),
            BindArg::Literal(Arc::clone(&opts)),
        ],
        &BindOptions::new(),
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::ParseModeUnsupported);
    let csv = strs(&[Some("abc")]);
    // FAILFAST raises.
    let opts = map_lit(&[("mode", "FAILFAST")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("a INT")]));
    let f = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&schema_arr)),
            BindArg::Literal(Arc::clone(&opts)),
        ],
        &BindOptions::new(),
    )
    .unwrap();
    let err = f
        .invoke(&[col(&csv), lit(&schema_arr), lit(&opts)], 1)
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::MalformedRecordInParsingWithoutSuggestion
    );
    // The failed record is shown as the parsed row (`[null]`), as Spark
    // shows it, not as the text that failed.
    assert!(err.to_string().contains("[null]"), "{err}");
    assert!(!err.to_string().contains("abc"), "{err}");
}

#[test]
fn from_csv_options_sep_and_nullvalue() {
    let csv = strs(&[Some("1|2"), Some("NULL|3")]);
    let opts = map_lit(&[("sep", "|"), ("nullValue", "NULL")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("a INT, b INT")]));
    let f = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&schema_arr)),
            BindArg::Literal(Arc::clone(&opts)),
        ],
        &BindOptions::new(),
    )
    .unwrap();
    let out = f
        .invoke(&[col(&csv), lit(&schema_arr), lit(&opts)], 2)
        .unwrap();
    let s = out.as_struct();
    let a = s.column(0).as_primitive::<arrow_array::types::Int32Type>();
    assert_eq!((a.value(0), a.is_null(1)), (1, true));
}

#[test]
fn from_csv_nan_and_infinities() {
    // Custom spellings of NaN and infinities, as the file format reads them.
    let csv = strs(&[Some("N/A,inf,-inf")]);
    let opts = map_lit(&[
        ("nanValue", "N/A"),
        ("positiveInf", "inf"),
        ("negativeInf", "-inf"),
    ]);
    let (f, schema, _) = bind_from_csv(&csv, "x DOUBLE, y DOUBLE, z DOUBLE", Some(&opts));
    let out = f.invoke(&[col(&csv), lit(&schema), lit(&opts)], 1).unwrap();
    let s = out.as_struct();
    for k in 0..3 {
        let v = s
            .column(k)
            .as_primitive::<arrow_array::types::Float64Type>()
            .value(0);
        assert!(v.is_nan() || v.is_infinite(), "{v}");
    }
    assert!(
        s.column(0)
            .as_primitive::<arrow_array::types::Float64Type>()
            .value(0)
            .is_nan()
    );
    assert_eq!(
        s.column(1)
            .as_primitive::<arrow_array::types::Float64Type>()
            .value(0),
        f64::INFINITY
    );
    assert_eq!(
        s.column(2)
            .as_primitive::<arrow_array::types::Float64Type>()
            .value(0),
        f64::NEG_INFINITY
    );
}

#[test]
fn from_csv_fallback_and_escape_escape() {
    // `enableDateTimeParsingFallback` falls back to the lenient grammar when
    // the strict pattern fails.
    let csv = strs(&[Some("2015-08-26")]);
    let opts = map_lit(&[
        ("dateFormat", "dd/MM/yyyy"),
        ("enableDateTimeParsingFallback", "true"),
    ]);
    let (f, schema, _) = bind_from_csv(&csv, "d DATE", Some(&opts));
    let out = f.invoke(&[col(&csv), lit(&schema), lit(&opts)], 1).unwrap();
    // 2015-08-26 is day 16673 since the epoch.
    let date = out.as_struct().column(0);
    assert!(!date.is_null(0));
    assert_eq!(
        date.as_primitive::<arrow_array::types::Date32Type>()
            .value(0),
        16673
    );
    // `charToEscapeQuoteEscaping` escapes the escape character.
    let csv = strs(&[Some("\"a\\\\b\"")]);
    let opts = map_lit(&[("charToEscapeQuoteEscaping", "\\")]);
    let (f, schema, _) = bind_from_csv(&csv, "v STRING", Some(&opts));
    let out = f.invoke(&[col(&csv), lit(&schema), lit(&opts)], 1).unwrap();
    assert_eq!(out.as_struct().column(0).as_string_view().value(0), "a\\b");
}

#[test]
fn round_trip_on_supported_types() {
    let fields: Fields = vec![
        Field::new("i", DataType::Int32, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("b", DataType::Boolean, true),
    ]
    .into();
    let input: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![Some(7), None])) as ArrayRef,
            Arc::new(arrow_array::StringViewArray::from(vec![Some("hi"), None])) as ArrayRef,
            Arc::new(arrow_array::BooleanArray::from(vec![Some(true), None])) as ArrayRef,
        ],
        None,
    ));
    let ser = bind_scalar(
        "to_csv",
        &[BindArg::Column {
            ty: input.data_type().clone(),
            nullable: true,
        }],
        &BindOptions::new(),
    )
    .unwrap();
    let csv = ser.invoke(&[col(&input)], 2).unwrap();
    let (de, schema, _) = bind_from_csv(&csv, "i INT, s STRING, b BOOLEAN", None);
    let back = de.invoke(&[col(&csv), lit(&schema)], 2).unwrap();
    let s = back.as_struct();
    assert_eq!(
        s.column(0)
            .as_primitive::<arrow_array::types::Int32Type>()
            .value(0),
        7
    );
    assert!(
        s.column(0)
            .as_primitive::<arrow_array::types::Int32Type>()
            .is_null(1)
    );
}

#[test]
fn rejects_invalid_options_and_nested_types() {
    // An unknown option is unsupported (the message names it, which the
    // unknown-function fallback would not).
    let opts = map_lit(&[("noSuchOption", "x")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("a INT")]));
    let err = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(schema_arr),
            BindArg::Literal(opts),
        ],
        &BindOptions::new(),
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(err.to_string().contains("noSuchOption"), "{err}");
    // A nested field type is rejected.
    let csv = strs(&[Some("1")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("a ARRAY<INT>")]));
    let err = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: csv.data_type().clone(),
                nullable: true,
            },
            BindArg::Literal(schema_arr),
        ],
        &BindOptions::new(),
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(err.to_string().contains("nested"), "{err}");
    // `to_csv` over a struct with a column of a type CSV cannot hold (a
    // `NullType`-free exotic one) raises the datasource error.
    let fields: Fields = vec![Field::new(
        "a",
        DataType::Duration(arrow_schema::TimeUnit::Microsecond),
        true,
    )]
    .into();
    let err = bind_scalar(
        "to_csv",
        &[BindArg::Column {
            ty: DataType::Struct(fields),
            nullable: true,
        }],
        &BindOptions::new(),
    )
    .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnsupportedDataTypeForDatasource
    );
    assert!(err.to_string().contains("CSV"), "{err}");
}

#[test]
fn empty_input_and_type_failures() {
    // Empty input parses to one empty field (then malformed for a 2-field schema).
    let csv = strs(&[Some("")]);
    let (f, schema, _) = bind_from_csv(&csv, "a INT, b INT", None);
    let out = f.invoke(&[col(&csv), lit(&schema)], 1).unwrap();
    assert!(out.as_struct().column(0).is_null(0));
    // A float that does not parse is malformed (PERMISSIVE: null).
    let csv = strs(&[Some("abc")]);
    let (f, schema, _) = bind_from_csv(&csv, "f FLOAT", None);
    let out = f.invoke(&[col(&csv), lit(&schema)], 1).unwrap();
    assert!(out.as_struct().column(0).is_null(0));
}

/// Binds `from_csv` over `rows` with the options and returns its struct.
fn from_csv_rows(rows: &[&str], schema: &str, pairs: &[(&str, &str)]) -> ArrayRef {
    let csv = strs(&rows.iter().map(|r| Some(*r)).collect::<Vec<_>>());
    let opts = map_lit(pairs);
    let (f, schema_arr, opt) = bind_from_csv(&csv, schema, Some(&opts));
    let o = opt.unwrap();
    f.invoke(&[col(&csv), lit(&schema_arr), lit(&o)], rows.len())
        .unwrap()
}

/// The binding error of `from_csv` with the options.
fn from_csv_bind_error(schema: &str, pairs: &[(&str, &str)]) -> String {
    let opts = map_lit(pairs);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some(schema)]));
    bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(schema_arr),
            BindArg::Literal(opts),
        ],
        &BindOptions::new(),
    )
    .err()
    .map(|e| e.to_string())
    .unwrap_or_default()
}

/// A string cell of a struct column, whatever its string carrier.
fn string_cell(a: &ArrayRef, row: usize) -> String {
    match a.data_type() {
        DataType::Utf8View => a.as_string_view().value(row).to_owned(),
        DataType::LargeUtf8 => a.as_string::<i64>().value(row).to_owned(),
        _ => a.as_string::<i32>().value(row).to_owned(),
    }
}

/// Date, timestamp and timestamp-without-zone patterns, a custom separator,
/// and every scalar type (values from Spark 4.2.0 under UTC).
#[test]
fn from_csv_patterns_and_scalar_types() {
    use arrow_array::types::{Date32Type, Int64Type, TimestampMicrosecondType};
    let out = from_csv_rows(
        &["02/01/2020|2020-01-02T03:04:05|2020-01-02T03:04:05|x"],
        "dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, s STRING",
        &[
            ("sep", "|"),
            ("dateFormat", "dd/MM/yyyy"),
            ("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss"),
            ("timestampNTZFormat", "yyyy-MM-dd'T'HH:mm:ss"),
        ],
    );
    let s = out.as_struct();
    assert_eq!(s.column(0).as_primitive::<Date32Type>().value(0), 18_263);
    let micros = 1_577_934_245_000_000;
    assert_eq!(
        s.column(1)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros
    );
    assert_eq!(
        s.column(2)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros
    );
    assert_eq!(string_cell(s.column(3), 0), "x");
    // Every scalar type under the default patterns.
    let out = from_csv_rows(
        &["1,2,3,4,5.5,6.5,7.25,2020-01-02,2020-01-02 03:04:05,abc,true"],
        "b TINYINT, s SMALLINT, i INT, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(5,2), \
         dt DATE, ts TIMESTAMP, str STRING, bo BOOLEAN",
        &[("header", "true")],
    );
    let s = out.as_struct();
    assert_eq!(s.column(3).as_primitive::<Int64Type>().value(0), 4);
    assert_eq!(s.column(7).as_primitive::<Date32Type>().value(0), 18_263);
    assert_eq!(
        s.column(8)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros
    );
    assert_eq!(string_cell(s.column(9), 0), "abc");
    assert!(s.column(10).as_boolean().value(0));
    // Out-of-range integers are malformed fields (NULL) under PERMISSIVE.
    let out = from_csv_rows(
        &["9999999999,300,70000"],
        "i INT, b TINYINT, s SMALLINT",
        &[],
    );
    let s = out.as_struct();
    assert!((0..3).all(|k| s.column(k).is_null(0)));
}

/// The option names `from_csv` accepts, case-insensitively, and the ones it
/// refuses with the option named.
#[test]
fn from_csv_option_names_and_values() {
    let accepted: &[(&str, &str)] = &[
        ("DELIMITER", ";"),
        ("quote", "'"),
        ("escape", "\\"),
        ("charToEscapeQuoteEscaping", "\\"),
        ("nullValue", "N"),
        ("emptyValue", "E"),
        ("nanValue", "nan"),
        ("positiveInf", "+inf"),
        ("negativeInf", "-inf"),
        ("mode", "failfast"),
        ("columnNameOfCorruptRecord", "_bad"),
        ("enableDateTimeParsingFallback", "true"),
        ("ignoreLeadingWhiteSpace", "true"),
        ("ignoreTrailingWhiteSpace", "true"),
        ("lineSep", "\r\n"),
        ("maxColumns", "10"),
        ("maxCharsPerColumn", "100"),
        ("maxCharsPerColumn", "-1"),
    ];
    for (k, v) in accepted {
        assert_eq!(from_csv_bind_error("a INT", &[(*k, *v)]), "", "{k}={v}");
    }
    for handling in [
        "STOP_AT_CLOSING_QUOTE",
        "BACK_TO_DELIMITER",
        "STOP_AT_DELIMITER",
        "SKIP_VALUE",
        "RAISE_ERROR",
    ] {
        assert_eq!(
            from_csv_bind_error("a INT", &[("unescapedQuoteHandling", handling)]),
            "",
            "{handling}"
        );
    }
    for (pairs, named) in [
        (
            vec![("unescapedQuoteHandling", "BAD")],
            "unescapedQuoteHandling=BAD",
        ),
        (vec![("quote", "ab")], "quote"),
    ] {
        let err = from_csv_bind_error("a INT", &pairs);
        assert!(err.contains(named), "{pairs:?}: {err}");
    }
    // A malformed pattern keeps Spark's error (not an unsupported-option one).
    for option in [
        "dateFormat",
        "timeFormat",
        "timestampFormat",
        "timestampNTZFormat",
    ] {
        let err = from_csv_bind_error("a INT", &[(option, "yyyy-MM-dd'")]);
        assert!(err.contains("INVALID_DATETIME_PATTERN"), "{option}: {err}");
    }
    // A corrupt-record column that is not a string is refused.
    let err = from_csv_bind_error("a INT, _corrupt_record INT", &[("mode", "PERMISSIVE")]);
    assert!(err.contains("INVALID_CORRUPT_RECORD_TYPE"), "{err}");
}

/// The option patterns are compiled for the operation: a format-only letter
/// (the day name `EEE`) binds for `to_csv`, which formats, and keeps Spark's
/// own "fail to recognize the pattern" error for `from_csv`, which parses.
#[test]
fn datetime_option_patterns_follow_the_operation() {
    let fields: Fields = vec![Field::new("t", DataType::Date32, true)].into();
    let opts = map_lit(&[("dateFormat", "EEE yyyy-MM-dd")]);
    let to = bind_scalar(
        "to_csv",
        &[
            BindArg::Column {
                ty: DataType::Struct(fields),
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&opts)),
        ],
        &BindOptions::new(),
    );
    assert!(to.is_ok(), "{:?}", to.err());
    let err = from_csv_bind_error("a DATE", &[("dateFormat", "EEE yyyy-MM-dd")]);
    assert!(err.contains("DATETIME_PATTERN_RECOGNITION"), "{err}");
}

/// `to_csv` over every scalar type, and its quoting, null and format options
/// (values from Spark 4.2.0 under UTC).
#[test]
fn to_csv_writes_every_scalar_type_and_option() {
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        Int8Array, Int16Array, Int64Array, TimestampMicrosecondArray,
    };
    use arrow_schema::TimeUnit;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("b", Arc::new(Int8Array::from(vec![1]))),
        ("s", Arc::new(Int16Array::from(vec![2]))),
        ("l", Arc::new(Int64Array::from(vec![4]))),
        ("f", Arc::new(Float32Array::from(vec![1.5]))),
        ("d", Arc::new(Float64Array::from(vec![2.5]))),
        (
            "dec",
            Arc::new(
                Decimal128Array::from(vec![725])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            ),
        ),
        ("dt", Arc::new(Date32Array::from(vec![18_263]))),
        (
            "ts",
            Arc::new(
                TimestampMicrosecondArray::from(vec![1_577_934_245_000_000]).with_timezone("UTC"),
            ),
        ),
        (
            "ntz",
            Arc::new(TimestampMicrosecondArray::from(vec![1_577_934_245_000_000])),
        ),
        ("bin", Arc::new(BinaryArray::from(vec![&b"ab"[..]]))),
        ("bo", Arc::new(BooleanArray::from(vec![false]))),
    ];
    let to_csv = |columns: &[(&str, ArrayRef)], pairs: Option<&[(&str, &str)]>| -> String {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        let input: ArrayRef = Arc::new(StructArray::new(
            fields.into(),
            columns.iter().map(|(_, a)| Arc::clone(a)).collect(),
            None,
        ));
        let mut bind = vec![BindArg::Column {
            ty: input.data_type().clone(),
            nullable: true,
        }];
        let opts = pairs.map(map_lit);
        if let Some(o) = &opts {
            bind.push(BindArg::Literal(Arc::clone(o)));
        }
        let f = bind_scalar("to_csv", &bind, &BindOptions::new()).unwrap();
        let mut args = vec![col(&input)];
        if let Some(o) = &opts {
            args.push(lit(o));
        }
        text(&f.invoke(&args, 1).unwrap())[0].clone().unwrap()
    };
    let _ = TimeUnit::Microsecond;
    assert_eq!(
        to_csv(&columns, None),
        "1,2,4,1.5,2.5,7.25,2020-01-02,2020-01-02T03:04:05.000Z,2020-01-02T03:04:05.000,[61 62],false"
    );
    let strings: Vec<(&str, ArrayRef)> = vec![
        ("a", strs(&[Some("x,y")])),
        ("b", strs(&[Some("q\"r")])),
        ("c", strs(&[None])),
        ("d", strs(&[Some("")])),
    ];
    assert_eq!(
        to_csv(
            &strings,
            Some(&[("nullValue", "NULLV"), ("emptyValue", "EMPTYV")])
        ),
        "\"x,y\",\"q\\\"r\",NULLV,EMPTYV"
    );
    assert_eq!(
        to_csv(
            &columns[6..8],
            Some(&[
                ("dateFormat", "dd/MM/yyyy"),
                ("timestampFormat", "yyyy/MM/dd HH-mm"),
            ])
        ),
        "02/01/2020,2020/01/02 03-04"
    );
    let pair: Vec<(&str, ArrayRef)> = vec![("a", strs(&[Some("1")])), ("b", strs(&[Some("x")]))];
    assert_eq!(
        to_csv(&pair, Some(&[("sep", ";"), ("quoteAll", "true")])),
        "\"1\";\"x\""
    );
    let quoted: Vec<(&str, ArrayRef)> =
        vec![("a", strs(&[Some("x;y")])), ("b", strs(&[Some("z")]))];
    assert_eq!(
        to_csv(&quoted, Some(&[("sep", ";"), ("quote", "'")])),
        "'x;y';z"
    );
    let escaped: Vec<(&str, ArrayRef)> = vec![("a", strs(&[Some("q\"r")]))];
    assert_eq!(to_csv(&escaped, Some(&[("escapeQuotes", "false")])), "q\"r");
}

/// `to_csv` shows nested values the way Spark prints them (a struct
/// `{2}`, an array `"[1, 2]"` quoted because it holds the separator), trims
/// the whitespace around values and writes an empty string as two quotes,
/// unless the options say otherwise (values from Spark 4.2.0).
#[test]
fn to_csv_nested_values_whitespace_and_empty_values() {
    use arrow_array::builder::{Int32Builder, ListBuilder};
    let mut list = ListBuilder::new(Int32Builder::new());
    list.values().append_value(1);
    list.values().append_value(2);
    list.append(true);
    let list: ArrayRef = Arc::new(list.finish());
    let inner: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("c", DataType::Int32, true)].into(),
        vec![Arc::new(arrow_array::Int32Array::from(vec![2])) as ArrayRef],
        None,
    ));
    let outer = |columns: Vec<(&str, ArrayRef)>| -> ArrayRef {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        Arc::new(StructArray::new(
            fields.into(),
            columns.into_iter().map(|(_, a)| a).collect(),
            None,
        ))
    };
    let run = |input: &ArrayRef, pairs: Option<&[(&str, &str)]>| -> String {
        let mut bind = vec![BindArg::Column {
            ty: input.data_type().clone(),
            nullable: true,
        }];
        let opts = pairs.map(map_lit);
        if let Some(o) = &opts {
            bind.push(BindArg::Literal(Arc::clone(o)));
        }
        let f = bind_scalar("to_csv", &bind, &BindOptions::new()).unwrap();
        let mut args = vec![col(input)];
        if let Some(o) = &opts {
            args.push(lit(o));
        }
        text(&f.invoke(&args, 1).unwrap())[0].clone().unwrap()
    };
    let ones: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1]));
    assert_eq!(
        run(&outer(vec![("a", Arc::clone(&ones)), ("b", inner)]), None),
        "1,{2}"
    );
    assert_eq!(
        run(&outer(vec![("a", ones), ("b", list)]), None),
        "1,\"[1, 2]\""
    );
    let strings = outer(vec![
        ("a", strs(&[Some("")])),
        ("b", strs(&[Some(" x ")])),
        ("c", strs(&[Some("y ")])),
    ]);
    assert_eq!(run(&strings, None), "\"\",x,y");
    let two = outer(vec![("a", strs(&[Some("")])), ("b", strs(&[Some(" x ")]))]);
    assert_eq!(
        run(
            &two,
            Some(&[
                ("emptyValue", "E"),
                ("ignoreLeadingWhiteSpace", "false"),
                ("ignoreTrailingWhiteSpace", "false"),
            ])
        ),
        "E, x "
    );
}

/// A time-only timestamp reads as today's date at that time, in the session
/// zone (the Spark 4.2.0 oracle returned the current date for `12:30:00`);
/// today is the query start's date.
#[test]
fn from_csv_time_only_timestamps_use_the_current_date() {
    use arrow_array::types::TimestampMicrosecondType;
    // 2027-01-15 08:00:00 UTC.
    let start: i64 = 1_800_000_000_000_000;
    let csv = strs(&[Some("12:30:00")]);
    let schema: ArrayRef = Arc::new(StringArray::from(vec![Some("ts TIMESTAMP")]));
    let f = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: csv.data_type().clone(),
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&schema)),
        ],
        &BindOptions::new().with_query_start(start),
    )
    .unwrap();
    let out = f.invoke(&[col(&csv), lit(&schema)], 1).unwrap();
    let micros = out
        .as_struct()
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0);
    let day = start.div_euclid(86_400_000_000) * 86_400_000_000;
    assert_eq!(micros, day + (12 * 3600 + 30 * 60) * 1_000_000);
}

/// Spark's NTZ formatter is never the legacy one (`forTimestampNTZ`): under
/// LEGACY, `.000123` is still 123 microseconds.
#[test]
fn from_csv_ntz_pattern_ignores_the_legacy_time_parser() {
    use arrow_array::types::TimestampMicrosecondType;
    let csv = strs(&[Some("2024-01-02 03:04:05.000123")]);
    let schema_arr: ArrayRef = Arc::new(StringArray::from(vec![Some("t TIMESTAMP_NTZ")]));
    let opts = map_lit(&[("timestampNTZFormat", "yyyy-MM-dd HH:mm:ss.SSSSSS")]);
    let f = bind_scalar(
        "from_csv",
        &[
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(Arc::clone(&schema_arr)),
            BindArg::Literal(Arc::clone(&opts)),
        ],
        &BindOptions::new().with_legacy_time_parser(true),
    )
    .unwrap();
    let out = f
        .invoke(&[col(&csv), lit(&schema_arr), lit(&opts)], 1)
        .unwrap();
    let micros = out
        .as_struct()
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .value(0);
    assert_eq!(micros.rem_euclid(1_000_000), 123);
}

/// The boolean CSV flags as Spark 4.2.1 and 4.3.0 read them (a one-off run of
/// `from_csv('2024-01-02', 't DATE', map(..))` per value): `preferDate`
/// (`CSVOptions.getBool`) takes `true`/`false` in any case and is
/// `_LEGACY_ERROR_TEMP_2147` otherwise, but is never read under LEGACY;
/// `enableDateTimeParsingFallback` (`toBoolean`) is refused under both
/// policies (Spark: a plain `IllegalArgumentException`).
#[test]
fn csv_boolean_flags_take_only_true_or_false() {
    let bind = |key: &str, value: &str, legacy: bool| {
        let args = vec![
            BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            },
            BindArg::Literal(strs(&[Some("t DATE")])),
            BindArg::Literal(map_lit(&[(key, value)])),
        ];
        let opts = BindOptions::new().with_legacy_time_parser(legacy);
        bind_scalar("from_csv", &args, &opts).map(|_| ())
    };
    for legacy in [false, true] {
        for v in ["TRUE", "false"] {
            bind("preferDate", v, legacy).unwrap();
            bind("enableDateTimeParsingFallback", v, legacy).unwrap();
        }
        for v in ["yes", "1"] {
            let e = bind("enableDateTimeParsingFallback", v, legacy).unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::KrishivInvalidFormatOptionValue);
            let prefer = bind("preferDate", v, legacy);
            if legacy {
                prefer.unwrap();
            } else {
                let e = prefer.unwrap_err();
                assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2147);
                assert_eq!(e.to_string(), "preferDate flag can be true or false.");
            }
        }
    }
}

/// Spark's `ParseMode.fromString`: any text it does not know reads as PERMISSIVE (Spark 3.5.9 to
/// 4.3.0), a leading space included.
#[test]
fn from_csv_reads_an_unknown_mode_as_permissive() {
    for mode in ["WEIRD", "", " FAILFAST", "FAIL_FAST"] {
        let csv = strs(&[Some("x")]);
        let schema: ArrayRef = Arc::new(StringArray::from(vec![Some("a INT")]));
        let opts = map_lit(&[("mode", mode)]);
        let f = bind_scalar(
            "from_csv",
            &[
                BindArg::Column {
                    ty: csv.data_type().clone(),
                    nullable: true,
                },
                BindArg::Literal(Arc::clone(&schema)),
                BindArg::Literal(Arc::clone(&opts)),
            ],
            &BindOptions::new(),
        )
        .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        let out = f
            .invoke(&[col(&csv), lit(&schema), lit(&opts)], 1)
            .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        let st = out.as_any().downcast_ref::<StructArray>().unwrap();
        assert!(st.column(0).is_null(0), "{mode:?}");
    }
}

/// Without a `timestampFormat` or `dateFormat`, a text the default grammar
/// does not read is read again without `GMT` (Spark's
/// `cleanLegacyTimestampStr` fallback, on unless
/// `enableDateTimeParsingFallback` is `false`); a `timestamp_ntz` has no
/// fallback (Spark 4.2.0 run under EXCEPTION, LEGACY and CORRECTED, UTC).
#[test]
fn from_csv_without_a_pattern_drops_gmt_in_the_fallback() {
    let rows = [
        "2020-01-01 10:00:00 GMT",
        "2020-01-01T10:00:00GMT",
        "GMT2020-01-01 10:00:00",
        "2020-01-01 GMT",
        "2020/01/01 10:00:00 GMT",
    ];
    let micros = |a: &ArrayRef| -> Vec<Option<i64>> {
        a.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
            .iter()
            .collect()
    };
    let days = |a: &ArrayRef| -> Vec<Option<i32>> {
        a.as_primitive::<arrow_array::types::Date32Type>()
            .iter()
            .collect()
    };
    let ten = Some(1_577_872_800_000_000);
    let out = from_csv_rows(&rows, "t TIMESTAMP", &[]);
    assert_eq!(
        micros(out.as_struct().column(0)),
        [ten, ten, ten, Some(1_577_836_800_000_000), None]
    );
    let out = from_csv_rows(&rows, "d DATE", &[]);
    let day = Some(18_262);
    assert_eq!(days(out.as_struct().column(0)), [day, day, day, day, None]);
    let out = from_csv_rows(&rows, "n TIMESTAMP_NTZ", &[]);
    assert_eq!(out.as_struct().column(0).null_count(), rows.len());
    // The option turns the fallback off: the default grammar reads a trailing
    // `GMT` zone, and a date only as `yyyy-MM-dd` (Spark 4.2.0 run).
    let off = [("enableDateTimeParsingFallback", "false")];
    let out = from_csv_rows(&rows, "t TIMESTAMP, d DATE", &off);
    assert_eq!(
        micros(out.as_struct().column(0)),
        [ten, ten, None, None, None]
    );
    assert_eq!(out.as_struct().column(1).null_count(), rows.len());
    // With `preferDate` off a date has no pattern and Spark's cast reads it,
    // trailing text after a blank or `T` included; the fallback still drops
    // the `GMT` in front (Spark 4.2.0 run, the three policies agree).
    let no_prefer = ("preferDate", "false");
    let out = from_csv_rows(&rows, "d DATE", &[no_prefer]);
    assert_eq!(days(out.as_struct().column(0)), [day, day, day, day, None]);
    let out = from_csv_rows(&rows, "d DATE", &[no_prefer, off[0]]);
    assert_eq!(days(out.as_struct().column(0)), [day, day, None, day, None]);
}
