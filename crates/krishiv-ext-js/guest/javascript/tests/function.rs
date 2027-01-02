// SPDX-License-Identifier: Apache-2.0
//! The guest's logic, run natively: types, NULLs, refusals and error texts. The sandbox is tested through the host.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::{collections::HashMap, sync::Arc};

use arrow_array::{builder::*, cast::AsArray, types::*, *};
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use krishiv_js_guest::{JsFunction, LINES_KEY, SOURCE_KEY};

fn payload(source: &str, to: DataType, lines: Option<&str>) -> Vec<u8> {
    // The wrapper's first and last lines.
    let mut meta = HashMap::from([(SOURCE_KEY.to_owned(), format!("\n{source}\n"))]);
    if let Some(l) = lines {
        meta.insert(LINES_KEY.to_owned(), l.to_owned());
    }
    let schema = Schema::new_with_metadata(vec![Field::new("result", to, true)], meta);
    StreamWriter::try_new(Vec::new(), &schema)
        .unwrap()
        .into_inner()
        .unwrap()
}

fn compile(source: &str, to: DataType) -> Result<JsFunction, String> {
    JsFunction::try_new(&payload(source, to, None))
}

fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    let fields: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
        .collect();
    let rows = columns.first().map_or(1, |c| c.len());
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options).unwrap()
}

fn run(source: &str, to: DataType, columns: Vec<ArrayRef>) -> Result<ArrayRef, String> {
    compile(source, to)?.call(&batch(columns))
}

/// Calls a function without arguments once.
fn one(source: &str, to: DataType) -> Result<ArrayRef, String> {
    run(source, to, vec![])
}

fn error(source: &str, to: DataType) -> String {
    one(source, to).expect_err(source)
}

fn list(items: ArrayRef, lengths: &[usize]) -> ArrayRef {
    let field = Arc::new(Field::new("element", items.data_type().clone(), true));
    Arc::new(ListArray::new(
        field,
        arrow_buffer::OffsetBuffer::from_lengths(lengths.iter().copied()),
        items,
        None,
    ))
}

fn map() -> ArrayRef {
    let mut b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    b.keys().append_value("a");
    b.values().append_value(1);
    b.keys().append_value("b");
    b.values().append_null();
    b.append(true).unwrap();
    b.append(true).unwrap();
    b.append(false).unwrap();
    Arc::new(b.finish())
}

#[test]
fn every_type_and_null_survives_the_round_trip() {
    let person = Fields::from(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        Arc::new(Int8Array::from(vec![Some(i8::MIN), Some(i8::MAX), None])),
        Arc::new(Int16Array::from(vec![Some(i16::MIN), Some(i16::MAX), None])),
        Arc::new(Int32Array::from(vec![Some(i32::MIN), Some(i32::MAX), None])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX), None])),
        Arc::new(Float32Array::from(vec![Some(0.1), Some(f32::MAX), None])),
        Arc::new(Float64Array::from(vec![
            Some(f64::MIN_POSITIVE),
            Some(f64::INFINITY),
            None,
        ])),
        Arc::new(StringArray::from(vec![Some("é😀\0"), Some(""), None])),
        Arc::new(BinaryArray::from(vec![
            Some(&b"\0\xff"[..]),
            Some(b""),
            None,
        ])),
        Arc::new(
            Decimal128Array::from(vec![
                Some(-99_999_999_999_999_999_999_999_999_999_999_999_999),
                Some(5),
                None,
            ])
            .with_precision_and_scale(38, 10)
            .unwrap(),
        ),
        Arc::new(Date32Array::from(vec![Some(-1), Some(20_000), None])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(-1),
            Some(1_766_620_800_123_456),
            None,
        ])),
        // Odd microseconds in 2100 and 2200.
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(4_102_444_800_123_457),
            Some(7_258_118_400_999_999),
            Some(-7_258_118_400_999_999),
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(-1), Some(1), None]).with_timezone("UTC"),
        ),
        list(
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            &[2, 0, 1],
        ),
        Arc::new(StructArray::new(
            person,
            vec![
                Arc::new(StringArray::from(vec![Some("Ada"), None, None])),
                Arc::new(Int32Array::from(vec![Some(36), Some(1), None])),
            ],
            Some(vec![true, true, false].into()),
        )),
        map(),
        list(list(map(), &[1, 2]), &[1, 0, 1]),
        new_null_array(&DataType::Null, 3),
    ];
    for column in columns {
        let to = column.data_type().clone();
        let out = run("(x) => x", to.clone(), vec![Arc::clone(&column)])
            .unwrap_or_else(|e| panic!("{to}: {e}"));
        assert_eq!(&out, &column, "{to}");
    }
}

#[test]
fn a_whole_call_goes_through_ipc() {
    let f = compile(
        "(a, b) => a === null ? undefined : `${a}-${b}`",
        DataType::Utf8,
    )
    .unwrap();
    let input = batch(vec![
        Arc::new(Int32Array::from(vec![Some(1), None])),
        Arc::new(StringViewArray::from(vec![
            Some("x"),
            Some("a string longer than twelve bytes"),
        ])),
    ]);
    let mut w = StreamWriter::try_new(Vec::new(), &input.schema()).unwrap();
    w.write(&input).unwrap();
    let out = f.call_ipc(Buffer::from(w.into_inner().unwrap())).unwrap();
    let out = StreamReader::try_new(&out[..], None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(
        out.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("1-x"), None]
    );
    assert!(f.call_ipc(Buffer::from(b"junk".to_vec())).is_err());
}

#[test]
fn an_empty_batch_gives_an_empty_column() {
    let out = run(
        "(x) => { throw 1 }",
        DataType::Int64,
        vec![new_empty_array(&DataType::Utf8)],
    )
    .unwrap();
    assert_eq!((out.len(), out.data_type()), (0, &DataType::Int64));
}

#[test]
fn arguments_have_their_documented_types() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1])),
        Arc::new(Int64Array::from(vec![1])),
        Arc::new(
            Decimal128Array::from(vec![150])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(Date32Array::from(vec![1])),
        Arc::new(TimestampMicrosecondArray::from(vec![1500])),
        Arc::new(BinaryArray::from(vec![&b"a"[..]])),
        map().slice(0, 1),
    ];
    let source = "(...a) => a.map(v => v === null ? 'null' : typeof v === 'object' ? v.constructor.name : `${typeof v} ${v}`).join()";
    let out = run(source, DataType::Utf8, columns).unwrap();
    assert_eq!(
        out.as_string::<i32>().value(0),
        "number 1,bigint 1,string 1.50,number 86400000,number 1.5,Uint8Array,Map"
    );
}

#[test]
fn other_accepted_results() {
    let long = |s: &str| {
        one(s, DataType::Int64)
            .unwrap()
            .as_primitive::<Int64Type>()
            .value(0)
    };
    assert_eq!(long("() => 9007199254740991"), 9_007_199_254_740_991);
    assert_eq!(long("() => 5n"), 5);
    let date = |s: &str| {
        one(s, DataType::Date32)
            .unwrap()
            .as_primitive::<Date32Type>()
            .value(0)
    };
    assert_eq!(date("() => new Date('1970-01-02T23:59:59Z')"), 1);
    assert_eq!(date("() => -1"), -1);
    let ts = one(
        "() => new Date(5)",
        DataType::Timestamp(TimeUnit::Microsecond, None),
    )
    .unwrap();
    assert_eq!(ts.as_primitive::<TimestampMicrosecondType>().value(0), 5000);
    let decimal = |s: &str| {
        one(s, DataType::Decimal128(10, 2))
            .unwrap()
            .as_primitive::<Decimal128Type>()
            .value(0)
    };
    assert_eq!(decimal("() => '1.005'"), 101);
    assert_eq!(decimal("() => 7n"), 700);
    let object = run(
        "(m) => ({a: 1n, b: null})",
        map().data_type().clone(),
        vec![Arc::new(Int32Array::from(vec![1]))],
    );
    assert_eq!(object.unwrap().to_data(), map().slice(0, 1).to_data());
    let missing = one(
        "() => ({})",
        DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into()),
    )
    .unwrap();
    assert!(missing.is_valid(0) && missing.as_struct().column(0).is_null(0));
}

#[test]
fn a_float_may_be_infinite_or_nan() {
    let float = |s: &str| {
        one(s, DataType::Float32)
            .unwrap()
            .as_primitive::<Float32Type>()
            .value(0)
    };
    assert_eq!(float("() => -Infinity"), f32::NEG_INFINITY);
    assert!(float("() => NaN").is_nan());
}

#[test]
fn a_struct_field_may_have_any_name() {
    let fields = Fields::from(vec![
        Field::new("__proto__", DataType::Int32, true),
        Field::new("constructor", DataType::Int32, true),
    ]);
    let row: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![2])),
        ],
        None,
    ));
    let to = row.data_type().clone();
    assert_eq!(
        &run("(x) => ({...x})", to, vec![Arc::clone(&row)]).unwrap(),
        &row
    );
    let keys = run("(x) => Object.keys(x).join()", DataType::Utf8, vec![row]).unwrap();
    assert_eq!(keys.as_string::<i32>().value(0), "__proto__,constructor");
}

#[test]
fn a_field_the_object_lacks_is_null_even_with_an_inherited_name() {
    let names = ["constructor", "toString", "__proto__"];
    let to = DataType::Struct(
        names
            .map(|n| Field::new(n, DataType::Utf8, true))
            .to_vec()
            .into(),
    );
    let row = one("() => ({})", to.clone()).unwrap();
    for column in row.as_struct().columns() {
        assert!(column.is_null(0));
    }
    let source = "() => Object.create({ get constructor() { return 'c'; }, \
                  get toString() { return 's'; }, get __proto__() { return 'p'; } })";
    let row = one(source, to).unwrap();
    for (column, expected) in row.as_struct().columns().iter().zip(["c", "s", "p"]) {
        assert_eq!(column.as_string::<i32>().value(0), expected);
    }
}

#[test]
fn results_are_not_converted_silently() {
    let ts = DataType::Timestamp(TimeUnit::Microsecond, None);
    let ints = DataType::List(Arc::new(Field::new("element", DataType::Int32, true)));
    let pair = DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into());
    for (source, to, text) in [
        (
            "() => '1'",
            DataType::Int32,
            "returned a string, but INT needs a whole number",
        ),
        (
            "() => 1.5",
            DataType::Int32,
            "returned 1.5, which INT cannot hold",
        ),
        (
            "() => NaN",
            DataType::Int32,
            "returned NaN, which INT cannot hold",
        ),
        (
            "() => 128",
            DataType::Int8,
            "returned 128, which TINYINT cannot hold",
        ),
        (
            "() => -1e39",
            DataType::Float32,
            ", which FLOAT cannot hold",
        ),
        (
            "() => 1n",
            DataType::Int32,
            "returned a bigint, but INT needs",
        ),
        ("() => 2 ** 53", DataType::Int64, "which BIGINT cannot hold"),
        (
            "() => 2n ** 63n",
            DataType::Int64,
            "returned 9223372036854775808, which BIGINT cannot hold",
        ),
        (
            "() => 1",
            DataType::Utf8,
            "returned a number, but STRING needs a string",
        ),
        (
            "() => 1",
            DataType::Boolean,
            "returned a number, but BOOLEAN needs a boolean",
        ),
        (
            "() => 1.5",
            DataType::Decimal128(10, 2),
            "returned a number, but DECIMAL(10,2) needs a string or a bigint",
        ),
        (
            "() => '100'",
            DataType::Decimal128(3, 1),
            "returned \"100\", which DECIMAL(3,1) cannot hold",
        ),
        (
            "() => new Date(NaN)",
            DataType::Date32,
            "returned an invalid date for DATE",
        ),
        (
            "() => '2026-01-01'",
            ts.clone(),
            "but TIMESTAMP_NTZ needs milliseconds since 1970 or a Date",
        ),
        ("() => 1e300", ts, "which TIMESTAMP_NTZ cannot hold"),
        (
            "() => [1]",
            DataType::Binary,
            "returned an array, but BINARY needs a Uint8Array",
        ),
        ("() => '\\ud800'", DataType::Utf8, "not valid Unicode"),
        (
            "() => ({length: 1})",
            ints.clone(),
            "returned an object, but ARRAY needs an array",
        ),
        ("() => [1, 'x']", ints, "returned a string, but INT needs"),
        (
            "() => [1]",
            pair,
            "returned an array, but STRUCT needs an object",
        ),
        (
            "async () => 1",
            DataType::Int32,
            "returned a Promise (async functions are not supported)",
        ),
        (
            "() => new Map([[null, 1n]])",
            map().data_type().clone(),
            "a map with a null key",
        ),
    ] {
        let e = error(source, to);
        assert!(e.contains(text), "{source}: {e}");
    }
}

#[test]
fn failures_name_the_line() {
    let e = error(
        "() => {\n  const x = null;\n  return x.y;\n}",
        DataType::Int32,
    );
    assert!(
        e.starts_with("TypeError: ") && e.contains("(line 3, column "),
        "{e}"
    );
    let e = error(
        "() => {\n  class E extends Error { name = 'MyError' }\n  throw new E('no');\n}",
        DataType::Int32,
    );
    assert!(e.starts_with("MyError: no (line 3"), "{e}");
    // The same with a written constructor and a class between.
    let e = error(
        "() => {\n  class D extends Error { constructor(m) {\n    super(m) } }\n  class E extends D {}\n  throw new E('no');\n}",
        DataType::Int32,
    );
    assert!(e.starts_with("Error: no (line 5"), "{e}");
    assert_eq!(
        error("() => { throw 'text' }", DataType::Int32),
        "the function threw \"text\""
    );
    assert_eq!(
        error("() => { throw 1 }", DataType::Int32),
        "the function threw a number"
    );
    let e = compile("() => {\n  return +;\n}", DataType::Int32)
        .err()
        .unwrap();
    assert!(
        e.starts_with("SyntaxError: ") && e.contains("(line 2, column "),
        "{e}"
    );
    // Found past the text: its last line.
    let e = compile("() => {\n  return 1;", DataType::Int32)
        .err()
        .unwrap();
    assert!(e.ends_with("(line 2)"), "{e}");
    assert_eq!(
        compile("42", DataType::Int32).err().unwrap(),
        "the source is not a function"
    );
    // A getter runs when the result is read.
    let pair = DataType::Struct(vec![Field::new("x", DataType::Int32, true)].into());
    let e = error(
        "() => ({\n  get x() { throw new RangeError('late') }\n})",
        pair,
    );
    assert!(e.starts_with("RangeError: late (line 2, column "), "{e}");
}

#[test]
fn the_line_table_gives_the_line_the_user_wrote() {
    let f = JsFunction::try_new(&payload(
        "() => {\n  throw new Error('no');\n}",
        DataType::Int32,
        Some("1,1,7,9,9"),
    ))
    .unwrap();
    assert_eq!(f.call(&batch(vec![])).unwrap_err(), "Error: no (line 7)");
}

#[test]
fn quickjs_limits_are_errors_not_crashes() {
    let e = error(
        "() => { const f = () => f() + 1; return f(); }",
        DataType::Int32,
    );
    assert!(e.contains("stack"), "{e}");
    let e = error(
        "() => { const a = []; for (;;) a.push(new Uint8Array(1 << 20)); }",
        DataType::Int32,
    );
    assert!(e.contains("memory"), "{e}");
}

#[test]
fn a_function_reaches_nothing_outside() {
    for name in [
        "require",
        "process",
        "fetch",
        "std",
        "os",
        "print",
        "console",
        "Deno",
        "Bun",
        "setTimeout",
        "WebAssembly",
    ] {
        let out = one(&format!("() => typeof {name}"), DataType::Utf8).unwrap();
        assert_eq!(out.as_string::<i32>().value(0), "undefined", "{name}");
    }
    let e = error("() => { import('fs'); return 1n; }", DataType::Utf8);
    assert!(!e.is_empty());
}

/// A function that reuses one mutable result must still give each row its own value.
#[test]
fn a_reused_result_keeps_each_rows_value() {
    let ints = DataType::List(Arc::new(Field::new("element", DataType::Int32, true)));
    let entries = DataType::Struct(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int32, true),
        ]
        .into(),
    );
    let reused = [
        (
            "(x) => { const a = globalThis.a || (globalThis.a = [0]); a[0] = x; return a; }",
            ints.clone(),
        ),
        (
            "(x) => { const m = globalThis.m || (globalThis.m = new Map()); m.set('k', x); return m; }",
            DataType::Map(Arc::new(Field::new("entries", entries, false)), false),
        ),
        (
            "(x) => { const o = globalThis.o || (globalThis.o = {a: [0]}); o.a[0] = x; return o; }",
            DataType::Struct(vec![Field::new("a", ints, true)].into()),
        ),
        (
            "(x) => { const b = globalThis.b || (globalThis.b = new Uint8Array(1)); b[0] = x; return b; }",
            DataType::Binary,
        ),
        (
            "(x) => { const d = globalThis.d || (globalThis.d = new Date(0)); d.setTime(x * 86400000); return d; }",
            DataType::Date32,
        ),
    ];
    for (source, to) in reused {
        let rows = |values: Vec<i32>| {
            run(source, to.clone(), vec![Arc::new(Int32Array::from(values))]).unwrap()
        };
        let both = rows(vec![1, 2]);
        assert_eq!(&both.slice(0, 1), &rows(vec![1]), "{source}");
        assert_eq!(&both.slice(1, 1), &rows(vec![2]), "{source}");
    }
}
