// SPDX-License-Identifier: Apache-2.0
//! Parquet writer tests: files are read back with arrow-rs's own reader, so
//! what is checked is the file, not the Krishiv reader. The conformance
//! suite (round trips, rollover, statistics) and the interoperability
//! checks live in `krishiv-testkit`.

use std::sync::Arc;

use arrow_array::builder::{ListBuilder, TimestampMicrosecondBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{TimestampMicrosecondType, TimestampMillisecondType};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Date32Array, FixedSizeBinaryArray, FixedSizeListArray,
    Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StringArray, StringViewArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use krishiv_common::error::{ErrorClass, KrishivError};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::basic::{Compression, Encoding, LogicalType};
use parquet::column::page::Page;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::reader::{FileReader, SerializedFileReader};

use crate::FileFormat;
use crate::format::Encoder;
use crate::options::FormatOptions;
use crate::parquet::ParquetFormat;

const UTC: &str = "UTC";

fn options(kv: &[(&str, &str)]) -> FormatOptions {
    options_with(kv, &krishiv_common::config::Config::new())
}

fn options_with(kv: &[(&str, &str)], session: &krishiv_common::config::Config) -> FormatOptions {
    let user = kv
        .iter()
        .map(|(k, v)| {
            (
                (*k).to_owned(),
                krishiv_common::secret::OptionValue::from_user(k, (*v).to_owned()),
            )
        })
        .collect();
    ParquetFormat.options().parse(&user, session).unwrap().0
}

fn encoder(schema: &SchemaRef, o: &FormatOptions) -> Result<Box<dyn Encoder>, KrishivError> {
    ParquetFormat
        .check_write(schema, o)
        .and_then(|()| ParquetFormat::encoder_with(schema, o, |p| p))
        .map_err(|e| e.into_error("memory://t/f.parquet"))
}

/// The file of `batches`, drained the way the framework drains it.
fn write(batches: &[RecordBatch], o: &FormatOptions) -> Result<Bytes, KrishivError> {
    let schema = batches[0].schema();
    let mut enc = encoder(&schema, o)?;
    let mut out = Vec::new();
    for b in batches {
        enc.write(b).map_err(|e| e.into_error("f"))?;
        while let Some(bytes) = enc.take_bytes() {
            out.extend_from_slice(&bytes);
        }
    }
    let done = enc.finish().map_err(|e| e.into_error("f"))?;
    out.extend_from_slice(&done.tail);
    Ok(Bytes::from(out))
}

fn read(file: &Bytes) -> Vec<RecordBatch> {
    ParquetRecordBatchReaderBuilder::try_new(file.clone())
        .unwrap()
        .build()
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn ids(n: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    let strings = (0..n).map(|i| (i % 7 != 3).then(|| format!("v{}", i % 13)));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from_iter_values(0..n)),
            Arc::new(StringArray::from_iter(strings)),
        ],
    )
    .unwrap()
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

#[test]
fn codecs_are_named_and_written_as_spark_names_them() {
    let zstd = Compression::ZSTD(parquet::basic::ZstdLevel::try_new(3).unwrap());
    let cases = [
        ("none", "", Compression::UNCOMPRESSED),
        ("uncompressed", "", Compression::UNCOMPRESSED),
        ("snappy", ".snappy", Compression::SNAPPY),
        ("GZIP", ".gz", Compression::GZIP(Default::default())),
        ("lz4", ".lz4hadoop", Compression::LZ4),
        ("lz4_raw", ".lz4raw", Compression::LZ4_RAW),
        ("zstd", ".zstd", zstd),
        ("brotli", ".br", Compression::BROTLI(Default::default())),
    ];
    let batch = ids(500);
    for (name, ext, want) in cases {
        let o = options(&[("compression", name)]);
        assert_eq!(
            ParquetFormat.file_suffix(&o),
            format!("{ext}.parquet"),
            "{name}"
        );
        let file = write(std::slice::from_ref(&batch), &o).unwrap();
        let reader = SerializedFileReader::new(file.clone()).unwrap();
        let got = reader.metadata().row_group(0).column(0).compression();
        // Levels are not stored in the file: compare the codec only.
        assert_eq!(
            std::mem::discriminant(&got),
            std::mem::discriminant(&want),
            "{name}"
        );
        assert_eq!(read(&file), vec![batch.clone()], "{name}");
    }
    // The default is Spark's: snappy.
    assert_eq!(ParquetFormat.file_suffix(&options(&[])), ".snappy.parquet");
}

#[test]
fn the_codec_follows_sparks_precedence() {
    let suffix = |kv: &[(&str, &str)], session: &krishiv_common::config::Config| {
        ParquetFormat.file_suffix(&options_with(kv, session))
    };
    let mut session = krishiv_common::config::Config::new();
    session
        .set("spark.sql.parquet.compression.codec", "zstd")
        .unwrap();
    assert_eq!(suffix(&[], &session), ".zstd.parquet");
    assert_eq!(
        suffix(&[("parquet.compression", "GZIP")], &session),
        ".gz.parquet"
    );
    assert_eq!(
        suffix(
            &[("parquet.compression", "gzip"), ("compression", "lz4")],
            &session
        ),
        ".lz4hadoop.parquet"
    );
}

#[test]
fn unknown_and_unavailable_codecs_fail_before_writing() {
    let schema = ids(1).schema();
    let e = encoder(&schema, &options(&[("compression", "bogus")]))
        .err()
        .unwrap();
    assert_eq!(
        class(&e),
        ErrorClass::CodecNotAvailableWithAvailableCodecsSuggestion
    );
    let msg = e.to_string();
    assert!(
        msg.contains("bogus") && msg.contains("snappy, uncompressed, zstd"),
        "{msg}"
    );
    let e = encoder(&schema, &options(&[("compression", "lzo")]))
        .err()
        .unwrap();
    assert_eq!(class(&e), ErrorClass::KrishivUnsupportedFeature);
    // A suffix is still named for a bad codec; the write fails before.
    assert_eq!(
        ParquetFormat.file_suffix(&options(&[("compression", "bogus")])),
        ".parquet"
    );
}

/// A batch with timestamps at every depth: top level, in a struct, a list
/// and a map value, plus `timestamp_ntz` and a date.
fn temporal(values: &[Option<i64>]) -> RecordBatch {
    let ts = |v: &[Option<i64>]| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(v.to_vec()).with_timezone(UTC))
    };
    let ts_type = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
    let n = values.len();
    let st = StructArray::new(
        Fields::from(vec![Field::new("t", ts_type.clone(), true)]),
        vec![ts(values)],
        None,
    );
    let mut lb = ListBuilder::new(TimestampMicrosecondBuilder::new().with_timezone(UTC));
    for v in values {
        lb.values().append_option(*v);
        lb.append(true);
    }
    let list = lb.finish();
    let entries = StructArray::new(
        Fields::from(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", ts_type, true),
        ]),
        vec![
            Arc::new(Int32Array::from_iter_values(0..i32::try_from(n).unwrap())),
            ts(values),
        ],
        None,
    );
    let map = MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(1, n)),
        entries,
        None,
        false,
    );
    let ntz: ArrayRef = Arc::new(TimestampMicrosecondArray::from(values.to_vec()));
    let columns: Vec<ArrayRef> = vec![
        ts(values),
        Arc::new(st),
        Arc::new(list),
        Arc::new(map),
        ntz,
        Arc::new(Date32Array::from(vec![Some(0); n])),
    ];
    let fields: Vec<Field> = ["ts", "st", "list", "map", "ntz", "d"]
        .iter()
        .zip(&columns)
        .map(|(name, c)| Field::new(*name, c.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[test]
fn millisecond_timestamps_round_down_at_any_depth() {
    let values = [Some(-500), Some(-1000), Some(123_456), None, Some(-1_001)];
    let o = options(&[("outputTimestampType", "TIMESTAMP_MILLIS")]);
    let back = read(&write(&[temporal(&values)], &o).unwrap());
    let b = &back[0];
    let want = [Some(-1), Some(-1), Some(123), None, Some(-2)];
    let millis = |a: &ArrayRef| -> Vec<Option<i64>> {
        assert_eq!(
            a.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some(UTC.into()))
        );
        a.as_primitive::<TimestampMillisecondType>()
            .iter()
            .collect()
    };
    assert_eq!(millis(b.column(0)), want);
    assert_eq!(millis(b.column(1).as_struct().column(0)), want);
    assert_eq!(millis(b.column(2).as_list::<i32>().values()), want);
    assert_eq!(millis(b.column(3).as_map().values()), want);
    // Large lists too.
    let ts = TimestampMicrosecondArray::from(values.to_vec()).with_timezone(UTC);
    let large = arrow_array::LargeListArray::new(
        Arc::new(Field::new("item", ts.data_type().clone(), true)),
        OffsetBuffer::from_lengths([values.len()]),
        Arc::new(ts),
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "l",
        large.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(large)]).unwrap();
    let back = read(&write(&[batch], &o).unwrap());
    assert_eq!(millis(back[0].column(0).as_list::<i64>().values()), want);
    // timestamp_ntz stays in microseconds.
    let ntz: Vec<_> = b
        .column(4)
        .as_primitive::<TimestampMicrosecondType>()
        .iter()
        .collect();
    assert_eq!(ntz, values);
    // The default is microseconds, as stored.
    let back = read(&write(&[temporal(&values)], &options(&[])).unwrap());
    let ts: Vec<_> = back[0]
        .column(0)
        .as_primitive::<TimestampMicrosecondType>()
        .iter()
        .collect();
    assert_eq!(ts, values);
    let reader = SerializedFileReader::new(write(&[temporal(&values)], &o).unwrap()).unwrap();
    let leaf = reader.metadata().file_metadata().schema_descr().column(0);
    assert_eq!(
        leaf.logical_type_ref(),
        Some(&LogicalType::Timestamp(parquet::basic::TimestampType {
            is_adjusted_to_u_t_c: true,
            unit: parquet::basic::TimeUnit::MILLIS
        }))
    );
}

/// What Spark writes for `INT96`, by version
/// (`tests/scripts/gen_parquet_int96_write.py`).
fn int96_golden(version: &str) -> serde_json::Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/parquet-int96-write.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The 12 stored bytes of each `INT96` value of leaf `column`, in hex.
fn int96_hex(file: &Bytes, column: usize) -> Vec<String> {
    use parquet::column::reader::ColumnReader;
    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let mut out = Vec::new();
    for g in 0..reader.num_row_groups() {
        let group = reader.get_row_group(g).unwrap();
        let ColumnReader::Int96ColumnReader(mut r) = group.get_column_reader(column).unwrap()
        else {
            panic!("leaf {column} is not INT96");
        };
        let (mut def, mut rep, mut values) = (Vec::new(), Vec::new(), Vec::new());
        r.read_records(usize::MAX, Some(&mut def), Some(&mut rep), &mut values)
            .unwrap();
        for v in values {
            let bytes = v.data().iter().flat_map(|w| w.to_le_bytes());
            out.push(bytes.map(|b| format!("{b:02x}")).collect());
        }
    }
    out
}

/// The footer's value for `key`.
fn footer_value(file: &Bytes, key: &str) -> Option<String> {
    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let kv = reader.metadata().file_metadata().key_value_metadata()?;
    kv.iter().find(|e| e.key == key)?.value.clone()
}

/// The timestamp column of [`temporal`] alone.
fn instants(values: &[Option<i64>]) -> RecordBatch {
    temporal(values).project(&[0]).unwrap()
}

#[test]
fn int96_values_are_the_bytes_spark_writes() {
    for version in ["3.5.9", "4.2.0"] {
        let golden = int96_golden(version);
        let rows = golden["values"].as_array().unwrap();
        let (mut written, mut refused) = (0, 0);
        for row in rows {
            let mode = row["mode"].as_str().unwrap();
            let micros = row["micros"].as_i64().unwrap();
            let zone = row["zone"].as_str().unwrap();
            let o = options(&[
                ("outputTimestampType", "INT96"),
                ("int96RebaseModeInWrite", mode),
                // INT96 columns do not follow the other mode.
                ("datetimeRebaseModeInWrite", "EXCEPTION"),
            ]);
            let result = write(&[instants(&[Some(micros)])], &o);
            if mode == "LEGACY" && micros < SWITCH {
                // Not rebased yet: refused, never written wrong.
                let e = result.unwrap_err();
                assert_eq!(class(&e), ErrorClass::KrishivUnsupportedFeature, "{row}");
                refused += 1;
            } else if let Some(hex) = row["hex"].as_str() {
                assert_eq!(
                    int96_hex(&result.unwrap(), 0),
                    [hex],
                    "{version} {zone} {row}"
                );
                written += 1;
            } else {
                let e = result.unwrap_err();
                assert_eq!(
                    class(&e),
                    ErrorClass::InconsistentBehaviorCrossVersionWriteAncientDatetime,
                    "{row}"
                );
                assert!(e.to_string().contains("int96RebaseModeInWrite"), "{e}");
                assert!(e.to_string().contains("Parquet INT96"), "{e}");
                refused += 1;
            }
        }
        assert!(
            written > 30 && refused > 10,
            "{version}: {written} {refused}"
        );
    }
}

#[test]
fn int96_columns_at_any_depth_read_back() {
    let values = [Some(1), None, Some(SWITCH), Some(-1), Some(1), Some(1)];
    let batch = temporal(&values);
    for kv in [
        vec![],
        vec![("parquet.writer.version", "v2"), ("compression", "zstd")],
        vec![("parquet.enable.dictionary", "false")],
        // Several row groups: the encoder drains between them.
        vec![("parquet.block.size", "1")],
    ] {
        let mut kv = kv;
        kv.push(("outputTimestampType", "INT96"));
        let file = write(&[batch.clone(), batch.clone()], &options(&kv)).unwrap();
        let reader = SerializedFileReader::new(file.clone()).unwrap();
        let descr = reader.metadata().file_metadata().schema_descr_ptr();
        let mut int96 = 0;
        for i in 0..descr.num_columns() {
            let c = descr.column(i);
            if c.physical_type() != parquet::basic::Type::INT96 {
                continue;
            }
            int96 += 1;
            assert_eq!(c.logical_type_ref(), None, "{}", c.path());
            let expected: Vec<String> = int96_hex(
                &write(
                    &[instants(&values)],
                    &options(&[("outputTimestampType", "INT96")]),
                )
                .unwrap(),
                0,
            );
            assert_eq!(
                int96_hex(&file, i),
                [expected.clone(), expected].concat(),
                "{}",
                c.path()
            );
            for g in reader.metadata().row_groups() {
                let chunk = g.column(i);
                assert_eq!(chunk.column_type(), parquet::basic::Type::INT96);
                let stats = chunk.statistics().unwrap();
                assert!(stats.null_count_opt().is_some());
                assert!(stats.min_bytes_opt().is_none() && stats.max_bytes_opt().is_none());
                assert!(chunk.column_index_offset().is_none(), "{}", c.path());
                assert!(chunk.offset_index_offset().is_some(), "{}", c.path());
            }
        }
        // The column, the struct child, the list element and the map value;
        // timestamp_ntz stays INT64.
        assert_eq!(int96, 4, "{kv:?}");
        // The Arrow schema of the footer has the timestamps' own type and no
        // trace of the detour.
        let back = read(&file);
        assert_eq!(back[0].schema().fields(), batch.schema().fields(), "{kv:?}");
        let back = arrow_select::concat::concat_batches(&back[0].schema(), &back).unwrap();
        for (i, c) in batch.columns().iter().enumerate() {
            assert_eq!(&back.column(i).slice(0, batch.num_rows()), c, "{kv:?} {i}");
        }
    }
}

/// Only this writer's own marks make a column `INT96`: field metadata that came
/// with the data under the same key does not, at any depth, whether or not
/// the values are as wide as an `INT96`.
#[test]
fn a_mark_that_came_with_the_data_is_ignored() {
    use parquet::basic::Type::{FIXED_LEN_BYTE_ARRAY, INT32, INT96};
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None]));
    let value = [7_u8; 12];
    let bytes = [Some(value.as_slice()), None].into_iter();
    let bytes = FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes, 12);
    let bytes: ArrayRef = Arc::new(bytes.unwrap());
    let marked = |name: &str, t: &DataType| {
        let mark = [("krishiv.int96".to_owned(), UTC.to_owned())];
        Field::new(name, t.clone(), true).with_metadata(mark)
    };
    for (values, physical) in [(ints, INT32), (bytes, FIXED_LEN_BYTE_ARRAY)] {
        let child = Arc::new(marked("item", values.data_type()));
        let st = StructArray::new(
            Fields::from(vec![marked("i", values.data_type())]),
            vec![Arc::clone(&values)],
            None,
        );
        let offsets = OffsetBuffer::from_lengths([1, 1]);
        let list = ListArray::new(Arc::clone(&child), offsets, Arc::clone(&values), None);
        let fixed = FixedSizeListArray::new(child, 1, Arc::clone(&values), None);
        let ts = Arc::clone(instants(&[Some(1), None]).column(0));
        let columns: Vec<ArrayRef> = vec![
            Arc::clone(&values),
            Arc::new(st),
            Arc::new(list),
            Arc::new(fixed),
            ts,
        ];
        let fields: Vec<Field> = ["i", "st", "list", "fixed", "ts"]
            .iter()
            .zip(&columns)
            .map(|(n, c)| marked(n, c.data_type()))
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let file = write(&[batch], &options(&[("outputTimestampType", "INT96")])).unwrap();

        let reader = SerializedFileReader::new(file.clone()).unwrap();
        let descr = reader.metadata().file_metadata().schema_descr_ptr();
        let stored: Vec<_> = descr.columns().iter().map(|c| c.physical_type()).collect();
        assert_eq!(stored, [physical, physical, physical, physical, INT96]);
        let back = read(&file).remove(0);
        let leaves = [
            back.column(0),
            back.column(1).as_struct().column(0),
            back.column(2).as_list::<i32>().values(),
            back.column(3).as_fixed_size_list().values(),
        ];
        for leaf in leaves {
            assert_eq!(leaf, &values);
        }
    }
}

/// A timestamp shredded out of a variant stays `INT64` microseconds, as in
/// Spark (`inShredded` in its `ParquetSchemaConverter` and
/// `ParquetWriteSupport`), and the leaves shredding adds do not shift the
/// mark of the column after them.
#[test]
fn a_shredded_timestamp_is_not_int96() {
    use parquet::basic::Type::{BYTE_ARRAY, INT64, INT96};
    let micros = 1_700_000_000_123_456_i64;
    // `{a: <micros>}`: one field, its offsets 0 and 9, then a timestamp.
    let mut value = vec![0x02, 0x01, 0x00, 0x00, 0x09, 0x30];
    value.extend_from_slice(&micros.to_le_bytes());
    let mut v = krishiv_kernels::variant::VariantColumnBuilder::with_capacity(2);
    for _ in 0..2 {
        v.append(&[0x01, 0x01, 0x00, 0x01, b'a'], &value);
    }
    let v = v.finish().unwrap();
    let ts = Arc::clone(instants(&[Some(micros), None]).column(0));
    let fields = vec![
        Field::new("v", v.data_type().clone(), true),
        Field::new("ts", ts.data_type().clone(), true),
    ];
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, vec![v, Arc::clone(&ts)]).unwrap();
    let file = write(&[batch], &options(&[("outputTimestampType", "INT96")])).unwrap();

    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let descr = reader.metadata().file_metadata().schema_descr_ptr();
    let mut stored: Vec<_> = descr
        .columns()
        .iter()
        .map(|c| (c.path().string(), c.physical_type()))
        .collect();
    stored.sort_by(|a, b| a.0.cmp(&b.0));
    let expected = [
        ("ts", INT96),
        ("v.metadata", BYTE_ARRAY),
        ("v.typed_value.a.typed_value", INT64),
        ("v.typed_value.a.value", BYTE_ARRAY),
        ("v.value", BYTE_ARRAY),
    ]
    .map(|(path, t)| (path.to_owned(), t));
    assert_eq!(stored, expected);

    let back = read(&file).remove(0);
    assert_eq!(back.column(1), &ts);
    let mut leaf = Arc::clone(back.column(0));
    for name in ["typed_value", "a", "typed_value"] {
        leaf = Arc::clone(leaf.as_struct().column_by_name(name).unwrap());
    }
    let leaf = leaf.as_primitive::<TimestampMicrosecondType>();
    assert_eq!(leaf.values(), &[micros, micros]);
}

/// `file` with a footer key renamed to another of the same length, which no reader looks up.
fn without_key(file: &Bytes, key: &str) -> Vec<u8> {
    let mut out = file.to_vec();
    let at: Vec<usize> = (0..=out.len() - key.len())
        .filter(|&i| out[i..].starts_with(key.as_bytes()))
        .collect();
    assert_eq!(at.len(), 1, "{key}");
    out[at[0]] = b'x';
    out
}

/// A Spark file has no Arrow schema, and arrow-rs then types INT96 as nanoseconds, which hold only the
/// years 1677 to 2262: the reader asks for microseconds at every depth, and the calendar check looks at
/// the nested columns too.
#[test]
fn int96_at_any_depth_reads_as_timestamps_without_an_arrow_schema() {
    use crate::parquet::tests::Env;
    use crate::request::ScanRequest;
    // 1000-01-01 and 3000-01-01.
    let values = [
        Some(-30_610_224_000_000_000),
        None,
        Some(32_503_680_000_000_000),
    ];
    let batch = temporal(&values);
    let file = write(
        std::slice::from_ref(&batch),
        &options(&[("outputTimestampType", "INT96")]),
    )
    .unwrap();
    let env = Env::new();
    let schema_of = |f| {
        let needs = crate::format::MetadataNeeds::default();
        let o = env.options(&[]);
        env.rt
            .block_on(env.io.read_metadata(&ParquetFormat, f, needs, &o))
            .unwrap()
            .schema()
    };

    let bare = without_key(&file, "ARROW:schema");
    let spark = env.put("spark.parquet", bare.clone());
    let schema = schema_of(&spark);
    let ts = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
    let nested = |t: &DataType| match t {
        DataType::Struct(f) => f[0].data_type().clone(),
        DataType::List(f) => f.data_type().clone(),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) => kv[1].data_type().clone(),
            t => panic!("{t}"),
        },
        t => t.clone(),
    };
    for i in 0..4 {
        assert_eq!(
            nested(schema.field(i).data_type()),
            ts,
            "{}",
            schema.field(i)
        );
    }
    let out = env
        .scan(
            &spark,
            &ScanRequest::all(Arc::clone(&schema)),
            &env.options(&[]),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let stored = |c: &ArrayRef| -> Vec<Option<i64>> {
        let leaf = match c.data_type() {
            DataType::Struct(_) => Arc::clone(c.as_struct().column(0)),
            DataType::List(_) => Arc::clone(c.as_list::<i32>().values()),
            DataType::Map(..) => Arc::clone(c.as_map().values()),
            _ => Arc::clone(c),
        };
        leaf.as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect()
    };
    for i in 0..4 {
        assert_eq!(stored(out[0].column(i)), values, "{}", schema.field(i));
    }

    // Not known to be Spark's file: the mode of the read decides, for each column on its own.
    let other = env.put(
        "other.parquet",
        without_key(&Bytes::from(bare), "org.apache.spark.version"),
    );
    let schema = schema_of(&other);
    for i in 0..4 {
        let one = Arc::new(Schema::new(vec![schema.field(i).clone()]));
        let read = |mode| {
            let o = env.options(&[("int96RebaseMode", mode)]);
            env.scan(&other, &ScanRequest::all(Arc::clone(&one)), &o)
                .map_err(|e| class(&e))
        };
        assert_eq!(
            stored(read("CORRECTED").unwrap()[0].column(0)),
            values,
            "{one}"
        );
        assert_eq!(
            read("EXCEPTION").unwrap_err(),
            ErrorClass::InconsistentBehaviorCrossVersionReadAncientDatetime,
            "{one}"
        );
        assert_eq!(
            read("LEGACY").unwrap_err(),
            ErrorClass::KrishivUnsupportedFeature,
            "{one}"
        );
    }
}

#[test]
fn int96_files_have_the_footer_marks_of_spark() {
    const KEYS: [&str; 3] = [
        "org.apache.spark.legacyDateTime",
        "org.apache.spark.legacyINT96",
        "org.apache.spark.timeZone",
    ];
    let mut session = krishiv_common::config::Config::new();
    session
        .set("spark.sql.session.timeZone", "America/Los_Angeles")
        .unwrap();
    let marks = |kv: &[(&str, &str)]| {
        let file = write(&[ids(2)], &options_with(kv, &session)).unwrap();
        KEYS.map(|k| footer_value(&file, k))
    };
    let (mark, zone) = (Some(String::new()), Some("America/Los_Angeles".to_owned()));
    assert_eq!(marks(&[]), [None, None, None]);
    // Whether or not the file has INT96 columns, as Spark.
    assert_eq!(
        marks(&[("int96RebaseModeInWrite", "LEGACY")]),
        [None, mark.clone(), zone.clone()]
    );
    assert_eq!(
        marks(&[("datetimeRebaseModeInWrite", "LEGACY")]),
        [mark, None, zone]
    );
}

#[test]
fn other_columns_of_an_int96_file_follow_the_datetime_mode() {
    let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![-141_428]));
    let old = RecordBatch::try_new(schema, vec![d]).unwrap();
    let ts = instants(&[Some(0)]);
    let both = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            old.schema().field(0).clone(),
            ts.schema().field(0).clone(),
        ])),
        vec![Arc::clone(old.column(0)), Arc::clone(ts.column(0))],
    )
    .unwrap();
    let o = |int96, datetime| {
        options(&[
            ("outputTimestampType", "INT96"),
            ("int96RebaseModeInWrite", int96),
            ("datetimeRebaseModeInWrite", datetime),
        ])
    };
    assert!(write(std::slice::from_ref(&both), &o("EXCEPTION", "CORRECTED")).is_ok());
    let e = write(&[both], &o("CORRECTED", "EXCEPTION")).unwrap_err();
    assert!(e.to_string().contains("datetimeRebaseModeInWrite"), "{e}");
}

/// Just before 1900-01-01T00:00:00Z, and that instant.
const ANCIENT: i64 = -2_208_988_800_000_001;
const SWITCH: i64 = -2_208_988_800_000_000;

#[test]
fn ancient_values_follow_the_write_rebase_mode() {
    let o = options(&[("datetimeRebaseModeInWrite", "exception")]);
    let e = write(&[temporal(&[Some(ANCIENT)])], &o).unwrap_err();
    assert_eq!(
        class(&e),
        ErrorClass::InconsistentBehaviorCrossVersionWriteAncientDatetime
    );
    assert!(e.to_string().contains("datetimeRebaseModeInWrite"), "{e}");
    assert!(write(&[temporal(&[Some(SWITCH)])], &o).is_ok());
    // Dates: before 1582-10-15.
    let dates = |d: i32| {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Date32Array::from(vec![d]))]).unwrap()
    };
    assert!(write(&[dates(-141_428)], &o).is_err());
    assert!(write(&[dates(-141_427)], &o).is_ok());
    // timestamp_ntz is never rebased.
    let schema = Arc::new(Schema::new(vec![Field::new(
        "t",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    )]));
    let ntz: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![ANCIENT]));
    let ntz = RecordBatch::try_new(schema, vec![ntz]).unwrap();
    assert!(write(&[ntz], &o).is_ok());
    // LEGACY: the file is marked; values that would be rebased are refused.
    let legacy = options(&[("datetimeRebaseModeInWrite", "LEGACY")]);
    let marked = |file: Bytes| {
        let reader = SerializedFileReader::new(file).unwrap();
        let kv = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap();
        kv.iter()
            .any(|e| e.key == "org.apache.spark.legacyDateTime")
    };
    assert!(marked(
        write(&[temporal(&[Some(SWITCH)])], &legacy).unwrap()
    ));
    let e = write(&[temporal(&[Some(ANCIENT)])], &legacy).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivUnsupportedFeature);
    // LEGACY marks every file, as Spark, even without dates or timestamps.
    assert!(marked(write(&[ids(2)], &legacy).unwrap()));
}

#[test]
fn only_values_a_reader_sees_are_checked_for_the_calendar() {
    let o = options(&[("datetimeRebaseModeInWrite", "EXCEPTION")]);
    // A slice of a list column whose other rows are ancient.
    let batch = temporal(&[Some(ANCIENT), Some(0), Some(1)]);
    let tail = batch.project(&[2]).unwrap().slice(1, 2);
    assert!(write(&[tail], &o).is_ok());
    // A struct field holding an ancient value under a null struct.
    let ts_type = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
    let values = TimestampMicrosecondArray::from(vec![Some(ANCIENT), Some(0)]).with_timezone(UTC);
    let st = StructArray::new(
        Fields::from(vec![Field::new("t", ts_type, true)]),
        vec![Arc::new(values)],
        Some(NullBuffer::from(vec![false, true])),
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "st",
        st.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(st)]).unwrap();
    assert!(write(&[batch], &o).is_ok());
}

#[test]
fn page_indexes_are_always_written() {
    let batch = temporal(&[Some(1), None, Some(3)]);
    for kv in [
        vec![],
        vec![("parquet.writer.version", "v2"), ("compression", "zstd")],
    ] {
        let file = write(std::slice::from_ref(&batch), &options(&kv)).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap();
        let md = builder.metadata();
        let leaves = md.file_metadata().schema_descr().num_columns();
        let index = md.page_index_for_row_group(0);
        for leaf in 0..leaves {
            assert!(index.column_index(leaf).is_some(), "column index of {leaf}");
            assert!(index.offset_index(leaf).is_some(), "offset index of {leaf}");
        }
        for c in md.row_group(0).columns() {
            assert!(c.column_index_offset().is_some(), "{:?}", c.column_path());
            assert!(c.offset_index_offset().is_some(), "{:?}", c.column_path());
        }
    }
}

#[test]
fn the_footer_reads_as_a_spark_4_file() {
    let file = write(&[ids(3)], &options(&[])).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let fm = reader.metadata().file_metadata();
    let kv = fm.key_value_metadata().unwrap();
    let get = |k: &str| kv.iter().find(|e| e.key == k).and_then(|e| e.value.clone());
    assert_eq!(get("org.apache.spark.version").as_deref(), Some("4.2.0"));
    assert!(get("ARROW:schema").is_some(), "the Arrow schema is kept");
    assert!(
        fm.created_by().unwrap().starts_with("krishiv version "),
        "{:?}",
        fm.created_by()
    );
    // Readers take ancient values as stored even in EXCEPTION mode.
    let calendars = crate::parquet::calendar::calendars(fm.key_value_metadata());
    assert_eq!(
        calendars.datetime,
        crate::parquet::calendar::Calendar::Proleptic
    );
}

#[test]
fn row_groups_pages_dictionary_and_version_follow_the_options() {
    let batch = ids(20_000);
    let first_page = |file: Bytes| {
        let reader = SerializedFileReader::new(file).unwrap();
        let mut pages = reader
            .get_row_group(0)
            .unwrap()
            .get_column_page_reader(0)
            .unwrap();
        pages.get_next_page().unwrap().unwrap()
    };
    // Plain-encoded rows: a 16 KiB block holds a few thousand of them.
    let o = options(&[
        ("parquet.block.size", "16384"),
        ("parquet.page.size", "4096"),
        ("parquet.enable.dictionary", "false"),
    ]);
    let file = write(std::slice::from_ref(&batch), &o).unwrap();
    let reader = SerializedFileReader::new(file.clone()).unwrap();
    let md = reader.metadata();
    assert!(
        md.num_row_groups() > 3,
        "{} row groups",
        md.num_row_groups()
    );
    for rg in md.row_groups() {
        // A row group may overshoot by the rows of one estimate, not more.
        assert!(rg.compressed_size() < 3 * 16384, "{}", rg.compressed_size());
        for c in rg.columns() {
            assert!(
                !c.encodings()
                    .any(|e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY)),
                "dictionary used"
            );
        }
    }
    assert!(matches!(first_page(file.clone()), Page::DataPage { .. }));
    let back = read(&file);
    assert_eq!(
        arrow_select::concat::concat_batches(&batch.schema(), &back).unwrap(),
        batch
    );
    // Data page v2.
    let o = options(&[("parquet.writer.version", "PARQUET_2_0")]);
    let page = first_page(write(std::slice::from_ref(&batch), &o).unwrap());
    assert!(
        matches!(page, Page::DictionaryPage { .. }),
        "{:?}",
        page.page_type()
    );
    let o = options(&[
        ("parquet.writer.version", "v2"),
        ("parquet.enable.dictionary", "false"),
    ]);
    let page = first_page(write(std::slice::from_ref(&batch), &o).unwrap());
    assert!(
        matches!(page, Page::DataPageV2 { .. }),
        "{:?}",
        page.page_type()
    );
    // Defaults: one row group, dictionary pages, data page v1.
    let file = write(&[batch], &options(&[])).unwrap();
    assert_eq!(
        SerializedFileReader::new(file.clone())
            .unwrap()
            .metadata()
            .num_row_groups(),
        1
    );
    assert!(matches!(first_page(file), Page::DictionaryPage { .. }));
}

#[test]
fn the_open_row_group_counts_toward_the_written_size() {
    let schema = ids(1).schema();
    let mut enc = encoder(&schema, &options(&[])).unwrap();
    let before = enc.written_bytes();
    enc.write(&ids(10_000)).unwrap();
    assert!(
        enc.written_bytes() > before + 10_000,
        "{}",
        enc.written_bytes()
    );
    assert!(enc.buffered_bytes() > 0);
    // Flushing ends the row group: its bytes are ready to take.
    enc.flush().unwrap();
    let taken = enc.take_bytes().unwrap();
    assert!(taken.len() > 4);
    assert!(enc.take_bytes().is_none());
}

#[test]
fn an_encoder_failure_is_a_write_failure() {
    let schema = ids(1).schema();
    let mut enc = encoder(&schema, &options(&[])).unwrap();
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    let e = enc.write(&other).unwrap_err();
    assert!(e.to_string().starts_with("cannot write"), "{e}");
    assert_eq!(
        class(&e.into_error("memory://t/f.parquet")),
        ErrorClass::TaskWriteFailed
    );
}

#[test]
fn a_string_column_stored_as_binary_is_refused() {
    let tag = std::collections::HashMap::from([(
        krishiv_types::arrow::SPARK_TYPE_METADATA_KEY.to_owned(),
        "string".to_owned(),
    )]);
    let s = Field::new("s", DataType::BinaryView, true).with_metadata(tag);
    let nested = Field::new("st", DataType::Struct(Fields::from(vec![s.clone()])), true);
    for f in [s, nested] {
        let schema = Arc::new(Schema::new(vec![f]));
        let e = encoder(&schema, &options(&[])).err().unwrap();
        assert_eq!(class(&e), ErrorClass::KrishivUnsupportedFeature);
    }
    // Plain binary is binary.
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b",
        DataType::BinaryView,
        true,
    )]));
    assert!(encoder(&schema, &options(&[])).is_ok());
}

#[test]
fn wide_rows_cannot_overshoot_the_block_size() {
    // 64 rows of 64 KiB in one batch; the block holds about 4 of them.
    let blob: Vec<Vec<u8>> = (0..64_u32)
        .map(|i| {
            (0..65_536_u32)
                .map(|k| {
                    (k ^ i.wrapping_mul(7919))
                        .wrapping_mul(2_654_435_761)
                        .to_le_bytes()[3]
                })
                .collect()
        })
        .collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b",
        DataType::BinaryView,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(arrow_array::BinaryViewArray::from_iter_values(
            blob.iter().map(Vec::as_slice),
        ))],
    )
    .unwrap();
    let o = options(&[("parquet.block.size", "262144"), ("compression", "none")]);
    let file = write(&[batch], &o).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let md = reader.metadata();
    assert!(
        md.num_row_groups() >= 8,
        "{} row groups",
        md.num_row_groups()
    );
    for rg in md.row_groups() {
        assert!(
            rg.compressed_size() < 2 * 262_144,
            "{}",
            rg.compressed_size()
        );
    }
}

#[test]
fn collated_columns_write_the_spark_row_metadata() {
    use krishiv_types::{Collation, DataType as Spark};
    let footer = |schema: Schema| {
        let schema = Arc::new(schema);
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let file = write(&[batch], &options(&[])).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .cloned()
            .unwrap_or_default()
    };
    let key = "org.apache.spark.sql.parquet.row.metadata";
    // Every file carries the key; only a collated leaf puts `__COLLATIONS` in it.
    let plain = footer(Schema::new(vec![Field::new("a", DataType::Utf8View, true)]));
    let plain_json = plain.iter().find(|e| e.key == key).unwrap().value.clone();
    assert!(!plain_json.unwrap().contains("__COLLATIONS"));
    let lcase = Spark::collated_string(Collation::parse("UTF8_LCASE").unwrap());
    let kv = footer(Schema::new(vec![lcase.to_arrow_field("a", true)]));
    let json = kv
        .iter()
        .find(|e| e.key == key)
        .unwrap()
        .value
        .clone()
        .unwrap();
    assert!(
        json.contains(r#""__COLLATIONS":{"a":"spark.UTF8_LCASE"}"#),
        "{json}"
    );
}

/// A UDT column writes the UDT in Spark's row metadata, as Spark 4.2.0 does (`tests/spark-golden/udt`): its class
/// names and storage type, and a collation under it inline (no `__COLLATIONS`).
#[test]
fn a_udt_column_writes_the_udt_in_the_spark_row_metadata() {
    use krishiv_types::{Collation, DataType as Spark, UdtType};
    let key = "org.apache.spark.sql.parquet.row.metadata";
    let footer = |field: Field| {
        let schema = Arc::new(Schema::new(vec![field]));
        let file = write(&[RecordBatch::new_empty(schema)], &options(&[])).unwrap();
        SerializedFileReader::new(file)
            .unwrap()
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| kv.iter().find(|e| e.key == key))
            .and_then(|e| e.value.clone())
            .unwrap()
    };
    let storage = Spark::Array(Arc::new(krishiv_types::ArrayType::new(
        Spark::Double,
        false,
    )));
    let point = Spark::Udt(Arc::new(UdtType::jvm(
        storage,
        "org.apache.spark.sql.test.ExamplePointUDT".to_owned(),
        Some("pyspark.testing.objects.ExamplePointUDT".to_owned()),
    )));
    assert_eq!(
        footer(point.to_arrow_field("p", true)),
        r#"{"type":"struct","fields":[{"name":"p","type":{"type":"udt","class":"org.apache.spark.sql.test.ExamplePointUDT","pyClass":"pyspark.testing.objects.ExamplePointUDT","sqlType":{"type":"array","elementType":"double","containsNull":false}},"nullable":true,"metadata":{}}]}"#
    );
    let text = Spark::Udt(Arc::new(UdtType::python(
        Spark::collated_string(Collation::parse("UTF8_LCASE").unwrap()),
        "__main__.LUDT".to_owned(),
        "gAWV".to_owned(),
    )));
    assert_eq!(
        footer(text.to_arrow_field("p", true)),
        r#"{"type":"struct","fields":[{"name":"p","type":{"type":"udt","pyClass":"__main__.LUDT","serializedClass":"gAWV","sqlType":"string collate UTF8_LCASE"},"nullable":true,"metadata":{}}]}"#
    );
}

/// UAT-EM-10: PyIceberg cannot merge a file whose embedded Arrow schema says `string_view` with its own
/// `string` files. A reader that trusts that schema (arrow-rs's here) sees no view type, at any depth.
#[test]
fn the_embedded_arrow_schema_names_no_view_types() {
    let s: ArrayRef = Arc::new(StringViewArray::from(vec!["a"]));
    let b: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([b"b"]));
    let nested: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("s", DataType::Utf8View, true),
                Field::new("b", DataType::BinaryView, true),
            ]),
            vec![Arc::clone(&s), Arc::clone(&b)],
            None,
        )
        .expect("struct"),
    );
    let instant: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC"));
    let columns = [("s", s), ("b", b), ("n", nested), ("t", instant)];
    for stored in ["TIMESTAMP_MICROS", "INT96"] {
        let batch = RecordBatch::try_from_iter(columns.clone()).expect("batch");
        let file = write(&[batch], &options(&[("outputTimestampType", stored)])).expect("write");
        let out = read(&file);
        assert_eq!(out[0].column(0).data_type(), &DataType::Utf8);
        assert_eq!(out[0].column(1).data_type(), &DataType::Binary);
        assert_eq!(
            out[0].column(2).data_type(),
            &DataType::Struct(Fields::from(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("b", DataType::Binary, true),
            ]))
        );
    }
}
