// SPDX-License-Identifier: Apache-2.0
//! Shredding-schema inference against the schemas Spark 4.1.0, 4.2.0 and
//! 4.3.0 wrote for the same rows, and the shredded columns against the
//! files 4.2.0 wrote (`tests/scripts/variant_shredding_inference.scala`).

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_kernels::variant::{
    Inference, Rules, ShreddedType, VariantColumn, VariantColumnBuilder, shred,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::ParquetFormat;
use crate::FileFormat as _;

/// Spark samples a file's first rows.
const SAMPLE_ROWS: usize = 4096;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/parquet/variant-shredding-inference")
}

/// The variant column of a fixture as arrow-rs decodes it (a plain struct).
fn stored(path: &str) -> ArrayRef {
    let file = File::open(fixtures().join(path)).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let batches: Vec<_> = builder.build().unwrap().map(Result::unwrap).collect();
    let columns: Vec<&dyn Array> = batches.iter().map(|b| b.column(0).as_ref()).collect();
    arrow_select::concat::concat(&columns).unwrap()
}

/// `a` with view and offset binary and string carriers made one, so that
/// columns from different writers compare by value.
fn assert_same(case: &str, path: &str, spark: &dyn Array, ours: &dyn Array) {
    assert_eq!(spark.len(), ours.len(), "{case}: {path} length");
    for i in 0..spark.len() {
        assert_eq!(
            spark.is_null(i),
            ours.is_null(i),
            "{case}: {path}[{i}] null"
        );
    }
    match ours.data_type() {
        DataType::Struct(fields) => {
            let (s, o) = (spark.as_struct(), ours.as_struct());
            assert_eq!(s.num_columns(), o.num_columns(), "{case}: {path} fields");
            for f in fields {
                let path = format!("{path}.{}", f.name());
                let theirs = s
                    .column_by_name(f.name())
                    .unwrap_or_else(|| panic!("{case}: Spark has no {path}"));
                let mine = o.column_by_name(f.name()).unwrap();
                // A child of a NULL struct holds nothing.
                let mask = BooleanArray::from_iter((0..o.len()).map(|i| Some(!o.is_null(i))));
                let theirs = arrow_select::filter::filter(theirs, &mask).unwrap();
                let mine = arrow_select::filter::filter(mine, &mask).unwrap();
                assert_same(case, &path, &theirs, &mine);
            }
        }
        DataType::List(_) => {
            let (s, o) = (spark.as_list::<i32>(), ours.as_list::<i32>());
            for i in (0..o.len()).filter(|i| !o.is_null(*i)) {
                assert_same(case, &format!("{path}[{i}]"), &s.value(i), &o.value(i));
            }
        }
        _ => {
            for i in (0..ours.len()).filter(|i| !ours.is_null(*i)) {
                assert_eq!(leaf(spark, i), leaf(ours, i), "{case}: {path}[{i}]");
            }
        }
    }
}

/// Value `i` of a leaf column, whichever carrier holds bytes and text.
fn leaf(a: &dyn Array, i: usize) -> String {
    match a.data_type() {
        DataType::Binary => format!("{:?}", a.as_binary::<i32>().value(i)),
        DataType::BinaryView => format!("{:?}", a.as_binary_view().value(i)),
        DataType::Utf8 => format!("{:?}", a.as_string::<i32>().value(i)),
        DataType::Utf8View => format!("{:?}", a.as_string_view().value(i)),
        _ => format!("{:?}", a.slice(i, 1)),
    }
}

fn inferred(case: &str, inference: &Inference) -> ShreddedType {
    let file = File::open(fixtures().join(format!("inputs/{case}.parquet"))).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let mut columns = Vec::new();
    let mut left = SAMPLE_ROWS;
    for batch in builder.build().unwrap() {
        let batch = batch.unwrap();
        let take = left.min(batch.num_rows());
        left -= take;
        columns.push(VariantColumn::new(batch.column(0).slice(0, take).as_ref()).unwrap());
    }
    let values: Vec<_> = columns
        .iter()
        .flat_map(|c| (0..c.len()).filter_map(|i| c.get(i).unwrap()))
        .collect();
    let schemas = inference.infer([values]).unwrap();
    schemas.into_iter().next().unwrap()
}

fn check(version: &str, rules: Rules) {
    let expected =
        std::fs::read_to_string(fixtures().join(format!("expected-{version}.txt"))).unwrap();
    let mut wrong = Vec::new();
    let mut cases = 0;
    for line in expected.lines() {
        let [case, confs, schema] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("a golden line with other than three fields: {line}");
        };
        let conf = |name: &str, default: i64| {
            confs
                .split(',')
                .find_map(|kv| kv.strip_prefix(name)?.strip_prefix('='))
                .map_or(default, |v| v.parse().unwrap())
        };
        let inference = Inference {
            rules,
            max_width: conf("maxSchemaWidth", 300),
            max_depth: conf("maxSchemaDepth", 50),
        };
        let inferred = inferred(case, &inference);
        let got = inferred.to_string();
        if version == "4.2.0" && got == schema {
            let input = VariantColumn::new(&stored(&format!("inputs/{case}.parquet"))).unwrap();
            let ours = shred(&input, &inferred).unwrap();
            let spark = stored(&format!("spark-4.2.0/{case}.parquet"));
            assert_same(case, "v", &spark, &ours);
        }
        if got != schema {
            wrong.push(format!("{case}: Spark {schema}\n    Krishiv {got}"));
        }
        cases += 1;
    }
    assert!(cases >= 70, "only {cases} cases in the {version} golden");
    assert!(wrong.is_empty(), "{version}:\n{}", wrong.join("\n"));
}

#[test]
fn infers_as_spark_4_1() {
    check("4.1.0", Rules::Fold);
}

#[test]
fn infers_as_spark_4_2() {
    check("4.2.0", Rules::Fold);
}

#[test]
fn infers_as_spark_4_3() {
    check("4.3.0", Rules::Tree);
}

/// `case`'s rows written by Krishiv's Parquet encoder, with the golden
/// line's `confs`.
fn written(case: &str, confs: &str) -> Vec<u8> {
    let input = VariantColumn::new(&stored(&format!("inputs/{case}.parquet"))).unwrap();
    let mut column = VariantColumnBuilder::with_capacity(input.len());
    for i in 0..input.len() {
        match input.raw(i) {
            Some((metadata, value)) => column.append(metadata, value),
            None => column.append_null(),
        }
    }
    let column = column.finish().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        column.data_type().clone(),
        true,
    )]));
    let user = confs
        .split(',')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| {
            let key = format!("spark.sql.variant.shredding.{k}");
            let value = krishiv_common::secret::OptionValue::from_user(&key, v.to_owned());
            (key, value)
        })
        .collect();
    let options = ParquetFormat
        .options()
        .parse(&user, &krishiv_common::config::Config::new())
        .unwrap()
        .0;
    let mut encoder = ParquetFormat::encoder_with(&schema, &options, |p| p).unwrap();
    encoder
        .write(&RecordBatch::try_new(schema, vec![column]).unwrap())
        .unwrap();
    let mut file = Vec::new();
    while let Some(bytes) = encoder.take_bytes() {
        file.extend_from_slice(&bytes);
    }
    file.extend_from_slice(&encoder.finish().unwrap().tail);
    file
}

/// The files `tests/scripts/variant_shredding_readback.scala` has Spark read.
#[test]
#[ignore = "writes files for a Spark run into $KRISHIV_SHREDDED_OUT"]
fn write_shredded_files_for_spark() {
    let out = PathBuf::from(std::env::var("KRISHIV_SHREDDED_OUT").unwrap());
    let expected = std::fs::read_to_string(fixtures().join("expected-4.2.0.txt")).unwrap();
    for line in expected.lines() {
        let mut fields = line.split('\t');
        let (case, confs) = (fields.next().unwrap(), fields.next().unwrap());
        std::fs::write(out.join(format!("{case}.parquet")), written(case, confs)).unwrap();
    }
}

/// `spark.sql.variant.forceShreddingSchemaForTest` against Spark's footers
/// and error conditions (`tests/scripts/variant_shredding_forced.scala`).
fn check_forced(version: &str) {
    let golden = std::fs::read_to_string(fixtures().join(format!("forced-{version}.txt"))).unwrap();
    let mut cases = 0;
    for line in golden.lines() {
        let [case, ddl, confs, expected] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("a golden line with other than four fields: {line}");
        };
        let user = confs
            .split(',')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| {
                let key = match k {
                    "enabled" => "spark.sql.variant.writeShredding.enabled".to_owned(),
                    k => format!("spark.sql.variant.{k}"),
                };
                (key, v.to_owned())
            })
            .chain([(
                "spark.sql.variant.forceShreddingSchemaForTest".to_owned(),
                ddl.to_owned(),
            )])
            .map(|(k, v)| {
                let value = krishiv_common::secret::OptionValue::from_user(&k, v);
                (k, value)
            })
            .collect();
        let options = ParquetFormat
            .options()
            .parse(&user, &krishiv_common::config::Config::new())
            .unwrap()
            .0;
        let mut column = VariantColumnBuilder::with_capacity(1);
        column.append_null();
        let column = column.finish().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            column.data_type().clone(),
            true,
        )]));
        let got = match ParquetFormat::encoder_with(&schema, &options, |p| p) {
            Err(crate::error::FormatError::Other(e)) => format!("error:{}", e.error_class().name()),
            Err(e) => panic!("{case}: {e}"),
            Ok(mut encoder) => {
                encoder
                    .write(&RecordBatch::try_new(schema, vec![column]).unwrap())
                    .unwrap();
                let mut file = Vec::new();
                while let Some(bytes) = encoder.take_bytes() {
                    file.extend_from_slice(&bytes);
                }
                file.extend_from_slice(&encoder.finish().unwrap().tail);
                let builder =
                    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file)).unwrap();
                footer_node(&builder.parquet_schema().root_schema().get_fields()[0])
            }
        };
        assert_eq!(got, expected, "{version} {case}: {ddl} ({confs})");
        cases += 1;
    }
    assert!(cases >= 30, "only {cases} cases in the {version} golden");
}

/// The shredding schema of a written variant group, as the golden script
/// renders Spark's.
fn footer_node(group: &parquet::schema::types::Type) -> String {
    use parquet::basic::{LogicalType, Type as Physical};
    let Some(t) = group
        .get_fields()
        .iter()
        .find(|f| f.name() == "typed_value")
    else {
        return "variant".to_owned();
    };
    let info = t.get_basic_info();
    if t.is_primitive() {
        let name = match (t.get_physical_type(), info.logical_type_ref()) {
            (_, Some(LogicalType::Decimal(d))) => {
                return format!("decimal({},{})", d.precision, d.scale);
            }
            (_, Some(LogicalType::Date)) => "date",
            (_, Some(LogicalType::Integer(i))) if i.bit_width == 8 => "tinyint",
            (_, Some(LogicalType::Integer(i))) if i.bit_width == 16 => "smallint",
            (Physical::INT32, _) => "int",
            (_, Some(LogicalType::Timestamp(ts))) => {
                if ts.is_adjusted_to_u_t_c {
                    "timestamp"
                } else {
                    "timestamp_ntz"
                }
            }
            (Physical::INT64, _) => "bigint",
            (Physical::BOOLEAN, _) => "boolean",
            (Physical::DOUBLE, _) => "double",
            (Physical::FLOAT, _) => "float",
            (_, Some(LogicalType::String)) => "string",
            _ => "binary",
        };
        return name.to_owned();
    }
    if matches!(info.logical_type_ref(), Some(LogicalType::List)) {
        let element = &t.get_fields()[0].get_fields()[0];
        return format!("[{}]", footer_node(element));
    }
    let fields: Vec<String> = t
        .get_fields()
        .iter()
        .map(|f| format!("{}: {}", f.name(), footer_node(f)))
        .collect();
    format!("{{{}}}", fields.join(", "))
}

#[test]
fn forced_schema_as_spark_4_1() {
    check_forced("4.1.0");
}

#[test]
fn forced_schema_as_spark_4_2() {
    check_forced("4.2.0");
}

#[test]
fn forced_schema_as_spark_4_3() {
    check_forced("4.3.0");
}
