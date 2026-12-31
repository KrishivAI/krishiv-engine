// SPDX-License-Identifier: Apache-2.0
//! The sample that picks a file's shredding schema is cut as Spark cuts it.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use krishiv_kernels::variant::VariantColumnBuilder;

use super::{ICEBERG_ROWS, SAMPLE_ROWS, Shredding, Step, row_bytes};
use crate::FileFormat as _;
use crate::parquet::ParquetFormat;

/// `{<name>: 5}` as a variant: its metadata and value bytes.
fn object(name: u8) -> ([u8; 5], [u8; 7]) {
    (
        [0x01, 0x01, 0x00, 0x01, name],
        [0x02, 0x01, 0x00, 0x00, 0x02, 0x0C, 5],
    )
}

/// One batch of `fields.len()` rows; row `i` holds the object `{fields[i]: 5}`.
fn batch(fields: &[u8]) -> RecordBatch {
    let mut column = VariantColumnBuilder::with_capacity(fields.len());
    for f in fields {
        let (m, v) = object(*f);
        column.append(&m, &v);
    }
    let column = column.finish().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        column.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![column]).unwrap()
}

fn shredding(batch: &RecordBatch) -> Shredding {
    let options = ParquetFormat
        .options()
        .parse(
            &std::iter::empty().collect(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0;
    Shredding::new(&batch.schema(), &options).unwrap().unwrap()
}

/// The file's layout after `batch` is pushed: the Debug text of its schema and
/// the rows written with it.
fn started(s: &mut Shredding, batch: &RecordBatch) -> (String, usize) {
    match s.push(batch).unwrap() {
        Step::Start(schema, written) => (
            format!("{schema:?}"),
            written.iter().map(RecordBatch::num_rows).sum(),
        ),
        Step::Held => panic!("the sample is still open"),
        Step::Write(_) => panic!("the sample was closed before"),
    }
}

#[test]
fn a_row_is_sized_by_its_data_not_by_the_buffers_it_sits_in() {
    let big = batch(&[b'a'; 1000]);
    let one = row_bytes(&big, 0);
    assert_eq!(one, row_bytes(&big.slice(500, 10), 0));
    // Spark's UnsafeRow: bitset + slot + pad(4 + 5 metadata + 7 value)
    assert_eq!(one, 8 + 8 + 16);
}

#[test]
fn the_row_that_crosses_the_size_limit_ends_the_sample() {
    // Rows 0 and 1 hold `a`, rows 2..10 hold `z`. With room for two rows the
    // third crosses the limit, so the rest of the batch is not sampled.
    let rows = *b"aazzzzzzzz";
    let b = batch(&rows);
    let two = row_bytes(&b, 0) * 2;

    let mut cut = shredding(&b);
    cut.sample_bytes = two - 1;
    let (schema, written) = started(&mut cut, &b);
    assert_eq!(written, 10, "the rows past the sample are still written");
    assert!(schema.contains("\"a\""), "{schema}");
    assert!(!schema.contains("\"z\""), "{schema}");

    let mut whole = shredding(&b);
    whole.sample_bytes = usize::MAX;
    assert!(whole.push(&b).unwrap().is_held());
    let Step::Start(schema, _) = whole.start(&b.schema()).unwrap().unwrap() else {
        panic!("a sample ends at the close");
    };
    assert!(format!("{schema:?}").contains("\"z\""));
}

#[test]
fn the_sample_ends_at_4096_rows_inside_a_batch() {
    let mut rows = vec![b'a'; SAMPLE_ROWS];
    rows.extend([b'z'; 100]);
    let b = batch(&rows);
    let mut s = shredding(&b);
    let (schema, written) = started(&mut s, &b);
    assert_eq!(written, SAMPLE_ROWS + 100);
    assert!(
        !schema.contains("\"z\""),
        "rows past the 4,096th are not sampled"
    );
}

/// A one-column batch of `a`.
fn one(a: arrow_array::ArrayRef) -> RecordBatch {
    let f = Field::new("c", a.data_type().clone(), true);
    RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![a]).unwrap()
}

/// The sizes Spark's `UnsafeRow` gives booleans, decimals and arrays of them
/// (`GenerateUnsafeProjection`): a boolean element takes 1 byte, a decimal of
/// 18 digits or fewer a long slot, a larger one 16 bytes after its slot, and
/// a null decimal(38) field still takes its 16 bytes (a null array element
/// takes none).
#[test]
fn boolean_and_decimal_values_are_sized_as_spark_sizes_them() {
    use arrow_array::builder::{BooleanBuilder, Decimal128Builder, ListBuilder};
    use arrow_array::{ArrayRef, Decimal128Array};
    use arrow_schema::DataType;

    let dec = |p, v: Vec<Option<i128>>| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(v)
                .with_precision_and_scale(p, 0)
                .unwrap(),
        )
    };
    // bitset 8 + slot 8 (+ 16 for a decimal above 18 digits)
    assert_eq!(row_bytes(&one(dec(38, vec![Some(1)])), 0), 32);
    assert_eq!(row_bytes(&one(dec(38, vec![None])), 0), 32);
    assert_eq!(row_bytes(&one(dec(10, vec![Some(1)])), 0), 16);
    assert_eq!(row_bytes(&one(dec(10, vec![None])), 0), 16);

    let mut b = ListBuilder::new(BooleanBuilder::new());
    b.values().append_value(true);
    b.values().append_value(false);
    b.values().append_value(true);
    b.append(true);
    // 8 + 8 + (8 count + 8 bitset + pad(3))
    assert_eq!(row_bytes(&one(Arc::new(b.finish())), 0), 40);

    let list = |p: u8, nulls: bool| -> usize {
        let t = DataType::Decimal128(p, 0);
        let mut b = ListBuilder::new(Decimal128Builder::new().with_data_type(t));
        b.values().append_value(1);
        if nulls {
            b.values().append_null();
        } else {
            b.values().append_value(2);
        }
        b.append(true);
        row_bytes(&one(Arc::new(b.finish())), 0)
    };
    assert_eq!(list(10, false), 48);
    assert_eq!(list(38, false), 80);
    // a null element adds nothing to its 8-byte slot or its 16 bytes
    assert_eq!(list(38, true), 80 - 16);
}

/// Spark's `UnsafeMapData`: the key array's size in 8 bytes, then the array of the
/// keys and that of the values.
#[test]
fn a_map_is_sized_as_spark_sizes_it() {
    use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};

    let mut b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    b.keys().append_value("a");
    b.values().append_value(1);
    b.keys().append_value("123456789");
    b.values().append_null();
    b.append(true).unwrap();
    b.append(true).unwrap();
    b.append(false).unwrap();
    let maps = one(Arc::new(b.finish()));
    // keys: count 8 + bitset 8 + slots 16 + pad(1) + pad(9); values: 8 + 8 + pad(2 * 4)
    assert_eq!(row_bytes(&maps, 0), 16 + 8 + 56 + 24);
    // an empty map holds two counts
    assert_eq!(row_bytes(&maps, 1), 16 + 8 + 8 + 8);
    assert_eq!(row_bytes(&maps, 2), 16);
}

/// Iceberg's `fixed(n)` counts as the binary value it is to Spark, at the top level and in a map.
/// Its nulls count too: the array holds their bytes.
#[test]
fn a_fixed_size_binary_is_sized_by_its_length() {
    use arrow_array::builder::{FixedSizeBinaryBuilder, Int32Builder, MapBuilder};

    let mut b = FixedSizeBinaryBuilder::new(1001);
    b.append_value([7; 1001]).unwrap();
    b.append_null();
    let values = one(Arc::new(b.finish()));
    // bitset 8 + slot 8 + pad(1001)
    assert_eq!(row_bytes(&values, 0), 16 + 1008);
    assert_eq!(row_bytes(&values, 1), 16 + 1008);

    let mut b = MapBuilder::new(None, Int32Builder::new(), FixedSizeBinaryBuilder::new(1001));
    b.keys().append_values(&[1, 2], &[true, true]);
    b.values().append_value([7; 1001]).unwrap();
    b.values().append_null();
    b.append(true).unwrap();
    // keys: 8 + 8 + pad(2 * 4); values: 8 + 8 + slots 16 + pad(1001) for each
    assert_eq!(
        row_bytes(&one(Arc::new(b.finish())), 0),
        16 + 8 + 24 + 32 + 2 * 1008
    );
}

/// A null struct holds the bytes of its fixed-size children.
#[test]
fn a_null_struct_is_sized_by_its_fixed_size_children() {
    use arrow_array::{Array as _, FixedSizeBinaryArray, Int64Array, StructArray};

    let fixed = FixedSizeBinaryArray::try_from(vec![&[7_u8; 1001][..]]).unwrap();
    let fields = vec![
        Field::new("f", fixed.data_type().clone(), true),
        Field::new("n", arrow_schema::DataType::Int64, true),
    ];
    let s = StructArray::new(
        fields.into(),
        vec![Arc::new(fixed), Arc::new(Int64Array::from(vec![1]))],
        Some(vec![false].into()),
    );
    assert_eq!(row_bytes(&one(Arc::new(s)), 0), 16 + 1008);
}

/// The other list carriers count as a list, a null of a fixed-size one as the values it holds.
#[test]
fn every_list_is_sized() {
    use arrow_array::builder::{FixedSizeListBuilder, Int64Builder, LargeListBuilder};

    let mut b = LargeListBuilder::new(Int64Builder::new());
    b.append_value([Some(1), Some(2)]);
    assert_eq!(row_bytes(&one(Arc::new(b.finish())), 0), 16 + 8 + 8 + 16);

    let mut b = FixedSizeListBuilder::new(Int64Builder::new(), 2);
    b.values().append_slice(&[1, 2]);
    b.append(true);
    b.values().append_nulls(2);
    b.append(false);
    let lists = one(Arc::new(b.finish()));
    assert_eq!(row_bytes(&lists, 0), 16 + 8 + 8 + 16);
    assert_eq!(row_bytes(&lists, 1), 16 + 16);
}

/// Iceberg's sample is counted in rows, and ends at the byte limit too.
#[test]
fn an_iceberg_sample_ends_at_the_size_limit() {
    let variants = batch(&[b'a'; 100]);
    // 100 views of one MiB: counted per row, held once.
    let big = "x".repeat(1 << 20);
    let one = arrow_array::StringViewArray::from(vec![big.as_str()]);
    let text = arrow_select::take::take(&one, &arrow_array::UInt32Array::from(vec![0; 100]), None)
        .unwrap();
    let fields = vec![
        variants.schema().field(0).clone(),
        Field::new("t", text.data_type().clone(), false),
    ];
    let columns = vec![Arc::clone(variants.column(0)), text];
    let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let options = ParquetFormat
        .options()
        .parse(
            &std::iter::once((
                ICEBERG_ROWS.to_owned(),
                krishiv_common::secret::OptionValue::from_user(ICEBERG_ROWS, "1000000".to_owned()),
            ))
            .collect(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0;
    let mut s = Shredding::new(&b.schema(), &options).unwrap().unwrap();
    assert_eq!(started(&mut s, &b).1, 100);
}
