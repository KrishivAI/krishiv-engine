// SPDX-License-Identifier: Apache-2.0
//! The casts, and what the mapper pushes to a file whose column has an older type.

use arrow_array::types::Int32Type;
use arrow_array::{
    Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;

use super::*;
use crate::request::{CmpOp, Collation};
use crate::{ColumnPath, FieldMapping, PushdownExpr, ScalarValue, ScanRequest, SchemaMapper};

fn one(name: &str, t: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, t, true)]))
}

/// The file column `array` read as `target` through the mapper.
fn read(array: ArrayRef, target: DataType) -> ArrayRef {
    // The names differ by case: the mapping folds it.
    let file = one("C", array.data_type().clone());
    let mut request = ScanRequest::all(one("c", target));
    request.mapping = FieldMapping::ByNameChangedTypes {
        case_sensitive: false,
    };
    let mapper = SchemaMapper::new(&request, Arc::clone(&file), "f").unwrap();
    let batch = RecordBatch::try_new(file, vec![array]).unwrap();
    Arc::clone(mapper.map_batch(&batch).unwrap().column(0))
}

fn strings(array: &ArrayRef) -> Vec<Option<&str>> {
    array.as_string::<i32>().iter().collect()
}

#[test]
fn numbers_read_as_the_text_java_prints() {
    let longs: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(1_705_311_000_000),
        Some(-3),
        None,
    ]));
    assert_eq!(
        strings(&read(Arc::clone(&longs), DataType::Utf8)),
        [Some("1705311000000"), Some("-3"), None]
    );
    let floats: ArrayRef = Arc::new(Float32Array::from(vec![
        Some(0.1),
        Some(1e10),
        Some(f32::NAN),
        None,
    ]));
    assert_eq!(
        strings(&read(floats, DataType::Utf8)),
        [Some("0.1"), Some("1.0E10"), Some("NaN"), None]
    );
    let doubles: ArrayRef = Arc::new(Float64Array::from(vec![1e-5, 100.0]));
    assert_eq!(
        strings(&read(doubles, DataType::Utf8)),
        [Some("1.0E-5"), Some("100.0")]
    );
    let view = read(longs, DataType::Utf8View);
    let want = StringViewArray::from(vec![Some("1705311000000"), Some("-3"), None]);
    assert_eq!(view.as_string_view(), &want);
}

#[test]
fn a_float_becomes_the_double_with_its_digits() {
    let floats: ArrayRef = Arc::new(Float32Array::from(vec![
        Some(0.1),
        Some(3.3),
        Some(16_777_216.0),
        Some(f32::NEG_INFINITY),
        None,
    ]));
    let want = Float64Array::from(vec![
        Some(0.1),
        Some(3.3),
        Some(16_777_216.0),
        Some(f64::NEG_INFINITY),
        None,
    ]);
    assert_eq!(
        read(floats, DataType::Float64).as_primitive::<Float64Type>(),
        &want
    );
}

#[test]
fn whole_numbers_round_to_the_nearest() {
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(16_777_217), None]));
    let want = Float32Array::from(vec![Some(16_777_216.0), None]);
    assert_eq!(
        read(ints, DataType::Float32).as_primitive::<Float32Type>(),
        &want
    );
    let longs: ArrayRef = Arc::new(Int64Array::from(vec![9_007_199_254_740_993]));
    let want = Float64Array::from(vec![9_007_199_254_740_992.0]);
    assert_eq!(
        read(longs, DataType::Float64).as_primitive::<Float64Type>(),
        &want
    );
}

/// The file's `9007199254740993` reads as `9007199254740992.0`: a filter compared with the stored
/// number would drop its row.
#[test]
fn no_filter_reaches_a_column_of_an_older_type() {
    let filter = |value: ScalarValue| PushdownExpr::Cmp {
        column: ColumnPath::new("c"),
        op: CmpOp::Eq,
        value,
        collation: Collation::default(),
    };
    let pushed = |table: DataType, file: DataType, value: ScalarValue| {
        let mut request = ScanRequest::all(one("c", table));
        request.mapping = FieldMapping::ByNameChangedTypes {
            case_sensitive: false,
        };
        let mapper = SchemaMapper::new(&request, one("c", file), "f").unwrap();
        mapper.map_predicate(&filter(value))
    };
    let double = ScalarValue::Float64(9_007_199_254_740_992.0);
    assert!(pushed(DataType::Float64, DataType::Int64, double).is_none());
    let tenth = ScalarValue::Float64(0.1);
    assert!(pushed(DataType::Float64, DataType::Float32, tenth).is_none());
    // A column that kept its type, or widened without a loss, is still filtered.
    let one = ScalarValue::Int64(1);
    assert_eq!(
        pushed(DataType::Int64, DataType::Int64, one.clone()),
        Some(filter(one.clone()))
    );
    assert_eq!(
        pushed(DataType::Int64, DataType::Int32, one),
        Some(filter(ScalarValue::Int32(1)))
    );
}

/// Only this mapping reads them, and only at the top level, as Spark with Hudi does.
#[test]
fn other_mappings_and_nested_fields_still_refuse() {
    let list = |t| DataType::List(Arc::new(Field::new("element", t, true)));
    let class = |mapping: FieldMapping, file: DataType, table: DataType| {
        let mut request = ScanRequest::all(one("c", table));
        request.mapping = mapping;
        let e = SchemaMapper::new(&request, one("c", file), "f").unwrap_err();
        e.error_class()
    };
    let refused = ErrorClass::FailedReadFileParquetColumnDataTypeMismatch;
    let (int, text) = (DataType::Int32, DataType::Utf8);
    let by_name = FieldMapping::default();
    assert_eq!(class(by_name, int.clone(), text.clone()), refused);
    let changed = FieldMapping::ByNameChangedTypes {
        case_sensitive: false,
    };
    assert_eq!(
        class(changed.clone(), list(int.clone()), list(text.clone())),
        refused
    );
    assert_eq!(class(changed, text, int), refused);
}

#[test]
fn columns_that_differ_in_case_are_found_when_the_table_says_so() {
    let schema = |names: &[&str]| -> SchemaRef {
        let fields = names.iter().map(|n| Field::new(*n, DataType::Int32, true));
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    };
    let read = |case_sensitive, names: &[&str], values: &[i32]| {
        let mut request = ScanRequest::all(schema(&["a", "A"]));
        request.mapping = FieldMapping::ByNameChangedTypes { case_sensitive };
        // The requests made from this one keep the rule.
        assert_eq!(request.names_case_sensitive(), case_sensitive);
        let file = schema(names);
        let mapper = SchemaMapper::new(&request, Arc::clone(&file), "f").ok()?;
        let arrays = values
            .iter()
            .map(|v| Arc::new(Int32Array::from(vec![*v])) as ArrayRef);
        let batch = RecordBatch::try_new(file, arrays.collect()).unwrap();
        // A decoder gives the columns the mapper asks for, in its order.
        let decoded = mapper.file_output_schema().fields().iter();
        let decoded = decoded.map(|f| batch.schema().index_of(f.name()).unwrap());
        let batch = batch.project(&decoded.collect::<Vec<_>>()).unwrap();
        let out = mapper.map_batch(&batch).unwrap();
        let of = |c: usize| {
            out.column(c)
                .as_primitive::<Int32Type>()
                .iter()
                .next()
                .unwrap()
        };
        Some((of(0), of(1)))
    };
    assert_eq!(read(false, &["A", "a"], &[20, 10]), None);
    assert_eq!(
        read(true, &["A", "a"], &[20, 10]),
        Some((Some(10), Some(20)))
    );
    // A file from before `a` was added does not give the values of `A` for it.
    assert_eq!(read(true, &["A"], &[20]), Some((None, Some(20))));
}
