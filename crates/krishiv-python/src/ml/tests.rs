// SPDX-License-Identifier: Apache-2.0
//! Tests of the pyo3-free parts of the ML loader: the stored query
//! (`relation.rs`) and the tensors handed over by `DLPack` (`tensor.rs`),
//! compiled here on their own because the extension module cannot link a test
//! binary.

#![expect(
    clippy::unwrap_used,
    reason = "test code: a failed unwrap or a panicking test is a failed test"
)]

#[path = "relation.rs"]
mod relation;
#[path = "tensor.rs"]
mod tensor;

use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, Float32Array, Int8Array, Int64Array,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use krishiv_connect::proto::v4_3 as pb;
use pb::expression::{ExprType, literal::LiteralType};
use pb::relation::RelType;
use prost::Message as _;
use tensor::{DLManagedTensor, Tensor};

/// A tensor as its consumer holds it: freed by the producer's deleter.
struct Consumer(*mut DLManagedTensor);

// SAFETY: the struct owns the tensor alone, and its deleter only frees memory
// of the process allocator.
unsafe impl Send for Consumer {}

impl Consumer {
    fn of(column: &ArrayRef) -> Self {
        Self(Tensor::copy("x", column).unwrap().into_managed())
    }

    fn shape(&self) -> (Vec<i64>, Vec<i64>) {
        // SAFETY: `into_managed` returned a live tensor whose shape and
        // strides hold `ndim` values.
        unsafe {
            let tensor = &(*self.0).dl_tensor;
            let ndim = usize::try_from(tensor.ndim).unwrap();
            (
                std::slice::from_raw_parts(tensor.shape, ndim).to_vec(),
                std::slice::from_raw_parts(tensor.strides, ndim).to_vec(),
            )
        }
    }

    fn values<T: Copy>(&self) -> Vec<T> {
        let rows: i64 = self.shape().0.iter().product();
        // SAFETY: as above; the data holds the product of the shape in values
        // of the tensor's type, which every caller names, and is aligned.
        unsafe {
            let data = (*self.0).dl_tensor.data.cast::<T>();
            assert!(data.is_aligned());
            std::slice::from_raw_parts(data, usize::try_from(rows).unwrap()).to_vec()
        }
    }

    fn dtype(&self) -> (u8, u8, u16) {
        // SAFETY: as above.
        let dtype = unsafe { (*self.0).dl_tensor.dtype };
        (dtype.code, dtype.bits, dtype.lanes)
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        // SAFETY: the tensor is live and deleted here once, as DLPack asks of
        // a consumer.
        unsafe {
            let delete = (*self.0).deleter.unwrap();
            delete(self.0);
        }
    }
}

fn vectors() -> FixedSizeListArray {
    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0u8..4).map(|i| Some([Some(f32::from(i)), Some(f32::from(i) + 0.5)])),
        2,
    )
}

#[test]
fn a_column_becomes_a_tensor_of_its_type() {
    let ints = Consumer::of(&(Arc::new(Int64Array::from(vec![3, -1, 7])) as ArrayRef));
    assert_eq!(ints.shape(), (vec![3], vec![1]));
    assert_eq!(
        (ints.dtype(), ints.values::<i64>()),
        ((0, 64, 1), vec![3, -1, 7])
    );
    let bytes = Consumer::of(&(Arc::new(Int8Array::from(vec![-8, 8])) as ArrayRef));
    assert_eq!(
        (bytes.dtype(), bytes.values::<i8>()),
        ((0, 8, 1), vec![-8, 8])
    );
    let floats = Consumer::of(&(Arc::new(Float32Array::from(vec![0.5, 2.0])) as ArrayRef));
    assert_eq!(
        (floats.dtype(), floats.values::<f32>()),
        ((2, 32, 1), vec![0.5, 2.0])
    );
    let bools = Consumer::of(&(Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef));
    assert_eq!(
        (bools.dtype(), bools.values::<u8>()),
        ((6, 8, 1), vec![1, 0, 1])
    );
    let empty = Consumer::of(&(Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef));
    assert_eq!((empty.shape().0, empty.values::<i64>()), (vec![0], vec![]));
}

/// A slice copies its own rows only, not those of the array under it.
#[test]
fn a_slice_and_a_vector_column_copy_their_own_rows() {
    let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
    assert_eq!(Consumer::of(&ints.slice(4, 3)).values::<i64>(), [4, 5, 6]);
    let bools: ArrayRef = Arc::new(BooleanArray::from_iter((0..20).map(|i| Some(i % 3 == 0))));
    assert_eq!(
        Consumer::of(&bools.slice(9, 4)).values::<u8>(),
        [1, 0, 0, 1]
    );
    let all: ArrayRef = Arc::new(vectors());
    let whole = Consumer::of(&all);
    assert_eq!(whole.shape(), (vec![4, 2], vec![2, 1]));
    let part = Consumer::of(&all.slice(1, 2));
    assert_eq!(part.shape(), (vec![2, 2], vec![2, 1]));
    assert_eq!(part.values::<f32>(), [1.0, 1.5, 2.0, 2.5]);
}

/// The tensor owns its memory: the column may go first, and another thread
/// may read and free the tensor.
#[test]
fn a_tensor_outlives_its_column_and_is_freed_on_another_thread() {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
    let tensor = Consumer::of(&column);
    drop(column);
    let sum = std::thread::spawn(move || {
        let tensor = tensor;
        tensor.values::<i64>().iter().sum::<i64>()
    })
    .join()
    .unwrap();
    assert_eq!(sum, 499_500);
    // Never handed over: freed as any Rust value.
    drop(Tensor::copy("x", &(Arc::new(vectors()) as ArrayRef)).unwrap());
}

#[test]
fn a_null_is_refused_with_the_column_name() {
    let column: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
    let error = Tensor::copy("clicks", &column).unwrap_err().to_string();
    assert!(error.contains("clicks"), "{error}");
    // Rows without the null pass: only what is copied counts.
    assert_eq!(Consumer::of(&column.slice(2, 1)).values::<i64>(), [3]);
    let inner: ArrayRef = Arc::new(
        FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>([Some([Some(1.0), None])], 2),
    );
    let error = Tensor::copy("emb", &inner).unwrap_err().to_string();
    assert!(error.contains("emb"), "{error}");
}

#[test]
fn the_reserved_bytes_are_the_bytes_of_the_tensor() {
    let columns: [(ArrayRef, usize); 3] = [
        (Arc::new(Int64Array::from(vec![1, 2, 3])), 24),
        (Arc::new(BooleanArray::from(vec![true; 9])), 9),
        (Arc::new(vectors()), 32),
    ];
    for (column, bytes) in columns {
        assert_eq!(
            tensor::tensor_bytes(&column),
            bytes,
            "{}",
            column.data_type()
        );
    }
}

#[test]
fn columns_without_a_tensor_type_are_refused_when_the_plan_is_made() {
    let schema = |fields: Vec<(&str, DataType)>| {
        Schema::new(
            fields
                .into_iter()
                .map(|(name, data_type)| Field::new(name, data_type, true))
                .collect::<Vec<_>>(),
        )
    };
    let text = schema(vec![("id", DataType::Int64), ("body", DataType::Utf8)]);
    let error = tensor::check_columns(&text, &[]).unwrap_err().to_string();
    assert!(error.contains("body"), "{error}");
    tensor::check_columns(&text, &["body".to_owned()]).unwrap();
    let error = tensor::check_columns(&text, &["bodi".to_owned()]).unwrap_err();
    assert!(error.to_string().contains("bodi"), "{error}");
    let twice = schema(vec![("id", DataType::Int64), ("id", DataType::Int32)]);
    let error = tensor::check_columns(&twice, &[]).unwrap_err().to_string();
    assert!(error.contains("two columns are named `id`"), "{error}");
    tensor::check_columns(&schema(vec![]), &[]).unwrap_err();
    for refused in [
        DataType::Date32,
        DataType::Decimal128(10, 2),
        DataType::new_list(DataType::Int64, true),
        DataType::new_fixed_size_list(DataType::Utf8, 2, true),
    ] {
        let one = schema(vec![("c", refused.clone())]);
        assert!(tensor::check_columns(&one, &[]).is_err(), "{refused}");
    }
    let strings: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    assert!(Tensor::copy("s", &strings).is_err());
}

fn wrap(rel_type: RelType) -> pb::Relation {
    pb::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn read(format: &str, options: &[(&str, &str)]) -> pb::Relation {
    wrap(RelType::Read(pb::Read {
        is_streaming: false,
        read_type: Some(pb::read::ReadType::DataSource(pb::read::DataSource {
            format: Some(format.to_owned()),
            schema: None,
            options: options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            paths: vec!["/data/t".to_owned()],
            predicates: Vec::new(),
            source_name: None,
        })),
    }))
}

fn expr(expr_type: ExprType) -> pb::Expression {
    pb::Expression {
        common: None,
        expr_type: Some(expr_type),
    }
}

fn column(name: &str) -> pb::Expression {
    expr(ExprType::UnresolvedAttribute(
        pb::expression::UnresolvedAttribute {
            unparsed_identifier: name.to_owned(),
            plan_id: None,
            is_metadata_column: None,
        },
    ))
}

fn call(name: &str, arguments: Vec<pb::Expression>) -> pb::Expression {
    expr(ExprType::UnresolvedFunction(
        pb::expression::UnresolvedFunction {
            function_name: name.to_owned(),
            arguments,
            ..Default::default()
        },
    ))
}

fn long(value: i64) -> pb::Expression {
    expr(ExprType::Literal(pb::expression::Literal {
        literal_type: Some(LiteralType::Long(value)),
        ..Default::default()
    }))
}

fn filter(input: pb::Relation, condition: pb::Expression) -> pb::Relation {
    wrap(RelType::Filter(Box::new(pb::Filter {
        input: Some(Box::new(input)),
        condition: Some(condition),
    })))
}

fn project(input: pb::Relation, expressions: Vec<pb::Expression>) -> pb::Relation {
    wrap(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(input)),
        expressions,
    })))
}

#[test]
fn a_stored_query_keeps_its_bytes() {
    let query = project(
        filter(
            read("parquet", &[("mergeSchema", "true")]),
            call(">", vec![column("`id`"), long(5)]),
        ),
        vec![column("`a.b`.`c`"), call("abs", vec![column("`id`")])],
    );
    let plan = relation::decode(&query.encode_to_vec()).unwrap();
    let stored = relation::encode(plan.root()).unwrap();
    assert_eq!(stored.bytes, query.encode_to_vec());
    let again = relation::encode(stored.plan.root()).unwrap();
    assert_eq!(stored.bytes, again.bytes);
    assert!(relation::drops_rows(stored.plan.root()).unwrap());
    assert_eq!(relation::table_of(stored.plan.root()).unwrap(), "/data/t");
    let plain = relation::decode(&read("parquet", &[]).encode_to_vec()).unwrap();
    assert!(!relation::drops_rows(plain.root()).unwrap());
}

/// An edited plan file reaches nothing but a Parquet read.
#[test]
fn a_stored_query_of_another_form_is_refused() {
    let refused = [
        ("text", read("text", &[])),
        (
            "an endpoint",
            read("parquet", &[("fs.s3a.endpoint", "http://x")]),
        ),
        (
            "a limit",
            wrap(RelType::Limit(Box::new(pb::Limit {
                input: Some(Box::new(read("parquet", &[]))),
                limit: 1,
            }))),
        ),
        (
            "SQL text",
            wrap(RelType::Sql(pb::Sql {
                query: "SELECT 1".to_owned(),
                ..Default::default()
            })),
        ),
        ("a filter without a condition", {
            wrap(RelType::Filter(Box::new(pb::Filter {
                input: Some(Box::new(read("parquet", &[]))),
                condition: None,
            })))
        }),
        ("nothing", pb::Relation::default()),
    ];
    for (what, message) in refused {
        assert!(
            relation::decode(&message.encode_to_vec()).is_err(),
            "{what}"
        );
    }
    assert!(relation::decode(b"\xff\xff\xff").is_err());
}
