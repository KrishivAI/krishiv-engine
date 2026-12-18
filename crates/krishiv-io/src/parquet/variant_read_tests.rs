// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::decode`]: every request field equals `variant_get`
//! over the whole value, for random values and shredding layouts.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Int64Array, ListArray, StringArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{Field, Fields};
use krishiv_kernels::datetime::resolve_zone;
use krishiv_kernels::variant::{cast_values, extract, parse_path, to_json};
use krishiv_types::DataType as SparkType;
use krishiv_types::variant::{VariantBuilder, VariantRef};
use proptest::prelude::*;
use serde_json::{Map, Value as Json};

use super::{decode, replace, typed_leaf};
use crate::ColumnPath;
use crate::error::FormatError;
use crate::request::{VariantField, VariantFieldKind, VariantRequest};

/// A shredding layout (`typed_value` schema) of a test column.
#[derive(Debug, Clone)]
enum Shape {
    Unshredded,
    Int,
    Str,
    Obj(Vec<(String, Shape)>),
    Arr(Box<Shape>),
}

/// A shredded node before its residuals are encoded: `value` names a slot.
struct Pending {
    value: Vec<Option<usize>>,
    typed: Option<Typed>,
}

enum Typed {
    Int(Vec<Option<i64>>),
    Str(Vec<Option<String>>),
    Obj(Vec<bool>, Vec<(String, Pending)>),
    Arr(Vec<i32>, Vec<bool>, Box<Pending>),
}

/// Residuals: `(row, value)`; encoded per row with one shared dictionary.
type Slots = Vec<(usize, Json)>;

fn slot(slots: &mut Slots, row: usize, v: &Json) -> Option<usize> {
    slots.push((row, v.clone()));
    Some(slots.len() - 1)
}

/// Shreds `vals` (`(row, value)`; `None` is a missing value) by `shape`, as
/// the specification's `shred_variant` does.
fn shred(vals: &[(usize, Option<&Json>)], shape: &Shape, slots: &mut Slots) -> Pending {
    let mut value = Vec::with_capacity(vals.len());
    let typed = match shape {
        Shape::Unshredded => {
            for (r, v) in vals {
                value.push(v.and_then(|v| slot(slots, *r, v)));
            }
            None
        }
        Shape::Int | Shape::Str => {
            let mut ints = vec![];
            let mut strs = vec![];
            for (r, v) in vals {
                let (int, s) = match v {
                    Some(Json::Number(n)) if matches!(shape, Shape::Int) && n.is_i64() => {
                        (n.as_i64(), None)
                    }
                    Some(Json::String(s)) if matches!(shape, Shape::Str) => (None, Some(s.clone())),
                    _ => (None, None),
                };
                let shredded = int.is_some() || s.is_some();
                value.push(match v {
                    Some(v) if !shredded => slot(slots, *r, v),
                    _ => None,
                });
                ints.push(int);
                strs.push(s);
            }
            Some(match shape {
                Shape::Int => Typed::Int(ints),
                _ => Typed::Str(strs),
            })
        }
        Shape::Obj(fields) => {
            let mut valid = vec![];
            for (r, v) in vals {
                match v {
                    Some(Json::Object(o)) => {
                        let rest: Map<String, Json> = o
                            .iter()
                            .filter(|(k, _)| !fields.iter().any(|(f, _)| f == *k))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        valid.push(true);
                        value.push(if rest.is_empty() {
                            None
                        } else {
                            slot(slots, *r, &Json::Object(rest))
                        });
                    }
                    Some(v) => {
                        valid.push(false);
                        value.push(slot(slots, *r, v));
                    }
                    None => {
                        valid.push(false);
                        value.push(None);
                    }
                }
            }
            let children = fields
                .iter()
                .map(|(name, s)| {
                    let child: Vec<_> = vals
                        .iter()
                        .map(|(r, v)| (*r, v.and_then(|v| v.as_object()).and_then(|o| o.get(name))))
                        .collect();
                    (name.clone(), shred(&child, s, slots))
                })
                .collect();
            Some(Typed::Obj(valid, children))
        }
        Shape::Arr(element) => {
            let mut valid = vec![];
            let mut offsets = vec![0];
            let mut elements = vec![];
            for (r, v) in vals {
                match v {
                    Some(Json::Array(a)) => {
                        valid.push(true);
                        value.push(None);
                        elements.extend(a.iter().map(|e| (*r, Some(e))));
                    }
                    Some(v) => {
                        valid.push(false);
                        value.push(slot(slots, *r, v));
                    }
                    None => {
                        valid.push(false);
                        value.push(None);
                    }
                }
                offsets.push(i32::try_from(elements.len()).unwrap());
            }
            Some(Typed::Arr(
                offsets,
                valid,
                Box::new(shred(&elements, element, slots)),
            ))
        }
    };
    Pending { value, typed }
}

/// Struct of `parts`, each field nullable.
fn record(parts: Vec<(&str, ArrayRef)>, nulls: Option<NullBuffer>) -> ArrayRef {
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = parts
        .into_iter()
        .map(|(n, a)| (Field::new(n, a.data_type().clone(), true), a))
        .unzip();
    Arc::new(StructArray::new(Fields::from(fields), columns, nulls))
}

/// The `(value, typed_value)` children of `p`, residuals from `encoded`.
fn materialize(p: &Pending, encoded: &[Vec<u8>]) -> Vec<(&'static str, ArrayRef)> {
    let value: ArrayRef = Arc::new(BinaryArray::from(
        p.value
            .iter()
            .map(|s| s.map(|s| encoded[s].as_slice()))
            .collect::<Vec<_>>(),
    ));
    let mut out = vec![("value", value)];
    let typed: ArrayRef = match &p.typed {
        None => return out,
        Some(Typed::Int(v)) => Arc::new(Int64Array::from(v.clone())),
        Some(Typed::Str(v)) => Arc::new(StringArray::from(v.clone())),
        Some(Typed::Obj(valid, children)) => record(
            children
                .iter()
                .map(|(n, c)| {
                    (
                        Box::leak(n.clone().into_boxed_str()) as &str,
                        record(materialize(c, encoded), None),
                    )
                })
                .collect(),
            Some(NullBuffer::from(valid.clone())),
        ),
        Some(Typed::Arr(offsets, valid, element)) => {
            let element = record(materialize(element, encoded), None);
            Arc::new(ListArray::new(
                Arc::new(Field::new("element", element.data_type().clone(), true)),
                OffsetBuffer::new(offsets.clone().into()),
                element,
                Some(NullBuffer::from(valid.clone())),
            ))
        }
    };
    out.push(("typed_value", typed));
    out
}

/// A shredded variant group of `rows` (`None`: a NULL variant) by `shape`.
fn group(rows: &[Option<Json>], shape: &Shape) -> ArrayRef {
    let vals: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(r, v)| (r, v.as_ref()))
        .collect();
    let mut slots = Slots::new();
    let pending = shred(&vals, shape, &mut slots);
    // Each row's residuals share one dictionary: encode them as one array.
    let mut metadata = vec![];
    let mut encoded = vec![vec![]; slots.len()];
    for (r, row) in rows.iter().enumerate() {
        let mine: Vec<usize> = (0..slots.len()).filter(|&s| slots[s].0 == r).collect();
        let array = Json::Array(mine.iter().map(|&s| slots[s].1.clone()).collect());
        let (m, v) = VariantBuilder::from_json(&array.to_string()).unwrap();
        let whole = VariantRef::new(&m, &v).unwrap();
        for (j, &s) in mine.iter().enumerate() {
            encoded[s] = whole.get_index(j).unwrap().value_bytes().to_vec();
        }
        metadata.push(row.as_ref().map(|_| m));
    }
    let mut parts = vec![(
        "metadata",
        Arc::new(BinaryArray::from(
            metadata.iter().map(|m| m.as_deref()).collect::<Vec<_>>(),
        )) as ArrayRef,
    )];
    parts.extend(materialize(&pending, &encoded));
    let nulls = NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>());
    record(parts, Some(nulls))
}

fn field(path: &str, data_type: SparkType, fail_on_error: bool) -> VariantField {
    VariantField {
        kind: VariantFieldKind::Value,
        path: path.to_owned(),
        data_type,
        fail_on_error,
        time_zone: "UTC".to_owned(),
    }
}

fn request(fields: Vec<VariantField>) -> VariantRequest {
    VariantRequest {
        column: ColumnPath::new("v"),
        fields,
    }
}

/// `variant_get` of `f` over the unshredded `rows`, as text for a variant.
#[expect(
    clippy::unwrap_in_result,
    reason = "test oracle: only the cast's error is the result"
)]
fn expected(rows: &[Option<Json>], f: &VariantField) -> Result<ArrayRef, String> {
    let encoded: Vec<_> = rows
        .iter()
        .map(|r| {
            r.as_ref()
                .map(|j| VariantBuilder::from_json(&j.to_string()).unwrap())
        })
        .collect();
    let path = parse_path(&f.path).unwrap();
    let values: Vec<_> = encoded
        .iter()
        .map(|e| {
            e.as_ref()
                .and_then(|(m, v)| extract(VariantRef::new(m, v).unwrap(), &path).unwrap())
        })
        .collect();
    let zone = resolve_zone("UTC").unwrap();
    cast_values(&values, &f.data_type, f.fail_on_error, &zone)
        .map(|a| comparable(&a, &f.data_type))
        .map_err(|e| e.to_string())
}

fn comparable(a: &ArrayRef, t: &SparkType) -> ArrayRef {
    if *t == SparkType::Variant {
        to_json(a.as_ref(), &resolve_zone("UTC").unwrap()).unwrap()
    } else {
        Arc::clone(a)
    }
}

/// Every field of `req` read from `rows` shredded by `shape` equals
/// `variant_get` over the whole value.
fn check(rows: &[Option<Json>], shape: &Shape, req: &VariantRequest) {
    let got = decode(&group(rows, shape), req);
    let want: Vec<_> = req.fields.iter().map(|f| expected(rows, f)).collect();
    // The scan converts a row's fields in order, row after row (Spark's
    // reader), so the error raised is the first one in row-major order.
    let first_err = if want.iter().any(Result::is_err) {
        (0..rows.len()).find_map(|r| {
            req.fields
                .iter()
                .find_map(|f| expected(&rows[r..=r], f).err())
        })
    } else {
        None
    };
    let first_err = first_err.as_ref();
    match (got, first_err) {
        (Ok(got), None) => {
            let got = got.as_any().downcast_ref::<StructArray>().unwrap();
            for (i, (f, w)) in req.fields.iter().zip(want).enumerate() {
                assert_eq!(
                    comparable(got.column(i), &f.data_type).as_ref(),
                    w.unwrap().as_ref(),
                    "field {} {:?}",
                    f.path,
                    f.data_type
                );
            }
            for (r, row) in rows.iter().enumerate() {
                assert_eq!(got.is_null(r), row.is_none());
            }
        }
        (Err(FormatError::Other(e) | FormatError::Failed(e)), Some(w)) => {
            assert_eq!(&e.to_string(), w);
        }
        (got, want) => panic!("got {got:?}, want {want:?}"),
    }
}

fn rows(text: &[&str]) -> Vec<Option<Json>> {
    text.iter()
        .map(|t| (*t != "NULL").then(|| serde_json::from_str(t).unwrap()))
        .collect()
}

fn obj(fields: &[(&str, Shape)]) -> Shape {
    Shape::Obj(
        fields
            .iter()
            .map(|(n, s)| ((*n).to_owned(), s.clone()))
            .collect(),
    )
}

#[test]
fn reads_shredded_residual_and_missing_paths() {
    let data = rows(&[
        r#"{"a":1,"b":"x","c":{"d":3}}"#,
        r#"{"a":"one","c":[1,2]}"#,
        "NULL",
        "null",
        "7",
        r#"{"b":"y","e":{"f":[1,{"g":2}]}}"#,
    ]);
    let shape = obj(&[("a", Shape::Int), ("c", obj(&[("d", Shape::Int)]))]);
    let req = request(vec![
        field("$.a", SparkType::Long, false),
        field("$.a", SparkType::String, false),
        field("$.b", SparkType::String, false),
        field("$.c.d", SparkType::Integer, false),
        field("$.c", SparkType::Variant, false),
        field("$.e.f[1].g", SparkType::Long, false),
        field("$", SparkType::Variant, false),
        field("$[0]", SparkType::Variant, false),
    ]);
    check(&data, &shape, &req);
    check(&data, &Shape::Unshredded, &req);
}

#[test]
fn reads_shredded_array_elements() {
    let data = rows(&[
        r"[1,2,3]",
        r#"[{"a":1},"s",null]"#,
        r#"{"a":1}"#,
        "[]",
        "NULL",
    ]);
    let shape = Shape::Arr(Box::new(obj(&[("a", Shape::Int)])));
    let req = request(vec![
        field("$[0]", SparkType::Variant, false),
        field("$[0].a", SparkType::Long, false),
        field("$[2]", SparkType::String, false),
        field("$[5]", SparkType::Variant, false),
        field("$.a", SparkType::Long, false),
    ]);
    check(&data, &shape, &req);
}

/// A strict cast that fails raises Spark's error; `try_` reads NULL; an
/// int64 leaf past `int` follows the kernel (overflow).
#[test]
fn strict_casts_raise_and_try_casts_read_null() {
    let data = rows(&[r#"{"a":1}"#, r#"{"a":3000000000}"#, r#"{"a":"x"}"#]);
    let shape = obj(&[("a", Shape::Int)]);
    check(
        &data,
        &shape,
        &request(vec![field("$.a", SparkType::Integer, false)]),
    );
    let strict = request(vec![field("$.a", SparkType::Integer, true)]);
    check(&data, &shape, &strict);
    let Err(FormatError::Failed(e)) = decode(&group(&data, &shape), &strict) else {
        panic!("a strict int cast of 3e9 must raise");
    };
    assert_eq!(e.error_class().name(), "INVALID_VARIANT_CAST", "{e}");
}

#[test]
fn a_placeholder_reads_only_nullness() {
    let data = rows(&[r#"{"a":1}"#, "NULL"]);
    let out = decode(&group(&data, &Shape::Unshredded), &request(vec![])).unwrap();
    let s = out.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        s.column_names(),
        vec![crate::request::VARIANT_PLACEHOLDER_FIELD]
    );
    assert!(
        s.column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .is_some()
    );
    assert!(s.is_valid(0) && s.is_null(1));
}

#[test]
fn a_shredded_key_also_in_the_residual_is_corrupt() {
    let g = group(&rows(&[r#"{"a":1}"#]), &Shape::Unshredded);
    let s = g.as_any().downcast_ref::<StructArray>().unwrap();
    let pair = record(
        vec![
            (
                "value",
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
            ),
            ("typed_value", Arc::new(Int64Array::from(vec![Some(2)]))),
        ],
        None,
    );
    let bad = record(
        vec![
            ("metadata", Arc::clone(s.column(0))),
            ("value", Arc::clone(s.column(1))),
            ("typed_value", record(vec![("a", pair)], None)),
        ],
        None,
    );
    let req = request(vec![field("$.a", SparkType::Long, false)]);
    assert!(matches!(decode(&bad, &req), Err(FormatError::Corrupt(_))));
}

#[test]
fn a_deferred_cast_error_is_not_supported_yet() {
    // A value field at `"0"` and the STRING companion that names it: a valid
    // request, refused only because the deferred cast error is not built.
    let value = field("$.a", SparkType::Integer, true);
    let mut companion = field("$.a", SparkType::String, true);
    companion.kind = VariantFieldKind::CastErrorFor("0".to_owned());
    let g = group(&rows(&[r#"{"a":1}"#]), &Shape::Unshredded);
    let Err(FormatError::Other(e)) = decode(&g, &request(vec![value, companion])) else {
        panic!("a deferred cast error is refused");
    };
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("deferCastError"), "{e}");
}

#[test]
fn an_intermediate_struct_keeps_its_field_id() {
    // `s.inner.v`: `inner` carries a Parquet field id, which the batch
    // must keep (Arrow compares nested field metadata).
    let g = group(&rows(&[r#"{"a":1}"#]), &Shape::Unshredded);
    let id = std::collections::HashMap::from([("PARQUET:field_id".to_owned(), "7".to_owned())]);
    let inner = arrow_array::StructArray::new(
        Fields::from(vec![Field::new("v", g.data_type().clone(), true)]),
        vec![g],
        None,
    );
    let inner_field =
        Field::new("inner", inner.data_type().clone(), true).with_metadata(id.clone());
    let outer = arrow_array::StructArray::new(
        Fields::from(vec![inner_field]),
        vec![Arc::new(inner) as ArrayRef],
        None,
    );
    let req = request(vec![field("$.a", SparkType::Long, true)]);
    let path = ["inner".to_owned(), "v".to_owned()];
    let out = replace(&(Arc::new(outer) as ArrayRef), &path, &req).unwrap();
    let inner = out.as_struct().column(0).as_struct();
    assert_eq!(out.as_struct().fields()[0].metadata(), &id);
    assert_eq!(
        inner
            .column(0)
            .as_struct()
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0),
        1
    );
}

/// `typed_leaf` of `f` over `rows` shredded by `shape` (`None`: the walk).
#[expect(
    clippy::unwrap_in_result,
    reason = "test helper: `None` is the walk, any error a test failure"
)]
fn leaf(rows: &[Option<Json>], shape: &Shape, f: &VariantField) -> Option<ArrayRef> {
    let g = group(rows, shape);
    let path = parse_path(&f.path).unwrap();
    typed_leaf(g.as_struct(), &path, f).unwrap()
}

#[test]
fn a_fully_shredded_path_reads_the_leaf_column() {
    let shape = obj(&[("a", Shape::Int), ("b", obj(&[("c", Shape::Str)]))]);
    let data = rows(&[
        r#"{"a":1,"b":{"c":"x"}}"#,
        r#"{"a":3000000000}"#,
        "NULL",
        r#"{"b":{}}"#,
        "{}",
    ]);
    let fast = [
        field("$.a", SparkType::Long, true),
        field("$.a", SparkType::Integer, false),
        field("$.b.c", SparkType::String, true),
    ];
    for f in &fast {
        let got = leaf(&data, &shape, f).unwrap_or_else(|| panic!("walk for {}", f.path));
        assert_eq!(
            got.as_ref(),
            expected(&data, f).unwrap().as_ref(),
            "{}",
            f.path
        );
    }
    check(&data, &shape, &request(fast.to_vec()));
    // A strict narrowing that overflows, a target the leaf does not give,
    // and a path off the shredded keys take the walk.
    let walk = [
        field("$.a", SparkType::Integer, true),
        field("$.a", SparkType::String, true),
        field("$.a", SparkType::Variant, true),
        field("$.b", SparkType::String, false),
        field("$.d", SparkType::Long, false),
        field("$.b.c[0]", SparkType::String, false),
    ];
    for f in &walk {
        assert!(
            leaf(&data, &shape, f).is_none(),
            "{} {:?}",
            f.path,
            f.data_type
        );
        check(&data, &shape, &request(vec![f.clone()]));
    }
}

#[test]
fn a_residual_on_the_path_takes_the_walk() {
    let shape = obj(&[("a", Shape::Int)]);
    // Row 1's `a` is a string: it is in `a`'s residual; row 2 is not an
    // object: it is in the root residual.
    for data in [
        rows(&[r#"{"a":1}"#, r#"{"a":"one"}"#]),
        rows(&[r#"{"a":1}"#, "7"]),
    ] {
        let f = field("$.a", SparkType::Long, false);
        assert!(leaf(&data, &shape, &f).is_none());
        check(&data, &shape, &request(vec![f]));
    }
}

/// A value that the layout `shape` shreds whole (no residual anywhere).
fn conforming(shape: &Shape) -> BoxedStrategy<Json> {
    match shape {
        Shape::Int => prop_oneof![
            (-5i64..5).prop_map(Json::from),
            Just(Json::from(3_000_000_000i64))
        ]
        .boxed(),
        Shape::Str => "[a-c]{0,2}".prop_map(Json::from).boxed(),
        Shape::Obj(fields) => {
            let parts: Vec<_> = fields
                .iter()
                .map(|(k, s)| (Just(k.clone()), prop::option::of(conforming(s))))
                .collect();
            parts
                .prop_map(|kv| {
                    Json::Object(kv.into_iter().filter_map(|(k, v)| Some((k, v?))).collect())
                })
                .boxed()
        }
        Shape::Arr(_) | Shape::Unshredded => Just(Json::Null).boxed(),
    }
}

fn shredded_shape() -> impl Strategy<Value = Shape> {
    let leaf = prop_oneof![Just(Shape::Int), Just(Shape::Str)];
    leaf.prop_recursive(2, 6, 2, |inner| {
        prop::collection::btree_map("[a-c]", inner, 1..3)
            .prop_map(|m| Shape::Obj(m.into_iter().collect()))
    })
}

fn json() -> impl Strategy<Value = Json> {
    let leaf = prop_oneof![
        Just(Json::Null),
        (-5i64..5).prop_map(Json::from),
        Just(Json::from(3_000_000_000i64)),
        "[a-c]{0,2}".prop_map(Json::from),
    ];
    leaf.prop_recursive(3, 16, 3, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..3).prop_map(Json::Array),
            prop::collection::btree_map("[a-c]", inner, 0..3)
                .prop_map(|m| Json::Object(m.into_iter().collect())),
        ]
    })
}

fn shape() -> impl Strategy<Value = Shape> {
    let leaf = prop_oneof![Just(Shape::Unshredded), Just(Shape::Int), Just(Shape::Str)];
    leaf.prop_recursive(3, 8, 2, |inner| {
        prop_oneof![
            inner.clone().prop_map(|s| Shape::Arr(Box::new(s))),
            prop::collection::btree_map("[a-c]", inner, 1..3)
                .prop_map(|m| Shape::Obj(m.into_iter().collect())),
        ]
    })
}

fn request_field() -> impl Strategy<Value = VariantField> {
    let path = prop_oneof![
        Just("$"),
        Just("$.a"),
        Just("$.b"),
        Just("$.a.b"),
        Just("$.a[0]"),
        Just("$[0]"),
        Just("$[1].c"),
        Just("$.c.a.b"),
    ];
    let ty = prop_oneof![
        Just(SparkType::Variant),
        Just(SparkType::String),
        Just(SparkType::Integer),
        Just(SparkType::Long),
    ];
    (path, ty, any::<bool>()).prop_map(|(p, t, fail)| field(p, t, fail))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    /// Decoding through any layout equals `variant_get` over the value.
    #[test]
    fn decode_equals_variant_get(
        data in prop::collection::vec(prop::option::weighted(0.9, json()), 0..6),
        shape in shape(),
        fields in prop::collection::vec(request_field(), 1..4),
    ) {
        check(&data, &shape, &request(fields));
    }

    /// Over values the layout shreds whole, the typed-leaf read (when
    /// taken) equals `variant_get`, and so does the whole decode.
    #[test]
    fn typed_leaf_equals_variant_get(
        (shape, data) in shredded_shape().prop_flat_map(|s| {
            let rows = prop::collection::vec(prop::option::weighted(0.9, conforming(&s)), 0..6);
            (Just(s), rows)
        }),
        fields in prop::collection::vec(request_field(), 1..4),
    ) {
        for f in &fields {
            if let Some(got) = leaf(&data, &shape, f) {
                let want = expected(&data, f).unwrap();
                prop_assert_eq!(got.as_ref(), want.as_ref());
            }
        }
        check(&data, &shape, &request(fields));
    }
}

mod scan {
    //! The decoder's wiring: a scan with a [`VariantRequest`] reads only
    //! the needed leaves and returns what [`decode`] returns over the whole
    //! group (itself tested equal to `variant_get` above).

    use arrow_array::{Int32Array, RecordBatch, new_null_array};
    use arrow_schema::{DataType, Schema};
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::ScanRequest;
    use crate::parquet::collation::ROW_METADATA_KEY;
    use crate::parquet::tests::{Env, write};
    use crate::parquet::variant_read::needed_leaves;

    /// A file of `k: int` and the variant `v` (shredded by `shape`), with
    /// row groups of `group_rows`, and its decoded `v` group.
    fn file(rows: &[Option<Json>], shape: &Shape, group_rows: usize) -> (Vec<u8>, ArrayRef) {
        let v = group(rows, shape);
        let k: ArrayRef = Arc::new(Int32Array::from_iter_values(
            (0..rows.len()).map(|i| i32::try_from(i).unwrap()),
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", v.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![k, Arc::clone(&v)]).unwrap();
        let spark = r#"{"type":"struct","fields":[{"name":"k","type":"integer","nullable":false,"metadata":{}},{"name":"v","type":"variant","nullable":true,"metadata":{}}]}"#;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .set_key_value_metadata(Some(vec![KeyValue::new(
                ROW_METADATA_KEY.to_owned(),
                spark.to_owned(),
            )]))
            .build();
        (write(&[batch], props), v)
    }

    /// Scans `bytes` for `k` and `v` with `req` on `v`: the `v` column.
    fn scan(env: &Env, bytes: Vec<u8>, req: &VariantRequest) -> Result<ArrayRef, String> {
        let f = env.put("v.parquet", bytes);
        let o = env.options(&[]);
        let meta = env
            .rt
            .block_on(env.io.read_metadata(
                &crate::parquet::ParquetFormat,
                &f,
                crate::MetadataNeeds::default(),
                &o,
            ))
            .map_err(|e| e.to_string())?;
        let mut sr = ScanRequest::all(meta.schema());
        sr.variant_requests = vec![req.clone()];
        // A value error is wrapped in `FAILED_READ_FILE.NO_HINT`: compare
        // the whole chain.
        let batches = env.scan(&f, &sr, &o).map_err(|e| {
            // The outer class, then the chain of messages.
            let chain = std::iter::once(&e)
                .chain(e.causes())
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" <- ");
            format!("{} :: {chain}", e.error_class().name())
        })?;
        let mut out = Vec::new();
        for b in &batches {
            assert_eq!(b.schema().field(1).data_type(), &req.output_type());
            out.push(Arc::clone(b.column(1)));
        }
        let parts: Vec<&dyn Array> = out.iter().map(AsRef::as_ref).collect();
        if parts.is_empty() {
            return Ok(new_null_array(&req.output_type(), 0));
        }
        arrow_select::concat::concat(&parts).map_err(|e| e.to_string())
    }

    fn same(env: &Env, rows: &[Option<Json>], shape: &Shape, req: &VariantRequest, g: usize) {
        let (bytes, v) = file(rows, shape, g);
        let want = decode(&v, req).map_err(|e| match e {
            FormatError::Other(e) | FormatError::Failed(e) => e.to_string(),
            e => e.to_string(),
        });
        let got = scan(env, bytes, req);
        match (got, want) {
            (Ok(got), Ok(want)) => assert_eq!(got.as_ref(), want.as_ref(), "{shape:?} {req:?}"),
            (Err(got), Err(want)) => {
                assert!(got.contains(&want), "{got} vs {want}");
                // A value error is raised by the scan as `FAILED_READ_FILE`
                // with the decoder's error as its cause, not bare.
                if want.contains("INVALID_VARIANT_CAST") {
                    assert!(got.starts_with("FAILED_READ_FILE"), "{got}");
                }
            }
            (got, want) => panic!("got {got:?}, want {want:?}"),
        }
    }

    #[test]
    fn a_scan_returns_the_request_struct() {
        let env = Env::new();
        let shape = obj(&[("a", Shape::Int), ("b", Shape::Str)]);
        let data = rows(&[
            r#"{"a": 1, "b": "x", "c": 3}"#,
            "NULL",
            r#"{"a": "s"}"#,
            "7",
        ]);
        let req = request(vec![
            field("$.a", SparkType::Long, false),
            field("$.c", SparkType::Integer, true),
            field("$.b", SparkType::String, true),
            field("$", SparkType::String, true),
        ]);
        same(&env, &data, &shape, &req, 2);
        same(&env, &data, &shape, &request(vec![]), 3);
    }

    /// A file without the column reads every row as a `NULL` struct.
    #[test]
    fn a_file_without_the_column_reads_null_structs() {
        let env = Env::new();
        let o = env.options(&[]);
        let read_meta = |f: &crate::FileRef| {
            env.rt
                .block_on(env.io.read_metadata(
                    &crate::parquet::ParquetFormat,
                    f,
                    crate::MetadataNeeds::default(),
                    &o,
                ))
                .unwrap()
        };
        let (with_v, _) = file(&rows(&[r#"{"a":1}"#]), &Shape::Unshredded, 4);
        let table = read_meta(&env.put("with.parquet", with_v)).schema();
        let k: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let only_k = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![k],
        )
        .unwrap();
        let f = env.put(
            "without.parquet",
            write(&[only_k], WriterProperties::default()),
        );
        let mut sr = ScanRequest::all(table);
        let req = request(vec![field("$.a", SparkType::Integer, true)]);
        sr.variant_requests = vec![req.clone()];
        let batches = env.scan(&f, &sr, &o).unwrap();
        let v = batches[0].column(1);
        assert_eq!(v.data_type(), &req.output_type());
        assert_eq!(v.null_count(), 3);
    }

    /// A request on `s.v` (a variant inside a struct) replaces only that
    /// field: `s.x` is read as written and `s.v` equals [`decode`].
    #[test]
    fn a_request_inside_a_struct_replaces_that_field() {
        let env = Env::new();
        let shape = obj(&[("a", Shape::Int)]);
        let data = rows(&[r#"{"a": 1}"#, "NULL", r#"{"a": "s", "b": 2}"#]);
        let v = group(&data, &shape);
        let x: ArrayRef = Arc::new(Int32Array::from(vec![10, 11, 12]));
        let s_fields = Fields::from(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("v", v.data_type().clone(), true),
        ]);
        let s: ArrayRef = Arc::new(arrow_array::StructArray::new(
            s_fields.clone(),
            vec![Arc::clone(&x), Arc::clone(&v)],
            None,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(s_fields),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![s]).unwrap();
        let spark = r#"{"type":"struct","fields":[{"name":"s","type":{"type":"struct","fields":[{"name":"x","type":"integer","nullable":false,"metadata":{}},{"name":"v","type":"variant","nullable":true,"metadata":{}}]},"nullable":false,"metadata":{}}]}"#;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_key_value_metadata(Some(vec![KeyValue::new(
                ROW_METADATA_KEY.to_owned(),
                spark.to_owned(),
            )]))
            .build();
        let f = env.put("nested.parquet", write(&[batch], props));
        let o = env.options(&[]);
        let meta = env
            .rt
            .block_on(env.io.read_metadata(
                &crate::parquet::ParquetFormat,
                &f,
                crate::MetadataNeeds::default(),
                &o,
            ))
            .unwrap();
        let req = VariantRequest {
            column: ColumnPath::nested(["s", "v"]),
            fields: vec![
                field("$.a", SparkType::Long, false),
                field("$.b", SparkType::Integer, true),
            ],
        };
        let mut sr = ScanRequest::all(meta.schema());
        sr.variant_requests = vec![req.clone()];
        let batches = env.scan(&f, &sr, &o).unwrap();
        let mut xs = Vec::new();
        let mut vs = Vec::new();
        for b in &batches {
            let s = b.column(0).as_struct();
            assert_eq!(
                s.column_by_name("v").unwrap().data_type(),
                &req.output_type()
            );
            xs.push(Arc::clone(s.column_by_name("x").unwrap()));
            vs.push(Arc::clone(s.column_by_name("v").unwrap()));
        }
        let cat = |parts: &[ArrayRef]| {
            let parts: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
            arrow_select::concat::concat(&parts).unwrap()
        };
        assert_eq!(cat(&xs).as_ref(), x.as_ref());
        assert_eq!(cat(&vs).as_ref(), decode(&v, &req).unwrap().as_ref());
    }

    /// The leaves read: `metadata` unless every field reads a typed leaf,
    /// the path's `value`s unless all NULL, the end node whole; never the
    /// unrequested `b`.
    #[test]
    fn only_needed_leaves_are_read() {
        let env = Env::new();
        let shape = obj(&[("a", Shape::Int), ("b", Shape::Str)]);
        let leaves_of = |data: &[Option<Json>], req: &VariantRequest| {
            let (bytes, _) = file(data, &shape, 2);
            let f = env.put("l.parquet", bytes);
            let o = env.options(&[]);
            let meta = env
                .rt
                .block_on(env.io.read_metadata(
                    &crate::parquet::ParquetFormat,
                    &f,
                    crate::MetadataNeeds::default(),
                    &o,
                ))
                .unwrap();
            let meta = crate::parquet::downcast(meta).unwrap();
            let descr = meta.reader.parquet_schema();
            let paths: Vec<&[String]> = descr.columns().iter().map(|c| c.path().parts()).collect();
            let groups: Vec<usize> = (0..meta.reader.metadata().num_row_groups()).collect();
            let needed = needed_leaves(
                &paths,
                meta.reader.schema().fields(),
                meta.reader.metadata(),
                &groups,
                req,
            );
            // The decoder's own leaf selection for the column is what
            // `needed_leaves` names, nothing of the group beside it.
            let (_, picked) = crate::parquet::decode::projection_mask(
                &meta,
                &[ColumnPath::new("v")],
                &[(ColumnPath::new("v"), needed.clone())],
            );
            assert_eq!(picked, needed, "the decoder reads the leaves it was given");
            needed
                .into_iter()
                .map(|i| paths[i].join("."))
                .collect::<Vec<_>>()
        };
        let a = request(vec![field("$.a", SparkType::Long, true)]);
        // Every value shredded: the typed leaf alone, no residual and no
        // `metadata`.
        let typed = rows(&[r#"{"a": 1, "b": "x"}"#, r#"{"a": 2}"#, "NULL"]);
        assert_eq!(leaves_of(&typed, &a), ["v.typed_value.a.typed_value"]);
        // A `try_` int from the bigint leaf too; a strict one may take the
        // walk (a value past int), so it reads `metadata`.
        let try_int = request(vec![field("$.a", SparkType::Integer, false)]);
        assert_eq!(leaves_of(&typed, &try_int), ["v.typed_value.a.typed_value"]);
        let strict_int = request(vec![field("$.a", SparkType::Integer, true)]);
        assert_eq!(
            leaves_of(&typed, &strict_int),
            ["v.metadata", "v.typed_value.a.typed_value"]
        );
        // A target the leaf does not give, or one field that walks (here the
        // residual is all NULL, so not read): `metadata`.
        let a_str = request(vec![field("$.a", SparkType::String, true)]);
        assert_eq!(
            leaves_of(&typed, &a_str),
            ["v.metadata", "v.typed_value.a.typed_value"]
        );
        let a_and_c = request(vec![
            field("$.a", SparkType::Long, true),
            field("$.c", SparkType::Long, true),
        ]);
        assert_eq!(
            leaves_of(&typed, &a_and_c),
            ["v.metadata", "v.typed_value.a.typed_value"]
        );
        // The scans over those leaves equal decode of the whole group.
        for req in [&a, &try_int, &strict_int, &a_str, &a_and_c] {
            same(&env, &typed, &shape, req, 2);
        }
        // A residual at the root and at `a`: both read.
        let mixed = rows(&[r#"{"a": "s", "c": 1}"#, r#"{"a": 2}"#]);
        assert_eq!(
            leaves_of(&mixed, &a),
            [
                "v.metadata",
                "v.value",
                "v.typed_value.a.value",
                "v.typed_value.a.typed_value"
            ]
        );
        // An unshredded key: the residual alone.
        let c = request(vec![field("$.c", SparkType::Long, true)]);
        assert_eq!(leaves_of(&mixed, &c), ["v.metadata", "v.value"]);
        // No field: nullness only.
        assert_eq!(leaves_of(&mixed, &request(vec![])), ["v.metadata"]);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// A scan with a request equals decoding the whole group, whatever
        /// the layout, row grouping and residuals.
        #[test]
        fn a_scan_equals_decode_of_the_whole_group(
            data in prop::collection::vec(prop::option::weighted(0.9, json()), 1..10),
            shape in shape(),
            fields in prop::collection::vec(request_field(), 0..4),
            g in 1usize..5,
        ) {
            same(&Env::new(), &data, &shape, &request(fields), g);
        }

        /// The same over values the layout shreds whole (no residual: the
        /// `value` columns are skipped by statistics).
        #[test]
        fn a_scan_of_a_shredded_file_equals_decode(
            (shape, data) in shredded_shape().prop_flat_map(|s| {
                let rows = prop::collection::vec(prop::option::weighted(0.9, conforming(&s)), 1..10);
                (Just(s), rows)
            }),
            fields in prop::collection::vec(request_field(), 0..4),
            g in 1usize..5,
        ) {
            same(&Env::new(), &data, &shape, &request(fields), g);
        }
    }
}
