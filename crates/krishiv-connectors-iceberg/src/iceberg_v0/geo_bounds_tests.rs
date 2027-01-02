// SPDX-License-Identifier: Apache-2.0
//! The boxes of a file's geometry and geography columns; what a written file records is in
//! `geo_golden_tests.rs`.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryViewArray, Int32Array};
use arrow_schema::{DataType, Field, Schema};
use krishiv_io::ColumnPath;
use krishiv_types::arrow::SPATIAL_SRID_FIELD;

use super::*;

/// Little-endian WKB of a point; `code` says which of Z and M it has.
fn point(code: u32, ordinates: &[f64]) -> Vec<u8> {
    let mut out = [&[1][..], &code.to_le_bytes()].concat();
    out.extend(ordinates.iter().flat_map(|v| v.to_le_bytes()));
    out
}

fn doubles(v: &[f64]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

/// A spatial column; a null row holds its WKB all the same.
fn spatial(values: &[Vec<u8>], valid: &[bool]) -> ArrayRef {
    let fields = vec![
        Field::new(SPATIAL_SRID_FIELD, DataType::Int32, false),
        Field::new(SPATIAL_WKB_FIELD, DataType::BinaryView, false),
    ];
    let srid: ArrayRef = Arc::new(Int32Array::from(vec![0; values.len()]));
    let wkb: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(values));
    let nulls = NullBuffer::from(valid.to_vec());
    Arc::new(StructArray::new(
        fields.into(),
        vec![srid, wkb],
        Some(nulls),
    ))
}

fn batch(name: &str, column: ArrayRef) -> RecordBatch {
    let field = Field::new(name, column.data_type().clone(), true);
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap()
}

fn field(path: &[&str], ty: IcebergType) -> SchemaField {
    SchemaField {
        id: 7,
        path: ColumnPath(path.iter().map(|p| (*p).to_owned()).collect()),
        ty,
    }
}

/// The lower and upper bound of column 7.
fn bounds(b: &GeoBounds) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut m = FileMetrics::default();
    b.write_to(&mut m);
    assert_eq!(m.lower_bounds.len(), m.upper_bounds.len());
    Some((m.lower_bounds.remove(&7)?, m.upper_bounds.remove(&7)?))
}

fn bounds_of(ty: IcebergType, values: &[Vec<u8>]) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut b = GeoBounds::new(&[field(&["g"], ty)], |_| MetricsMode::Full);
    b.add(&batch("g", spatial(values, &vec![true; values.len()])));
    bounds(&b)
}

#[test]
fn a_bound_has_the_specs_layout() {
    type Case = (u32, [&'static [f64]; 2], [&'static [f64]; 2]);
    let cases: [Case; 4] = [
        (1, [&[1.0, 4.0], &[3.0, 2.0]], [&[1.0, 2.0], &[3.0, 4.0]]),
        (
            1001,
            [&[1.0, 2.0, 9.0], &[3.0, 4.0, 5.0]],
            [&[1.0, 2.0, 5.0], &[3.0, 4.0, 9.0]],
        ),
        (
            2001,
            [&[1.0, 2.0, 9.0], &[3.0, 4.0, 5.0]],
            [&[1.0, 2.0, f64::NAN, 5.0], &[3.0, 4.0, f64::NAN, 9.0]],
        ),
        (
            3001,
            [&[1.0, 2.0, 6.0, 9.0], &[3.0, 4.0, 7.0, 5.0]],
            [&[1.0, 2.0, 6.0, 5.0], &[3.0, 4.0, 7.0, 9.0]],
        ),
    ];
    for (code, points, corners) in cases {
        for ty in [IcebergType::Geometry, IcebergType::Geography] {
            assert_eq!(
                bounds_of(ty, &points.map(|p| point(code, p))),
                Some((doubles(corners[0]), doubles(corners[1]))),
                "{code}"
            );
        }
    }
}

#[test]
fn a_file_without_a_known_box_has_no_bounds() {
    let empty = point(1, &[f64::NAN, f64::NAN]);
    let line = [
        &[1][..],
        &2_u32.to_le_bytes(),
        &2_u32.to_le_bytes(),
        &doubles(&[0.0, 60.0, 90.0, 60.0]),
    ]
    .concat();
    assert_eq!(bounds_of(IcebergType::Geometry, &[]), None);
    assert_eq!(bounds_of(IcebergType::Geometry, &[empty]), None);
    assert_eq!(bounds_of(IcebergType::Geometry, &[vec![1]]), None);
    assert!(bounds_of(IcebergType::Geometry, std::slice::from_ref(&line)).is_some());
    assert_eq!(bounds_of(IcebergType::Geography, &[line]), None);
}

#[test]
fn null_rows_and_values_under_a_null_struct_count_for_nothing() {
    let far = point(1, &[100.0, 100.0]);
    let values = [point(1, &[1.0, 2.0]), far.clone(), far];
    let inner = spatial(&values, &[true, false, true]);
    let outer: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("g", inner.data_type().clone(), true)].into(),
        vec![inner],
        Some(NullBuffer::from(vec![true, true, false])),
    ));
    let rows = batch("st", outer);
    let fields = [field(&["st", "g"], IcebergType::Geometry)];
    let mut b = GeoBounds::new(&fields, |_| MetricsMode::Full);
    // Slices of one batch, as the writer hands them over.
    for row in 0..3 {
        b.add(&rows.slice(row, 1));
    }
    let corner = doubles(&[1.0, 2.0]);
    assert_eq!(bounds(&b), Some((corner.clone(), corner)));
}

#[test]
fn the_metrics_mode_decides() {
    let rows = batch("g", spatial(&[point(1, &[1.0, 2.0])], &[true]));
    for (mode, recorded) in [
        (MetricsMode::None, false),
        (MetricsMode::Counts, false),
        // A box has no prefix: it is whole under any length.
        (MetricsMode::Truncate(1), true),
        (MetricsMode::Full, true),
    ] {
        let mut b = GeoBounds::new(&[field(&["g"], IcebergType::Geometry)], |_| mode);
        b.add(&rows);
        assert_eq!(bounds(&b).is_some(), recorded, "{mode:?}");
    }
}
