// SPDX-License-Identifier: Apache-2.0
//! One test per guard of the summary, over made-up footers.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_io::{ColumnPath, Precision};

use super::*;

#[derive(Debug)]
struct Meta {
    schema: SchemaRef,
    groups: Vec<FileStatistics>,
}

impl FileMetadata for Meta {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn statistics(&self) -> FileStatistics {
        FileStatistics::unknown()
    }
    fn heap_size(&self) -> usize {
        0
    }
    fn unit_count(&self) -> Option<u64> {
        Some(self.groups.len() as u64)
    }
    fn unit_statistics(&self, index: usize) -> Option<&FileStatistics> {
        self.groups.get(index)
    }
}

fn schema(fields: &[(&str, ArrowType)]) -> SchemaRef {
    let fields: Vec<_> = fields
        .iter()
        .map(|(n, t)| Field::new(*n, t.clone(), true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// The bounds of a column, as the footer gives them.
type Bounds = Option<(Precision<ScalarValue>, Precision<ScalarValue>)>;

fn exact(lo: ScalarValue, hi: ScalarValue) -> Bounds {
    Some((Precision::Exact(lo), Precision::Exact(hi)))
}

fn int(lo: i32, hi: i32) -> Bounds {
    exact(ScalarValue::Int32(lo), ScalarValue::Int32(hi))
}

fn group(rows: u64, columns: Vec<(&str, Option<u64>, Bounds)>) -> FileStatistics {
    let mut s = FileStatistics::with_rows(Precision::Exact(rows));
    s.columns = columns
        .into_iter()
        .map(|(name, nulls, bounds)| {
            let mut c = ColumnStatistics::new(ColumnPath::new(name));
            c.null_count = nulls.map_or(Precision::Absent, Precision::Exact);
            if let Some((min, max)) = bounds {
                c.min = min;
                c.max = max;
            }
            c
        })
        .collect();
    s
}

/// The summary of column `a` of type `t` over `files`, whose own type is `t` too.
fn over(t: &ArrowType, files: Vec<Vec<FileStatistics>>) -> FooterSummary {
    let table = schema(&[("a", t.clone())]);
    let mut s = FooterSummary::new(&table);
    for groups in files {
        let schema = Arc::clone(&table);
        s.file(&table, &Meta { schema, groups });
    }
    s
}

fn ints(files: Vec<Vec<FileStatistics>>) -> (Option<Literal>, Option<(Literal, Literal)>) {
    let s = over(&ArrowType::Int32, files);
    (s.count("a"), s.bounds("a", &DataType::Integer))
}

#[test]
fn row_groups_and_files_are_merged() {
    let files = vec![
        vec![
            group(10, vec![("a", Some(1), int(5, 9))]),
            // Without a value, and without a row: neither has bounds.
            group(4, vec![("a", Some(4), None)]),
            group(0, vec![]),
        ],
        vec![],
        vec![group(
            3,
            vec![("b", None, None), ("a", Some(0), int(-2, 6))],
        )],
    ];
    let bounds = (Literal::Integer(-2), Literal::Integer(9));
    assert_eq!(ints(files), (Some(Literal::Long(12)), Some(bounds)));
}

#[test]
fn no_value_gives_null_bounds() {
    let null = Literal::Null(Some(DataType::Integer));
    let expected = |n| (Some(Literal::Long(n)), Some((null.clone(), null.clone())));
    assert_eq!(ints(vec![]), expected(0));
    let nulls = vec![vec![group(4, vec![("a", Some(4), None)])]];
    assert_eq!(ints(nulls), expected(0));
    // Not for a type whose bounds are never answered.
    let none = over(&ArrowType::Float64, vec![]);
    assert_eq!(none.bounds("a", &DataType::Double), None);
    assert_eq!(none.count("a"), Some(Literal::Long(0)));
    assert_eq!(none.count("missing"), None);
}

#[test]
fn a_row_group_that_proves_nothing_ends_the_answer() {
    let with = |g| vec![vec![group(10, vec![("a", Some(0), int(5, 9))]), g]];
    // No null count, one above the rows, no statistics of the column.
    for g in [
        group(2, vec![("a", None, int(1, 2))]),
        group(2, vec![("a", Some(3), int(1, 2))]),
        group(2, vec![("b", Some(0), int(1, 2))]),
    ] {
        assert_eq!(ints(with(g)), (None, None));
    }
    // No bounds, bounds that are estimates, bounds the wrong way round: the count stands.
    let estimate = Some((
        Precision::Inexact(ScalarValue::Int32(1)),
        Precision::Exact(ScalarValue::Int32(2)),
    ));
    for bounds in [None, estimate, int(2, 1)] {
        let (count, range) = ints(with(group(2, vec![("a", Some(0), bounds)])));
        assert_eq!((count, range), (Some(Literal::Long(12)), None));
    }
}

#[test]
fn values_the_scan_may_not_read_as_stored_have_no_count_either() {
    let old = [
        (
            ArrowType::Date32,
            DataType::Date,
            exact(ScalarValue::Date32(-141_428), ScalarValue::Date32(0)),
        ),
        (
            ArrowType::Timestamp(TimeUnit::Microsecond, None),
            DataType::TimestampNtz,
            exact(
                ScalarValue::TimestampMicros(-2_208_988_800_000_001),
                ScalarValue::TimestampMicros(0),
            ),
        ),
        // The footer's values do not fit the column's 8 bits.
        (ArrowType::Int8, DataType::Byte, None),
    ];
    for (t, kind, bounds) in old {
        let s = over(&t, vec![vec![group(2, vec![("a", Some(0), bounds)])]]);
        assert_eq!((s.count("a"), s.bounds("a", &kind)), (None, None), "{t}");
    }
    let first = exact(ScalarValue::Date32(-141_427), ScalarValue::Date32(0));
    let s = over(
        &ArrowType::Date32,
        vec![vec![group(2, vec![("a", Some(0), first)])]],
    );
    let bounds = (Literal::Date(-141_427), Literal::Date(0));
    assert_eq!(s.bounds("a", &DataType::Date), Some(bounds));
}

#[test]
fn a_decimal_outside_its_precision_has_no_bound() {
    let t = DecimalType::try_new(3, 1).expect("a decimal type");
    let d = |unscaled| ScalarValue::Decimal128 {
        unscaled,
        precision: 3,
        scale: 1,
    };
    let of = |hi| {
        let g = group(2, vec![("a", Some(0), exact(d(-5), d(hi)))]);
        over(&ArrowType::Decimal64(3, 1), vec![vec![g]]).bounds("a", &DataType::Decimal(t))
    };
    let literal = |unscaled| Literal::Decimal {
        unscaled,
        data_type: t,
    };
    assert_eq!(of(999), Some((literal(-5), literal(999))));
    assert_eq!(of(1000), None);
}

#[test]
fn the_file_must_hold_the_column_once_under_its_name_and_type() {
    let t = ArrowType::Int32;
    let table = schema(&[("a", t.clone())]);
    for file in [
        schema(&[("a", ArrowType::Int64)]),
        schema(&[("A", t.clone())]),
        schema(&[("a", t.clone()), ("A", t.clone())]),
        schema(&[("b", t.clone())]),
    ] {
        let mut s = FooterSummary::new(&table);
        let meta = Meta {
            schema: file,
            groups: vec![group(2, vec![("a", Some(0), int(1, 2))])],
        };
        s.file(&table, &meta);
        assert_eq!(s.count("a"), None, "{:?}", meta.schema);
        assert_eq!(s.bounds("a", &DataType::Integer), None);
    }
    // Found by field id, not by name.
    let id: HashMap<_, _> = [(FIELD_ID_KEY.to_owned(), "7".to_owned())].into();
    let by_id = Schema::new(vec![Field::new("a", t, true).with_metadata(id)]);
    assert_eq!(FooterSummary::new(&by_id).count("a"), None);
}
