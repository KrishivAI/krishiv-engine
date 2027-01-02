// SPDX-License-Identifier: Apache-2.0
//! [`ScanRequest`]: what a scan reads, built once per scan and immutable.
//!
//! The planner builds the **table-level** request (names and types of the
//! table schema). The framework maps it per file through the
//! [`SchemaMapper`](crate::SchemaMapper) into a **file-level** request (the
//! file's names and types), which is what a [`FileFormat`](crate::FileFormat)
//! sees: formats never resolve names, case rules, field ids or type widening.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, ListViewArray, MapArray,
    RecordBatch, RecordBatchOptions, StructArray,
};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};

use crate::error::{Result, internal};

/// Name of the row-index column a decoder appends when
/// [`MetadataCols::row_index`] is set (Spark's internal name for
/// `_metadata.row_index`): the row's position in the file, `Int64`, not null.
pub const ROW_INDEX_COLUMN: &str = "_tmp_metadata_row_index";

/// A column or nested struct field, from the top level down: `["a"]`,
/// `["a", "b"]`. Lists and maps are traversed implicitly (a path into a list
/// of structs names the struct's fields).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct ColumnPath(pub Vec<String>);

impl ColumnPath {
    /// A top-level column.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(vec![name.into()])
    }

    /// A nested field.
    #[must_use]
    pub fn nested<I, S>(parts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self(parts.into_iter().map(Into::into).collect())
    }

    /// The top-level column name (empty for an empty path).
    #[must_use]
    pub fn root(&self) -> &str {
        self.0.first().map_or("", String::as_str)
    }
}

impl fmt::Display for ColumnPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}]", self.0.join(", "))
    }
}

/// A literal in a pushed predicate or a statistic. Values use the physical
/// representation of their Arrow type; equality compares floats by bits.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ScalarValue {
    /// `NULL`.
    Null,
    /// `Boolean`.
    Boolean(bool),
    /// `Int8`.
    Int8(i8),
    /// `Int16`.
    Int16(i16),
    /// `Int32`.
    Int32(i32),
    /// `Int64`.
    Int64(i64),
    /// `Float32`.
    Float32(f32),
    /// `Float64`.
    Float64(f64),
    /// `Decimal128(precision, scale)`: the value is `unscaled * 10^-scale`.
    Decimal128 {
        /// The unscaled value.
        unscaled: i128,
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// A string (`Utf8`, `LargeUtf8`, `Utf8View`).
    Utf8(String),
    /// Bytes (`Binary`, `LargeBinary`, `BinaryView`).
    Binary(Vec<u8>),
    /// `Date32`: days since the epoch.
    Date32(i32),
    /// `Timestamp(Microsecond, _)`: microseconds since the epoch.
    TimestampMicros(i64),
    /// `Timestamp(Microsecond, None)` (`TIMESTAMP_NTZ`): microseconds of wall-clock time since the
    /// epoch. File pushdown reads it as [`ScalarValue::TimestampMicros`]; a data source filter keeps
    /// the two apart (Spark hands Python a naive `datetime` for it and an aware one for `TIMESTAMP`).
    TimestampNtzMicros(i64),
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float32(a), Self::Float32(b)) => a.to_bits() == b.to_bits(),
            (Self::Float64(a), Self::Float64(b)) => a.to_bits() == b.to_bits(),
            (Self::Null, Self::Null) => true,
            (Self::Boolean(a), Self::Boolean(b)) => a == b,
            (Self::Int8(a), Self::Int8(b)) => a == b,
            (Self::Int16(a), Self::Int16(b)) => a == b,
            (Self::Int32(a), Self::Int32(b)) | (Self::Date32(a), Self::Date32(b)) => a == b,
            (Self::Int64(a), Self::Int64(b))
            | (Self::TimestampMicros(a), Self::TimestampMicros(b))
            | (Self::TimestampNtzMicros(a), Self::TimestampNtzMicros(b)) => a == b,
            (
                Self::Decimal128 {
                    unscaled: a,
                    precision: pa,
                    scale: sa,
                },
                Self::Decimal128 {
                    unscaled: b,
                    precision: pb,
                    scale: sb,
                },
            ) => a == b && pa == pb && sa == sb,
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            _ => false,
        }
    }
}

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CmpOp {
    /// `=`.
    Eq,
    /// `<>`.
    NotEq,
    /// `<`.
    Lt,
    /// `<=`.
    LtEq,
    /// `>`.
    Gt,
    /// `>=`.
    GtEq,
}

impl CmpOp {
    /// The operator of `NOT (a op b)` for non-null operands.
    #[must_use]
    pub fn negate(self) -> Self {
        match self {
            Self::Eq => Self::NotEq,
            Self::NotEq => Self::Eq,
            Self::Lt => Self::GtEq,
            Self::LtEq => Self::Gt,
            Self::Gt => Self::LtEq,
            Self::GtEq => Self::Lt,
        }
    }
}

/// The collation of a string comparison. Statistics and dictionaries are
/// ordered by bytes, so only [`Collation::Utf8Binary`] can prune.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum Collation {
    /// `UTF8_BINARY` (byte order; also every non-string comparison).
    #[default]
    Utf8Binary,
    /// Any other collation, by Spark name (`UTF8_LCASE`, `UNICODE_CI`, ...).
    Other(String),
}

/// A typed predicate tree pushed into a scan. Pruning keeps a **superset**
/// of the matching rows; the `Filter` above the scan is always kept.
/// Comparisons follow SQL: a `NULL` operand never matches.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PushdownExpr {
    /// `column op value`.
    Cmp {
        /// The column.
        column: ColumnPath,
        /// The operator.
        op: CmpOp,
        /// The literal (never [`ScalarValue::Null`]: that comparison is
        /// always unknown and is not pushed).
        value: ScalarValue,
        /// The comparison's collation.
        collation: Collation,
    },
    /// `column IN (values)`.
    In {
        /// The column.
        column: ColumnPath,
        /// The literals (non-null).
        values: Vec<ScalarValue>,
        /// The comparison's collation.
        collation: Collation,
    },
    /// `column IS NULL`.
    IsNull(ColumnPath),
    /// `column IS NOT NULL`.
    IsNotNull(ColumnPath),
    /// `startswith(column, prefix)` / `column LIKE 'prefix%'`.
    StartsWith {
        /// The column.
        column: ColumnPath,
        /// The prefix.
        prefix: String,
        /// The comparison's collation.
        collation: Collation,
    },
    /// `contains(column, needle)` / `column LIKE '%needle%'`: statistics
    /// cannot answer it; stages that see values evaluate it.
    Contains {
        /// The column.
        column: ColumnPath,
        /// The substring.
        needle: String,
        /// The comparison's collation.
        collation: Collation,
    },
    /// Conjunction.
    And(Vec<PushdownExpr>),
    /// Disjunction.
    Or(Vec<PushdownExpr>),
    /// Negation.
    Not(Box<PushdownExpr>),
    /// A constant: `true` (every row matches) or `false` (none does). The
    /// schema mapper produces it, e.g. for a literal outside the file type.
    Constant(bool),
    /// `column`'s value, cast to the filter's key type, may be one of a
    /// runtime filter's keys (design P2-T163): statistics answer unknown;
    /// stages that see values (rows, dictionaries) evaluate it with
    /// [`KeyFilter::evaluate`](crate::KeyFilter::evaluate). Never in a plan.
    Membership {
        /// The column.
        column: ColumnPath,
        /// The filter's knowledge at one generation.
        filter: MembershipFilter,
    },
}

/// The [`KeyFilter`](crate::KeyFilter) of a [`PushdownExpr::Membership`], identified by
/// filter id and generation: two are equal when both are.
#[derive(Clone)]
pub struct MembershipFilter {
    /// The runtime filter.
    pub id: crate::FilterId,
    /// The generation `keys` were published as.
    pub generation: u64,
    /// The keys.
    pub keys: Arc<crate::KeyFilter>,
}

impl PartialEq for MembershipFilter {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.generation == other.generation
    }
}

impl fmt::Debug for MembershipFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RuntimeFilter {}@{}", self.id, self.generation)
    }
}

impl PushdownExpr {
    /// `column = value` with binary collation.
    #[must_use]
    pub fn eq(column: ColumnPath, value: ScalarValue) -> Self {
        Self::cmp(column, CmpOp::Eq, value)
    }

    /// `column op value` with binary collation.
    #[must_use]
    pub fn cmp(column: ColumnPath, op: CmpOp, value: ScalarValue) -> Self {
        Self::Cmp {
            column,
            op,
            value,
            collation: Collation::Utf8Binary,
        }
    }

    /// The expression with negations pushed to the leaves (negation normal
    /// form), so pruning never has to negate a three-valued answer. A
    /// negated `IN` becomes a conjunction of `<>`; a negated `StartsWith`,
    /// `Contains` or `Membership` stays a `Not` leaf (pruning answers
    /// unknown for it).
    #[must_use]
    pub fn to_nnf(&self) -> Self {
        self.nnf(false)
    }

    fn nnf(&self, negate: bool) -> Self {
        match (self, negate) {
            (Self::Not(inner), n) => inner.nnf(!n),
            (Self::And(xs), false) => Self::And(xs.iter().map(|x| x.nnf(false)).collect()),
            (Self::And(xs), true) => Self::Or(xs.iter().map(|x| x.nnf(true)).collect()),
            (Self::Or(xs), false) => Self::Or(xs.iter().map(|x| x.nnf(false)).collect()),
            (Self::Or(xs), true) => Self::And(xs.iter().map(|x| x.nnf(true)).collect()),
            (Self::Constant(b), n) => Self::Constant(*b != n),
            (Self::IsNull(c), true) => Self::IsNotNull(c.clone()),
            (Self::IsNotNull(c), true) => Self::IsNull(c.clone()),
            (
                Self::Cmp {
                    column,
                    op,
                    value,
                    collation,
                },
                true,
            ) => Self::Cmp {
                column: column.clone(),
                op: op.negate(),
                value: value.clone(),
                collation: collation.clone(),
            },
            (
                Self::In {
                    column,
                    values,
                    collation,
                },
                true,
            ) => Self::And(
                values
                    .iter()
                    .map(|v| Self::Cmp {
                        column: column.clone(),
                        op: CmpOp::NotEq,
                        value: v.clone(),
                        collation: collation.clone(),
                    })
                    .collect(),
            ),
            (
                leaf @ (Self::StartsWith { .. } | Self::Contains { .. } | Self::Membership { .. }),
                true,
            ) => Self::Not(Box::new(leaf.clone())),
            (leaf, false) => leaf.clone(),
        }
    }

    /// Every column the expression reads.
    #[must_use]
    pub fn columns(&self) -> Vec<&ColumnPath> {
        let mut out = Vec::new();
        self.collect_columns(&mut out);
        out
    }

    /// The expression with every column path replaced by `f` of it.
    #[must_use]
    pub fn map_columns(&self, f: &dyn Fn(&ColumnPath) -> ColumnPath) -> Self {
        match self {
            Self::Cmp {
                column,
                op,
                value,
                collation,
            } => Self::Cmp {
                column: f(column),
                op: *op,
                value: value.clone(),
                collation: collation.clone(),
            },
            Self::In {
                column,
                values,
                collation,
            } => Self::In {
                column: f(column),
                values: values.clone(),
                collation: collation.clone(),
            },
            Self::StartsWith {
                column,
                prefix,
                collation,
            } => Self::StartsWith {
                column: f(column),
                prefix: prefix.clone(),
                collation: collation.clone(),
            },
            Self::Contains {
                column,
                needle,
                collation,
            } => Self::Contains {
                column: f(column),
                needle: needle.clone(),
                collation: collation.clone(),
            },
            Self::Membership { column, filter } => Self::Membership {
                column: f(column),
                filter: filter.clone(),
            },
            Self::IsNull(c) => Self::IsNull(f(c)),
            Self::IsNotNull(c) => Self::IsNotNull(f(c)),
            Self::And(xs) => Self::And(xs.iter().map(|x| x.map_columns(f)).collect()),
            Self::Or(xs) => Self::Or(xs.iter().map(|x| x.map_columns(f)).collect()),
            Self::Not(x) => Self::Not(Box::new(x.map_columns(f))),
            Self::Constant(b) => Self::Constant(*b),
        }
    }

    fn collect_columns<'a>(&'a self, out: &mut Vec<&'a ColumnPath>) {
        match self {
            Self::Cmp { column, .. }
            | Self::In { column, .. }
            | Self::StartsWith { column, .. }
            | Self::Contains { column, .. }
            | Self::Membership { column, .. }
            | Self::IsNull(column)
            | Self::IsNotNull(column) => out.push(column),
            Self::And(xs) | Self::Or(xs) => xs.iter().for_each(|x| x.collect_columns(out)),
            Self::Not(x) => x.collect_columns(out),
            Self::Constant(_) => {}
        }
    }
}

/// File-relative rows to read: sorted, disjoint, non-empty ranges of row
/// positions. Deletion vectors, positional deletes and index evaluators
/// produce it; formats that cannot skip rows still honour it by filtering.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RowSelection {
    ranges: Vec<Range<u64>>,
}

impl RowSelection {
    /// The selection of `ranges` (any order, may overlap or be empty).
    #[must_use]
    pub fn from_ranges(ranges: impl IntoIterator<Item = Range<u64>>) -> Self {
        let mut v: Vec<Range<u64>> = ranges.into_iter().filter(|r| r.start < r.end).collect();
        v.sort_by_key(|r| r.start);
        let mut out: Vec<Range<u64>> = Vec::with_capacity(v.len());
        for r in v {
            match out.last_mut() {
                Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
                _ => out.push(r),
            }
        }
        Self { ranges: out }
    }

    /// Every row in `0..rows` except those listed (a deletion vector).
    #[must_use]
    pub fn excluding(rows: u64, deleted: impl IntoIterator<Item = u64>) -> Self {
        let mut del: Vec<u64> = deleted.into_iter().filter(|r| *r < rows).collect();
        del.sort_unstable();
        del.dedup();
        let mut ranges = Vec::with_capacity(del.len() + 1);
        let mut at = 0;
        for d in del {
            if d > at {
                ranges.push(at..d);
            }
            at = d + 1;
        }
        if at < rows {
            ranges.push(at..rows);
        }
        Self { ranges }
    }

    /// The selected ranges, sorted and disjoint.
    #[must_use]
    pub fn ranges(&self) -> &[Range<u64>] {
        &self.ranges
    }

    /// Whether row `row` is selected.
    #[must_use]
    pub fn contains(&self, row: u64) -> bool {
        let i = self.ranges.partition_point(|r| r.end <= row);
        self.ranges.get(i).is_some_and(|r| r.start <= row)
    }

    /// Selected rows within `window`, as ranges relative to `window.start`.
    #[must_use]
    pub fn within(&self, window: Range<u64>) -> Vec<Range<u64>> {
        let i = self.ranges.partition_point(|r| r.end <= window.start);
        self.ranges[i..]
            .iter()
            .take_while(|r| r.start < window.end)
            .map(|r| r.start.max(window.start) - window.start..r.end.min(window.end) - window.start)
            .collect()
    }

    /// Number of selected rows.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        self.ranges.iter().map(|r| r.end - r.start).sum()
    }

    /// Rows selected by both.
    #[must_use]
    pub fn intersect(&self, other: &Self) -> Self {
        let mut out = Vec::new();
        let (mut i, mut j) = (0, 0);
        while let (Some(a), Some(b)) = (self.ranges.get(i), other.ranges.get(j)) {
            let (s, e) = (a.start.max(b.start), a.end.min(b.end));
            if s < e {
                out.push(s..e);
            }
            if a.end < b.end {
                i += 1;
            } else {
                j += 1;
            }
        }
        Self { ranges: out }
    }
}

/// Whether a format may evaluate the predicate while decoding (late
/// materialisation). The decision rule (P2-T087) lives in the policy, never
/// in formats; formats without late materialisation ignore it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RowFilterPolicy {
    /// Never evaluate rows in the format.
    Off,
    /// Always evaluate the predicate in the format.
    On,
    /// Let the policy decide per file or unit (the default).
    #[default]
    Auto,
}

/// What a scan's row-level stages (late materialisation in the format,
/// the executor's runtime-filter row stage) may drop rows by. Pruning of
/// whole units (files, row groups, pages) always uses
/// [`ScanRequest::predicate`].
///
/// A filter above the scan sees every row the scan returns, its conjuncts
/// in written order. When a conjunct may raise an error (an ANSI cast, an
/// interval operand), a row dropped early is a row it never sees, so the
/// error would be lost: then rows may only be dropped by the conjuncts
/// written before it, and only where one of them is FALSE.
#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub enum RowLevel {
    /// Row stages may evaluate the whole `predicate` and the runtime
    /// filters (no conjunct above the scan can raise).
    #[default]
    Full,
    /// Row stages may evaluate only this predicate, and no runtime filter.
    /// It is never NULL on a row (a format may keep only the rows it may
    /// be TRUE on). `None`: no row is dropped at row level.
    Prefix(Option<PushdownExpr>),
}

impl RowLevel {
    /// The predicate row stages may evaluate, given the scan's `predicate`.
    #[must_use]
    pub fn predicate<'a>(
        &'a self,
        predicate: Option<&'a PushdownExpr>,
    ) -> Option<&'a PushdownExpr> {
        match self {
            Self::Full => predicate,
            Self::Prefix(p) => p.as_ref(),
        }
    }

    /// Whether row stages may evaluate runtime filters.
    #[must_use]
    pub const fn runtime_filters(&self) -> bool {
        matches!(self, Self::Full)
    }

    /// Whether a runtime filter on a partition column may prune files and
    /// splits before any is opened. `spark_dpp`: the filter is one Spark
    /// plans as dynamic partition pruning, which it evaluates before files
    /// are listed, so a conjunct above that may raise never sees the rows
    /// of the partitions it drops. Under [`Self::Prefix`] only those may
    /// prune; under [`Self::Full`] every one may.
    #[must_use]
    pub const fn partition_runtime_filters(&self, spark_dpp: bool) -> bool {
        match self {
            Self::Full => true,
            Self::Prefix(_) => spark_dpp,
        }
    }
}

/// The `_metadata` columns a scan returns. The constant ones are appended by
/// the framework; `row_index` needs the decoder (only it knows positions),
/// which appends [`ROW_INDEX_COLUMN`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per Spark `_metadata` field, as Spark exposes them"
)]
pub struct MetadataCols {
    /// `_metadata.file_path`.
    pub file_path: bool,
    /// `_metadata.file_name`.
    pub file_name: bool,
    /// `_metadata.file_size`.
    pub file_size: bool,
    /// `_metadata.file_block_start`.
    pub file_block_start: bool,
    /// `_metadata.file_block_length`.
    pub file_block_length: bool,
    /// `_metadata.file_modification_time`.
    pub file_modification_time: bool,
    /// `_metadata.row_index` (formats with [`Capabilities::row_index`](crate::Capabilities)).
    pub row_index: bool,
}

/// How table columns find their file columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldMapping {
    /// By name, as Spark file sources: exact when `case_sensitive`
    /// (`spark.sql.caseSensitive`), else case-insensitive with an error on
    /// ambiguity.
    ByName {
        /// `spark.sql.caseSensitive`.
        case_sensitive: bool,
    },
    /// By name, for a table format whose later writes may change the type of a
    /// top-level column (Apache Hudi): numbers in older files are also read as text, whole
    /// numbers as `float` and `double`, and a `float` as the `double` with the same digits. No
    /// predicate is pushed onto a column read that way.
    ByNameChangedTypes {
        /// As in [`Self::ByName`]: the format says it for a table whose columns differ only in case.
        case_sensitive: bool,
    },
    /// By field id ([`FIELD_ID_KEY`](crate::FIELD_ID_KEY) in both schemas'
    /// field metadata), as Iceberg: renames and reorders are free. A table
    /// field without an id is matched by name (Spark 4.2).
    FieldId,
    /// By field id as [`Self::FieldId`], for a table format whose files may
    /// have been written without ids (Iceberg tables imported from Hive): a
    /// file with no field id anywhere is read as the [`WithoutFieldIds`]
    /// says. A file with any id is read by id only.
    FieldIdOr(WithoutFieldIds),
    /// Delta column mapping: by `delta.columnMapping.physicalName` (name
    /// mode) or `delta.columnMapping.id` (id mode) of the table field.
    DeltaColumnMapping {
        /// Id mode (else name mode).
        by_id: bool,
    },
}

/// How [`FieldMapping::FieldIdOr`] reads a file that has no field id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WithoutFieldIds {
    /// Its top-level columns have the ids 1..n by position, nested fields
    /// none (Iceberg's `ParquetSchemaUtil.addFallbackIds`, FC S4).
    Position,
    /// Its fields take the ids the name mapping gives their names (Iceberg's
    /// `schema.name-mapping.default`, `ApplyNameMapping`); an unmapped field
    /// has none and is not read.
    Names(Arc<crate::NameMapping>),
    /// The file is refused (`KRISHIV_UNSUPPORTED_FEATURE`): the table names
    /// a rule this reader does not apply.
    Refuse,
}

impl Default for FieldMapping {
    fn default() -> Self {
        Self::ByName {
            case_sensitive: false,
        }
    }
}

/// What a [`VariantField`] holds (design 0.4-VS1 §3).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VariantFieldKind {
    /// The extracted value, cast to [`VariantField::data_type`].
    Value,
    /// Spark 4.3's `deferCastError` companion: a `STRING` with the cast
    /// error of the named sibling field, `NULL` where that cast succeeds.
    CastErrorFor(String),
}

/// One extraction a scan decodes from a variant column: Spark's
/// `RequestedVariantField` (`variant_get(v, path, data_type)` with its
/// `failOnError` and `timeZoneId`). A path of `$` with type `VARIANT` is the
/// whole value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VariantField {
    /// What the field holds.
    pub kind: VariantFieldKind,
    /// The `variant_get` path, as written (`$.a[1]`); foldable.
    pub path: String,
    /// The Spark type of the result.
    pub data_type: krishiv_types::DataType,
    /// Strict (`variant_get`, `CAST`) rather than `try_`.
    pub fail_on_error: bool,
    /// The session time zone of the cast (Spark's `timeZoneId`).
    pub time_zone: String,
}

/// The extractions of one variant column (design 0.4-VS1 §3): the scan
/// returns the column as a struct of fields `"0"`, `"1"`, ... in
/// [`Self::fields`] order instead of the variant, and a `NULL` variant as a
/// `NULL` struct. With no field the struct is `__placeholder_field__:
/// boolean` (only nullness is read).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VariantRequest {
    /// The variant column, top level or inside structs.
    pub column: ColumnPath,
    /// The distinct extractions, in output order.
    pub fields: Vec<VariantField>,
}

/// The struct field name of a request with no extraction (Spark's
/// `PushVariantIntoScan` placeholder).
pub const VARIANT_PLACEHOLDER_FIELD: &str = "__placeholder_field__";

impl VariantField {
    /// Whether extracting this field can raise on some row: a strict cast
    /// to a type other than `VARIANT` or `STRING` (every variant value has
    /// one of those). A scan that reads such a field evaluates it on every
    /// row it reads, as Spark's reader does, so it may drop no row that a
    /// plan above could not drop (no late materialisation, no runtime
    /// filter at row or row-group level).
    #[must_use]
    pub fn may_raise(&self) -> bool {
        self.fail_on_error
            && !matches!(
                self.data_type,
                krishiv_types::DataType::Variant | krishiv_types::DataType::String
            )
    }
}

impl VariantRequest {
    /// Whether any extraction of this column can raise
    /// ([`VariantField::may_raise`]).
    #[must_use]
    pub fn may_raise(&self) -> bool {
        self.fields.iter().any(VariantField::may_raise)
    }

    /// The Arrow type the scan returns for this column: a struct of the
    /// fields `"0"`, `"1"`, ... (or the placeholder), each nullable.
    #[must_use]
    pub fn output_type(&self) -> DataType {
        if self.fields.is_empty() {
            return DataType::Struct(Fields::from(vec![Field::new(
                VARIANT_PLACEHOLDER_FIELD,
                DataType::Boolean,
                true,
            )]));
        }
        DataType::Struct(
            self.fields
                .iter()
                .enumerate()
                // As the plan's struct type converts (a variant field carries
                // its extension name, which a nested declared type compares).
                .map(|(i, f)| f.data_type.to_arrow_field(i.to_string(), true))
                .collect(),
        )
    }
}

/// What a scan reads. Built once per scan by the planner, immutable.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScanRequest {
    /// The schema the projection and predicate refer to: the table schema
    /// (table level) or the file schema (file level, after mapping).
    pub table_schema: SchemaRef,
    /// Columns to read, nested paths allowed (nested-schema pruning). Empty
    /// reads no column: the batches carry row counts only.
    pub projection: Vec<ColumnPath>,
    /// Pushed predicate (pruning only: a superset of matching rows).
    pub predicate: Option<PushdownExpr>,
    /// Runtime filters (design P2-T163) on this level's columns, re-read
    /// at unit boundaries.
    pub dynamic: Vec<crate::ScanFilter>,
    /// File-relative rows to read.
    pub selection: Option<RowSelection>,
    /// Late-materialisation policy.
    pub row_filter: RowFilterPolicy,
    /// How a [`RowFilterPolicy::Auto`] filter starts: what an earlier piece
    /// of this file last measured
    /// ([`ScanStream::row_filter_measured`](crate::ScanStream::row_filter_measured)),
    /// `None` for the format's first guess.
    pub row_filter_start: Option<bool>,
    /// What row-level stages may drop rows by.
    pub row_level: RowLevel,
    /// Most rows needed (a pushed `LIMIT` without a filter in between);
    /// a hint, never a reason to return fewer rows than exist.
    pub limit: Option<u64>,
    /// `_metadata` columns.
    pub metadata_cols: MetadataCols,
    /// Column resolution between table and file.
    pub mapping: FieldMapping,
    /// The scan's `spark.sql.caseSensitive` for a format that matches names
    /// of its own (a CSV header), set on a file-level request, whose
    /// `mapping` is always exact. `None`: as `mapping` says.
    pub name_case: Option<bool>,
    /// Variant columns read as extractions (design 0.4-VS1): each column
    /// here is also in `projection`, and the scan returns it as
    /// [`VariantRequest::output_type`]. Empty reads variants whole.
    pub variant_requests: Vec<VariantRequest>,
    /// Conjuncts on the fields of [`variant_requests`](Self::variant_requests)
    /// (column path: the variant column, then the field's index), used only to
    /// skip row groups by shredded statistics. The reader skips a unit only
    /// when no requested field can raise in it.
    pub variant_predicates: Vec<PushdownExpr>,
    /// The table's partition columns, which are not in `table_schema` (a
    /// format that checks its data schema needs to know which columns a
    /// partition column replaced).
    pub partition_columns: Vec<String>,
}

impl ScanRequest {
    /// Reads `projection` of `table_schema`, with every other field at its
    /// default.
    #[must_use]
    pub fn new(table_schema: SchemaRef, projection: Vec<ColumnPath>) -> Self {
        Self {
            table_schema,
            projection,
            predicate: None,
            dynamic: Vec::new(),
            selection: None,
            row_filter: RowFilterPolicy::Auto,
            row_filter_start: None,
            row_level: RowLevel::Full,
            limit: None,
            metadata_cols: MetadataCols::default(),
            mapping: FieldMapping::default(),
            name_case: None,
            variant_requests: Vec::new(),
            variant_predicates: Vec::new(),
            partition_columns: Vec::new(),
        }
    }

    /// Whether names a format matches itself are compared case-sensitively.
    #[must_use]
    pub fn names_case_sensitive(&self) -> bool {
        self.name_case.unwrap_or(matches!(
            self.mapping,
            FieldMapping::ByName {
                case_sensitive: true
            } | FieldMapping::ByNameChangedTypes {
                case_sensitive: true
            }
        ))
    }

    /// Reads every column of `table_schema`.
    #[must_use]
    pub fn all(table_schema: SchemaRef) -> Self {
        let projection = table_schema
            .fields()
            .iter()
            .map(|f| ColumnPath::new(f.name()))
            .collect();
        Self::new(table_schema, projection)
    }

    /// The schema of the decoded batches: the projection of `table_schema`
    /// (see [`project_schema`]), plus [`ROW_INDEX_COLUMN`] when requested.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if a path does not exist in `table_schema`.
    pub fn output_schema(&self) -> Result<SchemaRef> {
        let mut projected = project_schema(&self.table_schema, &self.projection)?;
        if !self.variant_requests.is_empty() {
            projected = with_variant_outputs(&projected, &self.variant_requests)?;
        }
        if !self.metadata_cols.row_index {
            return Ok(projected);
        }
        let mut fields: Vec<Field> = projected
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(ROW_INDEX_COLUMN, DataType::Int64, false));
        Ok(Arc::new(Schema::new_with_metadata(
            fields,
            projected.metadata().clone(),
        )))
    }
}

/// `schema` with each column of `requests` (top level or inside structs)
/// typed as its [`VariantRequest::output_type`] instead of the variant.
///
/// # Errors
/// `INTERNAL_ERROR` if a request's column is not in `schema` or its path
/// crosses something other than a struct.
pub(crate) fn with_variant_outputs(
    schema: &Schema,
    requests: &[VariantRequest],
) -> Result<SchemaRef> {
    let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    for r in requests {
        let missing = || {
            internal(format!(
                "variant request column {} is not in the schema",
                r.column
            ))
        };
        let (first, rest) = r.column.0.split_first().ok_or_else(missing)?;
        let f = fields
            .iter_mut()
            .find(|f| f.name() == first)
            .ok_or_else(missing)?;
        *f = Arc::new(variant_output_field(f, rest, &r.output_type()).ok_or_else(missing)?);
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// `field` with its descendant at `rest` (itself when empty) typed `to`;
/// `None` when the path leaves the structs.
fn variant_output_field(field: &Field, rest: &[String], to: &DataType) -> Option<Field> {
    let Some((name, rest)) = rest.split_first() else {
        // A fresh field: the variant's own metadata does not describe it.
        return Some(Field::new(field.name(), to.clone(), field.is_nullable()));
    };
    let DataType::Struct(children) = field.data_type() else {
        return None;
    };
    let mut found = false;
    let children = children
        .iter()
        .map(|c| {
            if c.name() == name {
                found = true;
                variant_output_field(c, rest, to).map(Arc::new)
            } else {
                Some(Arc::clone(c))
            }
        })
        .collect::<Option<Fields>>()?;
    found.then(|| field.clone().with_data_type(DataType::Struct(children)))
}

/// The schema holding exactly the fields named by `paths`: top-level columns
/// in order of their first path, nested struct fields in schema order, a
/// path that stops at a struct keeps it whole. Lists and maps are
/// traversed implicitly.
///
/// # Errors
/// `INTERNAL_ERROR` if a path does not exist in `schema`.
pub fn project_schema(schema: &Schema, paths: &[ColumnPath]) -> Result<SchemaRef> {
    let mut order: Vec<usize> = Vec::new();
    for p in paths {
        let i = schema
            .index_of(p.root())
            .map_err(|_| internal(format!("projected column {p} is not in the schema")))?;
        if !order.contains(&i) {
            order.push(i);
        }
    }
    let mut fields = Vec::with_capacity(order.len());
    for i in order {
        let field = schema.field(i);
        let subs: Vec<&[String]> = paths
            .iter()
            .filter(|p| p.root() == field.name())
            .map(|p| &p.0[1..])
            .collect();
        fields.push(project_field(field, &subs)?);
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// `batch` holding exactly the fields named by `paths`, as
/// [`project_schema`] shapes its schema: nested struct fields are pruned
/// (zero-copy) through structs, lists and maps.
///
/// # Errors
/// `INTERNAL_ERROR` if a path does not exist in the batch's schema.
pub fn project_batch(batch: &RecordBatch, paths: &[ColumnPath]) -> Result<RecordBatch> {
    Projector::new(paths).project(batch)
}

/// [`project_batch`] for a stream of batches that share one schema: the projected schema and the
/// column positions are worked out for the first batch and reused while the input schema stays
/// the same (decoders emit one schema for a whole file), instead of rebuilt for every batch.
#[derive(Debug)]
pub(crate) struct Projector {
    paths: Vec<ColumnPath>,
    /// The input schema the cached plan was made for, the projected schema, and each projected
    /// column's index in the input.
    cached: Option<(SchemaRef, SchemaRef, Vec<usize>)>,
}

impl Projector {
    /// A projector for `paths`.
    #[must_use]
    pub(crate) fn new(paths: &[ColumnPath]) -> Self {
        Self {
            paths: paths.to_vec(),
            cached: None,
        }
    }

    /// `batch` projected to the paths.
    ///
    /// # Errors
    /// A path that is not in the batch's schema.
    pub(crate) fn project(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let reusable = self.cached.as_ref().is_some_and(|(input, _, _)| {
            Arc::ptr_eq(input, batch.schema_ref()) || input == batch.schema_ref()
        });
        if !reusable {
            let schema = project_schema(batch.schema_ref(), &self.paths)?;
            let indices = schema
                .fields()
                .iter()
                .map(|f| {
                    batch
                        .schema_ref()
                        .index_of(f.name())
                        .map_err(|e| internal(e.to_string()))
                })
                .collect::<Result<Vec<_>>>()?;
            self.cached = Some((Arc::clone(batch.schema_ref()), schema, indices));
        }
        let Some((_, schema, indices)) = &self.cached else {
            return Err(internal("projector without a plan"));
        };
        let columns = schema
            .fields()
            .iter()
            .zip(indices)
            .map(|(f, &i)| prune_array(batch.column(i), f.data_type()))
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| internal(format!("projected batch is invalid: {e}")))
    }
}

/// `array` with its nested struct fields pruned to `want`'s.
fn prune_array(array: &ArrayRef, want: &DataType) -> Result<ArrayRef> {
    if array.data_type() == want {
        return Ok(Arc::clone(array));
    }
    let bad = |e: arrow_schema::ArrowError| internal(format!("cannot prune a nested column: {e}"));
    Ok(match (array.data_type(), want) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let s = array.as_struct();
            let children = fields
                .iter()
                .map(|f| {
                    let c = s.column_by_name(f.name()).ok_or_else(|| {
                        internal(format!("no struct field {} to project", f.name()))
                    })?;
                    prune_array(c, f.data_type())
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new_with_length(
                    fields.clone(),
                    children,
                    s.nulls().cloned(),
                    s.len(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::List(_), DataType::List(f)) => {
            let l = array.as_list::<i32>();
            let values = prune_array(l.values(), f.data_type())?;
            Arc::new(
                ListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let l = array.as_list::<i64>();
            let values = prune_array(l.values(), f.data_type())?;
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::Map(_, _), DataType::Map(f, sorted)) => {
            let m = array.as_map();
            let entries: ArrayRef = Arc::new(m.entries().clone());
            let entries = prune_array(&entries, f.data_type())?;
            Arc::new(
                MapArray::try_new(
                    Arc::clone(f),
                    m.offsets().clone(),
                    entries.as_struct().clone(),
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(bad)?,
            )
        }
        (DataType::ListView(_), DataType::ListView(f)) => {
            let l = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| internal("a list view column is not a ListViewArray"))?;
            let values = prune_array(l.values(), f.data_type())?;
            Arc::new(
                ListViewArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    l.sizes().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(bad)?,
            )
        }
        (DataType::FixedSizeList(_, n), DataType::FixedSizeList(f, _)) => {
            let l = array.as_fixed_size_list();
            let values = prune_array(l.values(), f.data_type())?;
            Arc::new(
                FixedSizeListArray::try_new(Arc::clone(f), *n, values, l.nulls().cloned())
                    .map_err(bad)?,
            )
        }
        (have, _) => {
            return Err(internal(format!("cannot prune a {have} column to {want}")));
        }
    })
}

/// `field` pruned to the sub-paths `subs` (an empty sub-path keeps it whole).
fn project_field(field: &Field, subs: &[&[String]]) -> Result<Field> {
    if subs.iter().any(|s| s.is_empty()) {
        return Ok(field.clone());
    }
    let data_type = project_type(field.data_type(), subs, field.name())?;
    Ok(field.clone().with_data_type(data_type))
}

fn project_type(data_type: &DataType, subs: &[&[String]], name: &str) -> Result<DataType> {
    match data_type {
        DataType::Struct(children) => {
            let mut kept = Vec::new();
            for child in children {
                let child_subs: Vec<&[String]> = subs
                    .iter()
                    .filter(|s| s.first().is_some_and(|n| n == child.name()))
                    .map(|s| &s[1..])
                    .collect();
                if !child_subs.is_empty() {
                    kept.push(project_field(child, &child_subs)?);
                }
            }
            let named: std::collections::BTreeSet<&String> =
                subs.iter().filter_map(|s| s.first()).collect();
            if kept.len() != named.len() {
                return Err(internal(format!(
                    "a nested projection of {name} names a field that does not exist"
                )));
            }
            Ok(DataType::Struct(Fields::from(kept)))
        }
        DataType::List(f) => Ok(DataType::List(Arc::new(project_field(f, subs)?))),
        DataType::LargeList(f) => Ok(DataType::LargeList(Arc::new(project_field(f, subs)?))),
        DataType::ListView(f) => Ok(DataType::ListView(Arc::new(project_field(f, subs)?))),
        DataType::FixedSizeList(f, n) => Ok(DataType::FixedSizeList(
            Arc::new(project_field(f, subs)?),
            *n,
        )),
        DataType::Map(entries, sorted) => {
            // Paths into a map name the value's fields.
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(internal(format!("map {name} has no key/value struct")));
            };
            let (Some(k), Some(v)) = (kv.first(), kv.get(1)) else {
                return Err(internal(format!("map {name} has no key/value struct")));
            };
            let v = project_field(v, subs)?;
            let kv = DataType::Struct(Fields::from(vec![k.as_ref().clone(), v]));
            Ok(DataType::Map(
                Arc::new(entries.as_ref().clone().with_data_type(kv)),
                *sorted,
            ))
        }
        _ => Err(internal(format!(
            "cannot project into non-nested column {name}"
        ))),
    }
}

#[cfg(test)]
mod variant_request_tests {
    use super::*;

    fn field(path: &str, data_type: krishiv_types::DataType) -> VariantField {
        VariantField {
            kind: VariantFieldKind::Value,
            path: path.into(),
            data_type,
            fail_on_error: true,
            time_zone: "UTC".into(),
        }
    }

    #[test]
    fn output_type_numbers_fields_in_order() {
        let r = VariantRequest {
            column: ColumnPath::new("v"),
            fields: vec![
                field("$.a", krishiv_types::DataType::Integer),
                field("$", krishiv_types::DataType::String),
            ],
        };
        let DataType::Struct(fields) = r.output_type() else {
            panic!("not a struct");
        };
        let names: Vec<_> = fields.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["0", "1"]);
        assert_eq!(fields[0].data_type(), &DataType::Int32);
        assert!(fields.iter().all(|f| f.is_nullable()));
    }

    #[test]
    fn output_type_fields_convert_as_the_plan_types_do() {
        // A whole-variant field keeps the variant's extension name, so a
        // struct holding the request compares equal to the plan's type.
        let r = VariantRequest {
            column: ColumnPath::nested(["s", "x"]),
            fields: vec![field("$", krishiv_types::DataType::Variant)],
        };
        let want = krishiv_types::DataType::Struct(krishiv_types::StructType::new([
            krishiv_types::StructField::new("0", krishiv_types::DataType::Variant, true),
        ]))
        .to_arrow();
        assert_eq!(r.output_type(), want);
    }

    #[test]
    fn output_type_without_fields_is_the_placeholder() {
        let r = VariantRequest {
            column: ColumnPath::nested(["s", "v"]),
            fields: Vec::new(),
        };
        let DataType::Struct(fields) = r.output_type() else {
            panic!("not a struct");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].name(), VARIANT_PLACEHOLDER_FIELD);
        assert_eq!(fields[0].data_type(), &DataType::Boolean);
    }

    #[test]
    fn new_request_reads_variants_whole() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        assert!(ScanRequest::all(schema).variant_requests.is_empty());
    }
}
