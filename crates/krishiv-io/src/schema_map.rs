// SPDX-License-Identifier: Apache-2.0
//! The shared [`SchemaMapper`]: schema evolution and case rules, once for
//! every format.
//!
//! For one file it resolves each projected table column to a file column
//! ([`FieldMapping`]: by name with Spark's case rules, by field id, or by
//! Delta column mapping), then:
//! - maps the **request** to the file ([`SchemaMapper::file_request`]): the
//!   projection in file names (nested pruning kept), and the predicate
//!   **re-typed to the file's types before pruning** (a literal outside the
//!   file type's range makes the comparison constant, never a cast error:
//!   `int_col = 3e9` on an `INT32` column matches nothing);
//! - maps every decoded **batch** back ([`SchemaMapper::map_batch`]): a
//!   missing column, struct field or nested field reads as its initial
//!   default ([`crate::INITIAL_DEFAULT_KEY`]), without one as null
//!   (recursively through structs, lists and maps), legal widenings are
//!   cast, and the result has the table's names and types made nullable
//!   (Spark reads file sources with `asNullable`).
//!
//! Legal type changes (file → table): integer widening, integers and
//! `float` to `double`, integers and decimals to a decimal that holds them,
//! `date` to `timestamp_ntz` (Spark 4's Parquet type widening), the string,
//! binary and timestamp representations of one Spark type (zone labels;
//! `timestamp_ntz` and `timestamp` read as each other with the stored
//! microseconds unchanged, as Spark 4.2 does), and integer
//! narrowing (`int` read as `smallint`, as Spark's Parquet reader allows;
//! a value that does not fit is a `CAST_OVERFLOW` error, where Spark wraps
//! silently). An ANSI interval's stored integer reads as that integer (a
//! year-month interval as an `int`, a day-time one as a `bigint`), and the
//! other way round, as Spark's Parquet reader goes by the physical type.
//! Fixed-length bytes read as `binary`; in a table that matches columns by
//! field id (Iceberg), 16 of them also read as a `string`, a UUID's text.
//! Anything else is `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`.
//! Case-insensitive resolution matching several fields is
//! `FAILED_READ_FILE.NO_HINT` caused by Spark's duplicate-field error
//! (`_LEGACY_ERROR_TEMP_2093`), as Spark 4.2 reports it. A stored struct none
//! of whose requested fields exists reads as a struct of nulls (null where
//! the stored struct is null), as in Spark 4.2.
//!
//! An ORC file whose columns are all named `_col0`, `_col1`, … (Hive before
//! 2.0 wrote no names) is read by position, not by name: its schema carries
//! [`BY_POSITION_KEY`] and the k-th column of the table is its k-th column
//! (Spark's `OrcUtils.requestedColumnIds`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType, Float32Type,
    Int8Type, Int16Type, Int32Type, Int64Type, IntervalYearMonthType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, MapArray, PrimitiveArray, RecordBatch, RecordBatchOptions,
    StringArray, StringViewArray, StructArray,
};
use arrow_schema::{
    ArrowError, DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use krishiv_common::error::{
    CastOverflow, DatetimeOverflow, FailedReadFileNoHint, InvalidUtf8String, KrishivError,
    KrishivUnsupportedFeature, LegacyErrorTemp2093,
};

use crate::error::{FormatError, Result, internal};
use crate::request::{
    ColumnPath, FieldMapping, PushdownExpr, ROW_INDEX_COLUMN, RowLevel, ScalarValue, ScanRequest,
    WithoutFieldIds, project_schema,
};

/// Arrow field-metadata key of a field id (Parquet's, as arrow-rs reads it).
pub const FIELD_ID_KEY: &str = "PARQUET:field_id";

/// Schema-metadata key of a file schema whose top-level columns have no names
/// of their own: a table read by name takes them by position (see the module
/// docs). The mapper drops the key.
pub(crate) const BY_POSITION_KEY: &str = "krishiv.by_position";
pub(crate) const DELTA_PHYSICAL_NAME: &str = "delta.columnMapping.physicalName";
pub(crate) const DELTA_ID: &str = "delta.columnMapping.id";

/// How one value is converted from its file type to its table type.
#[derive(Debug, Clone)]
enum Conv {
    /// Same type (up to nullability and metadata).
    Same,
    /// A representation change, widening or narrowing of a leaf.
    Cast,
    /// A `bigint` read as `int`, NULL out of range ([`Resolver::long_as_int`]).
    LongAsInt,
    /// A decimal stored as `FIXED_LEN_BYTE_ARRAY` of this many bytes read as
    /// `binary`: Spark returns the stored bytes.
    FixedDecimalBytes(usize),
    /// A nanosecond timestamp read at a lower precision (a `timestamp_ltz(7)`
    /// table column over a file's `(9)`): each value floored to a multiple of
    /// this many nanoseconds, as Spark 4.3 cuts the digits past the precision.
    FloorNanos(i64),
    /// Per table child: its position in the decoded file struct and its
    /// conversion, or `None` (missing: null).
    Struct(Vec<Option<(usize, Conv)>>),
    /// Element conversion.
    List(Box<Conv>),
    /// Key and value conversions.
    Map(Box<Conv>, Box<Conv>),
}

/// One output column.
#[derive(Debug, Clone)]
enum Plan {
    /// Missing in the file: every row is the column's default ([`missing`]).
    Missing,
    /// Position in the decoded batch and conversion.
    Take(usize, Conv),
}

/// Resolution rules of the mapper.
#[derive(Debug)]
struct Resolver {
    /// Whether the Parquet type rules apply ([`PARQUET_RULES_KEY`]).
    parquet: bool,
    table: SchemaRef,
    file: SchemaRef,
    mapping: FieldMapping,
    path: String,
    /// The file has no field id and the mapping reads such files by
    /// position ([`WithoutFieldIds::Position`]).
    positional: bool,
    /// The file's top-level columns are nameless: the k-th is the table's
    /// k-th ([`BY_POSITION_KEY`]).
    nameless: bool,
    /// A `bigint` of the file reads into an `int` column, NULL where the value
    /// does not fit, as Spark's ORC reader does (its Parquet reader refuses).
    long_as_int: bool,
    /// [`Capabilities::dates_as_numbers`](crate::Capabilities::dates_as_numbers) of the file's format.
    dates_as_numbers: bool,
}

/// Maps a table-level request to one file and its batches back (see the
/// module docs).
#[derive(Debug, Clone)]
pub struct SchemaMapper {
    resolver: Arc<Resolver>,
    /// The file's own schema, which the decoder reads. A name mapping's ids
    /// are only on [`Resolver::file`]: the decoded arrays do not have them,
    /// and Arrow compares nested field metadata as part of a type.
    stored: SchemaRef,
    output: SchemaRef,
    file_output: SchemaRef,
    file_projection: Vec<ColumnPath>,
    columns: Vec<Plan>,
    row_index: bool,
}

impl SchemaMapper {
    /// Resolves `req` (table level) against `file_schema` of the file
    /// printed as `path`.
    ///
    /// # Errors
    /// `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH` for an illegal
    /// type change of a projected column; `FAILED_READ_FILE.NO_HINT` caused
    /// by `_LEGACY_ERROR_TEMP_2093` for an ambiguous case-insensitive match.
    pub fn new(req: &ScanRequest, file_schema: SchemaRef, path: &str) -> Result<Self> {
        Self::with_dates_as_numbers(req, file_schema, path, false)
    }

    /// [`Self::new`] for a file of a format with this
    /// [`Capabilities::dates_as_numbers`](crate::Capabilities::dates_as_numbers).
    ///
    /// # Errors
    /// As [`Self::new`].
    pub fn with_dates_as_numbers(
        req: &ScanRequest,
        file_schema: SchemaRef,
        path: &str,
        dates_as_numbers: bool,
    ) -> Result<Self> {
        let typed = Arc::clone(&file_schema);
        Self::typed(req, file_schema, typed, path, dates_as_numbers, false)
    }

    /// [`Self::with_dates_as_numbers`] with the file schema as the format types
    /// it for resolution ([`crate::FileMetadata::mapping_schema`]); decoders
    /// still produce `file_schema`. With `long_as_int`, a `bigint` of the file
    /// reads into an `int` column as NULL where it does not fit, as Spark's ORC
    /// reader does.
    pub(crate) fn typed(
        req: &ScanRequest,
        file_schema: SchemaRef,
        typed: SchemaRef,
        path: &str,
        dates_as_numbers: bool,
        long_as_int: bool,
    ) -> Result<Self> {
        let parquet = typed.metadata().contains_key(PARQUET_RULES_KEY);
        let without_ids = match &req.mapping {
            FieldMapping::FieldIdOr(w) if !has_field_ids(file_schema.fields()) => Some(w),
            _ => None,
        };
        let stored = file_schema;
        let typed = match without_ids {
            Some(WithoutFieldIds::Refuse) => {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "reading the file {path}, which has no field ids, without a rule for it"
                    ),
                }
                .into());
            }
            // The mapped ids are written onto the file's fields; the file is
            // then read by id like any other.
            Some(WithoutFieldIds::Names(m)) => m.apply(&typed),
            _ => typed,
        };
        let (typed, nameless) = nameless_columns(req, typed, path)?;
        let resolver = Arc::new(Resolver {
            table: Arc::clone(&req.table_schema),
            file: typed,
            parquet,
            mapping: req.mapping.clone(),
            path: path.to_owned(),
            positional: matches!(without_ids, Some(WithoutFieldIds::Position)),
            nameless,
            long_as_int,
            dates_as_numbers,
        });
        let projected = project_schema(&req.table_schema, &req.projection)?;
        let mut file_projection = Vec::new();
        let mut file_order: Vec<String> = Vec::new();
        let mut columns = Vec::with_capacity(projected.fields().len());
        for tf in projected.fields() {
            let Some(j) = resolver.find(resolver.file.fields(), tf, true)? else {
                columns.push(Plan::Missing);
                continue;
            };
            let ff = resolver.file.field(j);
            let resolved = resolver.resolve(tf, ff, &[tf.name().clone()], true)?;
            let Some((conv, subs)) = resolved else {
                columns.push(Plan::Missing);
                continue;
            };
            let pos = file_order
                .iter()
                .position(|n| n == ff.name())
                .unwrap_or_else(|| {
                    file_order.push(ff.name().clone());
                    file_order.len() - 1
                });
            for sub in subs {
                let mut p = vec![ff.name().clone()];
                p.extend(sub);
                file_projection.push(ColumnPath(p));
            }
            columns.push(Plan::Take(pos, conv));
        }
        // A variant column read as extractions (design 0.4-VS1): the file
        // side projects it whole (the decoder picks its leaves) and returns
        // the request's struct, which passes through unchanged.
        let mut file_variants = Vec::new();
        for r in &req.variant_requests {
            let Some(Some((fc, _, _))) = resolver.resolve_path(&r.column) else {
                continue;
            };
            let at = file_projection.iter().position(|p| p.0.starts_with(&fc.0));
            file_projection.retain(|p| !p.0.starts_with(&fc.0));
            if let Some(at) = at {
                file_projection.insert(at, fc.clone());
            }
            if let Some((root, rest)) = r.column.0.split_first()
                && let Some(i) = projected.fields().iter().position(|f| f.name() == root)
                && let Some(Plan::Take(_, conv)) = columns.get_mut(i)
            {
                pass_through(conv, projected.field(i).data_type(), rest);
            }
            file_variants.push(crate::VariantRequest {
                column: fc,
                fields: r.fields.clone(),
            });
        }
        let projected = if req.variant_requests.is_empty() {
            projected
        } else {
            crate::request::with_variant_outputs(&projected, &req.variant_requests)?
        };
        let mut file_output = project_schema(&stored, &file_projection)?;
        if !file_variants.is_empty() {
            file_output = crate::request::with_variant_outputs(&file_output, &file_variants)?;
        }
        let row_index = req.metadata_cols.row_index;
        let file_output = with_row_index(file_output, row_index, false);
        let output = with_row_index(Arc::new(as_nullable_schema(&projected)), row_index, true);
        Ok(Self {
            resolver,
            stored,
            output,
            file_output,
            file_projection,
            columns,
            row_index,
        })
    }

    /// The schema of mapped batches: the table-level output, nullable.
    #[must_use]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output
    }

    /// The schema decoders must produce for [`Self::file_request`].
    #[must_use]
    pub fn file_output_schema(&self) -> &SchemaRef {
        &self.file_output
    }

    /// The file-level request: file names, nested pruning, the predicate
    /// re-typed to the file, and runtime filters on the file's columns
    /// (each lowers to the file's type when read).
    #[must_use]
    pub fn file_request(&self, req: &ScanRequest) -> ScanRequest {
        ScanRequest {
            variant_predicates: req
                .variant_predicates
                .iter()
                .filter_map(|p| self.map_variant_predicate(p))
                .collect(),
            table_schema: Arc::clone(&self.stored),
            projection: self.file_projection.clone(),
            predicate: req.predicate.as_ref().and_then(|p| self.map_predicate(p)),
            dynamic: req
                .dynamic
                .iter()
                .filter_map(|d| {
                    // The file's column and type (`None`: missing, NULL);
                    // an unresolvable path is not filtered.
                    let (path, _) = d.column()?;
                    let column = self
                        .resolver
                        .resolve_path(path)?
                        .map(|(fc, ft, _)| (fc, ft));
                    Some(crate::ScanFilter::at(Arc::clone(d.filter()), column))
                })
                .collect(),
            selection: req.selection.clone(),
            row_filter: req.row_filter,
            row_filter_start: req.row_filter_start,
            partition_columns: req.partition_columns.clone(),
            // A prefix is never NULL, so a superset of its TRUE rows (all
            // `map_predicate` promises) drops only rows it is FALSE on.
            row_level: match &req.row_level {
                RowLevel::Prefix(p) => {
                    RowLevel::Prefix(p.as_ref().and_then(|p| self.map_predicate(p)))
                }
                RowLevel::Full => RowLevel::Full,
            },
            limit: req.limit,
            metadata_cols: req.metadata_cols,
            mapping: FieldMapping::ByName {
                case_sensitive: true,
            },
            name_case: Some(req.names_case_sensitive()),
            // In the file's names; a column the file lacks (or that does not
            // resolve) is read as NULL by the mapper, so it has nothing to
            // extract.
            variant_requests: req
                .variant_requests
                .iter()
                .filter_map(|r| {
                    let (column, _, _) = self.resolver.resolve_path(&r.column)??;
                    Some(crate::VariantRequest {
                        column,
                        fields: r.fields.clone(),
                    })
                })
                .collect(),
        }
    }

    /// `expr` (table level) in the file's names and types, weakened where it
    /// cannot be expressed: dropped conjuncts, or `None` when nothing of it
    /// can be pushed. Sound: never excludes a row the original matches.
    #[must_use]
    pub fn map_predicate(&self, expr: &PushdownExpr) -> Option<PushdownExpr> {
        self.resolver.map_predicate(expr)
    }

    /// A conjunct on a variant request field (column path: the variant
    /// column, then the field's index) with the column in the file's names;
    /// `None` drops it, which only loses pruning.
    fn map_variant_predicate(&self, expr: &PushdownExpr) -> Option<PushdownExpr> {
        let mut mapped = expr.clone();
        let (PushdownExpr::Cmp { column: path, .. }
        | PushdownExpr::In { column: path, .. }
        | PushdownExpr::IsNull(path)
        | PushdownExpr::IsNotNull(path)) = &mut mapped
        else {
            return None;
        };
        let (field, variant) = path.0.split_last()?;
        let (mut file, _, _) = self
            .resolver
            .resolve_path(&ColumnPath(variant.to_vec()))??;
        file.0.push(field.clone());
        *path = file;
        Some(mapped)
    }

    /// A decoded batch (in [`Self::file_output_schema`]) in the table's
    /// names and types.
    ///
    /// # Errors
    /// `CAST_OVERFLOW` for a narrowed value that does not fit;
    /// `INTERNAL_ERROR` if the batch does not have the file-level schema.
    pub fn map_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let expected = self.file_output.fields().len();
        if batch.num_columns() != expected {
            return Err(internal(format!(
                "decoder produced {} columns, the request needs {expected}",
                batch.num_columns()
            )));
        }
        let rows = batch.num_rows();
        let mut out = Vec::with_capacity(self.output.fields().len());
        for (plan, field) in self.columns.iter().zip(self.output.fields()) {
            out.push(match plan {
                Plan::Missing => missing(field, rows)?,
                Plan::Take(pos, conv) => convert(batch.column(*pos), conv, field.data_type())?,
            });
        }
        if self.row_index
            && let Some(c) = batch.columns().last()
        {
            out.push(Arc::clone(c));
        }
        RecordBatch::try_new_with_options(
            Arc::clone(&self.output),
            out,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(arrow_internal)
    }
}

/// `conv` (of a table column of type `table`) with its part at `rest` (the
/// whole column when empty) passed through unchanged: a variant request's
/// struct, which the decoder returns in the table's shape. A missing
/// struct child stays missing (the request's `NULL` struct).
fn pass_through(conv: &mut Conv, table: &DataType, rest: &[String]) {
    let Some((name, rest)) = rest.split_first() else {
        *conv = Conv::Same;
        return;
    };
    if let (Conv::Struct(children), DataType::Struct(fields)) = (conv, table)
        && let Some(i) = fields.iter().position(|f| f.name() == name)
        && let Some(Some((_, c))) = children.get_mut(i)
    {
        pass_through(c, fields[i].data_type(), rest);
    }
    // `Same` or `Cast` of a struct convert child by child by position, and
    // the request's child already has the target type.
}

#[expect(clippy::needless_pass_by_value, reason = "passed to `map_err` by name")]
fn arrow_internal(e: ArrowError) -> KrishivError {
    internal(format!("schema mapping produced an invalid batch: {e}"))
}

fn with_row_index(schema: SchemaRef, row_index: bool, _nullable: bool) -> SchemaRef {
    if !row_index {
        return schema;
    }
    let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(
        ROW_INDEX_COLUMN,
        DataType::Int64,
        false,
    )));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Whether any field of `fields`, at any depth, has a field id (a file
/// with none is read by position or refused under
/// [`FieldMapping::FieldIdOr`](crate::FieldMapping::FieldIdOr)).
#[must_use]
pub fn has_field_ids(fields: &Fields) -> bool {
    fields.iter().any(|f| {
        f.metadata().contains_key(FIELD_ID_KEY)
            || match f.data_type() {
                DataType::Struct(c) => has_field_ids(c),
                DataType::List(e)
                | DataType::LargeList(e)
                | DataType::ListView(e)
                | DataType::LargeListView(e)
                | DataType::FixedSizeList(e, _)
                | DataType::Map(e, _) => has_field_ids(&Fields::from(vec![Arc::clone(e)])),
                _ => false,
            }
    })
}

fn as_nullable_schema(s: &Schema) -> Schema {
    Schema::new_with_metadata(
        s.fields()
            .iter()
            .map(|f| as_nullable(f))
            .collect::<Vec<_>>(),
        s.metadata().clone(),
    )
}

fn as_nullable(f: &Field) -> Field {
    f.clone()
        .with_nullable(true)
        .with_data_type(as_nullable_type(f.data_type()))
}

fn as_nullable_type(dt: &DataType) -> DataType {
    match dt {
        // A variant's or a spatial value's carrier struct is one value: only the field is nullable.
        DataType::Struct(_)
            if krishiv_types::arrow::is_variant_struct(dt)
                || krishiv_types::arrow::is_spatial_struct(dt) =>
        {
            dt.clone()
        }
        DataType::Struct(fs) => {
            DataType::Struct(fs.iter().map(|f| as_nullable(f)).collect::<Fields>())
        }
        DataType::List(f) => DataType::List(Arc::new(as_nullable(f))),
        DataType::LargeList(f) => DataType::LargeList(Arc::new(as_nullable(f))),
        DataType::Map(entries, sorted) => {
            // Map keys stay non-null (Arrow requires it); values become nullable.
            let DataType::Struct(kv) = entries.data_type() else {
                return dt.clone();
            };
            let kv: Fields = kv
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    if i == 0 {
                        f.as_ref().clone()
                    } else {
                        as_nullable(f)
                    }
                })
                .collect();
            DataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(kv)),
                ),
                *sorted,
            )
        }
        other => other.clone(),
    }
}

/// The Spark rendering of `dt` for messages.
fn spark_name(dt: &DataType) -> String {
    krishiv_types::DataType::from_arrow(dt).map_or_else(
        |_| dt.to_string().to_ascii_lowercase(),
        |t| t.simple_string(),
    )
}

/// Schema metadata of a typed file schema: its leaves are read under the
/// type rules of Spark's vectorized Parquet reader.
pub(crate) const PARQUET_RULES_KEY: &str = "krishiv.parquet.rules";

/// Field metadata of a decimal leaf of a typed Parquet file schema: how the
/// file stores it ([`CARRIER_INT32`], [`CARRIER_INT64`], [`CARRIER_BYTES`]).
pub(crate) const DECIMAL_CARRIER_KEY: &str = "krishiv.parquet.decimal_carrier";
pub(crate) const CARRIER_INT32: &str = "int32";
pub(crate) const CARRIER_INT64: &str = "int64";
pub(crate) const CARRIER_BYTES: &str = "bytes";
/// The byte width of a `FIXED_LEN_BYTE_ARRAY` decimal, on a
/// [`CARRIER_BYTES`] field.
pub(crate) const DECIMAL_WIDTH_KEY: &str = "krishiv.parquet.decimal_width";

/// Whether the file leaf `file` can be read as `table` by a leaf cast.
/// `parquet` selects the Parquet rules; every other format keeps the
/// widenings all readers share.
fn leaf_castable(file: &Field, table: &DataType, parquet: bool) -> bool {
    if !parquet {
        return widening(file.data_type(), table);
    }
    let carrier = file.metadata().get(DECIMAL_CARRIER_KEY).map(String::as_str);
    parquet_castable(file.data_type(), carrier, table)
}

/// The widenings of every format.
fn widening(file: &DataType, table: &DataType) -> bool {
    use DataType as D;
    let int_digits = |d: &D| match d {
        D::Int8 => Some(3),
        D::Int16 => Some(5),
        D::Int32 => Some(10),
        D::Int64 => Some(20),
        _ => None,
    };
    match (file, table) {
        (D::Interval(IntervalUnit::YearMonth), t) => {
            matches!(t, D::Int32) || widening(&D::Int32, t)
        }
        (D::Duration(TimeUnit::Microsecond), t) => matches!(t, D::Int64) || widening(&D::Int64, t),
        (D::Int8 | D::Int16 | D::Int32, D::Interval(IntervalUnit::YearMonth))
        | (D::Int64, D::Duration(TimeUnit::Microsecond))
        | (D::Utf8 | D::LargeUtf8 | D::Utf8View, D::Utf8 | D::LargeUtf8 | D::Utf8View)
        | (
            D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_),
            D::Binary | D::LargeBinary | D::BinaryView,
        )
        | (D::Int8, D::Int16 | D::Int32 | D::Int64)
        | (D::Int16, D::Int32 | D::Int64 | D::Int8)
        | (D::Int32, D::Int64 | D::Int16 | D::Int8)
        | (D::Int8 | D::Int16 | D::Int32 | D::Float32, D::Float64)
        | (D::Date32, D::Timestamp(TimeUnit::Microsecond, None)) => true,
        // Zone labels only (Spark 4.2 reads NTZ as LTZ and LTZ as NTZ with
        // the stored microseconds unchanged).
        (D::Timestamp(u1, _), D::Timestamp(u2, _)) => u1 == u2,
        (
            D::Decimal32(p1, s1) | D::Decimal64(p1, s1) | D::Decimal128(p1, s1),
            D::Decimal64(p2, s2) | D::Decimal128(p2, s2),
        ) => s2 >= s1 && i16::from(*p2) - i16::from(*s2) >= i16::from(*p1) - i16::from(*s1),
        (f, D::Decimal64(p, s) | D::Decimal128(p, s)) => {
            int_digits(f).is_some_and(|d| i16::from(*p) - i16::from(*s) >= d)
        }
        _ => false,
    }
}

/// `file` without [`BY_POSITION_KEY`], and whether its columns are read by
/// position: it had the key and the request reads by name.
///
/// # Errors
/// `FAILED_READ_FILE.NO_HINT` when a file read by position has more columns
/// than the table, so that nothing says which ones the table lacks (Spark
/// fails the read too).
fn nameless_columns(req: &ScanRequest, file: SchemaRef, path: &str) -> Result<(SchemaRef, bool)> {
    if !file.metadata().contains_key(BY_POSITION_KEY) {
        return Ok((file, false));
    }
    let mut schema = file.as_ref().clone();
    schema.metadata.remove(BY_POSITION_KEY);
    let nameless = matches!(req.mapping, FieldMapping::ByName { .. });
    let (has, wants) = (schema.fields().len(), req.table_schema.fields().len());
    if nameless && has > wants {
        let cause = KrishivUnsupportedFeature {
            feature: format!(
                "reading an ORC file whose {has} columns have no names as a table of {wants} columns"
            ),
        };
        return Err(KrishivError::from(FailedReadFileNoHint {
            path: path.to_owned(),
        })
        .with_cause(cause.into()));
    }
    Ok((Arc::new(schema), nameless))
}

/// Spark 4's vectorized Parquet reader reads the physical value as the
/// table's type, so the answer depends on how the file stores the column
/// (`carrier` for a decimal).
fn parquet_castable(file: &DataType, carrier: Option<&str>, table: &DataType) -> bool {
    use DataType as D;
    match (file, table) {
        (D::Interval(IntervalUnit::YearMonth), t) => {
            matches!(t, D::Int32) || parquet_castable(&D::Int32, None, t)
        }
        (D::Duration(TimeUnit::Microsecond), t) => {
            matches!(t, D::Int64) || parquet_castable(&D::Int64, None, t)
        }
        // An integer column reads as a decimal only with the integer digits
        // of its physical type: 10 for INT32 (tinyint included), 20 for INT64.
        (D::Int8 | D::Int16 | D::Int32, D::Decimal64(p, s) | D::Decimal128(p, s)) => {
            i16::from(*p) - i16::from(*s) >= 10
        }
        (D::Int64, D::Decimal64(p, s) | D::Decimal128(p, s)) => i16::from(*p) - i16::from(*s) >= 20,
        (
            D::Decimal32(..) | D::Decimal64(..) | D::Decimal128(..),
            D::Decimal64(..) | D::Decimal128(..),
        ) => widening(file, table),
        (D::Decimal32(..) | D::Decimal64(..) | D::Decimal128(..), t) => match carrier {
            Some(CARRIER_INT32) => matches!(
                t,
                D::Int8
                    | D::Int16
                    | D::Int32
                    | D::Int64
                    | D::Float64
                    | D::Date32
                    | D::Interval(IntervalUnit::YearMonth)
            ),
            Some(CARRIER_INT64) => {
                matches!(t, D::Int64 | D::Duration(TimeUnit::Microsecond))
            }
            Some(CARRIER_BYTES) => matches!(t, D::Binary | D::LargeBinary | D::BinaryView),
            _ => false,
        },
        (D::Int8 | D::Int16 | D::Int32, D::Date32)
        | (
            D::Utf8 | D::LargeUtf8 | D::Utf8View | D::Binary | D::LargeBinary | D::BinaryView,
            D::Utf8 | D::LargeUtf8 | D::Utf8View | D::Binary | D::LargeBinary | D::BinaryView,
        )
        | (
            D::Date32,
            D::Int8
            | D::Int16
            | D::Int32
            | D::Int64
            | D::Float64
            | D::Interval(IntervalUnit::YearMonth),
        )
        | (
            D::Timestamp(TimeUnit::Microsecond, None),
            D::Int64 | D::Duration(TimeUnit::Microsecond),
        ) => true,
        _ => widening(file, table),
    }
}

/// The reads [`Capabilities::dates_as_numbers`](crate::Capabilities::dates_as_numbers) adds.
fn date_as_number(file: &DataType, table: &DataType) -> bool {
    use DataType as D;
    matches!(
        (file, table),
        (D::Int32, D::Date32)
            | (D::Date32, D::Int32)
            | (D::Timestamp(TimeUnit::Microsecond, _), D::Int64)
    )
}

impl Resolver {
    /// The file field among `children` (the file's top-level columns when
    /// `top`) that `table_field` maps to.
    fn find(&self, children: &Fields, table_field: &Field, top: bool) -> Result<Option<usize>> {
        let by_meta = |key: &str, tf: &Field| -> Option<usize> {
            let id = tf.metadata().get(key)?;
            children
                .iter()
                .position(|f| f.metadata().get(FIELD_ID_KEY) == Some(id))
        };
        if top && self.nameless {
            return Ok(self
                .table
                .index_of(table_field.name())
                .ok()
                .filter(|k| *k < children.len()));
        }
        Ok(match &self.mapping {
            FieldMapping::ByName {
                case_sensitive: true,
            } => children.iter().position(|f| f.name() == table_field.name()),
            FieldMapping::ByName {
                case_sensitive: false,
            } => {
                let want = table_field.name().to_lowercase();
                let hits: Vec<usize> = children
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.name().to_lowercase() == want)
                    .map(|(i, _)| i)
                    .collect();
                if hits.len() > 1 {
                    let names: Vec<&str> =
                        hits.iter().map(|&i| children[i].name().as_str()).collect();
                    let duplicate = LegacyErrorTemp2093 {
                        required_field_name: table_field.name().clone(),
                        matched_orc_fields: format!("[{}]", names.join(", ")),
                    };
                    return Err(KrishivError::from(FailedReadFileNoHint {
                        path: self.path.clone(),
                    })
                    .with_cause(duplicate.into()));
                }
                hits.first().copied()
            }
            // A table field without an id is matched by name (Spark 4.2).
            FieldMapping::FieldId | FieldMapping::FieldIdOr(_) => {
                match table_field.metadata().get(FIELD_ID_KEY) {
                    // Fallback ids: the k-th top-level column has id k; nested
                    // fields have none.
                    Some(id) if self.positional => top
                        .then(|| id.parse::<usize>().ok())
                        .flatten()
                        .and_then(|k| k.checked_sub(1))
                        .filter(|k| *k < children.len()),
                    Some(_) => by_meta(FIELD_ID_KEY, table_field),
                    None => children.iter().position(|f| f.name() == table_field.name()),
                }
            }
            // A table field without an id is matched by name: the fixed `metadata`/`value`
            // children of a Variant carry none.
            FieldMapping::DeltaColumnMapping { by_id: true } => {
                match table_field.metadata().get(DELTA_ID) {
                    Some(_) => by_meta(DELTA_ID, table_field),
                    None => children.iter().position(|f| f.name() == table_field.name()),
                }
            }
            FieldMapping::DeltaColumnMapping { by_id: false } => {
                let name = table_field
                    .metadata()
                    .get(DELTA_PHYSICAL_NAME)
                    .unwrap_or(table_field.name());
                children.iter().position(|f| f.name() == name)
            }
        })
    }

    /// The conversion of file field `ff` to table field `tf` and the file
    /// sub-paths to read (relative to `ff`). With `prune`, struct children
    /// are read selectively and positions refer to the pruned struct; a
    /// struct none of whose requested children exist is `None` (null).
    fn resolve(
        &self,
        tf: &Field,
        ff: &Field,
        at: &[String],
        prune: bool,
    ) -> Result<Option<(Conv, Vec<Vec<String>>)>> {
        let (t, f) = (tf.data_type(), ff.data_type());
        let whole = vec![Vec::new()];
        if let Some(unit) = nanos_cut(tf, ff) {
            return Ok(Some((Conv::FloorNanos(unit), whole)));
        }
        if t.equals_datatype(f) && !needs_struct_resolution(t) && !list_nanos_cut(tf, ff) {
            return Ok(Some((Conv::Same, whole)));
        }
        match (t, f) {
            (DataType::Struct(tc), DataType::Struct(fc)) => {
                let mut picks = Vec::with_capacity(tc.len());
                for child in tc {
                    let mut child_at = at.to_vec();
                    child_at.push(child.name().clone());
                    let pick = match self.find(fc, child, false)? {
                        None => None,
                        Some(j) => self
                            .resolve(child, &fc[j], &child_at, prune)?
                            .map(|(c, subs)| (j, c, subs)),
                    };
                    picks.push(pick);
                }
                if prune && picks.iter().all(Option::is_none) {
                    // None of the requested fields is stored, but the struct
                    // is: Spark returns it with null fields, null only where
                    // the stored struct is null. Its first field is read for
                    // the struct's validity.
                    let Some(first) = fc.first() else {
                        return Ok(None);
                    };
                    let convs = vec![None; picks.len()];
                    return Ok(Some((
                        Conv::Struct(convs),
                        vec![vec![first.name().clone()]],
                    )));
                }
                let mut needed: Vec<usize> = picks.iter().flatten().map(|(j, ..)| *j).collect();
                needed.sort_unstable();
                needed.dedup();
                let mut subs = Vec::new();
                let convs = picks
                    .into_iter()
                    .map(|p| {
                        p.map(|(j, conv, child_subs)| {
                            if prune {
                                for s in child_subs {
                                    let mut path = vec![fc[j].name().clone()];
                                    path.extend(s);
                                    subs.push(path);
                                }
                            }
                            let pos = if prune {
                                needed.iter().position(|n| *n == j).unwrap_or(j)
                            } else {
                                j
                            };
                            (pos, conv)
                        })
                    })
                    .collect();
                Ok(Some((
                    Conv::Struct(convs),
                    if prune { subs } else { whole },
                )))
            }
            (DataType::List(te), DataType::List(fe))
            | (DataType::LargeList(te), DataType::LargeList(fe)) => {
                let elem = self
                    .resolve(te, fe, at, false)?
                    .map_or(Conv::Struct(Vec::new()), |(c, _)| c);
                Ok(Some((Conv::List(Box::new(elem)), whole)))
            }
            // A vector carrier in the file (`FixedSizeList`, kept by `ARROW:schema`) read into a table that declares
            // `array<T>`: the plain list of the same values (design P3-T075 §4).
            (DataType::List(te), DataType::FixedSizeList(fe, _)) => {
                let elem = self
                    .resolve(te, fe, at, false)?
                    .map_or(Conv::Struct(Vec::new()), |(c, _)| c);
                Ok(Some((Conv::List(Box::new(elem)), whole)))
            }
            (DataType::Map(te, _), DataType::Map(fe, _)) => {
                let (DataType::Struct(tkv), DataType::Struct(fkv)) =
                    (te.data_type(), fe.data_type())
                else {
                    return Err(self.mismatch(at, t, f));
                };
                let (Some(tk), Some(tv), Some(fk), Some(fv)) =
                    (tkv.first(), tkv.get(1), fkv.first(), fkv.get(1))
                else {
                    return Err(self.mismatch(at, t, f));
                };
                let k = self
                    .resolve(tk, fk, at, false)?
                    .map_or(Conv::Same, |(c, _)| c);
                let v = self
                    .resolve(tv, fv, at, false)?
                    .map_or(Conv::Same, |(c, _)| c);
                Ok(Some((Conv::Map(Box::new(k), Box::new(v)), whole)))
            }
            (DataType::Int32, DataType::Int64) if self.long_as_int => {
                Ok(Some((Conv::LongAsInt, whole)))
            }
            // Iceberg's `uuid`, a string column of its table: 16 bytes in the file. Only a table that
            // matches columns by field id has one.
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::FixedSizeBinary(16),
            ) if !matches!(self.mapping, FieldMapping::ByName { .. }) => {
                Ok(Some((Conv::Cast, whole)))
            }
            _ if leaf_castable(ff, t, self.parquet) => {
                let width = ff.metadata().get(DECIMAL_WIDTH_KEY);
                let conv = match width.and_then(|w| w.parse().ok()) {
                    Some(w)
                        if matches!(
                            t,
                            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                        ) =>
                    {
                        Conv::FixedDecimalBytes(w)
                    }
                    _ => Conv::Cast,
                };
                Ok(Some((conv, whole)))
            }
            _ if self.dates_as_numbers && date_as_number(f, t) => Ok(Some((Conv::Cast, whole))),
            _ => Err(self.mismatch(at, t, f)),
        }
    }

    fn mismatch(&self, at: &[String], t: &DataType, f: &DataType) -> KrishivError {
        FormatError::TypeMismatch {
            column: format!("[{}]", at.join(", ")),
            expected: spark_name(t),
            actual: spark_name(f),
        }
        .into_error(&self.path)
    }

    /// The file path, file type and table type of the table column `path`;
    /// `Some(None)` when it is missing in the file and so NULL; `None` when it
    /// cannot be resolved (ambiguous, not a struct path), is missing but has a
    /// default, or is read floored to a lower nanosecond precision (no
    /// predicate is pushed onto it).
    fn resolve_path(&self, path: &ColumnPath) -> Option<Option<(ColumnPath, DataType, DataType)>> {
        let mut tchildren = self.table.fields().clone();
        let mut fchildren = self.file.fields().clone();
        let mut out = Vec::with_capacity(path.0.len());
        let mut types = None;
        for (i, name) in path.0.iter().enumerate() {
            if i > 0 {
                let Some((DataType::Struct(tc), DataType::Struct(fc))) = types.take() else {
                    return None;
                };
                tchildren = tc;
                fchildren = fc;
            }
            let tf = tchildren.iter().find(|f| f.name() == name)?;
            let Ok(found) = self.find(&fchildren, tf, i == 0) else {
                return None;
            };
            let Some(j) = found else {
                // The file's rows hold the default, which is not NULL and no
                // file column: nothing is pushed onto it.
                if tf.metadata().contains_key(crate::INITIAL_DEFAULT_KEY) {
                    return None;
                }
                return Some(None);
            };
            let ff = &fchildren[j];
            // A column read floored to the table precision is compared on
            // its floored values, which the file does not hold: a literal
            // or runtime filter of the table precision would drop rows
            // whose stored digits it cuts, so nothing is pushed onto it
            // (IS [NOT] NULL would be sound, since flooring keeps nulls, but
            // is refused too, to keep the one gate simple).
            if nanos_cut(tf, ff).is_some() {
                return None;
            }
            out.push(ff.name().clone());
            types = Some((tf.data_type().clone(), ff.data_type().clone()));
        }
        let (t, f) = types?;
        Some(Some((ColumnPath(out), f, t)))
    }

    fn map_predicate(&self, expr: &PushdownExpr) -> Option<PushdownExpr> {
        self.map_node(&expr.to_nnf())
    }

    fn map_node(&self, e: &PushdownExpr) -> Option<PushdownExpr> {
        use PushdownExpr as P;
        match e {
            P::Constant(b) => Some(P::Constant(*b)),
            P::And(xs) => {
                let mapped: Vec<P> = xs.iter().filter_map(|x| self.map_node(x)).collect();
                (!mapped.is_empty()).then_some(P::And(mapped))
            }
            P::Or(xs) => xs
                .iter()
                .map(|x| self.map_node(x))
                .collect::<Option<Vec<_>>>()
                .map(P::Or),
            P::Not(x) => self.map_node(x).map(|m| P::Not(Box::new(m))),
            P::IsNull(c) => Some(match self.resolve_path(c)? {
                None => P::Constant(true),
                Some((fc, ..)) => P::IsNull(fc),
            }),
            P::IsNotNull(c) => Some(match self.resolve_path(c)? {
                None => P::Constant(false),
                Some((fc, ..)) => P::IsNotNull(fc),
            }),
            P::Cmp {
                column,
                op,
                value,
                collation,
            } => {
                let Some((fc, ft, tt)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                Some(match retype(value, &tt, &ft, *op)? {
                    Retyped::Exact(v) => P::Cmp {
                        column: fc,
                        op: *op,
                        value: v,
                        collation: collation.clone(),
                    },
                    Retyped::Always => P::IsNotNull(fc),
                    Retyped::Never => P::Constant(false),
                })
            }
            P::In {
                column,
                values,
                collation,
            } => {
                let Some((fc, ft, tt)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                let mut kept = Vec::with_capacity(values.len());
                for v in values {
                    match retype(v, &tt, &ft, crate::request::CmpOp::Eq)? {
                        Retyped::Exact(v) => kept.push(v),
                        Retyped::Never => {}
                        Retyped::Always => return None,
                    }
                }
                Some(if kept.is_empty() {
                    P::Constant(false)
                } else {
                    P::In {
                        column: fc,
                        values: kept,
                        collation: collation.clone(),
                    }
                })
            }
            P::Membership { column, filter } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(filter.keys.nulls_pass()));
                };
                // Values are cast to the key type; a file type that does
                // not widen to it is not filtered.
                crate::runtime_filter::widens_to(&ft, filter.keys.key_type()).then(|| {
                    P::Membership {
                        column: fc,
                        filter: filter.clone(),
                    }
                })
            }
            P::Contains {
                column,
                needle,
                collation,
            } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                matches!(
                    ft,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                .then(|| P::Contains {
                    column: fc,
                    needle: needle.clone(),
                    collation: collation.clone(),
                })
            }
            P::StartsWith {
                column,
                prefix,
                collation,
            } => {
                let Some((fc, ft, _)) = self.resolve_path(column)? else {
                    return Some(P::Constant(false));
                };
                matches!(
                    ft,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                .then(|| P::StartsWith {
                    column: fc,
                    prefix: prefix.clone(),
                    collation: collation.clone(),
                })
            }
        }
    }
}

/// Whether two equal-looking types still need struct resolution (field
/// names may differ in case or by id).
fn needs_struct_resolution(dt: &DataType) -> bool {
    match dt {
        DataType::Struct(_) | DataType::Map(..) => true,
        DataType::List(f) | DataType::LargeList(f) => needs_struct_resolution(f.data_type()),
        _ => false,
    }
}

/// Whether lists `tf` over `ff` (of equal Arrow types) hold, at some depth, a nanosecond timestamp
/// leaf whose table precision is below the file's: Arrow's `equals_datatype` ignores the leaf's
/// precision metadata, so such a list descends to its element, where [`nanos_cut`] floors it.
fn list_nanos_cut(tf: &Field, ff: &Field) -> bool {
    match (tf.data_type(), ff.data_type()) {
        (DataType::List(te), DataType::List(fe))
        | (DataType::LargeList(te), DataType::LargeList(fe)) => {
            nanos_cut(te, fe).is_some() || list_nanos_cut(te, fe)
        }
        _ => false,
    }
}

/// A literal re-typed from the table type to the file type.
pub(crate) enum Retyped {
    /// The equivalent literal of the file type.
    Exact(ScalarValue),
    /// Every non-null value satisfies the comparison.
    Always,
    /// No value satisfies it.
    Never,
}

/// `value` (of table type `t`) as a literal of file type `f` for `op`;
/// `None` when the comparison cannot be expressed (it is then not pushed).
pub(crate) fn retype(
    value: &ScalarValue,
    t: &DataType,
    f: &DataType,
    op: crate::request::CmpOp,
) -> Option<Retyped> {
    use crate::request::CmpOp as Op;
    use ScalarValue as S;
    if t.equals_datatype(f) || representation_only(f, t) {
        return Some(Retyped::Exact(value.clone()));
    }
    // A value outside the file type's range, below (`true`) or above it.
    let out_of_range = |below: bool| match op {
        Op::Eq => Retyped::Never,
        Op::NotEq => Retyped::Always,
        Op::Lt | Op::LtEq => {
            if below {
                Retyped::Never
            } else {
                Retyped::Always
            }
        }
        Op::Gt | Op::GtEq => {
            if below {
                Retyped::Always
            } else {
                Retyped::Never
            }
        }
    };
    // A value strictly between two file values: only (in)equality is known.
    let inexact = || match op {
        Op::Eq => Some(Retyped::Never),
        Op::NotEq => Some(Retyped::Always),
        _ => None,
    };
    let as_int = |n: i128| -> Option<Retyped> {
        let (lo, hi) = int_range(f)?;
        if n < lo {
            return Some(out_of_range(true));
        }
        if n > hi {
            return Some(out_of_range(false));
        }
        int_scalar(f, n).map(Retyped::Exact)
    };
    match (value, f) {
        (S::Int8(n), _) => as_int(i128::from(*n)),
        (S::Int16(n), _) => as_int(i128::from(*n)),
        (S::Int32(n), _) => as_int(i128::from(*n)),
        (S::Int64(n), _) => as_int(i128::from(*n)),
        (S::Float64(x), DataType::Float32) => {
            if x.is_nan() {
                return None;
            }
            #[expect(clippy::cast_possible_truncation, reason = "checked exact below")]
            let y = *x as f32;
            if f64::from(y) == *x {
                Some(Retyped::Exact(S::Float32(y)))
            } else {
                inexact()
            }
        }
        (S::Float64(x), _) if int_range(f).is_some() => {
            if x.is_nan() || x.is_infinite() {
                return None;
            }
            if x.fract() != 0.0 {
                return inexact();
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "integral and range-checked by as_int"
            )]
            let n = *x as i128;
            as_int(n)
        }
        (
            S::Decimal128 {
                unscaled, scale, ..
            },
            _,
        ) => {
            let (fp, fs) = match f {
                DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => (*p, *s),
                _ if int_range(f).is_some() => (0, 0),
                _ => return None,
            };
            let diff = u32::try_from(i16::from(*scale) - i16::from(fs)).ok()?;
            let div = 10_i128.checked_pow(diff)?;
            if unscaled % div != 0 {
                return inexact();
            }
            let u = unscaled / div;
            if fp == 0 {
                return as_int(u);
            }
            let bound = 10_i128.checked_pow(u32::from(fp))?;
            if u <= -bound {
                Some(out_of_range(true))
            } else if u >= bound {
                Some(out_of_range(false))
            } else {
                Some(Retyped::Exact(S::Decimal128 {
                    unscaled: u,
                    precision: fp,
                    scale: fs,
                }))
            }
        }
        (S::TimestampMicros(us), DataType::Date32) => {
            const DAY: i64 = 86_400_000_000;
            if us % DAY != 0 {
                return inexact();
            }
            i32::try_from(us / DAY)
                .ok()
                .map(|d| Retyped::Exact(S::Date32(d)))
        }
        _ => None,
    }
}

fn representation_only(f: &DataType, t: &DataType) -> bool {
    use DataType as D;
    matches!(
        (f, t),
        (
            D::Utf8 | D::LargeUtf8 | D::Utf8View,
            D::Utf8 | D::LargeUtf8 | D::Utf8View
        ) | (
            D::Binary | D::LargeBinary | D::BinaryView,
            D::Binary | D::LargeBinary | D::BinaryView
        )
    ) || matches!(
        // Timestamps differ only by their zone label when their units agree
        // (NTZ and LTZ store the same microseconds); other units hold other
        // values and are not re-typed.
        (f, t),
        (D::Timestamp(u1, _), D::Timestamp(u2, _)) if u1 == u2
    )
}

fn int_range(dt: &DataType) -> Option<(i128, i128)> {
    Some(match dt {
        DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        DataType::Int64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        _ => return None,
    })
}

fn int_scalar(dt: &DataType, n: i128) -> Option<ScalarValue> {
    Some(match dt {
        DataType::Int8 => ScalarValue::Int8(i8::try_from(n).ok()?),
        DataType::Int16 => ScalarValue::Int16(i16::try_from(n).ok()?),
        DataType::Int32 => ScalarValue::Int32(i32::try_from(n).ok()?),
        DataType::Int64 => ScalarValue::Int64(i64::try_from(n).ok()?),
        _ => return None,
    })
}

/// The nanoseconds a value of the file field `ff` is floored to when read
/// as the table field `tf`: both nanosecond timestamps (the zone labels may
/// differ, as [`leaf_castable`] lets one relabel), the table's precision (its
/// [`krishiv_types::arrow::SPARK_TYPE_METADATA_KEY`] tag, else 9) below the
/// file's. The floor writes the table's label.
fn nanos_cut(tf: &Field, ff: &Field) -> Option<i64> {
    let precision = |f: &Field| match krishiv_types::DataType::from_arrow_field(f) {
        Ok(
            krishiv_types::DataType::TimestampNanos { precision }
            | krishiv_types::DataType::TimestampNtzNanos { precision },
        ) => Some(precision),
        _ => None,
    };
    let nanos = |f: &Field| matches!(f.data_type(), DataType::Timestamp(TimeUnit::Nanosecond, _));
    if !nanos(tf) || !nanos(ff) {
        return None;
    }
    let (t, f) = (precision(tf)?, precision(ff)?);
    (t < f).then(|| 10_i64.pow(u32::from(9 - t)))
}

/// `rows` values of the table field `field` that a file does not have: its
/// initial default ([`crate::INITIAL_DEFAULT_KEY`]), NULL without one.
fn missing(field: &Field, rows: usize) -> Result<ArrayRef> {
    crate::scalar_column(field, &crate::initial_default(field)?, rows)
}

/// `array` converted by `conv` to `target`.
fn convert(array: &ArrayRef, conv: &Conv, target: &DataType) -> Result<ArrayRef> {
    match conv {
        Conv::FloorNanos(unit) => {
            let DataType::Timestamp(_, tz) = target else {
                return Err(internal("a nanosecond cut to a non-timestamp type"));
            };
            let a = array
                .as_primitive_opt::<TimestampNanosecondType>()
                .ok_or_else(|| internal("a nanosecond cut of a non-nanosecond array"))?;
            // The floor of a value within a step of `i64::MIN` is below the carrier. Spark's own
            // behaviour there was not probed; `DATETIME_OVERFLOW` is Krishiv's choice (its text
            // readers raise it past the carrier too).
            let floored = a
                .try_unary::<_, TimestampNanosecondType, _>(|v| {
                    v.checked_sub(v.rem_euclid(*unit)).ok_or(())
                })
                .map_err(|()| {
                    KrishivError::from(DatetimeOverflow {
                        operation: "floor a nanosecond timestamp to its precision".to_owned(),
                    })
                })?;
            Ok(Arc::new(floored.with_timezone_opt(tz.clone())))
        }
        Conv::Same if array.data_type() == target => Ok(Arc::clone(array)),
        Conv::LongAsInt => Ok(Arc::new(
            array
                .as_primitive::<Int64Type>()
                .unary_opt::<_, Int32Type>(|v| i32::try_from(v).ok()),
        )),
        Conv::FixedDecimalBytes(width) => decimal_binary(array, Some(*width), target),
        Conv::Same | Conv::Cast if !is_nested(target) => cast_leaf(array, target),
        Conv::Same | Conv::Cast => convert(array, &same_conv(target), target),
        Conv::Struct(children) => {
            let DataType::Struct(fields) = target else {
                return Err(internal("struct conversion to a non-struct type"));
            };
            let sa = array
                .as_struct_opt()
                .ok_or_else(|| internal("struct conversion of a non-struct array"))?;
            let mut out = Vec::with_capacity(fields.len());
            for (field, child) in fields.iter().zip(children) {
                out.push(match child {
                    None => missing(field, sa.len())?,
                    Some((pos, c)) => convert(sa.column(*pos), c, field.data_type())?,
                });
            }
            let s = StructArray::try_new_with_length(
                fields.clone(),
                out,
                sa.nulls().cloned(),
                sa.len(),
            )
            .map_err(arrow_internal)?;
            Ok(Arc::new(s))
        }
        Conv::List(elem) => match target {
            DataType::List(field) if array.as_fixed_size_list_opt().is_some() => {
                let vectors = array.as_fixed_size_list();
                let (offsets, values) = vectors_as_list_parts(vectors)?;
                let values = convert(&values, elem, field.data_type())?;
                Ok(Arc::new(
                    ListArray::try_new(
                        Arc::clone(field),
                        offsets,
                        values,
                        vectors.nulls().cloned(),
                    )
                    .map_err(arrow_internal)?,
                ))
            }
            DataType::List(field) => {
                let la = array
                    .as_list_opt::<i32>()
                    .ok_or_else(|| internal("list conversion of a non-list array"))?;
                let values = convert(la.values(), elem, field.data_type())?;
                Ok(Arc::new(
                    ListArray::try_new(
                        Arc::clone(field),
                        la.offsets().clone(),
                        values,
                        la.nulls().cloned(),
                    )
                    .map_err(arrow_internal)?,
                ))
            }
            DataType::LargeList(field) => {
                let la = array
                    .as_list_opt::<i64>()
                    .ok_or_else(|| internal("list conversion of a non-list array"))?;
                let values = convert(la.values(), elem, field.data_type())?;
                Ok(Arc::new(
                    LargeListArray::try_new(
                        Arc::clone(field),
                        la.offsets().clone(),
                        values,
                        la.nulls().cloned(),
                    )
                    .map_err(arrow_internal)?,
                ))
            }
            _ => Err(internal("list conversion to a non-list type")),
        },
        Conv::Map(k, v) => {
            let DataType::Map(entries, sorted) = target else {
                return Err(internal("map conversion to a non-map type"));
            };
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(internal("map entries are not a struct"));
            };
            let ma = array
                .as_map_opt()
                .ok_or_else(|| internal("map conversion of a non-map array"))?;
            let (Some(kf), Some(vf)) = (kv.first(), kv.get(1)) else {
                return Err(internal("map entries need a key and a value"));
            };
            let keys = convert(ma.keys(), k, kf.data_type())?;
            let values = convert(ma.values(), v, vf.data_type())?;
            let entries_array = StructArray::try_new(kv.clone(), vec![keys, values], None)
                .map_err(arrow_internal)?;
            Ok(Arc::new(
                MapArray::try_new(
                    Arc::clone(entries),
                    ma.offsets().clone(),
                    entries_array,
                    ma.nulls().cloned(),
                    *sorted,
                )
                .map_err(arrow_internal)?,
            ))
        }
    }
}

fn is_nested(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) | DataType::Map(..)
    )
}

/// The identity conversion of a nested type (rebuilds it with the target's
/// field nullability and names).
fn same_conv(dt: &DataType) -> Conv {
    match dt {
        DataType::Struct(fs) => Conv::Struct(
            fs.iter()
                .enumerate()
                .map(|(i, f)| Some((i, same_conv(f.data_type()))))
                .collect(),
        ),
        DataType::List(f) | DataType::LargeList(f) => {
            Conv::List(Box::new(same_conv(f.data_type())))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => Conv::Map(
                Box::new(same_conv(kv[0].data_type())),
                Box::new(same_conv(kv[1].data_type())),
            ),
            _ => Conv::Same,
        },
        _ => Conv::Same,
    }
}

/// The offsets and values of the plain list a vector column reads as: `0, N, 2N, ..` over the values, which are
/// shared when no row is null; a null row is an empty slot, so the values of the other rows are gathered.
fn vectors_as_list_parts(
    vectors: &arrow_array::FixedSizeListArray,
) -> Result<(arrow_buffer::OffsetBuffer<i32>, ArrayRef)> {
    let n = usize::try_from(vectors.value_length())
        .map_err(|_| internal("a negative vector length"))?;
    let rows = vectors.len();
    let too_long = || internal("vectors too long for list offsets");
    let total = rows.checked_mul(n).ok_or_else(too_long)?;
    i32::try_from(total).map_err(|_| too_long())?;
    if vectors.null_count() == 0 {
        let offsets = arrow_buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(n, rows));
        return Ok((offsets, Arc::clone(vectors.values())));
    }
    let mut take = Vec::with_capacity(total);
    let mut lengths = Vec::with_capacity(rows);
    for row in 0..rows {
        if vectors.is_valid(row) {
            let start = u32::try_from(row * n).map_err(|_| too_long())?;
            take.extend(start..start + u32::try_from(n).map_err(|_| too_long())?);
            lengths.push(n);
        } else {
            lengths.push(0);
        }
    }
    let values = arrow_select::take::take(
        vectors.values().as_ref(),
        &arrow_array::UInt32Array::from(take),
        None,
    )
    .map_err(arrow_internal)?;
    Ok((arrow_buffer::OffsetBuffer::from_lengths(lengths), values))
}

fn pow10(scale: i8) -> i128 {
    u32::try_from(scale).map_or(1, |s| 10_i128.pow(s.min(38)))
}

/// A UUID's 16 big-endian bytes as text, as `java.util.UUID` prints it.
fn uuid_text(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(36);
    for (i, b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    out
}

/// A leaf conversion (see the module docs for the legal ones).
fn cast_leaf(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    use DataType as D;
    let from = array.data_type();
    if from == target {
        return Ok(Arc::clone(array));
    }
    let out: ArrayRef = match (from, target) {
        (D::Interval(IntervalUnit::YearMonth), _) => {
            let stored: ArrayRef = Arc::new(
                array
                    .as_primitive::<IntervalYearMonthType>()
                    .reinterpret_cast::<Int32Type>(),
            );
            return cast_leaf(&stored, target);
        }
        (D::Duration(TimeUnit::Microsecond), _) => {
            let stored: ArrayRef = Arc::new(
                array
                    .as_primitive::<DurationMicrosecondType>()
                    .reinterpret_cast::<Int64Type>(),
            );
            return cast_leaf(&stored, target);
        }
        (D::Int8 | D::Int16 | D::Date32, D::Interval(IntervalUnit::YearMonth)) => {
            let wide = cast_leaf(array, &D::Int32)?;
            return cast_leaf(&wide, target);
        }
        (D::Int32, D::Date32) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .reinterpret_cast::<Date32Type>(),
        ),
        (D::Date32, D::Int32) => Arc::new(
            array
                .as_primitive::<Date32Type>()
                .reinterpret_cast::<Int32Type>(),
        ),
        (D::Timestamp(TimeUnit::Microsecond, _), D::Int64) => Arc::new(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .reinterpret_cast::<Int64Type>(),
        ),
        (D::Int32, D::Interval(IntervalUnit::YearMonth)) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .reinterpret_cast::<IntervalYearMonthType>(),
        ),
        (D::Int64, D::Duration(TimeUnit::Microsecond)) => Arc::new(
            array
                .as_primitive::<Int64Type>()
                .reinterpret_cast::<DurationMicrosecondType>(),
        ),
        (D::Utf8View, D::BinaryView) => Arc::new(array.as_string_view().clone().to_binary_view()),
        (D::Utf8 | D::LargeUtf8 | D::Utf8View, D::Binary | D::LargeBinary | D::BinaryView) => {
            let values: Vec<Option<&[u8]>> = match from {
                D::Utf8 => array
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(str::as_bytes))
                    .collect(),
                D::LargeUtf8 => array
                    .as_string::<i64>()
                    .iter()
                    .map(|v| v.map(str::as_bytes))
                    .collect(),
                _ => array
                    .as_string_view()
                    .iter()
                    .map(|v| v.map(str::as_bytes))
                    .collect(),
            };
            binary_of(values, target)?
        }
        (D::Binary | D::LargeBinary | D::BinaryView, D::Utf8 | D::LargeUtf8 | D::Utf8View) => {
            let values: Vec<Option<&[u8]>> = match from {
                D::Binary => array.as_binary::<i32>().iter().collect(),
                D::LargeBinary => array.as_binary::<i64>().iter().collect(),
                _ => array.as_binary_view().iter().collect(),
            };
            let mut text: Vec<Option<&str>> = Vec::with_capacity(values.len());
            for v in values {
                text.push(match v {
                    None => None,
                    Some(b) => Some(std::str::from_utf8(b).map_err(|e| {
                        KrishivError::from(InvalidUtf8String {
                            str: format!("a BINARY value read as a STRING ({e})"),
                        })
                    })?),
                });
            }
            match target {
                D::Utf8 => Arc::new(StringArray::from(text)),
                D::LargeUtf8 => Arc::new(LargeStringArray::from(text)),
                _ => Arc::new(StringViewArray::from(text)),
            }
        }
        (D::Timestamp(TimeUnit::Microsecond, None), D::Duration(TimeUnit::Microsecond)) => {
            let micros = cast_leaf(array, &D::Int64)?;
            return cast_leaf(&micros, target);
        }
        (D::Date32, D::Int8 | D::Int16 | D::Int64 | D::Float64) => {
            let days = array.as_primitive::<Date32Type>();
            physical(days.iter().map(|v| v.map(i64::from)), target)?
        }
        (D::Int8 | D::Int16, D::Date32) => {
            let wide = cast_leaf(array, &D::Int32)?;
            Arc::new(
                wide.as_primitive::<Int32Type>()
                    .reinterpret_cast::<Date32Type>(),
            )
        }
        (
            D::Decimal32(..) | D::Decimal64(..) | D::Decimal128(..),
            D::Binary | D::LargeBinary | D::BinaryView,
        ) => decimal_binary(array, None, target)?,
        (
            D::Decimal32(..) | D::Decimal64(..) | D::Decimal128(..),
            D::Int8
            | D::Int16
            | D::Int32
            | D::Int64
            | D::Float64
            | D::Date32
            | D::Interval(IntervalUnit::YearMonth)
            | D::Duration(TimeUnit::Microsecond),
        ) => {
            // An INT32 or INT64 decimal: the stored integer, read as the
            // target's physical value.
            #[expect(clippy::cast_possible_truncation, reason = "stored as INT32 or INT64")]
            let stored: Vec<Option<i64>> = unscaled(array)?.map(|v| v.map(|v| v as i64)).collect();
            match target {
                D::Date32 | D::Interval(IntervalUnit::YearMonth) => {
                    let narrow = physical(stored.into_iter(), &D::Int32)?;
                    return cast_leaf(&narrow, target);
                }
                D::Duration(_) => {
                    let wide: ArrayRef = Arc::new(PrimitiveArray::<Int64Type>::from(stored));
                    return cast_leaf(&wide, target);
                }
                _ => physical(stored.into_iter(), target)?,
            }
        }
        (D::Utf8 | D::LargeUtf8 | D::Utf8View, _) => {
            let values: Vec<Option<&str>> = match from {
                D::Utf8 => array.as_string::<i32>().iter().collect(),
                D::LargeUtf8 => array.as_string::<i64>().iter().collect(),
                _ => array.as_string_view().iter().collect(),
            };
            match target {
                D::Utf8 => Arc::new(StringArray::from(values)),
                D::LargeUtf8 => Arc::new(LargeStringArray::from(values)),
                D::Utf8View => Arc::new(StringViewArray::from(values)),
                _ => return Err(internal(format!("cannot cast {from} to {target}"))),
            }
        }
        (D::Binary | D::LargeBinary | D::BinaryView, _) => {
            let values: Vec<Option<&[u8]>> = match from {
                D::Binary => array.as_binary::<i32>().iter().collect(),
                D::LargeBinary => array.as_binary::<i64>().iter().collect(),
                _ => array.as_binary_view().iter().collect(),
            };
            match target {
                D::Binary => Arc::new(BinaryArray::from(values)),
                D::LargeBinary => Arc::new(LargeBinaryArray::from(values)),
                D::BinaryView => Arc::new(BinaryViewArray::from(values)),
                _ => return Err(internal(format!("cannot cast {from} to {target}"))),
            }
        }
        (D::FixedSizeBinary(16), D::Utf8 | D::LargeUtf8 | D::Utf8View) => {
            let text: StringArray = array
                .as_fixed_size_binary()
                .iter()
                .map(|v| v.map(uuid_text))
                .collect();
            return cast_leaf(&(Arc::new(text) as ArrayRef), target);
        }
        (D::FixedSizeBinary(_), _) => {
            let values: BinaryArray = array.as_fixed_size_binary().iter().collect();
            return cast_leaf(&(Arc::new(values) as ArrayRef), target);
        }
        (D::Timestamp(unit, _), D::Timestamp(_, tz)) => match unit {
            TimeUnit::Second => Arc::new(
                array
                    .as_primitive::<TimestampSecondType>()
                    .clone()
                    .with_timezone_opt(tz.clone()),
            ),
            TimeUnit::Millisecond => Arc::new(
                array
                    .as_primitive::<TimestampMillisecondType>()
                    .clone()
                    .with_timezone_opt(tz.clone()),
            ),
            TimeUnit::Microsecond => Arc::new(
                array
                    .as_primitive::<TimestampMicrosecondType>()
                    .clone()
                    .with_timezone_opt(tz.clone()),
            ),
            TimeUnit::Nanosecond => Arc::new(
                array
                    .as_primitive::<TimestampNanosecondType>()
                    .clone()
                    .with_timezone_opt(tz.clone()),
            ),
        },
        (D::Date32, D::Timestamp(TimeUnit::Microsecond, None)) => Arc::new(
            array
                .as_primitive::<Date32Type>()
                .try_unary::<_, TimestampMicrosecondType, KrishivError>(|d| {
                    i64::from(d).checked_mul(86_400_000_000).ok_or_else(|| {
                        CastOverflow {
                            value: d.to_string(),
                            source_type: "\"DATE\"".to_owned(),
                            target_type: "\"TIMESTAMP_NTZ\"".to_owned(),
                        }
                        .into()
                    })
                })?,
        ),
        (D::Float32, D::Float64) => Arc::new(
            array
                .as_primitive::<Float32Type>()
                .unary::<_, arrow_array::types::Float64Type>(f64::from),
        ),
        (
            D::Decimal32(_, s1) | D::Decimal64(_, s1) | D::Decimal128(_, s1),
            D::Decimal64(_, s2) | D::Decimal128(_, s2),
        ) => {
            let m = pow10(*s2 - *s1);
            // In range for every value of the file's precision; a corrupt
            // file can hold larger ones, which must not overflow.
            let overflow = |v: i128| -> KrishivError {
                CastOverflow {
                    value: v.to_string(),
                    source_type: format!("\"{}\"", spark_name(from).to_ascii_uppercase()),
                    target_type: format!("\"{}\"", spark_name(target).to_ascii_uppercase()),
                }
                .into()
            };
            let wide: Vec<i128> = match from {
                D::Decimal32(..) => array
                    .as_primitive::<Decimal32Type>()
                    .values()
                    .iter()
                    .map(|&v| i128::from(v))
                    .collect(),
                D::Decimal64(..) => array
                    .as_primitive::<Decimal64Type>()
                    .values()
                    .iter()
                    .map(|&v| i128::from(v))
                    .collect(),
                _ => array.as_primitive::<Decimal128Type>().values().to_vec(),
            };
            let valid = |i: usize| array.is_valid(i);
            let scaled = |i: usize, v: i128| {
                if valid(i) {
                    v.checked_mul(m).ok_or_else(|| overflow(v))
                } else {
                    Ok(0)
                }
            };
            match target {
                D::Decimal64(p2, s2) => {
                    let values = wide
                        .iter()
                        .enumerate()
                        .map(|(i, &v)| {
                            let u = scaled(i, v)?;
                            i64::try_from(u).map_err(|_| overflow(v))
                        })
                        .collect::<Result<Vec<i64>>>()?;
                    Arc::new(
                        PrimitiveArray::<Decimal64Type>::new(values.into(), array.nulls().cloned())
                            .with_precision_and_scale(*p2, *s2)
                            .map_err(arrow_internal)?,
                    )
                }
                D::Decimal128(p2, s2) => {
                    let values = wide
                        .iter()
                        .enumerate()
                        .map(|(i, &v)| scaled(i, v))
                        .collect::<Result<Vec<i128>>>()?;
                    Arc::new(
                        PrimitiveArray::<Decimal128Type>::new(
                            values.into(),
                            array.nulls().cloned(),
                        )
                        .with_precision_and_scale(*p2, *s2)
                        .map_err(arrow_internal)?,
                    )
                }
                other => return Err(internal(format!("cannot widen a decimal to {other}"))),
            }
        }
        _ => cast_int(array, target)?,
    };
    Ok(out)
}

/// Bytes as a binary column of the table's width.
fn binary_of(values: Vec<Option<&[u8]>>, target: &DataType) -> Result<ArrayRef> {
    Ok(match target {
        DataType::Binary => Arc::new(BinaryArray::from(values)),
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from(values)),
        DataType::BinaryView => Arc::new(BinaryViewArray::from(values)),
        other => return Err(internal(format!("cannot read bytes as {other}"))),
    })
}

/// The unscaled values of a decimal array of any carrier.
fn unscaled(array: &ArrayRef) -> Result<Box<dyn Iterator<Item = Option<i128>> + '_>> {
    Ok(match array.data_type() {
        DataType::Decimal32(..) => Box::new(
            array
                .as_primitive::<Decimal32Type>()
                .iter()
                .map(|v| v.map(i128::from)),
        ),
        DataType::Decimal64(..) => Box::new(
            array
                .as_primitive::<Decimal64Type>()
                .iter()
                .map(|v| v.map(i128::from)),
        ),
        DataType::Decimal128(..) => Box::new(array.as_primitive::<Decimal128Type>().iter()),
        other => return Err(internal(format!("{other} is not a decimal"))),
    })
}

/// A byte-stored decimal as `binary`: the big-endian two's complement of the
/// unscaled value, `width` bytes wide (a `FIXED_LEN_BYTE_ARRAY` column) or
/// in the fewest bytes (a `BYTE_ARRAY` column as writers encode it).
fn decimal_binary(array: &ArrayRef, width: Option<usize>, target: &DataType) -> Result<ArrayRef> {
    let values: Vec<Option<[u8; 32]>> = unscaled(array)?
        .map(|v| {
            v.map(|v| {
                let mut bytes = [if v < 0 { u8::MAX } else { 0 }; 32];
                bytes[16..].copy_from_slice(&v.to_be_bytes());
                bytes
            })
        })
        .collect();
    let slices = values.iter().map(|v| {
        v.as_ref().map(|b| {
            let start = match width {
                Some(w) => b.len().saturating_sub(w),
                // Drop each byte that only repeats the next one's sign bit.
                None => b
                    .windows(2)
                    .take_while(|p| matches!((p[0], p[1] >> 7), (0, 0) | (u8::MAX, 1)))
                    .count(),
            };
            b.get(start..).unwrap_or(b)
        })
    });
    binary_of(slices.collect(), target)
}

/// A physical integer read as the table's integer or `double`: narrower
/// integers keep the low bits, as Spark's vectorized reader does.
fn physical(values: impl Iterator<Item = Option<i64>>, target: &DataType) -> Result<ArrayRef> {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "the physical value read at the table's width, as Spark does"
    )]
    Ok(match target {
        DataType::Int8 => Arc::new(PrimitiveArray::<Int8Type>::from_iter(
            values.map(|v| v.map(|v| v as i8)),
        )),
        DataType::Int16 => Arc::new(PrimitiveArray::<Int16Type>::from_iter(
            values.map(|v| v.map(|v| v as i16)),
        )),
        DataType::Int32 => Arc::new(PrimitiveArray::<Int32Type>::from_iter(
            values.map(|v| v.map(|v| v as i32)),
        )),
        DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from_iter(values)),
        DataType::Float64 => Arc::new(
            PrimitiveArray::<arrow_array::types::Float64Type>::from_iter(
                values.map(|v| v.map(|v| v as f64)),
            ),
        ),
        other => return Err(internal(format!("cannot read an integer as {other}"))),
    })
}

/// Integer sources: widening to a wider integer, `double` or decimal, and
/// checked narrowing.
fn cast_int(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    let values: Vec<Option<i64>> = match array.data_type() {
        DataType::Int8 => array
            .as_primitive::<Int8Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int16 => array
            .as_primitive::<Int16Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int32 => array
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int64 => array.as_primitive::<Int64Type>().iter().collect(),
        other => return Err(internal(format!("cannot cast {other} to {target}"))),
    };
    let source = spark_name(array.data_type());
    let overflow = |v: i64| -> KrishivError {
        CastOverflow {
            value: v.to_string(),
            source_type: format!("\"{}\"", source.to_ascii_uppercase()),
            target_type: format!("\"{}\"", spark_name(target).to_ascii_uppercase()),
        }
        .into()
    };
    macro_rules! narrow {
        ($t:ty, $arrow:ty) => {{
            let mut out: Vec<Option<$t>> = Vec::with_capacity(values.len());
            for v in &values {
                out.push(match v {
                    None => None,
                    Some(v) => Some(<$t>::try_from(*v).map_err(|_| overflow(*v))?),
                });
            }
            Arc::new(PrimitiveArray::<$arrow>::from(out)) as ArrayRef
        }};
    }
    Ok(match target {
        DataType::Int8 => narrow!(i8, Int8Type),
        DataType::Int16 => narrow!(i16, Int16Type),
        DataType::Int32 => narrow!(i32, Int32Type),
        DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from(values)),
        DataType::Float64 => {
            #[expect(
                clippy::cast_precision_loss,
                reason = "only int8/16/32 sources are legal, exact in f64"
            )]
            let out: Vec<Option<f64>> = values.iter().map(|v| v.map(|v| v as f64)).collect();
            Arc::new(PrimitiveArray::<arrow_array::types::Float64Type>::from(out))
        }
        DataType::Decimal64(p, s) => {
            let m = pow10(*s);
            let out: Vec<Option<i64>> = values
                .iter()
                .map(|v| v.and_then(|v| i64::try_from(i128::from(v) * m).ok()))
                .collect();
            Arc::new(
                PrimitiveArray::<Decimal64Type>::from(out)
                    .with_precision_and_scale(*p, *s)
                    .map_err(arrow_internal)?,
            )
        }
        DataType::Decimal128(p, s) => {
            let m = pow10(*s);
            let out: Vec<Option<i128>> = values
                .iter()
                .map(|v| v.map(|v| i128::from(v) * m))
                .collect();
            Arc::new(
                PrimitiveArray::<Decimal128Type>::from(out)
                    .with_precision_and_scale(*p, *s)
                    .map_err(arrow_internal)?,
            )
        }
        other => return Err(internal(format!("cannot cast an integer to {other}"))),
    })
}

#[cfg(test)]
mod cast_tests;

#[cfg(test)]
#[path = "schema_map_floor_tests.rs"]
mod floor_tests;

#[cfg(test)]
mod by_position_tests {
    use super::*;
    use arrow_array::Int32Array;

    /// The values of the table's columns `a` and `b` (NULL: `None`) read from one row of a file whose
    /// k-th column holds `k`, marked as nameless.
    fn read(file: &[&str], project: &[&str]) -> Result<Vec<Option<i32>>> {
        let ints = |names: &[&str]| -> Vec<Field> {
            let int = |n: &&str| Field::new(*n, DataType::Int32, true);
            names.iter().map(int).collect()
        };
        let table = Arc::new(Schema::new(ints(&["a", "b"])));
        let mut req =
            ScanRequest::new(table, project.iter().map(|n| ColumnPath::new(*n)).collect());
        req.mapping = FieldMapping::ByName {
            case_sensitive: false,
        };
        let marked = Schema::new(ints(file)).with_metadata(std::collections::HashMap::from([(
            BY_POSITION_KEY.to_owned(),
            "true".to_owned(),
        )]));
        let mapper = SchemaMapper::new(&req, Arc::new(marked), "memory://x/f")?;
        let wanted = mapper.file_output_schema();
        let column = |f: &Arc<Field>| -> ArrayRef {
            let k = file.iter().position(|n| n == f.name()).unwrap();
            Arc::new(Int32Array::from(vec![i32::try_from(k).unwrap()]))
        };
        let columns = wanted.fields().iter().map(column).collect();
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
        let batch = RecordBatch::try_new_with_options(Arc::clone(wanted), columns, &options)
            .map_err(arrow_internal)?;
        let out = mapper.map_batch(&batch)?;
        let value = |c: &ArrayRef| c.as_primitive::<Int32Type>().iter().next().unwrap();
        Ok(out.columns().iter().map(value).collect())
    }

    #[test]
    fn a_nameless_file_is_read_by_position() {
        let two = ["_col0", "_col1"];
        assert_eq!(read(&two, &["a", "b"]).unwrap(), [Some(0), Some(1)]);
        // The position is the one in the table, not in the projection.
        assert_eq!(read(&two, &["b"]).unwrap(), [Some(1)]);
        assert_eq!(read(&["_col0"], &["a", "b"]).unwrap(), [Some(0), None]);
    }

    /// Spark 4.2.0 `OrcUtils.requestedColumnIds` asserts the same.
    #[test]
    fn a_nameless_file_wider_than_the_table_fails() {
        let e = read(&["_col0", "_col1", "_col2"], &["a"]).unwrap_err();
        assert!(e.to_string().contains("FAILED_READ_FILE"), "{e}");
    }
}

#[cfg(test)]
#[path = "schema_map_convert_tests.rs"]
mod convert_tests;
