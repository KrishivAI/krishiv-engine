// SPDX-License-Identifier: Apache-2.0
//! `GEOMETRY` and `GEOGRAPHY` columns in Parquet (P2b row 4), as Spark 4.2 reads and writes them
//! (`research/2026-11-07-spark-parquet-geo.md`, a real Spark 4.2.0 run).
//!
//! A column is `BINARY` annotated `GEOMETRY(crs)` or `GEOGRAPHY(crs, SPHERICAL)`; each row holds
//! the WKB only, and the SRID comes from the schema, so the engine's in-memory form is the
//! struct `(srid, wkb)` with the schema's SRID in every row.
//!
//! - **Read.** The SRID is the footer's Spark schema (`geometry(EPSG:3857)`) when it has one
//!   for the column, else the logical type's CRS (`srid_of_crs`: none is `OGC:CRS84`; an unknown
//!   CRS, `srid:N` and PROJJSON are `ST_INVALID_CRS_VALUE`). Every value is validated and
//!   re-encoded little endian (`geo::rewrite`); a malformed one fails the scan with
//!   `WKB_PARSE_ERROR`. A plain `BINARY` column stays `binary`.
//! - **Write.** A column of fixed SRID is written as `BINARY` with the logical type and
//!   the CRS string Spark writes (`SRID:0`, `OGC:CRS84`, `EPSG:3857`, ... explicitly; arrow-rs's
//!   own conversion would write `srid:0`, which Spark 4.2 refuses to read). `GEOMETRY(ANY)` and
//!   `GEOGRAPHY(ANY)` are `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE`, as in Spark. Not written: the
//!   bounding-box statistics of Spark's files (they need the parquet crate's `geospatial`
//!   feature and its 11 crates; only a reader that prunes by them needs them).
//!
//! Both hold at any depth, in structs, arrays and maps. In memory a spatial value is told from a
//! user's struct by its field's Spark type tag, which also has the SRID. A field keeps its other
//! metadata both ways, its Iceberg field id among them.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, Int32Array, LargeListArray, ListArray, MapArray, OffsetSizeTrait, RecordBatch,
    StructArray,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as ArrowType, Field, FieldRef, Fields, Schema, SchemaRef};
use krishiv_types::arrow::{
    SPARK_TYPE_METADATA_KEY, SPATIAL_SRID_FIELD, SPATIAL_WKB_FIELD, is_spatial_struct,
};
use krishiv_types::geo::{ByteOrder, SpatialKind, rewrite, srid_of_crs};
use krishiv_types::{DataType, Srid};
use parquet::basic::{EdgeInterpolationAlgorithm, LogicalType, Repetition, Type as PhysicalType};
use parquet::file::metadata::KeyValue;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor, Type, TypePtr};

use super::variant::{group_fields, list_element, rebuild_group, write_failed};
use crate::error::{FormatError, FormatResult, unsupported_column};

/// Spark's footer key for the schema JSON.
const ROW_METADATA_KEY: &str = "org.apache.spark.sql.parquet.row.metadata";

/// A spatial column: its kind and the SRID of every row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Spatial {
    geography: bool,
    srid: i32,
}

impl Spatial {
    fn kind(self) -> SpatialKind {
        if self.geography {
            SpatialKind::Geography
        } else {
            SpatialKind::Geometry
        }
    }

    fn data_type(self) -> DataType {
        let srid = Srid::Fixed(self.srid);
        if self.geography {
            DataType::Geography { srid }
        } else {
            DataType::Geometry { srid }
        }
    }

    /// The spatial type of an in-memory field, `None` for any other field (and for one of mixed SRIDs).
    fn of(f: &Field) -> Option<Self> {
        if !is_spatial_struct(f.data_type()) {
            return None;
        }
        match DataType::from_arrow_field(f) {
            Ok(DataType::Geometry {
                srid: Srid::Fixed(srid),
            }) => Some(Self {
                geography: false,
                srid,
            }),
            Ok(DataType::Geography {
                srid: Srid::Fixed(srid),
            }) => Some(Self {
                geography: true,
                srid,
            }),
            _ => None,
        }
    }
}

/// Whether the leaf `column` is annotated `GEOMETRY` or `GEOGRAPHY`.
pub(super) fn is_spatial(column: &ColumnDescriptor) -> bool {
    matches!(
        column.logical_type_ref(),
        Some(LogicalType::Geometry(_) | LogicalType::Geography(_))
    )
}

/// Whether `f` is, or holds at any depth, a spatial column of one SRID.
fn holds_spatial(f: &Field) -> bool {
    match f.data_type() {
        t if is_spatial_struct(t) => Spatial::of(f).is_some(),
        ArrowType::Struct(children) => children.iter().any(|c| holds_spatial(c)),
        ArrowType::List(e) | ArrowType::LargeList(e) | ArrowType::Map(e, _) => holds_spatial(e),
        _ => false,
    }
}

/// The top-level columns of a file that are spatial, or hold a spatial value at any depth.
#[derive(Debug, Clone, Default)]
pub(crate) struct Geos {
    pub(crate) roots: HashSet<String>,
}

impl Geos {
    /// The heap these hold, for the metadata cache's budget: one bucket per
    /// slot (the name plus its control byte and growth slack) and each column name.
    pub(crate) fn heap_size(&self) -> usize {
        self.roots.capacity() * (std::mem::size_of::<String>() + 1)
            + self.roots.iter().map(String::capacity).sum::<usize>()
    }

    /// `fields` (the reader's top-level fields) of a file with `descr` and `footer`, a value
    /// annotated `GEOMETRY` or `GEOGRAPHY` typed as the engine's spatial type.
    ///
    /// # Errors
    /// `ST_INVALID_CRS_VALUE` for a CRS Spark does not read.
    pub(super) fn engine_fields(
        descr: &SchemaDescriptor,
        footer: Option<&Vec<KeyValue>>,
        fields: Vec<FieldRef>,
    ) -> FormatResult<(Vec<FieldRef>, Self)> {
        let types = descr.root_schema().get_fields();
        if !types.iter().any(nested_spatial) {
            return Ok((fields, Self::default()));
        }
        let declared = spark_schema(footer);
        let out = engine_children(&fields.into(), types, declared.as_ref())?;
        let roots = out
            .iter()
            .filter(|f| holds_spatial(f))
            .map(|f| f.name().clone())
            .collect();
        Ok((out.iter().cloned().collect(), Self { roots }))
    }
}

/// The footer's Spark schema, when it has one that parses.
fn spark_schema(footer: Option<&Vec<KeyValue>>) -> Option<DataType> {
    let json = footer?
        .iter()
        .find(|kv| kv.key == ROW_METADATA_KEY)?
        .value
        .as_deref()?;
    DataType::from_json(json).ok()
}

fn other_shape() -> FormatError {
    FormatError::Corrupt("a GEOMETRY or GEOGRAPHY inside a column of another shape".to_owned())
}

/// The fields of a struct (or of the file) whose Parquet children are `types` and whose Spark type
/// is `declared`, their spatial values typed.
fn engine_children(
    fields: &Fields,
    types: &[TypePtr],
    declared: Option<&DataType>,
) -> FormatResult<Fields> {
    fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            // In order, as the reader made them: two fields may share a name.
            let t = if fields.len() == types.len() {
                types.get(i)
            } else {
                types.iter().find(|t| t.name() == f.name())
            };
            let declared = match declared {
                Some(DataType::Struct(s)) => s
                    .fields()
                    .iter()
                    .find(|d| d.name() == f.name())
                    .map(krishiv_types::StructField::data_type),
                _ => None,
            };
            t.map_or_else(|| Ok(Arc::clone(f)), |t| engine_field(f, t, declared))
        })
        .collect()
}

/// `f`, decoded from the Parquet type `t`, with its spatial values (at any depth) typed.
fn engine_field(f: &FieldRef, t: &TypePtr, declared: Option<&DataType>) -> FormatResult<FieldRef> {
    if !nested_spatial(t) {
        return Ok(Arc::clone(f));
    }
    let data_type = match f.data_type() {
        ArrowType::Struct(children) => {
            ArrowType::Struct(engine_children(children, group_fields(t), declared)?)
        }
        ArrowType::List(e) | ArrowType::LargeList(e) => {
            let element = match declared {
                Some(DataType::Array(a)) => Some(a.element_type()),
                _ => None,
            };
            let info = t.get_basic_info();
            // A repeated field outside a `LIST` group is a list of itself.
            let t = if info.has_repetition() && info.repetition() == Repetition::REPEATED {
                t
            } else {
                list_element(t).ok_or_else(other_shape)?
            };
            let e = engine_field(e, t, element)?;
            match f.data_type() {
                ArrowType::List(_) => ArrowType::List(e),
                _ => ArrowType::LargeList(e),
            }
        }
        ArrowType::Map(entries, sorted) => {
            let (ArrowType::Struct(kv), Some(repeated)) =
                (entries.data_type(), group_fields(t).first())
            else {
                return Err(other_shape());
            };
            let (key, value) = match declared {
                Some(DataType::Map(m)) => (Some(m.key_type()), Some(m.value_type())),
                _ => (None, None),
            };
            let kv = kv
                .iter()
                .zip(group_fields(repeated))
                .zip([key, value])
                .map(|((f, t), declared)| engine_field(f, t, declared))
                .collect::<FormatResult<Fields>>()?;
            let entries = entries.as_ref().clone();
            ArrowType::Map(
                Arc::new(entries.with_data_type(ArrowType::Struct(kv))),
                *sorted,
            )
        }
        _ => {
            let spatial = leaf(t, declared)?.ok_or_else(other_shape)?;
            let typed = spatial
                .data_type()
                .to_arrow_field(f.name().clone(), f.is_nullable());
            // The file field's own metadata stays: Iceberg finds the column by its field id.
            let mut metadata = f.metadata().clone();
            metadata.extend(typed.metadata().clone());
            return Ok(Arc::new(typed.with_metadata(metadata)));
        }
    };
    Ok(Arc::new(f.as_ref().clone().with_data_type(data_type)))
}

/// The spatial type of the Parquet leaf `t`, which the Spark schema says is `declared`.
fn leaf(t: &Type, declared: Option<&DataType>) -> FormatResult<Option<Spatial>> {
    let (geography, crs) = match t.get_basic_info().logical_type_ref() {
        Some(LogicalType::Geometry(g)) => (false, g.crs.as_deref()),
        Some(LogicalType::Geography(g)) => (true, g.crs.as_deref()),
        _ => return Ok(None),
    };
    // The footer's Spark schema wins, as in `ParquetFileFormat`.
    let srid = match declared {
        Some(DataType::Geometry {
            srid: Srid::Fixed(srid),
        }) if !geography => *srid,
        Some(DataType::Geography {
            srid: Srid::Fixed(srid),
        }) if geography => *srid,
        _ => srid_of_crs(crs, geography).map_err(FormatError::Other)?,
    };
    Ok(Some(Spatial { geography, srid }))
}

/// Whether `t`, or a leaf below it, is annotated `GEOMETRY` or `GEOGRAPHY`.
fn nested_spatial(t: &TypePtr) -> bool {
    if t.is_group() {
        return t.get_fields().iter().any(nested_spatial);
    }
    matches!(
        t.get_basic_info().logical_type_ref(),
        Some(LogicalType::Geometry(_) | LogicalType::Geography(_))
    )
}

/// `batch` with the spatial values (each a `BINARY` of WKB) of its columns `roots` as the in-memory
/// struct of `engine`, the file's engine schema. A column may have only some of its nested fields.
///
/// # Errors
/// `WKB_PARSE_ERROR` (as a failed read) for a value that is not well-formed WKB.
pub(super) fn to_engine(
    batch: &RecordBatch,
    engine: &Schema,
    roots: &HashSet<String>,
) -> FormatResult<RecordBatch> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        match engine.field_with_name(f.name()) {
            Ok(target) if roots.contains(f.name()) => {
                let (f, c) = engine_array(f, c, target)?;
                columns.push(c);
                fields.push(f);
            }
            _ => {
                columns.push(Arc::clone(c));
                fields.push(Arc::clone(f));
            }
        }
    }
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// The decoded column `a` of field `f`, and the field, with the spatial values of `target` (the
/// field in the engine schema) in their in-memory form.
fn engine_array(f: &FieldRef, a: &ArrayRef, target: &Field) -> FormatResult<(FieldRef, ArrayRef)> {
    if !holds_spatial(target) {
        return Ok((Arc::clone(f), Arc::clone(a)));
    }
    if let Some(spatial) = Spatial::of(target) {
        return Ok((Arc::new(target.clone()), spatial_column(a, spatial)?));
    }
    rebuilt(f, a, target, &engine_array, FormatError::Corrupt)
}

/// What [`rebuilt`] makes of a nested field and its values, for the field of the schema it follows.
type Convert<'a> = &'a dyn Fn(&FieldRef, &ArrayRef, &Field) -> FormatResult<(FieldRef, ArrayRef)>;

/// The struct, list or map `a` of field `f` with each nested field converted, where `like` has the
/// same shape (its structs may have more fields).
fn rebuilt(
    f: &FieldRef,
    a: &ArrayRef,
    like: &Field,
    convert: Convert<'_>,
    fail: fn(String) -> FormatError,
) -> FormatResult<(FieldRef, ArrayRef)> {
    let bad = |e: arrow_schema::ArrowError| fail(e.to_string());
    let array: ArrayRef = match (a.data_type(), like.data_type()) {
        (ArrowType::Struct(_), ArrowType::Struct(like)) => {
            Arc::new(rebuilt_struct(a.as_struct(), like, convert, fail)?)
        }
        (ArrowType::List(e), ArrowType::List(like)) => {
            let l = a.as_list::<i32>();
            let (e, values) = convert(e, l.values(), like)?;
            let (offsets, nulls) = (l.offsets().clone(), l.nulls().cloned());
            Arc::new(ListArray::try_new(e, offsets, values, nulls).map_err(bad)?)
        }
        (ArrowType::LargeList(e), ArrowType::LargeList(like)) => {
            let l = a.as_list::<i64>();
            let (e, values) = convert(e, l.values(), like)?;
            let (offsets, nulls) = (l.offsets().clone(), l.nulls().cloned());
            Arc::new(LargeListArray::try_new(e, offsets, values, nulls).map_err(bad)?)
        }
        (ArrowType::Map(e, sorted), ArrowType::Map(like, _)) => {
            let ArrowType::Struct(like) = like.data_type() else {
                return Err(other_shape());
            };
            let m = a.as_map();
            let entries = rebuilt_struct(m.entries(), like, convert, fail)?;
            let e = e
                .as_ref()
                .clone()
                .with_data_type(entries.data_type().clone());
            let (offsets, nulls) = (m.offsets().clone(), m.nulls().cloned());
            Arc::new(MapArray::try_new(Arc::new(e), offsets, entries, nulls, *sorted).map_err(bad)?)
        }
        (got, _) => return Err(fail(format!("a GEOMETRY or GEOGRAPHY inside a {got}"))),
    };
    let f = f.as_ref().clone().with_data_type(array.data_type().clone());
    Ok((Arc::new(f), array))
}

fn rebuilt_struct(
    s: &StructArray,
    like: &Fields,
    convert: Convert<'_>,
    fail: fn(String) -> FormatError,
) -> FormatResult<StructArray> {
    let (fields, columns): (Vec<FieldRef>, Vec<ArrayRef>) = s
        .fields()
        .iter()
        .zip(s.columns())
        .enumerate()
        .map(|(i, (f, c))| match field_like(s, i, like) {
            Some(like) => convert(f, c, like),
            None => Ok((Arc::clone(f), Arc::clone(c))),
        })
        .collect::<FormatResult<Vec<_>>>()?
        .into_iter()
        .unzip();
    StructArray::try_new(fields.into(), columns, s.nulls().cloned())
        .map_err(|e| fail(e.to_string()))
}

/// The field of `like` for field `i` of `s`: by place when they have the same number, else by name.
fn field_like<'a>(s: &StructArray, i: usize, like: &'a Fields) -> Option<&'a FieldRef> {
    if s.num_columns() == like.len() {
        return like.get(i);
    }
    let name = s.fields().get(i)?.name();
    like.iter().find(|l| l.name() == name)
}

/// The WKB bytes of row `i` of a binary column, `None` for NULL.
fn bytes(a: &ArrayRef, i: usize) -> FormatResult<Option<&[u8]>> {
    if a.is_null(i) {
        return Ok(None);
    }
    Ok(Some(match a.data_type() {
        ArrowType::Binary => a.as_binary::<i32>().value(i),
        ArrowType::LargeBinary => a.as_binary::<i64>().value(i),
        ArrowType::BinaryView => a.as_binary_view().value(i),
        other => {
            return Err(FormatError::Corrupt(format!(
                "a GEOMETRY column read as {other}"
            )));
        }
    }))
}

fn spatial_column(a: &ArrayRef, spatial: Spatial) -> FormatResult<ArrayRef> {
    let mut wkb = BinaryViewBuilder::with_capacity(a.len());
    for i in 0..a.len() {
        match bytes(a, i)? {
            Some(v) => {
                let v = rewrite(v, spatial.kind(), ByteOrder::Ndr).map_err(FormatError::Failed)?;
                wkb.append_value(v);
            }
            // The struct is NULL here; its WKB child holds an empty placeholder.
            None => wkb.append_value([]),
        }
    }
    let srid = Int32Array::from(vec![spatial.srid; a.len()]);
    let nulls = a.nulls().cloned();
    let fields = Fields::from(vec![
        Field::new(SPATIAL_SRID_FIELD, ArrowType::Int32, false),
        Field::new(SPATIAL_WKB_FIELD, ArrowType::BinaryView, false),
    ]);
    StructArray::try_new(
        fields,
        vec![Arc::new(srid) as ArrayRef, Arc::new(wkb.finish())],
        nulls,
    )
    .map(|s| Arc::new(s) as ArrayRef)
    .map_err(|e| FormatError::Corrupt(e.to_string()))
}

/// `schema` when it has spatial values to write, at any depth.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for `GEOMETRY(ANY)` / `GEOGRAPHY(ANY)`.
pub(super) fn spatial_schema(schema: &SchemaRef) -> FormatResult<Option<SchemaRef>> {
    if let Some(f) = schema.fields().iter().find(|f| mixed(f)) {
        return Err(unsupported_column("Parquet", f));
    }
    let any = schema.fields().iter().any(|f| holds_spatial(f));
    Ok(any.then(|| Arc::clone(schema)))
}

/// Whether `f` is, or holds at any depth, a `GEOMETRY(ANY)` or `GEOGRAPHY(ANY)`.
fn mixed(f: &Field) -> bool {
    match f.data_type() {
        t if is_spatial_struct(t) => matches!(
            DataType::from_arrow_field(f),
            Ok(DataType::Geometry { srid: Srid::Any } | DataType::Geography { srid: Srid::Any })
        ),
        ArrowType::Struct(children) => children.iter().any(|c| mixed(c)),
        ArrowType::List(e) | ArrowType::LargeList(e) | ArrowType::Map(e, _) => mixed(e),
        _ => false,
    }
}

/// `schema` with each spatial value stored as a plain `BINARY` of WKB.
pub(super) fn stored_schema(schema: &Schema) -> SchemaRef {
    let fields: Fields = schema.fields().iter().map(stored_field).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn stored_field(f: &FieldRef) -> FieldRef {
    if !holds_spatial(f) {
        return Arc::clone(f);
    }
    if Spatial::of(f).is_some() {
        return wkb_field(f);
    }
    let data_type = match f.data_type() {
        ArrowType::Struct(children) => {
            ArrowType::Struct(children.iter().map(stored_field).collect())
        }
        ArrowType::List(e) => ArrowType::List(stored_field(e)),
        ArrowType::LargeList(e) => ArrowType::LargeList(stored_field(e)),
        ArrowType::Map(e, sorted) => ArrowType::Map(stored_field(e), *sorted),
        t => t.clone(),
    };
    Arc::new(f.as_ref().clone().with_data_type(data_type))
}

/// The stored field of the spatial field `f`: its Spark type is not that of a binary, all else stays.
fn wkb_field(f: &Field) -> FieldRef {
    let mut metadata = f.metadata().clone();
    metadata.remove(SPARK_TYPE_METADATA_KEY);
    Arc::new(
        f.clone()
            .with_data_type(ArrowType::BinaryView)
            .with_metadata(metadata),
    )
}

/// `batch` with each spatial value of `spatial`, the schema of the write, replaced by its WKB.
///
/// # Errors
/// `WriteFailed` when a value is not the spatial struct, or has another SRID than its column: the
/// file says one SRID for the column, so the value is refused, not relabelled.
pub(super) fn to_stored(batch: &RecordBatch, spatial: &Schema) -> FormatResult<RecordBatch> {
    let schema = batch.schema();
    let (fields, columns): (Vec<FieldRef>, Vec<ArrayRef>) = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(spatial.fields())
        .map(|((f, c), like)| {
            check_srids(c, like, None)?;
            stored_array(f, c, like)
        })
        .collect::<FormatResult<Vec<_>>>()?
        .into_iter()
        .unzip();
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| FormatError::WriteFailed(e.to_string()))
}

/// Refuses a spatial value of `a` with another SRID than its column in `like`. Only the values the
/// write stores count: `visible` has the rows of `a` that no NULL parent hides and that are in a
/// list or a map (`None`: all of them). What another row holds is a placeholder.
fn check_srids(a: &ArrayRef, like: &Field, visible: Option<&NullBuffer>) -> FormatResult<()> {
    if !holds_spatial(like) {
        return Ok(());
    }
    let visible = NullBuffer::union(visible, a.nulls());
    if let Some(spatial) = Spatial::of(like) {
        return check_srid(a, like, spatial, visible.as_ref());
    }
    let fields = |s: &StructArray, like: &Fields, visible: Option<&NullBuffer>| {
        (0..s.num_columns()).try_for_each(|i| match field_like(s, i, like) {
            Some(like) => check_srids(s.column(i), like, visible),
            None => Ok(()),
        })
    };
    match (a.data_type(), like.data_type()) {
        (ArrowType::Struct(_), ArrowType::Struct(like)) => {
            fields(a.as_struct(), like, visible.as_ref())
        }
        (ArrowType::List(_), ArrowType::List(like)) => {
            let l = a.as_list::<i32>();
            let elements = elements(l.offsets(), l.values().len(), visible.as_ref());
            check_srids(l.values(), like, Some(&elements))
        }
        (ArrowType::LargeList(_), ArrowType::LargeList(like)) => {
            let l = a.as_list::<i64>();
            let elements = elements(l.offsets(), l.values().len(), visible.as_ref());
            check_srids(l.values(), like, Some(&elements))
        }
        (ArrowType::Map(..), ArrowType::Map(like, _)) => {
            let ArrowType::Struct(like) = like.data_type() else {
                return Ok(());
            };
            let m = a.as_map();
            let elements = elements(m.offsets(), m.entries().len(), visible.as_ref());
            fields(m.entries(), like, Some(&elements))
        }
        // Another shape: [`stored_array`] refuses it.
        _ => Ok(()),
    }
}

/// Which of the `len` elements behind `offsets` are in a visible row.
fn elements<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    len: usize,
    visible: Option<&NullBuffer>,
) -> NullBuffer {
    let mut out = BooleanBufferBuilder::new(len);
    for (i, w) in offsets.windows(2).enumerate() {
        if let [start, end] = w
            && visible.is_none_or(|v| v.is_valid(i))
        {
            out.append_n(start.as_usize().saturating_sub(out.len()), false);
            out.append_n(end.as_usize().saturating_sub(out.len()), true);
        }
    }
    out.append_n(len.saturating_sub(out.len()), false);
    NullBuffer::new(out.finish())
}

/// [`check_srids`] of the spatial column `a`.
fn check_srid(
    a: &ArrayRef,
    like: &Field,
    spatial: Spatial,
    visible: Option<&NullBuffer>,
) -> FormatResult<()> {
    let (wkb, srids) = spatial_parts(a)?;
    for i in 0..a.len() {
        if visible.is_some_and(|v| v.is_null(i)) || wkb.is_null(i) {
            continue;
        }
        let srid = srids.is_valid(i).then(|| srids.value(i));
        if srid != Some(spatial.srid) {
            return Err(FormatError::WriteFailed(format!(
                "a value with SRID {} in the column {} of type {}",
                srid.map_or_else(|| "NULL".to_owned(), |s| s.to_string()),
                like.name(),
                spatial.data_type().sql()
            )));
        }
    }
    Ok(())
}

/// The WKB and the SRIDs of the spatial column `a`.
fn spatial_parts(a: &ArrayRef) -> FormatResult<(&ArrayRef, &Int32Array)> {
    let bad = |what: &str| FormatError::WriteFailed(what.to_owned());
    let s = a
        .as_struct_opt()
        .ok_or_else(|| bad("a spatial column that is not a struct"))?;
    let wkb = s
        .column_by_name(SPATIAL_WKB_FIELD)
        .ok_or_else(|| bad("a spatial struct without WKB"))?;
    let srids = s
        .column_by_name(SPATIAL_SRID_FIELD)
        .and_then(|c| c.as_primitive_opt::<Int32Type>())
        .ok_or_else(|| bad("a spatial struct without an SRID"))?;
    Ok((wkb, srids))
}

/// The column `a` of field `f`, and the field, with the spatial values of `like` as their WKB.
fn stored_array(f: &FieldRef, a: &ArrayRef, like: &Field) -> FormatResult<(FieldRef, ArrayRef)> {
    if !holds_spatial(like) {
        return Ok((Arc::clone(f), Arc::clone(a)));
    }
    if Spatial::of(like).is_none() {
        return rebuilt(f, a, like, &stored_array, FormatError::WriteFailed);
    }
    let (wkb, _) = spatial_parts(a)?;
    let data = wkb
        .to_data()
        .into_builder()
        .nulls(NullBuffer::union(wkb.nulls(), a.nulls()))
        .build()
        .map_err(|e| FormatError::WriteFailed(e.to_string()))?;
    Ok((wkb_field(like), arrow_array::make_array(data)))
}

/// The Parquet schema `descr` of `spatial` (as stored) with each spatial value annotated
/// `GEOMETRY(crs)` or `GEOGRAPHY(crs, SPHERICAL)` with the CRS string Spark writes.
///
/// # Errors
/// `WriteFailed` when the schema cannot be rebuilt.
pub(super) fn annotate(
    descr: &SchemaDescriptor,
    spatial: &Schema,
) -> FormatResult<SchemaDescriptor> {
    let root = descr.root_schema();
    let children = zipped(root.get_fields(), spatial.fields())?;
    let root = Type::group_type_builder(root.name())
        .with_fields(children)
        .build()
        .map_err(|e| write_failed(&e))?;
    Ok(SchemaDescriptor::new(Arc::new(root)))
}

/// The types of a group's children, which arrow-rs writes in the order of the Arrow `fields`.
fn zipped(types: &[TypePtr], fields: &[FieldRef]) -> FormatResult<Vec<TypePtr>> {
    types
        .iter()
        .zip(fields)
        .map(|(t, f)| annotate_type(t, f))
        .collect()
}

fn annotate_type(t: &TypePtr, f: &Field) -> FormatResult<TypePtr> {
    if !holds_spatial(f) {
        return Ok(Arc::clone(t));
    }
    if let Some(spatial) = Spatial::of(f) {
        return annotate_leaf(t, spatial);
    }
    // A list or a map has a repeated group around its element, or its key and value.
    let repeated = |fields: &[FieldRef]| {
        group_fields(t)
            .iter()
            .map(|r| rebuild_group(r, zipped(group_fields(r), fields)?, None))
            .collect::<FormatResult<Vec<_>>>()
    };
    let children = match f.data_type() {
        ArrowType::Struct(children) => zipped(group_fields(t), children)?,
        ArrowType::List(e) | ArrowType::LargeList(e) => repeated(std::slice::from_ref(e))?,
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(kv) => repeated(kv)?,
            _ => return Ok(Arc::clone(t)),
        },
        _ => return Ok(Arc::clone(t)),
    };
    rebuild_group(t, children, None)
}

/// The binary `t`, annotated as `spatial`, its repetition and field id kept.
fn annotate_leaf(t: &TypePtr, spatial: Spatial) -> FormatResult<TypePtr> {
    let crs = Srid::crs(spatial.srid, spatial.geography).map(str::to_owned);
    let logical = if spatial.geography {
        LogicalType::geography(crs, Some(EdgeInterpolationAlgorithm::SPHERICAL))
    } else {
        LogicalType::geometry(crs)
    };
    let info = t.get_basic_info();
    let mut b = Type::primitive_type_builder(t.name(), PhysicalType::BYTE_ARRAY)
        .with_logical_type(Some(logical));
    if info.has_repetition() {
        b = b.with_repetition(info.repetition());
    }
    if info.has_id() {
        b = b.with_id(Some(info.id()));
    }
    b.build().map(Arc::new).map_err(|e| write_failed(&e))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const GEOMETRY: DataType = DataType::Geometry {
        srid: Srid::Fixed(3857),
    };

    /// A spatial field with the Iceberg field id 7.
    fn spatial(name: &str, t: &DataType, nullable: bool) -> Field {
        let f = t.to_arrow_field(name.to_owned(), nullable);
        let mut metadata: HashMap<String, String> = f.metadata().clone().into();
        metadata.insert(crate::FIELD_ID_KEY.to_owned(), "7".to_owned());
        f.with_metadata(metadata)
    }

    fn schema() -> Schema {
        let geography = DataType::Geography {
            srid: Srid::Fixed(4326),
        };
        let entries = ArrowType::Struct(
            vec![
                spatial("key", &GEOMETRY, false),
                spatial("value", &geography, true),
            ]
            .into(),
        );
        Schema::new(vec![
            spatial("g", &GEOMETRY, true),
            Field::new("plain", ArrowType::BinaryView, true),
            Field::new(
                "s",
                ArrowType::Struct(vec![spatial("in", &GEOMETRY, true)].into()),
                true,
            ),
            Field::new(
                "l",
                ArrowType::List(Arc::new(spatial("element", &geography, true))),
                true,
            ),
            Field::new(
                "m",
                ArrowType::Map(Arc::new(Field::new("key_value", entries, false)), false),
                true,
            ),
        ])
    }

    #[test]
    fn spatial_values_are_annotated_at_any_depth_and_read_back() {
        let schema = schema();
        let stored = stored_schema(&schema);
        let descr = parquet::arrow::ArrowSchemaConverter::new()
            .convert(&stored)
            .unwrap();
        let got = annotate(&descr, &schema).unwrap();
        let annotated: Vec<(String, bool)> = got
            .columns()
            .iter()
            .filter_map(|c| match c.logical_type_ref() {
                Some(LogicalType::Geometry(g)) if g.crs.as_deref() == Some("EPSG:3857") => {
                    Some((c.path().string(), false))
                }
                Some(LogicalType::Geography(g))
                    if g.crs.as_deref() == Some("OGC:CRS84")
                        && g.algorithm == Some(EdgeInterpolationAlgorithm::SPHERICAL) =>
                {
                    Some((c.path().string(), true))
                }
                _ => None,
            })
            .collect();
        let want = [
            ("g", false),
            ("s.in", false),
            ("l.list.element", true),
            ("m.key_value.key", false),
            ("m.key_value.value", true),
        ];
        assert_eq!(annotated, want.map(|(p, g)| (p.to_owned(), g)));
        // Everything but the annotation stays: ids, repetition, list and map groups.
        for (a, b) in got.columns().iter().zip(descr.columns()) {
            assert_eq!(a.path(), b.path());
            assert_eq!(a.max_def_level(), b.max_def_level());
            assert_eq!(a.max_rep_level(), b.max_rep_level());
            let id = |t: &TypePtr| t.get_basic_info().has_id().then(|| t.get_basic_info().id());
            assert_eq!(id(&a.self_type_ptr()), id(&b.self_type_ptr()));
        }

        // The file's annotations alone give the engine's fields back, with their ids.
        let fields = stored.fields().iter().cloned().collect();
        let (fields, geos) = Geos::engine_fields(&got, None, fields).unwrap();
        assert_eq!(Fields::from(fields), schema.fields);
        let roots: HashSet<String> = ["g", "s", "l", "m"].map(str::to_owned).into();
        assert_eq!(geos.roots, roots);
    }

    #[test]
    fn a_mixed_srid_is_refused_at_any_depth() {
        let any = DataType::Geometry { srid: Srid::Any }.to_arrow_field("in".to_owned(), true);
        for t in [
            ArrowType::Struct(vec![any.clone()].into()),
            ArrowType::List(Arc::new(any)),
        ] {
            let schema = Arc::new(Schema::new(vec![Field::new("c", t, true)]));
            assert!(spatial_schema(&schema).is_err());
        }
    }

    /// The file names one SRID for the column: a value of another one is refused, at any depth, and a NULL
    /// has none to compare.
    #[test]
    fn a_value_of_another_srid_is_refused() {
        let values = |srids: Vec<Option<i32>>, wkb: Vec<Option<&[u8]>>, valid: Vec<bool>| {
            let f = spatial("g", &GEOMETRY, true);
            let ArrowType::Struct(fields) = f.data_type().clone() else {
                unreachable!("a spatial field is a struct")
            };
            let fields: Fields = fields
                .iter()
                .map(|c| Arc::new(c.as_ref().clone().with_nullable(true)))
                .collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(srids)),
                Arc::new(arrow_array::BinaryViewArray::from(wkb)),
            ];
            let array = StructArray::new(fields, columns, Some(valid.into()));
            (f.with_data_type(array.data_type().clone()), Arc::new(array))
        };
        let point: &[u8] = &[1, 1, 0, 0, 0];
        for nested in [false, true] {
            let group = |f: Field| Field::new("s", ArrowType::Struct(vec![f].into()), true);
            let table = spatial("g", &GEOMETRY, true);
            let table = Schema::new(vec![if nested { group(table) } else { table }]);
            let stored = |srids, wkb, valid| {
                let (f, a) = values(srids, wkb, valid);
                let (f, a): (Field, ArrayRef) = if nested {
                    let s = StructArray::new(vec![f.clone()].into(), vec![a], None);
                    (group(f), Arc::new(s))
                } else {
                    (f, a)
                };
                let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![a]).unwrap();
                to_stored(&batch, &table)
            };
            stored(
                vec![Some(3857), Some(4326), Some(0)],
                vec![Some(point), Some(point), None],
                vec![true, false, true],
            )
            .unwrap();
            for srid in [Some(4326), None] {
                let e = stored(vec![Some(3857), srid], vec![Some(point); 2], vec![true; 2])
                    .unwrap_err()
                    .to_string();
                let want = srid.map_or("NULL".to_owned(), |s| s.to_string());
                assert!(
                    e.contains(&format!(
                        "SRID {want} in the column g of type GEOMETRY(3857)"
                    )),
                    "{e}"
                );
            }
        }
    }

    /// A row the file does not store is not checked: an element under a NULL struct, in a NULL list, or
    /// outside a sliced list or map. The stored rows beside it are.
    #[test]
    fn the_srid_of_a_value_the_file_does_not_store_is_not_checked() {
        let f = spatial("g", &GEOMETRY, true);
        let ArrowType::Struct(parts) = f.data_type().clone() else {
            unreachable!("a spatial field is a struct")
        };
        let point: &[u8] = &[1, 1, 0, 0, 0];
        let values = |srids: Vec<i32>| -> ArrayRef {
            let n = srids.len();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(srids)),
                Arc::new(arrow_array::BinaryViewArray::from(vec![point; n])),
            ];
            Arc::new(StructArray::new(parts.clone(), columns, None))
        };
        let write = |a: ArrayRef| {
            let f = Field::new("c", a.data_type().clone(), true);
            let schema = Arc::new(Schema::new(vec![f]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![a]).unwrap();
            to_stored(&batch, &schema)
        };
        let under = |srids, valid: Vec<bool>| -> ArrayRef {
            let fields = Fields::from(vec![f.clone()]);
            Arc::new(StructArray::new(
                fields,
                vec![values(srids)],
                Some(valid.into()),
            ))
        };
        let list = |srids, lengths: [usize; 3], valid: Vec<bool>| -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(f.clone()),
                OffsetBuffer::from_lengths(lengths),
                values(srids),
                Some(valid.into()),
            ))
        };
        let map = |srids: Vec<i32>, lengths: [usize; 3]| -> ArrayRef {
            let keys = Int32Array::from_iter_values(0..i32::try_from(srids.len()).unwrap());
            let fields = Fields::from(vec![
                Field::new("key", ArrowType::Int32, false),
                f.clone().with_name("value"),
            ]);
            let entries = StructArray::new(fields, vec![Arc::new(keys), values(srids)], None);
            let e = Field::new("key_value", entries.data_type().clone(), false);
            let offsets = OffsetBuffer::from_lengths(lengths);
            Arc::new(MapArray::new(Arc::new(e), offsets, entries, None, false))
        };

        write(under(vec![0, 3857], vec![false, true])).unwrap();
        write(under(vec![0, 3857], vec![true, true])).unwrap_err();

        write(list(
            vec![3857, 0, 3857],
            [1, 1, 1],
            vec![true, false, true],
        ))
        .unwrap();
        write(list(vec![3857, 0, 3857], [1, 1, 1], vec![true; 3])).unwrap_err();
        let l = list(vec![0, 3857, 3857, 0], [1, 2, 1], vec![true; 3]);
        write(l.slice(1, 1)).unwrap();
        write(l.slice(0, 2)).unwrap_err();
        write(l.slice(1, 2)).unwrap_err();

        let m = map(vec![0, 3857, 3857, 0], [1, 2, 1]);
        write(m.slice(1, 1)).unwrap();
        write(m.slice(0, 2)).unwrap_err();

        // A NULL struct around the list hides its elements too.
        let outer = |valid: Vec<bool>| -> ArrayRef {
            let l = list(vec![0, 3857, 3857], [1, 1, 1], vec![true; 3]);
            let field = Field::new("l", l.data_type().clone(), true);
            Arc::new(StructArray::new(
                vec![field].into(),
                vec![l],
                Some(valid.into()),
            ))
        };
        write(outer(vec![false, true, true])).unwrap();
        write(outer(vec![true; 3])).unwrap_err();
    }

    /// `binaryAsString` leaves a spatial column binary beside a vector of structs, whose several leaves
    /// are under one fixed-size list, and inside a struct with one.
    #[test]
    fn binary_as_string_keeps_a_spatial_column_beside_a_vector_of_structs() {
        use crate::format::{Encoder as _, FileFormat as _};
        use crate::{MetadataNeeds, ScanRequest};

        let env = super::super::tests::Env::new();
        let o = env.options(&[("spark.sql.parquet.binaryAsString", "true")]);
        let pair = Fields::from(vec![
            Field::new("x", ArrowType::Int32, true),
            Field::new("y", ArrowType::Int32, true),
        ]);
        let xs: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let pairs = StructArray::new(pair.clone(), vec![Arc::clone(&xs), xs], None);
        let item = Arc::new(Field::new("item", ArrowType::Struct(pair), true));
        let vectors: ArrayRef = Arc::new(arrow_array::FixedSizeListArray::new(
            item,
            2,
            Arc::new(pairs),
            None,
        ));
        let mut point = vec![1, 1, 0, 0, 0];
        point.extend([1.0_f64, 2.0].iter().flat_map(|v| v.to_le_bytes()));
        let wkb: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from(vec![
            Some(point.as_slice()),
            None,
        ]));
        let g = spatial_column(
            &wkb,
            Spatial {
                geography: false,
                srid: 3857,
            },
        )
        .unwrap();
        let v = Field::new("v", vectors.data_type().clone(), true);
        let inner = Fields::from(vec![v.clone(), spatial("g", &GEOMETRY, true)]);
        let s = StructArray::new(
            inner.clone(),
            vec![Arc::clone(&vectors), Arc::clone(&g)],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            v,
            spatial("g", &GEOMETRY, true),
            Field::new("s", ArrowType::Struct(inner), true),
            Field::new("b", ArrowType::BinaryView, true),
        ]));
        let b: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from(vec![b"hi".as_ref(); 2]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![vectors, g, Arc::new(s), b]);
        let batch = batch.unwrap();
        let mut encoder =
            super::super::ParquetFormat::encoder_with(&schema, &env.options(&[]), |p| p).unwrap();
        encoder.write(&batch).unwrap();
        let mut bytes = Vec::new();
        while let Some(b) = encoder.take_bytes() {
            bytes.extend_from_slice(&b);
        }
        bytes.extend_from_slice(&encoder.finish().unwrap().tail);
        let file = env.put("vectors.parquet", bytes);
        let meta = env
            .rt
            .block_on(env.io.read_metadata(
                &super::super::ParquetFormat,
                &file,
                MetadataNeeds::default(),
                &o,
            ))
            .unwrap();
        let out = env
            .scan(&file, &ScanRequest::all(meta.schema()), &o)
            .unwrap();
        assert_eq!(out[0].column(1).as_ref(), batch.column(1).as_ref());
        let s = out[0].column(2).as_struct();
        assert_eq!(s.column(1).as_ref(), batch.column(1).as_ref());
        assert_eq!(out[0].column(3).data_type(), &ArrowType::Utf8View);
    }
}
