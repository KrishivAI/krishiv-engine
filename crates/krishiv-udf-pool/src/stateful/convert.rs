// SPDX-License-Identifier: Apache-2.0
//! State values between Python's pickled rows and the engine's row encoding.
//!
//! PySpark's client sends a state value as the pickle of the row's internal tuple and reads one back with
//! `pickle.loads`. The state store holds Krishiv's `RowValue` bytes instead: two equal tuples can pickle to different
//! bytes, so a pickled map key or grouping key can not be compared or stored as it is. [`RowCodec`] converts both ways
//! for one schema. Incoming values follow Spark's `EvaluatePython.makeFromJava`: a value of another Python type becomes
//! NULL, integers wrap to the column's width, a string column takes the text of a number.
//!
//! Known differences, each a named error: a bytes, list, dict, tuple or datetime value for a string column (Spark
//! stores the text Java prints), bytes for an array or struct column, a NULL map key, and the types [`check`] refuses.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType,
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Time64NanosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{
    Array as _, ArrayRef, BinaryViewArray, BooleanArray, ListArray, MapArray, NullArray,
    PrimitiveArray, StringViewArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType as ArrowType, Fields, TimeUnit};
use bytes::Bytes;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivUnsupportedFeature, NullMapKey,
    NumericValueOutOfRangeWithoutSuggestion, StructArrayLengthMismatch,
};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_kernels::text::{java_decimal_string, java_double_string, java_parse_decimal};
use krishiv_types::{DataType, StructType};

use super::pickle::{self, Node, NodeId, Pickled, Writer};

/// Cells one [`RowCodec::arrays`] call visits at most. A pickle names an object twice for a few bytes, so a small
/// message can stand for a very large value.
const MAX_CELLS: usize = 16 << 20;

/// Bytes of strings, decimals and binaries one call may build beyond the length of its pickles.
///
/// A pickle can name one value many times, and each use is a copy in the column.
const MAX_SHARED_BYTES: usize = 256 << 20;

/// Where a value is: the pickle and its node, or no value because the parent is NULL.
type Cell = Option<(usize, NodeId)>;

/// Converts rows of one schema between pickles and `RowValue` bytes.
#[derive(Debug)]
pub(crate) struct RowCodec {
    /// The columns' types, nullable throughout and with user-defined types replaced by their SQL type.
    types: Vec<DataType>,
    fields: Fields,
    /// The columns with the nullability the user declared, which a restart is checked against.
    declared: Fields,
    children: Vec<Shape>,
    /// The schema JSON of every struct, the row's own first: what PySpark builds its row converters from.
    converters: Vec<String>,
    binary_as_bytes: bool,
}

/// How a value is written, which its Arrow type alone does not say: a struct's converter.
#[derive(Debug)]
enum Shape {
    Leaf,
    List(Box<Shape>),
    Map(Box<Shape>, Box<Shape>),
    Struct {
        converter: usize,
        children: Vec<Shape>,
    },
}

/// Refuses the types that have no conversion here. PySpark itself has none for the calendar and year-month intervals.
fn check(ty: &DataType) -> Result<(), KrishivError> {
    let refused = |t: &DataType| {
        matches!(
            t,
            DataType::CalendarInterval
                | DataType::YearMonthInterval { .. }
                | DataType::TimestampNanos { .. }
                | DataType::TimestampNtzNanos { .. }
                | DataType::Variant
                | DataType::Geometry { .. }
                | DataType::Geography { .. }
        )
    };
    if ty.any_type(&refused) {
        return Err(unsupported(format!("Python state of type {}", ty.sql())));
    }
    Ok(())
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn internal(e: impl std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("a Python state value could not be converted: {e}"),
    }
    .into()
}

impl RowCodec {
    /// The codec for rows of `schema`. `binary_as_bytes` is `spark.sql.execution.pyspark.binaryAsBytes`: Python gets
    /// `bytes` when it is true, else `bytearray`.
    pub(crate) fn new(schema: &StructType, binary_as_bytes: bool) -> Result<Self, KrishivError> {
        let whole = DataType::Struct(schema.clone());
        let declared = whole.without_udts();
        let plain = declared.as_nullable();
        check(&plain)?;
        let (DataType::Struct(declared), DataType::Struct(plain)) = (declared, plain) else {
            return Err(internal("a row's type is not a struct"));
        };
        let mut converters = vec![whole.json()];
        let children = schema
            .fields()
            .iter()
            .map(|f| shape(f.data_type(), &mut converters))
            .collect();
        Ok(Self {
            types: plain
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect(),
            fields: plain
                .fields()
                .iter()
                .map(|f| f.data_type().to_arrow_field(f.name(), true))
                .collect(),
            declared: declared
                .fields()
                .iter()
                .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
                .collect(),
            children,
            converters,
            binary_as_bytes,
        })
    }

    /// The Arrow columns of a row.
    pub(crate) fn fields(&self) -> &Fields {
        &self.fields
    }

    /// The columns as the user declared them.
    pub(crate) fn declared(&self) -> &Fields {
        &self.declared
    }

    /// The columns of pickled rows, one row for each pickle.
    pub(crate) fn arrays(&self, values: &[&[u8]]) -> Result<Vec<ArrayRef>, KrishivError> {
        let pickles = values
            .iter()
            .map(|v| pickle::read(v))
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows = Vec::with_capacity(pickles.len());
        for p in &pickles {
            let Node::Tuple(items) = p.node(p.root()) else {
                return Err(internal("the value is not a tuple"));
            };
            check_width(self.types.len(), items.len())?;
            rows.push(items);
        }
        let mut builder = Builder {
            pickles: &pickles,
            budget: MAX_CELLS,
            bytes: values
                .iter()
                .fold(MAX_SHARED_BYTES, |sum, v| sum.saturating_add(v.len())),
        };
        self.types
            .iter()
            .enumerate()
            .map(|(c, ty)| {
                let cells: Vec<Cell> = rows
                    .iter()
                    .enumerate()
                    .map(|(p, items)| items.get(c).map(|id| (p, *id)))
                    .collect();
                builder.build(ty, &cells)
            })
            .collect()
    }

    /// Pickled rows to `RowValue` bytes.
    pub(crate) fn decode(&self, values: &[&[u8]]) -> Result<Vec<Bytes>, KrishivError> {
        let columns = self.arrays(values)?;
        (0..values.len())
            .map(|row| {
                let mut out = Vec::new();
                encode_row(&columns, row, &mut out).map_err(internal)?;
                Ok(Bytes::from(out))
            })
            .collect()
    }

    /// `RowValue` bytes to pickled rows, each of which `pickle.loads` turns into a `Row`.
    pub(crate) fn encode(&self, rows: &[&[u8]]) -> Result<Vec<Vec<u8>>, KrishivError> {
        let columns = decode_rows(&self.fields, rows).map_err(internal)?;
        (0..rows.len())
            .map(|row| {
                let mut out = RowWriter {
                    codec: self,
                    pickle: Writer::new(),
                    memo: vec![None; self.converters.len()],
                };
                out.row(0, &self.children, &columns, row)?;
                Ok(out.pickle.finish())
            })
            .collect()
    }
}

fn shape(ty: &DataType, converters: &mut Vec<String>) -> Shape {
    match ty {
        DataType::Array(a) => Shape::List(Box::new(shape(a.element_type(), converters))),
        DataType::Map(m) => {
            let key = shape(m.key_type(), converters);
            Shape::Map(Box::new(key), Box::new(shape(m.value_type(), converters)))
        }
        DataType::Struct(s) => {
            let converter = converters.len();
            converters.push(ty.json());
            Shape::Struct {
                converter,
                children: s
                    .fields()
                    .iter()
                    .map(|f| shape(f.data_type(), converters))
                    .collect(),
            }
        }
        DataType::Udt(u) => shape(u.sql_type(), converters),
        _ => Shape::Leaf,
    }
}

fn check_width(expected: usize, actual: usize) -> Result<(), KrishivError> {
    if expected == actual {
        return Ok(());
    }
    Err(StructArrayLengthMismatch {
        expected: expected.to_string(),
        actual: actual.to_string(),
    }
    .into())
}

/// Builds a column at a time, so the recursion is as deep as the type and not as the value.
struct Builder<'p, 'b> {
    pickles: &'p [Pickled<'b>],
    budget: usize,
    bytes: usize,
}

impl<'p, 'b> Builder<'p, 'b> {
    fn node(&self, cell: Cell) -> Option<&'p Node<'b>> {
        let (p, id) = cell?;
        match self.pickles.get(p)?.node(id) {
            Node::None => None,
            node => Some(node),
        }
    }

    fn build(&mut self, ty: &DataType, cells: &[Cell]) -> Result<ArrayRef, KrishivError> {
        self.budget = self.budget.checked_sub(cells.len()).ok_or_else(|| {
            unsupported(format!(
                "a Python state value of more than {MAX_CELLS} cells"
            ))
        })?;
        Ok(match ty {
            DataType::Null => Arc::new(NullArray::new(cells.len())),
            DataType::Boolean => Arc::new(
                cells
                    .iter()
                    .map(|c| match self.node(*c) {
                        Some(Node::Bool(b)) => Some(*b),
                        _ => None,
                    })
                    .collect::<BooleanArray>(),
            ),
            DataType::Byte => self.ints::<Int8Type>(ty, cells, |v| {
                let [a, ..] = v.to_le_bytes();
                Some(i8::from_le_bytes([a]))
            }),
            DataType::Short => self.ints::<Int16Type>(ty, cells, |v| {
                let [a, b, ..] = v.to_le_bytes();
                Some(i16::from_le_bytes([a, b]))
            }),
            DataType::Integer => self.ints::<Int32Type>(ty, cells, |v| {
                let [a, b, c, d, ..] = v.to_le_bytes();
                Some(i32::from_le_bytes([a, b, c, d]))
            }),
            DataType::Long => self.ints::<Int64Type>(ty, cells, Some),
            // A date out of range is not wrapped: Spark takes a date only from a Java Integer.
            DataType::Date => self.ints::<Date32Type>(ty, cells, |v| i32::try_from(v).ok()),
            DataType::Timestamp | DataType::TimestampNtz => {
                self.ints::<TimestampMicrosecondType>(ty, cells, Some)
            }
            DataType::DayTimeInterval { .. } => {
                self.ints::<DurationMicrosecondType>(ty, cells, Some)
            }
            DataType::Time { .. } => self.ints::<Time64NanosecondType>(ty, cells, Some),
            DataType::Float => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "Spark stores the double's nearest float"
                )]
                let narrow = |v: f64| v as f32;
                primitive::<Float32Type>(ty, cells.iter().map(|c| self.float(*c).map(narrow)))
            }
            DataType::Double => primitive::<Float64Type>(ty, cells.iter().map(|c| self.float(*c))),
            DataType::Decimal(d) => {
                let values = cells
                    .iter()
                    .map(|c| match self.node(*c) {
                        Some(Node::Decimal(text)) => decimal(text, d.precision(), d.scale()),
                        _ => Ok(None),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if matches!(ty.to_arrow(), ArrowType::Decimal64(..)) {
                    let values = values
                        .into_iter()
                        .map(|v| v.map(i64::try_from).transpose().map_err(internal))
                        .collect::<Result<Vec<_>, _>>()?;
                    primitive::<Decimal64Type>(ty, values.into_iter())
                } else {
                    primitive::<Decimal128Type>(ty, values.into_iter())
                }
            }
            DataType::String | DataType::CollatedString(_) => {
                self.take_bytes(cells)?;
                let values = cells
                    .iter()
                    .map(|c| self.node(*c).map(text).transpose())
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(values.into_iter().collect::<StringViewArray>())
            }
            DataType::Binary => {
                self.take_bytes(cells)?;
                Arc::new(
                    cells
                        .iter()
                        .map(|c| match self.node(*c) {
                            Some(Node::Bytes(b)) => Some(*b),
                            Some(Node::Str(s)) => Some(s.as_bytes()),
                            _ => None,
                        })
                        .collect::<BinaryViewArray>(),
                )
            }
            DataType::Array(a) => self.list(ty, a.element_type(), cells)?,
            DataType::Map(m) => self.map(ty, m.key_type(), m.value_type(), cells)?,
            DataType::Struct(s) => self.fields(ty, s, cells)?,
            other => return Err(unsupported(format!("Python state of type {}", other.sql()))),
        })
    }

    /// An integer column. An integer no Java long holds is a `BigInteger` in Spark, which no such column takes.
    fn ints<T: ArrowPrimitiveType>(
        &self,
        ty: &DataType,
        cells: &[Cell],
        convert: impl Fn(i64) -> Option<T::Native>,
    ) -> ArrayRef {
        primitive::<T>(
            ty,
            cells.iter().map(|c| match self.node(*c) {
                Some(Node::Int(v)) => i64::try_from(*v).ok().and_then(&convert),
                _ => None,
            }),
        )
    }

    fn float(&self, cell: Cell) -> Option<f64> {
        match self.node(cell) {
            Some(Node::Float(v)) => Some(*v),
            _ => None,
        }
    }

    fn list(
        &mut self,
        ty: &DataType,
        element: &DataType,
        cells: &[Cell],
    ) -> Result<ArrayRef, KrishivError> {
        let ArrowType::List(field) = ty.to_arrow() else {
            return Err(internal("an array's type is not a list"));
        };
        let (mut children, mut lengths, mut valid) = (Vec::new(), Vec::new(), Vec::new());
        for cell in cells {
            let items = match self.node(*cell) {
                Some(Node::List(items) | Node::Tuple(items)) => Some(items),
                Some(Node::Bytes(_)) => {
                    return Err(unsupported(
                        "bytes as a Python state value of ARRAY type".into(),
                    ));
                }
                _ => None,
            };
            let pickle = cell.map_or(0, |(p, _)| p);
            let items = items.map(Vec::as_slice);
            valid.push(items.is_some());
            let len = items.map_or(0, <[_]>::len);
            self.room(children.len().saturating_add(len))?;
            lengths.push(len);
            children.extend(
                items
                    .unwrap_or_default()
                    .iter()
                    .map(|id| Some((pickle, *id))),
            );
        }
        let values = self.build(element, &children)?;
        let offsets = OffsetBuffer::from_lengths(lengths);
        Ok(Arc::new(
            ListArray::try_new(field, offsets, values, Some(NullBuffer::from(valid)))
                .map_err(internal)?,
        ))
    }

    /// Entries in the dict's order. Keys that become equal on conversion stay two entries, as in Spark.
    fn map(
        &mut self,
        ty: &DataType,
        key: &DataType,
        value: &DataType,
        cells: &[Cell],
    ) -> Result<ArrayRef, KrishivError> {
        let ArrowType::Map(field, sorted) = ty.to_arrow() else {
            return Err(internal("a map's type is not a map"));
        };
        let ArrowType::Struct(entry_fields) = field.data_type().clone() else {
            return Err(internal("a map's entries are not a struct"));
        };
        let (mut keys, mut values, mut lengths, mut valid) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for cell in cells {
            let entries = match self.node(*cell) {
                Some(Node::Dict(entries)) => Some(entries.as_slice()),
                _ => None,
            };
            let pickle = cell.map_or(0, |(p, _)| p);
            valid.push(entries.is_some());
            let len = entries.map_or(0, <[_]>::len);
            self.room(keys.len().saturating_add(len))?;
            lengths.push(len);
            for (k, v) in entries.unwrap_or_default() {
                keys.push(Some((pickle, *k)));
                values.push(Some((pickle, *v)));
            }
        }
        let keys = self.build(key, &keys)?;
        if keys.logical_null_count() > 0 {
            return Err(NullMapKey {}.into());
        }
        let values = self.build(value, &values)?;
        let entries =
            StructArray::try_new(entry_fields, vec![keys, values], None).map_err(internal)?;
        let offsets = OffsetBuffer::from_lengths(lengths);
        let valid = Some(NullBuffer::from(valid));
        Ok(Arc::new(
            MapArray::try_new(field, offsets, entries, valid, sorted).map_err(internal)?,
        ))
    }

    fn fields(
        &mut self,
        ty: &DataType,
        schema: &StructType,
        cells: &[Cell],
    ) -> Result<ArrayRef, KrishivError> {
        let ArrowType::Struct(fields) = ty.to_arrow() else {
            return Err(internal("a struct's type is not a struct"));
        };
        let width = schema.fields().len();
        let mut rows = Vec::with_capacity(cells.len());
        for cell in cells {
            // A list is no Java array and becomes NULL; a tuple is one.
            rows.push(match (self.node(*cell), cell) {
                (Some(Node::Tuple(items)), Some((pickle, _))) => {
                    check_width(width, items.len())?;
                    Some((*pickle, items))
                }
                (Some(Node::Bytes(_)), _) => {
                    return Err(unsupported(
                        "bytes as a Python state value of STRUCT type".into(),
                    ));
                }
                _ => None,
            });
        }
        let valid = Some(NullBuffer::from(
            rows.iter().map(Option::is_some).collect::<Vec<_>>(),
        ));
        if width == 0 {
            return Ok(Arc::new(StructArray::new_empty_fields(cells.len(), valid)));
        }
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(c, f)| {
                let cells: Vec<Cell> = rows
                    .iter()
                    .map(|row| row.and_then(|(p, items)| items.get(c).map(|id| (p, *id))))
                    .collect();
                self.build(f.data_type(), &cells)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(
            StructArray::try_new(fields, columns, valid).map_err(internal)?,
        ))
    }

    /// Checks the budget while children are gathered, before the memory for all of them is taken.
    fn room(&self, cells: usize) -> Result<(), KrishivError> {
        if cells > self.budget {
            return Err(unsupported(format!(
                "a Python state value of more than {MAX_CELLS} cells"
            )));
        }
        Ok(())
    }

    /// Takes the bytes these cells copy into a column from the budget, before they are copied.
    fn take_bytes(&mut self, cells: &[Cell]) -> Result<(), KrishivError> {
        let bytes = cells
            .iter()
            .map(|c| match self.node(*c) {
                Some(Node::Str(s) | Node::Decimal(s)) => s.len(),
                Some(Node::Bytes(b)) => b.len(),
                _ => 0,
            })
            .fold(0, usize::saturating_add);
        self.bytes = self.bytes.checked_sub(bytes).ok_or_else(|| {
            unsupported(format!(
                "Python state that repeats its values to more than {MAX_SHARED_BYTES} bytes"
            ))
        })?;
        Ok(())
    }
}

fn primitive<T: ArrowPrimitiveType>(
    ty: &DataType,
    values: impl Iterator<Item = Option<T::Native>>,
) -> ArrayRef {
    let values: Vec<_> = values.collect();
    Arc::new(PrimitiveArray::<T>::from_iter(values).with_data_type(ty.to_arrow()))
}

/// `BigDecimal.setScale(scale, HALF_UP)`; NULL for NaN and the infinities, which are doubles in Java.
fn decimal(text: &str, precision: u8, scale: u8) -> Result<Option<i128>, KrishivError> {
    if !text.ends_with(|c: char| c.is_ascii_digit() || c == '.') {
        return Ok(None);
    }
    if let Some(v) = java_parse_decimal(text, precision, scale) {
        return Ok(Some(v));
    }
    let rounded = java_parse_decimal(text, 38, scale)
        .zip(i8::try_from(scale).ok())
        .map_or_else(|| text.to_owned(), |(v, s)| java_decimal_string(v, s));
    Err(NumericValueOutOfRangeWithoutSuggestion {
        rounded_value: rounded,
        original_value: text.to_owned(),
        precision: precision.to_string(),
        scale: scale.to_string(),
    }
    .into())
}

/// The value of a string column: the text Java prints.
fn text(node: &Node<'_>) -> Result<String, KrishivError> {
    let kind = match node {
        Node::Str(s) | Node::Decimal(s) => return Ok((*s).to_owned()),
        Node::Bool(b) => return Ok(b.to_string()),
        Node::Int(v) => return Ok(v.to_string()),
        Node::Float(v) => return Ok(java_double_string(*v)),
        Node::None => return Err(internal("NULL has no text")),
        Node::HugeInt => "an integer of more than 128 bits",
        Node::Bytes(_) => "bytes",
        Node::Tuple(_) => "a tuple",
        Node::List(_) => "a list",
        Node::Dict(_) => "a dict",
        Node::DateTime => "a date or time",
        Node::Global(_) => "a class",
    };
    Err(unsupported(format!(
        "{kind} as a Python state value of STRING type"
    )))
}

/// Writes one row's pickle.
struct RowWriter<'c> {
    codec: &'c RowCodec,
    pickle: Writer,
    /// The memo entry of each struct's converter once it is in this pickle.
    memo: Vec<Option<u32>>,
}

impl RowWriter<'_> {
    /// `converter(*values)`, the converter being `_create_row_inbound_converter(_parse_datatype_json_string(json))`.
    fn row(
        &mut self,
        converter: usize,
        shapes: &[Shape],
        columns: &[ArrayRef],
        row: usize,
    ) -> Result<(), KrishivError> {
        if let Some(id) = self.memo.get(converter).copied().flatten() {
            self.pickle.recall(id);
        } else {
            let json = self
                .codec
                .converters
                .get(converter)
                .ok_or_else(|| internal("a struct has no converter"))?;
            self.pickle
                .global("pyspark.sql.types", "_create_row_inbound_converter");
            self.pickle
                .global("pyspark.sql.types", "_parse_datatype_json_string");
            self.pickle.str(json)?;
            self.pickle.call1();
            self.pickle.call1();
            let id = self.pickle.remember();
            if let Some(slot) = self.memo.get_mut(converter) {
                *slot = Some(id);
            }
        }
        self.pickle.mark();
        for (shape, column) in shapes.iter().zip(columns) {
            self.value(shape, column, row)?;
        }
        self.pickle.call();
        Ok(())
    }

    fn value(&mut self, shape: &Shape, array: &ArrayRef, row: usize) -> Result<(), KrishivError> {
        if array.is_null(row) {
            self.pickle.none();
            return Ok(());
        }
        match shape {
            Shape::Leaf => self.leaf(array, row),
            Shape::List(element) => {
                let items = array.as_list::<i32>().value(row);
                self.pickle.list();
                if !items.is_empty() {
                    self.pickle.mark();
                    for i in 0..items.len() {
                        self.value(element, &items, i)?;
                    }
                    self.pickle.append();
                }
                Ok(())
            }
            Shape::Map(key, value) => {
                let entries = array.as_map().value(row);
                self.pickle.dict();
                if !entries.is_empty() {
                    self.pickle.mark();
                    for i in 0..entries.len() {
                        self.value(key, entries.column(0), i)?;
                        self.value(value, entries.column(1), i)?;
                    }
                    self.pickle.set_items();
                }
                Ok(())
            }
            Shape::Struct {
                converter,
                children,
            } => self.row(*converter, children, array.as_struct().columns(), row),
        }
    }

    fn leaf(&mut self, array: &ArrayRef, row: usize) -> Result<(), KrishivError> {
        let out = &mut self.pickle;
        match array.data_type() {
            ArrowType::Null => out.none(),
            ArrowType::Boolean => out.bool(array.as_boolean().value(row)),
            ArrowType::Int8 => out.int(array.as_primitive::<Int8Type>().value(row).into()),
            ArrowType::Int16 => out.int(array.as_primitive::<Int16Type>().value(row).into()),
            ArrowType::Int32 => out.int(array.as_primitive::<Int32Type>().value(row).into()),
            ArrowType::Int64 => out.int(array.as_primitive::<Int64Type>().value(row)),
            ArrowType::Date32 => out.int(array.as_primitive::<Date32Type>().value(row).into()),
            ArrowType::Timestamp(TimeUnit::Microsecond, _) => {
                out.int(array.as_primitive::<TimestampMicrosecondType>().value(row));
            }
            ArrowType::Duration(TimeUnit::Microsecond) => {
                out.int(array.as_primitive::<DurationMicrosecondType>().value(row));
            }
            ArrowType::Time64(TimeUnit::Nanosecond) => {
                out.int(array.as_primitive::<Time64NanosecondType>().value(row));
            }
            ArrowType::Float32 => out.float(array.as_primitive::<Float32Type>().value(row).into()),
            ArrowType::Float64 => out.float(array.as_primitive::<Float64Type>().value(row)),
            ArrowType::Decimal64(_, scale) => {
                let v = array.as_primitive::<Decimal64Type>().value(row);
                out.decimal(&java_decimal_string(v.into(), *scale))?;
            }
            ArrowType::Decimal128(_, scale) => {
                let v = array.as_primitive::<Decimal128Type>().value(row);
                out.decimal(&java_decimal_string(v, *scale))?;
            }
            ArrowType::Utf8View => out.str(array.as_string_view().value(row))?,
            ArrowType::BinaryView => {
                let v = array.as_binary_view().value(row);
                if self.codec.binary_as_bytes {
                    out.bytes(v)?;
                } else {
                    out.bytearray(v)?;
                }
            }
            other => return Err(internal(format!("no pickle form for Arrow type {other}"))),
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "convert_tests.rs"]
mod tests;
