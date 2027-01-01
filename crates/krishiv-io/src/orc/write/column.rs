// SPDX-License-Identifier: Apache-2.0
//! One column of the ORC writer: its type, its streams and its statistics, with its children.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal32Type, Decimal64Type, Decimal128Type,
    DurationMicrosecondType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    IntervalYearMonthType, Time64NanosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, PrimitiveArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType as ArrowType, Field, IntervalUnit, TimeUnit};
use bytes::{Bytes, BytesMut};
use krishiv_types::DataType;

use super::proto::Message;
use super::stats::{ColumnStats, TypedStats};
use crate::error::{FormatError, FormatResult, unsupported_column};
use crate::orc::array_decoder::timestamp::ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH;
use crate::orc::encoding::PrimitiveValueEncoder;
use crate::orc::encoding::boolean::BooleanEncoder;
use crate::orc::encoding::byte::ByteRleEncoder;
use crate::orc::encoding::float::FloatEncoder;
use crate::orc::encoding::integer::rle_v2::RleV2Encoder;
use crate::orc::encoding::integer::{SignedEncoding, UnsignedEncoding, write_varint_zigzagged};
use crate::orc::encoding::timestamp::TimestampEncoder;
use crate::orc::memory::EstimateMemory;
use crate::orc::schema::CATALYST_TYPE;

/// `Stream.Kind` values.
const PRESENT: u64 = 0;
const DATA: u64 = 1;
const LENGTH: u64 = 2;
const SECONDARY: u64 = 5;

/// `ColumnEncoding.Kind` values.
const DIRECT: u64 = 0;
const DIRECT_V2: u64 = 2;

/// `Type.Kind` values.
mod kind {
    pub(super) const BOOLEAN: u64 = 0;
    pub(super) const BYTE: u64 = 1;
    pub(super) const SHORT: u64 = 2;
    pub(super) const INT: u64 = 3;
    pub(super) const LONG: u64 = 4;
    pub(super) const FLOAT: u64 = 5;
    pub(super) const DOUBLE: u64 = 6;
    pub(super) const STRING: u64 = 7;
    pub(super) const BINARY: u64 = 8;
    pub(super) const TIMESTAMP: u64 = 9;
    pub(super) const LIST: u64 = 10;
    pub(super) const MAP: u64 = 11;
    pub(super) const STRUCT: u64 = 12;
    pub(super) const DECIMAL: u64 = 14;
    pub(super) const DATE: u64 = 15;
    pub(super) const TIMESTAMP_INSTANT: u64 = 18;
}

type SignedInts<N> = RleV2Encoder<N, SignedEncoding>;
type Lengths = RleV2Encoder<i64, UnsignedEncoding>;

/// One stream of a stripe, not compressed yet.
pub(super) struct Stream {
    pub(super) kind: u64,
    pub(super) column: u64,
    pub(super) data: Bytes,
}

/// What a stripe gets from its columns, in column order.
#[derive(Default)]
pub(super) struct StripeParts {
    pub(super) streams: Vec<Stream>,
    /// `ColumnEncoding` messages.
    pub(super) encodings: Vec<Message>,
    pub(super) stats: Vec<ColumnStats>,
}

/// The values of a column that are not null.
enum Values {
    Boolean(BooleanEncoder),
    Byte(ByteRleEncoder),
    Short(SignedInts<i16>),
    Int(SignedInts<i32>),
    Long(SignedInts<i64>),
    Float(FloatEncoder<f32>),
    Double(FloatEncoder<f64>),
    Bytes {
        data: BytesMut,
        lengths: Lengths,
    },
    Decimal {
        data: BytesMut,
        scales: SignedInts<i32>,
        scale: i32,
    },
    Timestamp(TimestampEncoder<TimestampMicrosecondType>),
    List {
        lengths: Lengths,
        child: Box<ColumnWriter>,
    },
    Map {
        lengths: Lengths,
        key: Box<ColumnWriter>,
        value: Box<ColumnWriter>,
    },
    Struct(Vec<ColumnWriter>),
}

/// Whose files these are: it decides the ORC types and the attributes of the columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Style {
    /// Spark's: a type ORC lacks is named by `spark.sql.catalyst.type`.
    Spark,
    /// An Iceberg table's: every column has its field id, and Iceberg's types.
    Iceberg,
}

/// Writes one column. Ids follow the order of ORC: a parent before its children.
pub(super) struct ColumnWriter {
    id: u64,
    present: BooleanEncoder,
    stats: ColumnStats,
    /// Entries, null or not, in the current stripe.
    rows: usize,
    values: Values,
}

fn lengths() -> Lengths {
    Lengths::new()
}

impl ColumnWriter {
    /// The writer of the whole row: a struct of `fields`. Their `Type` messages go to `types`.
    pub(super) fn root(
        fields: &[Arc<Field>],
        style: Style,
        types: &mut Vec<Message>,
    ) -> FormatResult<Self> {
        let id = reserve(types);
        let (values, ty) = struct_of(fields, style, types)?;
        put(types, id, ty);
        Ok(Self::with(id, values, TypedStats::None))
    }

    fn with(id: u64, values: Values, typed: TypedStats) -> Self {
        Self {
            id,
            present: BooleanEncoder::new(),
            stats: ColumnStats::new(typed),
            rows: 0,
            values,
        }
    }

    /// The writer of a column or nested field.
    fn new(field: &Field, style: Style, types: &mut Vec<Message>) -> FormatResult<Self> {
        if let ArrowType::Dictionary(_, value) = field.data_type() {
            let field = field.clone().with_data_type(value.as_ref().clone());
            return Self::new(&field, style, types);
        }
        let refused = || unsupported_column("ORC", field);
        let iceberg = style == Style::Iceberg;
        let mut spark = if iceberg {
            let stored = super::iceberg::stored_type(field.data_type());
            DataType::from_arrow_field(&field.clone().with_data_type(stored))
        } else {
            DataType::from_arrow_field(field)
        }
        .map_err(|_| refused())?;
        if matches!(spark, DataType::Udt(_)) {
            spark = DataType::from_arrow(field.data_type()).map_err(|_| refused())?;
        }
        if matches!(
            spark,
            DataType::Null
                | DataType::CalendarInterval
                | DataType::Variant
                | DataType::Geometry { .. }
                | DataType::Geography { .. }
                | DataType::TimestampNanos { .. }
                | DataType::TimestampNtzNanos { .. }
        ) {
            return Err(refused());
        }
        let id = reserve(types);
        let simple = |kind: u64| {
            let mut ty = Message::default();
            ty.uint(1, kind);
            ty
        };
        // Spark's own name of a type that ORC lacks, or has with another meaning
        // (`OrcUtils.orcTypeDescription`).
        let tagged = |kind: u64, name: &str| {
            if iceberg {
                return simple(kind);
            }
            let mut ty = simple(kind);
            ty.message(7, &attribute(CATALYST_TYPE, name));
            ty
        };
        // A string may be stored as binary (bytes that need not be UTF-8): the type, not
        // the storage, says it is a string.
        let string = matches!(spark, DataType::String | DataType::CollatedString(_));
        let name = spark.type_name();
        let instants = || {
            Values::Timestamp(TimestampEncoder::new(
                ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH,
                Box::new(SignedInts::<i64>::new()),
                Box::new(Lengths::new()),
            ))
        };
        let (values, typed, mut ty) = match field.data_type() {
            // Spark writes a TIMESTAMP as ORC's local one; Iceberg gives each its own type.
            ArrowType::Timestamp(TimeUnit::Microsecond, zone) if iceberg => (
                instants(),
                TypedStats::Timestamp { range: None },
                simple(if zone.is_some() {
                    kind::TIMESTAMP_INSTANT
                } else {
                    kind::TIMESTAMP
                }),
            ),
            // Iceberg's Spark writer has neither (`time` and intervals are no Spark types there).
            ArrowType::Time64(_) | ArrowType::Duration(_) | ArrowType::Interval(_) if iceberg => {
                return Err(refused());
            }
            ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView if string => (
                Values::Bytes {
                    data: BytesMut::new(),
                    lengths: lengths(),
                },
                TypedStats::string(),
                tagged(kind::STRING, "string"),
            ),
            ArrowType::Boolean => (
                Values::Boolean(BooleanEncoder::new()),
                TypedStats::Boolean { trues: 0 },
                simple(kind::BOOLEAN),
            ),
            ArrowType::Int8 => (
                Values::Byte(ByteRleEncoder::new()),
                TypedStats::integer(),
                simple(kind::BYTE),
            ),
            ArrowType::Int16 => (
                Values::Short(SignedInts::new()),
                TypedStats::integer(),
                simple(kind::SHORT),
            ),
            ArrowType::Int32 => (
                Values::Int(SignedInts::new()),
                TypedStats::integer(),
                simple(kind::INT),
            ),
            ArrowType::Interval(IntervalUnit::YearMonth) => (
                Values::Int(SignedInts::new()),
                TypedStats::integer(),
                tagged(kind::INT, &name),
            ),
            ArrowType::Date32 => (
                Values::Int(SignedInts::new()),
                TypedStats::Date { range: None },
                simple(kind::DATE),
            ),
            ArrowType::Int64 => (
                Values::Long(SignedInts::new()),
                TypedStats::integer(),
                simple(kind::LONG),
            ),
            ArrowType::Timestamp(TimeUnit::Microsecond, None)
            | ArrowType::Duration(TimeUnit::Microsecond)
            | ArrowType::Time64(TimeUnit::Nanosecond) => (
                Values::Long(SignedInts::new()),
                TypedStats::integer(),
                tagged(kind::LONG, &name),
            ),
            ArrowType::Timestamp(TimeUnit::Microsecond, Some(_)) => (
                instants(),
                TypedStats::Timestamp { range: None },
                tagged(kind::TIMESTAMP, &name),
            ),
            ArrowType::Float32 => (
                Values::Float(FloatEncoder::new()),
                TypedStats::double(),
                simple(kind::FLOAT),
            ),
            ArrowType::Float64 => (
                Values::Double(FloatEncoder::new()),
                TypedStats::double(),
                simple(kind::DOUBLE),
            ),
            ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View => (
                Values::Bytes {
                    data: BytesMut::new(),
                    lengths: lengths(),
                },
                TypedStats::string(),
                // Every string type, collated or not, is Spark's plain `string` here.
                tagged(kind::STRING, "string"),
            ),
            ArrowType::Binary
            | ArrowType::LargeBinary
            | ArrowType::BinaryView
            | ArrowType::FixedSizeBinary(_) => (
                Values::Bytes {
                    data: BytesMut::new(),
                    lengths: lengths(),
                },
                TypedStats::Binary { sum: 0 },
                simple(kind::BINARY),
            ),
            ArrowType::Decimal32(p, s)
            | ArrowType::Decimal64(p, s)
            | ArrowType::Decimal128(p, s) => {
                let scale = u32::try_from(*s).map_err(|_| refused())?;
                let mut ty = simple(kind::DECIMAL);
                ty.uint(5, u64::from(*p)).uint(6, u64::from(scale));
                (
                    Values::Decimal {
                        data: BytesMut::new(),
                        scales: SignedInts::new(),
                        scale: i32::from(*s),
                    },
                    TypedStats::decimal(scale),
                    ty,
                )
            }
            ArrowType::List(f) | ArrowType::LargeList(f) => {
                let child = Box::new(Self::new(f, style, types)?);
                let mut ty = simple(kind::LIST);
                ty.packed(2, [child.id]);
                (
                    Values::List {
                        lengths: lengths(),
                        child,
                    },
                    TypedStats::collection(),
                    ty,
                )
            }
            ArrowType::Map(entries, _) => {
                let ArrowType::Struct(fields) = entries.data_type() else {
                    return Err(refused());
                };
                let [k, v] = fields.as_ref() else {
                    return Err(refused());
                };
                let key = Box::new(Self::new(k, style, types)?);
                let value = Box::new(Self::new(v, style, types)?);
                let mut ty = simple(kind::MAP);
                ty.packed(2, [key.id, value.id]);
                (
                    Values::Map {
                        lengths: lengths(),
                        key,
                        value,
                    },
                    TypedStats::collection(),
                    ty,
                )
            }
            ArrowType::Struct(fields) => {
                let (values, ty) = struct_of(fields, style, types)?;
                (values, TypedStats::None, ty)
            }
            _ => return Err(refused()),
        };
        if iceberg {
            for (name, value) in super::iceberg::attributes(field)? {
                ty.message(7, &attribute(name, &value));
            }
        }
        put(types, id, ty);
        Ok(Self::with(id, values, typed))
    }

    /// Adds the rows of a batch to the root, whose columns are `columns`.
    pub(super) fn write_root(&mut self, columns: &[ArrayRef], rows: usize) -> FormatResult<()> {
        self.rows += rows;
        self.stats.values += rows as u64;
        self.present.extend_present(rows);
        let Values::Struct(children) = &mut self.values else {
            return Err(mismatch(self.id));
        };
        write_children(self.id, children, columns)
    }

    fn write(&mut self, array: &ArrayRef) -> FormatResult<()> {
        let decoded;
        let array = match array.as_any_dictionary_opt() {
            Some(d) => {
                decoded = arrow_select::take::take(d.values().as_ref(), d.keys(), None)
                    .map_err(|e| failed(&e))?;
                &decoded
            }
            None => array,
        };
        self.rows += array.len();
        let valid;
        let array = match array.logical_nulls().filter(|n| n.null_count() > 0) {
            Some(nulls) => {
                self.present.extend(&nulls);
                self.stats.has_null = true;
                let keep = BooleanArray::new(nulls.into_inner(), None);
                valid = arrow_select::filter::filter(array, &keep).map_err(|e| failed(&e))?;
                &valid
            }
            None => {
                self.present.extend_present(array.len());
                array
            }
        };
        self.stats.values += array.len() as u64;
        self.write_valid(array)
    }

    /// Writes an array without nulls.
    fn write_valid(&mut self, array: &ArrayRef) -> FormatResult<()> {
        let id = self.id;
        let typed = &mut self.stats.typed;
        let wrong = || mismatch(id);
        match &mut self.values {
            Values::Boolean(e) => {
                let a = array.as_boolean_opt().ok_or_else(wrong)?;
                e.extend_bb(a.values());
                typed.add_trues(a.values().count_set_bits());
            }
            Values::Byte(e) => {
                let v = primitive::<Int8Type>(array).ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_integers(v.iter().map(|&v| i64::from(v)));
            }
            Values::Short(e) => {
                let v = primitive::<Int16Type>(array).ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_integers(v.iter().map(|&v| i64::from(v)));
            }
            Values::Int(e) => {
                let v = primitive::<Int32Type>(array)
                    .or_else(|| primitive::<Date32Type>(array))
                    .or_else(|| primitive::<IntervalYearMonthType>(array))
                    .ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_integers(v.iter().map(|&v| i64::from(v)));
            }
            Values::Long(e) => {
                let v = primitive::<Int64Type>(array)
                    .or_else(|| primitive::<TimestampMicrosecondType>(array))
                    .or_else(|| primitive::<DurationMicrosecondType>(array))
                    .or_else(|| primitive::<Time64NanosecondType>(array))
                    .ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_integers(v.iter().copied());
            }
            Values::Float(e) => {
                let v = primitive::<Float32Type>(array).ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_doubles(v.iter().map(|&v| f64::from(v)));
            }
            Values::Double(e) => {
                let v = primitive::<Float64Type>(array).ok_or_else(wrong)?;
                e.write_slice(v);
                typed.add_doubles(v.iter().copied());
            }
            Values::Timestamp(e) => {
                let v = primitive::<TimestampMicrosecondType>(array).ok_or_else(wrong)?;
                e.encode(v).map_err(|e| failed(&e))?;
                typed.add_integers(v.iter().copied());
            }
            Values::Bytes { data, lengths } => {
                let mut add = |v: &[u8]| {
                    data.extend_from_slice(v);
                    lengths.write_one(v.len().cast_signed() as i64);
                    typed.add_bytes(v);
                };
                if let Some(a) = array.as_string_view_opt() {
                    a.iter().flatten().for_each(|v| add(v.as_bytes()));
                } else if let Some(a) = array.as_string_opt::<i32>() {
                    a.iter().flatten().for_each(|v| add(v.as_bytes()));
                } else if let Some(a) = array.as_string_opt::<i64>() {
                    a.iter().flatten().for_each(|v| add(v.as_bytes()));
                } else if let Some(a) = array.as_binary_view_opt() {
                    a.iter().flatten().for_each(add);
                } else if let Some(a) = array.as_binary_opt::<i32>() {
                    a.iter().flatten().for_each(add);
                } else if let Some(a) = array.as_binary_opt::<i64>() {
                    a.iter().flatten().for_each(add);
                } else if let Some(a) = array.as_fixed_size_binary_opt() {
                    a.iter().flatten().for_each(add);
                } else {
                    return Err(wrong());
                }
            }
            Values::Decimal {
                data,
                scales,
                scale,
            } => {
                let mut add = |v: i128| {
                    write_varint_zigzagged::<i128, SignedEncoding>(data, v);
                    scales.write_one(*scale);
                    typed.add_decimal(v);
                };
                if let Some(v) = primitive::<Decimal128Type>(array) {
                    v.iter().for_each(|&v| add(v));
                } else if let Some(v) = primitive::<Decimal64Type>(array) {
                    v.iter().for_each(|&v| add(i128::from(v)));
                } else {
                    let v = primitive::<Decimal32Type>(array).ok_or_else(wrong)?;
                    v.iter().for_each(|&v| add(i128::from(v)));
                }
            }
            Values::List { lengths, child } => {
                let (offsets, values): (Vec<i64>, &ArrayRef) =
                    if let Some(a) = array.as_list_opt::<i32>() {
                        (widened(a.value_offsets()), a.values())
                    } else {
                        let a = array.as_list_opt::<i64>().ok_or_else(wrong)?;
                        (a.value_offsets().to_vec(), a.values())
                    };
                let (from, len) = write_lengths(&offsets, lengths, typed).ok_or_else(wrong)?;
                child.write(&values.slice(from, len))?;
            }
            Values::Map {
                lengths,
                key,
                value,
            } => {
                let a = array.as_map_opt().ok_or_else(wrong)?;
                let offsets = widened(a.value_offsets());
                let (from, len) = write_lengths(&offsets, lengths, typed).ok_or_else(wrong)?;
                key.write(&a.keys().slice(from, len))?;
                value.write(&a.values().slice(from, len))?;
            }
            Values::Struct(children) => {
                let a = array.as_struct_opt().ok_or_else(wrong)?;
                write_children(id, children, a.columns())?;
            }
        }
        Ok(())
    }

    /// Bytes held for the current stripe, about.
    pub(super) fn estimate(&self) -> usize {
        let values = match &self.values {
            Values::Boolean(e) => e.estimate_memory_size(),
            Values::Byte(e) => e.estimate_memory_size(),
            Values::Short(e) => e.estimate_memory_size(),
            Values::Int(e) => e.estimate_memory_size(),
            Values::Long(e) => e.estimate_memory_size(),
            Values::Float(e) => e.estimate_memory_size(),
            Values::Double(e) => e.estimate_memory_size(),
            Values::Timestamp(e) => e.estimate_memory_size(),
            Values::Bytes { data, lengths } => data.len() + lengths.estimate_memory_size(),
            Values::Decimal { data, scales, .. } => data.len() + scales.estimate_memory_size(),
            Values::List { lengths, child } => lengths.estimate_memory_size() + child.estimate(),
            Values::Map {
                lengths,
                key,
                value,
            } => lengths.estimate_memory_size() + key.estimate() + value.estimate(),
            Values::Struct(children) => children.iter().map(Self::estimate).sum(),
        };
        self.rows / 8 + values
    }

    /// Bytes the statistics of this column and the columns under it hold.
    pub(super) fn stats_bytes(&self) -> usize {
        let under = match &self.values {
            Values::List { child, .. } => child.stats_bytes(),
            Values::Map { key, value, .. } => key.stats_bytes() + value.stats_bytes(),
            Values::Struct(children) => children.iter().map(Self::stats_bytes).sum(),
            _ => 0,
        };
        self.stats.held_bytes() + under
    }

    /// Ends the stripe: its streams, encodings and statistics go to `parts`, and the column
    /// starts again from nothing.
    pub(super) fn finish_stripe(&mut self, parts: &mut StripeParts) {
        let column = self.id;
        let stats = self.stats.take();
        // The bits are taken in any case: the encoder starts the next stripe empty.
        let present = self.present.finish();
        if stats.has_null {
            parts.streams.push(Stream {
                kind: PRESENT,
                column,
                data: present,
            });
        }
        parts.stats.push(stats);
        self.rows = 0;
        let encoding = match &self.values {
            Values::Boolean(_)
            | Values::Byte(_)
            | Values::Float(_)
            | Values::Double(_)
            | Values::Struct(_) => DIRECT,
            _ => DIRECT_V2,
        };
        let mut message = Message::default();
        message.uint(1, encoding);
        parts.encodings.push(message);

        let mut stream = |kind: u64, data: Bytes| parts.streams.push(Stream { kind, column, data });
        match &mut self.values {
            Values::Boolean(e) => stream(DATA, e.finish()),
            Values::Byte(e) => stream(DATA, e.take_inner()),
            Values::Short(e) => stream(DATA, e.take_inner()),
            Values::Int(e) => stream(DATA, e.take_inner()),
            Values::Long(e) => stream(DATA, e.take_inner()),
            Values::Float(e) => stream(DATA, e.take_inner()),
            Values::Double(e) => stream(DATA, e.take_inner()),
            Values::Bytes { data, lengths } => {
                stream(DATA, std::mem::take(data).freeze());
                stream(LENGTH, lengths.take_inner());
            }
            Values::Decimal { data, scales, .. } => {
                stream(DATA, std::mem::take(data).freeze());
                stream(SECONDARY, scales.take_inner());
            }
            Values::Timestamp(e) => {
                let (seconds, nanos) = e.take_inner();
                stream(DATA, seconds);
                stream(SECONDARY, nanos);
            }
            Values::List { lengths, child } => {
                stream(LENGTH, lengths.take_inner());
                child.finish_stripe(parts);
            }
            Values::Map {
                lengths,
                key,
                value,
            } => {
                stream(LENGTH, lengths.take_inner());
                key.finish_stripe(parts);
                value.finish_stripe(parts);
            }
            Values::Struct(children) => {
                for child in children {
                    child.finish_stripe(parts);
                }
            }
        }
    }
}

/// Takes the next column id: a parent gets its own before its children.
fn reserve(types: &mut Vec<Message>) -> u64 {
    types.push(Message::default());
    types.len() as u64 - 1
}

fn put(types: &mut [Message], id: u64, ty: Message) {
    if let Some(slot) = usize::try_from(id).ok().and_then(|i| types.get_mut(i)) {
        *slot = ty;
    }
}

/// A `StringPair` of a type's attributes.
fn attribute(name: &str, value: &str) -> Message {
    let mut pair = Message::default();
    pair.bytes(1, name.as_bytes()).bytes(2, value.as_bytes());
    pair
}

/// The children and the type of a struct of `fields`.
fn struct_of(
    fields: &[Arc<Field>],
    style: Style,
    types: &mut Vec<Message>,
) -> FormatResult<(Values, Message)> {
    let children = fields
        .iter()
        .map(|f| ColumnWriter::new(f, style, types))
        .collect::<FormatResult<Vec<_>>>()?;
    let mut ty = Message::default();
    ty.uint(1, kind::STRUCT)
        .packed(2, children.iter().map(|c| c.id));
    for f in fields {
        ty.bytes(3, f.name().as_bytes());
    }
    Ok((Values::Struct(children), ty))
}

fn write_children(
    id: u64,
    children: &mut [ColumnWriter],
    columns: &[ArrayRef],
) -> FormatResult<()> {
    if children.len() != columns.len() {
        return Err(mismatch(id));
    }
    children
        .iter_mut()
        .zip(columns)
        .try_for_each(|(child, array)| child.write(array))
}

fn primitive<T: ArrowPrimitiveType>(array: &ArrayRef) -> Option<&ScalarBuffer<T::Native>> {
    array.as_primitive_opt::<T>().map(PrimitiveArray::values)
}

fn widened(offsets: &[i32]) -> Vec<i64> {
    offsets.iter().map(|&o| i64::from(o)).collect()
}

/// Writes the lengths between `offsets`; returns where the children start and how many there are.
fn write_lengths(
    offsets: &[i64],
    lengths: &mut Lengths,
    typed: &mut TypedStats,
) -> Option<(usize, usize)> {
    for pair in offsets.windows(2) {
        let n = pair[1] - pair[0];
        lengths.write_one(n);
        typed.add_length(n.cast_unsigned());
    }
    let from = usize::try_from(*offsets.first()?).ok()?;
    let to = usize::try_from(*offsets.last()?).ok()?;
    Some((from, to.checked_sub(from)?))
}

fn failed(e: &dyn std::error::Error) -> FormatError {
    FormatError::WriteFailed(format!("ORC: {e}"))
}

fn mismatch(id: u64) -> FormatError {
    FormatError::WriteFailed(format!(
        "ORC: column {id} of the batch does not have the type of the schema"
    ))
}
