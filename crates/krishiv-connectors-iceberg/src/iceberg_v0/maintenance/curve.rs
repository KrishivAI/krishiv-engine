// SPDX-License-Identifier: Apache-2.0

//! `zorder(..)` and `hilbert(..)` in the `sort_order` of `rewrite_data_files`: one binary key computed from several
//! columns, as Iceberg 1.12.0's `SparkZOrderFileRewriteRunner` and `SparkHilbertFileRewriteRunner` compute it.
//!
//! - The refusals are the runners' (goldens in `tests/fixtures/iceberg-1.12.0/rewrite_curve.json`), in their order.
//! - A column the curve cannot use (nested, or of a type without key bytes) is refused when a file group is read, as in
//!   Iceberg: a call that finds nothing to rewrite succeeds.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use arrow_array::{Array as _, ArrayRef, BinaryViewArray};
use arrow_schema::{DataType as ArrowType, TimeUnit};
use iceberg::spec::{TableMetadata, Transform};
use krishiv_common::error::{FieldNotFound, KrishivError};
use krishiv_common::names::quote_parts;
use krishiv_exec::planner::{
    RewriteKey, RewriteOrder, RewriteOrderRequest, RewriteStrategy, RewriteTransform,
};
use krishiv_kernels::space_filling::{
    KeyColumn, NUMBER_BYTES, binary_key, boolean_key, double_key, hilbert, integer_key, string_key,
    zorder,
};
use krishiv_types::DataType;

use super::rewrite_options::curve_widths;
use super::sort_order::{Argument, OrderField, Term, bad, internal, struct_text};

/// The column names Iceberg gives its own key, which a table cannot have.
const ZORDER_COLUMN: &str = "ICEZVALUE";
const HILBERT_COLUMN: &str = "ICEHVALUE";
const MICROS_PER_SECOND: i64 = 1_000_000;

/// The curve of a `sort_order`: all its `zorder` terms, or all its `hilbert` terms, as one.
#[derive(Debug)]
pub(super) struct Curve {
    hilbert: bool,
    columns: Vec<Vec<String>>,
}

/// The curve `fields` ask for, parsed from `text`; none without a curve term.
///
/// # Errors
/// Java's text when curves are mixed with each other or with other terms.
pub(super) fn of(fields: &[OrderField], text: &str) -> Result<Option<Curve>, KrishivError> {
    let mut columns = Vec::new();
    let (mut z, mut h, mut other) = (false, false, false);
    for field in fields {
        match &field.term {
            Term::Call { name, args } if name == "zorder" || name == "hilbert" => {
                z |= name == "zorder";
                h |= name == "hilbert";
                // Iceberg reads the references of the term only: a number is ignored.
                columns.extend(args.iter().filter_map(|a| match a {
                    Argument::Column(path) => Some(path.clone()),
                    Argument::Number(_) | Argument::Text(_) => None,
                }));
            }
            _ => other = true,
        }
    }
    if z && h {
        return Err(bad(format!(
            "Cannot mix Zorder and Hilbert sort expressions: {text}"
        )));
    }
    if !z && !h {
        return Ok(None);
    }
    if other {
        return Err(bad(format!(
            "Cannot mix identity sort columns and a Zorder or Hilbert sort expression: {text}"
        )));
    }
    Ok(Some(Curve {
        hilbert: h,
        columns,
    }))
}

/// The order of a rewrite along `curve` for the table of `metadata`.
///
/// # Errors
/// Java's text when a column of the table has the name of Iceberg's key, a column does not exist, or only
/// identity partition columns are named.
pub(super) fn order(
    metadata: &TableMetadata,
    request: &RewriteOrderRequest<'_>,
    curve: &Curve,
) -> Result<RewriteOrder, KrishivError> {
    let schema = metadata.current_schema();
    let sensitive = request.case_sensitive;
    let top = schema.as_struct().fields();
    let (reserved, verb, label) = if curve.hilbert {
        (HILBERT_COLUMN, "HILBERT", "Hilbert")
    } else {
        (ZORDER_COLUMN, "zorder", "Z-order")
    };
    if top.iter().any(|f| {
        if sensitive {
            f.name == reserved
        } else {
            f.name.eq_ignore_ascii_case(reserved)
        }
    }) {
        return Err(bad(format!(
            "Cannot {verb} because the table has a column named '{reserved}', which conflicts with Iceberg's internal \
             {label} column name"
        )));
    }
    let identity: Vec<i32> = metadata
        .default_partition_spec()
        .fields()
        .iter()
        .filter(|f| f.transform == Transform::Identity)
        .map(|f| f.source_id)
        .collect();
    let mut names = Vec::new();
    for path in &curve.columns {
        let name = path.join(".");
        let field = if sensitive {
            schema.field_by_name(&name)
        } else {
            schema.field_by_name_case_insensitive(&name)
        }
        .ok_or_else(|| {
            bad(format!(
                "Cannot find column '{name}' in table schema (case sensitive = {sensitive}): {}",
                struct_text(schema.as_struct())
            ))
        })?;
        if identity.contains(&field.id) {
            continue;
        }
        // Iceberg's Hilbert runner keeps the name as written, its z-order runner the table's.
        names.push(if curve.hilbert {
            name
        } else {
            schema
                .name_by_field_id(field.id)
                .map_or(name, str::to_owned)
        });
    }
    if names.is_empty() {
        let verb = if curve.hilbert { "HILBERT" } else { "ZOrder" };
        return Err(bad(format!(
            "Cannot {verb}, all columns provided were identity partition columns and cannot be used"
        )));
    }
    let mut columns = Vec::with_capacity(names.len());
    let mut refused = None;
    for name in names {
        let Some(field) = top.iter().find(|f| f.name == name) else {
            let known: Vec<_> = top
                .iter()
                .map(|f| quote_parts(std::slice::from_ref(&f.name)))
                .collect();
            let parts: Vec<_> = name.split('.').map(str::to_owned).collect();
            refused = Some(Refusal::NoField {
                field: quote_parts(&parts),
                known: known.join(", "),
            });
            break;
        };
        let spark = super::super::types::spark_type(&field.field_type)?;
        if !has_key(&spark) {
            refused = Some(Refusal::Type(format!(
                "Cannot use column {name} of type {} in ZOrdering, the type is unsupported",
                spark.scala_string()
            )));
            break;
        }
        columns.push(vec![name]);
    }
    let transform: Arc<dyn RewriteTransform> = match refused {
        Some(refusal) => {
            columns.clear();
            Arc::new(refusal)
        }
        None => {
            let (text_width, max_width) = curve_widths(request.options);
            Arc::new(CurveKey {
                hilbert: curve.hilbert,
                text_width: if curve.hilbert {
                    NUMBER_BYTES
                } else {
                    text_width
                },
                max_width,
            })
        }
    };
    Ok(RewriteOrder {
        strategy: if curve.hilbert {
            RewriteStrategy::Hilbert
        } else {
            RewriteStrategy::ZOrder
        },
        // Iceberg records no sort order for the files of a curve.
        sort_order_id: 0,
        keys: vec![RewriteKey {
            columns,
            transform: Some(transform),
            descending: false,
            nulls_first: false,
        }],
    })
}

/// Whether Iceberg has key bytes for values of `t`.
const fn has_key(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::String
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
    )
}

/// A column a curve cannot use, raised for the first batch of a file group.
#[derive(Debug)]
enum Refusal {
    NoField { field: String, known: String },
    Type(String),
}

impl RewriteTransform for Refusal {
    fn data_type(&self) -> DataType {
        DataType::Binary
    }

    fn apply(&self, _: &[ArrayRef]) -> krishiv_exec::Result<ArrayRef> {
        Err(match self {
            Self::NoField { field, known } => FieldNotFound {
                field_name: field.clone(),
                fields: known.clone(),
            }
            .into(),
            Self::Type(message) => bad(message.clone()),
        })
    }
}

/// The binary key of a curve.
#[derive(Debug)]
struct CurveKey {
    hilbert: bool,
    /// The key bytes of a string or binary value.
    text_width: usize,
    /// The most bytes of an interleaved key.
    max_width: usize,
}

impl RewriteTransform for CurveKey {
    fn data_type(&self) -> DataType {
        DataType::Binary
    }

    /// The key columns, the interleaved keys, and their copy into views.
    fn memory_bytes(&self, columns: &[ArrayRef]) -> usize {
        let rows = columns.first().map_or(0, arrow_array::Array::len);
        let widths = columns.iter().fold(0_usize, |n, c| {
            n.saturating_add(match c.data_type() {
                ArrowType::Utf8
                | ArrowType::LargeUtf8
                | ArrowType::Utf8View
                | ArrowType::Binary
                | ArrowType::LargeBinary
                | ArrowType::BinaryView => self.text_width,
                _ => NUMBER_BYTES,
            })
        });
        let key = if self.hilbert {
            columns.len().saturating_mul(NUMBER_BYTES)
        } else {
            widths.min(self.max_width)
        };
        // A view takes 16 bytes.
        rows.saturating_mul(
            widths
                .saturating_add(key.saturating_mul(2))
                .saturating_add(16),
        )
    }

    fn apply(&self, columns: &[ArrayRef]) -> krishiv_exec::Result<ArrayRef> {
        let keys = columns
            .iter()
            .map(|c| key_column(c, self.text_width))
            .collect::<Result<Vec<_>, _>>()?;
        let curve = if self.hilbert {
            hilbert(&keys)
        } else {
            zorder(&keys, self.max_width)
        }
        .map_err(|e| no_memory(&e))?;
        Ok(Arc::new(BinaryViewArray::from_iter_values(curve.keys())))
    }
}

fn no_memory(e: &std::collections::TryReserveError) -> KrishivError {
    internal(format!("no memory for the keys of a curve: {e}"))
}

/// The key bytes of the values of `column`; a null's are zeros.
fn key_column(column: &ArrayRef, text_width: usize) -> Result<KeyColumn, KrishivError> {
    /// Writes `$key` of each value `$v` of `$values` that is not null.
    macro_rules! fill {
        ($values:expr, $width:expr, |$v:ident, $out:ident| $write:expr) => {{
            let mut keys = KeyColumn::zeroed(column.len(), $width).map_err(|e| no_memory(&e))?;
            for ($out, value) in keys.keys_mut().zip($values.iter()) {
                if let Some($v) = value {
                    $write;
                }
            }
            keys
        }};
    }
    macro_rules! integers {
        ($t:ty) => {
            fill!(column.as_primitive::<$t>(), NUMBER_BYTES, |v, out| out
                .copy_from_slice(&integer_key(i64::from(v))))
        };
    }
    Ok(match column.data_type() {
        ArrowType::Boolean => {
            fill!(column.as_boolean(), NUMBER_BYTES, |v, out| out
                .copy_from_slice(&boolean_key(v)))
        }
        ArrowType::Int8 => integers!(Int8Type),
        ArrowType::Int16 => integers!(Int16Type),
        ArrowType::Int32 => integers!(Int32Type),
        ArrowType::Int64 => integers!(Int64Type),
        ArrowType::Date32 => integers!(Date32Type),
        // Spark casts a timestamp with a zone to a long, which is whole seconds.
        ArrowType::Timestamp(TimeUnit::Microsecond, Some(_)) => fill!(
            column.as_primitive::<TimestampMicrosecondType>(),
            NUMBER_BYTES,
            |v, out| out.copy_from_slice(&integer_key(v.div_euclid(MICROS_PER_SECOND)))
        ),
        ArrowType::Timestamp(TimeUnit::Microsecond, None) => {
            integers!(TimestampMicrosecondType)
        }
        ArrowType::Float32 => fill!(
            column.as_primitive::<Float32Type>(),
            NUMBER_BYTES,
            |v, out| out.copy_from_slice(&double_key(f64::from(v)))
        ),
        ArrowType::Float64 => fill!(
            column.as_primitive::<Float64Type>(),
            NUMBER_BYTES,
            |v, out| out.copy_from_slice(&double_key(v))
        ),
        ArrowType::Utf8 => fill!(column.as_string::<i32>(), text_width, |v, out| string_key(
            v, out
        )),
        ArrowType::LargeUtf8 => fill!(column.as_string::<i64>(), text_width, |v, out| {
            string_key(v, out);
        }),
        ArrowType::Utf8View => fill!(column.as_string_view(), text_width, |v, out| string_key(
            v, out
        )),
        ArrowType::Binary => fill!(column.as_binary::<i32>(), text_width, |v, out| binary_key(
            v, out
        )),
        ArrowType::LargeBinary => fill!(column.as_binary::<i64>(), text_width, |v, out| {
            binary_key(v, out);
        }),
        ArrowType::BinaryView => fill!(column.as_binary_view(), text_width, |v, out| binary_key(
            v, out
        )),
        ArrowType::FixedSizeBinary(_) => {
            fill!(column.as_fixed_size_binary(), text_width, |v, out| {
                binary_key(v, out);
            })
        }
        t => return Err(internal(format!("no curve key for a column of type {t}"))),
    })
}
