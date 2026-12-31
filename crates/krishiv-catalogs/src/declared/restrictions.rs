// SPDX-License-Identifier: Apache-2.0
//! A `loadTable` answer's read restrictions bound to the schema a read uses: the [`RowColumnPolicy`] the analyzer
//! puts under a security barrier (the filter first, on the original values, then the masks).
//!
//! - **Field ids, not names.** A restriction names a field id; the schema read with gives the column of today or of
//!   the snapshot travelled to. An id that schema does not have, or has inside a struct, list or map, refuses the
//!   table, and so does a restricted column whose name another column has in another case.
//! - **Iceberg types, not Spark's.** Spark shows a `uuid` as a string and a `fixed` as a binary; the actions allow
//!   one and not the other, so the type is read from the table metadata.
//! - **Two-valued predicates.** In the spec a predicate is never null: `c <> 5` keeps the rows where `c` is null, and
//!   `c > 5` drops a NaN, which Spark ranks above every number. [`filter_expr`] writes both out.
//! - **Constants** are read in the single-value JSON form of the Iceberg spec, in the column's type or in one it is
//!   promoted from or to.

use krishiv_plan::analyzer::{RowColumnPolicy, TableColumn};
use krishiv_plan::{Builtin, Expr, Literal};
use krishiv_types::{DataType, DecimalType};
use serde_json::Value;
use std::sync::Arc;

use crate::iceberg_rest::restrictions::{
    Action, Comparison, Constant, Predicate, ReadRestrictions, Refused, Test,
};

/// The internal function behind the actions that depend on the value: `iceberg_mask(action, column)`. The salt of
/// `sha-256-query-local` is not here: a plan's keys and its `EXPLAIN` would hold it. It is added per query.
const MASK: &str = "iceberg_mask";

/// The longest `fixed` whose zero value is built.
const MAX_FIXED: usize = 1 << 20;

/// `restrictions` as a policy over `columns`, the columns of schema `schema_id` of the table `metadata`.
///
/// # Errors
/// [`Refused`] when any part of them does not apply exactly as the spec says.
pub(super) fn bind(
    restrictions: &ReadRestrictions,
    metadata: &Value,
    schema_id: i32,
    columns: &[TableColumn],
) -> Result<RowColumnPolicy, Refused> {
    let mut policy = RowColumnPolicy::default();
    if restrictions.is_empty() {
        return Ok(policy);
    }
    let schema = Schema::new(metadata, schema_id, columns)?;
    for (id, action) in &restrictions.projections {
        let field = schema.field(*id)?;
        let mask = mask_expr(*action, &field)?;
        policy
            .column_masks
            .insert(field.column.name.clone(), Arc::new(mask));
    }
    policy.row_filter = restrictions
        .row_filter
        .as_ref()
        .map(|p| filter_expr(p, &schema).map(Arc::new))
        .transpose()?;
    Ok(policy)
}

/// The fields of the schema read with, each beside its column.
struct Schema<'a> {
    fields: Vec<Field<'a>>,
}

#[derive(Clone, Copy)]
struct Field<'a> {
    id: i32,
    required: bool,
    kind: Kind<'a>,
    column: &'a TableColumn,
}

impl<'a> Schema<'a> {
    fn new(
        metadata: &'a Value,
        schema_id: i32,
        columns: &'a [TableColumn],
    ) -> Result<Self, Refused> {
        let of_id =
            |s: &&Value| s.get("schema-id").and_then(Value::as_i64) == Some(schema_id.into());
        let schema = match metadata.get("schemas") {
            Some(Value::Array(all)) => all.iter().find(of_id),
            Some(_) => None,
            // Format version 1 may have only `schema`, whose id is 0 when it has none.
            None => metadata
                .get("schema")
                .filter(|s| of_id(s) || (s.get("schema-id").is_none() && schema_id == 0)),
        };
        let fields = schema
            .and_then(|s| s.get("fields"))
            .and_then(Value::as_array)
            .ok_or(Refused("the schema of the restricted table is missing"))?;
        // The policy goes by name: it must mean the same columns as the ids.
        if fields.len() != columns.len() {
            return Err(MISMATCH);
        }
        let fields = fields
            .iter()
            .zip(columns)
            .map(|(f, column)| {
                let id = f
                    .get("id")
                    .and_then(Value::as_i64)
                    .and_then(|n| i32::try_from(n).ok());
                let (Some(id), Some(name), Some(required), Some(t)) = (
                    id,
                    f.get("name").and_then(Value::as_str),
                    f.get("required").and_then(Value::as_bool),
                    f.get("type"),
                ) else {
                    return Err(MISMATCH);
                };
                if name != column.name {
                    return Err(MISMATCH);
                }
                Ok(Field {
                    id,
                    required,
                    kind: Kind::of(t),
                    column,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { fields })
    }

    /// The top-level column with field id `id`.
    fn field(&self, id: i32) -> Result<Field<'a>, Refused> {
        let mut found = self.fields.iter().filter(|f| f.id == id);
        let (Some(field), None) = (found.next(), found.next()) else {
            return Err(Refused(
                "a restriction of a field that is not a column of the table",
            ));
        };
        let name = field.column.name.to_lowercase();
        let same = |f: &&Field<'_>| f.column.name.to_lowercase() == name;
        if self.fields.iter().filter(same).count() != 1 {
            return Err(Refused(
                "a restricted column whose name differs from another only in case",
            ));
        }
        // What the metadata calls the column must be what the read makes of it.
        if field
            .kind
            .spark()
            .is_some_and(|t| t != field.column.data_type)
        {
            return Err(MISMATCH);
        }
        Ok(*field)
    }
}

const MISMATCH: Refused = Refused("the restricted table's schema is not the one it is read with");

/// An Iceberg type, as far as the restrictions tell types apart.
#[derive(Clone, Copy, PartialEq)]
enum Kind<'a> {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Decimal(DecimalType),
    Date,
    Timestamp,
    Timestamptz,
    String,
    Uuid,
    Fixed(usize),
    Binary,
    Struct(&'a [Value]),
    List,
    Map,
    /// Any other: only the actions and tests that take every type apply.
    Other,
}

impl<'a> Kind<'a> {
    fn of(t: &'a Value) -> Self {
        match t {
            Value::String(name) => Self::primitive(name),
            Value::Object(m) => match m.get("type").and_then(Value::as_str) {
                Some("struct") => m
                    .get("fields")
                    .and_then(Value::as_array)
                    .map_or(Self::Other, |f| Self::Struct(f)),
                Some("list") => Self::List,
                Some("map") => Self::Map,
                _ => Self::Other,
            },
            _ => Self::Other,
        }
    }

    fn primitive(name: &str) -> Self {
        let args = |prefix: &str, end: char| name.strip_prefix(prefix)?.strip_suffix(end);
        if let Some(n) = args("fixed[", ']') {
            return n.trim().parse().map_or(Self::Other, Self::Fixed);
        }
        if let Some((p, s)) = args("decimal(", ')').and_then(|a| a.split_once(',')) {
            return match (p.trim().parse(), s.trim().parse()) {
                (Ok(p), Ok(s)) => DecimalType::try_new(p, s).map_or(Self::Other, Self::Decimal),
                _ => Self::Other,
            };
        }
        match name {
            "boolean" => Self::Boolean,
            "int" => Self::Int,
            "long" => Self::Long,
            "float" => Self::Float,
            "double" => Self::Double,
            "date" => Self::Date,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            "string" => Self::String,
            "uuid" => Self::Uuid,
            "binary" => Self::Binary,
            _ => Self::Other,
        }
    }

    /// The Spark type of a primitive.
    fn spark(self) -> Option<DataType> {
        Some(match self {
            Self::Boolean => DataType::Boolean,
            Self::Int => DataType::Integer,
            Self::Long => DataType::Long,
            Self::Float => DataType::Float,
            Self::Double => DataType::Double,
            Self::Decimal(d) => DataType::Decimal(d),
            Self::Date => DataType::Date,
            Self::Timestamp => DataType::TimestampNtz,
            Self::Timestamptz => DataType::Timestamp,
            Self::String | Self::Uuid => DataType::String,
            Self::Fixed(_) | Self::Binary => DataType::Binary,
            Self::Struct(_) | Self::List | Self::Map | Self::Other => return None,
        })
    }
}

/// What the column shows under `action`.
fn mask_expr(action: Action, field: &Field<'_>) -> Result<Expr, Refused> {
    let allowed = match action {
        Action::MaskToFixedValue => {
            return fixed_value(field.kind, &field.column.data_type).map(Expr::literal);
        }
        Action::ReplaceWithNull => {
            if field.required {
                return Err(Refused("a required column cannot be replaced with null"));
            }
            return Ok(Expr::literal(Literal::Null(Some(
                field.column.data_type.clone(),
            ))));
        }
        Action::MaskAlphanum | Action::ShowFirst4 | Action::ShowLast4 => {
            matches!(field.kind, Kind::String)
        }
        Action::TruncateToYear | Action::TruncateToMonth => {
            matches!(field.kind, Kind::Date | Kind::Timestamp | Kind::Timestamptz)
        }
        Action::Sha256Global | Action::Sha256QueryLocal => matches!(
            field.kind,
            Kind::String | Kind::Int | Kind::Long | Kind::Binary
        ),
    };
    if !allowed {
        return Err(Refused(
            "a column projection that does not apply to the column's type",
        ));
    }
    Ok(Expr::function(
        MASK,
        vec![
            Expr::literal(Literal::String(action.name().to_owned())),
            column(field),
        ],
    ))
}

/// The value `mask-to-fixed-value` shows for every row of the type, null ones too.
fn fixed_value(kind: Kind<'_>, spark: &DataType) -> Result<Literal, Refused> {
    const NONE: Refused = Refused("a type `mask-to-fixed-value` has no value for");
    Ok(match (kind, spark) {
        (Kind::Boolean, DataType::Boolean) => Literal::Boolean(false),
        (Kind::Int, DataType::Integer) => Literal::Integer(0),
        (Kind::Long, DataType::Long) => Literal::Long(0),
        (Kind::Float, DataType::Float) => Literal::Float(0.0),
        (Kind::Double, DataType::Double) => Literal::Double(0.0),
        (Kind::Decimal(of), DataType::Decimal(d)) if of == *d => Literal::Decimal {
            unscaled: 0,
            data_type: *d,
        },
        (Kind::Date, DataType::Date) => Literal::Date(0),
        (Kind::Timestamp, DataType::TimestampNtz) => Literal::TimestampNtz(0),
        (Kind::Timestamptz, DataType::Timestamp) => Literal::Timestamp(0),
        (Kind::String, DataType::String) => Literal::String("XXXXXXXX".to_owned()),
        (Kind::Uuid, DataType::String) => {
            Literal::String("00000000-0000-0000-0000-000000000000".to_owned())
        }
        (Kind::Fixed(n), DataType::Binary) if n <= MAX_FIXED => Literal::Binary(vec![0; n]),
        (Kind::Binary, DataType::Binary) => Literal::Binary(Vec::new()),
        (Kind::List, DataType::Array(t)) => {
            Literal::array((**t).clone(), Vec::new()).map_err(|_| NONE)?
        }
        (Kind::Map, DataType::Map(t)) => {
            Literal::key_value_map((**t).clone(), Vec::new()).map_err(|_| NONE)?
        }
        (Kind::Struct(fields), DataType::Struct(t)) if fields.len() == t.fields().len() => {
            let values = fields
                .iter()
                .zip(t.fields())
                .map(|(f, of)| {
                    fixed_value(f.get("type").map_or(Kind::Other, Kind::of), of.data_type())
                })
                .collect::<Result<_, _>>()?;
            Literal::struct_value(t.clone(), values).map_err(|_| NONE)?
        }
        _ => return Err(NONE),
    })
}

fn column(field: &Field<'_>) -> Expr {
    Expr::column([field.column.name.clone()])
}

fn call(op: Builtin, args: Vec<Expr>) -> Expr {
    Expr::builtin(op, args)
}

fn both(a: Expr, b: Expr) -> Expr {
    call(Builtin::And, vec![a, b])
}

fn not(e: Expr) -> Expr {
    call(Builtin::Not, vec![e])
}

/// `p` as an expression that is true or false for every row, never null. Under a `NOT` or an `OR` a null would keep
/// or drop rows the spec does not.
fn filter_expr(p: &Predicate, schema: &Schema<'_>) -> Result<Expr, Refused> {
    Ok(match p {
        Predicate::Always(b) => Expr::literal(Literal::Boolean(*b)),
        Predicate::And(a, b) => both(filter_expr(a, schema)?, filter_expr(b, schema)?),
        Predicate::Or(a, b) => call(
            Builtin::Or,
            vec![filter_expr(a, schema)?, filter_expr(b, schema)?],
        ),
        Predicate::Not(p) => not(filter_expr(p, schema)?),
        Predicate::Test(Test::Null, id) => call(Builtin::IsNull, vec![column(&schema.field(*id)?)]),
        Predicate::Test(Test::Nan, id) => {
            let field = schema.field(*id)?;
            if !matches!(field.kind, Kind::Float | Kind::Double) {
                return Err(Refused("a NaN test of a column that is not a float"));
            }
            is_nan(&field)
        }
        Predicate::Compare(op, id, constant) => {
            let field = schema.field(*id)?;
            compare(*op, &field, literal(constant, field.kind)?)?
        }
        Predicate::In(id, constants) => {
            let field = schema.field(*id)?;
            let mut args = vec![column(&field)];
            for c in constants {
                args.push(Expr::literal(literal(c, field.kind)?));
            }
            if constants.is_empty() {
                Expr::literal(Literal::Boolean(false))
            } else {
                present(&field, call(Builtin::In, args))
            }
        }
    })
}

/// `e` where the column has a value, false where it is null.
fn present(field: &Field<'_>, e: Expr) -> Expr {
    both(call(Builtin::IsNotNull, vec![column(field)]), e)
}

/// Whether the column is NaN: false over null, as Spark's `isnan`.
fn is_nan(field: &Field<'_>) -> Expr {
    Expr::function("isnan", vec![column(field)])
}

fn compare(op: Comparison, field: &Field<'_>, constant: Literal) -> Result<Expr, Refused> {
    let args = vec![column(field), Expr::literal(constant)];
    let ordered = |op, args| {
        let e = present(field, call(op, args));
        if matches!(field.kind, Kind::Float | Kind::Double) {
            both(not(is_nan(field)), e)
        } else {
            e
        }
    };
    Ok(match op {
        // No constant is null or NaN, so this is false over both.
        Comparison::Eq => call(Builtin::EqNullSafe, args),
        Comparison::Lt => ordered(Builtin::Lt, args),
        Comparison::LtEq => ordered(Builtin::LtEq, args),
        Comparison::Gt => ordered(Builtin::Gt, args),
        Comparison::GtEq => ordered(Builtin::GtEq, args),
        Comparison::StartsWith => {
            if !matches!(field.kind, Kind::String) {
                return Err(Refused("a prefix test of a column that is not a string"));
            }
            present(field, Expr::function("startswith", args))
        }
    })
}

/// `constant` for a comparison with a column of type `column`: in its own type if it names one the column's
/// promotes to or from (the comparison widens as the spec does), otherwise in the column's.
fn literal(constant: &Constant, column: Kind<'_>) -> Result<Literal, Refused> {
    let kind = match &constant.data_type {
        None => column,
        Some(name) => {
            let own = Kind::primitive(name);
            let comparable = match (own, column) {
                (Kind::Int | Kind::Long, Kind::Int | Kind::Long)
                | (Kind::Float | Kind::Double, Kind::Float | Kind::Double) => true,
                (Kind::Decimal(a), Kind::Decimal(b)) => a.scale() == b.scale(),
                (a, b) => a == b,
            };
            if !comparable {
                return Err(Refused("a constant of another type than its column"));
            }
            own
        }
    };
    value(&constant.value, kind).ok_or(Refused("a constant that is not a value of its type"))
}

/// The value of type `kind` in the single-value JSON form.
fn value(v: &Value, kind: Kind<'_>) -> Option<Literal> {
    Some(match (kind, v) {
        (Kind::Boolean, Value::Bool(b)) => Literal::Boolean(*b),
        (Kind::Int, Value::Number(n)) => Literal::Integer(n.as_i64()?.try_into().ok()?),
        (Kind::Long, Value::Number(n)) => Literal::Long(n.as_i64()?),
        (Kind::Float, Value::Number(n)) => {
            // From the text: through a double it could round twice.
            Literal::Float(n.to_string().parse().ok().filter(|f: &f32| f.is_finite())?)
        }
        (Kind::Double, Value::Number(n)) => Literal::Double(n.as_f64().filter(|f| f.is_finite())?),
        (Kind::Decimal(t), Value::String(s)) => Literal::Decimal {
            unscaled: decimal(s, t)?,
            data_type: t,
        },
        (Kind::Date, Value::String(s)) => Literal::Date(date(s)?.try_into().ok()?),
        (Kind::Timestamp, Value::String(s)) => Literal::TimestampNtz(timestamp(s)?),
        (Kind::Timestamptz, Value::String(s)) => Literal::Timestamp(timestamp(
            s.strip_suffix("+00:00").or_else(|| s.strip_suffix('Z'))?,
        )?),
        (Kind::String, Value::String(s)) => Literal::String(s.clone()),
        (Kind::Uuid, Value::String(s)) => Literal::String(uuid(s)?),
        (Kind::Fixed(n), Value::String(s)) => {
            Literal::Binary(unhex(s).filter(|bytes| bytes.len() == n)?)
        }
        (Kind::Binary, Value::String(s)) => Literal::Binary(unhex(s)?),
        _ => return None,
    })
}

/// The unscaled value of a decimal written with exactly the type's scale.
fn decimal(s: &str, t: DecimalType) -> Option<i128> {
    let (negative, digits) = s.strip_prefix('-').map_or((false, s), |d| (true, d));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty()
        || fraction.len() != usize::from(t.scale())
        || (digits.contains('.') && fraction.is_empty())
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let unscaled: i128 = format!("{whole}{fraction}").parse().ok()?;
    if unscaled >= 10_i128.checked_pow(t.precision().into())? {
        return None;
    }
    Some(if negative { -unscaled } else { unscaled })
}

/// Exactly `len` decimal digits as a number.
fn digits(s: &str, len: usize) -> Option<i64> {
    (s.len() == len && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// The days since 1970-01-01 of `YYYY-MM-DD`.
fn date(s: &str) -> Option<i64> {
    let mut parts = s.split('-');
    let (y, m, d) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let (y, m, d) = (digits(y, 4)?, digits(m, 2)?, digits(d, 2)?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let last = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=last).contains(&d) {
        return None;
    }
    // Days from the civil date, in 400-year eras that start on a 1 March.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let year = y.rem_euclid(400);
    let day = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    Some(era * 146_097 + year * 365 + year / 4 - year / 100 + day - 719_468)
}

/// The microseconds since the epoch of `YYYY-MM-DDTHH:MM[:SS[.ffffff]]`. A finer fraction is refused, not cut.
fn timestamp(s: &str) -> Option<i64> {
    let (day, time) = s.split_once('T')?;
    let (time, fraction) = match time.split_once('.') {
        Some((t, f)) if (1..=6).contains(&f.len()) => (t, digits(&format!("{f:0<6}"), 6)?),
        Some(_) => return None,
        None => (time, 0),
    };
    let mut parts = time.split(':');
    let (hour, minute) = (digits(parts.next()?, 2)?, digits(parts.next()?, 2)?);
    let second = match parts.next() {
        Some(s) => digits(s, 2)?,
        None if s.contains('.') => return None,
        None => 0,
    };
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    Some((((date(day)? * 24 + hour) * 60 + minute) * 60 + second) * 1_000_000 + fraction)
}

/// A canonical 36-character uuid in lower case, as a read shows it. Its text sorts as its bytes do.
fn uuid(s: &str) -> Option<String> {
    let dashes = [8, 13, 18, 23];
    let ok = s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| {
            if dashes.contains(&i) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        });
    ok.then(|| s.to_ascii_lowercase())
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let nibble = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    if !s.len().is_multiple_of(2) {
        return None;
    }
    s.as_bytes()
        .chunks_exact(2)
        .map(|pair| match pair {
            [a, b] => Some((nibble(*a)? << 4) | nibble(*b)?),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
#[path = "restrictions_tests.rs"]
mod tests;
