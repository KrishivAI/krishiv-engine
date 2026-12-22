// SPDX-License-Identifier: Apache-2.0
//! The shredding schema of a `VARIANT` column, and Spark's inference of it
//! from sample values (`InferVariantShreddingSchema`).
//!
//! Spark has two algorithms. 4.1 and 4.2 fold the rows' types
//! ([`Rules::Fold`]). 4.3 collects a tree of per-field statistics
//! ([`Rules::Tree`]): an object keeps its most frequent fields, an array gets
//! a typed element only when enough rows hold one, and a scalar at the depth
//! limit stays untyped. Both end in the same finalising step (integers to
//! `bigint`, decimals to 18 or 38 digits, one width budget over every column
//! of the file).
//!
//! Goldens from real Spark 4.1.0, 4.2.0 and 4.3.0:
//! `tests/fixtures/parquet/variant-shredding-inference/`.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;

use krishiv_common::error::{InvalidVariantShreddingSchema, KrishivError};
use krishiv_types::DataType;
use krishiv_types::variant::{VariantKind, VariantRef, key_order};

/// How a variant value is split into typed Parquet columns: the type of one
/// node's `typed_value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShreddedType {
    /// No `typed_value`: the whole value is in `value`.
    Variant,
    /// `boolean`.
    Boolean,
    /// `tinyint` (only a forced schema has it).
    Byte,
    /// `smallint` (only a forced schema has it).
    Short,
    /// `int` (only a forced schema has it).
    Int,
    /// `bigint`.
    Long,
    /// `float`.
    Float,
    /// `double`.
    Double,
    /// `decimal(precision, scale)`.
    Decimal {
        /// Total digits, 1..=38.
        precision: u8,
        /// Digits after the point.
        scale: u8,
    },
    /// `string`.
    String,
    /// `binary`.
    Binary,
    /// `date`.
    Date,
    /// `timestamp` (an instant).
    Timestamp,
    /// `timestamp_ntz`.
    TimestampNtz,
    /// An object with these fields shredded: in [`key_order`] when inferred,
    /// in the DDL's order when forced.
    Object(Vec<(std::string::String, ShreddedType)>),
    /// An array whose elements are shredded as the inner type.
    Array(Box<ShreddedType>),
}

impl ShreddedType {
    /// The shredding schema a DDL string names, as
    /// `spark.sql.variant.forceShreddingSchemaForTest` takes it: a type
    /// (`array<bigint>`) or a field list (`a int, b string`, an object).
    ///
    /// # Errors
    /// The DDL parser's error for a string that is neither, and
    /// `INVALID_VARIANT_SHREDDING_SCHEMA` for a type with no shredded form
    /// (a map, an interval).
    pub fn from_ddl(ddl: &str) -> Result<Self, KrishivError> {
        let parsed = krishiv_types::parse_data_type(ddl).or_else(|as_type| {
            krishiv_types::parse_data_type(&format!("struct<{ddl}>")).map_err(|_| as_type)
        })?;
        Self::from_data_type(&parsed)
    }

    fn from_data_type(t: &DataType) -> Result<Self, KrishivError> {
        Ok(match t {
            DataType::Variant => Self::Variant,
            DataType::Boolean => Self::Boolean,
            DataType::Byte => Self::Byte,
            DataType::Short => Self::Short,
            DataType::Integer => Self::Int,
            DataType::Long => Self::Long,
            DataType::Float => Self::Float,
            DataType::Double => Self::Double,
            DataType::Decimal(d) => Self::Decimal {
                precision: d.precision(),
                scale: d.scale(),
            },
            DataType::String | DataType::CollatedString(_) => Self::String,
            DataType::Binary => Self::Binary,
            DataType::Date => Self::Date,
            DataType::Timestamp => Self::Timestamp,
            DataType::TimestampNtz => Self::TimestampNtz,
            DataType::Array(a) => Self::Array(Box::new(Self::from_data_type(a.element_type())?)),
            DataType::Struct(s) => Self::Object(
                s.fields()
                    .iter()
                    .map(|f| Ok((f.name().to_owned(), Self::from_data_type(f.data_type())?)))
                    .collect::<Result<_, KrishivError>>()?,
            ),
            other => {
                return Err(InvalidVariantShreddingSchema {
                    schema: format!("\"{}\"", other.to_string().to_uppercase()),
                }
                .into());
            }
        })
    }
}

/// Spark's DDL-like text: `{a: bigint, b: [string], c: variant}`.
impl fmt::Display for ShreddedType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Variant => "variant",
            Self::Boolean => "boolean",
            Self::Byte => "tinyint",
            Self::Short => "smallint",
            Self::Int => "int",
            Self::Long => "bigint",
            Self::Float => "float",
            Self::Double => "double",
            Self::Decimal { precision, scale } => return write!(f, "decimal({precision},{scale})"),
            Self::String => "string",
            Self::Binary => "binary",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::TimestampNtz => "timestamp_ntz",
            Self::Array(e) => return write!(f, "[{e}]"),
            Self::Object(fields) => {
                f.write_str("{")?;
                for (i, (name, t)) in fields.iter().enumerate() {
                    let sep = if i == 0 { "" } else { ", " };
                    write!(f, "{sep}{name}: {t}")?;
                }
                return f.write_str("}");
            }
        })
    }
}

/// Which of Spark's two inference algorithms runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rules {
    /// Spark 4.1 and 4.2.
    Fold,
    /// Spark 4.3.
    Tree,
    /// Iceberg 1.12's writer: each column on its own, no width budget.
    Iceberg,
}

/// Inference of shredding schemas, with Spark's two limits.
#[derive(Debug, Clone, Copy)]
pub struct Inference {
    /// The algorithm.
    pub rules: Rules,
    /// `spark.sql.variant.shredding.maxSchemaWidth`: the columns all of a
    /// file's variants may use together.
    pub max_width: i64,
    /// `spark.sql.variant.shredding.maxSchemaDepth`.
    pub max_depth: i64,
}

impl Inference {
    /// The shredding schema of each variant column of one file, in schema
    /// order: the columns share one width budget, so earlier columns take
    /// from it first. `columns` holds, per column, the sampled rows that are
    /// not SQL NULL.
    ///
    /// # Errors
    /// `MALFORMED_VARIANT` for a value that cannot be read.
    pub fn infer<'a, C>(
        &self,
        columns: impl IntoIterator<Item = C>,
    ) -> Result<Vec<ShreddedType>, KrishivError>
    where
        C: IntoIterator<Item = VariantRef<'a>>,
    {
        let mut budget = self.max_width;
        columns
            .into_iter()
            .map(|values| {
                let (sampled, min_count) = match self.rules {
                    Rules::Fold => self.fold(values)?,
                    Rules::Tree => self.tree(values)?,
                    Rules::Iceberg => return super::shred_iceberg::infer(values),
                };
                Ok(finalize(sampled, min_count, &mut budget))
            })
            .collect()
    }

    fn fold<'a>(
        &self,
        values: impl IntoIterator<Item = VariantRef<'a>>,
    ) -> Result<(Sampled, u64), KrishivError> {
        let (mut schema, mut rows) = (Sampled::Null, 0u64);
        for v in values {
            rows = rows.saturating_add(1);
            schema = merge(schema, schema_of(&v, self.max_depth)?);
        }
        Ok((schema, min_count(rows)))
    }

    fn tree<'a>(
        &self,
        values: impl IntoIterator<Item = VariantRef<'a>>,
    ) -> Result<(Sampled, u64), KrishivError> {
        let (mut root, mut rows) = (Node::default(), 0u64);
        for v in values {
            rows = rows.saturating_add(1);
            root.merge(self.shallow(&v, 0)?);
            self.collect(&v, &mut root, rows, 0, false)?;
        }
        let min = min_count(rows);
        let schema = self.build(&root, min, false, root.element.is_some());
        Ok((schema, min))
    }

    /// 4.3's `inferPrimitiveType`: a scalar's type, or a marker for an object
    /// or array, whose contents [`Self::collect`] counts.
    fn shallow(&self, v: &VariantRef<'_>, depth: i64) -> Result<Sampled, KrishivError> {
        if depth >= self.max_depth {
            return Ok(Sampled::Variant);
        }
        Ok(match v.kind() {
            VariantKind::Object => Sampled::Object(Vec::new()),
            VariantKind::Array => Sampled::Array(Box::new(Sampled::Null)),
            _ => scalar(v)?,
        })
    }

    /// 4.3's `collectFieldStats`: counts the fields and elements of `v` into
    /// `node`. `row` is the 1-based number of the sampled row.
    fn collect(
        &self,
        v: &VariantRef<'_>,
        node: &mut Node,
        row: u64,
        depth: i64,
        in_array: bool,
    ) -> Result<(), KrishivError> {
        if depth >= self.max_depth {
            return Ok(());
        }
        match v.kind() {
            VariantKind::Object => {
                for i in 0..v.len()? {
                    let field = v.field_at(i)?;
                    let child = node
                        .children
                        .entry(v.field_key_at(i)?.to_owned())
                        .or_default();
                    if in_array {
                        child.elements = child.elements.saturating_add(1);
                    } else {
                        child.see(row);
                    }
                    child.merge(self.shallow(&field, depth)?);
                    self.collect(&field, child, row, depth.saturating_add(1), in_array)?;
                }
            }
            VariantKind::Array => {
                let array = node.element.get_or_insert_default();
                array.see(row);
                for i in 0..v.len()? {
                    let element = v.get_index(i)?;
                    if matches!(element.kind(), VariantKind::Object | VariantKind::Array) {
                        self.collect(&element, array, row, depth.saturating_add(1), true)?;
                    } else {
                        array.merge(self.shallow(&element, depth)?);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// 4.3's `buildSchemaFromStats`.
    fn build(&self, node: &Node, min: u64, in_array: bool, is_array: bool) -> Sampled {
        if is_array {
            if node.sampled == Sampled::Variant {
                return Sampled::Variant;
            }
            if !node.children.is_empty() && node.element.is_some() {
                return Sampled::Array(Box::new(Sampled::Variant));
            }
            return match node.element.as_deref() {
                Some(e) if e.rows >= min => {
                    let element = if !e.children.is_empty() && e.element.is_some() {
                        Sampled::Variant
                    } else {
                        self.build(e, min, true, e.element.is_some())
                    };
                    Sampled::Array(Box::new(merge(e.sampled.clone(), element)))
                }
                _ => node.sampled.clone(),
            };
        }
        if node.sampled == Sampled::Variant {
            return Sampled::Variant;
        }
        let count = |n: &Node| if in_array { n.elements } else { n.rows };
        let mut children: Vec<(&String, &Node)> = node
            .children
            .iter()
            .filter(|(_, n)| count(n) >= min)
            .collect();
        children.sort_by(|a, b| count(b.1).cmp(&count(a.1)).then_with(|| by_name(a.0, b.0)));
        children.truncate(usize::try_from(self.max_width.clamp(0, MAX_FIELDS)).unwrap_or(0));
        children.sort_by(|a, b| by_name(a.0, b.0));
        if children.is_empty() {
            return match &node.sampled {
                Sampled::Object(_) | Sampled::Array(_) | Sampled::Null => Sampled::Variant,
                t => t.clone(),
            };
        }
        let fields = children
            .into_iter()
            .map(|(name, child)| {
                let t = match &child.sampled {
                    Sampled::Object(_) => self.build(child, min, in_array, false),
                    Sampled::Array(_) => self.build(child, min, true, child.element.is_some()),
                    t => t.clone(),
                };
                Field {
                    name: name.clone(),
                    count: count(child),
                    sampled: t,
                }
            })
            .collect();
        Sampled::Object(fields)
    }
}

/// The fields of one object Spark tracks while inferring.
const MAX_FIELDS: i64 = 1000;

fn by_name(a: &str, b: &str) -> Ordering {
    key_order(a.as_bytes(), b.as_bytes())
}

/// A field must be in a tenth of the non-null rows, rounded up.
fn min_count(rows: u64) -> u64 {
    rows.div_ceil(10)
}

/// A type while the sample is read, before [`finalize`]: Spark's `DataType`
/// with the `COUNT` of each struct field.
#[derive(Debug, Clone, Default, PartialEq)]
enum Sampled {
    #[default]
    Null,
    Variant,
    Boolean,
    Long,
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    String,
    Binary,
    Date,
    Timestamp,
    TimestampNtz,
    Object(Vec<Field>),
    Array(Box<Sampled>),
}

#[derive(Debug, Clone, PartialEq)]
struct Field {
    name: String,
    count: u64,
    sampled: Sampled,
}

/// What 4.3 knows about one path of the sampled values.
#[derive(Debug, Default)]
struct Node {
    sampled: Sampled,
    /// The rows holding this path.
    rows: u64,
    last_row: u64,
    /// The occurrences of this field in objects inside arrays.
    elements: u64,
    children: HashMap<String, Node>,
    element: Option<Box<Node>>,
}

impl Node {
    fn see(&mut self, row: u64) {
        if self.last_row != row {
            self.rows = self.rows.saturating_add(1);
            self.last_row = row;
        }
    }

    fn merge(&mut self, t: Sampled) {
        self.sampled = merge(std::mem::take(&mut self.sampled), t);
    }
}

fn scalar(v: &VariantRef<'_>) -> Result<Sampled, KrishivError> {
    Ok(match v.kind() {
        VariantKind::Null => Sampled::Null,
        VariantKind::Bool => Sampled::Boolean,
        VariantKind::Int8 | VariantKind::Int16 | VariantKind::Int32 | VariantKind::Int64 => {
            // The smallest decimal that holds it, so that it merges with
            // decimals without extra digits.
            let digits = v
                .as_i64()?
                .unsigned_abs()
                .checked_ilog10()
                .unwrap_or(0)
                .saturating_add(1);
            match u8::try_from(digits) {
                Ok(precision @ ..=18) => Sampled::Decimal {
                    precision,
                    scale: 0,
                },
                _ => Sampled::Long,
            }
        }
        VariantKind::Decimal { precision, scale } => Sampled::Decimal {
            precision: precision.max(scale),
            scale,
        },
        VariantKind::Double => Sampled::Double,
        VariantKind::Float => Sampled::Float,
        VariantKind::String => Sampled::String,
        VariantKind::Binary => Sampled::Binary,
        VariantKind::Date => Sampled::Date,
        VariantKind::Timestamp => Sampled::Timestamp,
        VariantKind::TimestampNtz => Sampled::TimestampNtz,
        // Spark shreds no UUID and has no time or nanosecond variants.
        _ => Sampled::Variant,
    })
}

/// 4.1's `schemaOf`: the type of one value, objects and arrays included.
fn schema_of(v: &VariantRef<'_>, depth: i64) -> Result<Sampled, KrishivError> {
    Ok(match v.kind() {
        VariantKind::Object | VariantKind::Array if depth <= 0 => Sampled::Variant,
        VariantKind::Object => {
            let mut fields = Vec::with_capacity(v.len()?);
            for i in 0..v.len()? {
                fields.push(Field {
                    name: v.field_key_at(i)?.to_owned(),
                    count: 1,
                    sampled: schema_of(&v.field_at(i)?, depth.saturating_sub(1))?,
                });
            }
            // The variant format stores an object's fields sorted by key without
            // repeats, so this sort keeps the stored order. Spark raises
            // MALFORMED_VARIANT on bytes that are not; `VariantRef` does not check
            // that here, so such bytes are sorted, not refused.
            fields.sort_by(|a, b| by_name(&a.name, &b.name));
            Sampled::Object(fields)
        }
        VariantKind::Array => {
            let mut element = Sampled::Null;
            for i in 0..v.len()? {
                element = merge(
                    element,
                    schema_of(&v.get_index(i)?, depth.saturating_sub(1))?,
                );
            }
            Sampled::Array(Box::new(element))
        }
        _ => scalar(v)?,
    })
}

fn merge_decimal(p1: u8, s1: u8, p2: u8, s2: u8) -> Sampled {
    let scale = s1.max(s2);
    let precision = p1
        .saturating_sub(s1)
        .max(p2.saturating_sub(s2))
        .saturating_add(scale);
    if precision > 38 {
        Sampled::Variant
    } else {
        Sampled::Decimal { precision, scale }
    }
}

/// Spark's `mergeSchema`.
fn merge(a: Sampled, b: Sampled) -> Sampled {
    match (a, b) {
        (Sampled::Null, t) | (t, Sampled::Null) => t,
        (
            Sampled::Decimal {
                precision: p1,
                scale: s1,
            },
            Sampled::Decimal {
                precision: p2,
                scale: s2,
            },
        ) => merge_decimal(p1, s1, p2, s2),
        (Sampled::Decimal { precision, scale }, Sampled::Long)
        | (Sampled::Long, Sampled::Decimal { precision, scale }) => {
            if scale == 0 && precision <= 18 {
                Sampled::Long
            } else {
                merge_decimal(precision, scale, 19, 0)
            }
        }
        (Sampled::Object(a), Sampled::Object(b)) => Sampled::Object(merge_fields(a, b)),
        (Sampled::Array(a), Sampled::Array(b)) => Sampled::Array(Box::new(merge(*a, *b))),
        (a, b) if a == b => a,
        _ => Sampled::Variant,
    }
}

/// Merges two field lists sorted by name; Spark stops at 1,000 fields.
fn merge_fields(a: Vec<Field>, b: Vec<Field>) -> Vec<Field> {
    let max = usize::try_from(MAX_FIELDS).unwrap_or(usize::MAX);
    let mut out = Vec::with_capacity(a.len().max(b.len()));
    let (mut a, mut b) = (a.into_iter().peekable(), b.into_iter().peekable());
    while out.len() < max {
        let order = match (a.peek(), b.peek()) {
            (Some(x), Some(y)) => by_name(&x.name, &y.name),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => break,
        };
        match order {
            Ordering::Less => out.extend(a.next()),
            Ordering::Greater => out.extend(b.next()),
            Ordering::Equal => {
                if let (Some(x), Some(y)) = (a.next(), b.next()) {
                    out.push(Field {
                        name: x.name,
                        count: x.count.saturating_add(y.count),
                        sampled: merge(x.sampled, y.sampled),
                    });
                }
            }
        }
    }
    out
}

/// Spark's `finalizeSimpleSchema`: drops rare fields, widens numbers and
/// spends `budget`, one column per `value` and one per `typed_value`.
fn finalize(t: Sampled, min_count: u64, budget: &mut i64) -> ShreddedType {
    *budget = budget.saturating_sub(1);
    if *budget <= 0 {
        return ShreddedType::Variant;
    }
    let scalar = match t {
        Sampled::Null | Sampled::Variant => return ShreddedType::Variant,
        Sampled::Object(fields) => {
            let mut kept = Vec::new();
            for f in fields {
                if f.count >= min_count && *budget > 0 {
                    kept.push((f.name, finalize(f.sampled, min_count, budget)));
                }
            }
            return if kept.is_empty() {
                ShreddedType::Variant
            } else {
                ShreddedType::Object(kept)
            };
        }
        Sampled::Array(e) => {
            return ShreddedType::Array(Box::new(finalize(*e, min_count, budget)));
        }
        Sampled::Long
        | Sampled::Decimal {
            precision: ..=18,
            scale: 0,
        } => ShreddedType::Long,
        Sampled::Decimal { precision, scale } => ShreddedType::Decimal {
            precision: if precision <= 18 { 18 } else { 38 },
            scale,
        },
        Sampled::Boolean => ShreddedType::Boolean,
        Sampled::Float => ShreddedType::Float,
        Sampled::Double => ShreddedType::Double,
        Sampled::String => ShreddedType::String,
        Sampled::Binary => ShreddedType::Binary,
        Sampled::Date => ShreddedType::Date,
        Sampled::Timestamp => ShreddedType::Timestamp,
        Sampled::TimestampNtz => ShreddedType::TimestampNtz,
    };
    *budget = budget.saturating_sub(1);
    scalar
}
