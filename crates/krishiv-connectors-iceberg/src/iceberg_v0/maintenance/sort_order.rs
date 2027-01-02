// SPDX-License-Identifier: Apache-2.0
//! The order a `rewrite_data_files` call writes in: its `strategy` and `sort_order` arguments
//! over the table's own sort order, as Java's `RewriteDataFilesProcedure` and
//! `SparkBinPackFileRewriteRunner`/`SparkSortFileRewriteRunner` resolve them (apache-iceberg
//! 1.12.0). Texts, the order of the checks and the sort order id of each case are pinned by a
//! Spark 4.1.4 + Iceberg 1.12.0 run (`tests/fixtures/iceberg-1.12.0/rewrite_sort.json`).
//!
//! - Bin-packing sorts too when the table declares an order.
//! - An order equal to one of the table's is recorded with its id, any other with `0`.
//! - Column names in sort terms are case-sensitive; those of a curve follow `spark.sql.caseSensitive`.
//! - `zorder(..)` and `hilbert(..)` are terms of their own (`curve.rs`), and only in lower case.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, Decimal128Array, Int32Array, Int64Array, StringViewArray,
};
use iceberg::spec::{
    NullOrder, SortDirection, SortField, StructType, TableMetadata, Transform as SpecTransform,
    Type,
};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivIcebergProcedureArgument, KrishivUnsupportedFeature,
};
use krishiv_exec::planner::{
    RewriteKey, RewriteOrder, RewriteOrderRequest, RewriteStrategy, RewriteTransform,
};
use krishiv_io::ScalarValue;
use krishiv_types::{DataType, DecimalType};

use super::super::scan::{plan_transform, schema_fields};
use super::super::write::{source_chain, value_at};
use crate::plan::transform::partition_value;
use crate::plan::{IcebergType, Transform};

pub(super) fn bad(message: String) -> KrishivError {
    KrishivIcebergProcedureArgument { message }.into()
}

pub(super) fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

pub(super) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The order `request` asks for on the table of `metadata`.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` with Java's text for an argument Java refuses;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a transform Krishiv cannot compute.
pub(crate) fn resolve(
    metadata: &TableMetadata,
    request: &RewriteOrderRequest<'_>,
) -> Result<RewriteOrder, KrishivError> {
    let RewriteOrderRequest {
        table,
        strategy,
        sort_order,
        ..
    } = *request;
    let parsed = sort_order.map(parse).transpose()?;
    let curve = match (&parsed, sort_order) {
        (Some(fields), Some(text)) => super::curve::of(fields, text)?,
        _ => None,
    };
    let sort = match strategy {
        None => sort_order.is_some(),
        Some(s) if s.eq_ignore_ascii_case("binpack") => {
            if sort_order.is_some() {
                return Err(bad(
                    "Cannot set rewrite mode, it has already been set to BIN-PACK".to_owned(),
                ));
            }
            false
        }
        Some(s) if s.eq_ignore_ascii_case("sort") => true,
        Some(s) => {
            return Err(bad(format!(
                "unsupported strategy: {s}. Only binpack or sort is supported"
            )));
        }
    };
    if let Some(curve) = curve {
        return super::curve::order(metadata, request, &curve);
    }
    let own = metadata.default_sort_order();
    let fields = match &parsed {
        Some(fields) => bind(metadata, fields)?,
        None if sort && own.is_unsorted() => {
            return Err(bad(format!(
                "Cannot sort data without a valid sort order, table '{table}' is unsorted and no sort order is provided"
            )));
        }
        None => own.fields.clone(),
    };
    // `SortOrderUtil.maybeFindTableSortOrder`: any order of the table, not only the current one.
    let sort_order_id = if sort_order.is_none() {
        own.order_id
    } else {
        metadata
            .sort_orders_iter()
            .find(|o| o.fields == fields)
            .map_or(0, |o| o.order_id)
    };
    Ok(RewriteOrder {
        strategy: if sort {
            RewriteStrategy::Sort
        } else {
            RewriteStrategy::BinPack
        },
        sort_order_id: i32::try_from(sort_order_id)
            .map_err(|_| internal(format!("sort order id {sort_order_id}")))?,
        keys: fields
            .iter()
            .map(|f| {
                key(
                    metadata,
                    f.source_id,
                    f.transform,
                    f.direction == SortDirection::Descending,
                    f.null_order == NullOrder::First,
                )
            })
            .filter_map(Result::transpose)
            .collect::<Result<_, _>>()?,
    })
}

/// The table's current partition as sort keys (Java's `SortOrderUtil.buildSortOrder` puts them
/// before the order of a group whose files are of another spec).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a transform Krishiv cannot compute.
pub(crate) fn partition_keys(metadata: &TableMetadata) -> Result<Vec<RewriteKey>, KrishivError> {
    metadata
        .default_partition_spec()
        .fields()
        .iter()
        .map(|f| key(metadata, f.source_id, f.transform, false, true))
        .filter_map(Result::transpose)
        .collect()
}

/// One key; `None` for `void`, whose values are all null.
fn key(
    metadata: &TableMetadata,
    source_id: i32,
    transform: SpecTransform,
    descending: bool,
    nulls_first: bool,
) -> Result<Option<RewriteKey>, KrishivError> {
    if transform == SpecTransform::Void {
        return Ok(None);
    }
    let source = schema_fields(metadata.current_schema())
        .into_iter()
        .find(|f| f.id == source_id)
        .ok_or_else(|| {
            unsupported(format!(
                "sorting an Iceberg table by column {source_id}, which is not a primitive column of its current schema"
            ))
        })?;
    let column = source.path.0.clone();
    let transform: Option<Arc<dyn RewriteTransform>> = match plan_transform(transform) {
        Transform::Identity => None,
        t => {
            let values = values(t, &source.ty).ok_or_else(|| {
                unsupported(format!(
                    "sorting an Iceberg table by the transform {transform} of the column {}",
                    column.join(".")
                ))
            })?;
            Some(Arc::new(TransformKey {
                transform: t,
                source: source.ty,
                path: column[1..].to_vec(),
                values,
            }))
        }
    };
    Ok(Some(RewriteKey {
        columns: vec![column],
        transform,
        descending,
        nulls_first,
    }))
}

/// The type of the values `transform` gives a column of type `source`; `None` when it takes no
/// such column.
fn values(transform: Transform, source: &IcebergType) -> Option<DataType> {
    use IcebergType as T;
    let date = matches!(source, T::Date);
    let timestamp = matches!(source, T::Timestamp | T::Timestamptz);
    match transform {
        Transform::Bucket(_) => matches!(
            source,
            T::Int
                | T::Long
                | T::Decimal { .. }
                | T::Date
                | T::Timestamp
                | T::Timestamptz
                | T::String
                | T::Uuid
                | T::Fixed(_)
                | T::Binary
        )
        .then_some(DataType::Integer),
        Transform::Year | Transform::Month | Transform::Day => {
            (date || timestamp).then_some(DataType::Integer)
        }
        Transform::Hour => timestamp.then_some(DataType::Integer),
        Transform::Truncate(_) => match source {
            T::Int => Some(DataType::Integer),
            T::Long => Some(DataType::Long),
            T::String => Some(DataType::String),
            T::Binary => Some(DataType::Binary),
            T::Decimal { precision, scale } => {
                DecimalType::try_new(u32::from(*precision), u32::from(*scale))
                    .ok()
                    .map(DataType::Decimal)
            }
            _ => None,
        },
        Transform::Identity | Transform::Void | Transform::Unknown => None,
    }
}

/// A transform of a column, or of a field under it.
#[derive(Debug)]
struct TransformKey {
    transform: Transform,
    source: IcebergType,
    /// The names from the top-level column down to the source.
    path: Vec<String>,
    values: DataType,
}

impl RewriteTransform for TransformKey {
    fn data_type(&self) -> DataType {
        self.values.clone()
    }

    fn apply(&self, columns: &[ArrayRef]) -> krishiv_exec::Result<ArrayRef> {
        let column = columns
            .first()
            .ok_or_else(|| internal("a sort key without a column".to_owned()))?;
        let chain = source_chain(column, &self.path)?;
        let out: Vec<Option<ScalarValue>> = (0..column.len())
            .map(|row| {
                let v = value_at(&chain, row)?;
                partition_value(self.transform, &self.source, v.as_ref())
            })
            .collect::<Result<_, KrishivError>>()?;
        let wrong = |v: &ScalarValue| {
            internal(format!(
                "the transform {:?} of a {:?} column gave {v:?}",
                self.transform, self.source
            ))
        };
        macro_rules! array {
            ($array:ty, $($pattern:pat => $value:expr),+) => {
                Arc::new(
                    out.iter()
                        .map(|v| match v {
                            None => Ok(None),
                            $(Some($pattern) => Ok(Some($value)),)+
                            Some(v) => Err(wrong(v)),
                        })
                        .collect::<Result<$array, KrishivError>>()?,
                )
            };
        }
        use ScalarValue as S;
        Ok(match &self.values {
            DataType::Integer => array!(Int32Array, S::Int32(n) | S::Date32(n) => *n),
            DataType::Long => array!(Int64Array, S::Int64(n) => *n),
            DataType::String => array!(StringViewArray, S::Utf8(s) => s.as_str()),
            DataType::Binary => array!(BinaryViewArray, S::Binary(b) => b.as_slice()),
            DataType::Decimal(d) => {
                let values = out
                    .iter()
                    .map(|v| match v {
                        None => Ok(None),
                        Some(S::Decimal128 { unscaled, .. }) => Ok(Some(*unscaled)),
                        Some(v) => Err(wrong(v)),
                    })
                    .collect::<Result<Decimal128Array, KrishivError>>()?;
                Arc::new(
                    values
                        .with_precision_and_scale(
                            d.precision(),
                            i8::try_from(d.scale()).unwrap_or(i8::MAX),
                        )
                        .map_err(|e| internal(format!("a truncated decimal sort key: {e}")))?,
                )
            }
            other => return Err(internal(format!("sort keys of type {other}"))),
        })
    }
}

/// One field of a `sort_order` argument, as written.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct OrderField {
    pub(super) term: Term,
    descending: bool,
    nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Term {
    Column(Vec<String>),
    Call { name: String, args: Vec<Argument> },
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Argument {
    Column(Vec<String>),
    /// A whole number, as written.
    Number(String),
    Text(String),
}

impl Term {
    /// The transform as Spark's `Transform.describe` shows it.
    fn describe(&self) -> String {
        match self {
            Self::Column(c) => c.join("."),
            Self::Call { name, args } => {
                let args: Vec<String> = args
                    .iter()
                    .map(|a| match a {
                        Argument::Column(c) => c.join("."),
                        Argument::Number(n) => n.clone(),
                        Argument::Text(t) => format!("'{t}'"),
                    })
                    .collect();
                format!("{name}({})", args.join(", "))
            }
        }
    }
}

/// The fields as the table's, with Java's checks (`Spark3Util.toIcebergTerm`, then
/// `SortOrder.Builder`).
fn bind(metadata: &TableMetadata, fields: &[OrderField]) -> Result<Vec<SortField>, KrishivError> {
    let schema = metadata.current_schema();
    let terms = fields
        .iter()
        .map(|f| iceberg_term(&f.term))
        .collect::<Result<Vec<_>, _>>()?;
    fields
        .iter()
        .zip(terms)
        .map(|(f, (column, transform))| {
            let name = column.join(".");
            let source = schema.field_by_name(&name).ok_or_else(|| {
                bad(format!(
                    "Cannot find field '{name}' in struct: {}",
                    struct_text(schema.as_struct())
                ))
            })?;
            // A geometry or geography, the primitive types without an order.
            if source.field_type.is_primitive()
                && SpecTransform::Identity
                    .result_type(&source.field_type)
                    .is_err()
            {
                return Err(bad(format!(
                    "Invalid source type {} for transform: {transform}",
                    type_text(&source.field_type)
                )));
            }
            Ok(SortField::builder()
                .source_id(source.id)
                .transform(transform)
                .direction(if f.descending {
                    SortDirection::Descending
                } else {
                    SortDirection::Ascending
                })
                .null_order(if f.nulls_first {
                    NullOrder::First
                } else {
                    NullOrder::Last
                })
                .build())
        })
        .collect()
}

/// The column and transform of `term`.
fn iceberg_term(term: &Term) -> Result<(Vec<String>, SpecTransform), KrishivError> {
    let (name, args) = match term {
        Term::Column(c) => return Ok((c.clone(), SpecTransform::Identity)),
        Term::Call { name, args } => (name.to_ascii_lowercase(), args),
    };
    let columns: Vec<&Vec<String>> = args
        .iter()
        .filter_map(|a| match a {
            Argument::Column(c) => Some(c),
            _ => None,
        })
        .collect();
    let [column] = columns.as_slice() else {
        return Err(bad(format!(
            "Cannot convert transform with more than one column reference: {}",
            term.describe()
        )));
    };
    // `findWidth`: the first whole number, which must be a positive 32-bit one.
    let width = || {
        args.iter()
            .find_map(|a| match a {
                Argument::Number(n) => Some(n.parse::<i32>().ok().filter(|n| *n > 0)),
                _ => None,
            })
            .flatten()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                bad(format!(
                    "Unsupported width for transform: {}",
                    term.describe()
                ))
            })
    };
    let transform = match name.as_str() {
        "identity" => SpecTransform::Identity,
        "bucket" => SpecTransform::Bucket(width()?),
        "year" | "years" => SpecTransform::Year,
        "month" | "months" => SpecTransform::Month,
        "date" | "day" | "days" => SpecTransform::Day,
        "date_hour" | "hour" | "hours" => SpecTransform::Hour,
        "truncate" => SpecTransform::Truncate(width()?),
        _ => {
            return Err(bad(format!(
                "Transform is not supported: {}",
                term.describe()
            )));
        }
    };
    Ok(((*column).clone(), transform))
}

/// A type as Java's `Type.toString` writes it.
pub(super) fn type_text(t: &Type) -> String {
    match t {
        Type::Primitive(iceberg::spec::PrimitiveType::Decimal { precision, scale }) => {
            format!("decimal({precision}, {scale})")
        }
        Type::Primitive(iceberg::spec::PrimitiveType::Fixed(n)) => format!("fixed[{n}]"),
        Type::Primitive(p) => p.to_string(),
        Type::Struct(s) => struct_text(s),
        Type::List(l) => format!("list<{}>", type_text(&l.element_field.field_type)),
        Type::Map(m) => format!(
            "map<{}, {}>",
            type_text(&m.key_field.field_type),
            type_text(&m.value_field.field_type)
        ),
        Type::Variant(_) => "variant".to_owned(),
    }
}

/// A field as Java's `NestedField.toString` writes it.
pub(super) fn field_text(f: &iceberg::spec::NestedField) -> String {
    format!(
        "{}: {}: {} {}{}",
        f.id,
        f.name,
        if f.required { "required" } else { "optional" },
        type_text(&f.field_type),
        f.doc
            .as_ref()
            .map_or_else(String::new, |d| format!(" ({d})"))
    )
}

/// A struct type as Java's `StructType.toString` writes it.
pub(super) fn struct_text(s: &StructType) -> String {
    let fields: Vec<String> = s.fields().iter().map(|f| field_text(f)).collect();
    format!("struct<{}>", fields.join(", "))
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// A name, and whether it was written in backquotes (then never a keyword).
    Name(String, bool),
    Number(String),
    Text(String),
    Symbol(char),
}

/// The tokens of `text`, `None` for a character no token starts with or an open quote.
fn tokens(text: &str) -> Option<Vec<Token>> {
    let mut out = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if matches!(c, ',' | '(' | ')' | '.') {
            chars.next();
            out.push(Token::Symbol(c));
        } else if c == '`' || c == '\'' || c == '"' {
            chars.next();
            let mut s = String::new();
            loop {
                let d = chars.next()?;
                if d != c {
                    s.push(d);
                } else if c == '`' && chars.peek() == Some(&'`') {
                    chars.next();
                    s.push('`');
                } else {
                    break;
                }
            }
            out.push(if c == '`' {
                Token::Name(s, true)
            } else {
                Token::Text(s)
            });
        } else if c == '-' || c == '_' || c.is_ascii_alphanumeric() {
            let mut s = String::from(c);
            chars.next();
            while let Some(d) = chars.next_if(|d| *d == '_' || d.is_ascii_alphanumeric()) {
                s.push(d);
            }
            let digits = s.strip_prefix('-').unwrap_or(&s);
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                out.push(Token::Number(s));
            } else if c == '-' {
                return None;
            } else {
                out.push(Token::Name(s, false));
            }
        } else {
            return None;
        }
    }
    Some(out)
}

struct Parser {
    tokens: std::iter::Peekable<std::vec::IntoIter<Token>>,
}

impl Parser {
    fn symbol(&mut self, c: char) -> bool {
        self.tokens.next_if_eq(&Token::Symbol(c)).is_some()
    }

    fn keyword(&mut self, word: &str) -> bool {
        self.tokens
            .next_if(|t| matches!(t, Token::Name(n, false) if n.eq_ignore_ascii_case(word)))
            .is_some()
    }

    /// A column name, its parts joined by dots.
    fn column(&mut self) -> Option<Vec<String>> {
        let mut parts = Vec::new();
        loop {
            match self.tokens.next()? {
                Token::Name(n, _) => parts.push(n),
                _ => return None,
            }
            if !self.symbol('.') {
                return Some(parts);
            }
        }
    }

    fn term(&mut self) -> Option<Term> {
        let mut column = self.column()?;
        if !self.symbol('(') {
            return Some(Term::Column(column));
        }
        if column.len() != 1 {
            return None;
        }
        let name = column.pop()?;
        let mut args = Vec::new();
        loop {
            args.push(match self.tokens.peek()? {
                Token::Name(..) => Argument::Column(self.column()?),
                _ => match self.tokens.next()? {
                    Token::Number(n) => Argument::Number(n),
                    Token::Text(t) => Argument::Text(t),
                    _ => return None,
                },
            });
            if self.symbol(')') {
                return Some(Term::Call { name, args });
            }
            if !self.symbol(',') {
                return None;
            }
        }
    }

    fn field(&mut self) -> Option<OrderField> {
        let term = self.term()?;
        let descending = !self.keyword("asc") && self.keyword("desc");
        let nulls_first = if self.keyword("nulls") {
            if self.keyword("first") {
                true
            } else if self.keyword("last") {
                false
            } else {
                return None;
            }
        } else {
            !descending
        };
        Some(OrderField {
            term,
            descending,
            nulls_first,
        })
    }

    fn order(&mut self) -> Option<Vec<OrderField>> {
        let mut fields = vec![self.field()?];
        while self.symbol(',') {
            fields.push(self.field()?);
        }
        self.tokens.next().is_none().then_some(fields)
    }
}

/// A `sort_order` argument: `column | transform(args)`, each with `ASC`/`DESC` and
/// `NULLS FIRST`/`NULLS LAST` (nulls first ascending, last descending unless said).
fn parse(text: &str) -> Result<Vec<OrderField>, KrishivError> {
    tokens(text)
        .and_then(|t| {
            Parser {
                tokens: t.into_iter().peekable(),
            }
            .order()
        })
        .ok_or_else(|| bad(format!("Unable to parse sortOrder: {text}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, descending: bool, nulls_first: bool) -> OrderField {
        OrderField {
            term: Term::Column(vec![name.to_owned()]),
            descending,
            nulls_first,
        }
    }

    #[test]
    fn orders_parse_with_their_defaults() {
        assert_eq!(
            parse("a, `b c` desc, asc DESC nulls FIRST").unwrap(),
            [
                column("a", false, true),
                column("b c", true, false),
                column("asc", true, true)
            ]
        );
        let nested = parse("s.`x.y` ASC NULLS LAST").unwrap();
        assert_eq!(
            nested[0].term,
            Term::Column(vec!["s".to_owned(), "x.y".to_owned()])
        );
        for text in [
            "",
            "a,",
            "a b",
            "a DESC NULLS",
            "a + 1",
            "f(",
            "f()",
            "f(a",
            "a.",
            "`a",
            "s.f(a)",
            "a -b",
        ] {
            let e = parse(text).unwrap_err().to_string();
            assert!(
                e.contains(&format!("Unable to parse sortOrder: {text}")),
                "{e}"
            );
        }
    }

    #[test]
    fn transforms_take_javas_names_and_widths() {
        let term = |text: &str| iceberg_term(&parse(text).unwrap()[0].term);
        for (text, want) in [
            ("BUCKET(4, a)", SpecTransform::Bucket(4)),
            ("bucket(a, 4)", SpecTransform::Bucket(4)),
            ("truncate(10, a)", SpecTransform::Truncate(10)),
            ("years(a)", SpecTransform::Year),
            ("month(a)", SpecTransform::Month),
            ("date(a)", SpecTransform::Day),
            ("date_hour(a)", SpecTransform::Hour),
            ("identity(a)", SpecTransform::Identity),
        ] {
            assert_eq!(term(text).unwrap(), (vec!["a".to_owned()], want), "{text}");
        }
        for (text, want) in [
            ("upper(a)", "Transform is not supported: upper(a)"),
            (
                "bucket(0, a)",
                "Unsupported width for transform: bucket(0, a)",
            ),
            ("bucket(a)", "Unsupported width for transform: bucket(a)"),
            (
                "bucket(4, a, b)",
                "more than one column reference: bucket(4, a, b)",
            ),
            (
                "zorder(a, b)",
                "more than one column reference: zorder(a, b)",
            ),
        ] {
            let e = term(text).unwrap_err().to_string();
            assert!(e.contains(want), "{text}: {e}");
        }
    }
}
