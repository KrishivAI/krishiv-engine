// SPDX-License-Identifier: Apache-2.0
//! `xpath`, `xpath_boolean`, `xpath_short`, `xpath_int`, `xpath_long`, `xpath_float`, `xpath_double`,
//! `xpath_number` and `xpath_string`: XPath 1.0 over an XML document, as Spark calls the JDK's evaluator.
//!
//! `dom` reads the document, `expr` compiles the path (once per distinct path text, so a literal path compiles
//! once per batch), `eval` runs it. A NULL document or path is NULL, an empty document is NULL, a document that
//! is not well-formed or a path that does not compile fails the call with `KRISHIV_XPATH_FAILED`. A result that
//! is not a node-set fails `xpath` (`Can not convert #STRING to a NodeList!` in Spark). The numeric forms
//! narrow a double as Java does (`(short) (int) d`, saturating, NaN is 0).
//!
//! Where this differs from Spark, on purpose: see `dom` (external DTD refused, entity and depth limits),
//! `expr` (path length, nesting, operator and step limits) and `eval` (node-visit and copy limits); past a limit is an error, never a truncated result.

mod dom;
mod eval;
mod expr;

use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder,
    ListBuilder, StringBuilder, StringViewBuilder,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType as ArrowDataType;
use krishiv_common::error::{KrishivError, KrishivXpathFailed};
use krishiv_types::{ArrayType, DataType};

use super::args::{Inputs, is_string};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};
use eval::{Eval, Val};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &[
    "xpath",
    "xpath_boolean",
    "xpath_short",
    "xpath_int",
    "xpath_long",
    "xpath_float",
    "xpath_double",
    "xpath_number",
    "xpath_string",
];

fn failed(function: &str, reason: String) -> KrishivError {
    KrishivXpathFailed {
        function: function.to_owned(),
        reason,
    }
    .into()
}

/// One row's result.
enum Row {
    Null,
    List(Vec<Option<String>>),
    Str(String),
    Bool(bool),
    Num(f64),
}

/// Compiles each distinct path once (the last one is remembered).
struct Paths {
    last: Option<(String, Result<Arc<expr::Compiled>, String>)>,
}

impl Paths {
    fn get(&mut self, path: &str) -> Result<Arc<expr::Compiled>, String> {
        if let Some((p, c)) = &self.last
            && p == path
        {
            return c.clone();
        }
        let c = expr::compile(path).map(Arc::new);
        self.last = Some((path.to_owned(), c.clone()));
        c
    }
}

/// Evaluates `path` over `xml` for `function`.
fn evaluate(
    function: &str,
    paths: &mut Paths,
    xml: Option<&str>,
    path: Option<&str>,
) -> Result<Row, KrishivError> {
    let (Some(xml), Some(path)) = (xml, path) else {
        return Ok(Row::Null);
    };
    if path.is_empty() || xml.is_empty() {
        return Ok(Row::Null);
    }
    let compiled = paths.get(path).map_err(|e| failed(function, e))?;
    let doc = dom::parse(xml, compiled.namespaces).map_err(|e| failed(function, e))?;
    let mut ev = Eval::new(&doc);
    let v = ev.run(&compiled.expr).map_err(|e| failed(function, e))?;
    let row = match function {
        "xpath" => match v {
            Val::Nodes(n) => Row::List(
                n.iter()
                    .map(|id| doc.node_value(*id).map(str::to_owned))
                    .collect(),
            ),
            _ => {
                return Err(failed(
                    function,
                    "Can not convert to a NodeList!".to_owned(),
                ));
            }
        },
        "xpath_boolean" => Row::Bool(Eval::to_bool(&v)),
        "xpath_string" => Row::Str(ev.to_str(&v)),
        _ => Row::Num(ev.to_num(&v)),
    };
    // The conversion of a node-set copies its string-value: a bound it passed fails the call.
    ev.check_bounds().map_err(|e| failed(function, e))?;
    Ok(row)
}

/// Adds `n` to the running Arrow offset `total` of a batch's output; `false` past `i32::MAX`, where the
/// builder would panic.
fn fits_offset(total: &mut usize, n: usize) -> bool {
    *total = total.saturating_add(n);
    i32::try_from(*total).is_ok()
}

/// Binds the XPath function `name`.
pub(super) fn bind(name: &str, args: &[BindArg], _opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let [xml, path] = args else {
        return Some((listed, Err(bad_types(listed, args))));
    };
    if !is_string(&xml.data_type()) || !is_string(&path.data_type()) {
        return Some((listed, Err(bad_types(listed, args))));
    }
    Some((listed, Ok(binding(listed))))
}

fn binding(function: &'static str) -> Binding {
    let return_type = match function {
        "xpath" => DataType::Array(ArrayType::new(DataType::String, true).into()).to_arrow(),
        "xpath_boolean" => ArrowDataType::Boolean,
        "xpath_short" => ArrowDataType::Int16,
        "xpath_int" => ArrowDataType::Int32,
        "xpath_long" => ArrowDataType::Int64,
        "xpath_float" => ArrowDataType::Float32,
        "xpath_double" | "xpath_number" => ArrowDataType::Float64,
        _ => ArrowDataType::Utf8,
    };
    let item_field = match &return_type {
        ArrowDataType::List(f) => Some(Arc::clone(f)),
        _ => None,
    };
    Binding::new(return_type, move |x: &Inputs<'_>| {
        let (xml, path) = (x.strings(0)?, x.strings(1)?);
        let mut paths = Paths { last: None };
        let mut rows = Vec::with_capacity(xml.len());
        let mut offset = 0usize;
        for i in 0..xml.len() {
            let xml_i = xml.is_valid(i).then(|| xml.value(i));
            let path_i = path.is_valid(i).then(|| path.value(i));
            let row = evaluate(function, &mut paths, xml_i, path_i)?;
            let grows = match &row {
                Row::Str(s) => s.len(),
                Row::List(items) => items.len(),
                _ => 0,
            };
            if !fits_offset(&mut offset, grows) {
                return Err(failed(
                    function,
                    "The results of one batch exceed Arrow's 2 GiB offset limit.".to_owned(),
                ));
            }
            rows.push(row);
        }
        let num = |r: &Row| match r {
            Row::Num(n) => Some(*n),
            _ => None,
        };
        // Java's narrowing of a double: through `int` for a short, saturating, NaN is 0.
        let out: ArrayRef = match function {
            "xpath" => {
                let mut b = ListBuilder::new(StringViewBuilder::new());
                if let Some(f) = item_field.clone() {
                    b = b.with_field(f);
                }
                for r in &rows {
                    if let Row::List(items) = r {
                        for item in items {
                            b.values().append_option(item.as_deref());
                        }
                        b.append(true);
                    } else {
                        b.append_null();
                    }
                }
                Arc::new(b.finish())
            }
            "xpath_boolean" => {
                let mut b = BooleanBuilder::new();
                for r in &rows {
                    b.append_option(match r {
                        Row::Bool(v) => Some(*v),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            "xpath_string" => {
                let mut b = StringBuilder::new();
                for r in &rows {
                    b.append_option(match r {
                        Row::Str(s) => Some(s.as_str()),
                        _ => None,
                    });
                }
                Arc::new(b.finish())
            }
            "xpath_short" => {
                let mut b = Int16Builder::new();
                for r in &rows {
                    b.append_option(num(r).map(java_short));
                }
                Arc::new(b.finish())
            }
            "xpath_int" => {
                let mut b = Int32Builder::new();
                for r in &rows {
                    b.append_option(num(r).map(java_int));
                }
                Arc::new(b.finish())
            }
            "xpath_long" => {
                let mut b = Int64Builder::new();
                for r in &rows {
                    b.append_option(num(r).map(java_long));
                }
                Arc::new(b.finish())
            }
            "xpath_float" => {
                let mut b = Float32Builder::new();
                for r in &rows {
                    b.append_option(num(r).map(java_float));
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = Float64Builder::new();
                for r in &rows {
                    b.append_option(num(r));
                }
                Arc::new(b.finish())
            }
        };
        Ok(out)
    })
}

// Java's narrowing of a double: `(short) d` goes through `int`; casts saturate and NaN is 0.
#[expect(clippy::cast_possible_truncation, reason = "Java's (short) (int) d")]
fn java_short(d: f64) -> i16 {
    (d as i32) as i16
}

#[expect(clippy::cast_possible_truncation, reason = "Java's (int) d saturates")]
fn java_int(d: f64) -> i32 {
    d as i32
}

#[expect(clippy::cast_possible_truncation, reason = "Java's (long) d saturates")]
fn java_long(d: f64) -> i64 {
    d as i64
}

#[expect(clippy::cast_possible_truncation, reason = "Java's (float) d rounds")]
fn java_float(d: f64) -> f32 {
    d as f32
}

#[cfg(test)]
mod limits_tests {
    use super::dom::parse_with;

    #[test]
    fn a_batch_offset_past_i32_is_refused() {
        let max = usize::try_from(i32::MAX).unwrap();
        let mut total = 0;
        assert!(super::fits_offset(&mut total, max - 1));
        assert!(super::fits_offset(&mut total, 1));
        assert!(!super::fits_offset(&mut total, 1));
    }

    #[test]
    fn namespace_declarations_past_their_budget_are_refused_as_such() {
        let big = "u".repeat(1 << 20);
        let doc = |n: usize| format!("<r xmlns:p=\"{big}\">{}</r>", "<a/>".repeat(n));
        assert!(parse_with(&doc(8), true, usize::MAX).is_ok());
        assert_eq!(
            parse_with(&doc(24), true, usize::MAX).err().as_deref(),
            Some("The namespace declarations in scope exceed the limit.")
        );
        // Empty declarations are namespace nodes too, so each child holds every one of its parent's.
        let empties: String = (0..100_000).map(|i| format!(" xmlns:p{i}=\"\"")).collect();
        let doc = format!("<r{empties}>{}</r>", "<a xmlns:q=\"\"/>".repeat(100_000));
        assert_eq!(
            parse_with(&doc, true, usize::MAX).err().as_deref(),
            Some("The namespace declarations in scope exceed the limit.")
        );
    }

    #[test]
    fn the_node_bound_is_an_error_just_past_it_and_not_before() {
        // The document node, `r` and two `a` elements.
        let doc = "<r><a/><a/></r>";
        assert!(parse_with(doc, false, 4).is_ok());
        assert!(parse_with(doc, false, 3).is_err());
        // The namespace axis adds the `xml` node of each element.
        assert!(parse_with(doc, true, 7).is_ok());
        assert!(parse_with(doc, true, 6).is_err());
    }
}
