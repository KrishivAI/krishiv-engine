// SPDX-License-Identifier: Apache-2.0
//! The Python back end: `python/krishiv/sql/_generated_functions.py` and its `.pyi` stub.
//!
//! A wrapper exists for every registered function that `pyspark.sql.functions` also has, under PySpark's
//! name and parameters. Registered functions PySpark lacks, or that `functions.py` writes by hand, are
//! Python exclusions; PySpark functions that are not registered are not generated.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::path::Path;

use super::{Check, Kind, Param, Row, Surface, Ty, excluded, parse_params, table, unaccounted};

/// The generated module, relative to the workspace root.
pub(crate) const PY_PATH: &str = "python/krishiv/sql/_generated_functions.py";
/// Its type stub, relative to the workspace root.
pub(crate) const PYI_PATH: &str = "python/krishiv/sql/_generated_functions.pyi";

/// The line length `ruff format` is configured with.
const MAX_LINE: usize = 120;

/// The support helpers a wrapper body can call (`krishiv/sql/_function_support.py`).
const HELPERS: &[&str] = &[
    "_at_least",
    "_call",
    "_cols",
    "_cols_or_list",
    "_deprecated",
    "_int_or_col",
    "_lit",
    "_lit_or_list",
    "_named",
    "_num_or_col",
    "_one_of",
    "_opt",
    "_opts",
    "_random_int",
    "_schema",
    "_struct_schema",
    "_unsupported",
];

/// The functions (PySpark names) that take one list or set of columns in place of the columns
/// (`array(["a", "b"])`); PySpark's other variadic functions refuse a list.
const COLUMN_LISTS: &[&str] = &["array", "create_map", "map_concat", "struct"];

/// The functions (PySpark names) whose `percentage` may be a list or tuple of numbers, an array literal.
const PERCENTAGE_LISTS: &[&str] = &["approx_percentile", "percentile", "percentile_approx"];

/// The list form PySpark gives the parameter `p` of `function`, if any: its annotation and its argument.
fn list_form(function: &str, p: &Param) -> Option<(&'static str, String)> {
    let name = &p.name;
    if COLUMN_LISTS.contains(&function) && matches!(p.kind, Kind::Varargs(_)) {
        let annotation = "ColumnOrName | list[ColumnOrName] | set[ColumnOrName]";
        return Some((annotation, format!("*_cols_or_list({name})")));
    }
    if PERCENTAGE_LISTS.contains(&function) && name == "percentage" {
        let annotation = "Column | float | list[float] | tuple[float, ...]";
        return Some((annotation, format!("_lit_or_list({name}, \"{name}\")")));
    }
    None
}

/// The generated files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Generated {
    /// `_generated_functions.py`.
    pub py: String,
    /// `_generated_functions.pyi`.
    pub pyi: String,
    /// The exported names, in `__all__` order.
    pub names: Vec<String>,
}

/// How a parameter reaches the registry (the helper of `_function_support.py` that converts it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Conv {
    /// A `Column`, or a `str` naming one.
    Column,
    /// As [`Conv::Column`], and a number is a literal (PySpark's `ColumnOrName | float`).
    Number,
    /// As [`Conv::Column`], and an `int` is a literal; a `float` is not (PySpark's `ColumnOrName | int`).
    Int,
    /// A `Column`, or any other value is a literal.
    Literal,
    /// As [`Self::Literal`], and a type object is a literal of its JSON.
    Schema,
    /// As [`Self::Schema`] for a `StructType` only.
    StructSchema,
    /// A `Column`, a `dict[str, str]` as a map literal, or any other value
    /// is a literal (PySpark's `options` parameters).
    Opts,
}

impl Conv {
    /// The conversion of a kind (of a variadic one: of each value).
    fn of(kind: &Kind) -> Self {
        match kind {
            Kind::Column | Kind::ColumnOrName => Self::Column,
            Kind::ColumnOrNameOrLiteral(Ty::Int) => Self::Int,
            Kind::ColumnOrNameOrLiteral(_) => Self::Number,
            // (`Column | float` is `lit(percentage)` / `lit(rsd)` in PySpark: a
            // Column stays, anything else is a literal.)
            Kind::ColumnOrLiteral(_) | Kind::Literal(_) => Self::Literal,
            Kind::Schema {
                structs_only: false,
            } => Self::Schema,
            Kind::Schema { structs_only: true } => Self::StructSchema,
            Kind::Options => Self::Opts,
            Kind::Varargs(inner) => Self::of(inner),
        }
    }

    const fn helper(self) -> &'static str {
        match self {
            Self::Column => "_named",
            Self::Number => "_num_or_col",
            Self::Int => "_int_or_col",
            Self::Literal => "_lit",
            Self::Schema => "_schema",
            Self::StructSchema => "_struct_schema",
            Self::Opts => "_opts",
        }
    }
}

/// The parameter as `def` declares it.
pub(super) fn declaration(p: &Param) -> String {
    let (name, annotation) = (&p.name, &p.annotation);
    match (&p.kind, &p.default) {
        (Kind::Varargs(_), _) => format!("*{name}: {annotation}"),
        (_, Some(d)) => format!("{name}: {annotation} = {d}"),
        _ if p.optional => format!("{name}: {annotation} | None = None"),
        _ => format!("{name}: {annotation}"),
    }
}

/// The argument the wrapper passes for the parameter; `always` sends it even when `None`.
pub(super) fn argument(p: &Param, always: bool) -> String {
    let (name, helper) = (&p.name, Conv::of(&p.kind).helper());
    match &p.kind {
        // `*fields: str`: every value is a literal (a key name), never a column.
        Kind::Varargs(inner) if matches!(**inner, Kind::Literal(_)) => {
            format!("*[_lit(value, \"{name}\") for value in {name}]")
        }
        Kind::Varargs(_) => format!("*_cols({name})"),
        _ if !always && p.dropped_when_omitted() => {
            format!("*_opt({helper}, {name}, \"{name}\")")
        }
        _ => format!("{helper}({name}, \"{name}\")"),
    }
}

/// `head` + `args` + `tail`, laid out as `ruff format` does: on one line if it fits, else the
/// arguments on one indented line, else one per line with a trailing comma.
pub(super) fn wrap(head: &str, args: &[String], tail: &str, indent: usize) -> String {
    let joined = args.join(", ");
    let one = format!("{head}{joined}{tail}");
    if args.is_empty() || one.len() <= MAX_LINE {
        return one;
    }
    let (outer, inner) = (" ".repeat(indent), " ".repeat(indent + 4));
    if inner.len() + joined.len() <= MAX_LINE {
        return format!("{head}\n{inner}{joined}\n{outer}{tail}");
    }
    let lines: String = args.iter().map(|a| format!("{inner}{a},\n")).collect();
    format!("{head}\n{lines}{outer}{tail}")
}

fn split_digits(s: &[u8]) -> (&[u8], &[u8]) {
    s.split_at(s.iter().take_while(|c| c.is_ascii_digit()).count())
}

/// The ordering `ruff` uses for `__all__`: digit runs compare as numbers (`log2` before `log10`).
pub(super) fn natural_cmp(a: &str, b: &str) -> Ordering {
    let (mut a, mut b) = (a.as_bytes(), b.as_bytes());
    loop {
        match (a.split_first(), b.split_first()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some((x, _)), Some((y, _))) if x.is_ascii_digit() && y.is_ascii_digit() => {
                let ((na, ra), (nb, rb)) = (split_digits(a), split_digits(b));
                let order = na.len().cmp(&nb.len()).then_with(|| na.cmp(nb));
                if order != Ordering::Equal {
                    return order;
                }
                (a, b) = (ra, rb);
            }
            (Some((x, ra)), Some((y, rb))) => {
                if x != y {
                    return x.cmp(y);
                }
                (a, b) = (ra, rb);
            }
        }
    }
}

/// One wrapper: the definition, and its stub.
fn render_function(row: &Row, params: &[Param], unsupported: bool) -> (String, String) {
    let declarations: Vec<String> = params
        .iter()
        .map(|p| match list_form(row.py, p) {
            Some((annotation, _)) => declaration(&Param {
                annotation: annotation.into(),
                ..p.clone()
            }),
            None => declaration(p),
        })
        .collect();
    let head = format!("def {}(", row.py);
    let mut args: Vec<String> = params
        .iter()
        .map(|p| match list_form(row.py, p) {
            Some((_, list_argument)) => list_argument,
            None => argument(p, row.always == Some(p.name.as_str())),
        })
        .collect();
    if let Some(name) = row.random
        && let Some(at) = params.iter().position(|p| p.name == name)
    {
        let helper = Conv::of(&params[at].kind).helper();
        args[at] = format!("{helper}(_random_int() if {name} is None else {name}, \"{name}\")");
    }
    let mut prelude = String::new();
    for (name, default) in row.fill {
        let Some(at) = params.iter().position(|p| p.name == *name) else {
            continue;
        };
        let later: Vec<String> = params[at + 1..]
            .iter()
            .filter(|p| p.dropped_when_omitted())
            .map(|p| format!("{} is not None", p.name))
            .collect();
        if later.is_empty() {
            continue;
        }
        let helper = Conv::of(&params[at].kind).helper();
        // A numeric default is an int literal (`lgNomEntries` 12), any other a string.
        let value = if !default.is_empty() && default.bytes().all(|b| b.is_ascii_digit()) {
            (*default).to_owned()
        } else {
            format!("\"{default}\"")
        };
        let (given, cond) = (
            format!("(_lit({value}, \"{name}\"),)"),
            format!("{name} is None and ({})", later.join(" or ")),
        );
        let rest = format!("_opt({helper}, {name}, \"{name}\")");
        let line = format!("    _{name} = {given} if {cond} else {rest}\n");
        if line.len() <= 121 {
            prelude.push_str(&line);
        } else if 8 + given.len() + cond.len() + rest.len() + 11 <= 120 {
            prelude.push_str(&format!(
                "    _{name} = (\n        {given} if {cond} else {rest}\n    )\n"
            ));
        } else {
            prelude.push_str(&format!(
                "    _{name} = (\n        {given}\n        if {cond}\n        else {rest}\n    )\n"
            ));
        }
        args[at] = format!("*_{name}");
    }
    if row.reversed {
        args.reverse();
    }
    args.insert(0, format!("\"{}\"", row.registry));
    let mut body = String::new();
    if unsupported {
        body.push_str(&format!(
            "    \"\"\"Not supported by the engine yet: calling it raises ``UnsupportedOperationException``.\"\"\"\n    raise _unsupported(\"{}\")\n",
            row.py
        ));
        let def = format!("{}\n{body}", wrap(&head, &declarations, ") -> Column:", 0));
        let stub = wrap(&head, &declarations, ") -> Column: ...", 0);
        return (def, stub);
    }
    let doc = if row.deprecated.is_some() {
        format!(
            "Deprecated alias; calls the registry function ``{}``.",
            row.registry
        )
    } else {
        format!("Calls the registry function ``{}``.", row.registry)
    };
    body.push_str(&format!("    \"\"\"{doc}\"\"\"\n"));
    match row.check {
        Check::None => {}
        Check::AtLeast(n) => {
            let name = params.first().map_or("cols", |p| p.name.as_str());
            body.push_str(&format!("    _at_least(\"{}\", {name}, {n})\n", row.py));
        }
        Check::OneOf(param, values) => {
            let list: Vec<String> = values.iter().map(i64::to_string).collect();
            body.push_str(&format!(
                "    _one_of(\"{param}\", {param}, ({}))\n",
                list.join(", ")
            ));
        }
    }
    if let Some(message) = row.deprecated {
        body.push_str(&format!("    _deprecated(\"{message}\")\n"));
    }
    if row.py == "str_to_map" {
        // PySpark sends the default pair delimiter when only `keyValueDelim`
        // is given, so the third argument keeps its position.
        body.push_str("    if pairDelim is None and keyValueDelim is not None:\n");
        let defaulted = vec![
            format!("\"{}\"", row.registry),
            "_named(text, \"text\")".to_owned(),
            "_lit(\",\", \"pairDelim\")".to_owned(),
            "_named(keyValueDelim, \"keyValueDelim\")".to_owned(),
        ];
        body.push_str(&wrap("        return _call(", &defaulted, ")", 8));
        body.push('\n');
    }
    body.push_str(&prelude);
    body.push_str(&wrap("    return _call(", &args, ")", 4));
    body.push('\n');
    let def = format!("{}\n{body}", wrap(&head, &declarations, ") -> Column:", 0));
    let stub = wrap(&head, &declarations, ") -> Column: ...", 0);
    (def, stub)
}

/// Generates the wrappers of the functions in `registered`.
///
/// # Errors
/// Returns a message when a registered function has neither a PySpark signature nor an entry in the
/// Python exclusions (`table::EXCLUSIONS`), or when the table is malformed.
pub(crate) fn generate(registered: &BTreeSet<&str>) -> Result<Generated, String> {
    generate_with(registered, &BTreeSet::new())
}

/// As [`generate`]; the wrappers of the functions in `unsupported` (named in Spark's catalog, not
/// registered: they are in `registered` too, so they get a signature) raise the engine's
/// unsupported-feature error when called, instead of building a call the analyzer refuses.
///
/// # Errors
/// As [`generate`].
pub(crate) fn generate_with(
    registered: &BTreeSet<&str>,
    unsupported: &BTreeSet<&str>,
) -> Result<Generated, String> {
    let rows = table::rows();
    let unaccounted = unaccounted(registered, &rows, table::EXCLUSIONS, Surface::Python);
    if !unaccounted.is_empty() {
        return Err(format!(
            "registered functions without a PySpark signature: {}; add a row to \
             crates/krishiv-functions/src/surfaces/table.rs, or an exclusion with a reason to its EXCLUSIONS",
            unaccounted.join(", ")
        ));
    }
    let mut chosen: Vec<(&Row, Vec<Param>)> = Vec::new();
    // A row whose function Python excludes is for the other surfaces (the TIME functions, the generators).
    for row in rows.iter().filter(|r| {
        registered.contains(r.registry) && !excluded(table::EXCLUSIONS, r.registry, Surface::Python)
    }) {
        let params = parse_params(row.params).map_err(|e| format!("{}: {e}", row.py))?;
        chosen.push((row, params));
    }
    chosen.sort_by(|(a, _), (b, _)| natural_cmp(a.py, b.py));
    if let Some(w) = chosen.windows(2).find(|w| w[0].0.py == w[1].0.py) {
        return Err(format!("`{}` is in the table twice", w[0].0.py));
    }
    let names: Vec<String> = chosen.iter().map(|(r, _)| r.py.to_owned()).collect();
    let (defs, stubs): (Vec<String>, Vec<String>) = chosen
        .iter()
        .map(|(row, params)| render_function(row, params, unsupported.contains(row.registry)))
        .unzip();
    let body = defs.join("\n\n");
    let imports: String = HELPERS
        .iter()
        .filter(|h| body.contains(*h))
        .map(|h| format!("    {h},\n"))
        .collect();
    let all: String = names.iter().map(|n| format!("    \"{n}\",\n")).collect();
    // The names whose wrapper raises the unsupported-feature error (the tests read this list).
    let unsupported_names: String = chosen
        .iter()
        .filter(|(r, _)| unsupported.contains(r.registry))
        .map(|(r, _)| format!("    \"{}\",\n", r.py))
        .collect();
    // `Any` (a literal of any type, as `lag`'s default) needs its import.
    let typing = if body.contains(": Any") {
        "from typing import Any\n\n"
    } else {
        ""
    };
    let named: Vec<&str> = ["DataType", "StructType"]
        .into_iter()
        .filter(|t| body.contains(&format!(": {t} | Column")))
        .collect();
    let types = if named.is_empty() {
        String::new()
    } else {
        format!("from krishiv.sql.types import {}\n", named.join(", "))
    };
    let marker = format!(
        "# @generated by `{}`; do not edit.",
        super::REGENERATE_COMMAND
    );
    let py = format!(
        "# SPDX-License-Identifier: Apache-2.0\n{marker}\n\
         \"\"\"The registered functions under their ``pyspark.sql.functions`` names and signatures.\n\n\
         Each wrapper calls the registry function by name; the registry resolves it when the query is analyzed.\n\
         \"\"\"\n\n\
         from __future__ import annotations\n\n{typing}\
         from krishiv.sql._function_support import (\n    ColumnOrName,\n{imports})\n\
         from krishiv.sql.column import Column\n{types}\n\
         __all__ = [\n{all}]\n\n\
         _ENGINE_UNSUPPORTED = (\n{unsupported_names})\n\n\n{body}"
    );
    let pyi = format!(
        "# SPDX-License-Identifier: Apache-2.0\n{marker}\n\
         {typing}from krishiv.sql._function_support import ColumnOrName\n\
         from krishiv.sql.column import Column\n{types}\n\
         __all__ = [\n{all}]\n\n_ENGINE_UNSUPPORTED: tuple[str, ...]\n\n{}\n",
        stubs.join("\n")
    );
    Ok(Generated { py, pyi, names })
}

/// The hand-written wrappers in `source` (`functions.py`) whose body only raises `not_implemented`: the stubs.
/// Each is `(python name, registry name)`; the registry name is the table row's, else the python name.
pub(crate) fn hand_written_stubs(source: &str) -> Vec<(String, String)> {
    let rows = table::rows();
    let mut out = Vec::new();
    let mut current: Option<&str> = None;
    for line in source.lines() {
        if let Some(rest) = line.strip_prefix("def ") {
            current = rest.split('(').next();
        } else if line.trim_start().starts_with("raise not_implemented(")
            && let Some(name) = current.take()
        {
            let registry = rows
                .iter()
                .find(|r| r.py == name)
                .map_or(name, |r| r.registry);
            out.push((name.to_owned(), registry.to_owned()));
        }
    }
    out
}

/// The stubs of `source` whose registry function is now implemented (in `implemented`): each should be a
/// generated wrapper or a real hand-written one. The list is the input of the Python function work (IE-3a).
pub(crate) fn stubs_now_supported(source: &str, implemented: &BTreeSet<&str>) -> Vec<String> {
    hand_written_stubs(source)
        .into_iter()
        .filter(|(_, registry)| implemented.contains(registry.as_str()))
        .map(|(py, _)| py)
        .collect()
}

/// Generates the wrappers of every function the registry implements.
///
/// # Errors
/// As [`generate`].
pub(crate) fn generate_for_registry() -> Result<Generated, String> {
    let (names, unsupported) = super::registry_names();
    generate_with(&names, &unsupported)
}

/// The generated files under `root` (the workspace root) that differ from the registry's output.
///
/// # Errors
/// As [`generate`].
pub(crate) fn out_of_date(root: &Path) -> Result<Vec<&'static str>, String> {
    let generated = generate_for_registry()?;
    Ok([(PY_PATH, generated.py), (PYI_PATH, generated.pyi)]
        .into_iter()
        .filter(|(path, text)| {
            std::fs::read_to_string(root.join(path)).ok().as_deref() != Some(text)
        })
        .map(|(path, _)| path)
        .collect())
}
