// SPDX-License-Identifier: Apache-2.0
//! The Rust back end: `crates/krishiv-session/src/functions/generated/` (ADR 0063, design D3).
//!
//! A builder exists for every row whose PySpark name is snake case and not deprecated (a camelCase
//! PySpark alias names a snake function that is generated; a deprecated alias is not shipped in a new
//! API), whose function the registry implements (a catalog-only function gets no builder: a call through
//! `call_function` raises the same error), and that no Rust [`Exclusion`](super::Exclusion) names. A
//! builder only names the registry function and places the arguments as PySpark's Connect client
//! sends them; the analyzer resolves, checks and casts, as it does for SQL. PySpark's client-side
//! checks (`greatest` with one column, `sha2`'s bit count) are therefore the analyzer's errors here.
//!
//! Types (design D3): a column is `Column` (a `&str` is never silently a column); a literal-only
//! parameter is its Rust type (`i64`, `&str`, `bool`); `Column | int`, `Column | float` and
//! `bool | Column` take `impl IntOrColumn` / `impl NumberOrColumn` / `impl BoolOrColumn`; an optional
//! parameter is a concrete `Option<Column>` or `Option<T>`; variadic columns are
//! `impl IntoIterator<Item = Column>`; options are `&[(&str, &str)]`. An integer becomes INT when it
//! fits and BIGINT otherwise, as PySpark's `lit` does.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use super::{Kind, Param, Row, Surface, Ty, excluded, parse_params, table, unaccounted};

/// The generated module directory, relative to the workspace root.
pub(crate) const RUST_DIR: &str = "crates/krishiv-session/src/functions/generated";

/// Spark's function docs (for each name's doc group).
const DOCS: &str = include_str!("../../vendored/spark-function-docs.jsonl");

/// Rust's strict and reserved keywords (2024 edition): a name or parameter that is one gets a trailing `_`.
const KEYWORDS: &[&str] = &[
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "static", "struct", "super", "trait", "true", "try", "type", "typeof",
    "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

/// The output files, by module, with the Spark doc groups each takes (the rest goes to `misc`).
pub(super) const MODULES: &[(&str, &str, &[&str])] = &[
    (
        "aggregate",
        "aggregate, sketch and window functions",
        &["agg_funcs", "sketch_funcs", "window_funcs"],
    ),
    (
        "collection",
        "array, map, struct, lambda and generator functions",
        &[
            "array_funcs",
            "collection_funcs",
            "map_funcs",
            "struct_funcs",
            "lambda_funcs",
            "generator_funcs",
        ],
    ),
    (
        "datetime",
        "date, time and timestamp functions",
        &["datetime_funcs"],
    ),
    (
        "math",
        "math and bitwise functions",
        &["math_funcs", "bitwise_funcs"],
    ),
    (
        "string",
        "string and URL functions",
        &["string_funcs", "url_funcs"],
    ),
    (
        "formats",
        "conversion, CSV, JSON, XML and VARIANT functions",
        &[
            "conversion_funcs",
            "csv_funcs",
            "json_funcs",
            "xml_funcs",
            "variant_funcs",
        ],
    ),
    (
        "misc",
        "conditional, predicate, hash and other functions",
        &[],
    ),
];

/// The generated files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Generated {
    /// `(path relative to the workspace root, text)`, `mod.rs` first.
    pub files: Vec<(String, String)>,
    /// The builder names, sorted.
    pub names: Vec<String>,
}

/// The module of the registry function `name`.
pub(super) fn module_of(groups: &BTreeMap<&str, &str>, name: &str) -> &'static str {
    let group = groups.get(name).copied().unwrap_or("");
    MODULES
        .iter()
        .find(|(_, _, gs)| gs.contains(&group))
        .map_or("misc", |(m, _, _)| m)
}

/// `name` -> documentation group: Spark's from `spark-function-docs.jsonl`, and Krishiv's own.
pub(super) fn doc_groups() -> BTreeMap<&'static str, &'static str> {
    fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
        let tag = format!("\"{key}\": \"");
        let start = line.find(&tag)? + tag.len();
        let len = line.get(start..)?.find('"')?;
        line.get(start..start + len)
    }
    DOCS.lines()
        .filter_map(|l| Some((field(l, "name")?, field(l, "group")?)))
        .chain(
            crate::registry::krishiv_function_docs()
                .iter()
                .map(|d| (d.name, d.group)),
        )
        .collect()
}

/// Whether the PySpark name is generated for Rust at all (snake case, not deprecated).
pub(super) fn is_rust_row(row: &Row) -> bool {
    row.deprecated.is_none() && !row.py.bytes().any(|b| b.is_ascii_uppercase())
}

/// The Rust name of a PySpark function name: itself, or the table's rename of a keyword.
pub(super) fn function_name(py: &str) -> Result<String, String> {
    if let Some((_, renamed)) = table::RUST_RENAMES.iter().find(|(n, _)| *n == py) {
        return Ok((*renamed).to_owned());
    }
    if KEYWORDS.contains(&py) {
        return Err(format!(
            "`{py}` is a Rust keyword: list its name in table::RUST_RENAMES"
        ));
    }
    Ok(py.to_owned())
}

/// The Rust name of a parameter: snake case, and a keyword gets a trailing `_`.
pub(super) fn param_name(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    // A keyword, or a name the body uses itself.
    if KEYWORDS.contains(&out.as_str()) || ["call_args", "support", "value"].contains(&out.as_str())
    {
        out.push('_');
    }
    out
}

/// How a value of a parameter's kind becomes a `Column` in the body (`{}` is the value).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Conv {
    /// Already a `Column`.
    Column,
    /// `impl IntOrColumn` / `impl NumberOrColumn` / `impl BoolOrColumn`: `.into_column()`.
    Trait(&'static str),
    /// An `i64`: INT when it fits, else BIGINT.
    Int,
    /// A `&str` or `bool`: `lit`.
    Lit,
    /// `&[(&str, &str)]`: a map literal.
    Options,
}

impl Conv {
    fn of(kind: &Kind) -> Result<Self, String> {
        Ok(match kind {
            Kind::Column
            | Kind::ColumnOrName
            | Kind::ColumnOrLiteral(Ty::Str | Ty::Any)
            | Kind::Schema { .. }
            | Kind::Literal(Ty::Any) => Self::Column,
            Kind::ColumnOrNameOrLiteral(Ty::Int) | Kind::ColumnOrLiteral(Ty::Int) => {
                Self::Trait("IntOrColumn")
            }
            Kind::ColumnOrNameOrLiteral(Ty::Float) | Kind::ColumnOrLiteral(Ty::Float) => {
                Self::Trait("NumberOrColumn")
            }
            Kind::ColumnOrLiteral(Ty::Bool) => Self::Trait("BoolOrColumn"),
            Kind::Literal(Ty::Int) => Self::Int,
            Kind::Literal(Ty::Str | Ty::Bool) => Self::Lit,
            Kind::Options => Self::Options,
            other => return Err(format!("no Rust form for {other:?}")),
        })
    }

    /// The parameter type when required.
    fn required_type(self, kind: &Kind) -> String {
        match self {
            Self::Column => "Column".to_owned(),
            Self::Trait(t) => format!("impl {t}"),
            Self::Int => "i64".to_owned(),
            Self::Lit if *kind == Kind::Literal(Ty::Bool) => "bool".to_owned(),
            Self::Lit => "&str".to_owned(),
            Self::Options => "&[(&str, &str)]".to_owned(),
        }
    }

    /// The parameter type when optional: concrete, never `Option<impl ..>` (design D3).
    fn optional_type(self, kind: &Kind) -> String {
        match self {
            Self::Trait(_) => "Option<Column>".to_owned(),
            _ => format!("Option<{}>", self.required_type(kind)),
        }
    }

    /// The value `v` as a `Column`; `optional` means `v` came out of an `Option` (a `Column` then).
    fn convert(self, v: &str, optional: bool) -> String {
        match self {
            Self::Column => v.to_owned(),
            Self::Trait(_) if optional => v.to_owned(),
            Self::Trait(_) => format!("{v}.into_column()"),
            Self::Int => format!("support::int_lit({v})"),
            Self::Lit => format!("support::lit({v})"),
            Self::Options => format!("support::options({v})"),
        }
    }
}

/// A PySpark default (`1`, `-1`, `False`, `"x"`) as a `Column` expression.
pub(super) fn default_column(default: &str) -> Result<String, String> {
    Ok(match default {
        "True" => "support::lit(true)".to_owned(),
        "False" => "support::lit(false)".to_owned(),
        d if d.parse::<i64>().is_ok() => format!("support::int_lit({d})"),
        d if d.len() >= 2 && d.starts_with('"') && d.ends_with('"') => format!("support::lit({d})"),
        d => return Err(format!("no Rust form for the default `{d}`")),
    })
}

/// A table `fill` value as a `Column` expression (a number is an int literal, else a string).
fn fill_column(value: &str) -> String {
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        format!("support::int_lit({value})")
    } else {
        format!("support::lit({value:?})")
    }
}

/// The dispatcher arm of a builder (test-only, `generated/dispatch.rs`): the builder called with the
/// arguments of a seed call, read from `a` (`functions::conformance::Args`) in the builder's order.
pub(super) fn dispatch_arm(name: &str, params: &[Param]) -> Result<String, String> {
    let mut args = Vec::new();
    for (at, p) in params.iter().enumerate() {
        let later = params[at + 1..].iter().filter(|q| !q.optional).count();
        let arg = match &p.kind {
            Kind::Varargs(inner) if **inner == Kind::Literal(Ty::Str) => {
                "&a.rest_strings()?.iter().map(String::as_str).collect::<Vec<_>>()".to_owned()
            }
            Kind::Varargs(_) => "a.rest_columns()".to_owned(),
            kind => {
                let (one, opt) = match Conv::of(kind)? {
                    Conv::Column => ("a.column()?", format!("a.opt_column({later})")),
                    // A required `impl ..OrColumn` takes the seed's literal as its Rust value (`i64`, `f64`,
                    // `bool`) when it is one, so those paths are compared with SQL too; optional ones are
                    // `Option<Column>`.
                    Conv::Trait(_) => ("a.typed()?", format!("a.opt_column({later})")),
                    Conv::Int => ("a.int()?", format!("a.opt_int({later})?")),
                    Conv::Lit if *kind == Kind::Literal(Ty::Bool) => {
                        ("a.boolean()?", format!("a.opt_boolean({later})?"))
                    }
                    Conv::Lit => ("&a.string()?", format!("a.opt_string({later})?.as_deref()")),
                    // A seed's options are a `map(..)` call, whose output name differs from the map literal
                    // the builder sends: an optional one is left out (the seed is then an arity skip).
                    Conv::Options if p.optional => ("", "None".to_owned()),
                    Conv::Options => {
                        return Err(format!(
                            "`{}`: a required options parameter has no dispatcher form",
                            p.name
                        ));
                    }
                };
                if p.optional { opt } else { one.to_owned() }
            }
        };
        args.push(arg);
    }
    Ok(format!("{name:?} => {name}({}),", args.join(", ")))
}

/// One builder: its name and its text.
pub(super) fn render(row: &Row, params: &[Param]) -> Result<(String, String), String> {
    let name = function_name(row.py)?;
    let mut decls = Vec::new();
    let mut body = String::new();
    let fill: Vec<(&str, &str)> = if row.py == "str_to_map" {
        // PySpark sends the default pair delimiter when only `keyValueDelim` is given.
        vec![("pairDelim", ",")]
    } else {
        row.fill.to_vec()
    };
    let n = params.len();
    for (at, p) in params.iter().enumerate() {
        let v = param_name(&p.name);
        if let Kind::Varargs(inner) = &p.kind {
            if at + 1 != n {
                return Err(format!(
                    "{}: `*{}` is not the last parameter",
                    row.py, p.name
                ));
            }
            match **inner {
                Kind::Literal(Ty::Str) => {
                    decls.push(format!("{v}: &[&str]"));
                    let _ = writeln!(
                        body,
                        "call_args.extend({v}.iter().map(|value| support::lit(*value)));"
                    );
                }
                _ => {
                    decls.push(format!("{v}: impl IntoIterator<Item = Column>"));
                    let _ = writeln!(body, "call_args.extend({v});");
                }
            }
            continue;
        }
        let conv = Conv::of(&p.kind).map_err(|e| format!("{}: {}: {e}", row.py, p.name))?;
        if !p.optional {
            decls.push(format!("{v}: {}", conv.required_type(&p.kind)));
            let _ = writeln!(body, "call_args.push({});", conv.convert(&v, false));
            continue;
        }
        decls.push(format!("{v}: {}", conv.optional_type(&p.kind)));
        let given = conv.convert("value", true);
        let absent = if row.zeros {
            Some("support::int_lit(0)".to_owned())
        } else if row.random == Some(p.name.as_str()) {
            Some("support::random_seed()".to_owned())
        } else if row.always == Some(p.name.as_str()) {
            Some("support::lit_null()".to_owned())
        } else if let Some(d) = &p.default {
            Some(default_column(d).map_err(|e| format!("{}: {}: {e}", row.py, p.name))?)
        } else {
            None
        };
        if let Some(absent) = absent {
            let _ = writeln!(
                body,
                "call_args.push(match {v} {{ Some(value) => {given}, None => {absent} }});"
            );
            continue;
        }
        let filled = fill.iter().find(|(f, _)| *f == p.name).map(|(_, d)| *d);
        let later: Vec<String> = params[at + 1..]
            .iter()
            .filter(|q| q.dropped_when_omitted() && !matches!(q.kind, Kind::Varargs(_)))
            .map(|q| format!("{}.is_some()", param_name(&q.name)))
            .collect();
        match filled {
            Some(d) if !later.is_empty() => {
                let _ = writeln!(
                    body,
                    "if let Some(value) = {v} {{ call_args.push({given}); }} else if {} {{ call_args.push({}); }}",
                    later.join(" || "),
                    fill_column(d)
                );
            }
            // Left out while a later optional is given, the later one would take its position.
            None if !later.is_empty() => {
                return Err(format!(
                    "{}: `{}` is left out when omitted but a later optional is not: add a `.filled(..)` \
                     value (what PySpark sends in its place)",
                    row.py, p.name
                ));
            }
            _ => {
                let _ = writeln!(
                    body,
                    "if let Some(value) = {v} {{ call_args.push({given}); }}"
                );
            }
        }
    }
    if row.reversed {
        body.push_str("call_args.reverse();\n");
    }
    // The unconditional pushes at the start become the `vec![..]` (clippy's `vec_init_then_push`).
    let mut leading = Vec::new();
    let mut rest = String::new();
    for line in body.lines() {
        match line
            .strip_prefix("call_args.push(")
            .and_then(|l| l.strip_suffix(");"))
        {
            Some(arg) if rest.is_empty() => leading.push(arg.to_owned()),
            _ => {
                rest.push_str(line);
                rest.push('\n');
            }
        }
    }
    let initial = format!("vec![{}]", leading.join(", "));
    let only_extend = rest
        .strip_prefix("call_args.extend(")
        .and_then(|r| r.strip_suffix(");\n"))
        .filter(|e| {
            leading.is_empty() && e.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        });
    let (args_decl, body, args) = if let Some(values) = only_extend {
        (
            String::new(),
            String::new(),
            format!("{values}.into_iter().collect()"),
        )
    } else if rest.is_empty() {
        (String::new(), String::new(), initial)
    } else {
        (
            format!("let mut call_args = {initial};\n"),
            rest,
            "call_args".to_owned(),
        )
    };
    let doc = if row.py == row.registry {
        format!(
            "/// Spark's `{}` (`docs/reference/sql/functions/{}.md`).",
            row.registry, row.registry
        )
    } else {
        format!(
            "/// Spark's `{}`, under PySpark's name `{}` (`docs/reference/sql/functions/{}.md`).",
            row.registry, row.py, row.registry
        )
    };
    let text = format!(
        "{doc}\n#[must_use]\npub fn {name}({}) -> Column {{\n{args_decl}{body}support::call({:?}, {args})\n}}\n",
        decls.join(", "),
        row.registry
    );
    Ok((name, text))
}

/// The rows Rust generates a builder for, of the registered (and implemented) functions.
fn rust_rows<'r>(
    rows: &'r [Row],
    registered: &BTreeSet<&str>,
    unsupported: &BTreeSet<&str>,
) -> Vec<&'r Row> {
    rows.iter()
        .filter(|r| {
            is_rust_row(r)
                && registered.contains(r.registry)
                && !unsupported.contains(r.registry)
                && !excluded(table::EXCLUSIONS, r.registry, Surface::Rust)
        })
        .collect()
}

/// Generates the builders of the functions in `registered`, but none for those in `unsupported`.
///
/// # Errors
/// A message when a registered function has neither a Rust-generated row nor a Rust exclusion, when a
/// name is an unlisted keyword, or when a row has no Rust form.
pub(crate) fn generate_with(
    registered: &BTreeSet<&str>,
    unsupported: &BTreeSet<&str>,
) -> Result<Generated, String> {
    let rows = table::rows();
    let covering: Vec<Row> = rows.iter().filter(|r| is_rust_row(r)).cloned().collect();
    let missing = unaccounted(registered, &covering, table::EXCLUSIONS, Surface::Rust);
    if !missing.is_empty() {
        return Err(format!(
            "registered functions without a Rust builder: {}; add a snake-case row to \
             crates/krishiv-functions/src/surfaces/table.rs, or a Rust exclusion with a reason",
            missing.join(", ")
        ));
    }
    let groups = doc_groups();
    let mut by_module: BTreeMap<&str, Vec<(String, String)>> = BTreeMap::new();
    let mut names = Vec::new();
    let mut arms = Vec::new();
    let mut builders = Vec::new();
    for row in rust_rows(&rows, registered, unsupported) {
        let params = parse_params(row.params).map_err(|e| format!("{}: {e}", row.py))?;
        let (name, text) = render(row, &params)?;
        if table::RUST_HAND_WRITTEN.contains(&name.as_str()) {
            // Its signature shipped before the generator (design D4): the hand-written builder stays.
            continue;
        }
        arms.push((
            name.clone(),
            dispatch_arm(&name, &params).map_err(|e| format!("{}: {e}", row.py))?,
        ));
        builders.push(format!(
            "({name:?}, {:?}, {}, {}),",
            row.registry, row.reversed, row.zeros
        ));
        names.push(name.clone());
        by_module
            .entry(module_of(&groups, row.registry))
            .or_default()
            .push((name, text));
    }
    names.sort();
    if let Some(w) = names.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("`{}` is generated twice", w[0]));
    }
    let marker = format!(
        "// @generated by `{}`; do not edit.",
        super::REGENERATE_COMMAND
    );
    let mut files = Vec::new();
    let mut root = format!(
        "// SPDX-License-Identifier: Apache-2.0\n{marker}\n\
         //! The generated builders: one per registry function `pyspark.sql.functions` also has, under\n\
         //! PySpark's snake-case name (ADR 0063). Each builds an unresolved call that the analyzer\n\
         //! resolves as it resolves SQL.\n\n"
    );
    for (module, about, _) in MODULES {
        let Some(builders) = by_module.get_mut(module) else {
            continue;
        };
        builders.sort_by(|a, b| a.0.cmp(&b.0));
        let _ = writeln!(root, "mod {module};");
        let body: String = builders
            .iter()
            .map(|(_, t)| t.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let traits: Vec<&str> = ["BoolOrColumn", "IntOrColumn", "NumberOrColumn"]
            .into_iter()
            .filter(|t| body.contains(&format!("impl {t}")))
            .collect();
        let mut uses = String::from("use crate::Column;\nuse crate::functions::args as support;\n");
        if !traits.is_empty() {
            let _ = writeln!(
                uses,
                "use crate::functions::args::{{{}}};",
                traits.join(", ")
            );
        }
        let text = format!(
            "// SPDX-License-Identifier: Apache-2.0\n{marker}\n//! The generated builders of the {about}.\n\n{uses}\n{body}"
        );
        files.push((format!("{RUST_DIR}/{module}.rs"), text));
    }
    let _ = writeln!(root, "#[cfg(test)]\npub(crate) mod dispatch;");
    root.push('\n');
    for (module, _, _) in MODULES {
        if by_module.contains_key(module) {
            let _ = writeln!(root, "pub use {module}::*;");
        }
    }
    files.insert(0, (format!("{RUST_DIR}/mod.rs"), root));
    arms.sort();
    builders.sort();
    let arms: String = arms.iter().map(|(_, arm)| format!("{arm}\n")).collect();
    let builders: String = builders.iter().map(|b| format!("{b}\n")).collect();
    files.push((
        format!("{RUST_DIR}/dispatch.rs"),
        format!(
            "// SPDX-License-Identifier: Apache-2.0\n{marker}\n\
             //! Test-only: every generated builder called by name with a seed call's arguments (design D6;\n\
             //! the runner is `functions/conformance.rs`).\n\n\
             use crate::Column;\nuse crate::functions::conformance::{{Args, Skip}};\nuse crate::functions::*;\n\n\
             /// `(builder, registry function, reversed, zero-filled)` of every generated builder.\n\
             pub(crate) const BUILDERS: &[(&str, &str, bool, bool)] = &[\n{builders}];\n\n\
             /// The builder `name` called with the arguments in `a`, in the builder's order.\n\
             pub(crate) fn build(name: &str, a: &mut Args) -> Result<Column, Skip> {{\n\
             Ok(match name {{\n{arms}_ => return Err(Skip::NoBuilder),\n}})\n}}\n"
        ),
    ));
    let files = files
        .into_iter()
        .map(|(path, text)| Ok((path, rustfmt(&text)?)))
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Generated { files, names })
}

/// `text` as `rustfmt` (the pinned toolchain's, with the workspace's edition) lays it out.
fn rustfmt(text: &str) -> Result<String, String> {
    use std::io::Write as _;
    use std::process::{Command, Stdio};
    let mut child = Command::new("rustfmt")
        .args(["--edition", "2024", "--emit", "stdout", "--quiet"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("rustfmt: {e}"))?;
    child
        .stdin
        .take()
        .ok_or("rustfmt: no stdin")?
        .write_all(text.as_bytes())
        .map_err(|e| format!("rustfmt: {e}"))?;
    let out = child
        .wait_with_output()
        .map_err(|e| format!("rustfmt: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "rustfmt refused the generated code: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    String::from_utf8(out.stdout).map_err(|e| format!("rustfmt: {e}"))
}

/// Generates the builders of every function the registry implements.
///
/// # Errors
/// As [`generate_with`].
pub(crate) fn generate_for_registry() -> Result<Generated, String> {
    let (names, unsupported) = super::registry_names();
    generate_with(&names, &unsupported)
}

/// The generated files under `root` that differ from the registry's output, and the stale files in
/// the directory that the generator no longer writes.
///
/// # Errors
/// As [`generate_with`].
pub(crate) fn out_of_date(root: &Path) -> Result<Vec<String>, String> {
    let generated = generate_for_registry()?;
    let mut stale: Vec<String> = generated
        .files
        .iter()
        .filter(|(path, text)| {
            std::fs::read_to_string(root.join(path)).ok().as_deref() != Some(text.as_str())
        })
        .map(|(path, _)| path.clone())
        .collect();
    let written: BTreeSet<&str> = generated.files.iter().map(|(p, _)| p.as_str()).collect();
    if let Ok(entries) = std::fs::read_dir(root.join(RUST_DIR)) {
        for entry in entries.flatten() {
            let path = format!("{RUST_DIR}/{}", entry.file_name().to_string_lossy());
            if !written.contains(path.as_str()) {
                stale.push(path);
            }
        }
    }
    Ok(stale)
}

/// Writes the generated files under `root`, removing files of the directory it no longer writes.
///
/// # Errors
/// As [`generate_with`], or an I/O failure.
pub(crate) fn write(root: &Path) -> Result<(), String> {
    let generated = generate_for_registry()?;
    let dir = root.join(RUST_DIR);
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let written: BTreeSet<&str> = generated.files.iter().map(|(p, _)| p.as_str()).collect();
    for entry in std::fs::read_dir(&dir)
        .map_err(|e| e.to_string())?
        .flatten()
    {
        let path = format!("{RUST_DIR}/{}", entry.file_name().to_string_lossy());
        if !written.contains(path.as_str()) {
            // Everything in the directory is generated: a stray file or directory goes.
            let gone = if entry.path().is_dir() {
                std::fs::remove_dir_all(entry.path())
            } else {
                std::fs::remove_file(entry.path())
            };
            gone.map_err(|e| format!("{path}: {e}"))?;
        }
    }
    for (path, text) in &generated.files {
        std::fs::write(root.join(path), text).map_err(|e| e.to_string())?;
    }
    Ok(())
}
