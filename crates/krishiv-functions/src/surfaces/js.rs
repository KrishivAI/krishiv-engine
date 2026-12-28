// SPDX-License-Identifier: Apache-2.0
//! The JS/TS back end: `js/src/functions/generated/<module>.ts` (ADR 0063, design D1a and D3).
//!
//! The rows are the Rust back end's (snake case, not deprecated, implemented, not excluded). A builder is
//! the camelCase of the PySpark name and renders `<registry name>(<args>)` as SQL text; the arguments are
//! rendered by the hand-written `js/src/functions/support.ts`, from each parameter's declared kind. A
//! string is a column name only where the parameter is `ColumnOrName`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use super::rust::{MODULES, doc_groups, is_rust_row, module_of};
use super::{Kind, Param, Row, Surface, Ty, excluded, parse_params, table, unaccounted};

/// The generated module directory, relative to the workspace root; `generated.ts` next to it re-exports it.
pub(crate) const JS_DIR: &str = "js/src/functions/generated";

/// Words that cannot name a function or a parameter of an ES module, and the names a body uses
/// itself: each gets a trailing `_`.
const RESERVED: &[&str] = &[
    "arguments",
    "await",
    "break",
    "case",
    "catch",
    "class",
    "const",
    "continue",
    "debugger",
    "default",
    "delete",
    "do",
    "else",
    "enum",
    "eval",
    "export",
    "extends",
    "false",
    "finally",
    "for",
    "function",
    "if",
    "implements",
    "import",
    "in",
    "instanceof",
    "interface",
    "let",
    "new",
    "null",
    "package",
    "private",
    "protected",
    "public",
    "return",
    "static",
    "super",
    "switch",
    "this",
    "throw",
    "true",
    "try",
    "typeof",
    "var",
    "void",
    "while",
    "with",
    "yield",
    "s",
    "callArgs",
];

/// Builders `js/src/dataframe.ts` writes by hand, whose signatures shipped before the generator
/// (design D4).
const HAND_WRITTEN: &[&str] = &["avg", "count", "max", "min", "sum"];

/// Registry functions `js/src/functions/lambda.ts` writes by hand: the higher-order functions take an
/// arrow function, which the generator has no parameter kind for, and `stack`, `log` and
/// `unix_timestamp` have forms a signature row cannot say (the same cases Python writes by hand).
pub(super) const HAND_WRITTEN_REGISTRY: &[&str] = &[
    "aggregate",
    "array_sort",
    "exists",
    "filter",
    "forall",
    "log",
    "map_filter",
    "map_zip_with",
    "reduce",
    "stack",
    "transform",
    "transform_keys",
    "transform_values",
    "unix_timestamp",
    "zip_with",
];

/// The exported name of a PySpark snake-case name.
pub(super) fn function_name(py: &str) -> String {
    let mut out = String::new();
    let mut upper = false;
    for c in py.chars() {
        if c == '_' && !out.is_empty() {
            upper = true;
        } else if upper {
            out.push(c.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(c);
        }
    }
    escaped(out)
}

fn escaped(mut name: String) -> String {
    if RESERVED.contains(&name.as_str()) {
        name.push('_');
    }
    name
}

/// The TypeScript type of a parameter of `kind`, and the `support.ts` function that makes it a `Column`.
fn conv(kind: &Kind) -> Result<(&'static str, &'static str), String> {
    Ok(match kind {
        Kind::Column => ("Column", "s.column"),
        Kind::ColumnOrName => ("ColumnOrName", "s.name"),
        Kind::ColumnOrNameOrLiteral(Ty::Int) => ("ColumnOrName | number | bigint", "s.nameOrInt"),
        Kind::ColumnOrNameOrLiteral(Ty::Float) => ("ColumnOrName | number", "s.nameOrDouble"),
        Kind::ColumnOrLiteral(Ty::Int) => ("Column | number | bigint", "s.int"),
        Kind::ColumnOrLiteral(Ty::Float) => ("Column | number", "s.double"),
        Kind::ColumnOrLiteral(Ty::Bool) => ("Column | boolean", "s.lit"),
        Kind::ColumnOrLiteral(Ty::Str) | Kind::Schema { .. } => ("Column | string", "s.lit"),
        Kind::ColumnOrLiteral(Ty::Any) | Kind::Literal(Ty::Any) => ("Operand", "s.lit"),
        Kind::Literal(Ty::Int) => ("number | bigint", "s.int"),
        Kind::Literal(Ty::Str) => ("string", "s.lit"),
        Kind::Literal(Ty::Bool) => ("boolean", "s.lit"),
        Kind::Options => ("Record<string, string>", "s.options"),
        other => return Err(format!("no JS form for {other:?}")),
    })
}

/// A PySpark default (`1`, `-1`, `False`, `"x"`) as a `Column` expression.
fn default_column(default: &str) -> Result<String, String> {
    Ok(match default {
        "True" => "s.lit(true)".to_owned(),
        "False" => "s.lit(false)".to_owned(),
        d if d.parse::<i64>().is_ok() => format!("s.int({d})"),
        d if d.len() >= 2 && d.starts_with('"') && d.ends_with('"') => format!("s.lit({d})"),
        d => return Err(format!("no JS form for the default `{d}`")),
    })
}

/// One builder: its name and its text.
pub(super) fn render(row: &Row, params: &[Param]) -> Result<(String, String), String> {
    let name = function_name(row.py);
    let fill: Vec<(&str, &str)> = if row.py == "str_to_map" {
        // PySpark sends the default pair delimiter when only `keyValueDelim` is given.
        vec![("pairDelim", ",")]
    } else {
        row.fill.to_vec()
    };
    let mut decls = Vec::new();
    let mut body = String::new();
    for (at, p) in params.iter().enumerate() {
        let v = escaped(p.name.clone());
        if let Kind::Varargs(inner) = &p.kind {
            if at + 1 != params.len() {
                return Err(format!(
                    "{}: `*{}` is not the last parameter",
                    row.py, p.name
                ));
            }
            let (ty, f) = conv(inner).map_err(|e| format!("{}: {}: {e}", row.py, p.name))?;
            let ty = if ty.contains('|') {
                format!("({ty})")
            } else {
                ty.to_owned()
            };
            decls.push(format!("...{v}: {ty}[]"));
            let _ = writeln!(body, "  callArgs.push(...{v}.map((x) => {f}(x)));");
            continue;
        }
        let (ty, f) = conv(&p.kind).map_err(|e| format!("{}: {}: {e}", row.py, p.name))?;
        let given = format!("{f}({v})");
        if !p.optional {
            decls.push(format!("{v}: {ty}"));
            let _ = writeln!(body, "  callArgs.push({given});");
            continue;
        }
        // TypeScript has no `?` before a required parameter: there the argument is passed as `undefined`.
        let required_later = params[at + 1..]
            .iter()
            .any(|q| !q.optional && !matches!(q.kind, Kind::Varargs(_)));
        decls.push(if required_later {
            format!("{v}: {ty} | undefined")
        } else {
            format!("{v}?: {ty}")
        });
        let absent = if row.zeros {
            Some("s.int(0)".to_owned())
        } else if row.random == Some(p.name.as_str()) {
            Some("s.randomSeed()".to_owned())
        } else if row.always == Some(p.name.as_str()) {
            Some("s.lit(null)".to_owned())
        } else if let Some(d) = &p.default {
            Some(default_column(d).map_err(|e| format!("{}: {}: {e}", row.py, p.name))?)
        } else {
            None
        };
        if let Some(absent) = absent {
            let _ = writeln!(
                body,
                "  callArgs.push({v} === undefined ? {absent} : {given});"
            );
            continue;
        }
        let later: Vec<String> = params[at + 1..]
            .iter()
            .filter(|q| q.dropped_when_omitted() && !matches!(q.kind, Kind::Varargs(_)))
            .map(|q| format!("{} !== undefined", escaped(q.name.clone())))
            .collect();
        let filled = fill.iter().find(|(f, _)| *f == p.name).map(|(_, d)| *d);
        match filled {
            Some(d) if !later.is_empty() => {
                let fill_value = if !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()) {
                    format!("s.int({d})")
                } else {
                    format!("s.lit({d:?})")
                };
                let _ = writeln!(
                    body,
                    "  if ({v} !== undefined) callArgs.push({given});\n  else if ({}) callArgs.push({fill_value});",
                    later.join(" || ")
                );
            }
            None if !later.is_empty() => {
                return Err(format!(
                    "{}: `{}` is left out when omitted but a later optional is not: add a `.filled(..)` value",
                    row.py, p.name
                ));
            }
            _ => {
                let _ = writeln!(body, "  if ({v} !== undefined) callArgs.push({given});");
            }
        }
    }
    if row.reversed {
        body.push_str("  callArgs.reverse();\n");
    }
    let doc = if row.py == row.registry {
        format!("/** Spark's `{}`. */", row.registry)
    } else {
        format!("/** Spark's `{}`, PySpark's `{}`. */", row.registry, row.py)
    };
    let text = format!(
        "{doc}\nexport function {name}({}): Column {{\n  const callArgs: Column[] = [];\n{body}  return s.call({:?}, callArgs);\n}}\n",
        decls.join(", "),
        row.registry
    );
    Ok((name, text))
}

/// Generates the files, as `(path relative to the workspace root, text)`, for the functions in
/// `registered`, with no builder for those in `unsupported`. One file per module of the Rust back end.
///
/// # Errors
/// A message when a registered function has neither a row nor a JS exclusion, when two builders take one
/// name, or when a row has no JS form.
pub(crate) fn generate_with(
    registered: &BTreeSet<&str>,
    unsupported: &BTreeSet<&str>,
) -> Result<Vec<(String, String)>, String> {
    let rows = table::rows();
    let covering: Vec<Row> = rows.iter().filter(|r| is_rust_row(r)).cloned().collect();
    let mut missing = unaccounted(registered, &covering, table::EXCLUSIONS, Surface::Js);
    missing.retain(|n| !HAND_WRITTEN_REGISTRY.contains(n));
    if !missing.is_empty() {
        return Err(format!(
            "registered functions without a JS builder: {}; add a snake-case row to \
             crates/krishiv-functions/src/surfaces/table.rs, or a JS exclusion with a reason",
            missing.join(", ")
        ));
    }
    let groups = doc_groups();
    let mut names = BTreeSet::new();
    let mut by_module: BTreeMap<&str, BTreeMap<String, String>> = BTreeMap::new();
    for row in &rows {
        if !is_rust_row(row)
            || !registered.contains(row.registry)
            || unsupported.contains(row.registry)
            || excluded(table::EXCLUSIONS, row.registry, Surface::Js)
            || HAND_WRITTEN.contains(&row.py)
        {
            continue;
        }
        let params = parse_params(row.params).map_err(|e| format!("{}: {e}", row.py))?;
        let (name, text) = render(row, &params)?;
        if !names.insert(name.clone()) {
            return Err(format!("`{name}` is generated twice"));
        }
        by_module
            .entry(module_of(&groups, row.registry))
            .or_default()
            .insert(name, text);
    }
    let marker = format!(
        "// @generated by `{}`; do not edit.",
        super::REGENERATE_COMMAND
    );
    let mut files = Vec::new();
    let mut root = format!(
        "// SPDX-License-Identifier: Apache-2.0\n{marker}\n\
         // One builder per registry function `pyspark.sql.functions` also has, under the camelCase of\n\
         // PySpark's name (ADR 0063). Each builds the SQL text of the call.\n"
    );
    for (module, about, _) in MODULES {
        let Some(builders) = by_module.get(module) else {
            continue;
        };
        let _ = writeln!(root, "export * from \"./generated/{module}.js\";");
        let body: String = builders.values().map(|t| format!("\n{t}")).collect();
        let types: Vec<&str> = ["Column", "Operand"]
            .into_iter()
            .filter(|t| *t == "Column" || body.contains("Operand"))
            .collect();
        let mut text = format!(
            "// SPDX-License-Identifier: Apache-2.0\n{marker}\n// The generated builders of the {about}.\n\
             import type {{ {} }} from \"../../dataframe.js\";\n\
             import * as s from \"../support.js\";\n",
            types.join(", ")
        );
        if body.contains("ColumnOrName") {
            text.push_str("import type { ColumnOrName } from \"../support.js\";\n");
        }
        text.push_str(&body);
        files.push((format!("{JS_DIR}/{module}.ts"), text));
    }
    files.insert(0, (format!("{JS_DIR}.ts"), root));
    Ok(files)
}

pub(super) fn generate_for_registry() -> Result<Vec<(String, String)>, String> {
    let (names, unsupported) = super::registry_names();
    generate_with(&names, &unsupported)
}

/// The generated files under `root` that differ from the registry's output, and files in the
/// directory that the generator does not write.
///
/// # Errors
/// As [`generate_with`].
pub(crate) fn out_of_date(root: &Path) -> Result<Vec<String>, String> {
    let files = generate_for_registry()?;
    let mut stale: Vec<String> = files
        .iter()
        .filter(|(path, text)| {
            std::fs::read_to_string(root.join(path)).ok().as_deref() != Some(text.as_str())
        })
        .map(|(path, _)| path.clone())
        .collect();
    let written: BTreeSet<&str> = files.iter().map(|(p, _)| p.as_str()).collect();
    if let Ok(entries) = std::fs::read_dir(root.join(JS_DIR)) {
        for entry in entries.flatten() {
            let path = format!("{JS_DIR}/{}", entry.file_name().to_string_lossy());
            if !written.contains(path.as_str()) {
                stale.push(path);
            }
        }
    }
    Ok(stale)
}

/// Writes the generated files under `root`.
///
/// # Errors
/// As [`generate_with`], or an I/O failure.
pub(crate) fn write(root: &Path) -> Result<(), String> {
    let files = generate_for_registry()?;
    std::fs::create_dir_all(root.join(JS_DIR)).map_err(|e| e.to_string())?;
    for (path, text) in &files {
        std::fs::write(root.join(path), text).map_err(|e| format!("{path}: {e}"))?;
    }
    // Drop generated files no row produces any more, so the next check is clean.
    let written: BTreeSet<&str> = files.iter().map(|(p, _)| p.as_str()).collect();
    if let Ok(entries) = std::fs::read_dir(root.join(JS_DIR)) {
        for entry in entries.flatten() {
            let path = format!("{JS_DIR}/{}", entry.file_name().to_string_lossy());
            if !written.contains(path.as_str()) && entry.path().is_file() {
                std::fs::remove_file(entry.path()).map_err(|e| format!("{path}: {e}"))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_of(row: &Row) -> String {
        render(row, &parse_params(row.params).expect("parses"))
            .expect("renders")
            .1
    }

    #[test]
    fn names_are_camel_case_and_reserved_words_get_an_underscore() {
        assert_eq!(
            function_name("approx_count_distinct"),
            "approxCountDistinct"
        );
        assert_eq!(function_name("atan2"), "atan2");
        assert_eq!(function_name("typeof"), "typeof_");
    }

    #[test]
    fn a_column_or_name_and_an_int_literal() {
        let text = text_of(&Row::new("f", "col: ColumnOrName, n: int"));
        assert!(text.contains("f(col: ColumnOrName, n: number | bigint): Column"));
        assert!(text.contains("callArgs.push(s.name(col));\n  callArgs.push(s.int(n));"));
    }

    #[test]
    fn a_default_is_sent_when_the_argument_is_left_out() {
        let text = text_of(&Row::new("f", "col: ColumnOrName, flag: bool = False"));
        assert!(text.contains("callArgs.push(flag === undefined ? s.lit(false) : s.lit(flag));"));
    }

    #[test]
    fn an_optional_before_a_required_parameter_takes_undefined() {
        let text = text_of(
            &Row::new("f", "a: ColumnOrName = None, b: ColumnOrName").filled(&[("a", "x")]),
        );
        assert!(text.contains("f(a: ColumnOrName | undefined, b: ColumnOrName): Column"));
    }

    #[test]
    fn varargs_become_a_rest_parameter() {
        let text = text_of(&Row::new("f", "*cols: ColumnOrName"));
        assert!(text.contains("f(...cols: ColumnOrName[]): Column"));
    }

    #[test]
    fn a_reversed_row_reverses_its_arguments() {
        let row = Row::new("f", "col: ColumnOrName, trim: ColumnOrName = None").reversed();
        assert!(text_of(&row).contains("callArgs.reverse();"));
    }

    #[test]
    fn a_registered_function_without_a_row_or_an_exclusion_fails() {
        let registered = BTreeSet::from(["no_such_function_anywhere"]);
        let e = generate_with(&registered, &BTreeSet::new()).expect_err("unaccounted");
        assert!(e.contains("no_such_function_anywhere"));
    }
}
