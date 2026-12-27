// SPDX-License-Identifier: Apache-2.0
//! The generated function surfaces of the registry (ADR 0063, `design/0.4-IE-0-builders.md` D2).
//!
//! One signature table (`table.rs`, `table_catalog.rs`: PySpark's name and parameters for every registry
//! function `pyspark.sql.functions` also has) feeds a back end per surface. The parameters are PySpark's
//! declaration text, parsed once here into neutral [`Param`]s; a back end renders them in its language.
//! The back ends are Python (`python.rs`: `python/krishiv/sql/_generated_functions.py` and `.pyi`), Rust
//! (`rust.rs`: `crates/krishiv-session/src/functions/generated/`) and JS/TS (`js.rs`:
//! `js/src/functions/generated.ts`).
//!
//! A registry name must be covered, for each surface, by a row or by an [`Exclusion`] with a reason
//! (`table.rs` `EXCLUSIONS`); each back end's `generate` fails otherwise, so a new registry entry cannot be
//! forgotten.
//!
//! This is development tooling, compiled for the crate's tests only (not part of the library): the test
//! `the_checked_in_surfaces_match_the_registry` fails when a generated file is out of date, and
//! `KRISHIV_REGENERATE_SURFACES=1 cargo test -p krishiv-functions surfaces` rewrites them
//! (`KRISHIV_REGENERATE_PYTHON` is the older name, kept as an alias for one release).

mod js;
mod python;
mod released;
mod rust;
#[cfg(test)]
mod rust_tests;
mod table;
mod table_catalog;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

/// The variables that make the surface test rewrite the generated files: the current name, then the alias.
pub(crate) const REGENERATE_VARS: [&str; 2] =
    ["KRISHIV_REGENERATE_SURFACES", "KRISHIV_REGENERATE_PYTHON"];

/// The command that rewrites the generated files.
pub(crate) const REGENERATE_COMMAND: &str =
    "KRISHIV_REGENERATE_SURFACES=1 cargo test -p krishiv-functions surfaces";

/// A generated surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Surface {
    /// `krishiv.sql.functions`.
    Python,
    /// `krishiv_session::functions`.
    Rust,
    /// `@krishivai/krishiv` (`js/src/functions`).
    Js,
}

/// The surfaces an [`Exclusion`] applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Surfaces {
    /// Python (`krishiv.sql.functions`).
    pub python: bool,
    /// Rust (`krishiv_session::functions`).
    pub rust: bool,
    /// JS/TS (`js/src/functions`).
    pub js: bool,
}

impl Surfaces {
    /// Every surface.
    pub(crate) const ALL: Self = Self {
        python: true,
        rust: true,
        js: true,
    };
    /// Python and Rust, not JS.
    pub(crate) const PYTHON_RUST: Self = Self {
        python: true,
        rust: true,
        js: false,
    };
    /// Python only.
    pub(crate) const PYTHON: Self = Self {
        python: true,
        rust: false,
        js: false,
    };

    /// Whether `surface` is one of these.
    pub(crate) const fn contains(self, surface: Surface) -> bool {
        match surface {
            Surface::Python => self.python,
            Surface::Rust => self.rust,
            Surface::Js => self.js,
        }
    }
}

/// A registry name a surface does not generate, and why.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Exclusion {
    /// The registry name.
    pub name: &'static str,
    /// The surfaces that do not generate it.
    pub surfaces: Surfaces,
    /// Why (an operator, written by hand, no type mapping, ...).
    pub reason: &'static str,
}

impl Exclusion {
    /// Excluded from every surface.
    pub(crate) const fn all(name: &'static str, reason: &'static str) -> Self {
        Self {
            name,
            surfaces: Surfaces::ALL,
            reason,
        }
    }

    /// Excluded from Python only.
    pub(crate) const fn python(name: &'static str, reason: &'static str) -> Self {
        Self {
            name,
            surfaces: Surfaces::PYTHON,
            reason,
        }
    }

    /// Excluded from Python and Rust: Python's is written by hand, and Rust's waits for IE-1 slice 2b
    /// (lambdas, `stack`, `log`, `unix_timestamp`). JS's is written by hand too, in
    /// `js/src/functions/lambda.ts` (see `js::HAND_WRITTEN_REGISTRY`).
    pub(crate) const fn python_rust(name: &'static str, reason: &'static str) -> Self {
        Self {
            name,
            surfaces: Surfaces::PYTHON_RUST,
            reason,
        }
    }
}

/// Whether `exclusions` exclude the registry name `name` from `surface`.
fn excluded(exclusions: &[Exclusion], name: &str, surface: Surface) -> bool {
    exclusions
        .iter()
        .any(|e| e.name == name && e.surfaces.contains(surface))
}

/// A check a builder makes before it builds the call.
#[derive(Debug, Clone, Copy)]
enum Check {
    None,
    /// At least this many positional columns (`greatest`, `least`).
    AtLeast(usize),
    /// The parameter is one of these values (`sha2`'s `numBits`).
    OneOf(&'static str, &'static [i64]),
}

/// One PySpark function and the registry function it calls.
#[derive(Debug, Clone)]
pub(crate) struct Row {
    py: &'static str,
    registry: &'static str,
    params: &'static str,
    check: Check,
    reversed: bool,
    deprecated: Option<&'static str>,
    /// A parameter with a `None` default that is sent even when `None` (as a SQL NULL) instead
    /// of being left out of the call: `lag`/`lead`'s `default`, which the parser fills with NULL,
    /// so the wrapper builds the same call the SQL form builds.
    always: Option<&'static str>,
    /// An integer parameter left out is a random one, as Spark's `count_min_sketch(col, eps, confidence)`
    /// draws its seed (`_random_int`), so the call keeps the four arguments the function requires.
    random: Option<&'static str>,
    /// Optional parameters with a SQL default, in order: one left out while a later optional
    /// parameter is given sends its default, so every argument keeps its position
    /// (`aes_encrypt(c, k, aad=a)` sends `GCM`, `DEFAULT` and an empty IV before the AAD).
    fill: &'static [(&'static str, &'static str)],
    /// Every optional parameter left out is `lit(0)`, wherever it falls (`make_interval`'s fields).
    zeros: bool,
}

impl Row {
    /// A function that calls the registry function of its own name.
    pub(crate) const fn new(py: &'static str, params: &'static str) -> Self {
        Self {
            py,
            registry: py,
            params,
            check: Check::None,
            reversed: false,
            deprecated: None,
            always: None,
            random: None,
            fill: &[],
            zeros: false,
        }
    }

    /// Sends `lit(0)` for every optional parameter left out (PySpark's `make_interval` family).
    pub(crate) const fn zero_filled(mut self) -> Self {
        self.zeros = true;
        self
    }

    /// Sends the default of each `(param, default)` when a later optional parameter is given.
    pub(crate) const fn filled(mut self, fill: &'static [(&'static str, &'static str)]) -> Self {
        self.fill = fill;
        self
    }

    /// Calls this registry function instead.
    pub(crate) const fn to(mut self, registry: &'static str) -> Self {
        self.registry = registry;
        self
    }

    /// Sends the arguments to the registry in reverse order.
    pub(crate) const fn reversed(mut self) -> Self {
        self.reversed = true;
        self
    }

    /// Sends `param` even when it is `None` (as a SQL NULL).
    pub(crate) const fn always(mut self, param: &'static str) -> Self {
        self.always = Some(param);
        self
    }

    /// Sends a random integer for `param` when it is `None`.
    pub(crate) const fn random(mut self, param: &'static str) -> Self {
        self.random = Some(param);
        self
    }

    /// Requires at least `n` columns.
    pub(crate) const fn at_least(mut self, n: usize) -> Self {
        self.check = Check::AtLeast(n);
        self
    }

    /// Requires `param` to be one of `values`.
    pub(crate) const fn one_of(mut self, param: &'static str, values: &'static [i64]) -> Self {
        self.check = Check::OneOf(param, values);
        self
    }

    /// Warns that the function is deprecated, with PySpark's message.
    pub(crate) const fn deprecated(mut self, message: &'static str) -> Self {
        self.deprecated = Some(message);
        self
    }
}

/// The type of a literal a parameter takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ty {
    /// An integer.
    Int,
    /// A number (PySpark's `float`, which an `int` also satisfies).
    Float,
    /// A string.
    Str,
    /// A boolean.
    Bool,
    /// A value of any type (`lag`'s default, `lit`).
    Any,
}

/// What a parameter takes, independent of any surface's spelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A column expression only.
    Column,
    /// A column expression, or a string naming a column.
    ColumnOrName,
    /// As [`Kind::ColumnOrName`], and a value of the type is a literal (`ColumnOrName | int`).
    ColumnOrNameOrLiteral(Ty),
    /// A column expression, or any value is a literal of the type; a string is a literal, never a
    /// column name (`Column | str`).
    ColumnOrLiteral(Ty),
    /// A literal of the type (`int`, `str`; PySpark also accepts a column here).
    Literal(Ty),
    /// A schema: `Column | str`, or in Python also a type object, sent as its JSON
    /// (`structs_only`: PySpark takes a `StructType` and no other type).
    Schema { structs_only: bool },
    /// Any number of arguments of the inner kind.
    Varargs(Box<Kind>),
    /// String options (`dict[str, str]`), sent as a map literal.
    Options,
}

impl Kind {
    /// The kind of a PySpark annotation.
    fn of_annotation(annotation: &str) -> Option<Self> {
        Some(match annotation {
            "Column" => Self::Column,
            "ColumnOrName" => Self::ColumnOrName,
            "ColumnOrName | float" => Self::ColumnOrNameOrLiteral(Ty::Float),
            "ColumnOrName | int" => Self::ColumnOrNameOrLiteral(Ty::Int),
            "Column | int" | "int | Column" => Self::ColumnOrLiteral(Ty::Int),
            "Column | float" => Self::ColumnOrLiteral(Ty::Float),
            "Column | str" | "str | Column" => Self::ColumnOrLiteral(Ty::Str),
            "bool | Column" => Self::ColumnOrLiteral(Ty::Bool),
            "DataType | Column | str" => Self::Schema {
                structs_only: false,
            },
            "StructType | Column | str" => Self::Schema { structs_only: true },
            "int" => Self::Literal(Ty::Int),
            "str" => Self::Literal(Ty::Str),
            "bool" => Self::Literal(Ty::Bool),
            "Any" => Self::Literal(Ty::Any),
            "dict[str, str]" => Self::Options,
            _ => return None,
        })
    }
}

/// One parameter of a signature row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Param {
    /// PySpark's name (`col`, `numBits`).
    pub name: String,
    /// What it takes.
    pub kind: Kind,
    /// Whether a call may leave it out.
    pub optional: bool,
    /// The default an optional parameter takes when left out, as PySpark's source writes it (`1`,
    /// `False`); `None` for a required parameter, and for an optional one left out of the call
    /// (PySpark's `= None`).
    pub default: Option<String>,
    /// PySpark's annotation, as written (the Python back end prints it).
    pub annotation: String,
}

impl Param {
    /// Whether leaving it out drops the argument from the call (PySpark's `= None`).
    pub(crate) fn dropped_when_omitted(&self) -> bool {
        self.optional && self.default.is_none()
    }
}

/// Parses PySpark's `name: annotation [= default]` items; `*name: ColumnOrName` and
/// `*name: str` (literals) are variadic.
/// Annotations may hold `[...]` (as `dict[str, str]` does): items split on
/// commas outside brackets.
fn parse_params(spec: &str) -> Result<Vec<Param>, String> {
    let mut out = Vec::new();
    for item in split_params(spec) {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let (head, default) = match item.split_once('=') {
            Some((h, d)) => (h.trim(), Some(d.trim())),
            None => (item, None),
        };
        let (name, annotation) = head
            .split_once(':')
            .map(|(n, a)| (n.trim(), a.trim()))
            .ok_or_else(|| format!("parameter `{item}` has no annotation"))?;
        let variadic = name.starts_with('*');
        let name = name.trim_start_matches('*');
        let kind = Kind::of_annotation(annotation)
            .ok_or_else(|| format!("parameter `{item}`: unknown annotation `{annotation}`"))?;
        let kind = if variadic {
            if !matches!(kind, Kind::ColumnOrName | Kind::Literal(Ty::Str)) || default.is_some() {
                return Err(format!(
                    "`*{name}` must be `ColumnOrName` or `str` without a default"
                ));
            }
            Kind::Varargs(Box::new(kind))
        } else {
            kind
        };
        out.push(Param {
            name: name.to_owned(),
            kind,
            optional: default.is_some(),
            default: default.filter(|d| *d != "None").map(str::to_owned),
            annotation: annotation.to_owned(),
        });
    }
    Ok(out)
}

/// `spec` split on commas outside `[...]` (so `dict[str, str]` survives).
fn split_params(spec: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0_usize;
    for (i, c) in spec.char_indices() {
        match c {
            '[' => depth = depth.saturating_add(1),
            ']' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                out.push(spec.get(start..i).unwrap_or_default());
                start = i.saturating_add(1);
            }
            _ => {}
        }
    }
    out.push(spec.get(start..).unwrap_or_default());
    out
}

/// The names in `registered` that `surface` covers neither with a row nor with an exclusion.
fn unaccounted<'a>(
    registered: &BTreeSet<&'a str>,
    rows: &[Row],
    exclusions: &[Exclusion],
    surface: Surface,
) -> Vec<&'a str> {
    let known: BTreeSet<&str> = rows
        .iter()
        .map(|r| r.registry)
        .chain(
            exclusions
                .iter()
                .filter(|e| e.surfaces.contains(surface))
                .map(|e| e.name),
        )
        .collect();
    registered
        .iter()
        .copied()
        .filter(|n| !known.contains(n))
        .collect()
}

/// The registered names, plus the names a row calls that only Spark's catalog lists (their builders
/// reach the analyzer, which refuses them as unsupported until the registry implements them); and of
/// those, the ones that are not implemented.
fn registry_names() -> (BTreeSet<&'static str>, BTreeSet<&'static str>) {
    let registry = crate::registry::builtins();
    let mut names: BTreeSet<&str> = registry.functions().iter().map(|d| d.name).collect();
    let implemented = names.clone();
    names.extend(
        table::rows()
            .iter()
            .map(|r| r.registry)
            .filter(|n| registry.spark_function(n).is_some()),
    );
    let unsupported: BTreeSet<&str> = names
        .difference(&implemented)
        .copied()
        .filter(|n| !table::ANALYZER_HANDLED.contains(n))
        .collect();
    (names, unsupported)
}
