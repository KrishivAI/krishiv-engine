// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask docs-io [--check]`: the option tables of the file-format pages under `docs/io/`.
//!
//! Every format in `FormatRegistry::with_defaults()` has a page `docs/io/<name>.md`. The page is written
//! by hand except for the block between [`BEGIN`] and [`END`], which is the format's `OptionSchema` (name,
//! type, default, session conf, description) as the engine declares it. `--check` fails when a registered
//! format has no page or no block, when a block differs from the schema, or when `docs/io/index.md` does not
//! name a registered format, so a format or an option added without documentation fails the docs gate.

use std::fmt::Write as _;
use std::path::Path;

use krishiv_io::{FormatRegistry, OptionDefault, OptionKind, OptionSpec};

/// Where the pages are, relative to the workspace root.
pub const DIR: &str = "docs/io";
/// The first line of a generated block.
pub const BEGIN: &str = "<!-- docs-io:options:begin (cargo xtask docs-io) -->";
/// The last line of a generated block.
pub const END: &str = "<!-- docs-io:options:end -->";

/// A table cell: pipes escaped, newlines flattened.
fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

fn kind_text(kind: OptionKind) -> String {
    match kind {
        OptionKind::Bool
        | OptionKind::ToBoolean
        | OptionKind::GetBool
        | OptionKind::SourceBoolean => "boolean".to_owned(),
        OptionKind::Int { min, max } => {
            if max == i64::MAX {
                format!("integer ≥ {min}")
            } else {
                format!("integer {min} to {max}")
            }
        }
        OptionKind::String => "string".to_owned(),
        OptionKind::Enum(values) => values
            .iter()
            .map(|v| format!("`{v}`"))
            .collect::<Vec<_>>()
            .join(", "),
        OptionKind::Secret => "secret".to_owned(),
    }
}

fn default_text(spec: &OptionSpec) -> String {
    match spec.default {
        OptionDefault::None => "unset".to_owned(),
        OptionDefault::WhenSet { .. } => "unset (the session conf only when set)".to_owned(),
        OptionDefault::Bool(b) => format!("`{b}`"),
        OptionDefault::Int(i) => format!("`{i}`"),
        OptionDefault::Str(s) => format!("`{s}`"),
    }
}

/// The generated block of one format, with its markers.
fn block(format: &dyn krishiv_io::FileFormat) -> String {
    let mut specs: Vec<&OptionSpec> = format.options().options.iter().collect();
    specs.sort_by_key(|s| s.name.to_ascii_lowercase());
    let mut out = String::new();
    out.push_str(BEGIN);
    out.push_str("\n\n| Option | Type | Default | Session setting used when the option is not given | Meaning |\n");
    out.push_str("|---|---|---|---|---|\n");
    for s in specs {
        let conf = s
            .conf_fallback
            .map_or_else(|| "—".to_owned(), |c| format!("`{c}`"));
        let _ = writeln!(
            out,
            "| `{}` | {} | {} | {} | {} |",
            s.name,
            cell(&kind_text(s.kind)),
            default_text(s),
            conf,
            cell(s.doc)
        );
    }
    out.push('\n');
    out.push_str(END);
    out
}

/// Replaces the block of `page` with `want`; `None` when the page has no block.
fn replace_block(page: &str, want: &str) -> Option<String> {
    let start = page.find(BEGIN)?;
    let end = start + page[start..].find(END)? + END.len();
    Some(format!("{}{want}{}", &page[..start], &page[end..]))
}

/// Runs the generator, or with `check` compares.
///
/// # Errors
/// A message naming the stale or missing pages.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    let registry = FormatRegistry::with_defaults();
    let dir = root.join(DIR);
    let mut problems = Vec::new();
    let index = std::fs::read_to_string(dir.join("index.md")).unwrap_or_default();
    for name in registry.names() {
        let format = registry.get(&name).map_err(|e| e.to_string())?;
        if !index.contains(&format!("({name}.md)")) {
            problems.push(format!("{DIR}/index.md does not link {name}.md"));
        }
        let path = dir.join(format!("{name}.md"));
        let Ok(page) = std::fs::read_to_string(&path) else {
            problems.push(format!("{DIR}/{name}.md is missing"));
            continue;
        };
        let Some(fresh) = replace_block(&page, &block(format.as_ref())) else {
            problems.push(format!(
                "{DIR}/{name}.md has no `{BEGIN}` ... `{END}` block"
            ));
            continue;
        };
        if fresh != page {
            if check {
                problems.push(format!("{DIR}/{name}.md options are stale"));
            } else {
                std::fs::write(&path, fresh).map_err(|e| format!("{}: {e}", path.display()))?;
            }
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{}; write the page and run `cargo xtask docs-io`",
            problems.join("; ")
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_is_replaced_in_place() {
        let page = format!("intro\n{BEGIN}\nold\n{END}\noutro\n");
        let got = replace_block(&page, "NEW").unwrap();
        assert_eq!(got, "intro\nNEW\noutro\n");
        assert!(replace_block("no block", "NEW").is_none());
    }

    #[test]
    fn a_cell_has_no_pipe_or_newline() {
        assert_eq!(cell("a|b\nc"), "a\\|b c");
    }

    #[test]
    fn every_option_of_every_format_renders() {
        let registry = FormatRegistry::with_defaults();
        for name in registry.names() {
            let format = registry.get(&name).unwrap();
            let text = block(format.as_ref());
            assert!(text.starts_with(BEGIN) && text.ends_with(END), "{name}");
            for s in format.options().options {
                assert!(
                    text.contains(&format!("| `{}` |", s.name)),
                    "{name}.{}",
                    s.name
                );
            }
        }
    }

    #[test]
    fn run_reports_missing_pages_then_writes_and_checks_them() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(DIR);
        std::fs::create_dir_all(&dir).unwrap();
        let registry = FormatRegistry::with_defaults();
        let names = registry.names();
        // No pages, no index: every format is a problem.
        let err = run(root.path(), true).unwrap_err();
        assert!(
            err.contains("is missing") && err.contains("does not link"),
            "{err}"
        );
        // Pages with an empty block and a full index; `--check` calls them stale, a write fixes them.
        let mut index = String::new();
        for name in &names {
            index.push_str(&format!("[{name}]({name}.md)\n"));
            std::fs::write(
                dir.join(format!("{name}.md")),
                format!("x\n{BEGIN}\n{END}\n"),
            )
            .unwrap();
        }
        std::fs::write(dir.join("index.md"), index).unwrap();
        assert!(run(root.path(), true).unwrap_err().contains("stale"));
        run(root.path(), false).unwrap();
        run(root.path(), true).unwrap();
        // A page without the block is named.
        let first = &names[0];
        std::fs::write(dir.join(format!("{first}.md")), "no block").unwrap();
        assert!(run(root.path(), true).unwrap_err().contains("block"));
    }
}
