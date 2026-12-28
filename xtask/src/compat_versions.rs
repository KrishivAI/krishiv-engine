// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask docs-compat --versions [--check]`: one compatibility page per Spark version
//! line, rendered only from committed measurements (`tests/spark-golden/profiles/<tag>/`:
//! `gate.json` and the known-failures files the golden tests enforce).
//!
//! `--check` fails when a committed page claims more than is measured: a higher pass rate or
//! fewer failing statements. A page that claims less (a fix landed since it was rendered) is
//! accepted, so a fix does not have to regenerate the pages; a release does (`RELEASING.md`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use crate::compat_summary::{json_files, read_json};

/// Where the per-version measurements are.
const PROFILES: &str = "tests/spark-golden/profiles";

/// The kinds of a failing category, with the heading each gets on a page.
const KINDS: [(&str, &str); 3] = [
    ("bug", "Known bugs"),
    ("unsupported", "Not supported yet"),
    ("divergence", "Deliberate differences"),
];

/// One group of failing statements.
struct Category {
    kind: String,
    summary: String,
    statements: u64,
}

/// What was measured against one Spark tag.
struct Measured {
    tag: String,
    passed: u64,
    total: u64,
    on: String,
    categories: BTreeMap<String, Category>,
}

impl Measured {
    fn failing(&self) -> u64 {
        self.categories.values().map(|c| c.statements).sum()
    }
}

/// The summary as a page shows it: without the maintainers' task numbers, file paths and
/// decision notes.
fn public_summary(summary: &str) -> String {
    let mut s = summary
        .split("; cases are listed")
        .next()
        .unwrap_or(summary)
        .replace(" beyond P2a", "");
    // Parentheticals that cite a decision or a source file.
    let mut from = 0;
    while let Some(open) = s[from..].find('(').map(|i| i + from) {
        let Some(close) = s[open..].find(')').map(|i| i + open) else {
            break;
        };
        let inside = &s[open..close];
        if ["wner decision", "ADR ", "crates/", "P3-"]
            .iter()
            .any(|m| inside.contains(m))
        {
            let start = s[..open].trim_end().len();
            s.replace_range(start..=close, "");
            from = start;
        } else {
            from = close;
        }
    }
    if let Some(i) = s.find("Owner decision") {
        s.truncate(i);
    }
    let s = s.trim().trim_end_matches('.').replace('|', "\\|");
    let mut chars = s.chars();
    chars.next().map_or_else(String::new, |c| {
        // A summary that starts with a name (`parse_url`, `spark.sql...`) keeps it as written.
        let first = s.split([' ', '\'']).next().unwrap_or_default();
        if first.contains(['_', '.', '-']) {
            format!("{s}.")
        } else {
            format!("{}{}.", c.to_uppercase(), chars.as_str())
        }
    })
}

fn measured(dir: &Path, tag: &str) -> Result<Measured, String> {
    let gate = read_json(&dir.join("gate.json"))?;
    let number = |key: &str| {
        gate["measured"][key]
            .as_u64()
            .ok_or_else(|| format!("{tag}/gate.json: measured.{key} is not a number"))
    };
    let mut categories = BTreeMap::new();
    let mut files = Vec::new();
    json_files(&dir.join("known-failures-categories"), &mut files)?;
    for f in &files {
        let v = read_json(f)?;
        let text = |key: &str| {
            v[key]
                .as_str()
                .ok_or_else(|| format!("{}: no {key}", f.display()))
        };
        let kind = text("kind")?;
        if !KINDS.iter().any(|(k, _)| *k == kind) {
            return Err(format!("{}: unknown kind `{kind}`", f.display()));
        }
        categories.insert(
            text("category")?.to_owned(),
            Category {
                kind: kind.to_owned(),
                summary: public_summary(text("summary")?),
                statements: 0,
            },
        );
    }
    let mut cases = Vec::new();
    json_files(&dir.join("known-failures-cases"), &mut cases)?;
    for f in &cases {
        let v = read_json(f)?;
        for (name, lines) in v["cases"].as_object().into_iter().flatten() {
            let category = categories
                .get_mut(name)
                .ok_or_else(|| format!("{}: category `{name}` has no file", f.display()))?;
            category.statements += lines.as_array().map_or(0, |a| a.len() as u64);
        }
    }
    Ok(Measured {
        tag: tag.to_owned(),
        passed: number("passed")?,
        total: number("total")?,
        on: gate["measured"]["on"]
            .as_str()
            .ok_or_else(|| format!("{tag}/gate.json: measured.on is not a date"))?
            .to_owned(),
        categories,
    })
}

/// `v4.1.4` → `4.1`.
fn line_of(tag: &str) -> Result<String, String> {
    let mut parts = tag.trim_start_matches('v').split('.');
    match (parts.next(), parts.next()) {
        (Some(major), Some(minor)) => Ok(format!("{major}.{minor}")),
        _ => Err(format!("`{tag}` is not a Spark tag")),
    }
}

/// The line the page's numbers are read back from by `--check`.
const MARK: &str = "<!-- measured: ";

fn render(line: &str, m: &Measured) -> String {
    let tag = &m.tag;
    // Tenths of a percent, rounded down: a page never rounds a failure away.
    let tenths = (m.passed * 1000).checked_div(m.total).unwrap_or(0);
    let mut out = format!(
        "---\ndescription: \"Krishiv against Apache Spark {line}: measured pass rate and what does not pass.\"\n---\n\n\
         <!-- SPDX-License-Identifier: Apache-2.0 -->\n\
         <!-- Generated by `cargo xtask docs-compat --versions`; do not edit. -->\n\
         {MARK}passed={} total={} failing={} -->\n\
         # Spark {line}\n\n\
         Measured on {} against the SQL test files of Apache Spark {tag}: {} of {} result checks \
         pass ({}.{}%). {} statements are recorded as failing. Surfaces such as file formats and \
         language APIs are on the [compatibility page](compatibility.md).\n",
        m.passed,
        m.total,
        m.failing(),
        m.on,
        m.passed,
        m.total,
        tenths / 10,
        tenths % 10,
        m.failing(),
    );
    for (kind, heading) in KINDS {
        let mut rows: Vec<&Category> = m
            .categories
            .values()
            .filter(|c| c.kind == kind && c.statements > 0)
            .collect();
        if rows.is_empty() {
            continue;
        }
        rows.sort_by(|a, b| {
            b.statements
                .cmp(&a.statements)
                .then_with(|| a.summary.cmp(&b.summary))
        });
        let _ = write!(
            out,
            "\n## {heading}\n\n| Statements | What |\n| ---: | --- |\n"
        );
        for c in rows {
            let _ = writeln!(out, "| {} | {} |", c.statements, c.summary);
        }
    }
    out
}

/// The `passed`, `total` and `failing` a committed page states.
fn claimed(page: &str) -> Option<(u64, u64, u64)> {
    let line = page.lines().find_map(|l| l.strip_prefix(MARK))?;
    let mut fields = line.split_whitespace();
    let mut next = |key: &str| {
        fields
            .next()?
            .strip_prefix(key)?
            .strip_prefix('=')?
            .parse()
            .ok()
    };
    Some((next("passed")?, next("total")?, next("failing")?))
}

/// Why a committed page claims more than `m`, if it does.
fn overclaim(page: &str, m: &Measured) -> Option<String> {
    let Some((passed, total, failing)) = claimed(page) else {
        return Some("it has no `measured:` line".to_owned());
    };
    if u128::from(passed) * u128::from(m.total) > u128::from(m.passed) * u128::from(total) {
        return Some(format!(
            "it claims {passed}/{total} passing, measured {}/{}",
            m.passed, m.total
        ));
    }
    (failing < m.failing()).then(|| {
        format!(
            "it claims {failing} failing statements, measured {}",
            m.failing()
        )
    })
}

/// Writes `docs/concepts/spark-<line>.md` for every measured profile, or checks them.
///
/// # Errors
/// Returns a message for unreadable or invalid measurements and, with `check`, for a page
/// that is missing or claims more than is measured.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    let profiles = root.join(PROFILES);
    let entries =
        std::fs::read_dir(&profiles).map_err(|e| format!("{}: {e}", profiles.display()))?;
    let mut problems = Vec::new();
    for entry in entries {
        let dir = entry.map_err(|e| e.to_string())?.path();
        if !dir.is_dir() {
            continue;
        }
        let tag = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        let line = line_of(tag)?;
        let m = measured(&dir, tag)?;
        let name = format!("docs/concepts/spark-{line}.md");
        let path = root.join(&name);
        if check {
            match std::fs::read_to_string(&path) {
                Ok(page) => problems.extend(overclaim(&page, &m).map(|w| format!("{name}: {w}"))),
                Err(e) => problems.push(format!("{name}: {e}")),
            }
        } else {
            crate::docs::emit(&render(&line, &m), Some(&path), &mut std::io::sink())?;
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    problems.sort();
    Err(format!(
        "{}\nrun `cargo xtask docs-compat --versions`",
        problems.join("\n")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(root: &Path, file: &str, text: &str) -> Result<(), String> {
        crate::docs::emit(text, Some(&root.join(file)), &mut std::io::sink())
    }

    fn scratch(name: &str) -> Result<std::path::PathBuf, String> {
        let root =
            std::env::temp_dir().join(format!("xtask-compat-ver-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let dir = "tests/spark-golden/profiles/v9.1.2";
        put(
            &root,
            &format!("{dir}/gate.json"),
            r#"{"measured":{"passed":2,"total":3,"on":"2026-01-02"}}"#,
        )?;
        put(
            &root,
            &format!("{dir}/known-failures-categories/a.json"),
            r#"{"category":"a","kind":"unsupported","summary":"window functions (P3-T1, crates/x)"}"#,
        )?;
        put(
            &root,
            &format!("{dir}/known-failures-cases/f.json"),
            r#"{"cases":{"a":[1,2]}}"#,
        )?;
        Ok(root)
    }

    #[test]
    fn summaries_drop_internal_notes() {
        assert_eq!(
            public_summary("x (y) z (owner decision 2026-11-06). Owner decision 2026-11-29 (a)."),
            "X (y) z."
        );
        assert_eq!(
            public_summary("failures nobody has sorted; cases are listed here by hand"),
            "Failures nobody has sorted."
        );
        assert_eq!(public_summary("parse_url's name"), "parse_url's name.");
    }

    #[test]
    fn a_page_is_written_and_passes_its_check() -> Result<(), String> {
        let root = scratch("write")?;
        assert!(run(&root, true).is_err(), "no page yet");
        run(&root, false)?;
        run(&root, true)?;
        let page = std::fs::read_to_string(root.join("docs/concepts/spark-9.1.md"))
            .map_err(|e| e.to_string())?;
        assert!(page.contains("2 of 3 result checks pass (66.6%)"), "{page}");
        assert!(page.contains("| 2 | Window functions. |"), "{page}");
        std::fs::remove_dir_all(&root).map_err(|e| e.to_string())
    }

    #[test]
    fn only_a_page_that_claims_too_much_fails() -> Result<(), String> {
        let root = scratch("claims")?;
        let page = |passed: u64, failing: u64| {
            put(
                &root,
                "docs/concepts/spark-9.1.md",
                &format!("{MARK}passed={passed} total=3 failing={failing} -->\n"),
            )
        };
        page(1, 5)?;
        run(&root, true)?;
        page(3, 2)?;
        assert!(run(&root, true).is_err_and(|e| e.contains("3/3")));
        page(2, 1)?;
        assert!(run(&root, true).is_err_and(|e| e.contains("1 failing")));
        std::fs::remove_dir_all(&root).map_err(|e| e.to_string())
    }

    #[test]
    fn the_committed_pages_claim_no_more_than_measured() -> Result<(), String> {
        run(&Path::new(env!("CARGO_MANIFEST_DIR")).join(".."), true)
    }
}
