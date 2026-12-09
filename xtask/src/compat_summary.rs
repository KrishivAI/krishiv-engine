// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask compat-summary`: one row per Spark conformance source — statements that match,
//! are unsupported, are intended divergences, are bugs, or are skipped. The failure counts come
//! from the committed known-failures files (`known-failures-cases/` for how many statements,
//! `known-failures-categories/` for the kind of each category); the statement total and the
//! excluded statements come from a golden report (`cargo xtask golden --out FILE`).
#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde_json::Value;

/// The kinds a category may have, in column order.
const KINDS: [&str; 3] = ["unsupported", "divergence", "bug"];

/// Counts for one conformance source.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Row {
    /// Statements the golden run counted.
    pub statements: u64,
    /// Statements skipped or in excluded files.
    pub skipped: u64,
    /// Failing statements per kind (`unsupported`, `divergence`, `bug`).
    pub by_kind: BTreeMap<String, u64>,
}

impl Row {
    /// Statements that pass.
    #[must_use]
    pub fn matching(&self) -> u64 {
        self.statements
            .saturating_sub(self.by_kind.values().sum::<u64>())
    }
}

fn read_json(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

fn json_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.is_dir() {
            json_files(&path, out)?;
        } else if path.extension().is_some_and(|x| x == "json") {
            out.push(path);
        }
    }
    out.sort();
    Ok(())
}

/// Builds a row from a golden report, a known-failures directory and the skipped count.
///
/// # Errors
/// Returns a message when a file does not parse, a case names a category with no file, or a
/// category's kind is not `unsupported`, `divergence` or `bug`.
pub fn build_row(report: &Value, known: &Path, skipped: Option<u64>) -> Result<Row, String> {
    let mut kinds = BTreeMap::new();
    let mut files = Vec::new();
    json_files(&known.join("known-failures-categories"), &mut files)?;
    for f in &files {
        let v = read_json(f)?;
        let name = v["category"]
            .as_str()
            .ok_or_else(|| format!("{}: no category", f.display()))?;
        let kind = v["kind"].as_str().unwrap_or_default();
        if !KINDS.contains(&kind) {
            return Err(format!(
                "{}: kind `{kind}` is not one of {KINDS:?}",
                f.display()
            ));
        }
        kinds.insert(name.to_owned(), kind.to_owned());
    }
    let mut row = Row {
        statements: report["totals"]["statements"].as_u64().unwrap_or(0),
        ..Row::default()
    };
    let mut cases = Vec::new();
    json_files(&known.join("known-failures-cases"), &mut cases)?;
    for f in &cases {
        let v = read_json(f)?;
        for (category, lines) in v["cases"].as_object().into_iter().flatten() {
            let kind = kinds
                .get(category)
                .ok_or_else(|| format!("{}: category `{category}` has no file", f.display()))?;
            *row.by_kind.entry(kind.clone()).or_default() +=
                lines.as_array().map_or(0, |a| a.len() as u64);
        }
    }
    row.skipped = skipped.unwrap_or_else(|| {
        report["exclusions"]["entries"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| e["statements"].as_u64())
            .sum()
    });
    Ok(row)
}

/// Statements in a `skips.json` (file → list of skipped statements).
///
/// # Errors
/// Returns a message when the file does not parse.
pub fn count_skips(path: &Path) -> Result<u64, String> {
    let v = read_json(path)?;
    Ok(v.as_object()
        .into_iter()
        .flatten()
        .map(|(_, l)| l.as_array().map_or(0, |a| a.len() as u64))
        .sum())
}

/// Renders the table for named rows.
#[must_use]
pub fn render(rows: &[(String, Row)]) -> String {
    let mut s = String::from(
        "| Source | Statements | Match | Unsupported | Intended divergence | Bug | Skipped |\n\
         | --- | ---: | ---: | ---: | ---: | ---: | ---: |\n",
    );
    for (name, r) in rows {
        let k = |kind: &str| r.by_kind.get(kind).copied().unwrap_or(0);
        let _ = writeln!(
            s,
            "| {name} | {} | {} | {} | {} | {} | {} |",
            r.statements,
            r.matching(),
            k("unsupported"),
            k("divergence"),
            k("bug"),
            r.skipped
        );
    }
    s
}

/// `cargo xtask compat-summary --report FILE --known DIR [--skips FILE] [--name TEXT]...`:
/// prints the table; repeat the group `--name N --report F --known D [--skips S]` per source.
///
/// # Errors
/// Returns a message for a bad flag, a missing value or an unreadable input.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let mut rows = Vec::new();
    let (mut name, mut report, mut known, mut skips): (
        Option<&str>,
        Option<&str>,
        Option<&str>,
        Option<&str>,
    ) = (None, None, None, None);
    let mut flush = |name: &mut Option<&str>,
                     report: &mut Option<&str>,
                     known: &mut Option<&str>,
                     skips: &mut Option<&str>|
     -> Result<(), String> {
        if let (Some(n), Some(r), Some(k)) = (name.take(), report.take(), known.take()) {
            let rep = read_json(&root.join(r))?;
            let sk = skips
                .take()
                .map(|p| count_skips(&root.join(p)))
                .transpose()?;
            rows.push((n.to_owned(), build_row(&rep, &root.join(k), sk)?));
        }
        Ok(())
    };
    let mut it = flags.iter();
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match *flag {
            "--name" => {
                flush(&mut name, &mut report, &mut known, &mut skips)?;
                name = Some(value);
            }
            "--report" => report = Some(value),
            "--known" => known = Some(value),
            "--skips" => skips = Some(value),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    flush(&mut name, &mut report, &mut known, &mut skips)?;
    if rows.is_empty() {
        return Err(
            "usage: compat-summary --name N --report FILE --known DIR [--skips FILE]...".to_owned(),
        );
    }
    print!("{}", render(&rows));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn match_is_what_no_kind_claims() {
        let mut r = Row {
            statements: 10,
            skipped: 2,
            ..Row::default()
        };
        r.by_kind.insert("bug".into(), 3);
        r.by_kind.insert("unsupported".into(), 1);
        assert_eq!(r.matching(), 6);
        let t = render(&[("x".into(), r)]);
        assert!(t.contains("| x | 10 | 6 | 1 | 0 | 3 | 2 |"), "{t}");
    }
}
