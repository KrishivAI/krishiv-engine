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
    /// Statements no known-failures entry claims. This is "not known to fail", not "checked equal":
    /// setup statements count here, and an expected error without an error class is compared by
    /// text only.
    #[must_use]
    pub fn matching(&self) -> u64 {
        self.statements
            .saturating_sub(self.by_kind.values().sum::<u64>())
    }

    /// Statements the known-failures files claim.
    #[must_use]
    pub fn failing(&self) -> u64 {
        self.by_kind.values().sum()
    }
}

pub(crate) fn read_json(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

pub(crate) fn json_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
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
    if row.failing() > row.statements {
        return Err(format!(
            "{}: {} failing statements but the report counted {}: the report and the \
             known-failures files are from different runs",
            known.display(),
            row.failing(),
            row.statements
        ));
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
        "| Source | Statements | Not failing | Unsupported | Intended divergence | Bug | Skipped |\n\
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
        let group = (name.take(), report.take(), known.take());
        if group == (None, None, None) {
            return Ok(());
        }
        if let (Some(n), Some(r), Some(k)) = group {
            let rep = read_json(&root.join(r))?;
            let sk = skips
                .take()
                .map(|p| count_skips(&root.join(p)))
                .transpose()?;
            rows.push((n.to_owned(), build_row(&rep, &root.join(k), sk)?));
            Ok(())
        } else {
            Err("each source needs --name, --report and --known".to_owned())
        }
    };
    let (mut out, mut check): (Option<&str>, Option<&str>) = (None, None);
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
            "--out" => out = Some(value),
            "--check" => check = Some(value),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    flush(&mut name, &mut report, &mut known, &mut skips)?;
    if rows.is_empty() {
        return Err(
            "usage: compat-summary --name N --report FILE --known DIR [--skips FILE]...".to_owned(),
        );
    }
    let page = page(&render(&rows));
    match (out, check) {
        (Some(_), Some(_)) => Err("--out and --check are exclusive".to_owned()),
        (Some(f), None) => {
            let path = root.join(f);
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir).map_err(|e| format!("{f}: {e}"))?;
            }
            std::fs::write(path, page).map_err(|e| format!("{f}: {e}"))
        }
        (None, Some(f)) => {
            let have = std::fs::read_to_string(root.join(f)).map_err(|e| format!("{f}: {e}"))?;
            if have == page {
                Ok(())
            } else {
                Err(format!(
                    "{f} is stale: regenerate it with `cargo xtask compat-summary ... --out {f}`"
                ))
            }
        }
        (None, None) => {
            print!("{page}");
            Ok(())
        }
    }
}

/// The committed page: a heading, what the columns mean and the table.
#[must_use]
pub fn page(table: &str) -> String {
    format!(
        "<!-- Generated by `cargo xtask compat-summary`; do not edit. -->\n\n\
         # Spark conformance summary\n\n\
         How many statements of each vendored conformance source Krishiv answers as Spark does.\n\
         *Not failing* is every statement no known-failures case claims; the other columns count the\n\
         known failures by the kind of their category (see the `kind` field of the files under\n\
         `known-failures-categories`); *Skipped* are statements excluded from the run.\n\n\
         {table}"
    )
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

    fn known_dir(failing: usize) -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        let cats = d.path().join("known-failures-categories");
        let cases = d.path().join("known-failures-cases");
        std::fs::create_dir_all(&cats).unwrap();
        std::fs::create_dir_all(&cases).unwrap();
        std::fs::write(cats.join("c.json"), r#"{"category":"c","kind":"bug"}"#).unwrap();
        let lines: Vec<String> = (0..failing).map(|i| format!("\"{i}\"")).collect();
        std::fs::write(
            cases.join("f.json"),
            format!(r#"{{"cases":{{"c":[{}]}}}}"#, lines.join(",")),
        )
        .unwrap();
        d
    }

    #[test]
    fn build_row_counts_by_kind_and_skips() {
        let d = known_dir(2);
        let rep = serde_json::json!({"totals":{"statements":5},
            "exclusions":{"entries":[{"statements":3},{"statements":4}]}});
        let r = build_row(&rep, d.path(), None).unwrap();
        assert_eq!((r.statements, r.failing(), r.skipped), (5, 2, 7));
        assert_eq!(build_row(&rep, d.path(), Some(1)).unwrap().skipped, 1);
    }

    #[test]
    fn a_report_smaller_than_the_failures_is_refused() {
        let d = known_dir(3);
        let rep = serde_json::json!({"totals":{"statements":2}});
        assert!(
            build_row(&rep, d.path(), None)
                .unwrap_err()
                .contains("different runs")
        );
    }

    #[test]
    fn an_unknown_kind_or_category_is_refused() {
        let d = known_dir(1);
        std::fs::write(
            d.path().join("known-failures-categories/c.json"),
            r#"{"category":"c","kind":"meh"}"#,
        )
        .unwrap();
        let rep = serde_json::json!({"totals":{"statements":5}});
        assert!(build_row(&rep, d.path(), None).is_err());
    }

    #[test]
    fn count_skips_sums_lists() {
        let d = tempfile::tempdir().unwrap();
        let f = d.path().join("skips.json");
        std::fs::write(&f, r#"{"a.slt":["x","y"],"b.slt":["z"]}"#).unwrap();
        assert_eq!(count_skips(&f).unwrap(), 3);
    }

    #[test]
    fn run_refuses_an_incomplete_group_and_no_input() {
        let root = Path::new(".");
        assert!(run(root, &["--name", "x", "--report", "r.json"]).is_err());
        assert!(run(root, &[]).is_err());
        assert!(run(root, &["--bogus", "1"]).is_err());
        assert!(run(root, &["--name"]).is_err());
    }

    #[test]
    fn out_writes_the_page_and_check_detects_a_stale_one() {
        let known = known_dir(1);
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join("r.json"),
            r#"{"totals":{"statements":5},"exclusions":{"entries":[]}}"#,
        )
        .unwrap();
        let k = known.path().to_str().unwrap();
        let group = |mode: &'static str| {
            vec![
                "--name", "s", "--report", "r.json", "--known", k, mode, "page.md",
            ]
        };
        let root = d.path();
        run(root, &group("--out")).unwrap();
        let text = std::fs::read_to_string(root.join("page.md")).unwrap();
        assert!(
            text.starts_with("<!-- Generated") && text.contains("| s | 5 | 4 | 0 | 0 | 1 | 0 |")
        );
        run(root, &group("--check")).unwrap();
        std::fs::write(root.join("page.md"), "old").unwrap();
        assert!(run(root, &group("--check")).unwrap_err().contains("stale"));
    }
}
