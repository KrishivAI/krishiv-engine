// SPDX-License-Identifier: Apache-2.0
//! The `[patch]` entries of the root `Cargo.toml` and their record in
//! `[[workspace.metadata.patches]]`: the upstream change that removes each patched
//! source and the date by which it is removed or decided again (ADR 0028).

use std::collections::BTreeSet;
use std::path::Path;

use serde::Deserialize;

use crate::quarantine::days;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    git: String,
    rev: String,
    upstream: String,
    until: String,
}

/// A patched source: repository and revision.
type Source = (String, String);

/// The listed rows and the sources the `[patch]` tables use.
fn parse(manifest: &str) -> Result<(Vec<Row>, BTreeSet<Source>), String> {
    let doc: toml::Table = toml::from_str(manifest).map_err(|e| format!("Cargo.toml: {e}"))?;
    let rows = doc
        .get("workspace")
        .and_then(|w| w.get("metadata"))
        .and_then(|m| m.get("patches"))
        .map(|p| Vec::<Row>::deserialize(p.clone()))
        .transpose()
        .map_err(|e| format!("Cargo.toml: [[workspace.metadata.patches]]: {e}"))?
        .unwrap_or_default();
    let mut used = BTreeSet::new();
    let tables = doc.get("patch").and_then(toml::Value::as_table);
    for (registry, table) in tables.into_iter().flatten() {
        let Some(table) = table.as_table() else {
            return Err(format!("Cargo.toml: [patch.{registry}] is not a table"));
        };
        for (name, dep) in table {
            let field = |k: &str| dep.get(k).and_then(toml::Value::as_str);
            let (Some(git), Some(rev)) = (field("git"), field("rev")) else {
                return Err(format!(
                    "Cargo.toml: [patch.{registry}] {name} must name a `git` repository and a `rev`"
                ));
            };
            used.insert((git.to_owned(), rev.to_owned()));
        }
    }
    Ok((rows, used))
}

/// Problems of the list against the `[patch]` tables.
fn problems(manifest: &str) -> Result<Vec<String>, String> {
    let (rows, used) = parse(manifest)?;
    let mut out = Vec::new();
    let mut listed = BTreeSet::new();
    for row in &rows {
        let source = (row.git.clone(), row.rev.clone());
        if !used.contains(&source) {
            out.push(format!(
                "Cargo.toml: patch list row {} {} matches no [patch] entry: remove it",
                row.git, row.rev
            ));
        }
        if !row.upstream.starts_with("https://") {
            out.push(format!(
                "Cargo.toml: patch list row {}: `upstream` must be the URL of the upstream change",
                row.git
            ));
        }
        if let Err(e) = days(&row.until) {
            out.push(format!(
                "Cargo.toml: patch list row {}: `until`: {e}",
                row.git
            ));
        }
        listed.insert(source);
    }
    for (git, rev) in used.difference(&listed) {
        out.push(format!(
            "Cargo.toml: [patch] source {git} {rev} has no [[workspace.metadata.patches]] row"
        ));
    }
    Ok(out)
}

/// The rows whose end date is before `today` (days since 1970-01-01).
fn expired_on(manifest: &str, today: i64) -> Result<Vec<String>, String> {
    let (rows, _) = parse(manifest)?;
    let mut out = Vec::new();
    for row in rows {
        if days(&row.until)? < today {
            out.push(format!("{} (until {})", row.git, row.until));
        }
    }
    Ok(out)
}

fn manifest(root: &Path) -> Result<String, String> {
    std::fs::read_to_string(root.join("Cargo.toml")).map_err(|e| format!("Cargo.toml: {e}"))
}

/// The `[patch]` sources and list rows that do not match each other.
///
/// A tree with no root `Cargo.toml` (a source fixture) has no patches.
///
/// # Errors
/// Returns an error when `Cargo.toml` cannot be read or parsed.
pub fn unlisted(root: &Path) -> Result<Vec<String>, String> {
    if !root.join("Cargo.toml").exists() {
        return Ok(Vec::new());
    }
    problems(&manifest(root)?)
}

/// The patches past their end date today.
///
/// # Errors
/// Returns an error when `Cargo.toml` cannot be read or parsed, or a date is not one.
pub fn expired(root: &Path) -> Result<Vec<String>, String> {
    expired_on(&manifest(root)?, crate::quarantine::today())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATCH: &str = "[patch.crates-io]\n\
        a = { git = \"https://example.org/f\", rev = \"abc\" }\n\
        b = { git = \"https://example.org/f\", rev = \"abc\" }\n";

    fn row(rev: &str, upstream: &str, until: &str) -> String {
        format!(
            "[[workspace.metadata.patches]]\ngit = \"https://example.org/f\"\nrev = \"{rev}\"\n\
             upstream = \"{upstream}\"\nuntil = \"{until}\"\n"
        )
    }

    fn found(manifest: &str) -> Vec<String> {
        problems(manifest).expect("parses")
    }

    #[test]
    fn one_row_covers_every_entry_of_its_source() {
        let m = row("abc", "https://example.org/pr/1", "2027-01-31") + PATCH;
        assert!(found(&m).is_empty(), "{:?}", found(&m));
        assert!(found("[workspace]\n").is_empty());
    }

    #[test]
    fn a_patch_without_a_row_and_a_row_without_a_patch_fail() {
        assert_eq!(found(PATCH).len(), 1);
        let stale = row("old", "https://example.org/pr/1", "2027-01-31") + PATCH;
        assert_eq!(found(&stale).len(), 2);
    }

    #[test]
    fn a_row_needs_an_upstream_url_and_a_date() {
        let m = row("abc", "later", "soon") + PATCH;
        assert_eq!(found(&m).len(), 2);
    }

    #[test]
    fn a_path_patch_is_refused() {
        let m = "[patch.crates-io]\na = { path = \"../a\" }\n";
        assert!(problems(m).is_err());
    }

    #[test]
    fn a_patch_expires_after_its_end_date() {
        let m = row("abc", "https://example.org/pr/1", "2027-01-31") + PATCH;
        let end = days("2027-01-31").expect("date");
        assert!(expired_on(&m, end).expect("parses").is_empty());
        assert_eq!(expired_on(&m, end + 1).expect("parses").len(), 1);
    }
}
