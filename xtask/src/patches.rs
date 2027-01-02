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
    git: Option<String>,
    rev: Option<String>,
    path: Option<String>,
    upstream: String,
    until: String,
}

/// A patched source: a repository and a revision, or a copy of a published crate under
/// `third_party/`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    Git(String, String),
    Path(String),
}

impl Source {
    /// The source that the three fields name, if they name exactly one that is allowed.
    fn new(git: Option<&str>, rev: Option<&str>, path: Option<&str>) -> Option<Self> {
        match (git, rev, path) {
            (Some(git), Some(rev), None) => Some(Self::Git(git.to_owned(), rev.to_owned())),
            (None, None, Some(path))
                if path.starts_with("third_party/") && !path.split('/').any(|p| p == "..") =>
            {
                Some(Self::Path(path.to_owned()))
            }
            _ => None,
        }
    }
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Git(git, rev) => write!(f, "{git} {rev}"),
            Self::Path(path) => f.write_str(path),
        }
    }
}

/// A list row, with the source it names.
type Listed = (Source, Row);

/// The listed rows and the sources the `[patch]` tables use.
fn parse(manifest: &str) -> Result<(Vec<Listed>, BTreeSet<Source>), String> {
    let doc: toml::Table = toml::from_str(manifest).map_err(|e| format!("Cargo.toml: {e}"))?;
    let rows = doc
        .get("workspace")
        .and_then(|w| w.get("metadata"))
        .and_then(|m| m.get("patches"))
        .map(|p| Vec::<Row>::deserialize(p.clone()))
        .transpose()
        .map_err(|e| format!("Cargo.toml: [[workspace.metadata.patches]]: {e}"))?
        .unwrap_or_default()
        .into_iter()
        .map(|r| {
            Source::new(r.git.as_deref(), r.rev.as_deref(), r.path.as_deref())
                .map(|source| (source, r))
                .ok_or_else(|| {
                    "Cargo.toml: [[workspace.metadata.patches]]: a row names `git` and `rev`, or a \
                     `path` under third_party/"
                        .to_owned()
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut used = BTreeSet::new();
    let tables = doc.get("patch").and_then(toml::Value::as_table);
    for (registry, table) in tables.into_iter().flatten() {
        let Some(table) = table.as_table() else {
            return Err(format!("Cargo.toml: [patch.{registry}] is not a table"));
        };
        for (name, dep) in table {
            let field = |k: &str| dep.get(k).and_then(toml::Value::as_str);
            let Some(source) = Source::new(field("git"), field("rev"), field("path")) else {
                return Err(format!(
                    "Cargo.toml: [patch.{registry}] {name} must name a `git` repository and a `rev`, \
                     or a `path` under third_party/"
                ));
            };
            used.insert(source);
        }
    }
    Ok((rows, used))
}

/// Problems of the list against the `[patch]` tables.
fn problems(manifest: &str) -> Result<Vec<String>, String> {
    let (rows, used) = parse(manifest)?;
    let mut out = Vec::new();
    let mut listed = BTreeSet::new();
    for (source, row) in &rows {
        if !used.contains(source) {
            out.push(format!(
                "Cargo.toml: patch list row {source} matches no [patch] entry: remove it"
            ));
        }
        if !row.upstream.starts_with("https://") {
            out.push(format!(
                "Cargo.toml: patch list row {source}: `upstream` must be the URL of the upstream \
                 change"
            ));
        }
        if let Err(e) = days(&row.until) {
            out.push(format!("Cargo.toml: patch list row {source}: `until`: {e}"));
        }
        listed.insert(source.clone());
    }
    for source in used.difference(&listed) {
        out.push(format!(
            "Cargo.toml: [patch] source {source} has no [[workspace.metadata.patches]] row"
        ));
    }
    Ok(out)
}

/// The rows whose end date is before `today` (days since 1970-01-01).
fn expired_on(manifest: &str, today: i64) -> Result<Vec<String>, String> {
    let (rows, _) = parse(manifest)?;
    let mut out = Vec::new();
    for (source, row) in rows {
        if days(&row.until)? < today {
            out.push(format!("{source} (until {})", row.until));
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
    let manifest = manifest(root)?;
    let mut out = problems(&manifest)?;
    for source in parse(&manifest)?.1 {
        if let Source::Path(path) = source
            && !stays_in_third_party(root, &path)
        {
            out.push(format!(
                "Cargo.toml: [patch] source {path}: it is missing, or it or a symlink in it \
                 leaves third_party/"
            ));
        }
    }
    Ok(out)
}

/// Whether the patched copy at `path`, with every symlink in it, resolves inside `third_party/`.
fn stays_in_third_party(root: &Path, path: &str) -> bool {
    fn links_stay(dir: &Path, inside: &Path) -> std::io::Result<bool> {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_symlink() && !entry.path().canonicalize()?.starts_with(inside) {
                return Ok(false);
            }
            if kind.is_dir() && !links_stay(&entry.path(), inside)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    let Ok(inside) = root.canonicalize().map(|r| r.join("third_party")) else {
        return false;
    };
    root.join(path)
        .canonicalize()
        .is_ok_and(|dir| dir.starts_with(&inside) && links_stay(&inside, &inside).unwrap_or(false))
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
    fn a_path_patch_outside_third_party_is_refused() {
        for path in ["../a", "crates/a", "third_party/../../a"] {
            let m = format!("[patch.crates-io]\na = {{ path = \"{path}\" }}\n");
            assert!(problems(&m).is_err(), "{path}");
        }
    }

    #[test]
    fn a_third_party_copy_needs_a_row_too() {
        let patch = "[patch.crates-io]\na = { path = \"third_party/a\" }\n";
        assert_eq!(found(patch).len(), 1);
        let listed = "[[workspace.metadata.patches]]\npath = \"third_party/a\"\n\
                      upstream = \"https://example.org/a\"\nuntil = \"2027-01-31\"\n"
            .to_owned()
            + patch;
        assert!(found(&listed).is_empty(), "{:?}", found(&listed));
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_out_of_third_party_is_refused() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().expect("tempdir");
        let at = |p: &str| root.path().join(p);
        std::fs::create_dir_all(at("third_party/a")).expect("dir");
        std::fs::create_dir_all(at("crates/a")).expect("dir");
        assert!(stays_in_third_party(root.path(), "third_party/a"));
        assert!(!stays_in_third_party(root.path(), "third_party/gone"));
        symlink("../crates/a", at("third_party/out")).expect("link");
        assert!(!stays_in_third_party(root.path(), "third_party/out"));
        symlink("../../crates/a", at("third_party/a/src")).expect("link");
        assert!(!stays_in_third_party(root.path(), "third_party/a"));
    }

    #[test]
    fn a_patch_expires_after_its_end_date() {
        let m = row("abc", "https://example.org/pr/1", "2027-01-31") + PATCH;
        let end = days("2027-01-31").expect("date");
        assert!(expired_on(&m, end).expect("parses").is_empty());
        assert_eq!(expired_on(&m, end + 1).expect("parses").len(), 1);
    }
}
