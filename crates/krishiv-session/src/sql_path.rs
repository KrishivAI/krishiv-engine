// SPDX-License-Identifier: Apache-2.0
//! The session SQL path (`SET PATH`): the stored entries, the expansion of
//! `DEFAULT_PATH`, `SYSTEM_PATH` and `PATH`, and the duplicate check.

use krishiv_common::error::{DuplicateSqlPathEntry, KrishivError};
use krishiv_common::sql_path::{PathElement, parse_conf, render};

/// One stored path entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry {
    /// A schema, as its parts (case kept as written).
    Schema(Vec<String>),
    /// The current schema, resolved whenever the path is read.
    CurrentSchema,
}

impl Entry {
    /// The entry's parts; the current schema is `current`, the session's
    /// catalog and namespace (`[system]` under `USE system`).
    pub(crate) fn parts(&self, current: &[String]) -> Vec<String> {
        match self {
            Self::Schema(parts) => parts.clone(),
            Self::CurrentSchema => current.to_vec(),
        }
    }
}

fn system(name: &str) -> Entry {
    Entry::Schema(vec!["system".to_owned(), name.to_owned()])
}

/// What `DEFAULT_PATH` expands to under `krishiv.sql.defaultPath`.
pub(crate) fn default_entries(conf: &str) -> Vec<Entry> {
    match parse_conf(conf) {
        Some(elements) if !elements.is_empty() => {
            // The configuration cannot hold `PATH`, and `DEFAULT_PATH` inside
            // it would recurse; both were refused when it was set.
            elements.iter().flat_map(|e| one(e, &[], "")).collect()
        }
        _ => vec![system("builtin"), system("session"), Entry::CurrentSchema],
    }
}

fn one(element: &PathElement, live: &[Entry], default_conf: &str) -> Vec<Entry> {
    match element {
        PathElement::Schema(parts) => vec![Entry::Schema(parts.clone())],
        PathElement::CurrentSchema { .. } => vec![Entry::CurrentSchema],
        PathElement::SystemPath => vec![system("builtin")],
        PathElement::DefaultPath => default_entries(default_conf),
        PathElement::Path => live.to_vec(),
    }
}

/// `entries` as a value of `krishiv.sql.defaultPath`: [`default_entries`] reads them back.
#[cfg(feature = "delta")]
pub(crate) fn conf_text(entries: &[Entry]) -> String {
    let texts: Vec<String> = entries
        .iter()
        .map(|entry| match entry {
            Entry::Schema(parts) => render(parts),
            Entry::CurrentSchema => "current_schema".to_owned(),
        })
        .collect();
    texts.join(", ")
}

/// Expands `elements` against the `live` path; two entries naming one
/// namespace (also after expansion) are `DUPLICATE_SQL_PATH_ENTRY`.
pub(crate) fn expand(
    elements: &[PathElement],
    live: &[Entry],
    default_conf: &str,
    current: &[String],
) -> Result<Vec<Entry>, KrishivError> {
    let mut out: Vec<Entry> = Vec::new();
    for element in elements {
        for entry in one(element, live, default_conf) {
            let key = |e: &Entry| -> Vec<String> {
                e.parts(current).iter().map(|p| p.to_lowercase()).collect()
            };
            if out.iter().any(|e| key(e) == key(&entry)) {
                let path_entry = match (&entry, element) {
                    (Entry::CurrentSchema, _) => "current_schema".to_owned(),
                    (Entry::Schema(parts), _) => render(parts),
                };
                return Err(DuplicateSqlPathEntry { path_entry }.into());
            }
            out.push(entry);
        }
    }
    Ok(out)
}
