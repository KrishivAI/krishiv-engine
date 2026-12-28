// SPDX-License-Identifier: Apache-2.0
//! The names OpenLineage gives datasets: a table by the bucket and path it is stored at, as OpenLineage's
//! Spark listener names it, so that both engines' events meet on one node. A thing without a location or a
//! naming rule has no name here; it is left out, never guessed.

use std::collections::BTreeMap;

use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_common::redact::{REDACTED, redact};
use serde_json::{Value, json};

use super::facet;
use crate::events::SecurableRef;

/// What a dataset's symlink and a view's name need of a catalog's declaration.
#[derive(Debug, Clone)]
pub(super) struct CatalogName {
    /// The catalog's URI without credentials, query and fragment.
    uri: String,
    warehouse: Option<String>,
}

impl CatalogName {
    pub(super) fn new(uri: &str, warehouse: Option<&str>) -> Option<Self> {
        Some(Self {
            uri: bare_uri(uri)?,
            warehouse: warehouse
                .map(|w| w.trim_matches('/').to_owned())
                .filter(|w| !w.is_empty() && is_clean(w)),
        })
    }
}

/// A dataset of one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Dataset {
    pub(super) namespace: String,
    pub(super) name: String,
    /// The same table as its catalog names it: namespace and name.
    symlink: Option<(String, String)>,
    version: Option<String>,
    /// Two different versions were read, so no later one is taken.
    mixed: bool,
    table_uuid: Option<String>,
}

impl Dataset {
    /// The dataset of `r`; `written` for a write, whose path is not a pattern.
    pub(super) fn of(
        r: &SecurableRef,
        catalogs: &BTreeMap<String, CatalogName>,
        written: bool,
    ) -> Option<Self> {
        let catalog = r
            .catalog
            .as_ref()
            .and_then(|c| catalogs.get(&c.to_lowercase()));
        // `namespace.table`, quoted as Spark's `Identifier.toString`.
        let in_catalog = r.table.as_deref().map(|table| {
            let table = quote_if_needed(table, NameRule::Spark4);
            match r.schema.as_deref().filter(|s| !s.is_empty()) {
                Some(schema) => format!("{schema}.{table}"),
                None => table.into_owned(),
            }
        });
        let ((namespace, name), symlink) = match r.kind.as_str() {
            "table" => (
                of_location(r.location.as_deref()?)?,
                catalog.map(|c| c.uri.clone()).zip(in_catalog),
            ),
            "view" => {
                let catalog = catalog?;
                let view = in_catalog?;
                let name = match &catalog.warehouse {
                    Some(w) => format!("{w}/{view}"),
                    None => view,
                };
                ((catalog.uri.clone(), name), None)
            }
            "path" => {
                let named = match r.location.as_deref() {
                    Some(location) => of_location(location)?,
                    None => {
                        let path = r.name.strip_prefix('\'')?.strip_suffix('\'')?;
                        of_location(if written { path } else { without_glob(path) })?
                    }
                };
                (named, None)
            }
            _ => return None,
        };
        Some(Self {
            namespace,
            name,
            symlink,
            version: r.snapshot_id.clone(),
            mixed: false,
            table_uuid: r.table_uuid.clone(),
        })
    }

    pub(super) fn to_json(&self) -> Value {
        let mut facets = serde_json::Map::new();
        if let Some((namespace, name)) = &self.symlink {
            facets.insert(
                "symlinks".to_owned(),
                facet(
                    "1-0-1/SymlinksDatasetFacet",
                    json!({"identifiers": [{"namespace": namespace, "name": name, "type": "TABLE"}]}),
                ),
            );
        }
        if let Some(version) = &self.version {
            facets.insert(
                "version".to_owned(),
                facet(
                    "1-0-1/DatasetVersionDatasetFacet",
                    json!({"datasetVersion": version}),
                ),
            );
        }
        json!({"namespace": self.namespace, "name": self.name, "facets": facets})
    }
}

/// Adds `d` unless its dataset is there: by name, or by the table's own id. One read at two versions keeps
/// no version, since the event has room for one; a reference without a version (a table's own directory,
/// beside the table) leaves the other's.
pub(super) fn add(all: &mut Vec<Dataset>, d: Dataset) {
    let same = all.iter_mut().find(|x| {
        (x.namespace == d.namespace && x.name == d.name)
            || (x.table_uuid.is_some() && x.table_uuid == d.table_uuid)
    });
    match same {
        Some(x) => {
            x.mixed |= d.mixed || matches!((&x.version, &d.version), (Some(a), Some(b)) if a != b);
            x.version = if x.mixed {
                None
            } else {
                x.version.take().or(d.version)
            };
            if x.symlink.is_none() {
                x.symlink = d.symlink;
            }
        }
        None => all.push(d),
    }
}

/// Whether `text` holds nothing the redaction would take out, nor anything it took out before.
fn is_clean(text: &str) -> bool {
    redact(text) == text && !text.contains(REDACTED)
}

/// The namespace and name of the dataset stored at `location`.
fn of_location(location: &str) -> Option<(String, String)> {
    let location = location.trim();
    if !is_clean(location) {
        return None;
    }
    if location.starts_with('/') {
        return Some(local(location));
    }
    let (scheme, rest) = location.split_once(':')?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme == "file" {
        // `file:/p`, `file:///p`; one with a host is another machine's.
        let path = match rest.strip_prefix("//") {
            Some(p) => p.strip_prefix("localhost").unwrap_or(p),
            None => rest,
        };
        return path.starts_with('/').then(|| local(path));
    }
    let (authority, path) = rest.strip_prefix("//").map(|r| match r.split_once('/') {
        Some((a, p)) => (a, p),
        None => (r, ""),
    })?;
    let bucket = !authority.is_empty() && !authority.contains(['@', ':']);
    let container = authority
        .split_once('@')
        .is_some_and(|(c, host)| !c.is_empty() && !host.is_empty() && !authority.contains(':'));
    let namespace = match scheme.as_str() {
        "s3" | "s3a" | "s3n" if bucket => format!("s3://{authority}"),
        "gs" if bucket => format!("gs://{authority}"),
        "abfs" | "abfss" if container => format!("abfss://{authority}"),
        _ => return None,
    };
    let name = path.trim_matches('/');
    Some((
        namespace,
        if name.is_empty() { "/" } else { name }.to_owned(),
    ))
}

/// A local path; every leading slash but one goes, and the last ones.
fn local(path: &str) -> (String, String) {
    ("file".to_owned(), format!("/{}", path.trim_matches('/')))
}

/// The part of a path pattern above its first segment with a wildcard.
fn without_glob(path: &str) -> &str {
    match path.find(['*', '?', '{', '[']) {
        Some(at) => path
            .get(..at)
            .and_then(|p| p.rfind('/').and_then(|slash| p.get(..=slash)))
            .unwrap_or(""),
        None => path,
    }
}

/// `uri` without user info, query, fragment and `;` parameters; `None` if a secret is left in it.
fn bare_uri(uri: &str) -> Option<String> {
    let uri = uri.trim();
    let uri = uri.split(['?', '#', ';']).next().unwrap_or(uri);
    let bare = match uri.split_once("://") {
        Some((scheme, rest)) => {
            let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
            let host = authority.rsplit('@').next().unwrap_or(authority);
            format!("{scheme}://{host}{path}")
        }
        None => uri.to_owned(),
    };
    let bare = bare.trim_end_matches('/');
    (!bare.is_empty() && is_clean(bare)).then(|| bare.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(location: &str) -> Option<(String, String)> {
        of_location(location)
    }

    fn some(namespace: &str, name: &str) -> Option<(String, String)> {
        Some((namespace.to_owned(), name.to_owned()))
    }

    #[test]
    fn a_location_is_its_bucket_and_path() {
        for scheme in ["s3", "s3a", "s3n", "S3A"] {
            assert_eq!(
                named(&format!("{scheme}://lake/db/t/")),
                some("s3://lake", "db/t")
            );
        }
        assert_eq!(named("gs://lake/t"), some("gs://lake", "t"));
        assert_eq!(named("s3://lake"), some("s3://lake", "/"));
        assert_eq!(
            named("abfs://c@acct.dfs.core.windows.net/a/b"),
            some("abfss://c@acct.dfs.core.windows.net", "a/b")
        );
        for local in [
            "/w/t",
            "/w/t/",
            "file:/w/t",
            "file:///w/t",
            "file://localhost/w/t",
        ] {
            assert_eq!(named(local), some("file", "/w/t"), "{local}");
        }
    }

    #[test]
    fn a_location_without_a_naming_rule_has_no_name() {
        for location in [
            "",
            "t",
            "a/b",
            "hdfs://nn:8020/t",
            "file://other-host/t",
            "s3:/t",
            "s3:///t",
            "s3://key:secret@lake/t",
            "s3://key@lake/t",
            "abfss://acct.dfs.core.windows.net/t",
        ] {
            assert_eq!(named(location), None, "{location}");
        }
        assert_eq!(named(&format!("s3://lake/{REDACTED}/t")), None);
    }

    #[test]
    fn a_path_pattern_is_cut_above_its_first_wildcard() {
        assert_eq!(without_glob("s3://b/in/2026-*/x.csv"), "s3://b/in/");
        assert_eq!(without_glob("/in/{a,b}"), "/in/");
        assert_eq!(without_glob("/in/a.csv"), "/in/a.csv");
        assert_eq!(without_glob("*.csv"), "");
    }

    #[test]
    fn a_catalog_uri_loses_its_credentials_and_parameters() {
        assert_eq!(
            bare_uri("https://u:p@w@cat.example/api/?token=x#f").as_deref(),
            Some("https://cat.example/api")
        );
        assert_eq!(
            bare_uri("jdbc:postgresql://u:p@db/cat;password=x").as_deref(),
            Some("jdbc:postgresql://db/cat")
        );
        assert_eq!(bare_uri(" "), None);
    }
}
