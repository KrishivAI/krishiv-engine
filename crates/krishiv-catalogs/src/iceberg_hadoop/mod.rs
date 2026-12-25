// SPDX-License-Identifier: Apache-2.0
//! `HadoopWarehouse`: Apache Iceberg's file-system ("Hadoop") catalog layout, the one Spark's `HadoopCatalog`
//! (`type = hadoop`) reads and writes, with no catalog server (IF-2a PR 2, design `0.4-hms-glue.md` §6, K6).
//!
//! * A namespace is a directory under the warehouse, one level per part (`<warehouse>/a/b`). A table is a
//!   directory whose `metadata/` holds at least one `*.metadata.json` (Java's `HadoopCatalog.isTableDir`); any other
//!   directory is a namespace.
//! * A table's current version is the number in `metadata/version-hint.text`; a missing or unreadable hint falls
//!   back to the highest `v<N>.metadata.json` in the directory, and a later `v<N+1>` than the hint names is
//!   followed (a writer that stopped between its commit and the hint), as `HadoopTableOperations` does. Version 0
//!   with no file is no table.
//! * A commit links a staged metadata file to the next version's name (`commit.rs`). An object-store warehouse is
//!   neither read nor written in this build: a catalog listing has no store client of the query to read through, and
//!   a store without an atomic create would lose commits.
//! * Every directory and file is opened once and checked as what was opened (`crate::opened`): on Linux the
//!   entries below a directory are reached through its open descriptor, so a link swapped mid-walk cannot lead the
//!   walk out of the allowed folders.
//!
//! The calls block on the local file system.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

use crate::location::LocationPolicy;
use crate::opened::{anchored, check_opened, failure, open_nonblocking};

mod commit;
#[cfg(test)]
mod commit_tests;
#[cfg(test)]
mod tests;

pub(crate) use commit::HadoopCommit;

/// The hint file in a table's `metadata/` directory.
pub(crate) const HINT: &str = "version-hint.text";
/// The most bytes of a hint read (a number).
pub(crate) const HINT_BYTES: u64 = 64;
/// The most versions past the hint followed in one load.
pub(crate) const MAX_FOLLOWED: u64 = 100_000;

/// Where the warehouse is.
#[derive(Debug, Clone)]
enum Root {
    /// An absolute local directory.
    Local(PathBuf),
    /// An object store; only its scheme is kept, for the refusal.
    ObjectStore(String),
}

/// A table's current metadata file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CurrentMetadata {
    /// Its version, the `N` of `v<N>.metadata.json`.
    pub version: u64,
    /// Its path under the warehouse.
    pub path: PathBuf,
}

/// An Iceberg file-system catalog over one warehouse (module docs).
pub struct HadoopWarehouse {
    catalog: String,
    root: Root,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
}

impl std::fmt::Debug for HadoopWarehouse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HadoopWarehouse")
            .field("catalog", &self.catalog)
            .field("local", &self.is_local())
            .finish_non_exhaustive()
    }
}

/// An open directory and the path that reaches entries inside it.
struct Dir {
    /// Held open: `at` reaches the entries through this descriptor on Linux.
    held: File,
    /// Entries below are reached through this path (the open descriptor on Linux).
    at: PathBuf,
}

/// Whether `part` names one directory entry: not empty, not `.` or `..`, no separator or NUL.
fn is_entry_name(part: &str) -> bool {
    !part.is_empty() && part != "." && part != ".." && !part.contains(['/', '\\', '\0'])
}

/// The `N` of `v<N>.metadata.json` or `v<N>.gz.metadata.json`.
pub(crate) fn version_of(name: &str) -> Option<u64> {
    let rest = name.strip_prefix('v')?;
    let digits = rest
        .strip_suffix(".gz.metadata.json")
        .or_else(|| rest.strip_suffix(".metadata.json.gz"))
        .or_else(|| rest.strip_suffix(".metadata.json"))?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

impl HadoopWarehouse {
    /// The catalog `catalog` over `warehouse`: an absolute path, `file:/path`, `file:///path`, or an object-store
    /// URL (`scheme://bucket/...`). `policy` decides which local folders may be opened.
    ///
    /// # Errors
    /// The reason `warehouse` is refused: a relative path, a `..` segment, `file://host/...`, or a URL with no host.
    pub fn new(
        catalog: impl Into<String>,
        warehouse: &str,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
    ) -> Result<Self, &'static str> {
        let root = Self::root(warehouse)?;
        Ok(Self {
            catalog: catalog.into(),
            root,
            policy,
        })
    }

    fn root(warehouse: &str) -> Result<Root, &'static str> {
        let lower = warehouse.get(..5).map(str::to_ascii_lowercase);
        let path = if lower.as_deref() == Some("file:") {
            let rest = warehouse.get(5..).unwrap_or_default();
            match rest.strip_prefix("//") {
                Some(p) if p.starts_with('/') => p,
                Some(_) => {
                    return Err("a file: warehouse names a local absolute path (file:///path)");
                }
                None => rest,
            }
        } else if let Some((scheme, rest)) = warehouse.split_once("://") {
            let scheme_ok = scheme
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
            let host = rest.split('/').next().unwrap_or_default();
            if !scheme_ok || host.is_empty() {
                return Err("an object-store warehouse is scheme://bucket/path");
            }
            return Ok(Root::ObjectStore(scheme.to_ascii_lowercase()));
        } else {
            warehouse
        };
        if !path.starts_with('/') {
            return Err("a warehouse is an absolute path or a URL");
        }
        if path.split('/').any(|s| s == "..") || path.contains('\0') {
            return Err("a warehouse path has no .. segment");
        }
        Ok(Root::Local(PathBuf::from(path)))
    }

    /// Whether the warehouse is on a local file system (the only kind this catalog reads).
    #[must_use]
    pub fn is_local(&self) -> bool {
        matches!(self.root, Root::Local(_))
    }

    /// The local warehouse directory, `None` on an object store.
    #[must_use]
    pub fn local_root(&self) -> Option<&Path> {
        match &self.root {
            Root::Local(p) => Some(p),
            Root::ObjectStore(_) => None,
        }
    }

    fn relation(&self, namespace: &[String], name: Option<&str>) -> String {
        std::iter::once(self.catalog.as_str())
            .chain(namespace.iter().map(String::as_str))
            .chain(name)
            .map(|p| format!("`{}`", p.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn local(&self) -> Result<&Path, KrishivError> {
        match &self.root {
            Root::Local(p) => Ok(p),
            Root::ObjectStore(scheme) => Err(KrishivUnsupportedFeature {
                feature: format!(
                    "reading the file-system catalog `{}` from an object store (`{scheme}`): a file-system \
                     catalog is read from a local warehouse; use a `sql` or `iceberg-rest` catalog for tables \
                     on an object store",
                    self.catalog
                ),
            }
            .into()),
        }
    }

    /// Opens directory `path` (reached as `at`) and checks what was opened; `None` when it is not there or is
    /// not a directory.
    fn open_dir(
        &self,
        at: &Path,
        shown: &Path,
        relation: &str,
    ) -> Result<Option<Dir>, KrishivError> {
        let file = match open_nonblocking(at) {
            Ok(f) => f,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(None);
            }
            Err(e) => {
                return Err(failure(
                    &self.catalog,
                    relation,
                    format!(
                        "a directory of its warehouse cannot be opened ({})",
                        e.kind()
                    ),
                ));
            }
        };
        check_opened(
            &self.catalog,
            &file,
            shown,
            relation,
            &*self.policy,
            "warehouse directory",
        )?;
        match file.metadata() {
            Ok(m) if m.is_dir() => {}
            _ => return Ok(None),
        }
        let at = anchored(&file, at);
        Ok(Some(Dir { held: file, at }))
    }

    /// The warehouse directory, which must exist.
    fn open_root(&self, relation: &str) -> Result<(Dir, PathBuf), KrishivError> {
        let root = self.local()?;
        match self.open_dir(root, root, relation)? {
            Some(dir) => Ok((dir, root.to_path_buf())),
            None => Err(failure(
                &self.catalog,
                relation,
                "its warehouse directory does not exist".to_owned(),
            )),
        }
    }

    /// Walks `parts` down from the warehouse.
    fn walk(&self, parts: &[&str], relation: &str) -> Result<Option<(Dir, PathBuf)>, KrishivError> {
        let (mut dir, mut shown) = self.open_root(relation)?;
        for part in parts {
            if !is_entry_name(part) {
                return Ok(None);
            }
            let at = dir.at.join(part);
            shown.push(part);
            match self.open_dir(&at, &shown, relation)? {
                Some(next) => dir = next,
                None => return Ok(None),
            }
        }
        Ok(Some((dir, shown)))
    }

    /// The names of the entries of `dir`, with whether each is a directory (links followed), sorted.
    fn entries(&self, dir: &Dir, relation: &str) -> Result<Vec<(String, bool)>, KrishivError> {
        let fail = |e: std::io::Error| {
            failure(
                &self.catalog,
                relation,
                format!(
                    "a directory of its warehouse cannot be listed ({})",
                    e.kind()
                ),
            )
        };
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&dir.at).map_err(fail)? {
            let entry = entry.map_err(fail)?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let is_dir = std::fs::metadata(dir.at.join(&name)).is_ok_and(|m| m.is_dir());
            out.push((name, is_dir));
        }
        out.sort();
        Ok(out)
    }

    /// Whether directory `name` of `dir` (shown as `shown`) is a table: its `metadata/` holds a `*.metadata.json`.
    fn is_table(
        &self,
        dir: &Dir,
        shown: &Path,
        name: &str,
        relation: &str,
    ) -> Result<bool, KrishivError> {
        let at = dir.at.join(name).join("metadata");
        let Some(meta) = self.open_dir(&at, &shown.join(name).join("metadata"), relation)? else {
            return Ok(false);
        };
        Ok(self
            .entries(&meta, relation)?
            .iter()
            .any(|(n, is_dir)| !is_dir && n.ends_with(".metadata.json")))
    }

    /// [`Self::is_table`] for a listing: `None` for an entry that leads out of the allowed folders, which is
    /// logged and left out so one bad link does not hide the others (naming it is still refused). A folder
    /// that cannot be opened or listed for another reason, such as its permissions, fails the listing: what it
    /// holds is unknown, and leaving it out would show a part of the catalog as the whole of it.
    fn listed_as(
        &self,
        dir: &Dir,
        shown: &Path,
        name: &str,
        relation: &str,
    ) -> Result<Option<bool>, KrishivError> {
        // The entry itself is opened and checked first: a link out need hold no `metadata/`.
        let found = self
            .open_dir(&dir.at.join(name), &shown.join(name), relation)
            .and_then(|entry| {
                entry
                    .map(|_| self.is_table(dir, shown, name, relation))
                    .transpose()
            });
        match found {
            Ok(table) => Ok(table),
            Err(e) if e.error_class().name() == "KRISHIV_CATALOG_LOCATION_REFUSED" => {
                tracing::warn!(target: "krishiv::catalog", catalog = %self.catalog, entry = %name,
                    "left out of a listing: it leads out of the allowed folders");
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// The namespaces directly inside `parent` (the warehouse when empty), or `None` when `parent` is no
    /// namespace.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` for a directory outside the allowed folders; `KRISHIV_CATALOG_FAILURE`;
    /// `KRISHIV_UNSUPPORTED_FEATURE` on an object store.
    pub fn list_namespaces(
        &self,
        parent: &[String],
    ) -> Result<Option<Vec<Vec<String>>>, KrishivError> {
        let relation = self.relation(parent, None);
        let Some((dir, shown)) = self.namespace_dir(parent, &relation)? else {
            return Ok(None);
        };
        let mut out = Vec::new();
        for (name, is_dir) in self.entries(&dir, &relation)? {
            if is_dir && self.listed_as(&dir, &shown, &name, &relation)? == Some(false) {
                let mut ns = parent.to_vec();
                ns.push(name);
                out.push(ns);
            }
        }
        Ok(Some(out))
    }

    /// The tables of `namespace`, or `None` when it is no namespace.
    ///
    /// # Errors
    /// As [`Self::list_namespaces`].
    pub fn list_tables(&self, namespace: &[String]) -> Result<Option<Vec<String>>, KrishivError> {
        if namespace.is_empty() {
            return Ok(None);
        }
        let relation = self.relation(namespace, None);
        let Some((dir, shown)) = self.namespace_dir(namespace, &relation)? else {
            return Ok(None);
        };
        let mut out = Vec::new();
        for (name, is_dir) in self.entries(&dir, &relation)? {
            if is_dir && self.listed_as(&dir, &shown, &name, &relation)? == Some(true) {
                out.push(name);
            }
        }
        Ok(Some(out))
    }

    /// The directory of namespace `namespace` (the warehouse when empty), `None` when it is missing or a table.
    fn namespace_dir(
        &self,
        namespace: &[String],
        relation: &str,
    ) -> Result<Option<(Dir, PathBuf)>, KrishivError> {
        let Some((last, outer)) = namespace.split_last() else {
            return Ok(Some(self.open_root(relation)?));
        };
        let outer: Vec<&str> = outer.iter().map(String::as_str).collect();
        let Some((parent, shown)) = self.walk(&outer, relation)? else {
            return Ok(None);
        };
        if !is_entry_name(last) || self.is_table(&parent, &shown, last, relation)? {
            return Ok(None);
        }
        let at = parent.at.join(last.as_str());
        Ok(self
            .open_dir(&at, &shown.join(last.as_str()), relation)?
            .map(|d| (d, shown.join(last.as_str()))))
    }

    /// The `metadata/` directory of table `name` of `namespace`.
    fn metadata_dir(
        &self,
        namespace: &[String],
        name: &str,
        relation: &str,
    ) -> Result<Option<(Dir, PathBuf)>, KrishivError> {
        if namespace.is_empty() {
            return Ok(None);
        }
        let mut parts: Vec<&str> = namespace.iter().map(String::as_str).collect();
        parts.push(name);
        parts.push("metadata");
        self.walk(&parts, relation)
    }

    /// Whether the metadata file of `version` is in `dir` (either codec), and its name.
    fn version_file(dir: &Dir, version: u64) -> Option<String> {
        [
            format!("v{version}.metadata.json"),
            format!("v{version}.gz.metadata.json"),
            format!("v{version}.metadata.json.gz"),
        ]
        .into_iter()
        .find(|n| dir.at.join(n).is_file())
    }

    /// The version the hint names, `None` when it is missing or not a number.
    fn hint(&self, dir: &Dir, relation: &str) -> Result<Option<u64>, KrishivError> {
        let at = dir.at.join(HINT);
        let Ok(file) = open_nonblocking(&at) else {
            return Ok(None);
        };
        check_opened(
            &self.catalog,
            &file,
            &at,
            relation,
            &*self.policy,
            "version hint",
        )?;
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            return Err(failure(
                &self.catalog,
                relation,
                "its version hint is not a regular file".to_owned(),
            ));
        }
        let mut text = String::new();
        if file.take(HINT_BYTES).read_to_string(&mut text).is_err() {
            return Ok(None);
        }
        Ok(text.trim().parse().ok())
    }

    /// The current metadata file of table `name` of `namespace`, or `None` when there is no such table.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` when the hint names a version whose file is missing; as
    /// [`Self::list_namespaces`] otherwise.
    pub fn current(
        &self,
        namespace: &[String],
        name: &str,
    ) -> Result<Option<CurrentMetadata>, KrishivError> {
        let relation = self.relation(namespace, Some(name));
        if !is_entry_name(name) {
            return Ok(None);
        }
        let Some((dir, shown)) = self.metadata_dir(namespace, name, &relation)? else {
            return Ok(None);
        };
        self.current_in(&dir, &shown, &relation)
    }

    /// The current metadata file of the table whose directory is the warehouse root itself (a table opened by its
    /// path), or `None` when the directory is missing or holds no table. `relation` is how errors name the table.
    ///
    /// # Errors
    /// As [`Self::current`].
    pub fn current_at_root(&self, relation: &str) -> Result<Option<CurrentMetadata>, KrishivError> {
        let root = self.local()?;
        let Some(table) = self.open_dir(root, root, relation)? else {
            return Ok(None);
        };
        let shown = root.join("metadata");
        let Some(dir) = self.open_dir(&table.at.join("metadata"), &shown, relation)? else {
            return Ok(None);
        };
        self.current_in(&dir, &shown, relation)
    }

    /// The current metadata file of the open metadata directory `dir`, which the caller names `shown`.
    fn current_in(
        &self,
        dir: &Dir,
        shown: &Path,
        relation: &str,
    ) -> Result<Option<CurrentMetadata>, KrishivError> {
        let Some(version) = self.version(dir, relation)? else {
            return Ok(None);
        };
        let Some(file) = Self::version_file(dir, version) else {
            return Err(failure(
                &self.catalog,
                relation,
                format!(
                    "the metadata file of version {version}, which its version hint names, is missing"
                ),
            ));
        };
        Ok(Some(CurrentMetadata {
            version,
            path: shown.join(file),
        }))
    }

    /// The table's current version: the hint, or the highest file without one, then any later file followed.
    fn version(&self, dir: &Dir, relation: &str) -> Result<Option<u64>, KrishivError> {
        let mut version = match self.hint(dir, relation)? {
            Some(v) => v,
            None => self
                .entries(dir, relation)?
                .iter()
                .filter_map(|(n, _)| version_of(n))
                .max()
                .unwrap_or(0),
        };
        if version == 0 && Self::version_file(dir, 0).is_none() {
            // Version 0 with no file: Java's "table does not exist", unless a writer already made version 1.
            if Self::version_file(dir, 1).is_none() {
                return Ok(None);
            }
        }
        let mut followed = 0;
        // A shared warehouse can name the last `u64` there is: nothing follows it.
        while let Some(next) = version
            .checked_add(1)
            .filter(|&n| Self::version_file(dir, n).is_some())
        {
            if followed == MAX_FOLLOWED {
                return Err(failure(
                    &self.catalog,
                    relation,
                    format!("its version hint is more than {MAX_FOLLOWED} versions behind"),
                ));
            }
            version = next;
            followed += 1;
        }
        Ok(Some(version))
    }
}
