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
//! * A commit writes `v<N+1>.metadata.json` with an atomic no-replace step: the bytes go to a temporary file in the
//!   same directory, which is then hard-linked to the final name. A link fails when the name exists, so of two
//!   writers starting from the same version exactly one wins and the other gets
//!   `KRISHIV_ICEBERG_COMMIT_CONFLICT`, changing nothing. The hint is moved afterwards by a rename; a hint that
//!   could not be moved is logged and harmless, since readers follow later files.
//! * Writes go to local file systems only. The Iceberg spec deprecates this commit scheme and drops it in format
//!   v4, as unsafe on object stores (no atomic no-replace rename there); a warehouse on an object store refuses
//!   every commit with `KRISHIV_UNSUPPORTED_FEATURE`, pointing to the `sql` (SQLite) and `iceberg-rest` catalogs. Its
//!   reads are not in this build either: a catalog listing has no store client of the query to read through.
//! * Every directory and file is opened once and checked as what was opened (`crate::opened`): on Linux the
//!   entries below a directory are reached through its open descriptor, so a link swapped mid-walk cannot lead the
//!   walk out of the allowed folders.
//!
//! The calls block on the local file system.

use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::error::{
    KrishivError, KrishivIcebergCommitConflict, KrishivUnsupportedFeature,
};

use crate::location::LocationPolicy;
use crate::opened::{anchored, check_opened, failure};

#[cfg(test)]
mod tests;

/// The hint file in a table's `metadata/` directory.
const HINT: &str = "version-hint.text";
/// The most bytes of a hint read (a number).
const HINT_BYTES: u64 = 64;
/// The most versions past the hint followed in one load.
const MAX_FOLLOWED: u64 = 100_000;

/// Makes temporary names unique within the process.
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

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
    file: File,
    /// Entries below are reached through this path (the open descriptor on Linux).
    at: PathBuf,
}

/// Whether `part` names one directory entry: not empty, not `.` or `..`, no separator or NUL.
fn is_entry_name(part: &str) -> bool {
    !part.is_empty() && part != "." && part != ".." && !part.contains(['/', '\\', '\0'])
}

/// The `N` of `v<N>.metadata.json` or `v<N>.gz.metadata.json`.
fn version_of(name: &str) -> Option<u64> {
    let rest = name.strip_prefix('v')?;
    let digits = rest
        .strip_suffix(".gz.metadata.json")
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

    /// Whether the warehouse is on a local file system (the only place a commit is made).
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
        let file = match File::open(at) {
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
        Ok(Some(Dir { file, at }))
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

    /// Walks `parts` down from the warehouse, making each missing directory when `make` is set.
    fn walk(
        &self,
        parts: &[&str],
        make: bool,
        relation: &str,
    ) -> Result<Option<(Dir, PathBuf)>, KrishivError> {
        let (mut dir, mut shown) = self.open_root(relation)?;
        for part in parts {
            if !is_entry_name(part) {
                return Ok(None);
            }
            let at = dir.at.join(part);
            shown.push(part);
            if make {
                match std::fs::create_dir(&at) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(e) => {
                        return Err(failure(
                            &self.catalog,
                            relation,
                            format!("a directory of the table cannot be made ({})", e.kind()),
                        ));
                    }
                }
            }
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
            if is_dir && !self.is_table(&dir, &shown, &name, &relation)? {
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
            if is_dir && self.is_table(&dir, &shown, &name, &relation)? {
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
        let Some((parent, shown)) = self.walk(&outer, false, relation)? else {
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

    /// The `metadata/` directory of table `name` of `namespace`, making it when `make` is set.
    fn metadata_dir(
        &self,
        namespace: &[String],
        name: &str,
        make: bool,
        relation: &str,
    ) -> Result<Option<(Dir, PathBuf)>, KrishivError> {
        if namespace.is_empty() {
            return Ok(None);
        }
        let mut parts: Vec<&str> = namespace.iter().map(String::as_str).collect();
        parts.push(name);
        parts.push("metadata");
        self.walk(&parts, make, relation)
    }

    /// Whether the metadata file of `version` is in `dir` (either codec), and its name.
    fn version_file(dir: &Dir, version: u64) -> Option<String> {
        [
            format!("v{version}.metadata.json"),
            format!("v{version}.gz.metadata.json"),
        ]
        .into_iter()
        .find(|n| dir.at.join(n).is_file())
    }

    /// The version the hint names, `None` when it is missing or not a number.
    fn hint(&self, dir: &Dir, relation: &str) -> Result<Option<u64>, KrishivError> {
        let at = dir.at.join(HINT);
        let Ok(file) = File::open(&at) else {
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
        let Some((dir, shown)) = self.metadata_dir(namespace, name, false, &relation)? else {
            return Ok(None);
        };
        let Some(version) = self.version(&dir, &relation)? else {
            return Ok(None);
        };
        let Some(file) = Self::version_file(&dir, version) else {
            return Err(failure(
                &self.catalog,
                &relation,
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
        while followed < MAX_FOLLOWED && Self::version_file(dir, version + 1).is_some() {
            version += 1;
            followed += 1;
        }
        Ok(Some(version))
    }

    /// Commits `metadata` as version `base + 1` of table `name` of `namespace`, the table being at `base` (0 for
    /// a new table, whose directories are made). `snapshot_id` is the snapshot the commit adds, for the error.
    /// Returns the version written.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` when version `base + 1` exists (another writer committed first) or the
    /// table is not at `base`; `KRISHIV_UNSUPPORTED_FEATURE` on an object store (module docs);
    /// `KRISHIV_CATALOG_LOCATION_REFUSED`; `KRISHIV_CATALOG_FAILURE`.
    pub fn commit(
        &self,
        namespace: &[String],
        name: &str,
        base: u64,
        metadata: &[u8],
        snapshot_id: Option<i64>,
    ) -> Result<u64, KrishivError> {
        let relation = self.relation(namespace, Some(name));
        if let Root::ObjectStore(scheme) = &self.root {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "committing to the file-system catalog `{}` on an object store (`{scheme}`): its rename \
                     commit is unsafe there (the Iceberg spec deprecates it and drops it in format v4); keep the \
                     table in a `sql` (SQLite) or `iceberg-rest` catalog to write it",
                    self.catalog
                ),
            }
            .into());
        }
        let conflict = |message: &str| -> KrishivError {
            KrishivIcebergCommitConflict {
                table: relation.clone(),
                snapshot_id: snapshot_id.map_or_else(|| "none".to_owned(), |id| id.to_string()),
                conflicting_snapshot_id: "unknown".to_owned(),
                check: "metadata version".to_owned(),
                message: message.to_owned(),
                files: "the catalog was not changed".to_owned(),
            }
            .into()
        };
        if !is_entry_name(name)
            || namespace.is_empty()
            || !namespace.iter().all(|p| is_entry_name(p))
        {
            return Err(failure(
                &self.catalog,
                &relation,
                "its name cannot be a directory of the warehouse".to_owned(),
            ));
        }
        let Some((dir, _)) = self.metadata_dir(namespace, name, base == 0, &relation)? else {
            return Err(failure(
                &self.catalog,
                &relation,
                "its metadata directory cannot be opened".to_owned(),
            ));
        };
        let next = base + 1;
        if Self::version_file(&dir, next).is_some() {
            return Err(conflict(
                "another writer committed to the table first, so the version this commit started from is no \
                 longer its current one.",
            ));
        }
        if base > 0 && Self::version_file(&dir, base).is_none() {
            return Err(conflict(
                "the version this commit started from is not one the table has.",
            ));
        }
        let fail = |what: &str, e: &std::io::Error| {
            failure(&self.catalog, &relation, format!("{what} ({})", e.kind()))
        };
        let temp = self
            .write_temp(&dir, &format!("v{next}.metadata.json"), metadata)
            .map_err(|e| fail("its next metadata file cannot be written", &e))?;
        // The no-replace step: a link fails when the name exists, so only one writer makes version `next`.
        let linked = std::fs::hard_link(&temp, dir.at.join(format!("v{next}.metadata.json")));
        let _ = std::fs::remove_file(&temp);
        match linked {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(conflict(
                    "another writer committed to the table first, so the version this commit started from is \
                     no longer its current one.",
                ));
            }
            Err(e) => {
                return Err(fail(
                    "its next metadata file cannot be put in place without replacing one (the file system \
                     must support hard links)",
                    &e,
                ));
            }
        }
        if let Err(e) = dir.file.sync_all() {
            tracing::warn!(target: "krishiv::catalog", catalog = %self.catalog, table = %relation,
                error = %e.kind(), "the metadata directory could not be synced after a commit");
        }
        if let Err(e) = self.write_hint(&dir, next) {
            // Readers follow later files, so a stale hint costs a lookup, never a lost commit.
            tracing::warn!(target: "krishiv::catalog", catalog = %self.catalog, table = %relation,
                error = %e.kind(), "the version hint could not be moved after a commit");
        }
        Ok(next)
    }

    /// Writes `bytes` to a new temporary file in `dir` (synced) and returns where it is.
    fn write_temp(&self, dir: &Dir, purpose: &str, bytes: &[u8]) -> std::io::Result<PathBuf> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let name = format!(
            ".{purpose}.{}-{nanos}-{}.tmp",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let path = dir.at.join(name);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        if let Err(e) = written {
            let _ = std::fs::remove_file(&path);
            return Err(e);
        }
        Ok(path)
    }

    /// Moves the hint to `version` (Java writes the bare number).
    fn write_hint(&self, dir: &Dir, version: u64) -> std::io::Result<()> {
        let temp = self.write_temp(dir, HINT, version.to_string().as_bytes())?;
        let moved = std::fs::rename(&temp, dir.at.join(HINT));
        if moved.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        moved
    }
}
