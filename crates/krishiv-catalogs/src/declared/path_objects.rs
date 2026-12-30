// SPDX-License-Identifier: Apache-2.0
//! Iceberg tables opened by their path on an object store: [`ObjectRoot`], what the files of one are confined to,
//! [`find`], its current version, and [`ObjectPointerStore`], the connector's [`PointerStore`] over the versions in
//! its `metadata` directory.
//!
//! A commit creates `v<N+1>.metadata.json` with a conditional put (`If-None-Match: *`), which one writer only can win.
//! A store that ignores the condition would let two writers replace each other's version, so the first write to a
//! store proves it with a probe object ([`TableFiles::prove`]); there is no fallback to a plain put.

use std::collections::HashSet;
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::{Pointer, PointerStore, Proposed, SwapOutcome};
use krishiv_exec::files::{LocatedPath, PathLocator};
use krishiv_io::{FileRef, IoContext, PutIfAbsent, StoreId};
use krishiv_session::catalog_registry::ScanInputs;

use super::hadoop_commit::{file_name, refusal};
use super::local_iceberg::{Found, MetadataReader, as_uri};
use super::path_tables::{Root, RootedPaths, RootedPolicy};
use super::{quoted, unsupported};
use crate::iceberg_hadoop::{HINT, HINT_BYTES, MAX_FOLLOWED, version_of};
use crate::location::{LocationPolicy, LocationRule, check_location};
use crate::opened::failure;

/// The start of a probe object's name, which no reader takes for a metadata file.
const PROBE: &str = "_krishiv-probe-";

/// The stores that refused to create an object that exists, by endpoint, bucket and configuration. In memory only.
pub(super) type ProvenStores = Arc<Mutex<HashSet<StoreId>>>;

/// The object-store URL a table was opened by. As a [`LocationPolicy`] it accepts the objects under it and nothing
/// else: the same scheme and authority, and its whole path segments.
#[derive(Debug)]
pub(super) struct ObjectRoot {
    scheme: String,
    authority: String,
    key: String,
}

/// `scheme://authority/key` in its three parts, one trailing slash of the key dropped.
fn parts(location: &str) -> Result<(&str, &str, &str), LocationRule> {
    let (scheme, rest) = location
        .split_once("://")
        .ok_or(LocationRule::OutsideTableRoot)?;
    let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
    if location.chars().any(char::is_control) {
        return Err(LocationRule::Malformed);
    }
    let key = key.strip_suffix('/').unwrap_or(key);
    if !key.split('/').all(is_plain_segment) {
        return Err(LocationRule::PathEscape);
    }
    Ok((scheme, authority, key))
}

/// Whether `segment` is neither empty nor `.` or `..`, also in the pieces its escapes decode to.
fn is_plain_segment(segment: &str) -> bool {
    let decoded = segment
        .replace("%2e", ".")
        .replace("%2E", ".")
        .replace("%2f", "/")
        .replace("%2F", "/")
        .replace("%5c", "\\")
        .replace("%5C", "\\");
    !segment.is_empty() && !decoded.split(['/', '\\']).any(|p| matches!(p, "." | ".."))
}

impl ObjectRoot {
    /// The root at `url`.
    ///
    /// # Errors
    /// The rule a URL breaks that names no directory of a store.
    fn new(url: &str) -> Result<Self, LocationRule> {
        let (scheme, authority, key) = parts(url)?;
        if authority.is_empty() {
            return Err(LocationRule::MissingHost);
        }
        Ok(Self {
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.to_owned(),
            key: key.to_owned(),
        })
    }

    /// The URL of the file `name` in the table's `metadata` directory.
    fn metadata_url(&self, name: &str) -> String {
        format!(
            "{}://{}/{}/metadata/{name}",
            self.scheme, self.authority, self.key
        )
    }

    /// The key of `location` when it is in the same store.
    fn key_of<'a>(&self, location: &'a str) -> Result<&'a str, LocationRule> {
        let (scheme, authority, key) = parts(location)?;
        if scheme.eq_ignore_ascii_case(&self.scheme) && authority == self.authority {
            Ok(key)
        } else {
            Err(LocationRule::OutsideTableRoot)
        }
    }
}

impl LocationPolicy for ObjectRoot {
    fn check(&self, location: &str) -> Result<(), LocationRule> {
        match self.key_of(location)?.strip_prefix(&self.key) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => Ok(()),
            _ => Err(LocationRule::OutsideTableRoot),
        }
    }
}

impl Root for ObjectRoot {
    fn is_at(&self, location: &str) -> bool {
        self.key_of(location).is_ok_and(|key| key == self.key)
    }
}

/// The `metadata` directory of one table.
#[derive(Clone)]
struct TableFiles {
    catalog: String,
    relation: String,
    io: IoContext,
    /// Confined to `root`.
    paths: Arc<dyn PathLocator>,
    root: Arc<ObjectRoot>,
}

/// A table's current version.
struct Current {
    version: u64,
    /// Its metadata file's name.
    name: String,
    /// The file as the store listed it: its size and version.
    file: FileRef,
}

impl TableFiles {
    fn locate(&self, name: &str) -> Result<LocatedPath, KrishivError> {
        self.paths.locate(&self.root.metadata_url(name))
    }

    fn failure(&self, reason: String) -> KrishivError {
        failure(&self.catalog, &self.relation, reason)
    }

    /// The version the hint names, `None` without a readable hint.
    async fn hint(&self) -> Result<Option<u64>, KrishivError> {
        let at = self.locate(HINT)?;
        // The size first: a hint is a number, and the read has no limit.
        match self.io.head(&at.store, &at.path).await? {
            Some(meta) if meta.size <= HINT_BYTES => {}
            _ => return Ok(None),
        }
        let bytes = self.io.get_object(&at.store, &at.path).await?;
        Ok(bytes.and_then(|b| std::str::from_utf8(&b).ok()?.trim().parse().ok()))
    }

    /// The highest version listed.
    async fn highest(&self) -> Result<Option<u64>, KrishivError> {
        let at = self.locate(HINT)?;
        let Some(dir) = at.path.as_ref().strip_suffix(HINT) else {
            return Ok(None);
        };
        let listed = self.io.list(&at.store, &dir.into()).await?;
        Ok(listed
            .iter()
            .filter_map(|m| version_of(m.location.as_ref().strip_prefix(dir)?))
            .max())
    }

    /// The metadata file of `version`, under any of the names one can have: a version that another writer compressed
    /// counts too, or a commit would be made over it.
    async fn version(&self, version: u64) -> Result<Option<Current>, KrishivError> {
        for name in [
            format!("v{version}.metadata.json"),
            format!("v{version}.gz.metadata.json"),
            format!("v{version}.metadata.json.gz"),
        ] {
            let at = self.locate(&name)?;
            if let Some(meta) = self.io.head(&at.store, &at.path).await? {
                return Ok(Some(Current {
                    version,
                    file: FileRef::from_meta(at.store, &meta),
                    name,
                }));
            }
        }
        Ok(None)
    }

    /// The current version, `None` when there is no table: the hint's (or the highest listed), then every later one.
    async fn current(&self) -> Result<Option<Current>, KrishivError> {
        let from = match self.hint().await? {
            Some(hint) => hint,
            None => match self.highest().await? {
                Some(highest) => highest,
                None => return Ok(None),
            },
        };
        let mut current = match self.version(from).await? {
            Some(found) => found,
            None if from == 0 => match self.version(1).await? {
                Some(found) => found,
                None => return Ok(None),
            },
            None => {
                return Err(self.failure(format!(
                    "the metadata file of version {from}, which its version hint names, is missing"
                )));
            }
        };
        for _ in 0..MAX_FOLLOWED {
            let Some(next) = current.version.checked_add(1) else {
                return Ok(Some(current));
            };
            match self.version(next).await? {
                Some(found) => current = found,
                None => return Ok(Some(current)),
            }
        }
        Err(self.failure(format!(
            "its version hint is more than {MAX_FOLLOWED} versions behind"
        )))
    }

    /// Proves that the store refuses to create an object that exists: of two creates of a new object, with different
    /// contents, the second has to be refused. Only a proof is remembered; a write is refused after anything else.
    async fn prove(&self, proven: &Mutex<HashSet<StoreId>>) -> Result<(), KrishivError> {
        let at = self.locate(&format!("{PROBE}{}", random_name()))?;
        let known = |f: &dyn Fn(&mut HashSet<StoreId>) -> bool| {
            f(&mut proven.lock().unwrap_or_else(PoisonError::into_inner))
        };
        if known(&|s| s.contains(&at.store)) {
            return Ok(());
        }
        let create = |body: &'static [u8]| self.io.put_if_absent(&at.store, &at.path, body.into());
        let answers = async {
            let first = create(b"probe-1").await?;
            if !matches!(first, PutIfAbsent::Created) {
                return Ok(false);
            }
            let second = create(b"probe-2").await?;
            Ok::<_, KrishivError>(matches!(second, PutIfAbsent::Exists))
        }
        .await;
        if let Err(e) = self.io.delete(&at.store, &at.path).await {
            tracing::warn!(relation = %self.relation, error = %e, "a probe object could not be deleted");
        }
        if answers? {
            known(&|s| s.insert(at.store.clone()));
            return Ok(());
        }
        Err(unsupported(format!(
            "writing the Iceberg table {} by its path on a store that does not refuse to create an object that \
             exists (If-None-Match: *)",
            self.relation
        )))
    }

    /// After the commit of `version`: the hint, and the staged file. The commit stands whatever happens here.
    async fn tidy(&self, version: u64, staged: &LocatedPath) {
        let warn = |e: &KrishivError, what: &str| {
            tracing::warn!(relation = %self.relation, version, error = %e, "the commit stands, but {what}");
        };
        let hinted = async {
            if self.hint().await?.is_none_or(|h| h < version) {
                let at = self.locate(HINT)?;
                self.io
                    .put_object(&at.store, &at.path, version.to_string().into())
                    .await?;
            }
            Ok::<_, KrishivError>(())
        }
        .await;
        if let Err(e) = hinted {
            warn(&e, "its version hint could not be written");
        }
        if let Err(e) = self.io.delete(&staged.store, &staged.path).await {
            warn(&e, "its staged metadata file could not be deleted");
        }
    }
}

/// 128 random bits in hexadecimal, from the keys the standard library seeds its hash maps with.
fn random_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let part = || {
        let mut h = RandomState::new().build_hasher();
        h.write_u128(nanos);
        h.finish()
    };
    format!("{:016x}{:016x}", part(), part())
}

/// A table found at an object-store URL.
pub(super) struct ObjectTable {
    pub(super) found: Found,
    pub(super) root: Arc<ObjectRoot>,
    files: TableFiles,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
}

/// Finds the table at the object-store URL `path`, through the query's own stores (`inputs`). `None` when there is no
/// table there.
///
/// # Errors
/// `KRISHIV_CATALOG_LOCATION_REFUSED` before any request for a URL that `policy` does not allow; those of
/// [`MetadataReader::read`]; the store's.
pub(super) async fn find(
    catalog: &str,
    path: &str,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    max_bytes: u64,
    inputs: &ScanInputs,
) -> Result<Option<ObjectTable>, KrishivError> {
    let relation = quoted(path);
    // Before a store is built: a path the server does not serve is not told to exist or not.
    check_location(catalog, &relation, path, &*policy)?;
    let root = match ObjectRoot::new(path) {
        Ok(root) => Arc::new(root),
        Err(rule) => return Err(crate::location::refused(catalog, &relation, rule)),
    };
    let policy: Arc<dyn LocationPolicy + Send + Sync> = Arc::new(RootedPolicy::new(
        Arc::clone(&root) as Arc<dyn Root>,
        policy,
    ));
    let files = TableFiles {
        catalog: catalog.to_owned(),
        io: inputs.io.clone(),
        paths: Arc::new(RootedPaths::new(
            Arc::clone(&inputs.paths),
            Arc::clone(&root) as Arc<dyn Root>,
            catalog,
            &relation,
        )),
        root: Arc::clone(&root),
        relation,
    };
    let Some(current) = files.current().await? else {
        return Ok(None);
    };
    let metadata_location = root.metadata_url(&current.name);
    check_location(catalog, &files.relation, &metadata_location, &*policy)?;
    let reader = MetadataReader {
        catalog,
        kind: "table path",
        policy: &*policy,
        max_bytes,
    };
    if current.file.size > max_bytes {
        return Err(reader.too_large(&files.relation));
    }
    // A range read of the listed version, so a file replaced by a larger one
    // after the listing is refused instead of being collected whole.
    let whole = 0..current.file.size;
    let bytes = files
        .io
        .get_ranges(&current.file, std::slice::from_ref(&whole))
        .await?
        .pop()
        .unwrap_or_default();
    let metadata = reader.parse(&bytes, &files.relation)?;
    Ok(Some(ObjectTable {
        found: Found {
            metadata,
            metadata_location,
        },
        root,
        files,
        policy,
    }))
}

/// The metadata pointer of one table opened by its path on an object store (module docs).
pub(super) struct ObjectPointerStore {
    files: TableFiles,
    /// The table's directory, inside what the server allows.
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// The catalog's epoch: moved when a swap may have changed the table.
    epoch: Arc<AtomicU64>,
    proven: ProvenStores,
}

impl ObjectPointerStore {
    /// The store of `table`'s versions.
    pub(super) fn new(table: &ObjectTable, epoch: Arc<AtomicU64>, proven: ProvenStores) -> Self {
        Self {
            files: table.files.clone(),
            policy: Arc::clone(&table.policy),
            epoch,
            proven,
        }
    }

    async fn try_swap(
        &self,
        base: &Pointer,
        new: &Proposed<'_>,
    ) -> Result<SwapOutcome, KrishivError> {
        let files = &self.files;
        if let Some(why) = refusal(new) {
            return Err(files.failure(why.to_owned()));
        }
        let from = file_name(&base.location);
        let Some(version) = version_of(from) else {
            return Err(files.failure(format!(
                "its metadata file `{from}` is not a version of a file-system catalog"
            )));
        };
        let Some(next) = version.checked_add(1) else {
            return Err(files.failure("its version number is the last there is".to_owned()));
        };
        self.check_location(new.location)?;
        let staged = files.paths.locate(new.location)?;
        let bytes = files
            .io
            .get_object(&staged.store, &staged.path)
            .await?
            .ok_or_else(|| files.failure("its staged metadata file is missing".to_owned()))?;
        files.prove(&self.proven).await?;
        match files.current().await? {
            Some(now) if now.version == version && now.name == from => {}
            _ => return Ok(SwapOutcome::Conflict),
        }
        let at = files.locate(&format!("v{next}.metadata.json"))?;
        // From here the version may exist, also when this future is dropped.
        let _moved = MoveEpoch(&self.epoch);
        match files
            .io
            .put_if_absent(&at.store, &at.path, bytes.clone())
            .await
        {
            Ok(PutIfAbsent::Created) => {}
            Ok(PutIfAbsent::Exists) => return Ok(SwapOutcome::Conflict),
            Ok(PutIfAbsent::Unsupported) => {
                return Err(unsupported(format!(
                    "writing the Iceberg table {} by its path on a store without conditional puts",
                    files.relation
                )));
            }
            // The answer may be what was lost, not the request.
            Err(e) => match files.io.get_object(&at.store, &at.path).await {
                Ok(Some(there)) if there == bytes => {}
                Ok(Some(_)) => return Ok(SwapOutcome::Conflict),
                Ok(None) | Err(_) => return Ok(SwapOutcome::Unknown(e.to_string())),
            },
        }
        files.tidy(next, &staged).await;
        Ok(SwapOutcome::Swapped)
    }
}

/// Moves the epoch when dropped.
struct MoveEpoch<'a>(&'a AtomicU64);

impl Drop for MoveEpoch<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl fmt::Debug for ObjectPointerStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectPointerStore")
            .field("relation", &self.files.relation)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl PointerStore for ObjectPointerStore {
    fn name(&self) -> String {
        self.files.relation.clone()
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let current = self
            .files
            .current()
            .await?
            .ok_or_else(|| self.files.failure("the table no longer exists".to_owned()))?;
        Ok(Pointer::new(
            self.files.root.metadata_url(&current.name),
            None,
        ))
    }

    async fn prepare(&self) -> Result<(), KrishivError> {
        self.files.prove(&self.proven).await
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        check_location(
            &self.files.catalog,
            &self.files.relation,
            &as_uri(location),
            &*self.policy,
        )
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        self.try_swap(base, &new)
            .await
            .unwrap_or_else(SwapOutcome::Failed)
    }
}
