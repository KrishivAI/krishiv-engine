// SPDX-License-Identifier: Apache-2.0
//! `VACUUM`: old versions of the main branch, and the files that only they need, are deleted.
//!
//! Lance's own cleanup is in its `lance` crate, which needs `DataFusion`, so this is ours. It
//! deletes only what it can prove unused, or what no version names and is older than any write
//! still running:
//!
//! - The version that the table was opened at and every later one stay, and so do versions with a
//!   tag and versions that a branch starts from. A branch reads the main table's files through the
//!   version it starts from.
//! - Every manifest is read, detached ones included. One that cannot be read stops the command
//!   before anything is deleted.
//! - Only `data`, `_deletions`, `_transactions` and `_indices` are listed. Branches (`tree`), shared
//!   blobs, fragment-reuse files, staged manifests and files under other base paths are left alone,
//!   and so is any name that Lance does not give to a file.
//! - Manifests go last, so a command that stops half way can run again.
//!
//! A shallow clone in another folder is not known here: the files it shares are deleted once no
//! version of this table needs them, as with Lance's cleanup.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt, stream};
use krishiv_common::error::KrishivError;
use lance_core::{Error, Result as LanceResult};
use lance_io::object_store::ObjectStore;
use lance_table::feature_flags::{ensure_can_read_manifest, ensure_can_write_manifest};
use lance_table::io::commit::ManifestLocation;
use lance_table::io::deletion::relative_deletion_file_path;
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
use lance_table_runtime::Table;
use lance_table_runtime::refs::BranchIdentifier;
use object_store::path::Path;

use crate::error::{from_lance, internal};
use crate::optimize::flag;
use crate::table::invalid;
use crate::target::WritableLanceTable;

/// How long plain `VACUUM` keeps an old version, as for a Delta table. Also how old a file that no
/// version names must be before it goes: a younger one may belong to a write that has not committed.
const KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

const TAGGED: &str = "error_if_tagged_old_versions";

/// The options of `VACUUM`, by lance-spark's names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LanceVacuumOptions {
    before_version: Option<u64>,
    before_timestamp_millis: Option<u64>,
    error_if_tagged_old_versions: bool,
}

impl Default for LanceVacuumOptions {
    fn default() -> Self {
        Self {
            before_version: None,
            before_timestamp_millis: None,
            error_if_tagged_old_versions: true,
        }
    }
}

impl LanceVacuumOptions {
    /// Reads `options`, whose names match in any case. With `before_version` and
    /// `before_timestamp_millis` a version must be older than both; with neither, it must be older
    /// than seven days.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not of the option's type, and for a
    /// name that is not an option: lance-spark ignores those, and then deletes every old version.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let mut read = Self::default();
        for (key, text) in options {
            let key = key.to_ascii_lowercase();
            let number = || {
                let number = text.trim().parse::<u64>();
                number.map_err(|_| invalid(&key, text, "expected a whole number, 0 or greater"))
            };
            match key.as_str() {
                "before_version" => read.before_version = Some(number()?),
                "before_timestamp_millis" => read.before_timestamp_millis = Some(number()?),
                TAGGED => read.error_if_tagged_old_versions = flag(&key, text)?,
                _ => return Err(invalid(&key, text, "VACUUM has no such option")),
            }
        }
        Ok(read)
    }

    /// Whether a version made at `millis` is old enough to go.
    fn covers(&self, version: u64, millis: u128, now: Duration) -> bool {
        let before = match (self.before_version, self.before_timestamp_millis) {
            (None, None) => Some(now.saturating_sub(KEPT).as_millis()),
            (_, limit) => limit.map(u128::from),
        };
        self.before_version.is_none_or(|limit| version < limit)
            && before.is_none_or(|limit| millis < limit)
    }
}

/// What `VACUUM` deleted: its result row, in lance-spark's column order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LanceVacuumMetrics {
    /// The size of everything deleted, manifests included.
    pub bytes_removed: u64,
    /// Versions deleted.
    pub old_versions: u64,
    /// Files deleted under `data`.
    pub data_files_removed: u64,
    /// Files deleted under `_transactions`.
    pub transaction_files_removed: u64,
    /// Files deleted under `_indices`.
    pub index_files_removed: u64,
    /// Files deleted under `_deletions`.
    pub deletion_files_removed: u64,
    /// Files that could not be deleted. They are still there.
    pub failed_deletes: u64,
}

impl WritableLanceTable {
    /// Deletes old versions and the files that no version left needs.
    ///
    /// A keyed write looks for its earlier commit in the versions that are left, so a repeat of a
    /// write older than those writes its rows again.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when an old version has a tag and
    /// `error_if_tagged_old_versions` is not `false`, `UNSUPPORTED_FEATURE.TABLE_OPERATION` when it
    /// cannot tell what a branch needs, `INTERNAL_ERROR` for a table opened at a version, tag or
    /// branch (the caller refuses those), and the errors of reading the table. Nothing is deleted
    /// then. A file that cannot be deleted is counted, not an error.
    pub async fn vacuum(
        &self,
        options: LanceVacuumOptions,
    ) -> Result<LanceVacuumMetrics, KrishivError> {
        let (table, name) = self.newest()?;
        let name = name.to_owned();
        self.handle
            .spawn(async move { vacuum(&table, &name, options).await })
            .await
            .map_err(|e| internal(&format!("the Lance VACUUM task stopped: {e}")))?
    }
}

async fn vacuum(
    table: &Table,
    name: &str,
    options: LanceVacuumOptions,
) -> Result<LanceVacuumMetrics, KrishivError> {
    let failed = |e: Error| from_lance(&e, name);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| internal("the clock is before 1970"))?;
    ensure_can_write_manifest(table.manifest()).map_err(failed)?;
    let store = table.object_store(None).await.map_err(failed)?;

    let named = Named::read(table).await.map_err(failed)?;
    let versions = versions(table, &store, &named, options, now)
        .await
        .map_err(failed)?;
    if options.error_if_tagged_old_versions && !versions.tagged.is_empty() {
        let reason = format!(
            "these tags are on versions that VACUUM would delete: {}. Delete the tags, or set the \
             option to false to keep those versions",
            versions.tagged.join(", ")
        );
        return Err(invalid(TAGGED, "true", &reason));
    }
    let files = unneeded(table, &store, &versions, now)
        .await
        .map_err(failed)?;

    // Reading all that takes time, and a name given meanwhile protects its version too.
    if Named::read(table).await.map_err(failed)? != named {
        return Err(failed(Error::not_supported(
            "VACUUM while tags or branches change; run it again",
        )));
    }
    let mut done = LanceVacuumMetrics::default();
    delete(&store, files, &mut done).await;
    delete(&store, versions.expired, &mut done).await;
    Ok(done)
}

/// The main branch's versions that a tag or a branch names.
#[derive(PartialEq, Eq)]
struct Named {
    /// Tag and version.
    tags: BTreeSet<(String, u64)>,
    branch_points: BTreeSet<u64>,
}

impl Named {
    async fn read(table: &Table) -> LanceResult<Self> {
        let tags = table.tags().list().await?;
        let on_main = tags
            .into_iter()
            .filter(|(_, tag)| tag.branch.as_deref().is_none_or(|branch| branch == "main"))
            .map(|(name, tag)| (name, tag.version))
            .collect();
        let branches = table.branches().list().await?;
        let points = BranchIdentifier::main().collect_referenced_versions(&branches);
        let known: HashSet<&str> = points.iter().map(|(branch, _)| branch.as_str()).collect();
        if let Some(lost) = branches.keys().find(|b| !known.contains(b.as_str())) {
            return Err(Error::not_supported(format!(
                "VACUUM: the version that branch {lost} starts from is not known"
            )));
        }
        Ok(Self {
            tags: on_main,
            branch_points: points.into_iter().map(|(_, version)| version).collect(),
        })
    }
}

/// What a file is, for the count it goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Data,
    Transaction,
    Index,
    Deletion,
    Manifest,
}

struct Doomed {
    kind: Kind,
    path: Path,
    bytes: u64,
}

/// The files that some versions name, as [`key`] gives them.
type Keys = HashSet<String>;

#[derive(Default)]
struct Versions {
    /// The manifests to delete.
    expired: Vec<Doomed>,
    /// Tags on versions that are kept only for the tag.
    tagged: Vec<String>,
    /// Files that a version we keep names.
    needed: Keys,
    /// Files that a version we delete names.
    released: Keys,
}

/// Reads every manifest, and sorts the versions into kept and expired.
async fn versions(
    table: &Table,
    store: &ObjectStore,
    named: &Named,
    options: LanceVacuumOptions,
    now: Duration,
) -> LanceResult<Versions> {
    let base = table.branch_location().path;
    let newest = table.manifest().version;
    let handler = table.commit_handler();
    let attached = handler.list_manifest_locations(&base, store, false);
    let detached = handler.list_detached_manifest_locations(&base, store);
    let mut read = attached
        .map_ok(|location| (location, false))
        .chain(detached.map_ok(|location| (location, true)))
        .map(|next| async move {
            let (location, detached) = next?;
            match contents(store, &location).await {
                Ok((millis, keys)) => Ok(Some((location, detached, millis, keys))),
                // Another VACUUM got to it first.
                Err(Error::NotFound { .. }) if !detached && location.version < newest => Ok(None),
                Err(error) => Err(error),
            }
        })
        .buffer_unordered(store.io_parallelism());

    let mut found = Versions::default();
    let mut points = named.branch_points.clone();
    let mut seen_newest = false;
    while let Some(next) = read.try_next().await? {
        let Some((location, detached, millis, keys)) = next else {
            continue;
        };
        let version = location.version;
        let mut expired = !detached && version < newest && options.covers(version, millis, now);
        if !detached {
            seen_newest |= version == newest;
            expired &= !points.remove(&version);
        }
        if expired {
            let tags = named.tags.iter().filter(|(_, tagged)| *tagged == version);
            let before = found.tagged.len();
            found
                .tagged
                .extend(tags.map(|(tag, _)| format!("{tag} (version {version})")));
            expired = found.tagged.len() == before;
        }
        if expired {
            let bytes = match location.size {
                Some(bytes) => bytes,
                None => store.size(&location.path).await?,
            };
            found.released.extend(keys);
            found.expired.push(Doomed {
                kind: Kind::Manifest,
                path: location.path,
                bytes,
            });
        } else {
            found.needed.extend(keys);
        }
    }
    if !seen_newest {
        return Err(Error::not_supported(format!(
            "VACUUM: version {newest}, which it started from, is gone"
        )));
    }
    // Its files cannot be told from unused ones.
    if let Some(version) = points.first() {
        return Err(Error::not_supported(format!(
            "VACUUM: a branch starts from version {version}, whose manifest is gone"
        )));
    }
    found.tagged.sort();
    Ok(found)
}

/// When the version was made, in milliseconds since 1970, and the files it names.
async fn contents(store: &ObjectStore, at: &ManifestLocation) -> LanceResult<(u128, Vec<String>)> {
    let manifest = read_manifest(store, &at.path, at.size).await?;
    ensure_can_read_manifest(&manifest)?;
    let mut keys = Vec::new();
    // A file under another base path is not under this folder. Keeping one of ours that has the
    // same name costs nothing, so the base is not looked at.
    for fragment in manifest.fragments.iter() {
        keys.extend(
            fragment
                .referenced_lance_files()
                .filter_map(|file| key(&format!("data/{}", file.path)))
                .map(|(_, key)| key),
        );
        if let Some(file) = &fragment.deletion_file
            && file.inline.is_none()
        {
            keys.push(relative_deletion_file_path(fragment.id, file));
        }
    }
    if let Some(file) = &manifest.transaction_file {
        keys.push(format!("_transactions/{file}"));
    }
    if manifest.index_section.is_some() {
        let indexes = read_manifest_indexes(store, at, &manifest).await?;
        keys.extend(indexes.iter().map(|i| format!("_indices/{}", i.uuid)));
    }
    Ok((manifest.timestamp_nanos / 1_000_000, keys))
}

/// What the file at `relative`, a path below the table's folder, is, and the name that a version
/// needing it is recorded under. `None` for a name that Lance does not give: such a file stays.
fn key(relative: &str) -> Option<(Kind, String)> {
    let (folder, rest) = relative.split_once('/')?;
    match folder {
        // The large values of `data/<name>.lance` are in `data/<name>/<blob>.blob`.
        "data" => {
            let name = match rest.strip_suffix(".lance") {
                Some(name) => name,
                None => rest.strip_suffix(".blob")?.rsplit_once('/')?.0,
            };
            Some((Kind::Data, format!("data/{name}")))
        }
        "_deletions" if rest.ends_with(".arrow") || rest.ends_with(".bin") => {
            Some((Kind::Deletion, relative.to_owned()))
        }
        "_transactions" if rest.ends_with(".txn") => Some((Kind::Transaction, relative.to_owned())),
        "_indices" => {
            let (index, _) = rest.split_once('/')?;
            Some((Kind::Index, format!("_indices/{index}")))
        }
        _ => None,
    }
}

/// The files below the table's folder that no version we keep names, and that either a version we
/// delete names or are older than [`KEPT`].
async fn unneeded(
    table: &Table,
    store: &ObjectStore,
    versions: &Versions,
    now: Duration,
) -> LanceResult<Vec<Doomed>> {
    let base = table.branch_location().path;
    let old = i64::try_from(now.saturating_sub(KEPT).as_millis()).unwrap_or(i64::MAX);
    let mut unneeded = Vec::new();
    for folder in [
        table.data_dir(),
        table.deletions_dir(),
        table.transactions_dir(),
        table.indices_dir(),
    ] {
        let mut listed = store.list(Some(folder));
        while let Some(file) = listed.next().await {
            let file = match file {
                Ok(file) => file,
                // A local folder that was never made.
                Err(Error::NotFound { .. }) => break,
                Err(error) => return Err(error),
            };
            let Some(parts) = file.location.prefix_match(&base) else {
                continue;
            };
            let relative = parts
                .map(|part| part.as_ref().to_owned())
                .collect::<Vec<_>>();
            let Some((kind, key)) = key(&relative.join("/")) else {
                continue;
            };
            let unused = !versions.needed.contains(&key)
                && (versions.released.contains(&key)
                    || file.last_modified.timestamp_millis() < old);
            if unused {
                unneeded.push(Doomed {
                    kind,
                    path: file.location,
                    bytes: file.size,
                });
            }
        }
    }
    Ok(unneeded)
}

/// Deletes `files`, and adds them to `done`. One that is already gone counts as neither.
async fn delete(store: &Arc<ObjectStore>, files: Vec<Doomed>, done: &mut LanceVacuumMetrics) {
    let mut deleted = stream::iter(files)
        .map(|file| async move {
            let result = store.delete(&file.path).await;
            (file, result)
        })
        .buffer_unordered(store.io_parallelism());
    while let Some((file, result)) = deleted.next().await {
        match result {
            Ok(()) => {
                done.bytes_removed = done.bytes_removed.saturating_add(file.bytes);
                *match file.kind {
                    Kind::Data => &mut done.data_files_removed,
                    Kind::Transaction => &mut done.transaction_files_removed,
                    Kind::Index => &mut done.index_files_removed,
                    Kind::Deletion => &mut done.deletion_files_removed,
                    Kind::Manifest => &mut done.old_versions,
                } += 1;
            }
            Err(Error::NotFound { .. }) => {}
            Err(_) => done.failed_deletes += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<LanceVacuumOptions, KrishivError> {
        let options = options.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        LanceVacuumOptions::parse(&options.collect())
    }

    #[test]
    fn a_wrong_value_or_name_is_an_error() {
        for (name, value) in [
            ("before_version", "-1"),
            ("before_version", "x"),
            ("before_timestamp_millis", "1.5"),
            (TAGGED, "1"),
            ("retain_versions", "2"),
            ("delete_unverified", "true"),
        ] {
            let error = parse(&[(name, value)]).unwrap_err().to_string();
            assert!(error.contains(name), "{error}");
        }
    }

    #[test]
    fn a_version_must_be_older_than_every_limit_given() {
        let now = KEPT * 3;
        let old = (KEPT * 2).as_millis() - 1;
        let plain = parse(&[]).unwrap();
        assert!(plain.covers(9, old, now));
        assert!(!plain.covers(1, old + 1, now));

        // A limit takes the place of the seven days.
        let version = parse(&[("Before_Version", "3")]).unwrap();
        assert!(version.covers(2, now.as_millis(), now));
        assert!(!version.covers(3, 0, now));

        let both = parse(&[("before_version", "3"), ("before_timestamp_millis", "10")]).unwrap();
        assert!(both.covers(2, 9, now));
        assert!(!both.covers(2, 10, now));
        assert!(!both.covers(3, 9, now));
    }

    #[test]
    fn only_names_that_lance_gives_are_known() {
        let known = key;
        assert_eq!(known("data/x.lance"), Some((Kind::Data, "data/x".into())));
        assert_eq!(known("data/x/1.blob"), Some((Kind::Data, "data/x".into())));
        assert_eq!(
            known("_indices/u/index.idx"),
            Some((Kind::Index, "_indices/u".into()))
        );
        for path in [
            "data/readme.md",
            "data/1.blob",
            "_deletions/x.tmp",
            "_transactions/x",
            "_versions/1.manifest",
            "_refs/tags/t.json",
            "tree/b/data/x.lance",
            "x.lance",
        ] {
            assert_eq!(known(path), None, "{path}");
        }
    }
}
