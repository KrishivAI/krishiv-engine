// SPDX-License-Identifier: Apache-2.0
//! The directory form of a Lance namespace, version 1: a root path where each table is the folder `<name>.lance`.
//! It has the root namespace only.
//!
//! A table is there when its folder holds at least one object and no `.lance-deregistered` marker. A folder with
//! `.lance-reserved` and no `_versions/` is a declared name with no dataset yet. Names are case-sensitive and kept
//! exactly as given. A root with a `__manifest` folder is version 2, whose table list is itself a Lance table: every
//! call on one is refused, since reading the folders beside it would give a wrong answer.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use krishiv_common::error::{
    KrishivCatalogFailure, KrishivCatalogLimitExceeded, KrishivError, KrishivUnsupportedFeature,
};
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload};

use super::client::{NamespaceTable, NamespaceWriteError};
use super::config::is_name;
use super::error::quoted;

const SUFFIX: &str = ".lance";
const RESERVED: &str = ".lance-reserved";
const DEREGISTERED: &str = ".lance-deregistered";
const VERSIONS: &str = "_versions";
/// The table list of a version 2 root.
const MANIFEST: &str = "__manifest";
/// How many table folders a listing looks into at once.
const LOOKUPS: usize = 16;

/// What a table's folder says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Absent,
    Deregistered,
    Declared,
    Written,
}

/// One directory namespace: a root path in an object store or on the local file system.
#[derive(Debug, Clone)]
pub struct NamespaceDirectory {
    name: String,
    store: Arc<dyn ObjectStore>,
    root: Path,
    /// The root as the user wrote it, without a trailing `/`: table locations start with it.
    display: String,
    timeout: Duration,
    max_entries: usize,
}

impl NamespaceDirectory {
    /// The namespace of the catalog `name` at `root` in `store`; `display` is the same place as a URL. A call other
    /// than a data-deleting drop takes at most `timeout`, and a listing returns at most `max_entries` tables.
    #[must_use]
    pub fn new(
        name: impl Into<String>,
        store: Arc<dyn ObjectStore>,
        root: Path,
        display: &str,
        timeout: Duration,
        max_entries: usize,
    ) -> Self {
        Self {
            name: name.into(),
            store,
            root,
            display: display.trim_end_matches('/').to_owned(),
            timeout,
            max_entries,
        }
    }

    /// The tables, sorted. A root that does not exist has none, as object stores cannot tell the two apart.
    ///
    /// # Errors
    /// A version 2 root, more than `max_entries` tables, a timeout or a store failure.
    pub async fn list_tables(&self) -> Result<Vec<String>, KrishivError> {
        let relation = quoted(&self.name);
        self.timed(&relation, async {
            let mut names: Vec<String> = self
                .root_folders(&relation)
                .await?
                .into_iter()
                .filter_map(|folder| folder.strip_suffix(SUFFIX).map(str::to_owned))
                .filter(|name| is_table_name(name))
                .collect();
            if names.len() > self.max_entries {
                return Err(KrishivCatalogLimitExceeded {
                    source: format!("The listing of the Lance namespace {relation}"),
                    limit: "tables".to_owned(),
                    value: self.max_entries.to_string(),
                    config: "a root with fewer tables".to_owned(),
                }
                .into());
            }
            names.sort_unstable();
            let states: Vec<State> = futures::stream::iter(names.clone())
                .map(|name| async move { self.state(&name).await })
                .buffered(LOOKUPS)
                .try_collect()
                .await?;
            Ok(names
                .into_iter()
                .zip(states)
                .filter(|(_, state)| matches!(state, State::Declared | State::Written))
                .map(|(name, _)| name)
                .collect())
        })
        .await
    }

    /// Table `name`, or `None` when it is not there (or was deregistered).
    ///
    /// # Errors
    /// A version 2 root, a timeout or a store failure.
    pub async fn describe_table(&self, name: &str) -> Result<Option<NamespaceTable>, KrishivError> {
        if !is_table_name(name) {
            return Ok(None);
        }
        let state = self.checked_state(name).await?;
        Ok(match state {
            State::Absent | State::Deregistered => None,
            State::Declared | State::Written => Some(NamespaceTable {
                location: location(&self.display, name),
                properties: BTreeMap::new(),
                only_declared: Some(state == State::Declared),
                managed_versioning: false,
            }),
        })
    }

    /// Reserves `name` for a dataset that is written later.
    ///
    /// # Errors
    /// The name is taken, was deregistered while its files are still there, or the store failed.
    pub async fn declare_table(&self, name: &str) -> Result<(), NamespaceWriteError> {
        self.writable(name)?;
        match self.checked_state(name).await? {
            State::Absent => {}
            State::Deregistered => {
                return Err(self
                    .failed(
                        name,
                        "the table was dropped without PURGE and its files are still there; remove its folder first",
                    )
                    .into());
            }
            State::Declared | State::Written => return Err(NamespaceWriteError::AlreadyExists),
        }
        if self.mark(name, RESERVED).await? {
            Ok(())
        } else {
            Err(NamespaceWriteError::AlreadyExists)
        }
    }

    /// Takes `name` out of the namespace and keeps its files.
    ///
    /// # Errors
    /// The table is not there, or the store failed.
    pub async fn deregister_table(&self, name: &str) -> Result<(), NamespaceWriteError> {
        self.present(name).await?;
        // `false`: another client deregistered it since the check above.
        if self.mark(name, DEREGISTERED).await? {
            Ok(())
        } else {
            Err(NamespaceWriteError::NotFound)
        }
    }

    /// Drops `name` and deletes its folder. The versions go first, so a reader finds no dataset instead of one with
    /// files missing; after a failure part-way the table is still listed, so the drop can be repeated.
    ///
    /// # Errors
    /// The table is not there, or the store failed. A deregistered table is still there to drop: its files are.
    pub async fn drop_table(&self, name: &str) -> Result<(), NamespaceWriteError> {
        if !is_table_name(name) || self.checked_state(name).await? == State::Absent {
            return Err(NamespaceWriteError::NotFound);
        }
        let folder = self.folder(name)?;
        for prefix in [folder.clone().join(VERSIONS), folder] {
            let found = self.store.list(Some(&prefix)).map_ok(|meta| meta.location);
            let mut deleted = self.store.delete_stream(found.boxed());
            while let Some(answer) = deleted.next().await {
                match answer {
                    // Gone already: another client is dropping it too.
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(error) => {
                        return Err(self.store_error(&self.relation(name), &error).into());
                    }
                }
            }
        }
        Ok(())
    }

    async fn present(&self, name: &str) -> Result<(), NamespaceWriteError> {
        if !is_table_name(name) {
            return Err(NamespaceWriteError::NotFound);
        }
        match self.checked_state(name).await? {
            State::Absent | State::Deregistered => Err(NamespaceWriteError::NotFound),
            State::Declared | State::Written => Ok(()),
        }
    }

    /// The state of `name` in a root checked to be version 1.
    async fn checked_state(&self, name: &str) -> Result<State, KrishivError> {
        let relation = self.relation(name);
        self.timed(&relation, async {
            self.root_folders(&relation).await?;
            self.state(name).await
        })
        .await
    }

    /// The names of the folders in the root.
    async fn root_folders(&self, relation: &str) -> Result<Vec<String>, KrishivError> {
        let listed = match self.store.list_with_delimiter(Some(&self.root)).await {
            Ok(listed) => listed,
            Err(object_store::Error::NotFound { .. }) => return Ok(Vec::new()),
            Err(error) => return Err(self.store_error(relation, &error)),
        };
        let folders: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .collect();
        if folders.iter().any(|f| f == MANIFEST) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a Lance directory namespace with a `{MANIFEST}` table (catalog {})",
                    quoted(&self.name)
                ),
            }
            .into());
        }
        Ok(folders)
    }

    async fn state(&self, name: &str) -> Result<State, KrishivError> {
        let folder = self.folder(name)?;
        let listed = match self.store.list_with_delimiter(Some(&folder)).await {
            Ok(listed) => listed,
            Err(object_store::Error::NotFound { .. }) => return Ok(State::Absent),
            Err(error) => return Err(self.store_error(&self.relation(name), &error)),
        };
        let has = |marker: &str| {
            listed
                .objects
                .iter()
                .any(|o| o.location.filename() == Some(marker))
        };
        let versions = || {
            listed
                .common_prefixes
                .iter()
                .any(|p| p.filename() == Some(VERSIONS))
        };
        Ok(if has(DEREGISTERED) {
            State::Deregistered
        } else if listed.objects.is_empty() && !self.holds_an_object(&folder, versions()).await? {
            State::Absent
        } else if has(RESERVED) && !versions() {
            State::Declared
        } else {
            State::Written
        })
    }

    /// Whether anything is stored below `folder`. A local disk keeps the empty folders of a dropped table, which are
    /// no table. A written table is answered by its versions alone, without a walk through its data files.
    async fn holds_an_object(&self, folder: &Path, versions: bool) -> Result<bool, KrishivError> {
        let failed = |error| self.store_error(&quoted(&self.name), &error);
        if versions {
            let versions = folder.clone().join(VERSIONS);
            match self.store.list_with_delimiter(Some(&versions)).await {
                Ok(listed) if !listed.objects.is_empty() => return Ok(true),
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(failed(error)),
            }
        }
        match self.store.list(Some(folder)).next().await {
            None | Some(Err(object_store::Error::NotFound { .. })) => Ok(false),
            Some(Ok(_)) => Ok(true),
            Some(Err(error)) => Err(failed(error)),
        }
    }

    /// Creates the empty object `marker` in the folder of `name`; `false` when it is there already.
    async fn mark(&self, name: &str, marker: &str) -> Result<bool, KrishivError> {
        let relation = self.relation(name);
        let path = self.folder(name)?.join(marker);
        self.timed(&relation, async {
            let options = PutOptions::from(PutMode::Create);
            match self
                .store
                .put_opts(&path, PutPayload::default(), options)
                .await
            {
                Ok(_) => Ok(true),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
                Err(error) => Err(self.store_error(&relation, &error)),
            }
        })
        .await
    }

    /// The folder of `name`. Parsed, not percent-encoded, so a name that was listed is found again.
    fn folder(&self, name: &str) -> Result<Path, KrishivError> {
        let text = if self.root.as_ref().is_empty() {
            format!("{name}{SUFFIX}")
        } else {
            format!("{}/{name}{SUFFIX}", self.root)
        };
        Path::parse(text).map_err(|_| self.failed(name, "the name cannot be a folder name"))
    }

    fn writable(&self, name: &str) -> Result<(), KrishivError> {
        if is_table_name(name) {
            Ok(())
        } else {
            Err(self.failed(name, "the name cannot be a folder name"))
        }
    }

    fn relation(&self, name: &str) -> String {
        format!("{}.{}", quoted(&self.name), quoted(name))
    }

    /// `work` within the time limit. Without a Tokio runtime (an embedded caller polling on its own executor) there is
    /// no timer, so the work runs without the limit.
    async fn timed<T>(
        &self,
        relation: &str,
        work: impl Future<Output = Result<T, KrishivError>>,
    ) -> Result<T, KrishivError> {
        if tokio::runtime::Handle::try_current().is_err() {
            return work.await;
        }
        match tokio::time::timeout(self.timeout, work).await {
            Ok(answer) => answer,
            Err(_) => Err(self.failure(relation.to_owned(), "the store did not answer in time")),
        }
    }

    fn failed(&self, name: &str, reason: &str) -> KrishivError {
        self.failure(self.relation(name), reason)
    }

    fn failure(&self, relation_name: String, reason: &str) -> KrishivError {
        KrishivCatalogFailure {
            catalog: quoted(&self.name),
            relation_name,
            reason: reason.to_owned(),
        }
        .into()
    }

    /// The error for a store failure. The store's own text goes to the log only: it can name endpoints and keys.
    fn store_error(&self, relation: &str, error: &object_store::Error) -> KrishivError {
        tracing::warn!(
            target: "krishiv::catalog",
            catalog = self.name.as_str(),
            relation,
            detail = %error,
            "a Lance directory namespace call failed"
        );
        let reason = match error {
            object_store::Error::PermissionDenied { .. } => "the store denied access",
            object_store::Error::Unauthenticated { .. } => "the store refused the credentials",
            _ => "the store request failed",
        };
        self.failure(relation.to_owned(), reason)
    }
}

/// Whether `name` can be a table here: one plain folder name.
/// Where `name`'s dataset is, under the root as `display` shows it. A URL root takes the name as one encoded path
/// segment, so `#`, `?` or `%` in it stay part of the path; a `file:` root is a native path and takes it as it is.
fn location(display: &str, name: &str) -> String {
    let folder = format!("{name}{SUFFIX}");
    if display.contains("://")
        && let Ok(mut url) = url::Url::parse(display)
        && url
            .path_segments_mut()
            .map(|mut segments| {
                segments.pop_if_empty().push(&folder);
            })
            .is_ok()
    {
        return url.into();
    }
    format!("{display}/{folder}")
}

fn is_table_name(name: &str) -> bool {
    is_name(name) && name != MANIFEST
}
