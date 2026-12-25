// SPDX-License-Identifier: Apache-2.0
//! What the declared Iceberg catalogs without a server (`sql`, `hadoop`) share: the read of a table's metadata file
//! from the local disk (checked as the file that was opened, capped as stored and as decompressed) and the loaded
//! table, read through the Iceberg connector at the version it was loaded at. The `sql` catalog also reads a metadata
//! file on an object store, with the query's I/O ([`read_remote`]).

use std::borrow::Cow;
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::{KrishivCatalogLimitExceeded, KrishivError};
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_connectors_iceberg::pointer_store::PointerStore;
use krishiv_connectors_iceberg::{IcebergMetadata, StagedTable, StorageRegistration};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{
    BoxFuture, FileMetadata, TableColumn, TableIdent, TableKind, TableMeta,
};
use krishiv_session::catalog_registry::{DeclaredTable, LoadedDeclared, ScanInputs};

use super::hadoop_commit::METADATA_PATH;
use super::path_tables::{Root, RootedPaths};
use super::table::{OpenTable, open_iceberg};
use super::{quoted, unsupported};
use crate::location::{LocationPolicy, check_location};
use crate::opened::{check_opened, failure, open_nonblocking};

/// A table as the catalog found it: its metadata and where that is.
pub(super) struct Found {
    pub(super) metadata: IcebergMetadata,
    pub(super) metadata_location: String,
}

/// `location` as the location policy reads one: a bare absolute path (PyIceberg and Spark record one for a table
/// whose location was given as one) as a `file:` URI, anything else unchanged.
pub(super) fn as_uri(location: &str) -> Cow<'_, str> {
    if location.starts_with('/') {
        Cow::Owned(format!("file://{location}"))
    } else {
        Cow::Borrowed(location)
    }
}

/// Reads metadata files from the local disk for one catalog.
pub(super) struct MetadataReader<'a> {
    /// The declared catalog's name.
    pub(super) catalog: &'a str,
    /// The catalog kind as errors name it ("SQL catalog").
    pub(super) kind: &'a str,
    pub(super) policy: &'a (dyn LocationPolicy + Send + Sync),
    pub(super) max_bytes: u64,
}

impl MetadataReader<'_> {
    /// The metadata document at `location`: a bare absolute path, `file:/` or `file:///`. The location goes
    /// through the policy, then the file that was opened does too, then at most `max_bytes` of it are read.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LOCATION_REFUSED`; `KRISHIV_UNSUPPORTED_FEATURE` for a metadata file on an object
    /// store; `KRISHIV_CATALOG_LIMIT_EXCEEDED` past `max_bytes`, as stored or decompressed;
    /// `KRISHIV_CATALOG_FAILURE` for a file that cannot be read, does not decompress or is not JSON.
    pub(super) fn read(
        &self,
        location: &str,
        relation: &str,
    ) -> Result<IcebergMetadata, KrishivError> {
        let as_uri = as_uri(location);
        check_location(self.catalog, relation, &as_uri, self.policy)?;
        let Some(rest) = as_uri
            .get(..5)
            .filter(|p| p.eq_ignore_ascii_case("file:"))
            .and_then(|_| as_uri.get(5..))
        else {
            return Err(unsupported(format!(
                "reading the metadata of {relation} from an object store through a {} (only a local \
                 metadata file is read)",
                self.kind
            )));
        };
        let path = Path::new(rest.strip_prefix("//").unwrap_or(rest));
        let fail = |reason: String| failure(self.catalog, relation, reason);
        let mut bytes = Vec::new();
        let file = open_nonblocking(path)
            .map_err(|e| fail(format!("its metadata file cannot be read ({})", e.kind())))?;
        // The check above looked at the path; a link swapped since could make the open land elsewhere. Check
        // the file that is open, and read that one (#1324).
        check_opened(
            self.catalog,
            &file,
            path,
            relation,
            self.policy,
            "metadata file",
        )?;
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            return Err(fail("its metadata file is not a regular file".to_owned()));
        }
        file.take(self.max_bytes.saturating_add(1))
            .read_to_end(&mut bytes)
            .map_err(|e| fail(format!("its metadata file cannot be read ({})", e.kind())))?;
        self.parse(&bytes, relation)
    }

    /// The metadata document in `bytes`, the whole of a metadata file.
    ///
    /// # Errors
    /// [`Self::read`]'s for what the file holds.
    pub(super) fn parse(
        &self,
        bytes: &[u8],
        relation: &str,
    ) -> Result<IcebergMetadata, KrishivError> {
        let fail = |reason: String| failure(self.catalog, relation, reason);
        self.check_size(bytes.len(), relation)?;
        let mut json = Cow::Borrowed(bytes);
        // `write.metadata.compression-codec = gzip` (PyIceberg and Iceberg Java write `*.gz.metadata.json`). The cap
        // holds for the document too: a small file can expand without bound.
        if bytes.starts_with(&[0x1f, 0x8b]) {
            let mut document = Vec::new();
            flate2::read::GzDecoder::new(bytes)
                .take(self.max_bytes.saturating_add(1))
                .read_to_end(&mut document)
                .map_err(|e| fail(format!("its metadata file does not decompress ({e})")))?;
            self.check_size(document.len(), relation)?;
            json = Cow::Owned(document);
        }
        let value = serde_json::from_slice(&json)
            .map_err(|e| fail(format!("its metadata file is not JSON ({e})")))?;
        IcebergMetadata::from_json(value)
    }

    /// Refuses a metadata document of `len` bytes past the cap.
    fn check_size(&self, len: usize, relation: &str) -> Result<(), KrishivError> {
        if u64::try_from(len).unwrap_or(u64::MAX) <= self.max_bytes {
            return Ok(());
        }
        Err(self.too_large(relation))
    }

    /// The refusal of a metadata file past `max_bytes`.
    pub(super) fn too_large(&self, relation: &str) -> KrishivError {
        KrishivCatalogLimitExceeded {
            source: format!(
                "The metadata file of {relation} in the {} {}",
                self.kind,
                quoted(self.catalog)
            ),
            limit: "bytes".to_owned(),
            value: self.max_bytes.to_string(),
            config: "krishiv.catalog.maxMetadataBytes".to_owned(),
        }
        .into()
    }
}

/// Whether the metadata file at `location` is on the local disk: a bare path or a `file:` URI.
#[cfg(feature = "sqlite")]
pub(super) fn is_local(location: &str) -> bool {
    location.starts_with('/')
        || location
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case("file:"))
}

/// The table whose metadata file is at `location` on an object store, read with the query's I/O and path placement
/// under `krishiv.catalog.maxMetadataBytes`. The caller has checked `location` against the policy.
///
/// The read is not provably `Send`, so it runs to completion on a blocking-pool thread, as `open_iceberg` does.
///
/// # Errors
/// As [`IcebergMetadata::load`].
#[cfg(feature = "sqlite")]
pub(super) async fn read_remote(
    location: String,
    inputs: &ScanInputs,
) -> Result<Found, KrishivError> {
    let storage = StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
    let config = Arc::clone(&inputs.config);
    let runtime = tokio::runtime::Handle::try_current().ok();
    let unfinished = |e: &dyn std::fmt::Display| {
        KrishivError::from(krishiv_common::error::InternalError {
            message: format!("the read of an Iceberg metadata file did not finish: {e}"),
        })
    };
    super::table::off_workers(move || {
        let read = IcebergMetadata::load(&storage, &location, &config);
        let metadata = match runtime {
            Some(h) => h.block_on(read),
            None => tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| unfinished(&e))?
                .block_on(read),
        }?;
        Ok(Found {
            metadata,
            metadata_location: location,
        })
    })
    .await
    .map_err(|e| unfinished(&e))?
}

/// What the analyzer sees of table `id` of the catalog named `catalog` at `spec`, and the snapshot that is.
fn described(
    catalog: &str,
    id: &TableIdent,
    metadata: &IcebergMetadata,
    spec: &VersionSpec,
) -> Result<(TableMeta, Option<i64>), KrishivError> {
    let snapshot = metadata.snapshot(spec)?;
    let mut columns = Vec::new();
    let mut column_comments = std::collections::BTreeMap::new();
    for f in snapshot.schema.fields() {
        columns.push(TableColumn::new(
            f.name(),
            f.data_type().clone(),
            f.nullable(),
        ));
        if let Some(c) = f.metadata().comment() {
            column_comments.insert(f.name().to_owned(), c.to_owned());
        }
    }
    let meta = TableMeta {
        ident: TableIdent {
            catalog: catalog.to_owned(),
            namespace: id.namespace.clone(),
            name: id.name.clone(),
        },
        columns,
        version: snapshot.snapshot_id.map(TableVersion),
        kind: TableKind::Table,
        file_metadata: FileMetadata::None,
        column_comments,
    };
    Ok((meta, snapshot.snapshot_id))
}

/// The loaded form of `found`, table `id` of the catalog named `catalog` at `version` (the current snapshot when
/// `None`). `relation` names it in errors; `what` names the table kind in a scan failure. The table writes when there
/// is a `committer`.
pub(super) fn loaded(
    catalog: &str,
    id: &TableIdent,
    version: Option<TableVersion>,
    found: Found,
    relation: String,
    what: &'static str,
    committer: Option<Arc<dyn PointerStore>>,
) -> Result<LoadedDeclared, KrishivError> {
    loaded_within(catalog, id, version, found, relation, what, committer, None)
}

/// [`loaded`], with every file of the table confined to `root` when there is one (a table opened by its path).
#[expect(
    clippy::too_many_arguments,
    reason = "`loaded`'s, which names each of them, and the root"
)]
pub(super) fn loaded_within(
    catalog: &str,
    id: &TableIdent,
    version: Option<TableVersion>,
    found: Found,
    relation: String,
    what: &'static str,
    committer: Option<Arc<dyn PointerStore>>,
    root: Option<Arc<dyn Root>>,
) -> Result<LoadedDeclared, KrishivError> {
    let spec = version.map_or(VersionSpec::Current, |v| VersionSpec::Id(v.0));
    let (meta, snapshot_id) = described(catalog, id, &found.metadata, &spec)?;
    let table = LocalTable {
        catalog: catalog.to_owned(),
        root,
        relation,
        namespace: id.namespace.clone(),
        name: id.name.clone(),
        // A provider opened by snapshot id is a time travel, which takes no write. `found` holds the metadata of
        // this load, so its current snapshot is the one resolved above.
        spec: match snapshot_id {
            Some(id) if committer.is_none() => VersionSpec::Id(id),
            _ => VersionSpec::Current,
        },
        found,
        what,
        committer,
        staged: None,
        registrations: Mutex::new(Vec::new()),
    };
    Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
}

/// The loaded form of `staged`, the table `id` of the catalog named `catalog` that the statement's write creates, or
/// replaces when `replaces`. Until then the catalog holds the old table or none.
///
/// A replaced table is loaded at a version no snapshot has: a statement may read the table it replaces, and that read
/// must find its own load, not this one.
#[cfg(any(feature = "hive-session", feature = "glue-session", feature = "sqlite"))]
pub(super) fn staged(
    catalog: &str,
    id: &TableIdent,
    relation: String,
    what: &'static str,
    staged: Arc<StagedTable>,
    replaces: bool,
) -> Result<LoadedDeclared, KrishivError> {
    let metadata = staged.metadata();
    let (mut meta, _) = described(catalog, id, &metadata, &VersionSpec::Current)?;
    meta.version = replaces.then_some(TableVersion(i64::MIN));
    let metadata_location = format!(
        "{}/metadata/staged.metadata.json",
        metadata.location().trim_end_matches('/')
    );
    let table = LocalTable {
        catalog: catalog.to_owned(),
        root: None,
        relation,
        namespace: id.namespace.clone(),
        name: id.name.clone(),
        spec: VersionSpec::Current,
        found: Found {
            metadata,
            metadata_location,
        },
        what,
        committer: None,
        staged: Some(staged),
        registrations: Mutex::new(Vec::new()),
    };
    Ok(LoadedDeclared::new(meta, Some(Arc::new(table))))
}

/// One loaded table of a catalog without a server, read at the version it was loaded at.
struct LocalTable {
    catalog: String,
    /// The directory every file of the table has to lie in, for a table opened by its path.
    root: Option<Arc<dyn Root>>,
    relation: String,
    namespace: Vec<String>,
    name: String,
    found: Found,
    spec: VersionSpec,
    what: &'static str,
    /// What a commit moves, when the table writes.
    committer: Option<Arc<dyn PointerStore>>,
    /// The table a CTAS or REPLACE prepared, which the write creates or replaces.
    staged: Option<Arc<StagedTable>>,
    /// The storage registrations of the providers opened, kept while the query holds the table.
    registrations: Mutex<Vec<StorageRegistration>>,
}

impl std::fmt::Debug for LocalTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalTable")
            .field("relation", &self.relation)
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

/// The properties that place a table's data files.
const DATA_PATHS: [&str; 3] = [
    "write.data.path",
    "write.object-storage.path",
    "write.folder-storage.path",
];

impl LocalTable {
    /// Refuses a write to a table opened by its path that would leave its directory `root`, or that the commit there
    /// does not carry out.
    fn check_path_write(&self, root: &dyn Root) -> Result<(), KrishivError> {
        let metadata = &self.found.metadata;
        let location = as_uri(metadata.location());
        check_location(&self.catalog, &self.relation, &location, root)?;
        let fail = |reason: &str| Err(failure(&self.catalog, &self.relation, reason.to_owned()));
        if !root.is_at(&location) {
            return fail("its metadata names another directory as the table's location");
        }
        let properties = metadata.properties();
        for path in DATA_PATHS.iter().filter_map(|p| properties.get(*p)) {
            check_location(&self.catalog, &self.relation, &as_uri(path), root)?;
        }
        if properties.contains_key(METADATA_PATH) {
            return Err(unsupported(format!(
                "writing the Iceberg table {} by its path while it sets {METADATA_PATH}",
                self.relation
            )));
        }
        let on = |key: &str, off: &str| {
            properties
                .get(key)
                .is_some_and(|v| !v.trim().eq_ignore_ascii_case(off))
        };
        for (key, off) in [
            ("write.metadata.compression-codec", "none"),
            // The clean-up after a commit does not run for a table opened by its path.
            ("write.metadata.delete-after-commit.enabled", "false"),
        ] {
            if on(key, off) {
                return Err(unsupported(format!(
                    "writing the Iceberg table {} by its path while its property {key} is not {off}",
                    self.relation
                )));
            }
        }
        Ok(())
    }
}

impl DeclaredTable for LocalTable {
    fn check_write_target(&self) -> Result<(), KrishivError> {
        match &self.root {
            None => Ok(()),
            Some(_) if self.committer.is_none() => Err(unsupported(
                "writing an Iceberg table by its path (krishiv.iceberg.pathTables.writes is off; only the \
                 cluster's configuration sets it)"
                    .to_owned(),
            )),
            Some(root) => self.check_path_write(&**root),
        }
    }

    fn open(
        self: Arc<Self>,
        mut inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            if let Some(root) = &self.root {
                inputs.paths = Arc::new(RootedPaths::new(
                    Arc::clone(&inputs.paths),
                    Arc::clone(root),
                    &self.catalog,
                    &self.relation,
                ));
            }
            let registration =
                StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
            let table = OpenTable {
                metadata: self.found.metadata.clone(),
                metadata_location: self.found.metadata_location.clone(),
                namespace: self.namespace.clone(),
                name: self.name.clone(),
                spec: self.spec.clone(),
                committer: None,
                pointer_store: self.committer.clone(),
                staged: self.staged.clone(),
            };
            let (provider, registration) =
                open_iceberg(table, registration, &inputs, self.what).await?;
            self.registrations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(registration);
            Ok(Arc::new(provider) as Arc<dyn TableProvider>)
        })
    }
}
