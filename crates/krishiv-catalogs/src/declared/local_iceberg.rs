// SPDX-License-Identifier: Apache-2.0
//! What the declared Iceberg catalogs without a server (`sql`, `hadoop`) share: the read of a table's metadata file
//! from the local disk (checked as the file that was opened, capped, gzip refused) and the loaded table, read
//! through the Iceberg connector at the version it was loaded at.

use std::borrow::Cow;
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::{KrishivCatalogLimitExceeded, KrishivError};
use krishiv_connectors_iceberg::plan::VersionSpec;
use krishiv_connectors_iceberg::{IcebergMetadata, PointerStore, StorageRegistration};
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
    /// `KRISHIV_CATALOG_LOCATION_REFUSED`; `KRISHIV_UNSUPPORTED_FEATURE` for an object-store or gzip metadata
    /// file; `KRISHIV_CATALOG_LIMIT_EXCEEDED` past `max_bytes`; `KRISHIV_CATALOG_FAILURE` for a file that cannot be
    /// read or is not JSON.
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

    /// The metadata document in `bytes`, the whole of a metadata file.
    ///
    /// # Errors
    /// [`Self::read`]'s for what the file holds.
    pub(super) fn parse(
        &self,
        bytes: &[u8],
        relation: &str,
    ) -> Result<IcebergMetadata, KrishivError> {
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > self.max_bytes {
            return Err(self.too_large(relation));
        }
        // `write.metadata.compression-codec = gzip` (PyIceberg and Iceberg Java write `*.gz.metadata.json`).
        if bytes.starts_with(&[0x1f, 0x8b]) {
            return Err(unsupported(format!(
                "reading the gzip-compressed metadata file of {relation} through a {} (only an uncompressed \
                 metadata file is read; write the table with `write.metadata.compression-codec = none`)",
                self.kind
            )));
        }
        let value = serde_json::from_slice(bytes).map_err(|e| {
            failure(
                self.catalog,
                relation,
                format!("its metadata file is not JSON ({e})"),
            )
        })?;
        IcebergMetadata::from_json(value)
    }
}

/// The loaded form of `found`, table `id` of the catalog named `catalog` at `version` (the current snapshot when
/// `None`). `relation` names it in errors; `what` names the table kind in a scan failure.
/// `pointer` commits the table's writes; a table without one is read-only.
pub(super) fn loaded(
    catalog: &str,
    id: &TableIdent,
    version: Option<TableVersion>,
    found: Found,
    relation: String,
    what: &'static str,
    pointer: Option<Arc<dyn PointerStore>>,
) -> Result<LoadedDeclared, KrishivError> {
    loaded_within(catalog, id, version, found, relation, what, pointer, None)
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
    pointer: Option<Arc<dyn PointerStore>>,
    root: Option<Arc<dyn Root>>,
) -> Result<LoadedDeclared, KrishivError> {
    let spec = version.map_or(VersionSpec::Current, |v| VersionSpec::Id(v.0));
    let snapshot = found.metadata.snapshot(&spec)?;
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
    let table = LocalTable {
        catalog: catalog.to_owned(),
        root,
        relation,
        namespace: id.namespace.clone(),
        name: id.name.clone(),
        // Writes start from the table's current version, never from a pinned one.
        spec: if pointer.is_some() {
            VersionSpec::Current
        } else {
            snapshot
                .snapshot_id
                .map_or(VersionSpec::Current, VersionSpec::Id)
        },
        found,
        what,
        pointer,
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
    /// What commits the table's writes, when the catalog writes.
    pointer: Option<Arc<dyn PointerStore>>,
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
            Some(_) if self.pointer.is_none() => Err(unsupported(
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
                pointer: self.pointer.clone(),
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
