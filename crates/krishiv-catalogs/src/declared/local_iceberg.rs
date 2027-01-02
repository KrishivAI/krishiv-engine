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
use krishiv_connectors_iceberg::plan::{Selector, VersionSpec};
use krishiv_connectors_iceberg::pointer_store::PointerStore;
use krishiv_connectors_iceberg::{IcebergMetadata, StagedTable, StorageRegistration, WriteBranch};
use krishiv_exec::planner::TableProvider;
#[cfg(any(feature = "hive-session", feature = "glue-session", feature = "sqlite"))]
use krishiv_plan::analyzer::SparkProfile;
use krishiv_plan::analyzer::{BoxFuture, TableIdent, TableMeta};
#[cfg(any(feature = "hive-session", feature = "glue-session", feature = "sqlite"))]
use krishiv_plan::{Pin, TableRead, TableVersion};
use krishiv_session::catalog_registry::{DeclaredTable, LoadedDeclared, ScanInputs};

#[cfg(any(feature = "hive-session", feature = "glue-session", feature = "sqlite"))]
use super::iceberg_read::describe;
use super::iceberg_read::{LastPart, base_table, metadata_table_refused};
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
    pub(super) policy: &'a dyn LocationPolicy,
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
        check_opened(self.catalog, &file, relation, self.policy, "metadata file")?;
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            return Err(fail("its metadata file is not a regular file".to_owned()));
        }
        file.take(self.max_bytes.saturating_add(1))
            .read_to_end(&mut bytes)
            .map_err(|e| fail(format!("its metadata file cannot be read ({})", e.kind())))?;
        self.check_size(bytes.len(), relation)?;
        // `write.metadata.compression-codec = gzip` (PyIceberg and Iceberg Java write `*.gz.metadata.json`). The cap
        // holds for the document too: a small file can expand without bound.
        if bytes.starts_with(&[0x1f, 0x8b]) {
            let mut json = Vec::new();
            flate2::read::GzDecoder::new(bytes.as_slice())
                .take(self.max_bytes.saturating_add(1))
                .read_to_end(&mut json)
                .map_err(|e| fail(format!("its metadata file does not decompress ({e})")))?;
            self.check_size(json.len(), relation)?;
            bytes = json;
        }
        let value = serde_json::from_slice(&bytes)
            .map_err(|e| fail(format!("its metadata file is not JSON ({e})")))?;
        IcebergMetadata::from_json(value)
    }

    /// Refuses a metadata document of `len` bytes past the cap.
    fn check_size(&self, len: usize, relation: &str) -> Result<(), KrishivError> {
        if u64::try_from(len).unwrap_or(u64::MAX) <= self.max_bytes {
            return Ok(());
        }
        Err(KrishivCatalogLimitExceeded {
            source: format!(
                "The metadata file of {relation} in the {} {}",
                self.kind,
                quoted(self.catalog)
            ),
            limit: "bytes".to_owned(),
            value: self.max_bytes.to_string(),
            config: "krishiv.catalog.maxMetadataBytes".to_owned(),
        }
        .into())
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

/// A table a name reaches: what `find` gave, whose table that is, and the selector its last part is.
pub(super) struct Named<T> {
    pub(super) found: T,
    pub(super) namespace: Vec<String>,
    pub(super) name: String,
    pub(super) selector: Option<Selector>,
}

/// The table `id` reaches in Iceberg's order (see [`iceberg_read`](super::iceberg_read)): the full name first, then
/// its prefix with the last part as a selector. `None` when neither is a table.
///
/// # Errors
/// As `find`; the refusal of a metadata table of the catalog named `catalog`.
pub(super) fn find_named<T>(
    catalog: &str,
    id: &TableIdent,
    find: impl Fn(&[String], &str) -> Result<Option<T>, KrishivError>,
) -> Result<Option<Named<T>>, KrishivError> {
    if let Some(found) = find(&id.namespace, &id.name)? {
        return Ok(Some(Named {
            found,
            namespace: id.namespace.clone(),
            name: id.name.clone(),
            selector: None,
        }));
    }
    let (Some((parent, table)), Some(part)) =
        (base_table(&id.namespace), LastPart::parse(&id.name))
    else {
        return Ok(None);
    };
    let Some(found) = find(parent, table)? else {
        return Ok(None);
    };
    match part {
        LastPart::MetadataTable => Err(metadata_table_refused(catalog, parent, table, &id.name)),
        LastPart::Selector(selector) => Ok(Some(Named {
            found,
            namespace: parent.to_vec(),
            name: table.to_owned(),
            selector: Some(selector),
        })),
    }
}

/// The loaded form of a table described by [`describe`](super::iceberg_read::describe) as `meta`, whose scan opens
/// `spec`. `what` names the table kind in a scan failure. The table writes when there is a `committer`, to `branch`
/// when the statement names one.
pub(super) fn loaded(
    meta: TableMeta,
    spec: VersionSpec,
    found: Found,
    relation: String,
    what: &'static str,
    committer: Option<Arc<dyn PointerStore>>,
    branch: Option<WriteBranch>,
) -> LoadedDeclared {
    let table = LocalTable {
        relation,
        namespace: meta.ident.namespace.clone(),
        name: meta.ident.name.clone(),
        // A write takes the current state; `describe` names the snapshot it loaded.
        spec: if committer.is_some() && branch.is_none() {
            VersionSpec::Current
        } else {
            spec
        },
        branch,
        found,
        what,
        committer,
        staged: None,
        registrations: Mutex::new(Vec::new()),
    };
    LoadedDeclared::new(meta, Some(Arc::new(table)))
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
    let (mut meta, _) = describe(
        catalog,
        &id.namespace,
        &id.name,
        &metadata,
        SparkProfile::V4_1,
        None,
        &TableRead::Current,
    )?
    .ok_or_else(|| unsupported(format!("writing {relation}: it has no current state")))?;
    meta.pin = replaces.then(|| Pin::from(TableVersion(i64::MIN)));
    let metadata_location = format!(
        "{}/metadata/staged.metadata.json",
        metadata.location().trim_end_matches('/')
    );
    let table = LocalTable {
        relation,
        namespace: id.namespace.clone(),
        name: id.name.clone(),
        spec: VersionSpec::Current,
        branch: None,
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
    relation: String,
    namespace: Vec<String>,
    name: String,
    found: Found,
    spec: VersionSpec,
    /// The branch the table writes; `None` for the table itself.
    branch: Option<WriteBranch>,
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

impl DeclaredTable for LocalTable {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let registration =
                StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
            let table = OpenTable {
                metadata: self.found.metadata.clone(),
                metadata_location: self.found.metadata_location.clone(),
                namespace: self.namespace.clone(),
                name: self.name.clone(),
                spec: self.spec.clone(),
                branch: self.branch.clone(),
                committer: None,
                pointer_store: self.committer.clone(),
                staged: self.staged.clone(),
                planned: None,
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
