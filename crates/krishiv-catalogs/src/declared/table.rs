// SPDX-License-Identifier: Apache-2.0
//! A declared Iceberg REST catalog as the analyzer sees it (design P3-T067 PR-58b): `loadTable`
//! mapped to the analyzer's metadata, and the table's scans opened through the Iceberg connector.
//!
//! - **Metadata.** The `metadata` document of the `loadTable` response is the table's (as Java's
//!   REST catalog takes it): its schema becomes the columns (Iceberg `doc` as the column comment),
//!   the snapshot read becomes the version (the current snapshot, or the one an `AS OF` clause or a
//!   name such as `t.branch_x` picks, `iceberg_read.rs`).
//!   Read restrictions are refused by the client before anything is returned, and so is server-side planning at
//!   a catalog that does not offer it.
//! - **Planned by the catalog** (`scan-planning-mode = server`). A read takes its files from the catalog's plan
//!   (`table/plan.rs`) and no manifest is read; a write, a procedure or an `ALTER TABLE` is refused.
//! - **Table `config`.** The reads use the server's store configuration, or (`storage = vended`) the vended
//!   credential keys and the store options `allowConfigKeys` lists (`store_options.rs`); no other key reaches a store.
//!   An `s3.endpoint` not listed is not used, which a read logs when the server has no `fs.s3a.endpoint` (SK3 E2);
//!   vended keys for a store that is not AWS are then refused (`vended.rs`). A catalog-supplied
//!   `token` is kept only with a vended answer, as the bearer of that table's `loadCredentials` and
//!   reload (`vended.rs`) and of its signing requests; otherwise it is dropped (and the RFC 8693 token-type keys beside it
//!   always are); refresh-endpoint keys are dropped and never followed. A response asking for remote signing
//!   (`s3.remote-signing-enabled`, or `signer.*` keys or a `remote-signing-config` without credentials) is
//!   read and written through the catalog's signer (`iceberg_rest/signer.rs`, §4.5) under vended storage, only
//!   under the table's location: a write whose `write.data.path` or `write.metadata.path` is outside it is refused.
//!   With no signer (another storage, a signer off the catalog's origin) the table is refused
//!   (`KRISHIV_UNSUPPORTED_FEATURE`). The commit itself is an ordinary catalog request, not signed.
//! - **Metadata cache (§3.5).** A `loadTable` answer is kept [`METADATA_TTL`] per table and
//!   cache identity (the caller's and its token's claims on a `delegated` catalog, the catalog's
//!   otherwise; `cache_identity`), so a revoked grant is seen within the TTL; `REFRESH TABLE`
//!   drops the table's entries for every identity and moves the catalog's epoch.
//! - **Reads.** `storage = allowed-prefixes`: the query's I/O and path placement (confined by the
//!   session in server mode). `storage = vended`: only the vended credentials, only under their prefixes
//!   (`vended.rs`); no ambient fallback is tried.
//! - **Writes (PR-36c part 2).** Only with `option.write = true` (default `false`: read-only, as
//!   before): a table loaded at its current version or at the head of a branch opens with a committer, a [`RestCommitter`]
//!   (the connector's `RestCommitTransport`) sending each commit through
//!   [`RestClient::commit_table_as`] for the caller that loaded it, and probing with
//!   `snapshots=all` straight from the catalog (never this cache). The provider then accepts
//!   appends, overwrites and copy-on-write row-level changes; its data and metadata files go
//!   through the same I/O and path placement as its reads. A time-travelled table never writes.
//! - **Procedures.** `CALL cat.system.*` opens its table with the same committer; with `storage = vended` it asks for
//!   a write credential first ([`VendedOp::ReadWrite`]) and reads, writes and deletes files with it alone.
//! - **Views (P4 ice-views).** Loaded, listed and dropped for the caller that asks ([`CallerSqlViews`]), never cached;
//!   the `config` of a `loadView` answer is dropped.
//!   `register_table` reads the metadata file through the catalog's declared paths, because no credential
//!   exists before the table does (so `storage = vended` may refuse it), then sends one register request that is
//!   never repeated: an answer that does not say whether it applied is a commit of unknown state.
//!   `snapshot` stages its table as a CTAS does (`table/staged.rs`), and its one commit creates it with the files.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use krishiv_common::config::{CATALOG_MAX_METADATA_BYTES, ConfigValue};
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivIcebergCommitStateUnknown,
    KrishivIcebergProcedureTableNotFound, KrishivUnsupportedFeature, SchemaNotFound,
    TableOrViewAlreadyExists,
};
use krishiv_common::secret::{OptionValue, SecretString};
use krishiv_connectors_iceberg::plan::{Selector, VersionSpec};
use krishiv_connectors_iceberg::pointer_store::PointerStore;
use krishiv_connectors_iceberg::procedure as maintenance_procedure;
use krishiv_connectors_iceberg::rest_plan::{PlanRequest, ServerPlan};
use krishiv_connectors_iceberg::{
    IcebergMetadata, IcebergTable, IcebergTableProvider, IcebergViewMetadata, NewTable,
    ProcedureTables, RestCommitTransport, ServerPlannedProvider, StagedTable, StorageRegistration,
    TransportFailure, TransportReply, WriteBranch,
};
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::{BoxFuture, NameForm, StoredView, TableIdent, TableMeta, ViewDraft};
use krishiv_plan::procedure::Procedure;
use krishiv_plan::{TableFormatIdentity, TableIdentity, TableRead, TableStorage};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogStorage};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerSqlViews, CallerViews, CallerWrite, CatalogCaller, DeclaredTable,
    LoadedDeclared, ScanInputs,
};

use super::iceberg_read::{
    LastPart, base_table, describe, followed_branch, is_writable, metadata_table_refused,
    write_branch,
};
use super::rest_views::{self, RestViewWrite};
use super::store_options::{S3_ENDPOINT_KEY, StoreOptions};
use super::vended::{
    CacheIdentity, Instance, Refetch, VendedAnswer, VendedCache, VendedOp, VendedRead,
    cache_identity, cache_scope,
};
use super::{quoted, rest_caller};
use crate::iceberg_rest::signer::{RestSigner, SignerKeys};
use crate::iceberg_rest::types::{CatalogConfig, error_model};
use crate::iceberg_rest::{
    CommitFailure, CommitReply, LoadedTable, RestCaller, RestClient, RestError, RestLimits,
    Snapshots,
};
use crate::location::{LocationPolicy, LocationRule, RemoteLocationPolicy, refused};
use krishiv_store::CredentialScope;
use krishiv_store::RemoteSigner;

/// Iceberg's metadata table names (`MetadataTableType` at apache-iceberg-1.12.0), lower case.
const METADATA_TABLES: [&str; 16] = [
    "entries",
    "files",
    "data_files",
    "delete_files",
    "history",
    "metadata_log_entries",
    "snapshots",
    "refs",
    "manifests",
    "partitions",
    "all_data_files",
    "all_delete_files",
    "all_files",
    "all_manifests",
    "all_entries",
    "position_deletes",
];

/// Whether `name` is an Iceberg metadata table name, in any letter case.
pub(super) fn is_metadata_table(name: &str) -> bool {
    METADATA_TABLES.iter().any(|m| m.eq_ignore_ascii_case(name))
}

/// How long a `loadTable` answer is kept (design P3-T067 §3.5, LH §2.3 `ttl(30s)`).
pub(crate) const METADATA_TTL: Duration = Duration::from_secs(30);

/// Most `loadTable` answers one catalog keeps; past it the oldest goes.
const MAX_ENTRIES: usize = 4096;

/// The table `config` keys that ask for remote signing on their own.
const SIGNING: &str = "s3.remote-signing-enabled";

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// What Krishiv keeps of one `loadTable` answer: the parsed metadata and what a read refuses.
#[derive(Debug)]
struct Loaded {
    metadata: IcebergMetadata,
    metadata_location: String,
    /// The answer asks for remote signing (§4.5).
    signing: bool,
    /// The catalog plans the table's scans (`table/plan.rs`): its manifests are not to be read.
    server_plan: bool,
    /// The `token` of the answer's `config`, for the planning requests of a `server_plan` table.
    table_token: Option<SecretString>,
    /// The signer the answer names, for a `signing` table.
    signer: SignerKeys,
    /// The host of the `s3.endpoint` the answer names (table or credential `config`) when `allowConfigKeys` does not
    /// list the key, so no read uses it (module docs): kept only to say so when the server has no store endpoint.
    store_endpoint: Option<String>,
    /// The unused-endpoint warning was logged for this answer: once per loaded table, not per scan.
    endpoint_warned: AtomicBool,
    /// The answer's vended credentials (`storage = vended` only; module docs of `vended.rs`).
    vended: Option<Arc<VendedAnswer>>,
    /// The store options the answer names, of the keys `allowConfigKeys` lists.
    store_options: StoreOptions,
}

mod create;
mod ddl;
mod plan;
mod staged;

/// A `loadTable` cache key: the cache identity, the namespace and the table as asked, and whether
/// only metadata was asked for (such an answer has no vended part, so a query never takes it).
type Key = (CacheIdentity, Vec<String>, String, bool);

/// The `loadTable` cache, shared with the commit endpoints of the tables it served.
type SharedCache = Arc<Mutex<HashMap<Key, (Instant, Arc<Loaded>)>>>;

/// A declared Iceberg REST catalog (module docs).
#[derive(Debug, Clone)]
pub(crate) struct RestCatalog {
    pub(super) name: String,
    pub(super) client: Arc<RestClient>,
    storage: CatalogStorage,
    /// `allowConfigKeys`: the catalog's store options its tables' reads and writes take.
    allow_config_keys: Arc<BTreeSet<String>>,
    delegated: bool,
    /// `option.write = true`: tables loaded at their current version or a branch's head accept writes.
    writes: bool,
    ttl: Duration,
    pub(super) epoch: Arc<AtomicU64>,
    cache: SharedCache,
    /// The vended answers (one cache per process, §4.3), keyed with `instance`.
    vended: Arc<VendedCache>,
    /// This catalog's own part of every vended key: unique in the process.
    instance: u64,
    /// Retires `instance` when the last clone of this catalog drops.
    _owner: Arc<Instance>,
}

impl RestCatalog {
    /// `per_user`: the catalog answers per user (`delegated`, or `option.actAsUser`), so a
    /// `loadTable` answer is cached per cache identity, never shared between users.
    pub(crate) fn new(
        decl: &CatalogDecl,
        per_user: bool,
        client: Arc<RestClient>,
        ttl: Duration,
        writes: bool,
        vended: Arc<VendedCache>,
    ) -> Self {
        let owner = Instance::register(&vended);
        Self {
            name: decl.name.clone(),
            client,
            storage: decl.storage,
            allow_config_keys: Arc::new(decl.allow_config_keys.clone()),
            delegated: per_user,
            writes,
            ttl,
            epoch: Arc::new(AtomicU64::new(0)),
            cache: Arc::new(Mutex::new(HashMap::new())),
            instance: owner.id,
            _owner: owner,
            vended,
        }
    }

    /// The cache key of `caller`'s load of `namespace.name`: per caller on a delegated
    /// catalog, per catalog otherwise (§3.5).
    fn key(&self, caller: &CatalogCaller, namespace: &[String], name: &str) -> Key {
        let identity = cache_identity(caller, &self.name, self.delegated);
        (
            identity,
            namespace.to_vec(),
            name.to_owned(),
            caller.metadata_only,
        )
    }

    /// The table `parent.table` read through the last part of a longer name: `t.branch_x` and the other selectors
    /// read a version of it, a metadata table (`t.files`) is refused (design §4.1). Asked only once the longer
    /// name itself is known to be no table, which is Iceberg's order; a caller who may not load `parent.table`
    /// gets that table's error.
    pub(super) async fn load_part(
        &self,
        caller: &CatalogCaller,
        (parent, table): (&[String], &str),
        last: &str,
        read: &TableRead,
    ) -> Result<Option<LoadedDeclared>, KrishivError> {
        let Some(part) = LastPart::parse(last) else {
            return Ok(None);
        };
        let Some(loaded) = self.loaded(caller, parent, table).await? else {
            return Ok(None);
        };
        match part {
            LastPart::MetadataTable => Err(metadata_table_refused(&self.name, parent, table, last)),
            LastPart::Selector(s) => self.open(caller, (parent, table), loaded, Some(s), read),
        }
    }

    /// The loaded table `namespace.name` as `selector` and `read` ask for it.
    fn open(
        &self,
        caller: &CatalogCaller,
        (namespace, name): (&[String], &str),
        loaded: Arc<Loaded>,
        selector: Option<Selector>,
        read: &TableRead,
    ) -> Result<Option<LoadedDeclared>, KrishivError> {
        let Some((mut meta, spec)) = describe(
            &self.name,
            namespace,
            name,
            &loaded.metadata,
            caller.profile,
            selector,
            read,
        )?
        else {
            return Ok(None);
        };
        let relation = self.relation(namespace, name);
        let vended = self.vended_access(caller, namespace, name, &loaded, VendedOp::Read);
        meta.identity = Some(iceberg_identity(
            loaded.metadata.table_uuid(),
            followed_branch(&meta.canonical),
            &loaded.metadata_location,
            if vended.is_some() {
                TableStorage::Vended
            } else {
                TableStorage::Node
            },
        ));
        // Only the current version and the head of a branch write: their commits are based on this answer's metadata.
        let branch = write_branch(&meta, read);
        let committer =
            (self.writes && !loaded.server_plan && is_writable(&meta, read)).then(|| {
                RestCommitter {
                    client: Arc::clone(&self.client),
                    caller: rest_caller(caller),
                    namespace: namespace.to_vec(),
                    table: name.to_owned(),
                    relation: relation.clone(),
                    cache: Arc::clone(&self.cache),
                    epoch: Arc::clone(&self.epoch),
                    staged: None,
                }
            });
        let planner = loaded.server_plan.then(|| plan::Planner {
            client: Arc::clone(&self.client),
            caller: rest_caller(caller),
            namespace: namespace.to_vec(),
            table: name.to_owned(),
            relation: relation.clone(),
            token: Arc::new(Mutex::new(loaded.table_token.clone())),
        });
        let vended_write = committer.as_ref().and_then(|_| {
            self.vended_access(caller, namespace, name, &loaded, VendedOp::ReadWrite)
        });
        let signer = self.signer(caller, namespace, name, &loaded);
        let table = RestTable {
            relation,
            planner,
            vended,
            vended_write,
            signer,
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            loaded,
            spec: if committer.is_some() && branch.is_none() {
                VersionSpec::Current
            } else {
                spec
            },
            branch,
            committer: committer.map(Arc::new),
            registrations: Mutex::new(Vec::new()),
        };
        Ok(Some(LoadedDeclared::new(meta, Some(Arc::new(table)))))
    }

    /// Runs the blocking client call `call` off the compute workers (on the blocking pool inside
    /// a tokio runtime, else on the caller's thread, which is blocking already).
    pub(super) async fn blocking<T: Send + 'static>(
        &self,
        call: impl FnOnce(&RestClient) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let client = Arc::clone(&self.client);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                // A statement that is cancelled is not ended while this call runs.
                let kept = krishiv_exec::kept();
                handle
                    .spawn_blocking(move || {
                        let _kept = kept;
                        call(&client)
                    })
                    .await
                    .map_err(|_| {
                        RestError::Transport("the catalog call did not finish".to_owned())
                            .into_error(self.client.name(), "the table", &RestLimits::default())
                    })?
            }
            Err(_) => call(&client),
        }
    }

    /// `caller`'s answer for `namespace.name`: cached while fresh, else loaded and kept.
    async fn loaded(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        name: &str,
    ) -> Result<Option<Arc<Loaded>>, KrishivError> {
        let key = self.key(caller, namespace, name);
        if let Some((at, hit)) = self
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            && at.elapsed() < self.ttl
        {
            return Ok(Some(Arc::clone(hit)));
        }
        let who = rest_caller(caller);
        let (ns, table) = (namespace.to_vec(), name.to_owned());
        // Read before the request: a `REFRESH TABLE` after it keeps this answer out of the vended cache.
        let drops = self.vended.drops();
        let epoch_before = self.epoch.load(Ordering::SeqCst);
        let with_config = !self.allow_config_keys.is_empty();
        let Some((found, server)) = self
            .blocking(move |c| {
                let Some(found) = c.load_table_as(&who, &ns, &table)? else {
                    return Ok(None);
                };
                let server = with_config.then(|| c.catalog_config_as(&who)).transpose()?;
                Ok(Some((found, server)))
            })
            .await?
        else {
            return Ok(None);
        };
        let loaded = Arc::new(self.keep(
            namespace,
            name,
            found,
            server.as_ref(),
            drops,
            caller.metadata_only,
        )?);
        let mut cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        // A `REFRESH TABLE` since the request (any table's, as in the vended cache), or a commit or refresh that
        // moved the epoch while this load ran: this answer serves its own query only, so no later query reuses
        // metadata the refresh or commit made stale (review 2ed68fa67 nit 1). Checked under the cache lock;
        // `refresh` moves the count before its `retain`, so no stale insert survives.
        if self.vended.drops() != drops || self.epoch.load(Ordering::SeqCst) != epoch_before {
            return Ok(Some(loaded));
        }
        if cache.len() >= MAX_ENTRIES && !cache.contains_key(&key) {
            let oldest = cache
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                cache.remove(&k);
            }
        }
        cache.insert(key, (Instant::now(), Arc::clone(&loaded)));
        Ok(Some(loaded))
    }

    /// What is kept of `found` (module docs): the parsed metadata, and with `storage = vended` its
    /// vended part ([`VendedAnswer::of_table`]: the credential keys and the table token only), which
    /// then lives in this 30 s table cache beside the `VendedCache`, and the allowed store options over those of
    /// the catalog's own configuration `server` ([`StoreOptions`]). Every other `config` value is
    /// dropped here, and so is every credential when the storage is not vended.
    fn keep(
        &self,
        namespace: &[String],
        name: &str,
        found: LoadedTable,
        server: Option<&CatalogConfig>,
        drops: u64,
        metadata_only: bool,
    ) -> Result<Loaded, KrishivError> {
        let what = self.relation(namespace, name);
        let Some(metadata_location) = found.metadata_location.clone() else {
            return Err(self.fault(&what, "a table without a metadata location (staged)"));
        };
        let signing = asks_for_signing(&found);
        let store_options = StoreOptions::new(&self.allow_config_keys, server, &found);
        let server_plan = found.planned_by_server();
        let table_token = server_plan
            .then(|| crate::iceberg_rest::vended::table_token(&found.config))
            .flatten();
        let config = |key| found.config.get(key).map(|v| v.expose_secret().to_owned());
        // The spec's names first, then the ones Iceberg used before them.
        let signer = SignerKeys {
            uri: config("signer.uri").or_else(|| config("s3.signer.uri")),
            endpoint: config("signer.endpoint").or_else(|| config("s3.signer.endpoint")),
            config: found.remote_signing.clone().unwrap_or_default(),
        };
        let store_endpoint = unused_store_endpoint(&self.allow_config_keys, &found);
        let vended = (self.storage == CatalogStorage::Vended && !metadata_only)
            .then(|| Arc::new(VendedAnswer::of_table(&found, drops, self.vended.now())));
        // A format version Krishiv does not read keeps its own error, which names the version.
        let metadata =
            IcebergMetadata::from_json(found.metadata).map_err(|e| match e.error_class() {
                ErrorClass::KrishivUnsupportedFeature => e,
                _ => self.fault(&what, "table metadata that does not parse"),
            })?;
        Ok(Loaded {
            metadata,
            metadata_location,
            signing,
            server_plan,
            table_token,
            signer,
            store_endpoint,
            endpoint_warned: AtomicBool::new(false),
            vended,
            store_options,
        })
    }

    /// What opening `namespace.name`, loaded for `caller` as `loaded`, for `op` needs to ask for credentials; `None`
    /// unless `storage = vended`.
    fn vended_access(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        name: &str,
        loaded: &Loaded,
        op: VendedOp,
    ) -> Option<VendedRead> {
        (self.storage == CatalogStorage::Vended).then(|| VendedRead {
            cache: Arc::clone(&self.vended),
            key: {
                let (identity, namespace, name, _) = self.key(caller, namespace, name);
                (self.instance, identity, namespace, name, op)
            },
            identity: caller.identity.clone(),
            delegated: self.delegated,
            refetch: Arc::new(Refetch {
                client: Arc::clone(&self.client),
                caller: rest_caller(caller),
                namespace: namespace.to_vec(),
                table: name.to_owned(),
                catalog: self.name.clone(),
                relation: self.relation(namespace, name),
                location: loaded
                    .vended
                    .as_ref()
                    .map(|a| a.location().to_owned())
                    .unwrap_or_default(),
                op,
            }),
            staged: false,
        })
    }

    /// The signer of a `signing` table: `None` if the table is not one, the catalog is not
    /// `storage = vended`, or the answer's signer address is refused.
    fn signer(
        &self,
        caller: &CatalogCaller,
        namespace: &[String],
        name: &str,
        loaded: &Loaded,
    ) -> Option<Arc<dyn RemoteSigner>> {
        if !loaded.signing || self.storage != CatalogStorage::Vended {
            return None;
        }
        let signer = RestSigner::new(
            Arc::clone(&self.client),
            rest_caller(caller),
            self.relation(namespace, name),
            (namespace, name),
            &loaded.signer,
            loaded
                .vended
                .as_ref()
                .and_then(|a| a.table_token().cloned()),
        )
        .ok()?;
        Some(Arc::new(signer))
    }

    pub(super) fn relation(&self, namespace: &[String], name: &str) -> String {
        std::iter::once(self.name.as_str())
            .chain(namespace.iter().map(String::as_str))
            .chain(std::iter::once(name))
            .map(quoted)
            .collect::<Vec<_>>()
            .join(".")
    }

    /// A catalog fault for `what`: `detail` is Krishiv's own fixed text, in the log and in the error's reason
    /// (never a server's text).
    pub(super) fn fault(&self, what: &str, detail: &'static str) -> KrishivError {
        tracing::warn!(target: "krishiv::catalog", catalog = self.name.as_str(), table = what, detail, "an Iceberg REST catalog returned a table Krishiv cannot read");
        krishiv_common::error::KrishivCatalogFailure {
            catalog: quoted(&self.name),
            relation_name: what.to_owned(),
            reason: detail.to_owned(),
        }
        .into()
    }
}

/// Whether a `loadTable` answer asks for remote signing (§4.5): the S3 signing flag, or signer
/// keys or a signing configuration with no credential to read with.
pub(super) fn asks_for_signing(t: &LoadedTable) -> bool {
    let flag = t
        .config
        .get(SIGNING)
        .is_some_and(|v| v.expose_secret().trim().eq_ignore_ascii_case("true"));
    let signer = t.remote_signing.is_some() || t.config.keys().any(|k| k.starts_with("signer."));
    let credentials =
        !t.storage_credentials.is_empty() || t.config.contains_key("s3.access-key-id");
    flag || (signer && !credentials)
}

/// The host of the S3 endpoint a `loadTable` answer names, in its table `config` or a storage
/// credential's: only the host, never a path or user info.
fn named_store_endpoint(t: &LoadedTable) -> Option<String> {
    std::iter::once(&t.config)
        .chain(t.storage_credentials.iter().map(|c| &c.config))
        .find_map(|config| config.get(S3_ENDPOINT_KEY))
        .and_then(|v| krishiv_store::egress::host_of(v.expose_secret().trim()))
}

/// The endpoint the answer names and Krishiv will not use: `None` when `allowConfigKeys` lists `s3.endpoint`.
fn unused_store_endpoint(allowed: &BTreeSet<String>, t: &LoadedTable) -> Option<String> {
    if allowed.contains(S3_ENDPOINT_KEY) {
        return None;
    }
    named_store_endpoint(t)
}

impl CallerSqlViews for RestCatalog {
    fn load_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        form: NameForm,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>> {
        Box::pin(async move {
            // As for tables: no temporary relation lives here, and a view needs a namespace.
            if form.temporary_only || id.namespace.is_empty() {
                return Ok(None);
            }
            let who = rest_caller(caller);
            let (namespace, name) = (id.namespace.clone(), id.name.clone());
            let Some(loaded) = self
                .blocking(move |c| c.load_view_as(&who, &namespace, &name))
                .await?
            else {
                return Ok(None);
            };
            let ident = TableIdent {
                catalog: self.name.clone(),
                namespace: id.namespace.clone(),
                name: id.name.clone(),
            };
            IcebergViewMetadata::from_json(loaded.metadata)?
                .stored_view(ident)
                .map(Some)
        })
    }

    fn list_views<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        let (who, namespace) = (rest_caller(caller), namespace.to_vec());
        Box::pin(self.blocking(move |c| {
            Ok(c.list_views_as(&who, &namespace)?
                .map(|ids| ids.into_iter().map(|t| t.name).collect()))
        }))
    }

    fn drop_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let who = rest_caller(caller);
        let (namespace, name) = (id.namespace.clone(), id.name.clone());
        Box::pin(async move {
            let dropped = self
                .blocking(move |c| c.drop_view_as(&who, &namespace, &name))
                .await?;
            if dropped {
                // Plans that read the view are analyzed again.
                self.epoch.fetch_add(1, Ordering::SeqCst);
            }
            Ok(dropped)
        })
    }

    fn create_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let storage = self.view_storage(id, inputs)?;
            let draft = draft.clone();
            self.write_view(caller, id, move |w| w.create(&draft, &storage))
                .await
        })
    }

    fn replace_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let storage = self.view_storage(id, inputs)?;
            let draft = draft.clone();
            self.write_view(caller, id, move |w| w.replace(&draft, &storage))
                .await
        })
    }

    fn alter_view_properties<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        set: &'a BTreeMap<String, String>,
        unset: &'a [String],
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let (set, unset) = (set.clone(), unset.to_vec());
        Box::pin(self.write_view(caller, id, move |w| w.alter(&set, &unset)))
    }

    fn rename_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        let to = self.own_ident(to);
        Box::pin(self.write_view(caller, from, move |w| w.rename(&to)))
    }
}

impl RestCatalog {
    fn own_ident(&self, id: &TableIdent) -> TableIdent {
        TableIdent {
            catalog: self.name.clone(),
            namespace: id.namespace.clone(),
            name: id.name.clone(),
        }
    }

    /// The session's storage, whose clock times a view's versions.
    fn view_storage(
        &self,
        id: &TableIdent,
        inputs: Option<ScanInputs>,
    ) -> Result<StorageRegistration, KrishivError> {
        let Some(inputs) = inputs else {
            return Err(super::unsupported(format!(
                "writing the view {} without the storage settings of a session",
                rest_views::relation(&self.own_ident(id))
            )));
        };
        Ok(StorageRegistration::new(
            inputs.io.clone(),
            Arc::clone(&inputs.paths),
        ))
    }

    /// Runs one view write off the compute workers. Plans that read the view are analyzed again, also after an
    /// error: the change can have landed.
    async fn write_view<T: Send + 'static>(
        &self,
        caller: &CatalogCaller,
        id: &TableIdent,
        write: impl FnOnce(RestViewWrite<'_>) -> Result<T, KrishivError> + Send + 'static,
    ) -> Result<T, KrishivError> {
        let (who, ident) = (rest_caller(caller), self.own_ident(id));
        let done = self
            .blocking(move |c| write(RestViewWrite::new(c, who, ident)))
            .await;
        self.epoch.fetch_add(1, Ordering::SeqCst);
        done
    }
}

impl CallerCatalog for RestCatalog {
    fn as_write(&self) -> Option<&dyn CallerWrite> {
        self.writes.then_some(self)
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    fn base_table(&self, id: &TableIdent) -> Option<TableIdent> {
        super::iceberg_read::base_ident(id)
    }

    fn as_views(&self) -> Option<&dyn CallerViews> {
        self.client
            .keeps_metric_views()
            .then_some(self as &dyn CallerViews)
    }

    fn as_sql_views(&self) -> Option<&dyn CallerSqlViews> {
        Some(self)
    }

    fn writes_views(&self) -> bool {
        self.writes
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, read, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        Box::pin(async move {
            // No temporary relation lives here, and a table needs a namespace.
            if form.temporary_only || id.namespace.is_empty() {
                return Ok(None);
            }
            if let Some(loaded) = self.loaded(caller, &id.namespace, &id.name).await? {
                return self.open(caller, (&id.namespace, &id.name), loaded, None, &read);
            }
            match base_table(&id.namespace) {
                Some(base) => self.load_part(caller, base, &id.name, &read).await,
                None => Ok(None),
            }
        })
    }

    fn load_procedure<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        inputs: ScanInputs,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn Procedure>>, KrishivError>> {
        let tables = Arc::new(RestProcedureTables {
            catalog: self.clone(),
            caller: caller.clone(),
            inputs,
            // `__alter_table` and `__alter_refs`, the session's names for `ALTER TABLE`.
            alters: name.starts_with("__alter_"),
            registrations: Mutex::new(Vec::new()),
        });
        Box::pin(async move { Ok(maintenance_procedure(name, tables)) })
    }

    fn invalidate(&self, _caller: &CatalogCaller, id: &TableIdent) {
        // REST identifiers go to the catalog as written, by the analyzer and by `REFRESH
        // TABLE` alike (the catalog decides what a spelling names), so the entries of this
        // exact spelling are the ones a refresh drops. The count moves first: a load that read the old one and
        // inserts before this `retain` is removed by it, and one inserting after sees the new count (`loaded`).
        self.vended
            .drop_table(self.instance, &id.namespace, &id.name);
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(_, ns, name, _), _| !(ns == &id.namespace && name == &id.name));
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    fn refresh<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            self.invalidate(caller, id);
            if id.namespace.is_empty() {
                return Ok(false);
            }
            Ok(self
                .loaded(caller, &id.namespace, &id.name)
                .await?
                .is_some())
        })
    }

    fn list_namespaces<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        parent: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<Vec<String>>>, KrishivError>> {
        let who = rest_caller(caller);
        let parent = parent.to_vec();
        Box::pin(self.blocking(move |c| c.list_namespaces_as(&who, &parent)))
    }

    fn list_tables<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        let who = rest_caller(caller);
        let namespace = namespace.to_vec();
        Box::pin(async move {
            Ok(self
                .blocking(move |c| c.list_tables_as(&who, &namespace))
                .await?
                .map(|ids| ids.into_iter().map(|t| t.name).collect()))
        })
    }
}

/// The tables a maintenance procedure of a declared REST catalog works on (design P3-T027
/// PR-36e §2): each opened at its current version with the catalog's commit endpoint, for the
/// caller that made the call.
struct RestProcedureTables {
    catalog: RestCatalog,
    caller: CatalogCaller,
    inputs: ScanInputs,
    /// An `ALTER TABLE`: only a commit, no file written, so it may correct a `write.*.path` that a
    /// signed write is refused for.
    alters: bool,
    /// Kept while the procedure runs: the storage registrations its files are read through.
    registrations: Mutex<Vec<StorageRegistration>>,
}

impl std::fmt::Debug for RestProcedureTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestProcedureTables")
            .field("catalog", &self.catalog.name)
            .finish_non_exhaustive()
    }
}

impl RestProcedureTables {
    fn not_found(&self, name: &str) -> KrishivError {
        KrishivIcebergProcedureTableNotFound {
            table: format!("'{name}'"),
            catalog: format!("'{}'", self.catalog.name),
        }
        .into()
    }

    /// `(namespace, table)` of the table a call names, which must have a namespace.
    fn target(&self, name: &str) -> Result<(Vec<String>, String), KrishivError> {
        split_name(&self.catalog.name, name)?.ok_or_else(|| self.not_found(name))
    }

    /// Refuses a procedure on a catalog declared read-only.
    fn check_writes(&self, namespace: &[String], table: &str) -> Result<(), KrishivError> {
        if self.catalog.writes {
            return Ok(());
        }
        Err(unsupported(format!(
            "an Iceberg procedure or ALTER TABLE on the table {} (the catalog is declared read-only: \
             set option.write = true)",
            self.catalog.relation(namespace, table)
        )))
    }

    /// `loaded` as the table a procedure works on, committing through the catalog; `staged` is the create its first
    /// commit makes, for a table the catalog does not hold yet.
    async fn built(
        &self,
        namespace: Vec<String>,
        table: String,
        loaded: &Loaded,
        staged: Option<staged::StagedCommit>,
    ) -> Result<IcebergTable, KrishivError> {
        let catalog = &self.catalog;
        let relation = catalog.relation(&namespace, &table);
        if loaded.server_plan {
            return Err(unsupported(format!(
                "an Iceberg procedure or ALTER TABLE on the REST table {relation}, whose scans the catalog plans"
            )));
        }
        // `storage = vended`: a write credential, asked for before any file is read, so a caller who may not
        // write the table is refused before the work, not after it.
        let access = catalog
            .vended_access(
                &self.caller,
                &namespace,
                &table,
                loaded,
                VendedOp::ReadWrite,
            )
            .map(|v| VendedRead {
                staged: staged.is_some(),
                ..v
            });
        let signer = catalog.signer(&self.caller, &namespace, &table, loaded);
        let paths = match &access {
            Some(v) if loaded.signing => {
                if !self.alters {
                    check_signed_write(v.refetch.catalog(), &relation, &loaded.metadata)?;
                }
                signed_paths(v, signer, loaded, &self.inputs, &relation)?
            }
            _ if loaded.signing => return Err(no_signer(&relation)),
            Some(v) => vended_paths(v, loaded, &self.inputs, &relation).await?,
            None => Arc::clone(&self.inputs.paths),
        };
        let committer = Arc::new(RestCommitter {
            client: Arc::clone(&catalog.client),
            caller: rest_caller(&self.caller),
            namespace: namespace.clone(),
            table: table.clone(),
            relation,
            cache: Arc::clone(&catalog.cache),
            epoch: Arc::clone(&catalog.epoch),
            staged: staged.map(Arc::new),
        });
        let registration = StorageRegistration::new(self.inputs.io.clone(), paths);
        let built = IcebergTable::from_metadata(
            &registration,
            &loaded.metadata,
            &loaded.metadata_location,
            &namespace,
            &table,
            &self.inputs.config,
        )?
        .with_rest_commit(committer as Arc<dyn RestCommitTransport>);
        self.registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(registration);
        Ok(built)
    }
}

/// `(namespace, table)` of a procedure call's table argument in the catalog named `catalog`; `None` for a bare name.
///
/// # Errors
/// Iceberg 1.12.0's argument error for text that is not an identifier.
pub(super) fn split_name(
    catalog: &str,
    name: &str,
) -> Result<Option<(Vec<String>, String)>, KrishivError> {
    // A multipart identifier, as the session's `MODIFY` check parsed it (`` db.`t.v1` ``).
    let Ok(parsed) =
        krishiv_sql::parse_multipart_identifier(name, &krishiv_sql::ParserOptions::default())
    else {
        return Err(krishiv_common::error::KrishivIcebergProcedureArgument {
            message: format!("Cannot parse identifier for arg table: {name}"),
        }
        .into());
    };
    let mut parts: Vec<String> = parsed.parts.into_iter().map(|p| p.value).collect();
    // `cat.ns.t` names the catalog the call runs in; any other first part is a namespace.
    if parts.len() > 2 && parts[0].eq_ignore_ascii_case(catalog) {
        parts.remove(0);
    }
    Ok(parts
        .pop()
        .filter(|_| !parts.is_empty())
        .map(|table| (parts, table)))
}

impl ProcedureTables for RestProcedureTables {
    fn sibling_locations<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<krishiv_connectors_iceberg::SiblingLocations>, KrishivError>>
    {
        Box::pin(async move {
            let Some((namespace, table)) = split_name(&self.catalog.name, name)? else {
                return Ok(None);
            };
            let Some(names) = self.catalog.list_tables(&self.caller, &namespace).await? else {
                return Ok(None);
            };
            let mut out = Vec::new();
            for other in names.into_iter().filter(|n| *n != table) {
                if let Some(l) = self
                    .catalog
                    .loaded(&self.caller, &namespace, &other)
                    .await?
                {
                    out.push((
                        format!("{}.{other}", namespace.join(".")),
                        l.metadata.location().to_owned(),
                    ));
                }
            }
            Ok(Some(out))
        })
    }

    /// Every table a REST catalog holds is an Iceberg table, which `add_files` refuses as a source
    /// by its provider.
    fn source_table<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<krishiv_connectors_iceberg::SourceTable>, KrishivError>> {
        Box::pin(async move {
            let Some((namespace, table)) = split_name(&self.catalog.name, name)? else {
                return Ok(None);
            };
            let loaded = self
                .catalog
                .loaded(&self.caller, &namespace, &table)
                .await?;
            Ok(loaded.map(|l| krishiv_connectors_iceberg::SourceTable {
                location: l.metadata.location().to_owned(),
                serde: None,
                provider: Some("iceberg".to_owned()),
                partition_columns: Vec::new(),
                partitions: None,
            }))
        })
    }

    fn open<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move {
            let (namespace, table) = self.target(name)?;
            let Some(loaded) = self
                .catalog
                .loaded(&self.caller, &namespace, &table)
                .await?
            else {
                return Err(self.not_found(name));
            };
            self.check_writes(&namespace, &table)?;
            self.built(namespace, table, &loaded, None).await
        })
    }

    fn stage_table<'a>(
        &'a self,
        name: &'a str,
        new: NewTable,
    ) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move {
            let (namespace, table) = self.target(name)?;
            self.check_writes(&namespace, &table)?;
            let catalog = &self.catalog;
            let id = TableIdent {
                catalog: catalog.name.clone(),
                namespace: namespace.clone(),
                name: table.clone(),
            };
            let body = create::staged_new_table(&id, new)?;
            let drops = catalog.vended.drops();
            let Some((found, server)) = catalog.stage_create(&self.caller, &id, body).await? else {
                return Err(ddl::already_exists(&id));
            };
            let commit = staged::StagedCommit::Create(found.metadata.clone());
            let loaded = catalog.keep(
                &namespace,
                &table,
                staged::located(found),
                server.as_ref(),
                drops,
                false,
            )?;
            self.built(namespace, table, &loaded, Some(commit)).await
        })
    }

    fn register_storage(&self, name: &str) -> Result<(StorageRegistration, u64), KrishivError> {
        let (namespace, table) = self.target(name)?;
        self.check_writes(&namespace, &table)?;
        let limit = self
            .inputs
            .config
            .get(&CATALOG_MAX_METADATA_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(256 << 20);
        let paths = Arc::clone(&self.inputs.paths);
        Ok((
            StorageRegistration::new(self.inputs.io.clone(), paths),
            limit,
        ))
    }

    fn register<'a>(
        &'a self,
        name: &'a str,
        metadata_file: &'a str,
    ) -> BoxFuture<'a, Result<IcebergMetadata, KrishivError>> {
        Box::pin(async move {
            let (namespace, table) = self.target(name)?;
            self.check_writes(&namespace, &table)?;
            let catalog = &self.catalog;
            let relation = catalog.relation(&namespace, &table);
            let unknown = |reason: String| -> KrishivError {
                KrishivIcebergCommitStateUnknown {
                    table: relation.clone(),
                    snapshot_id: "of the registered metadata file".to_owned(),
                    write_id: "register_table".to_owned(),
                    reason,
                }
                .into()
            };
            let refusal = |e: RestError| {
                e.into_error(catalog.client.name(), &relation, &RestLimits::default())
            };
            let client = Arc::clone(&catalog.client);
            let (caller, ns, to) = (rest_caller(&self.caller), namespace.clone(), table.clone());
            let (cache, epoch) = (Arc::clone(&catalog.cache), Arc::clone(&catalog.epoch));
            let file = metadata_file.to_owned();
            // Invalidated inside the blocking call, as `RestCommitter::post_commit` does, so a
            // cancelled statement leaves no stale answer either.
            let sent = off_workers(move || {
                let out = client.register_table_as(&caller, &ns, &to, &file);
                if may_have_landed(&out) {
                    invalidate_table(&cache, &epoch, &ns, &to);
                }
                out
            })
            .await;
            let reply = match sent {
                Ok(Ok(reply)) => reply,
                Ok(Err(f)) if f.sent => return Err(unknown(f.reason)),
                Ok(Err(f)) => return Err(refusal(RestError::Transport(f.reason))),
                Err(_) => {
                    invalidate_table(&catalog.cache, &catalog.epoch, &namespace, &table);
                    return Err(unknown("the register call did not finish".to_owned()));
                }
            };
            if !(200..300).contains(&reply.status) {
                let (kind, message) = error_model(&reply.body);
                return Err(match (reply.status, kind.as_deref()) {
                    (409, _) => TableOrViewAlreadyExists {
                        relation_name: relation.clone(),
                    }
                    .into(),
                    (404, Some("NoSuchNamespaceException")) => SchemaNotFound {
                        schema_name: quoted(&namespace.join(".")),
                    }
                    .into(),
                    (status, _) if status >= 500 => {
                        unknown(format!("the catalog answered with HTTP status {status}"))
                    }
                    (status, _) => refusal(RestError::Status {
                        status,
                        kind,
                        message,
                    }),
                });
            }
            // The answer's own metadata: opening the table again would ask for a write credential or
            // refuse remote signing after the registration has landed.
            let fault = || {
                catalog.fault(
                    &relation,
                    "a register answer without readable table metadata",
                )
            };
            let mut answer: serde_json::Value =
                serde_json::from_slice(&reply.body).map_err(|_| fault())?;
            let metadata = answer.get_mut("metadata").map(serde_json::Value::take);
            IcebergMetadata::from_json(metadata.ok_or_else(fault)?).map_err(|e| {
                match e.error_class() {
                    ErrorClass::KrishivUnsupportedFeature => e,
                    _ => fault(),
                }
            })
        })
    }
}

/// One loaded table of a declared REST catalog at one snapshot: what its scans open.
struct RestTable {
    relation: String,
    /// What a `storage = vended` read needs (`None` for `allowed-prefixes`).
    vended: Option<VendedRead>,
    /// The same with the write credential, for [`DeclaredTable::open_for_write`]: `None` when the
    /// table takes no commit (`committer`).
    vended_write: Option<VendedRead>,
    /// The catalog's signer, for a `signing` table with `storage = vended`.
    signer: Option<Arc<dyn RemoteSigner>>,
    /// The catalog's planning calls, for a table whose scans it plans.
    planner: Option<plan::Planner>,
    namespace: Vec<String>,
    name: String,
    loaded: Arc<Loaded>,
    spec: VersionSpec,
    /// The branch a write commits to; `None` for the table itself.
    branch: Option<WriteBranch>,
    /// The commit endpoint, when the catalog writes and the table is at its current version or a branch's head.
    committer: Option<Arc<RestCommitter>>,
    /// The storage registrations of the providers opened, kept while the query holds the table.
    registrations: Mutex<Vec<StorageRegistration>>,
}

impl std::fmt::Debug for RestTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestTable")
            .field("relation", &self.relation)
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

/// The refusal of a signing table with no signer to ask.
fn no_signer(relation: &str) -> KrishivError {
    unsupported(format!(
        "Iceberg REST remote signing for the table {relation}"
    ))
}

/// Refuses a write of a signing table that puts its data or metadata files outside its location,
/// the only place the signer is asked for, before any file is written.
fn check_signed_write(
    catalog: &str,
    relation: &str,
    t: &IcebergMetadata,
) -> Result<(), KrishivError> {
    let own = crate::iceberg_rest::vended::VendedPrefix::parse(t.location())
        .map_err(|_| no_signer(relation))?;
    let inside =
        |path: &&str| krishiv_store::parse_object_url(path).is_ok_and(|url| own.covers(&url));
    if t.write_paths().iter().all(inside) {
        Ok(())
    } else {
        Err(refused(
            catalog,
            relation,
            LocationRule::OutsideVendedPrefixes,
        ))
    }
}

/// The paths of a signing table: only under its location, each S3 request signed by the
/// catalog's signer, never with the server's own credentials.
fn signed_paths(
    read: &VendedRead,
    signer: Option<Arc<dyn RemoteSigner>>,
    loaded: &Loaded,
    inputs: &ScanInputs,
    relation: &str,
) -> Result<Arc<dyn PathLocator>, KrishivError> {
    let location = loaded.metadata.location();
    let refuse = || no_signer(relation);
    let signer = signer.ok_or_else(refuse)?;
    let scope = CredentialScope::new(location).map_err(|_| refuse())?;
    let prefix =
        crate::iceberg_rest::vended::VendedPrefix::parse(location).map_err(|_| refuse())?;
    let inner = inputs
        .stores
        .scoped_paths(cache_scope(&read.identity, read.delegated), |registry| {
            registry.with_remote_signer(scope, signer)
        });
    Ok(Arc::new(super::vended::VendedPaths {
        inner,
        prefixes: vec![prefix],
        options: loaded.store_options.clone().under(&*inputs.config),
        catalog: read.refetch.catalog().to_owned(),
        relation: relation.to_owned(),
    }))
}

/// The path locator of `loaded`'s files with the credentials of `access` (module docs of `vended.rs`): an answer with
/// no credential is refused.
async fn vended_paths(
    access: &VendedRead,
    loaded: &Loaded,
    inputs: &ScanInputs,
    relation: &str,
) -> Result<Arc<dyn PathLocator>, KrishivError> {
    access
        .paths(
            inputs,
            loaded.vended.clone(),
            &loaded.metadata_location,
            loaded.store_options.clone().under(&*inputs.config),
            relation,
        )
        .await?
        .ok_or_else(|| {
            refused(
                access.refetch.catalog(),
                relation,
                LocationRule::NoVendedCredential,
            )
        })
}

impl DeclaredTable for RestTable {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        self.open_with(inputs, false)
    }

    fn open_for_write(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        self.open_with(inputs, true)
    }
}

impl RestTable {
    /// The provider, on a vended table read (and, for a `write`, written) with the credential
    /// of that operation.
    fn open_with(
        self: Arc<Self>,
        inputs: ScanInputs,
        write: bool,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            if self.loaded.signing && self.signer.is_none() {
                return Err(no_signer(&self.relation));
            }
            if write && self.planner.is_some() {
                return Err(unsupported(format!(
                    "writing the Iceberg REST table {}, whose scans the catalog plans",
                    self.relation
                )));
            }
            // SK3 E2: an endpoint `allowConfigKeys` does not list is not used; the store endpoint then comes from
            // fs.s3a.endpoint or the process's AWS_* endpoint variables, and a store that is not there fails with no hint of why.
            if let Some(host) = &self.loaded.store_endpoint
                && krishiv_store::StoreSettings::lookup(&*inputs.config, krishiv_store::S3_ENDPOINT)
                    .is_none()
                && !self.loaded.endpoint_warned.swap(true, Ordering::Relaxed)
            {
                tracing::warn!(
                    target: "krishiv::catalog",
                    table = self.relation.as_str(),
                    catalog_endpoint_host = host.as_str(),
                    "the catalog names an S3 endpoint for the table, which Krishiv does not use: the \
                     store endpoint comes from server config (fs.s3a.endpoint, unset here) or the \
                     server's AWS_ENDPOINT_URL / AWS_ENDPOINT_URL_S3 / AWS_ENDPOINT environment; the \
                     catalog's is used only with storage = vended and s3.endpoint in the catalog's \
                     allowConfigKeys"
                );
            }
            if self.planner.is_some() {
                return self.planned_by_catalog(inputs);
            }
            let (provider, registration) = self.open_files(&inputs, write, None).await?;
            self.keep(registration);
            Ok(Arc::new(provider) as Arc<dyn TableProvider>)
        })
    }

    /// The provider of a table whose scans the catalog plans: the catalog is asked when a scan runs.
    fn planned_by_catalog(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let metadata = &self.loaded.metadata;
        let snapshot = metadata.snapshot(&self.spec)?;
        let request = metadata.plan_request(&snapshot);
        // For the schemas only: no file is read through it.
        let registration = StorageRegistration::new(inputs.io.clone(), Arc::clone(&inputs.paths));
        let table = IcebergTable::from_metadata(
            &registration,
            metadata,
            &self.loaded.metadata_location,
            &self.namespace,
            &self.name,
            &inputs.config,
        )?;
        let (config, slots) = (Arc::clone(&inputs.config), inputs.worker_slots);
        let reads = Arc::new(plan::PlannedReads {
            table: Arc::clone(&self),
            inputs,
        });
        let provider =
            ServerPlannedProvider::open(&table, &self.spec, request, reads, &config, slots)?;
        self.keep(registration);
        Ok(Arc::new(provider))
    }

    /// Keeps `registration` while the query holds the table.
    fn keep(&self, registration: StorageRegistration) {
        self.registrations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(registration);
    }

    /// The provider over the table's files: those of the catalog's answer to `request`, or those of the manifests.
    /// With the storage registration it was opened through: manifests are read through it later, so a caller that
    /// reads them keeps it. A scan the catalog planned reads none, and its I/O keeps the paths by itself.
    fn open_files<'a>(
        &'a self,
        inputs: &'a ScanInputs,
        write: bool,
        request: Option<PlanRequest>,
    ) -> BoxFuture<'a, Result<(IcebergTableProvider, StorageRegistration), KrishivError>> {
        Box::pin(async move {
            // `storage = vended`: only the vended credentials, only under their prefixes, refused before any
            // storage request otherwise; never the server's own or ambient credentials.
            let access = self.vended_write.as_ref().filter(|_| write);
            // The catalog's plan first: it may bring the credentials the files are read with.
            let mut planned = match (&self.planner, request) {
                (Some(p), Some(r)) => {
                    Some(p.plan(&self.loaded, &self.spec, r, &inputs.config).await?)
                }
                _ => None,
            };
            let own_paths = match (&self.planner, &mut planned, &self.vended) {
                (Some(p), Some(plan), Some(v)) if !self.loaded.signing => {
                    p.paths(plan, v, &self.loaded, inputs).await?
                }
                _ => None,
            };
            let paths = match (own_paths, access.or(self.vended.as_ref())) {
                (Some(paths), _) => paths,
                (None, Some(v)) if self.loaded.signing => {
                    if write {
                        let catalog = v.refetch.catalog();
                        check_signed_write(catalog, &self.relation, &self.loaded.metadata)?;
                    }
                    let signer = self.signer.clone();
                    signed_paths(v, signer, &self.loaded, inputs, &self.relation)?
                }
                (None, Some(v)) => vended_paths(v, &self.loaded, inputs, &self.relation).await?,
                (None, None) => Arc::clone(&inputs.paths),
            };
            let registration = StorageRegistration::new(inputs.io.clone(), paths);
            let table = OpenTable {
                metadata: self.loaded.metadata.clone(),
                metadata_location: self.loaded.metadata_location.clone(),
                namespace: self.namespace.clone(),
                name: self.name.clone(),
                spec: self.spec.clone(),
                branch: self.branch.clone(),
                committer: self
                    .committer
                    .as_ref()
                    .map(|c| Arc::clone(c) as Arc<dyn RestCommitTransport>),
                pointer_store: None,
                staged: None,
                planned,
            };
            open_iceberg(table, registration, inputs, "the Iceberg REST table").await
        })
    }
}

/// One declared Iceberg table as [`open_iceberg`] opens it.
pub(super) struct OpenTable {
    /// The table's metadata document.
    pub(super) metadata: IcebergMetadata,
    /// Where that document is.
    pub(super) metadata_location: String,
    /// The table's namespace and name in its catalog.
    pub(super) namespace: Vec<String>,
    pub(super) name: String,
    /// The version read.
    pub(super) spec: VersionSpec,
    /// The branch the table writes, with a commit endpoint; `None` for the table itself.
    pub(super) branch: Option<WriteBranch>,
    /// The commit endpoint, when the table writes.
    pub(super) committer: Option<Arc<dyn RestCommitTransport>>,
    /// The metadata pointer a catalog without a commit endpoint moves, when the table writes.
    pub(super) pointer_store: Option<Arc<dyn PointerStore>>,
    /// The table a CTAS or REPLACE prepared, which this table's first commit creates or replaces.
    pub(super) staged: Option<Arc<StagedTable>>,
    /// The files of `spec` as the catalog planned them; `None` to read the manifests.
    pub(super) planned: Option<ServerPlan>,
}

/// The connector's provider of `table` read through `registration`, and the registration, which the caller keeps
/// while the query holds the table. `what` names the table kind in a failure.
pub(super) async fn open_iceberg(
    table: OpenTable,
    registration: StorageRegistration,
    inputs: &ScanInputs,
    what: &'static str,
) -> Result<(IcebergTableProvider, StorageRegistration), KrishivError> {
    let config = Arc::clone(&inputs.config);
    let slots = inputs.worker_slots;
    on_io(inputs, what, async move {
        let mut opened = IcebergTable::from_metadata(
            &registration,
            &table.metadata,
            &table.metadata_location,
            &table.namespace,
            &table.name,
            &config,
        )?;
        let writes = table.committer.is_some() || table.pointer_store.is_some();
        let branch = table.branch.filter(|_| writes);
        if let Some(c) = table.committer {
            opened = opened.with_rest_commit(c);
        }
        if let Some(store) = table.pointer_store {
            opened = opened.with_pointer_store(store);
        }
        if let Some(staged) = table.staged {
            opened = opened.with_staged(staged);
        }
        if let Some(planned) = table.planned {
            let provider =
                IcebergTableProvider::open_planned(&opened, &table.spec, planned, &config, slots)?;
            return Ok((provider, registration));
        }
        let provider = match &branch {
            Some(b) => IcebergTableProvider::open_branch(&opened, b, &config, slots).await,
            None => IcebergTableProvider::open(&opened, &table.spec, &config, slots).await,
        }?;
        Ok((provider, registration))
    })
    .await
}

/// `open` run as a task on the query's I/O runtime, else on the current one, else on a runtime of its own on
/// this thread; dropping the returned future aborts the task. `what` names the table in a failure.
///
/// A task and never a blocking thread: a local store's reads run on the I/O runtime's blocking pool
/// (`krishiv.io.blockingThreads`), so opens that each held one of its threads while they waited for such a read
/// would wait for each other for ever once they held them all.
pub(super) async fn on_io<T: Send + 'static>(
    inputs: &ScanInputs,
    what: &str,
    open: impl Future<Output = Result<T, KrishivError>> + Send + 'static,
) -> Result<T, KrishivError> {
    let handle = inputs
        .io
        .scheduler()
        .runtime()
        .cloned()
        .or_else(|| tokio::runtime::Handle::try_current().ok());
    match handle {
        Some(h) => {
            let mut task = AbortOnDrop(h.spawn(open));
            (&mut task.0)
                .await
                .map_err(|_| unsupported(format!("reading {what} (the open did not finish)")))?
        }
        None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| unsupported(format!("reading {what} ({e})")))?
            .block_on(open),
    }
}

/// A spawned task aborted when dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The commit endpoint of one declared table for the caller that loaded it (module docs): the
/// client's blocking calls on the blocking pool.
pub(crate) struct RestCommitter {
    client: Arc<RestClient>,
    caller: RestCaller,
    namespace: Vec<String>,
    table: String,
    relation: String,
    /// The catalog's `loadTable` cache and epoch: a landed commit drops this table's entries
    /// (as `REFRESH TABLE` does) so the session's next read and write start from the new metadata.
    cache: SharedCache,
    epoch: Arc<AtomicU64>,
    /// The create or replace that the first commit of a staged table makes with its rows.
    staged: Option<Arc<staged::StagedCommit>>,
}

impl std::fmt::Debug for RestCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestCommitter")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

/// Runs `call` off the async workers: on the blocking pool inside a runtime, else here.
pub(super) async fn off_workers<T: Send + 'static>(
    call: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            // A statement that is cancelled is not ended while this call runs.
            let kept = krishiv_exec::kept();
            handle
                .spawn_blocking(move || {
                    let _kept = kept;
                    call()
                })
                .await
        }
        Err(_) => Ok(call()),
    }
}

/// Whether a change request may have applied: a 2xx did; a 5xx or a sent-but-lost one may have.
fn may_have_landed(out: &Result<CommitReply, CommitFailure>) -> bool {
    match out {
        Ok(r) => (200..300).contains(&r.status) || r.status >= 500,
        Err(f) => f.sent,
    }
}

/// Drops `namespace.table`'s cached `loadTable` answers and advances the catalog epoch, the
/// epoch under the cache lock so a load that began before it cannot insert after it
/// (`RestCatalog::loaded` compares the epoch under the same lock).
fn invalidate_table(cache: &SharedCache, epoch: &AtomicU64, namespace: &[String], table: &str) {
    let mut cache = cache.lock().unwrap_or_else(PoisonError::into_inner);
    cache.retain(|(_, ns, name, _), _| !(ns.as_slice() == namespace && name == table));
    epoch.fetch_add(1, Ordering::SeqCst);
}

impl RestCommitter {
    /// Drops the table's cached `loadTable` answers and advances the catalog epoch.
    fn invalidate(&self) {
        invalidate_table(&self.cache, &self.epoch, &self.namespace, &self.table);
    }
}

#[async_trait]
impl RestCommitTransport for RestCommitter {
    fn name(&self) -> String {
        self.relation.clone()
    }

    fn commits_once(&self) -> bool {
        self.staged.is_some()
    }

    async fn post_commit(&self, body: Vec<u8>) -> Result<TransportReply, TransportFailure> {
        let body = match &self.staged {
            Some(commit) => commit.body(&body).ok_or_else(|| {
                TransportFailure::new(false, "the staged table's metadata is incomplete")
            })?,
            None => body,
        };
        let client = Arc::clone(&self.client);
        let (caller, ns, table) = (
            self.caller.clone(),
            self.namespace.clone(),
            self.table.clone(),
        );
        let (cache, epoch) = (Arc::clone(&self.cache), Arc::clone(&self.epoch));
        // The invalidation runs inside the blocking call, so a query cancelled while it awaits
        // (which drops this future) still drops the stale entries once the commit has landed.
        let call = move || {
            let out = client.commit_table_as(&caller, &ns, &table, &body);
            if may_have_landed(&out) {
                invalidate_table(&cache, &epoch, &ns, &table);
            }
            out
        };
        match off_workers(call).await {
            Ok(Ok(r)) => {
                let mut reply = TransportReply::new(r.status, r.body);
                if let Some(wait) = r.retry_after {
                    reply = reply.with_retry_after(wait);
                }
                Ok(reply)
            }
            Ok(Err(f)) => Err(TransportFailure::new(f.sent, f.reason)),
            // The blocking call may have sent the request before it was lost.
            Err(_) => {
                self.invalidate();
                Err(TransportFailure::new(
                    true,
                    "the commit call did not finish",
                ))
            }
        }
    }

    async fn load(&self, all_snapshots: bool) -> Result<Vec<u8>, KrishivError> {
        // A probe follows an uncertain commit: the cached pre-write answer is stale if it landed.
        self.invalidate();
        let client = Arc::clone(&self.client);
        let (caller, ns, table) = (
            self.caller.clone(),
            self.namespace.clone(),
            self.table.clone(),
        );
        let snapshots = if all_snapshots {
            Snapshots::All
        } else {
            Snapshots::Refs
        };
        let loaded = off_workers(move || {
            client.load_table_snapshots_as(&caller, &ns, &table, Some(snapshots))
        })
        .await
        .map_err(|_| {
            RestError::Transport("the catalog call did not finish".to_owned()).into_error(
                self.client.name(),
                &self.relation,
                &RestLimits::default(),
            )
        })??;
        let Some(t) = loaded else {
            return Err(krishiv_common::error::KrishivCatalogFailure {
                catalog: quoted(self.client.name()),
                relation_name: self.relation.clone(),
                reason: "the catalog has no such table".to_owned(),
            }
            .into());
        };
        // The catalog may have taken the planning over since the write began: its next attempt would read the
        // manifests. The commit loop sends nothing after this class of error; after a request whose answer was
        // lost, the outcome is unknown and the files are kept.
        if t.planned_by_server() {
            return Err(unsupported(format!(
                "writing the Iceberg REST table {}, whose scans the catalog plans",
                self.relation
            )));
        }
        let body = serde_json::json!({
            "metadata-location": t.metadata_location,
            "metadata": t.metadata,
        });
        serde_json::to_vec(&body).map_err(|e| {
            krishiv_common::error::InternalError {
                message: format!("a loadTable answer that does not serialize: {e}"),
            }
            .into()
        })
    }
}

/// The locations an embedded catalog may return: the remote rules, plus absolute local paths
/// (`file:/` or `file:///`) without escapes. Embedded use is not confined by path.
#[derive(Debug, Default)]
pub(crate) struct EmbeddedLocations(RemoteLocationPolicy);

impl LocationPolicy for EmbeddedLocations {
    fn check(&self, location: &str) -> Result<(), LocationRule> {
        let lower = location.get(..5).map(str::to_ascii_lowercase);
        if lower.as_deref() != Some("file:") {
            return self.0.check(location);
        }
        if location.chars().any(|c| c.is_control() || c == '\\') {
            return Err(LocationRule::Malformed);
        }
        let path = location.get(5..).unwrap_or_default();
        let path = path.strip_prefix("//").unwrap_or(path);
        if !path.starts_with('/') {
            return Err(LocationRule::NoScheme);
        }
        let escapes = path.split('/').any(|seg| {
            let seg = seg.to_ascii_lowercase();
            seg == ".." || seg.contains("%2e") || seg.contains("%2f") || seg.contains("%5c")
        });
        if escapes {
            return Err(LocationRule::PathEscape);
        }
        Ok(())
    }

    fn check_scheme(&self, scheme: &str) -> Result<(), LocationRule> {
        if scheme.eq_ignore_ascii_case("file") {
            return Ok(());
        }
        self.0.check_scheme(scheme)
    }
}

/// The identity of an Iceberg table read through `metadata_file` (design `0.4-scan-version.md`):
/// `ref_name` is the branch the read follows, `None` for a pinned snapshot.
pub(super) fn iceberg_identity(
    table_uuid: Option<String>,
    ref_name: Option<&str>,
    metadata_file: &str,
    storage: TableStorage,
) -> Arc<TableIdentity> {
    Arc::new(TableIdentity::new(
        TableFormatIdentity::Iceberg {
            table_uuid,
            ref_name: ref_name.map(str::to_owned),
            metadata_file: OptionValue::from_user("metadata_file", metadata_file),
        },
        storage,
    ))
}

#[cfg(test)]
mod endpoint_tests {
    use std::collections::BTreeMap;

    use krishiv_common::secret::SecretString;

    use super::{named_store_endpoint, unused_store_endpoint};
    use crate::iceberg_rest::types::{LoadedTable, StorageCredential};

    fn table(config: &[(&str, &str)], credentials: &[(&str, &str)]) -> LoadedTable {
        let map = |pairs: &[(&str, &str)]| -> BTreeMap<String, SecretString> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), SecretString::new(*v)))
                .collect()
        };
        LoadedTable {
            metadata_location: None,
            location: "s3://b/wh/t".to_owned(),
            format_version: 2,
            metadata: serde_json::Value::Null,
            config: map(config),
            storage_credentials: vec![StorageCredential {
                prefix: "s3://b/wh".to_owned(),
                config: map(credentials),
            }],
            remote_signing: None,
            restricted: false,
        }
    }

    #[test]
    fn the_named_endpoint_is_its_host_only() {
        let t = table(&[("s3.endpoint", " http://user:pw@Silo:9000/base ")], &[]);
        assert_eq!(named_store_endpoint(&t).as_deref(), Some("silo"));
    }

    #[test]
    fn a_credential_may_name_the_endpoint() {
        let t = table(&[], &[("s3.endpoint", "minio.internal:9000")]);
        assert_eq!(named_store_endpoint(&t).as_deref(), Some("minio.internal"));
        assert_eq!(named_store_endpoint(&table(&[], &[])), None);
    }

    /// The host the unused-endpoint warning names: none once the catalog may set the endpoint.
    #[test]
    fn an_allowed_endpoint_is_not_reported_as_unused() {
        let t = table(&[("s3.endpoint", "http://silo:9000")], &[]);
        let unused = |keys: &[&str]| {
            let allowed = keys.iter().map(|k| (*k).to_owned()).collect();
            unused_store_endpoint(&allowed, &t)
        };
        assert_eq!(unused(&[]).as_deref(), Some("silo"));
        assert_eq!(unused(&["client.region"]).as_deref(), Some("silo"));
        assert_eq!(unused(&["s3.endpoint"]), None);
    }
}
