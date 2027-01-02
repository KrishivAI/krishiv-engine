// SPDX-License-Identifier: Apache-2.0
//! [`DeltaReads`], the Delta tables one query reads (feature `delta`): each table root opened
//! once, before planning, through the runtime's [`DeltaCache`] (see the parent module).

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::config::{Config, ConfigValue, SESSION_TIME_ZONE};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_connectors_delta::cdf::{ChangeFeed, ChangeFeedTable, ChangeRange};
use krishiv_connectors_delta::engine::pool::LogPool;
use krishiv_connectors_delta::engine::{DeltaEngine, DeltaLimits};
use krishiv_connectors_delta::table::{
    CacheKey, DeltaTable, OpenOptions, SnapshotCache, hadoop_path, has_delta_log, root_holds_files,
};
use krishiv_exec::CancellationToken;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_io::{IoContext, StoreId};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::{ReadSource, TableFormatIdentity, TableIdentity, TableStorage, TableVersion};
use krishiv_types::DataType;
use url::Url;

use super::DeltaInputs;

/// The runtime's cross-query snapshot cache (ADR 0037).
pub(crate) type DeltaCache = SnapshotCache;

/// Delta's read options Krishiv does not take yet (time travel, PR-08b's `TableVersionSpec`).
const REFUSED_OPTIONS: &[&str] = &["versionasof", "timestampasof"];

/// The change data feed's range options, taken only on a `readChangeFeed` read (P4-T026).
const CHANGE_RANGE_OPTIONS: &[&str] = &["startingversion", "startingtimestamp"];

/// The version and identity of `table`, for the scan that reads it.
///
/// # Errors
/// An internal error for a version past `i64`, which no Delta log has.
pub(crate) fn state_of(
    table: &DeltaTable,
) -> Result<(TableVersion, Arc<TableIdentity>), KrishivError> {
    let version = i64::try_from(table.version()).map_err(|_| {
        KrishivError::from(InternalError {
            message: format!("Delta table version {} is out of range", table.version()),
        })
    })?;
    let identity = TableIdentity::new(
        TableFormatIdentity::Delta {
            metadata_id: table.metadata_id().to_owned(),
            root: krishiv_common::secret::OptionValue::from_user("root", table.root()),
        },
        TableStorage::Node,
    );
    Ok((TableVersion(version), Arc::new(identity)))
}

/// Whether `key` is `readChangeFeed` or its older name.
pub(crate) fn is_change_feed_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("readchangefeed") || key.eq_ignore_ascii_case("readchangedata")
}

/// Whether one of `keys` bounds a change feed read; `table_changes` always sets a start.
pub(crate) fn names_change_range<'a>(mut keys: impl Iterator<Item = &'a String>) -> bool {
    keys.any(|k| CHANGE_RANGE_OPTIONS.contains(&k.to_ascii_lowercase().as_str()))
}

/// Whether `options` ask for the change data feed: `readChangeFeed` or its older name
/// `readChangeData` read with Scala's `toBoolean` (delta-spark's `DeltaOptions.readChangeFeed`);
/// keys without regard to case. A value other than `true`/`false` is refused by name.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a value Scala's `toBoolean` refuses.
pub(crate) fn reads_change_feed(
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
) -> Result<bool, KrishivError> {
    let mut on = false;
    for (k, v) in options {
        let key = k.to_ascii_lowercase();
        if key != "readchangefeed" && key != "readchangedata" {
            continue;
        }
        let Some(text) = v.as_plain() else {
            return Err(unsupported(&format!(
                "the Delta read option {k} from a secret"
            )));
        };
        if text.eq_ignore_ascii_case("true") {
            on = true;
        } else if !text.eq_ignore_ascii_case("false") {
            return Err(unsupported(&format!(
                "the Delta read option {k} = {text} (not true or false)"
            )));
        }
    }
    Ok(on)
}

/// Refuses a change-feed range option whose value is a secret, by name (it would read as absent).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE`.
fn refuse_secret_range(
    options: &std::collections::BTreeMap<String, krishiv_common::secret::OptionValue>,
) -> Result<(), KrishivError> {
    for (k, v) in options {
        let key = k.to_ascii_lowercase();
        if (key.starts_with("starting") || key.starts_with("ending")) && v.as_plain().is_none() {
            return Err(unsupported(&format!(
                "the Delta read option {k} from a secret"
            )));
        }
    }
    Ok(())
}

/// What `CREATE TABLE ... USING delta LOCATION` reads of the table at a location.
#[derive(Debug)]
pub(crate) struct DeltaShape {
    /// The log's columns, nullability kept.
    pub(crate) columns: Vec<TableColumn>,
    /// The log's partition columns.
    pub(crate) partition_columns: Vec<String>,
    /// The liquid clustering columns, `None` without the clustering feature.
    pub(crate) clustering_columns: Option<Vec<String>>,
    /// Whether the location holds a Delta table (a commit or checkpoint under `_delta_log/`);
    /// when it does not, the other fields are empty.
    pub(crate) existing: bool,
    /// The location in the Hadoop form delta-spark's errors print.
    pub(crate) path: String,
}

/// The Delta tables of one query, by normalized root URL.
pub(crate) struct DeltaReads {
    io: IoContext,
    paths: Arc<dyn PathLocator>,
    runtime: tokio::runtime::Handle,
    config: Arc<Config>,
    cache: Arc<DeltaCache>,
    pub(super) credential: String,
    /// The planning-time kernel calls' cancellation (opening tables, `CREATE`'s shape): fired
    /// when the query's reads are dropped (a dropped planning future), so a call still waiting
    /// for a log-pool slot gives up and one already running ends at its next handler call.
    /// Scans do not use it: their engine is bound to the running query's cancellation
    /// (`DeltaEngine::for_query`). Reads built inside an action are also cancelled with it
    /// (`action::cancelled`), so an interrupt during analysis ends their kernel calls even while
    /// a frame still holds the reads. The action is subscribed when the reads are built (in its
    /// scope), but the watcher task starts only at the first planning kernel call
    /// ([`engine`](Self::engine)), so a query that opens no Delta table, or a caller that only
    /// reads the config, spawns nothing. Limits: it watches only the innermost action that
    /// built them, so reads a cached analysis hands to a later action still follow the first
    /// one, and cancelling only an outer action reaches them through the dropped work alone.
    cancel: Arc<CancellationToken>,
    /// The action's interrupt watcher, not started yet (`None` outside an action, or once
    /// started): it cancels [`cancel`](Self::cancel) when the action is interrupted and ends
    /// when the token fires, so it never outlives the reads (their drop cancels the token).
    watcher: Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
    opened: Mutex<Vec<(String, Arc<DeltaTable>)>>,
    /// The change data feeds read, by table key and range options.
    feeds: Mutex<Vec<(String, Arc<ChangeFeedTable>)>>,
    /// The catalog tables the query reads as change feeds (`table_changes`, or a table read
    /// with `readChangeFeed`), recorded before Bind.
    pub(crate) feed_reads: super::table_changes::FeedReads,
    /// The versions the tables are read at, when the reads were built in a `pins::scope`.
    pins: Option<Arc<super::pins::Pins>>,
}

impl std::fmt::Debug for DeltaReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaReads")
            .field("opened", &self.lock().len())
            .finish_non_exhaustive()
    }
}

impl Drop for DeltaReads {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl DeltaReads {
    pub(crate) fn new(inputs: DeltaInputs) -> Self {
        let cancel = Arc::new(CancellationToken::new());
        // Subscribed here, in the action's scope; spawned by the first `engine` call.
        let watcher = crate::action::in_action().then(|| {
            let interrupted = crate::action::cancelled();
            let token = Arc::clone(&cancel);
            let watch: futures::future::BoxFuture<'static, ()> = Box::pin(async move {
                let own = token.cancelled();
                futures::future::select(std::pin::pin!(interrupted), std::pin::pin!(own)).await;
                token.cancel();
            });
            watch
        });
        Self {
            io: inputs.io,
            paths: inputs.paths,
            runtime: inputs.runtime,
            config: inputs.config,
            cache: inputs.cache,
            credential: inputs.credential,
            cancel,
            watcher: Mutex::new(watcher),
            opened: Mutex::new(Vec::new()),
            feeds: Mutex::new(Vec::new()),
            feed_reads: super::table_changes::FeedReads::default(),
            pins: super::pins::current(),
        }
    }

    /// Starts the action's interrupt watcher, once (nothing outside an action). It is polled
    /// once here first, so an action interrupted before this call has cancelled the token before
    /// the caller's first kernel call, not a scheduling round-trip later.
    fn start_watcher(&self) {
        let watch = self
            .watcher
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut watch) = watch
            && futures::FutureExt::now_or_never(&mut watch).is_none()
        {
            drop(self.runtime.spawn(watch));
        }
    }

    /// Whether the planning kernel calls' cancellation has fired (tests).
    #[cfg(test)]
    pub(super) fn cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Whether the interrupt watcher is still waiting to start (tests).
    #[cfg(test)]
    pub(super) fn watcher_pending(&self) -> bool {
        self.watcher
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<(String, Arc<DeltaTable>)>> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The store and root URL of the Delta read `source`.
    pub(super) fn root_of(&self, source: &ReadSource) -> Result<(StoreId, Url), KrishivError> {
        let ReadSource::Files {
            paths,
            options,
            schema,
            ..
        } = source
        else {
            return Err(internal("a Delta read that is not a read of files"));
        };
        // The table's schema comes from its log. What Spark does with a declared one
        // (`spark.read.schema(..).format("delta")`) is not pinned by the oracle yet, so it is
        // refused by name rather than ignored.
        if schema.is_some() {
            return Err(unsupported("a user-specified schema on a Delta read"));
        }
        if let Some(key) = options
            .keys()
            .find(|k| REFUSED_OPTIONS.contains(&k.to_ascii_lowercase().as_str()))
        {
            return Err(unsupported(&format!(
                "the Delta read option {key} (time travel)"
            )));
        }
        if !reads_change_feed(options)?
            && let Some(key) = options
                .keys()
                .find(|k| CHANGE_RANGE_OPTIONS.contains(&k.to_ascii_lowercase().as_str()))
        {
            return Err(unsupported(&format!(
                "the Delta read option {key} without readChangeFeed"
            )));
        }
        let [path] = paths.as_slice() else {
            return Err(unsupported("a Delta read of other than one path"));
        };
        let Some(text) = path.as_plain() else {
            return Err(unsupported("a Delta table path from a secret"));
        };
        let at = self.paths.locate_with_options(text, options)?;
        let url = if at.display.starts_with("file:") {
            let local = local_dir_path(at.path.as_ref());
            Url::from_directory_path(&local)
                .map_err(|()| internal(&format!("the Delta table path {local}")))?
        } else {
            let text = format!("{}/", at.display.trim_end_matches('/'));
            Url::parse(&text).map_err(|e| internal(&format!("the Delta table URL {text}: {e}")))?
        };
        Ok((at.store, url))
    }

    /// An engine over the table `source` reads that outlives this query: its kernel calls end
    /// with the returned token, not with the query's (a changelog subscription's).
    pub(crate) fn long_lived_engine(
        &self,
        source: &ReadSource,
    ) -> Result<(DeltaEngine, Arc<CancellationToken>), KrishivError> {
        let (store, root) = self.root_of(source)?;
        let cancel = Arc::new(CancellationToken::new());
        let engine = DeltaEngine::new(
            self.io.clone(),
            store,
            root,
            self.runtime.clone(),
            DeltaLimits::from_config(&self.config),
            Arc::clone(&cancel),
            LogPool::process(&self.config),
        )?;
        Ok((engine, cancel))
    }

    pub(super) fn engine(&self, store: StoreId, root: Url) -> Result<DeltaEngine, KrishivError> {
        self.start_watcher();
        DeltaEngine::new(
            self.io.clone(),
            store,
            root,
            self.runtime.clone(),
            DeltaLimits::from_config(&self.config),
            Arc::clone(&self.cancel),
            LogPool::process(&self.config),
        )
    }

    /// The table `source` reads, opened now (through the snapshot cache) unless this query
    /// already did: one snapshot per store and root per query. `name` is how errors name a catalog table;
    /// a path is named by its Hadoop form.
    pub(crate) async fn open(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<Arc<DeltaTable>, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let root_text = root.as_str().to_owned();
        let key = table_key(&store, &root);
        if let Some(t) = self.find(&key) {
            return Ok(t);
        }
        let pin = (self.pins.as_ref())
            .map(|p| p.of(&recorded_name(&store, &root)))
            .transpose()?;
        let engine = self.engine(store.clone(), root)?;
        // A location under a credential scope reads through a store id with a per-registry
        // nonce (`#scope:`): its entry could never be hit again and would only push reusable
        // ones out, so such a table is not cached. Other store ids carry the `fs.*` settings
        // hash and the principal, which with the credential identity keep entries apart.
        // A pinned version is not the table's current one, which is what the cache holds.
        let cache = (pin.is_none() && !store.key().contains("#scope:")).then(|| {
            (
                Arc::clone(&self.cache),
                CacheKey {
                    root: root_text,
                    store,
                    credential: self.credential.clone(),
                },
            )
        });
        let options = OpenOptions {
            version: pin.map(|p| p.version),
            name,
            cache,
        };
        let config = Arc::clone(&self.config);
        let table = Arc::new(DeltaTable::open_with(engine, options, &config).await?);
        if let Some(pin) = pin
            && table.snapshot().table_configuration().metadata().id() != pin.id
        {
            return Err(unsupported(
                "Reading a table at a recorded version after it was created again",
            ));
        }
        let mut opened = self.lock();
        // Another scan of the root may have opened it meanwhile: the first one stays.
        if let Some((_, t)) = opened.iter().find(|(k, _)| *k == key) {
            return Ok(Arc::clone(t));
        }
        opened.push((key, Arc::clone(&table)));
        Ok(table)
    }

    /// The store and root of the table `source` reads (stored with a view, so without
    /// credentials), and the table id and version this query reads there.
    ///
    /// # Errors
    /// As [`Self::open`].
    pub(crate) async fn root_version(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<(String, String), KrishivError> {
        let (store, root) = self.root_of(source)?;
        let table = self.open(source, name).await?;
        // With the id, a table created again at the same root is a change.
        let id = table.snapshot().table_configuration().metadata().id();
        let at = format!("{id}@{}", table.version());
        Ok((recorded_name(&store, &root), at))
    }

    /// The root `source` reads, and when the version this query reads there was committed;
    /// `None` when that cannot be read. The time is only shown, so it never fails a query.
    ///
    /// # Errors
    /// As [`Self::open`].
    pub(crate) async fn root_commit_time(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<(String, Option<i64>), KrishivError> {
        let (_, root) = self.root_of(source)?;
        let table = self.open(source, name).await?;
        let at = table.commit_time_us().await.ok();
        Ok((root.as_str().to_owned(), at))
    }

    fn find(&self, root: &str) -> Option<Arc<DeltaTable>> {
        self.lock()
            .iter()
            .find(|(k, _)| k == root)
            .map(|(_, t)| Arc::clone(t))
    }

    /// Opens the table `source` reads for a scan whose analyzed columns are `scanned`.
    ///
    /// # Errors
    /// As [`Self::open`]; `KRISHIV_UNSUPPORTED_FEATURE` when the log's columns are no longer the
    /// ones a catalog table was registered with.
    pub(crate) async fn open_scanned(
        &self,
        source: &ReadSource,
        name: Option<String>,
        scanned: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError> {
        let (_, root) = self.root_of(source)?;
        if is_change_feed(source)? {
            // The feed's columns are the latest snapshot's plus the change columns: a read by
            // path took them through `columns` in this query, a catalog table's from its
            // entry, which must still be the log's.
            let label = name.clone().unwrap_or_else(|| hadoop_path(&root));
            let feed = self.open_feed(source, name).await?;
            return same_columns(&fields_columns(&feed.feed().schema())?, scanned, &label);
        }
        let label = name.clone().unwrap_or_else(|| hadoop_path(&root));
        let table = self.open(source, name).await?;
        let columns = columns_of(&table)?;
        // A plain read bound with a feed's columns: the query also reads the table as a feed,
        // from where `FeedReads::record` does not look (a SQL function's body).
        if bound_as_feed(&columns, scanned) {
            return Err(super::table_changes::twice(&label));
        }
        same_columns(&columns, scanned, &label)
    }

    /// The columns of the table `source` reads (opening it, see [`Self::open`]).
    pub(crate) async fn columns(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<Vec<TableColumn>, KrishivError> {
        if is_change_feed(source)? {
            return fields_columns(&self.open_feed(source, name).await?.feed().schema());
        }
        columns_of(&*self.open(source, name).await?)
    }

    /// The `CURRENT_DEFAULT` of each top-level column of the table `source` reads (opening it,
    /// see [`Self::open`]), by name: what an `INSERT` into the table fills an omitted column with.
    pub(crate) async fn column_defaults(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<Vec<(String, Option<String>)>, KrishivError> {
        self.column_metadata(source, name, "CURRENT_DEFAULT").await
    }

    /// The value of the field metadata `key` of each top-level column of the table `source`
    /// reads, by name.
    pub(crate) async fn column_metadata(
        &self,
        source: &ReadSource,
        name: Option<String>,
        key: &str,
    ) -> Result<Vec<(String, Option<String>)>, KrishivError> {
        let table = self.open(source, name).await?;
        Ok(table
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.metadata().get(key).cloned()))
            .collect())
    }

    /// The change data feed `source` reads (a `readChangeFeed` read), opened now unless this
    /// query already did: one feed per store, root and range options per query.
    ///
    /// # Errors
    /// As [`Self::root_of`]; the range options' errors (`ChangeRange::from_options`) and the
    /// feed's (`ChangeFeed::open`).
    pub(crate) async fn open_feed(
        &self,
        source: &ReadSource,
        name: Option<String>,
    ) -> Result<Arc<ChangeFeedTable>, KrishivError> {
        let (store, root) = self.root_of(source)?;
        if self.pins.is_some() {
            return Err(unsupported(
                "Reading a change data feed at recorded table versions",
            ));
        }
        let ReadSource::Files { options, .. } = source else {
            return Err(internal("a Delta read that is not a read of files"));
        };
        refuse_secret_range(options)?;
        let has = |k: &str| options.keys().any(|o| o.eq_ignore_ascii_case(k));
        // Before the cache: a read by path may have opened this feed, and takes both bounds.
        if name.is_some() {
            ChangeRange::check_single_bounds(has)?;
        }
        let key = feed_key(&table_key(&store, &root), source);
        if let Some(t) = self.find_feed(&key) {
            return Ok(t);
        }
        let zone = self.session_zone()?;
        let today = krishiv_kernels::text::today_in(now_micros(), &zone);
        let range = ChangeRange::from_options(
            |k| {
                options
                    .iter()
                    .find(|(o, _)| o.eq_ignore_ascii_case(k))
                    .and_then(|(_, v)| v.as_plain())
            },
            zone,
            today,
        )?;
        let engine = self.engine(store, root)?;
        let feed = Arc::new(ChangeFeedTable::new(
            ChangeFeed::open(engine, range, name).await?,
        ));
        let mut feeds = self.feeds.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, t)) = feeds.iter().find(|(k, _)| *k == key) {
            return Ok(Arc::clone(t));
        }
        feeds.push((key, Arc::clone(&feed)));
        Ok(feed)
    }

    fn find_feed(&self, key: &str) -> Option<Arc<ChangeFeedTable>> {
        self.feeds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, t)| Arc::clone(t))
    }

    /// The query's session zone (`spark.sql.session.timeZone` of its configuration snapshot,
    /// where an unset zone is already the local one).
    fn session_zone(&self) -> Result<ZoneRef, KrishivError> {
        let name = self
            .config
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .unwrap_or("UTC");
        resolve_zone(name.trim())
            .map_err(|e| internal(&format!("the session time zone {name}: {e}")))
    }

    /// The table at the location `source` reads, for `CREATE TABLE ... USING delta`: its
    /// columns and partitioning, or that there is none.
    pub(crate) async fn shape(
        &self,
        source: &ReadSource,
        name: String,
    ) -> Result<DeltaShape, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let path = hadoop_path(&root);
        let engine = self.engine(store, root)?;
        if !has_delta_log(&engine).await? {
            return Ok(DeltaShape {
                columns: Vec::new(),
                partition_columns: Vec::new(),
                clustering_columns: None,
                existing: false,
                path,
            });
        }
        let table = self.open(source, Some(name)).await?;
        Ok(DeltaShape {
            columns: columns_of(&table)?,
            partition_columns: table.partition_columns(),
            clustering_columns: table.clustering_columns().await?,
            existing: true,
            path,
        })
    }

    /// The table a `CREATE TABLE .. USING delta` or a first `save` creates at the location
    /// `source` names, with the columns of `schema` partitioned by `partition_columns`.
    ///
    /// # Errors
    /// As [`Self::root_of`]; a column type Delta has no type for.
    pub(crate) fn new_table(
        &self,
        source: &ReadSource,
        schema: &arrow_schema::SchemaRef,
        partition_columns: Vec<String>,
        properties: std::collections::BTreeMap<String, String>,
        name: Option<String>,
    ) -> Result<krishiv_connectors_delta::write::NewDeltaTable, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let engine = self.engine(store, root)?;
        krishiv_connectors_delta::write::NewDeltaTable::new(
            engine,
            schema,
            partition_columns,
            properties,
            name,
        )
    }

    /// The materialized view table at the location `source` names.
    ///
    /// # Errors
    /// As [`Self::root_of`].
    pub(crate) fn mv_table(
        &self,
        source: &ReadSource,
    ) -> Result<krishiv_connectors_delta::mv::DeltaMvTable, KrishivError> {
        let (store, root) = self.root_of(source)?;
        Ok(krishiv_connectors_delta::mv::DeltaMvTable::new(
            self.engine(store, root)?,
        ))
    }

    /// The store and root `source` names, as recorded table versions name them.
    ///
    /// # Errors
    /// As [`Self::root_of`].
    pub(crate) fn root_text(&self, source: &ReadSource) -> Result<String, KrishivError> {
        let (store, root) = self.root_of(source)?;
        Ok(recorded_name(&store, &root))
    }

    /// Whether the location `source` names holds a Delta table.
    ///
    /// # Errors
    /// As [`Self::root_of`]; storage errors listing the log.
    pub(crate) async fn exists(&self, source: &ReadSource) -> Result<bool, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let engine = self.engine(store, root)?;
        has_delta_log(&engine).await
    }

    /// Whether the root `source` names holds any object (a Delta table or not).
    ///
    /// # Errors
    /// As [`Self::root_of`]; storage errors listing the root.
    pub(crate) async fn holds_files(&self, source: &ReadSource) -> Result<bool, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let engine = self.engine(store, root)?;
        root_holds_files(&engine).await
    }

    /// The root of the table `source` reads, as delta-spark's errors name it (`file:/abs/dir`).
    ///
    /// # Errors
    /// As [`Self::root_of`].
    pub(crate) fn hadoop_root(&self, source: &ReadSource) -> Result<String, KrishivError> {
        let (_, root) = self.root_of(source)?;
        Ok(hadoop_path(&root))
    }

    /// The provider of the table `source` reads, opened before planning.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a table this query did not open.
    pub(crate) fn provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let (store, root) = self.root_of(source)?;
        let key = table_key(&store, &root);
        if is_change_feed(source)? {
            return self
                .find_feed(&feed_key(&key, source))
                .map(|t| t as Arc<dyn TableProvider>)
                .ok_or_else(|| {
                    internal("a Delta change feed scan whose feed was not opened before planning")
                });
        }
        self.find(&key)
            .map(|t| t as Arc<dyn TableProvider>)
            .ok_or_else(|| internal("a Delta scan whose table was not opened before planning"))
    }
}

/// The columns of `table`'s schema, nullability kept.
/// Whether `scanned` is the log's columns `log` followed by a feed's three change columns.
fn bound_as_feed(log: &[TableColumn], scanned: &arrow_schema::SchemaRef) -> bool {
    const CHANGE: [&str; 3] = ["_change_type", "_commit_version", "_commit_timestamp"];
    scanned.fields().len() == log.len() + CHANGE.len()
        && scanned
            .fields()
            .iter()
            .skip(log.len())
            .zip(CHANGE)
            .all(|(f, c)| f.name() == c)
}

/// `Ok` when the log's columns `log` are the analyzed ones `scanned` (names and types).
fn same_columns(
    log: &[TableColumn],
    scanned: &arrow_schema::SchemaRef,
    label: &str,
) -> Result<(), KrishivError> {
    let same = log.len() == scanned.fields().len()
        && log.iter().zip(scanned.fields()).all(|(c, f)| {
            c.name == *f.name() && DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
        });
    if same {
        Ok(())
    } else {
        Err(unsupported(&format!(
            "reading the Delta table {label} after its schema changed in the log (the catalog \
             keeps the schema the table was created with; create it again)"
        )))
    }
}

pub(crate) fn columns_of(table: &DeltaTable) -> Result<Vec<TableColumn>, KrishivError> {
    fields_columns(&table.schema())
}

/// The columns of `schema`, nullability kept.
fn fields_columns(schema: &arrow_schema::SchemaRef) -> Result<Vec<TableColumn>, KrishivError> {
    schema
        .fields()
        .iter()
        .map(|f| {
            Ok(TableColumn {
                name: f.name().clone(),
                data_type: DataType::from_arrow_field(f)?,
                nullable: f.is_nullable(),
                char_varchar: None,
            })
        })
        .collect()
}

/// Whether `source` is a `readChangeFeed` read.
fn is_change_feed(source: &ReadSource) -> Result<bool, KrishivError> {
    match source {
        ReadSource::Files { options, .. } => reads_change_feed(options),
        _ => Ok(false),
    }
}

/// The query-local key of a change feed read of the table `table` names: its range options
/// (keys lower-cased, values as written) after the table's key.
fn feed_key(table: &str, source: &ReadSource) -> String {
    let mut key = format!("{table}\u{0}cdf");
    if let ReadSource::Files { options, .. } = source {
        let range: Vec<(String, &str)> = options
            .iter()
            .filter_map(|(k, v)| {
                let k = k.to_ascii_lowercase();
                let plain = k.trim_start_matches('\0');
                (plain.starts_with("starting") || plain.starts_with("ending"))
                    .then(|| (k, v.as_plain().unwrap_or("")))
            })
            .collect();
        // In the map's order, unsorted: of two spellings of one option the first one is read.
        for (k, v) in range {
            key.push_str(&format!("\u{0}{k}={v}"));
        }
    }
    key
}

/// The wall clock in microseconds since the epoch (a time-of-day bound's date).
fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// A table as recorded versions name it: its store, without secrets, and its root.
fn recorded_name(store: &StoreId, root: &Url) -> String {
    format!("{} {root}", store.redacted_key())
}

/// The query-local key of the table at `root` read through `store`: two reads of one URL with
/// different `fs.*` options reach it through different stores (endpoint, credentials), so each
/// opens its own table.
pub(super) fn table_key(store: &StoreId, root: &Url) -> String {
    format!("{}\u{0}{}", store.key(), root.as_str())
}

/// The absolute local directory path for a store-relative `path`: a POSIX path gains its root `/`;
/// a Windows drive path (`C:/Users/t`) is already absolute and `Url::from_directory_path` takes it
/// as is (a leading `/` would make it `/C:/...`, which Windows refuses). A UNC location
/// (`//server/share/t`) is not handled: it still becomes `///server/share/t`.
fn local_dir_path(path: &str) -> String {
    local_dir_path_for(path, cfg!(windows))
}

/// [`local_dir_path`] with the platform named, so both shapes are testable on one host.
fn local_dir_path_for(path: &str, windows: bool) -> String {
    let drive = windows && matches!(path.as_bytes(), [d, b':', ..] if d.is_ascii_alphabetic());
    if drive {
        path.to_owned()
    } else {
        format!("/{path}")
    }
}

#[cfg(test)]
mod local_dir_path_tests {
    use super::local_dir_path_for;

    #[test]
    fn a_posix_path_gains_its_root() {
        assert_eq!(local_dir_path_for("tmp/t", false), "/tmp/t");
        assert_eq!(local_dir_path_for("tmp/t", true), "/tmp/t");
    }

    #[test]
    fn a_windows_drive_path_is_already_absolute_only_on_windows() {
        assert_eq!(local_dir_path_for("C:/Users/t", true), "C:/Users/t");
        assert_eq!(local_dir_path_for("C:/Users/t", false), "/C:/Users/t");
    }
}
