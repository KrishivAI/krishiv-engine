// SPDX-License-Identifier: Apache-2.0
//! [`LanceReads`], the Lance tables one query reads (feature `lance`): each opened once, before
//! planning (see the parent module).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::FutureExt as _;
use krishiv_common::config::{
    Config, ConfigValue, LANCE_METADATA_CACHE_MAX_BYTES, SESSION_TIME_ZONE,
};
use krishiv_common::error::{
    ErrorClass, InvalidTimeTravelTimestampExprOption, KrishivError, MultipleTimeTravelSpec,
};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_lance::alter::AlterRequest;
use krishiv_connectors_lance::index::{IndexCreated, IndexListing, IndexOptimized, IndexRequest};
use krishiv_connectors_lance::{
    ElsewhereCheck, LanceCaches, LanceLocation, LanceReadOptions, LanceRef, LanceTable,
    NewLanceTable,
};
#[cfg(feature = "streaming")]
use krishiv_connectors_lance::{LanceStreamSink, LanceWriteOptions};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::analyzer::{
    AccessPolicy, AllowAll, Principal, Privilege, Securable, SessionZone, TableColumn, allowed,
    timestamp_micros,
};
use krishiv_plan::{ReadSource, TableVersionSpec, TimeTravel, TimeTravelOption};
#[cfg(feature = "streaming")]
use krishiv_types::stream::SinkId;
use krishiv_types::{DataType, StructField};
use url::Url;

use super::LanceInputs;
use crate::access::PathPrefixPolicy;
use crate::table_root::{fields_columns, internal, located, same_columns, table_key, unsupported};

/// The runtime's cross-query cache of Lance's file metadata.
#[derive(Debug)]
pub(crate) struct LanceCache(LanceCaches);

impl LanceCache {
    /// An empty cache of the size `config` sets. No index is read yet, so none is cached.
    pub(crate) fn from_config(config: &Config) -> Self {
        let bytes = config
            .get(&LANCE_METADATA_CACHE_MAX_BYTES)
            .and_then(ConfigValue::as_size)
            .unwrap_or(0);
        Self(LanceCaches::with_capacity(
            0,
            usize::try_from(bytes).unwrap_or(usize::MAX),
        ))
    }
}

/// Where a Lance read finds its table, and which version it reads.
struct Wanted {
    root: Url,
    read: LanceReadOptions,
    /// The query-local key: the table and the version asked for.
    key: String,
}

/// Which files outside a table's folder its metadata may lead to: in a server (`confine`) those
/// the path settings allow a user's own path, else those the session's access policy allows its
/// principal, as if the query had named the file.
///
/// The check cannot wait, so a policy that does not answer at once refuses.
fn elsewhere(inputs: &LanceInputs) -> Result<ElsewhereCheck, KrishivError> {
    if inputs.confine {
        return by_settings(&inputs.config);
    }
    Ok(by_policy(
        Arc::clone(&inputs.policy),
        Arc::clone(&inputs.principal),
    ))
}

/// The files `config`'s path settings allow.
fn by_settings(config: &Config) -> Result<ElsewhereCheck, KrishivError> {
    let policy = PathPrefixPolicy::from_config(config, Arc::new(AllowAll))?;
    Ok(Arc::new(move |place: &str, _| {
        policy.allows(&OptionValue::Plain(place.to_owned()))
    }))
}

/// The files `policy` allows `principal` to read, or to change.
fn by_policy(policy: Arc<dyn AccessPolicy>, principal: Arc<Principal>) -> ElsewhereCheck {
    Arc::new(move |place: &str, write| {
        let path = Securable::Path(OptionValue::Plain(place.to_owned()));
        let privilege = if write {
            Privilege::Modify
        } else {
            Privilege::Select
        };
        allowed(&*policy, &principal, &path, privilege)
            .now_or_never()
            .unwrap_or(false)
    })
}

/// The Lance tables of one query, by [`Wanted::key`].
pub(crate) struct LanceReads {
    inputs: LanceInputs,
    opened: Mutex<Vec<(String, LanceTable)>>,
}

impl std::fmt::Debug for LanceReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LanceReads")
            .field("opened", &self.lock().len())
            .finish_non_exhaustive()
    }
}

impl LanceReads {
    pub(crate) fn new(inputs: LanceInputs) -> Self {
        Self {
            inputs,
            opened: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(String, LanceTable)>> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn find(&self, key: &str) -> Option<LanceTable> {
        self.lock()
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, t)| t.clone())
    }

    /// The version the read's clause or its `versionAsOf` / `timestampAsOf` option names.
    fn travelled(
        &self,
        options: &BTreeMap<String, OptionValue>,
        clause: Option<&TimeTravel>,
    ) -> Result<Option<LanceRef>, KrishivError> {
        let zone = self
            .inputs
            .config
            .get(&SESSION_TIME_ZONE)
            .and_then(ConfigValue::as_str)
            .and_then(|name| SessionZone::resolve(name.trim()));
        let option = TableVersionSpec::from_reader_options(options, |t| timestamp_micros(t, zone));
        let spec = match (clause, option) {
            (None, None) => return Ok(None),
            (Some(_), Some(_)) | (None, Some(TimeTravelOption::Both)) => {
                return Err(MultipleTimeTravelSpec {}.into());
            }
            (None, Some(TimeTravelOption::InvalidTimestamp(text))) => {
                return Err(InvalidTimeTravelTimestampExprOption {
                    expr: format!("'{text}'"),
                }
                .into());
            }
            (Some(TimeTravel::Spec(spec)), None) => spec.clone(),
            (None, Some(TimeTravelOption::Spec(spec))) => spec,
            // Valid in Spark, or not: analysis could not tell (`krishiv_plan::TimeTravel`).
            _ => {
                return Err(unsupported(
                    "TIMESTAMP AS OF with an expression that is not a constant the engine can \
                     evaluate during analysis (write the timestamp as a literal)",
                ));
            }
        };
        // Reader options another format reads (`branch`, `tag`): Lance ignores them.
        let spec = match spec {
            TableVersionSpec::ReaderOptions { clause, .. } => match clause {
                Some(clause) => clause.into(),
                None => return Ok(None),
            },
            spec => spec,
        };
        match spec {
            TableVersionSpec::Version(text) => LanceRef::from_version(&text).map(Some),
            TableVersionSpec::TimestampMicros(micros) => Ok(Some(LanceRef::Timestamp(micros))),
            _ => Err(unsupported("this time travel clause on a Lance table")),
        }
    }

    /// The table and version the Lance read `source` asks for.
    fn wanted(&self, source: &ReadSource) -> Result<Wanted, KrishivError> {
        let ReadSource::Files {
            paths,
            options,
            schema,
            time_travel,
            ..
        } = source
        else {
            return Err(internal("a Lance read that is not a read of files"));
        };
        // The table's schema is its own; a declared one is refused, not ignored.
        if schema.is_some() {
            return Err(unsupported("a user-specified schema on a Lance read"));
        }
        let mut read = LanceReadOptions::parse(options)?;
        if let Some(at) = self.travelled(options, time_travel.as_ref())? {
            if read.at != LanceRef::Latest {
                return Err(MultipleTimeTravelSpec {}.into());
            }
            read.at = at;
        }
        let (store, root) = located(self.inputs.paths.as_ref(), paths, options, "Lance")?;
        let key = format!("{}\u{0}{read:?}", table_key(&store, &root));
        Ok(Wanted { root, read, key })
    }

    /// The table `source` reads, opened on its first use in the query.
    ///
    /// # Errors
    /// A read this build refuses, or a table that cannot be opened.
    async fn open(&self, source: &ReadSource) -> Result<LanceTable, KrishivError> {
        let wanted = self.wanted(source)?;
        if let Some(table) = self.find(&wanted.key) {
            return Ok(table);
        }
        let ReadSource::Files { options, .. } = source else {
            return Err(internal("a Lance read that is not a read of files"));
        };
        let Wanted { root, read, key } = wanted;
        let location = self.location(options, root)?;
        // Lance starts tasks of its own while it opens a table, so this runs on the I/O runtime.
        // Boxed: its type is nested too deeply for the compiler to prove `Send` from the query's
        // own future.
        let open = async move { LanceTable::open(location, &read).await }.boxed();
        let table = crate::catalog::run_on(&self.inputs.runtime, open).await?;
        let mut opened = self.lock();
        // Another scan may have opened it meanwhile; the first one stays, so that every scan of
        // the query reads the same version.
        if let Some((_, first)) = opened.iter().find(|(k, _)| *k == key) {
            return Ok(first.clone());
        }
        opened.push((key, table.clone()));
        Ok(table)
    }

    /// The stream of the table `source` names. Its schema is the table's now.
    ///
    /// # Errors
    /// As [`Self::open`], and an option of the stream that is not valid.
    #[cfg(feature = "streaming")]
    pub(crate) async fn stream_source(
        &self,
        id: krishiv_types::stream::SourceId,
        source: &ReadSource,
    ) -> Result<krishiv_connectors_lance::LanceStreamSource, KrishivError> {
        let root = self.wanted(source)?.root;
        let ReadSource::Files { options, .. } = source else {
            return Err(internal("a Lance read that is not a read of files"));
        };
        let location = self.location(options, root)?;
        let start = krishiv_connectors_lance::LanceStreamOptions::parse(options)?;
        // On the I/O runtime and boxed for the reasons given in `open`.
        let open = async move {
            krishiv_connectors_lance::LanceStreamSource::open(id, location, start).await
        }
        .boxed();
        crate::catalog::run_on(&self.inputs.runtime, open).await
    }

    /// The table folder `root`, reached with `options`.
    fn location(
        &self,
        options: &BTreeMap<String, OptionValue>,
        root: Url,
    ) -> Result<LanceLocation, KrishivError> {
        Ok(LanceLocation::new(
            self.inputs.io.clone(),
            Arc::clone(&self.inputs.stores),
            options.clone(),
            self.inputs.cache.0.clone(),
            root,
            elsewhere(&self.inputs)?,
        ))
    }

    /// The sink that appends a streaming query's batches to the table `source` names.
    #[cfg(feature = "streaming")]
    pub(crate) fn stream_sink(
        &self,
        source: &ReadSource,
        options: LanceWriteOptions,
        sink_id: SinkId,
    ) -> Result<LanceStreamSink, KrishivError> {
        let root = self.wanted(source)?.root;
        let ReadSource::Files { options: reach, .. } = source else {
            return Err(internal("a Lance table is named by a folder"));
        };
        let location = self.location(reach, root)?;
        Ok(LanceStreamSink::new(
            location,
            options,
            sink_id,
            self.inputs.runtime.clone(),
        ))
    }

    /// The columns of the table a write to `source` finds, `None` when there is no table.
    ///
    /// # Errors
    /// As [`Self::columns`], but for a missing table.
    pub(crate) async fn existing_columns(
        &self,
        source: &ReadSource,
    ) -> Result<Option<Vec<TableColumn>>, KrishivError> {
        match self.columns(source).await {
            Ok(columns) => Ok(Some(columns)),
            Err(e) if e.error_class() == ErrorClass::PathNotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Whether a write with the idempotency key `key` already made a version of the table at
    /// `source`.
    ///
    /// # Errors
    /// As [`Self::columns`], and any error of reading the table's history.
    pub(crate) async fn has_idempotency_key(
        &self,
        source: &ReadSource,
        key: String,
    ) -> Result<bool, KrishivError> {
        let table = self.open(source).await?;
        // Boxed for the reason given in `open`.
        let found = async move { table.has_idempotency_key(&key).await }.boxed();
        crate::catalog::run_on(&self.inputs.runtime, found).await
    }

    /// The table a write creates at `source` with the columns of `schema`. Nothing is written
    /// before its writer runs.
    ///
    /// # Errors
    /// A read `source` cannot be, or a column Lance cannot store.
    pub(crate) fn new_table(
        &self,
        source: &ReadSource,
        schema: arrow_schema::SchemaRef,
    ) -> Result<NewLanceTable, KrishivError> {
        let root = self.wanted(source)?.root;
        let ReadSource::Files { options, .. } = source else {
            return Err(internal("a Lance write that is not to a path"));
        };
        NewLanceTable::new(
            self.location(options, root)?,
            schema,
            self.inputs.runtime.clone(),
        )
    }

    /// The columns of the table `source` reads (opening it).
    ///
    /// # Errors
    /// As [`Self::open`]; a column type without a Spark type.
    pub(crate) async fn columns(
        &self,
        source: &ReadSource,
    ) -> Result<Vec<TableColumn>, KrishivError> {
        fields_columns(self.open(source).await?.schema())
    }

    /// The columns of the table `source` reads and each one's comment, from one open.
    ///
    /// # Errors
    /// As [`Self::columns`].
    pub(crate) async fn commented_columns(
        &self,
        source: &ReadSource,
    ) -> Result<Vec<(TableColumn, Option<String>)>, KrishivError> {
        let schema = std::sync::Arc::clone(self.open(source).await?.schema());
        let fields =
            DataType::from_arrow(&arrow_schema::DataType::Struct(schema.fields().clone()))?;
        let DataType::Struct(fields) = fields else {
            return Err(internal("a Lance schema that is not a struct"));
        };
        let comments = fields
            .fields()
            .iter()
            .map(|f| f.metadata().comment().map(str::to_owned));
        Ok(fields_columns(&schema)?.into_iter().zip(comments).collect())
    }

    /// The top-level fields of the table `source` reads (opening it), with their comments.
    ///
    /// # Errors
    /// As [`Self::open`]; a column type without a Spark type.
    pub(crate) async fn fields(
        &self,
        source: &ReadSource,
    ) -> Result<Vec<StructField>, KrishivError> {
        let fields = self.open(source).await?.schema().fields().clone();
        match DataType::from_arrow(&arrow_schema::DataType::Struct(fields))? {
            DataType::Struct(all) => Ok(all.fields().to_vec()),
            _ => Err(internal("a Lance schema that is not a struct")),
        }
    }

    /// Changes the metadata of the table `source` names, in one commit.
    ///
    /// # Errors
    /// As [`Self::open`] and [`LanceTable::alter`].
    pub(crate) async fn alter(
        &self,
        source: &ReadSource,
        request: Arc<AlterRequest>,
    ) -> Result<u64, KrishivError> {
        let table = self.open(source).await?;
        crate::catalog::run_on(
            &self.inputs.runtime,
            async move { table.alter(&request).await }.boxed(),
        )
        .await
    }

    /// The indexes of the table `source` names, which errors call `table`.
    ///
    /// # Errors
    /// As [`Self::open`] and [`LanceTable::indexes`].
    pub(crate) async fn indexes(
        &self,
        source: &ReadSource,
        table: String,
    ) -> Result<Vec<IndexListing>, KrishivError> {
        let opened = self.open(source).await?;
        crate::catalog::run_on(
            &self.inputs.runtime,
            async move { opened.indexes(&table).await }.boxed(),
        )
        .await
    }

    /// Creates an index on the table `source` names.
    ///
    /// # Errors
    /// As [`Self::open`] and [`LanceTable::create_index`].
    pub(crate) async fn create_index(
        &self,
        source: &ReadSource,
        request: IndexRequest,
    ) -> Result<IndexCreated, KrishivError> {
        self.open(source).await?.create_index(&request)
    }

    /// Drops the index `name` of the table `source` names, in one commit.
    ///
    /// # Errors
    /// As [`Self::open`] and [`LanceTable::drop_index`].
    pub(crate) async fn drop_index(
        &self,
        source: &ReadSource,
        table: String,
        name: String,
    ) -> Result<u64, KrishivError> {
        let opened = self.open(source).await?;
        crate::catalog::run_on(
            &self.inputs.runtime,
            async move { opened.drop_index(&table, &name).await }.boxed(),
        )
        .await
    }

    /// Brings the index `name` of the table `source` names up to date.
    ///
    /// # Errors
    /// As [`Self::open`] and [`LanceTable::optimize_index`].
    pub(crate) async fn optimize_index(
        &self,
        source: &ReadSource,
        table: String,
        name: String,
    ) -> Result<IndexOptimized, KrishivError> {
        let opened = self.open(source).await?;
        crate::catalog::run_on(
            &self.inputs.runtime,
            async move { opened.optimize_index(&table, &name).await }.boxed(),
        )
        .await
    }

    /// Opens the table of a planned scan whose analyzed columns are `scanned`.
    ///
    /// # Errors
    /// As [`Self::open`]; `KRISHIV_UNSUPPORTED_FEATURE` when the table's columns are no longer
    /// the analyzed ones.
    pub(crate) async fn open_scanned(
        &self,
        source: &ReadSource,
        scanned: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError> {
        let table = self.open(source).await?;
        let older = !matches!(self.wanted(source)?.read.at, LanceRef::Latest);
        let columns = fields_columns(table.schema())?;
        // After the table's own columns a scan may name hidden ones, in any order (a row-level
        // statement names all); any other extra column is a changed table.
        let hidden = table.hidden_columns();
        let own = scanned.fields().len().min(columns.len());
        let (own, rest) = scanned.fields().split_at(own);
        let is_hidden = |f: &arrow_schema::Field| {
            let mut all = hidden.iter();
            all.any(|h| h.name() == f.name() && h.data_type() == f.data_type())
        };
        let scanned = if rest.iter().all(|f| is_hidden(f)) {
            Arc::new(arrow_schema::Schema::new(own.to_vec()))
        } else {
            Arc::clone(scanned)
        };
        same_columns(&columns, &scanned, || {
            if older {
                return "reading a version of a Lance table whose columns are not the catalog \
                        table's (read it by path: lance.`<path>` VERSION AS OF n)"
                    .to_owned();
            }
            "reading a Lance table after its schema changed (the catalog keeps the schema the \
             table was created with; create it again)"
                .to_owned()
        })
    }

    /// The provider of the scan of `source`, whose table was opened before planning. It takes
    /// writes when the table is the newest version of the main branch.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a table this query did not open.
    pub(crate) fn provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        self.find(&self.wanted(source)?.key)
            .map(|t| Arc::new(t.writable(self.inputs.runtime.clone())) as Arc<dyn TableProvider>)
            .ok_or_else(|| internal("a Lance scan whose table was not opened before planning"))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::sync::Arc;

    use krishiv_common::config::Config;
    use krishiv_common::error::KrishivError;
    use krishiv_plan::analyzer::{
        AccessDecision, AccessPolicy, AllowAll, BoxFuture, PolicyVersion, Principal, Privilege,
        Securable,
    };

    use super::{by_policy, by_settings};
    use crate::access::PathPrefixPolicy;

    #[test]
    fn a_server_reads_other_folders_only_where_the_path_settings_allow() {
        let dir = tempfile::tempdir().unwrap();
        let allowed = dir.path().join("allowed");
        let secret = dir.path().join("secret");
        std::fs::create_dir(&allowed).unwrap();
        std::fs::create_dir(&secret).unwrap();
        let link = allowed.join("link");
        std::os::unix::fs::symlink(&secret, &link).unwrap();
        let config = Config::from_pairs([
            ("krishiv.io.local.allowedRoots", allowed.to_str().unwrap()),
            ("krishiv.io.objectStore.allowedPrefixes", "s3://lake/data"),
        ])
        .unwrap()
        .0;
        let file = |p: &std::path::Path| format!("file:{}", p.join("a.lance").display());
        let server = by_settings(&config).unwrap();
        assert!(server(&file(&allowed), false));
        assert!(server("s3://lake/data/a.lance", false));
        for refused in [
            file(&secret),
            file(&link),
            file(&allowed.join("../secret")),
            "s3://lake/data2/a.lance".to_owned(),
            "s3://other/data/a.lance".to_owned(),
        ] {
            assert!(!server(&refused, false), "{refused}");
        }
        // No setting: nothing is allowed.
        let server = by_settings(&Config::default()).unwrap();
        assert!(!server(&file(&allowed), false));
    }

    /// Answers a question about reading, and about anything else never.
    struct ReadsOnly;

    impl AccessPolicy for ReadsOnly {
        fn version(&self) -> PolicyVersion {
            AllowAll.version()
        }

        fn check<'a>(
            &'a self,
            principal: &'a Principal,
            securable: &'a Securable,
            privilege: Privilege,
        ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
            if privilege == Privilege::Select {
                AllowAll.check(principal, securable, privilege)
            } else {
                Box::pin(std::future::pending())
            }
        }
    }

    #[test]
    fn outside_a_server_the_sessions_policy_decides_about_other_folders() {
        let dir = tempfile::tempdir().unwrap();
        let allowed = dir.path().join("allowed");
        std::fs::create_dir(&allowed).unwrap();
        let link = allowed.join("link");
        std::os::unix::fs::symlink(dir.path(), &link).unwrap();
        let file = |p: &std::path::Path| format!("file:{}", p.join("a.lance").display());
        let asked =
            |policy: Arc<dyn AccessPolicy>| by_policy(policy, Arc::new(Principal::local_user()));

        let all = asked(Arc::new(AllowAll));
        let paths = PathPrefixPolicy::new([&allowed], Arc::new(AllowAll)).unwrap();
        let paths = asked(Arc::new(paths));
        for write in [false, true] {
            assert!(all(&file(dir.path()), write));
            assert!(all("s3://lake/a.lance", write));
            assert!(paths(&file(&allowed), write));
            for refused in [
                file(dir.path()),
                file(&link),
                "s3://lake/a.lance".to_owned(),
            ] {
                assert!(!paths(&refused, write), "{refused}");
            }
        }

        // A write is asked about as one, and a policy that has to wait refuses.
        let reads = asked(Arc::new(ReadsOnly));
        assert!(reads(&file(&allowed), false));
        assert!(!reads(&file(&allowed), true));
    }
}
