// SPDX-License-Identifier: Apache-2.0
//! `df.write().format(name).save()` into a connector written against `krishiv-connector-sdk`
//! (IE-11d, experimental): the rows run through `PhysNode::TableWrite` into the connector table's
//! sink, which begins, writes per task and commits once (`krishiv-exec` `connector/sink.rs`).
//!
//! The opened table is a hidden provider, so the worker's resolver finds it the way it finds a
//! row-level target. A connector has no notion of an existing path: `errorifexists` and `append`
//! append, `overwrite` truncates, `ignore` is refused.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    KrishivError, KrishivExperimentalFeatureDisabled, KrishivUnsupportedFeature,
};
use krishiv_common::secret::OptionValue;
use krishiv_connector_sdk::{OpenRequest, OptionValue as SdkValue, Secret};
use krishiv_exec::connector::{
    ConnectorTable, SDK_KEY, krishiv_error, mark_sensitive, open_arguments, open_options,
    sdk_options,
};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{WriteMode, WriteRequest};
use krishiv_io::SaveMode;
use krishiv_plan::{AttrId, BoundColumn, ReadSource, Scan};

use crate::dataframe::DataFrame;
use crate::session::Session;

/// The option that tells a write's target from every read of the same format and options.
const WRITE_TARGET_KEY: &str = "krishiv.internal.write-target";

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

impl Session {
    /// Whether `format` names a connector registered with this session.
    pub(crate) fn is_connector_format(&self, format: &str) -> bool {
        self.state.connectors.get(format).is_ok()
    }

    /// Writes the rows of `df` into the connector `format` opened with `options` and `paths` (the
    /// `save(path)` argument, when one was given).
    ///
    /// # Errors
    /// The refusal of a read-only or no-paths session, before the query or the connector runs;
    /// `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED` without the SDK key; `UNSUPPORTED_FEATURE.TABLE_OPERATION`
    /// when the table does not declare the mode; the connector's open, write and commit errors.
    pub(crate) async fn write_connector(
        &self,
        df: &DataFrame,
        format: &str,
        mode: SaveMode,
        options: &BTreeMap<String, OptionValue>,
        paths: Vec<String>,
    ) -> Result<(), KrishivError> {
        self.connector_write(df, format, mode, options, paths, false)
            .await
    }

    /// [`Self::write_connector`]; with `dry`, every check up to the write and nothing written.
    pub(super) async fn connector_write(
        &self,
        df: &DataFrame,
        format: &str,
        mode: SaveMode,
        options: &BTreeMap<String, OptionValue>,
        paths: Vec<String>,
        dry: bool,
    ) -> Result<(), KrishivError> {
        // No grant covers a connector's target, so a restricted session writes to none.
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
        let analysis = df.action_analysis().await?;
        if !krishiv_common::experimental::is_enabled(&analysis.env.config, "connectorSdk") {
            return Err(KrishivExperimentalFeatureDisabled {
                feature: "the connector SDK".to_owned(),
                key: SDK_KEY.to_owned(),
            }
            .into());
        }
        // A server-scoped store key (a stored option, or one of this write) sends the server's own
        // credentials where the writer says: asked before the connector is opened.
        self.authorize_store_options(
            krishiv_sql::StatementClass::Write,
            &analysis.env.config,
            options.keys().map(String::as_str),
        )
        .await?;
        let mode = match mode {
            SaveMode::Append | SaveMode::ErrorIfExists => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
            _ => return Err(unsupported("the ignore save mode of a connector's table")),
        };
        let connector = self.state.connectors.get(format)?;
        // Marked as an analyzed read's options are: the target is part of the plan.
        let options = mark_sensitive(connector.as_ref(), options);
        let resolved = open_options(connector.as_ref(), &options, &analysis.env.io).await?;
        let mut opts = sdk_options(format, &resolved.all)?;
        // The paths of `save` are not options: an error that quotes one is scrubbed all the same.
        for (i, path) in paths.iter().enumerate() {
            if !matches!(OptionValue::from_user("path", path), OptionValue::Plain(_)) {
                opts.insert(
                    &format!("krishiv.internal.save-path.{i}"),
                    SdkValue::Secret(Secret::new(path.as_str())),
                );
            }
        }
        let paths_given = paths.clone();
        let (request_options, paths) = open_arguments(format, &resolved.handed, paths)?;
        let table = connector
            .open(&OpenRequest::analyze(request_options, paths, None))
            .await
            .map_err(|e| krishiv_error(format, &opts, &e))?;
        let provider = Arc::new(
            ConnectorTable::new(format, opts, table).with_secrets(&options, &analysis.env.io),
        );
        let quoted = format!("`{format}`");
        provider.check(&mode, &quoted)?;
        if dry {
            return Ok(());
        }

        // The target is keyed by a write id no read can carry, so a read of the same format and
        // options (a different path) never finds this table.
        let mut target_options = options;
        // A worker opens the target from these options alone.
        let path = path_option(&paths_given);
        target_options.extend(mark_sensitive(connector.as_ref(), &path));
        target_options.insert(
            WRITE_TARGET_KEY.to_owned(),
            OptionValue::Plain(crate::session::job_uuid()),
        );
        let source = ReadSource::connector(format.to_owned(), target_options)
            .with_connector_version(self.state.connectors.version(format)?);
        analysis
            .env
            .catalog
            .add_connector_table(source.clone(), Arc::clone(&provider));
        let target = Scan {
            source,
            output: analysis
                .analyzed
                .output
                .iter()
                .zip(0_u64..)
                .map(|(c, i)| BoundColumn {
                    id: AttrId(i),
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                })
                .collect(),
            version: None,
            variant_requests: Vec::new(),
            identity: None,
        };
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, &quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_distribution_mode(
            std::mem::take(&mut request.options),
            &analysis.env.config,
        );
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(target, TableWriteRequest::Write(request)));
        async {
            let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
            while let Some(batch) = stream.next().await {
                batch?;
            }
            Ok::<(), KrishivError>(())
        }
        .await
    }
}

/// The paths of `save` as an option of the write's target, under the names a read's paths have.
fn path_option(paths: &[String]) -> BTreeMap<String, OptionValue> {
    let (key, value) = match paths {
        [] => return BTreeMap::new(),
        [path] => ("path", path.clone()),
        many => ("paths", serde_json::Value::from(many).to_string()),
    };
    BTreeMap::from([(key.to_owned(), OptionValue::from_user(key, &value))])
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use krishiv_common::secret::{OptionValue, SecretString};
    use krishiv_connector_sdk::{
        BoxFuture, BoxStream, CommitError, CommitMessage, CommitSemantics, Connector,
        ConnectorError, ConnectorVersion, OpenRequest, PlanContext, ReadContext, ReadTask,
        ScanPlan, ScanRequest, Table, TaskWriter, Write, WriteCapabilities, WriteContext,
        WriteHandle, WriteRequest,
    };
    use krishiv_exec::physical::{PhysNode, PhysicalPlan};
    use krishiv_exec::planner::TableProviderResolver;
    use krishiv_io::SaveMode;
    use krishiv_plan::{LogicalPlan, PlanNode, Scan};

    use super::{SDK_KEY, open_arguments, path_option};
    use crate::secrets::{SecretProvider, SecretProviderFactory, SecretReadError};
    use crate::{EngineRuntime, Session};

    const VALUE: &str = "canary-write-51c8";

    #[derive(Debug)]
    struct Vault;

    impl SecretProviderFactory for Vault {
        fn name(&self) -> &str {
            "vault"
        }
        fn build(
            &self,
            _: &str,
            _: &BTreeMap<String, String>,
        ) -> Result<Arc<dyn SecretProvider>, krishiv_common::error::KrishivError> {
            Ok(Arc::new(Vault))
        }
    }

    impl SecretProvider for Vault {
        fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<SecretString, SecretReadError>> {
            Box::pin(async { Ok(SecretString::new(VALUE)) })
        }
    }

    /// Opens with the value of the reference only, and counts the rows of a committed write.
    #[derive(Clone, Debug, Default)]
    struct Guarded {
        written: Arc<AtomicUsize>,
        committed: Arc<AtomicUsize>,
    }

    impl Connector for Guarded {
        fn name(&self) -> Cow<'_, str> {
            Cow::Borrowed("guarded")
        }
        fn version(&self) -> ConnectorVersion {
            ConnectorVersion::new(0, 1)
        }
        fn open<'a>(
            &'a self,
            req: &'a OpenRequest,
        ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
            let known = req
                .options
                .secret("password")
                .is_some_and(|s| s.expose() == VALUE);
            Box::pin(async move {
                if known {
                    Ok(Arc::new(self.clone()) as Arc<dyn Table>)
                } else {
                    Err(ConnectorError::io("the wrong password"))
                }
            })
        }
    }

    impl Table for Guarded {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
        }
        fn plan_scan<'a>(
            &'a self,
            _: &'a ScanRequest,
            _: PlanContext,
        ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("write-only")) })
        }
        fn read<'a>(
            &'a self,
            _: ReadTask<'a>,
            _: ReadContext,
        ) -> BoxFuture<
            'a,
            Result<BoxStream<'static, Result<RecordBatch, ConnectorError>>, ConnectorError>,
        > {
            Box::pin(async { Err(ConnectorError::unsupported("write-only")) })
        }
        fn capabilities(&self) -> WriteCapabilities {
            let mut c = WriteCapabilities::NONE;
            c.append = true;
            c
        }
        fn begin_write<'a>(
            &'a self,
            _: &'a WriteRequest,
            _: WriteContext,
        ) -> BoxFuture<'a, Result<(Box<dyn Write>, WriteHandle), ConnectorError>> {
            Box::pin(async {
                Ok((
                    Box::new(self.clone()) as Box<dyn Write>,
                    WriteHandle::default(),
                ))
            })
        }
        fn task_writer<'a>(
            &'a self,
            _: &'a WriteHandle,
            _: u32,
            _: u32,
            _: WriteContext,
        ) -> BoxFuture<'a, Result<Box<dyn TaskWriter>, ConnectorError>> {
            Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn TaskWriter>) })
        }
    }

    impl Write for Guarded {
        fn commit_semantics(&self) -> CommitSemantics {
            CommitSemantics::Atomic
        }
        fn commit<'a>(
            &'a self,
            _: &'a str,
            _: Vec<Option<CommitMessage>>,
        ) -> BoxFuture<'a, Result<(), CommitError>> {
            self.committed.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }
        fn abort<'a>(
            &'a self,
            _: &'a str,
            _: Vec<Option<CommitMessage>>,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async { Ok(()) })
        }
        fn abort_task<'a>(&'a self, _: CommitMessage) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async { Ok(()) })
        }
    }

    impl TaskWriter for Guarded {
        fn write<'a>(&'a mut self, b: RecordBatch) -> BoxFuture<'a, Result<(), ConnectorError>> {
            self.written.fetch_add(b.num_rows(), Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }
        fn finish(self: Box<Self>) -> BoxFuture<'static, Result<CommitMessage, ConnectorError>> {
            Box::pin(async { Ok(CommitMessage::default()) })
        }
        fn abort(self: Box<Self>) -> BoxFuture<'static, Result<(), ConnectorError>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// The plan of the write is encoded and decoded before it runs. No writer takes a reference yet
    /// (`option_secret` is the reader's), so the test calls what `save` calls.
    #[test]
    fn a_decoded_write_opens_its_target_with_the_value_of_a_secret_reference() {
        let runtime = EngineRuntime::builder()
            .secret_provider(Arc::new(Vault))
            .config("krishiv.secrets.prod.provider", "vault")
            .build()
            .unwrap();
        let s = Session::builder().runtime(runtime).build().unwrap();
        let sink = Guarded::default();
        s.with_connector(sink.clone()).unwrap();
        s.conf().set(SDK_KEY, "true").unwrap();
        s.conf()
            .set("krishiv.exec.debug.planRoundTrip", "true")
            .unwrap();
        let write = |value: OptionValue| {
            let options = BTreeMap::from([("password".to_owned(), value)]);
            futures::executor::block_on(async {
                let df = s.sql("SELECT id FROM range(10)").await?;
                s.write_connector(&df, "guarded", SaveMode::Append, &options, Vec::new())
                    .await
            })
        };
        write(OptionValue::reference("prod", "password")).unwrap();
        let counts = || {
            (
                sink.written.load(Ordering::Relaxed),
                sink.committed.load(Ordering::Relaxed),
            )
        };
        assert_eq!(counts(), (10, 1));
        // The connector does look at the value.
        write(OptionValue::from_user("password", "another")).unwrap_err();
        assert_eq!(counts(), (10, 1));
    }

    fn scan_of(node: &PhysNode) -> Option<&Scan> {
        match node {
            PhysNode::Scan(s) => Some(&s.scan),
            other => other.children().into_iter().find_map(scan_of),
        }
    }

    /// As a worker does: the session has the connector and the scope, and never opened this table.
    #[test]
    fn a_session_opens_a_table_it_has_only_from_a_decoded_plan() {
        let session = || {
            let runtime = EngineRuntime::builder()
                .secret_provider(Arc::new(Vault))
                .config("krishiv.secrets.prod.provider", "vault")
                .build()
                .unwrap();
            let s = Session::builder().runtime(runtime).build().unwrap();
            s.with_connector(Guarded::default()).unwrap();
            s.conf().set(SDK_KEY, "true").unwrap();
            s
        };
        let bytes = futures::executor::block_on(async {
            let driver = session();
            let df = driver
                .read()
                .format("guarded")
                .option_secret("password", "prod", "password")
                .load(Vec::<String>::new());
            let analysis = df.action_analysis().await.unwrap();
            let (_, planned) = driver
                .physical(&analysis.analyzed, &analysis.env)
                .await
                .unwrap();
            let mut sent = PhysicalPlan::clone(&planned)
                .without_transfers()
                .without_guarded();
            sent.take_connector_decisions();
            krishiv_plan_codec::encode(&sent).unwrap()
        });
        assert!(
            !bytes
                .windows(VALUE.len())
                .any(|part| part == VALUE.as_bytes())
        );

        let plan = krishiv_plan_codec::decode(&bytes).unwrap();
        let scan = plan.roots().find_map(scan_of).unwrap();
        let worker = session();
        let env = worker.query_env();
        assert!(env.catalog.provider(scan).is_err(), "not opened yet");
        let read = LogicalPlan::new(PlanNode::Scan(scan.clone()));
        futures::executor::block_on(env.catalog.open_connectors(
            &read,
            &worker.state.connectors,
            true,
        ))
        .unwrap();
        assert!(env.catalog.provider(scan).is_ok());
    }

    #[test]
    fn the_targets_options_give_a_worker_the_paths_of_save() {
        for paths in [
            vec![],
            vec!["a".to_owned()],
            vec!["a".to_owned(), "b".to_owned()],
        ] {
            let (_, opened) = open_arguments("sink", &path_option(&paths), Vec::new()).unwrap();
            assert_eq!(opened, paths);
        }
    }
}
