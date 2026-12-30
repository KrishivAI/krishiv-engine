// SPDX-License-Identifier: Apache-2.0
//! `readStream` over a connector registered through the connector SDK (ADR 0065 item 7).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use krishiv_common::error::{
    KrishivConnectorUnavailable, KrishivError, KrishivExperimentalFeatureDisabled,
};
use krishiv_common::secret::OptionValue;
use krishiv_connector_sdk::{
    Connector, ConnectorError, ContextHost, Lease, OpenRequest, Options,
    StreamSource as SdkStreamSource,
};
use krishiv_exec::connector::{
    SDK_KEY, error_redactions, krishiv_error, open_arguments, sdk_options,
};
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};
use tokio::sync::watch;

use crate::Session;
use crate::stream_sources::{BuiltStreamSource, StreamSourceDeps, StreamSourceFactory};

/// The `readStream` factory for `name` (lower case): a registered stream source first, then an
/// outside connector, which needs `krishiv.experimental.connectorSdk`.
pub(crate) fn factory(
    session: &Session,
    name: &str,
) -> Result<Option<Arc<dyn StreamSourceFactory>>, KrishivError> {
    if let Some(factory) = session.runtime().stream_sources.get(name) {
        return Ok(Some(Arc::clone(factory)));
    }
    if super::is_known(name) {
        return Ok(None);
    }
    let Ok(connector) = session.state.connectors.get(name) else {
        return Ok(None);
    };
    if !krishiv_common::experimental::is_enabled(&session.query_env().config, "connectorSdk") {
        return Err(KrishivExperimentalFeatureDisabled {
            feature: "the connector SDK".to_owned(),
            key: SDK_KEY.to_owned(),
        }
        .into());
    }
    // Here, not only in `build`: `load` opens the connector too, and `open_stream` may connect.
    if session.runtime().egress_policy().enforced() {
        return Err(outside_egress_policy(name));
    }
    Ok(Some(Arc::new(SdkStreamFactory {
        name: name.to_owned(),
        connector,
    })))
}

fn outside_egress_policy(name: &str) -> KrishivError {
    KrishivConnectorUnavailable {
        connector: name.to_owned(),
        reason: "its client cannot be held to the egress policy".to_owned(),
    }
    .into()
}

struct SdkStreamFactory {
    name: String,
    connector: Arc<dyn Connector>,
}

impl fmt::Debug for SdkStreamFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SdkStreamFactory")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The services of a source's context: none while the source only answers for a plan, and those
/// of its query once [`TaskHost::bind`] is called. A connector may keep the context it was opened
/// with and use it on its first read, so the same host serves both.
#[derive(Default)]
pub(crate) struct TaskHost {
    bound: watch::Sender<Option<Arc<dyn ContextHost>>>,
}

impl TaskHost {
    /// Gives the source's context the services of the query that runs it.
    pub(crate) fn bind(&self, host: Arc<dyn ContextHost>) {
        self.bound.send_replace(Some(host));
    }

    fn host(&self) -> Option<Arc<dyn ContextHost>> {
        self.bound.borrow().clone()
    }
}

impl fmt::Debug for TaskHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHost")
            .field("bound", &self.bound.borrow().is_some())
            .finish()
    }
}

impl ContextHost for TaskHost {
    fn cancelled(&self) -> futures::future::BoxFuture<'static, ()> {
        let mut bound = self.bound.subscribe();
        Box::pin(async move {
            // A source that never runs is dropped with its host: nothing cancels it.
            let host = match bound.wait_for(Option::is_some).await {
                Ok(host) => host.clone(),
                Err(_) => None,
            };
            match host {
                Some(host) => host.cancelled().await,
                None => std::future::pending().await,
            }
        })
    }

    fn run_blocking(
        &self,
        work: Box<dyn FnOnce() + Send + 'static>,
    ) -> futures::future::BoxFuture<'static, Result<(), ConnectorError>> {
        match self.host() {
            Some(host) => host.run_blocking(work),
            None => {
                Box::pin(async { Err(ConnectorError::unsupported("blocking work outside a task")) })
            }
        }
    }

    fn add_metric(&self, name: &str, value: u64) {
        if let Some(host) = self.host() {
            host.add_metric(name, value);
        }
    }

    fn reserve(&self, bytes: usize) -> Result<Lease, ConnectorError> {
        match self.host() {
            Some(host) => host.reserve(bytes),
            None => Err(ConnectorError::unsupported("query memory outside a task")),
        }
    }
}

impl SdkStreamFactory {
    fn open(
        &self,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
        host: Arc<TaskHost>,
    ) -> Result<(Arc<dyn SdkStreamSource>, Options), KrishivError> {
        let checked = sdk_options(&self.name, options)?;
        let redact = error_redactions(&*self.connector, checked);
        let (request_options, paths) = open_arguments(&self.name, options, Vec::new())?;
        let user_schema = user_schema.map(|schema| {
            Arc::new(Schema::new(
                schema
                    .fields()
                    .iter()
                    .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
                    .collect::<Vec<Field>>(),
            ))
        });
        let request = OpenRequest::analyze(request_options, paths, user_schema);
        let context = krishiv_stream::connector::stream_context(host);
        // The caller may already be inside an executor, where `block_on` panics.
        let opened = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    futures::executor::block_on(self.connector.open_stream(&request, context))
                })
                .join()
        });
        opened
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            .map_err(|e| krishiv_error(&self.name, &redact, &e))
            .map(|source| (source, redact))
    }
}

impl StreamSourceFactory for SdkStreamFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(
        &self,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        let schema = self.open(options, user_schema, Arc::default())?.0.schema();
        let fields = schema
            .fields()
            .iter()
            .map(|f| {
                let ty = DataType::from_arrow(f.data_type())?;
                Ok(StructField::new(f.name(), ty, f.is_nullable()))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        Ok(StructType::new(fields))
    }

    fn build(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        self.build_with_schema(id, options, None, deps)
    }

    fn build_with_schema(
        &self,
        id: SourceId,
        options: &BTreeMap<String, OptionValue>,
        user_schema: Option<&StructType>,
        deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        if deps.egress.enforced() {
            return Err(outside_egress_policy(&self.name));
        }
        // With the schema the plan was made with; errors of the running source are redacted with
        // the values the connector declares sensitive.
        let host = Arc::<TaskHost>::default();
        let (source, redact) = self.open(options, user_schema, Arc::clone(&host))?;
        let mut built = BuiltStreamSource::new(
            Arc::new(krishiv_stream::connector::ConnectorSource::new(
                id, &self.name, redact, source,
            )),
            self.name.clone(),
        );
        built.task = Some(host);
        Ok(built)
    }
}
