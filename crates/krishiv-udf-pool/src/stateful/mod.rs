// SPDX-License-Identifier: Apache-2.0
//! The user's code of `transformWithState` and `applyInPandasWithState` in Python, and the state server it talks to
//! (G19, T033; design `design/0.4-T033-stateful-python.md` §5 in krishiv-internal).

pub(crate) mod batch;
pub(crate) mod caller;
mod convert;
mod host;
mod pickle;
mod protocol;
#[cfg(target_os = "linux")]
mod socket;
#[path = "state.pb.rs"]
#[expect(
    clippy::enum_variant_names,
    clippy::pedantic,
    unreachable_pub,
    reason = "generated from proto/spark-state by tools/state-protogen"
)]
mod wire;
#[cfg(target_os = "linux")]
pub(crate) mod worker_host;

pub use caller::StatefulCallSpec;
pub use host::{LaunchTask, LaunchedTask, StatefulHost, TaskCall, TaskPort, change_schema};
pub use protocol::SchemaParser;

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::python_relation::{PreparedRelationUdf, RelationCallSpec};
use krishiv_stream::stateful::SharedCallerFactory;

/// The callers of a stateful operator of a streaming query, whose code runs on `host`. `spec` has all of the runner's
/// settings; `parse` reads the schemas that the code gives as text.
///
/// # Errors
/// `spec` is not a stateful operator's.
pub fn stream_callers(
    host: Arc<dyn StatefulHost>,
    spec: &RelationCallSpec,
    watermark_present: bool,
    parse: SchemaParser,
) -> Result<SharedCallerFactory, KrishivError> {
    Ok(Arc::new(factory(host, spec, watermark_present, parse)?))
}

/// The stateful call `spec` of a batch query, whose code runs on `host`; the rest as [`stream_callers`].
///
/// # Errors
/// `spec` is not a `transformWithState` call.
pub fn prepare_batch(
    host: Arc<dyn StatefulHost>,
    spec: &RelationCallSpec,
    parse: SchemaParser,
) -> Result<Arc<dyn PreparedRelationUdf>, KrishivError> {
    let Some(call) = &spec.stateful else {
        return Err(host::internal("a Python call without its stateful part"));
    };
    batch::prepare(factory(host, spec, false, parse)?, spec, call)
}

fn factory(
    host: Arc<dyn StatefulHost>,
    spec: &RelationCallSpec,
    watermark_present: bool,
    parse: SchemaParser,
) -> Result<caller::CallerFactory, KrishivError> {
    let factory = caller::CallerFactory {
        host,
        spec: batch::call_spec(spec, watermark_present, parse)?,
    };
    factory.check()?;
    Ok(factory)
}
