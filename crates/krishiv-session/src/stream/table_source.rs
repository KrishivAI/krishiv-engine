// SPDX-License-Identifier: Apache-2.0
//! The source of a streaming query over a declared catalog's table: found in the plan, opened by
//! the table on the I/O runtime before the plan is lowered, its scans run on the engine's executor.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use futures::StreamExt;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::{PhysNode, PhysicalPlan, StreamSourcePlan};
use krishiv_exec::{
    ExecConfig, ExecNode, PipelineBuilder, QueryContext, QueryId, QueryRunner, Source,
    WorkloadClass,
};
use krishiv_plan::ReadSource;
use krishiv_types::stream::SourceId;

use super::scan_budget::BatchScans;
use crate::Session;
use crate::runtime::EngineRuntime;
use crate::session::QueryEnv;
use crate::stream_sources::BuiltStreamSource;
use crate::stream_table_source::{StreamRead, StreamScanRunner};

/// An opened table and its name for messages and progress.
pub(super) struct TableSource {
    pub(super) name: String,
    pub(super) built: BuiltStreamSource,
}

/// The source of the table `plan` streams; `None` when it streams none, or one that no declared
/// catalog opens for a stream.
///
/// # Errors
/// A refused option and the failures of opening the table.
pub(super) async fn open(
    session: &Session,
    id: SourceId,
    plan: &PhysicalPlan,
    env: &QueryEnv,
    scans: &Arc<BatchScans>,
) -> Result<Option<TableSource>, KrishivError> {
    let Some((name, options)) = streamed(plan) else {
        return Ok(None);
    };
    let read = StreamRead::new(id, super::plain(&options)?, runner(session, scans));
    let built = env
        .catalog
        .open_stream_source(&name, &options, read)
        .await?;
    Ok(built.map(|built| TableSource {
        name: name.join("."),
        built,
    }))
}

/// The name and options of the first table `plan` streams. Lowering refuses a second source.
fn streamed(plan: &PhysicalPlan) -> Option<(Vec<String>, BTreeMap<String, OptionValue>)> {
    let mut left: Vec<&PhysNode> = plan.roots().collect();
    while let Some(node) = left.pop() {
        if let PhysNode::StreamSource(StreamSourcePlan {
            source: ReadSource::Table { name, options, .. },
            ..
        }) = node
        {
            return Some((name.clone(), options.clone()));
        }
        left.extend(node.children());
    }
    None
}

/// Runs each scan as a query of its own, with the configuration the session has now. It holds
/// neither the session nor the runtime, which a running query must not keep alive. What the scans
/// read counts toward the limit of the micro-batch they run in.
fn runner(session: &Session, scans: &Arc<BatchScans>) -> StreamScanRunner {
    let runtime: Weak<EngineRuntime> = Arc::downgrade(&session.state.runtime);
    let memory = Arc::clone(&session.state.memory);
    let config = ExecConfig::from_config(&session.state.conf.effective());
    let scans = Arc::clone(scans);
    Arc::new(move |source| {
        let Some(runtime) = runtime.upgrade() else {
            return Box::pin(async {
                Err(crate::partitions::internal(
                    "a streaming query outlived its engine runtime".into(),
                ))
            });
        };
        let id = QueryId(runtime.next_index());
        let pool = memory.child(&format!("stream-scan-{}", id.0), None);
        let query = QueryContext::new(id, WorkloadClass::Interactive, config.clone(), pool);
        // Before the scan is built, which reads through the budget its context has then.
        scans.watch(&query);
        let runner = QueryRunner::new(Arc::clone(runtime.executor()));
        let rows = runner.execute(Arc::new(Leaf(source)), Arc::clone(&query));
        Box::pin(async move {
            // The scan's memory pool lives as long as its rows are read.
            let rows = rows.await?.inspect(move |_| {
                let _held = &query;
            });
            Ok(rows.boxed())
        })
    })
}

/// A scan as a plan of one source.
struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}
