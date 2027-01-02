// SPDX-License-Identifier: Apache-2.0
//! [`DeleteSource`] is the scan's source for its pipeline, so every call the driver and the planner
//! make of a source reaches the file scan inside it. A call left to the trait's default is silent:
//! an ordered result's drivers then wait for each other without end.

use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::testing::{Count, schema, standalone_task_context};
use krishiv_exec::{ClaimReport, GlobalState, LocalState, Sink, Source, TaskContext};
use krishiv_io::{FilterId, ScanTurn};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_types::batch::Batch;

use super::delete_tests::{build, data, positions};
use super::lazy::DeleteSource;
use crate::plan::VersionSpec;

/// A source that writes down the calls a wrapper may drop.
#[derive(Default)]
struct Recorder(Mutex<Vec<String>>);

impl Recorder {
    fn note(&self, call: impl Into<String>) {
        self.0.lock().unwrap().push(call.into());
    }
}

impl Source for Recorder {
    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(()))
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        1
    }

    fn single_partition(&self, _: &GlobalState) -> bool {
        self.note("single_partition");
        true
    }

    fn local_state(&self, _: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }

    fn get_data<'a>(
        &'a self,
        _: &'a mut LocalState,
        _: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async { Ok(None) })
    }

    fn parked(&self, _: &LocalState, parked: bool) {
        self.note(format!("parked {parked}"));
    }

    fn set_turn(&self, _: &mut LocalState, turn: Arc<ScanTurn>, _: ClaimReport) {
        self.note(format!("set_turn {}", turn.is_on()));
    }

    fn unmark_spark_dpp(&self, id: FilterId) {
        self.note(format!("unmark_spark_dpp {}", id.0));
    }
}

#[test]
fn the_drivers_and_the_planners_calls_reach_the_file_scan() {
    let table = build(
        &[
            data("a.parquet", 0, 1, 0, 3),
            positions("d.parquet", 0, 2, &[("a.parquet", 1)], None),
        ],
        false,
    );
    let provider = table
        .env
        .provider(&table.table, &VersionSpec::Current)
        .unwrap();
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let inner = Arc::new(Recorder::default());
    let source = DeleteSource::new(
        Arc::clone(&inner) as Arc<dyn Source>,
        provider.delete_state(&pool).unwrap(),
        None,
    );
    let ctx = standalone_task_context().unwrap();
    let global = source.global_state(&ctx).unwrap();
    let mut local = source.local_state(&ctx, &global).unwrap();

    assert!(source.single_partition(&global));
    source.parked(&local, true);
    source.parked(&local, false);
    let turn = Arc::new(ScanTurn::new());
    turn.set(true);
    let sink = Arc::new(Count::default());
    let of_sink = Sink::global_state(sink.as_ref(), &ctx).unwrap();
    source.set_turn(&mut local, turn, ClaimReport::new(sink, of_sink, 0));
    source.unmark_spark_dpp(FilterId(7));

    assert_eq!(
        *inner.0.lock().unwrap(),
        [
            "single_partition",
            "parked true",
            "parked false",
            "set_turn true",
            "unmark_spark_dpp 7"
        ]
    );
}
