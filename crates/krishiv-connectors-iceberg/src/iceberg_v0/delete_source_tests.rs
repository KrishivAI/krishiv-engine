// SPDX-License-Identifier: Apache-2.0
//! [`DeleteSource`] is the scan's source for its pipeline, so every call the driver and the planner
//! make of a source reaches the file scan inside it. A call left to the trait's default is silent:
//! an ordered result's drivers then wait for each other without end.

use std::sync::Arc;

use krishiv_exec::Source;
use krishiv_exec::testing::CallRecorder;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::delete_tests::{build, data, positions};
use super::lazy::DeleteSource;
use crate::plan::VersionSpec;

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
    let inner = CallRecorder::new();
    let source = DeleteSource::new(
        Arc::clone(&inner) as Arc<dyn Source>,
        provider.delete_state(&pool).unwrap(),
        None,
    );
    assert_eq!(inner.through(&source).unwrap(), CallRecorder::ALL);
}
