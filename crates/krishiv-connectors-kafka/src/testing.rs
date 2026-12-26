// SPDX-License-Identifier: Apache-2.0
//! Test helpers: the engine's services as a connector gets them, and its errors as the engine shows
//! them.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{ConnectorError, Options, StreamContext};

/// The services of a standalone task.
pub(crate) fn context() -> StreamContext {
    let task = krishiv_exec::testing::standalone_task_context().unwrap();
    krishiv_stream::connector::stream_context(krishiv_exec::connector::context_host(
        Arc::clone(task.query()),
        Arc::clone(task.executor()),
        krishiv_memory::ConsumerHandle::register(
            Arc::clone(task.query().pool()),
            "connector",
            None,
        ),
    ))
}

/// The error a query fails with.
pub(crate) fn engine_error(e: &ConnectorError) -> KrishivError {
    krishiv_exec::connector::krishiv_error("kafka", &Options::new(), e)
}
