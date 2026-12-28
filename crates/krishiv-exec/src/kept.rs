// SPDX-License-Identifier: Apache-2.0
//! Work that no [`crate::QueryContext`] counts: what a caller keeps alive while
//! blocking closures it started are still running.

use std::any::Any;
use std::future::Future;
use std::sync::Arc;

tokio::task_local! {
    static KEPT: Kept;
}

/// The caller's registration; whoever holds a clone keeps it alive.
pub type Kept = Arc<dyn Any + Send + Sync>;

/// Runs `work` with `keep` as what [`kept`] answers on this task.
pub async fn keeping<F: Future>(keep: Kept, work: F) -> F::Output {
    KEPT.scope(keep, work).await
}

/// What the current task's [`keeping`] registered, if any. A blocking closure
/// that can change data after its waiter is dropped holds it until it ends.
#[must_use]
pub fn kept() -> Option<Kept> {
    KEPT.try_with(Arc::clone).ok()
}

/// `work`, holding what the calling task keeps: a task the engine spawns
/// (a sink's commit) can outlive the caller that waits for it.
#[must_use]
pub fn inherit(
    work: futures::future::BoxFuture<'static, ()>,
) -> futures::future::BoxFuture<'static, ()> {
    match kept() {
        Some(keep) => Box::pin(keeping(keep, work)),
        None => work,
    }
}
