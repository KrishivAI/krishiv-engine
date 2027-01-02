// SPDX-License-Identifier: Apache-2.0
//! The scan limit of a streaming query over a table: what the scans of one micro-batch may read
//! together. A streaming query has no end, so a limit over its whole life would stop every query
//! sooner or later; each micro-batch is held to the limit one batch query is.

use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use krishiv_common::error::KrishivError;
use krishiv_exec::QueryContext;
use krishiv_io::ReadBudget;

use crate::Session;
use crate::admission::QueryRequest;
use crate::cancel::{scan_limit_error, scan_limit_of};

/// The scans of a query, charged to the micro-batch they run in.
#[derive(Debug)]
pub(super) struct BatchScans {
    /// The limit in bytes and the setting it comes from; `None` counts nothing.
    limit: Option<(u64, &'static str)>,
    /// The query's id, for the error; known once its checkpoint is read.
    id: Arc<OnceLock<String>>,
    batch: Mutex<Option<Batch>>,
}

/// One micro-batch: its budget, and the scans that end when it is used up.
#[derive(Debug, Clone)]
struct Batch {
    budget: Arc<ReadBudget>,
    scans: Arc<Mutex<Vec<Weak<QueryContext>>>>,
}

impl BatchScans {
    /// The scans of a query `session` starts now: held to the smaller of
    /// `krishiv.query.maxScanBytes` and the `perQueryScanLimit` of the resource group its write
    /// would run in. Both are read once; a later change holds from the query's next start.
    pub(super) fn of(session: &Session) -> Arc<Self> {
        let request = QueryRequest {
            principal: Arc::clone(&session.state.principal),
            tags: session.effective_tags(),
            class: krishiv_exec::WorkloadClass::Interactive,
            source: session.state.activity.client_type(),
            statement_class: Some(krishiv_sql::StatementClass::Write),
            estimate: None,
        };
        let group = session.state.admission.scan_limit_of(&request);
        Self::new(scan_limit_of(&session.state.conf.effective(), group))
    }

    fn new(limit: Option<(u64, &'static str)>) -> Arc<Self> {
        Arc::new(Self {
            limit,
            id: Arc::default(),
            batch: Mutex::new(None),
        })
    }

    /// Names the query in the error of a batch past the limit.
    pub(super) fn name(&self, id: &str) {
        // A query is started once, so nothing was set before.
        let _ = self.id.set(id.to_owned());
    }

    /// The scans from here on belong to the next micro-batch, with nothing read yet.
    pub(super) fn begin_batch(&self) {
        *self.batch.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Charges what `scan` reads to the current micro-batch. Called before the scan runs.
    pub(super) fn watch(&self, scan: &Arc<QueryContext>) {
        let Some((limit, setting)) = self.limit else {
            return;
        };
        let batch = self
            .batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| self.batch_of(limit, setting))
            .clone();
        scan.set_read_budget(Arc::clone(&batch.budget));
        {
            let mut scans = batch.scans.lock().unwrap_or_else(PoisonError::into_inner);
            scans.retain(|scan| scan.strong_count() > 0);
            scans.push(Arc::downgrade(scan));
        }
        // After the scan is listed: a limit passed meanwhile either found it there or is seen here.
        if batch.budget.is_exceeded() {
            scan.cancel_with(error(&self.id, batch.budget.used(), limit, setting));
        }
    }

    fn batch_of(&self, limit: u64, setting: &'static str) -> Batch {
        let scans: Arc<Mutex<Vec<Weak<QueryContext>>>> = Arc::default();
        let (live, id) = (Arc::clone(&scans), Arc::clone(&self.id));
        let budget = ReadBudget::new(
            limit,
            Box::new(move |read| {
                let live =
                    std::mem::take(&mut *live.lock().unwrap_or_else(PoisonError::into_inner));
                for scan in live.iter().filter_map(Weak::upgrade) {
                    scan.cancel_with(error(&id, read, limit, setting));
                }
            }),
        );
        Batch { budget, scans }
    }
}

fn error(id: &OnceLock<String>, read: u64, limit: u64, setting: &str) -> KrishivError {
    scan_limit_error(id.get().map_or("", String::as_str), read, limit, setting)
}

#[cfg(test)]
mod tests {
    use krishiv_exec::{ExecConfig, QueryId, WorkloadClass};
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

    use super::*;

    fn scan(root: &Arc<TreePool>) -> Arc<QueryContext> {
        QueryContext::new(
            QueryId(1),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            root.child("scan", None),
        )
    }

    fn read(scan: &QueryContext, bytes: u64) {
        scan.read_budget().unwrap().charge(bytes);
    }

    #[test]
    fn the_scans_of_one_batch_share_the_limit_and_the_next_batch_starts_at_zero() {
        let root = TreePool::new(&MemoryConfig::default());
        let scans = BatchScans::new(Some((100, "perQueryScanLimit")));
        scans.name("the-query");
        for _ in 0..3 {
            scans.begin_batch();
            let (a, b) = (scan(&root), scan(&root));
            scans.watch(&a);
            scans.watch(&b);
            read(&a, 60);
            read(&b, 40);
            assert!(!a.is_cancelled() && !b.is_cancelled());
        }
        scans.begin_batch();
        let (a, b) = (scan(&root), scan(&root));
        scans.watch(&a);
        scans.watch(&b);
        read(&a, 60);
        read(&b, 41);
        assert!(a.is_cancelled() && b.is_cancelled());
        // One that starts after the limit was passed reads nothing either.
        let late = scan(&root);
        scans.watch(&late);
        assert!(late.is_cancelled());
        let said = error(&scans.id, 101, 100, "perQueryScanLimit").to_string();
        assert!(said.contains("the-query") && said.contains("101"), "{said}");
    }

    #[test]
    fn without_a_limit_no_scan_is_counted() {
        let root = TreePool::new(&MemoryConfig::default());
        let scans = BatchScans::new(None);
        let a = scan(&root);
        scans.watch(&a);
        assert!(a.read_budget().is_none());
    }
}
