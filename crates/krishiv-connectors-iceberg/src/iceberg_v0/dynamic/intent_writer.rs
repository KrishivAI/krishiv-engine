// SPDX-License-Identifier: Apache-2.0
//! Writes the intents of tables that commit at the same time as few records.
//!
//! An intent is written after the walk over its table, so the tables of a group are not ready
//! together. While one record is being written, the tables that become ready wait and then share
//! the next one. A single table never waits for others to come.

use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::oneshot::{self, error::TryRecvError};

use super::intent::{IntentId, MAX_TABLES, TableIntent};
use super::records::{Records, RecordsError};

/// Where the records go.
pub(crate) trait IntentStore: Sync {
    /// Creates a record of up to [`MAX_TABLES`] tables, under `n` or the next free number.
    fn create(
        &self,
        group: u64,
        generation: u64,
        n: u64,
        tables: Vec<TableIntent>,
    ) -> impl Future<Output = Result<IntentId, RecordsError>> + Send;
}

impl IntentStore for Records {
    async fn create(
        &self,
        group: u64,
        generation: u64,
        n: u64,
        tables: Vec<TableIntent>,
    ) -> Result<IntentId, RecordsError> {
        self.write_intent(group, generation, n, tables).await
    }
}

/// All tables of a record share its error.
type Written = Result<IntentId, Arc<RecordsError>>;

struct Waiting {
    group: u64,
    table: TableIntent,
    done: oneshot::Sender<Written>,
}

/// The intents that one coordinator writes.
pub(crate) struct IntentWriter<S> {
    store: S,
    generation: u64,
    waiting: Mutex<Vec<Waiting>>,
    /// The next number. It grows over all groups, so a table's later intent has the higher id.
    /// Locked while a record is written.
    next: tokio::sync::Mutex<u64>,
}

impl<S: IntentStore> IntentWriter<S> {
    /// The writer of a new generation.
    pub(crate) fn new(store: S, generation: u64) -> Self {
        Self {
            store,
            generation,
            waiting: Mutex::default(),
            next: tokio::sync::Mutex::new(0),
        }
    }

    /// Makes the next numbers higher than `n`, which another task used.
    pub(crate) async fn above(&self, n: u64) {
        let mut next = self.next.lock().await;
        *next = (*next).max(n.saturating_add(1));
    }

    /// Writes a table's intent for `group`. No request to commit may leave before this returned.
    ///
    /// When the caller is dropped, the record may still be written. That is harmless: it is true
    /// on its own, and a later intent of the table has a higher number.
    pub(crate) async fn write(&self, group: u64, table: TableIntent) -> Written {
        loop {
            let (done, mut written) = oneshot::channel();
            self.waiting().push(Waiting {
                group,
                table: table.clone(),
                done,
            });
            let mut next = self.next.lock().await;
            loop {
                match written.try_recv() {
                    Ok(written) => return written,
                    // The caller that wrote the record was dropped.
                    Err(TryRecvError::Closed) => break,
                    Err(TryRecvError::Empty) => self.write_next(group, &mut next).await,
                }
            }
        }
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, Vec<Waiting>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Writes one record with the tables of `group` that wait longest.
    async fn write_next(&self, group: u64, next: &mut u64) {
        let mut tables = Vec::new();
        let mut callers = Vec::new();
        {
            let mut waiting = self.waiting();
            // Without the callers that were dropped.
            waiting.retain(|w| !w.done.is_closed());
            let taken = waiting
                .extract_if(.., |w| w.group == group)
                .take(MAX_TABLES);
            for Waiting { table, done, .. } in taken {
                tables.push(table);
                callers.push(done);
            }
        }
        // Counted before the request: if this is dropped, the number may be taken.
        let n = *next;
        *next = n.saturating_add(1);
        let written = self.store.create(group, self.generation, n, tables).await;
        if let Ok(id) = &written {
            *next = id.n.saturating_add(1);
        }
        let written = written.map_err(Arc::new);
        for caller in callers {
            // A caller that is gone needs no answer.
            let _gone = caller.send(written.clone());
        }
    }
}

#[cfg(test)]
mod tests;
