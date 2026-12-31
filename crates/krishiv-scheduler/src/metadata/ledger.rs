// SPDX-License-Identifier: Apache-2.0
//! [`Ledger`]: what a leader knows to be saved, and what is on its way.

use super::{Batch, BatchId, ClusterState, Effect, Record, Refusal};

/// The leader's view of the log.
///
/// A record is checked before it is saved, against the saved state **and**
/// every record that is not acknowledged yet. So two submits of one id that
/// arrive in the same moment give one record, and a report behind a cancel
/// gives none. For that the ledger keeps the state twice: as it is, and as it
/// will be once everything on its way is saved. What is large and never
/// changes, a query's submit, is shared.
///
/// Actions wait for [`Self::acknowledged`]: only then is [`Self::saved`]
/// what a new leader would find.
#[derive(Debug)]
pub struct Ledger {
    saved: ClusterState,
    ahead: ClusterState,
    in_flight: Option<Batch>,
    waiting: Vec<Record>,
}

impl Ledger {
    /// The ledger of a leader that has read the whole log.
    #[must_use]
    pub fn new(state: ClusterState) -> Self {
        Self {
            ahead: state.clone(),
            saved: state,
            in_flight: None,
            waiting: Vec::new(),
        }
    }

    /// What is saved. Whatever leaves the leader is decided on this.
    #[must_use]
    pub fn saved(&self) -> &ClusterState {
        &self.saved
    }

    /// What will be saved when everything on its way is.
    #[must_use]
    pub fn ahead(&self) -> &ClusterState {
        &self.ahead
    }

    /// Puts `record` in the next batch, if it fits.
    ///
    /// # Errors
    /// The rule that it breaks. Nothing has changed then, and the leader
    /// answers or drops what it wanted to save: these are ordinary races.
    pub fn propose(&mut self, record: Record) -> Result<(), Refusal> {
        self.ahead.apply(&record)?;
        self.waiting.push(record);
        Ok(())
    }

    /// Makes one batch of everything that waits. `None` if nothing does, or
    /// if a batch is in flight: there is at most one.
    pub fn next_batch(&mut self, id: BatchId) -> Option<&Batch> {
        if self.in_flight.is_some() || self.waiting.is_empty() {
            return None;
        }
        let records = std::mem::take(&mut self.waiting);
        Some(self.in_flight.insert(Batch { id, records }))
    }

    /// The batch in flight, to send it again after an unknown answer.
    #[must_use]
    pub fn in_flight(&self) -> Option<&Batch> {
        self.in_flight.as_ref()
    }

    /// The batch in flight is saved. Returns what the leader has to do now.
    ///
    /// # Errors
    /// A record that fitted when it was proposed does not fit now. That is a
    /// bug, and the coordinator has to stop.
    pub fn acknowledged(&mut self) -> Result<Vec<Effect>, Refusal> {
        let mut effects = Vec::new();
        for record in self.in_flight.take().into_iter().flat_map(|b| b.records) {
            effects.extend(self.saved.apply(&record)?);
        }
        Ok(effects)
    }
}
