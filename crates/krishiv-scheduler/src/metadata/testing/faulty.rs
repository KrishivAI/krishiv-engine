// SPDX-License-Identifier: Apache-2.0
//! [`Faulty`]: a store whose calls and answers can be lost or late.

use std::sync::{Mutex, MutexGuard, PoisonError};

use bytes::Bytes;

use super::Rng;
use crate::metadata::{
    Batch, Index, Leadership, MemberId, MetaStore, StoreError, StoreResult, Term,
};

/// What happens to a call.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    Arrives,
    /// It never arrives.
    Lost,
    /// It is carried out, and the answer is lost.
    AnswerLost,
    /// It is carried out later, or never.
    Late,
}

struct State {
    rng: Rng,
    late: Vec<(Term, Index, Batch)>,
    healed: bool,
}

/// Puts faults between a leader and its store. In each of them the caller
/// gets [`StoreError::Unknown`] and cannot tell which one it was.
pub struct Faulty<S> {
    store: S,
    state: Mutex<State>,
}

impl<S> std::fmt::Debug for Faulty<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Faulty").finish_non_exhaustive()
    }
}

fn unknown<T>() -> StoreResult<T> {
    Err(StoreError::Unknown("no answer".to_owned()))
}

impl<S: MetaStore> Faulty<S> {
    /// Wraps `store`.
    pub fn new(store: S, seed: u64) -> Self {
        Self {
            store,
            state: Mutex::new(State {
                rng: Rng::new(seed),
                late: Vec::new(),
                healed: false,
            }),
        }
    }

    /// The store without the faults.
    pub fn inner(&self) -> &S {
        &self.store
    }

    /// Ends the faults of new calls. Late ones can still arrive.
    pub fn heal(&self) {
        self.lock().healed = true;
    }

    /// Carries out one append that is late, if there is one. Nobody gets its
    /// answer.
    pub async fn deliver_late(&self) {
        let call = {
            let mut state = self.lock();
            if state.late.is_empty() {
                return;
            }
            let count = u32::try_from(state.late.len()).unwrap_or(u32::MAX);
            let which = state.rng.below(count) as usize;
            state.late.swap_remove(which)
        };
        let _nobody_waits = self.store.append(call.0, call.1, &call.2).await;
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn fate(&self, percent: u32) -> Fate {
        let mut state = self.lock();
        if state.healed || !state.rng.chance(percent) {
            return Fate::Arrives;
        }
        match state.rng.below(3) {
            0 => Fate::Lost,
            1 => Fate::AnswerLost,
            _ => Fate::Late,
        }
    }

    fn answers(&self) -> StoreResult<()> {
        match self.fate(5) {
            Fate::Arrives => Ok(()),
            _ => unknown(),
        }
    }
}

impl<S: MetaStore> MetaStore for Faulty<S> {
    async fn campaign(&self, me: MemberId) -> StoreResult<Leadership> {
        match self.fate(20) {
            Fate::Arrives => self.store.campaign(me).await,
            Fate::AnswerLost => {
                self.store.campaign(me).await?;
                unknown()
            }
            Fate::Lost | Fate::Late => unknown(),
        }
    }

    async fn append(&self, term: Term, at: Index, batch: &Batch) -> StoreResult<()> {
        match self.fate(35) {
            Fate::Arrives => self.store.append(term, at, batch).await,
            Fate::AnswerLost => {
                let _lost = self.store.append(term, at, batch).await;
                unknown()
            }
            Fate::Lost => unknown(),
            Fate::Late => {
                self.lock().late.push((term, at, batch.clone()));
                unknown()
            }
        }
    }

    async fn read(&self, from: Index, max_bytes: usize) -> StoreResult<Vec<(Index, Batch)>> {
        self.answers()?;
        self.store.read(from, max_bytes).await
    }

    async fn confirm(&self, term: Term) -> StoreResult<Index> {
        self.answers()?;
        self.store.confirm(term).await
    }

    async fn leader(&self) -> StoreResult<Option<(MemberId, Term)>> {
        self.answers()?;
        self.store.leader().await
    }

    async fn make_snapshot(&self) -> StoreResult<Index> {
        self.answers()?;
        self.store.make_snapshot().await
    }

    async fn snapshot(&self) -> StoreResult<Option<(Index, Bytes)>> {
        self.answers()?;
        self.store.snapshot().await
    }
}
