// SPDX-License-Identifier: Apache-2.0
//! The exchange in front of the sink's tasks: rows go to the task that owns the hash of
//! (table name, salt).
//!
//! It is the engine's stream exchange. [`plan`] gives its keys, and [`Salted`] sits between a source
//! task and the exchange's writer and adds the salt column that the keys name. Names are hashed as
//! spelled: two spellings of one table may meet in two tasks, which costs a file and nothing else.
//!
//! `dynamicDistribution = none` uses neither: the source tasks write to the sink themselves.

use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::Schema;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_exec::physical::{PhysNode, StreamExchangePlan};
use krishiv_stream::task::FrameOutput;
use krishiv_types::batch::Batch;
use krishiv_types::stream::EdgeId;

use super::route::Router;
use super::spread::{Salter, Spread, salted};

/// The exchange of `input`, whose columns are `schema` and whose table names are in column `name`.
///
/// Its rows must pass [`Salted`] on their way in: the plan's schema has the salt as last column.
pub(crate) fn plan(
    edge: EdgeId,
    input: PhysNode,
    schema: &Schema,
    name: usize,
) -> Result<StreamExchangePlan, KrishivError> {
    let salt = schema.fields().len();
    if name >= salt {
        return Err(InternalError {
            message: format!("dynamic sink, exchange: no column {name} in the input"),
        }
        .into());
    }
    Ok(StreamExchangePlan {
        edge,
        input: Box::new(input),
        keys: vec![name, salt],
        schema: salted(schema),
    })
}

/// The newest [`Spread`], from the half of the sink that commits to the tasks that send rows.
///
/// It is shared inside one process. A stale or empty spread is never wrong, only slower: the salts
/// of an epoch may differ between two runs of it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Spreads(Arc<Mutex<Arc<Spread>>>);

impl Spreads {
    /// The spread for the epochs that start from now on.
    pub(crate) fn put(&self, spread: Spread) {
        let mut newest = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // The same spread keeps its `Arc`, so the salters keep their turns and names.
        if **newest != spread {
            *newest = Arc::new(spread);
        }
    }

    fn newest(&self) -> Arc<Spread> {
        Arc::clone(&self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// The output of a source task: adds the salt to its rows and hands every frame to `output`.
#[derive(Debug)]
pub(crate) struct Salted<O> {
    output: O,
    router: Arc<Router>,
    spreads: Spreads,
    /// The spread `salter` was made from.
    current: Arc<Spread>,
    salter: Salter,
    producer: u32,
    /// The column of the table names.
    name: usize,
}

impl<O: FrameOutput> Salted<O> {
    /// The output of source task `producer`.
    pub(crate) fn new(
        output: O,
        router: Arc<Router>,
        spreads: Spreads,
        producer: u32,
        name: usize,
    ) -> Self {
        let current = spreads.newest();
        let salter = Salter::new(Arc::clone(&router), Arc::clone(&current), producer);
        Self {
            output,
            router,
            spreads,
            current,
            salter,
            producer,
            name,
        }
    }

    /// Takes the newest spread, if it is another one.
    fn start_epoch(&mut self) {
        let newest = self.spreads.newest();
        if !Arc::ptr_eq(&newest, &self.current) {
            let router = Arc::clone(&self.router);
            self.salter = Salter::new(router, Arc::clone(&newest), self.producer);
            self.current = newest;
        }
    }

    fn salt(&mut self, batch: &Batch) -> Result<Batch, KrishivError> {
        let data = self.salter.append(batch.data(), self.name)?;
        Ok(Batch::with_weights(data, batch.weights().clone())?.with_split(batch.split()))
    }
}

impl<O: FrameOutput> FrameOutput for Salted<O> {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let frame = match frame {
                StreamFrame::Data(batch) => StreamFrame::Data(self.salt(&batch)?),
                StreamFrame::EpochStart(context) => {
                    self.start_epoch();
                    StreamFrame::EpochStart(context)
                }
                other => other,
            };
            self.output.send(frame).await
        })
    }
}

#[cfg(test)]
mod tests;
