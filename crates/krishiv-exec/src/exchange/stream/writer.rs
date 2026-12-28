// SPDX-License-Identifier: Apache-2.0
//! [`StreamExchangeWriter`]: the sending side of a
//! [`PhysNode::StreamExchange`](crate::physical::PhysNode::StreamExchange)
//! in one task (0.4 S1). It holds one [`StreamSender`] per task of the next
//! stage, from any [`StreamChannel`] (the local one or krishiv-shuffle's
//! remote one). `Data` is split by key group ([`route`]) and each part goes
//! to its owner; control frames (`EpochStart`, `Barrier`, `Watermark`,
//! `End`) go to every task, in task order, so each receiving task sees the
//! epoch's barrier after the rows this task sent it for that epoch.

use super::{StreamChannel, StreamFrame, StreamSender, route};
use crate::error::{Result, internal};
use crate::physical::{HashScheme, StreamExchangePlan};

/// The senders of one task's stream exchange (see the module docs).
pub struct StreamExchangeWriter {
    keys: Vec<usize>,
    scheme: HashScheme,
    senders: Vec<Box<dyn StreamSender>>,
}

impl std::fmt::Debug for StreamExchangeWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamExchangeWriter")
            .field("keys", &self.keys)
            .field("scheme", &self.scheme)
            .field("tasks", &self.senders.len())
            .finish()
    }
}

impl StreamExchangeWriter {
    /// The writer of task `from` of `plan`'s stage into the `tasks` tasks of
    /// the next stage, with a sender to each over `channel`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for zero tasks; the channel's error for a sender it
    /// cannot build.
    pub fn open(
        channel: &dyn StreamChannel,
        plan: &StreamExchangePlan,
        from: u32,
        tasks: u32,
    ) -> Result<Self> {
        if tasks == 0 {
            return Err(internal(format!(
                "stream exchange on edge {}: no task to send to",
                plan.edge.0
            )));
        }
        let senders = (0..tasks)
            .map(|to| channel.sender(plan.edge, from, to, std::sync::Arc::clone(&plan.schema)))
            .collect::<Result<_>>()?;
        Ok(Self {
            keys: plan.keys.clone(),
            scheme: plan.scheme(),
            senders,
        })
    }

    /// Sends `frame`: rows to the owners of their key groups, a control
    /// frame to every task.
    ///
    /// # Errors
    /// A routing error ([`route`]) or the first sender's error.
    pub async fn send(&mut self, frame: StreamFrame) -> Result<()> {
        match frame {
            StreamFrame::Data(batch) => {
                let tasks = u32::try_from(self.senders.len())
                    .map_err(|_| internal("stream exchange: task count above u32".to_owned()))?;
                for (to, rows) in route(&batch, &self.keys, self.scheme, tasks)? {
                    let sender = self
                        .senders
                        .get_mut(to as usize)
                        .ok_or_else(|| internal(format!("stream routing: task {to} of {tasks}")))?;
                    sender.send(StreamFrame::Data(rows)).await?;
                }
            }
            control => {
                for sender in &mut self.senders {
                    sender.send(control.clone()).await?;
                }
            }
        }
        Ok(())
    }
}
