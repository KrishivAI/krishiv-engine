// SPDX-License-Identifier: Apache-2.0
//! What one reduce task reads from an exchange, and from where: a
//! [`ReadList`] names the winning map outputs, grouped by the place that
//! holds them. A reader never searches for an output or picks an attempt.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;

use super::{Exchange, ExchangeFrame, ExchangeReader};
use crate::error::{Result, internal};
use crate::physical::ExchangeId;

/// The lasting name of a worker node: the same after a restart of its
/// process (the incarnation number tells the processes apart).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub Arc<str>);

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The name of a published exchange object, below the exchange root of the
/// cluster's object store.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName(pub Arc<str>);

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where map outputs are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputLocation {
    /// In the message itself: small outputs, as whole exchange frames one
    /// after the other.
    Inline {
        /// The frames.
        frames: Bytes,
    },
    /// On the disk of the worker that wrote them, which serves them.
    Worker {
        /// The worker.
        node: NodeId,
        /// The process of `node` that wrote them; a later one no longer has
        /// them.
        incarnation: u64,
        /// `host:port` of its node port.
        address: String,
    },
    /// In one object of the object store.
    Object {
        /// The object.
        name: ObjectName,
        /// The bytes of it that hold the list's rows.
        extent: Range<u64>,
    },
}

/// One winning map output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// The map partition.
    pub map: u32,
    /// The stage attempt that wrote it; after a partial rerun the members of
    /// one list differ in it.
    pub stage_attempt: u32,
    /// The task attempt that won. Messages carry 64 bits, the frame header
    /// 32: a writer refuses a larger number, it never cuts it off.
    pub attempt: u64,
    /// The reduce partitions to read of this output, where they are not the
    /// list's (range partitioning: each map has other slices for one task).
    /// Never empty, and never together with the source's
    /// [`slice`](ReadSource::slice).
    pub reduce: Option<Range<u32>>,
}

/// A place between two frames of one reduce partition: before frame
/// `sequence` of map partition `map`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cut {
    /// The map partition.
    pub map: u32,
    /// The frame's sequence number in that map output's reduce partition.
    pub sequence: u32,
}

/// One task's piece of a reduce partition that several tasks share: from one
/// cut up to the next one that belongs to another task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slice {
    /// The first frame read.
    pub from: Cut,
    /// The first frame no longer read; `None` reads to the end.
    pub to: Option<Cut>,
}

/// Everything of a [`ReadList`] that comes from one place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSource {
    /// The place.
    pub at: OutputLocation,
    /// The map outputs to read there, by map partition.
    pub members: Vec<Member>,
    /// The piece of the partition to read; `None` reads all of it.
    pub slice: Option<Slice>,
    /// The rows the reader must find here.
    pub rows: u64,
}

/// All inputs of one reduce task from one exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadList {
    /// The exchange read.
    pub exchange: ExchangeId,
    /// The reduce partitions read.
    pub reduce: Range<u32>,
    /// The places, in reading order.
    pub from: Vec<ReadSource>,
    /// Whether the rows must come in the order of the list: sources, then
    /// members, then reduce partitions, then frames. `false` lets a reader
    /// hand out frames as they arrive. `true` when unsure: a consumer that
    /// numbers rows by their place gives wrong rows otherwise, and no error.
    pub ordered: bool,
}

impl ReadList {
    /// Refuses a list no reader can answer: a member with reduce partitions
    /// of its own in a source with a slice, an empty range, or a slice of
    /// more than one reduce partition.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` naming the exchange and what is wrong.
    pub fn check(&self) -> Result<()> {
        let refuse = |what: &str| {
            Err(internal(format!(
                "the read list of exchange {} {what}",
                self.exchange.0
            )))
        };
        if self.reduce.is_empty() {
            return refuse("has no reduce partition");
        }
        for source in &self.from {
            if source.slice.is_some() && self.reduce.len() != 1 {
                return refuse("slices more than one reduce partition");
            }
            for member in &source.members {
                let Some(own) = &member.reduce else { continue };
                if source.slice.is_some() {
                    return refuse("has a slice and a member with reduce partitions of its own");
                }
                if own.is_empty() {
                    return refuse("has a member with no reduce partition");
                }
            }
        }
        Ok(())
    }
}

/// [`Exchange::read_list`]'s default: one [`Exchange::reader`] after the
/// other, in list order.
pub(super) fn chained<E: Exchange + ?Sized>(
    exchange: &E,
    list: &ReadList,
) -> Result<Box<dyn ExchangeReader>> {
    list.check()?;
    let mut readers = VecDeque::new();
    for source in &list.from {
        if source.slice.is_some() {
            return Err(internal(format!(
                "exchange {} cannot read a slice of a partition",
                list.exchange.0
            )));
        }
        for member in &source.members {
            for reduce in member.reduce.clone().unwrap_or_else(|| list.reduce.clone()) {
                readers.push_back(exchange.reader(
                    list.exchange,
                    member.stage_attempt,
                    member.map,
                    reduce,
                )?);
            }
        }
    }
    Ok(Box::new(Chained { readers }))
}

struct Chained {
    readers: VecDeque<Box<dyn ExchangeReader>>,
}

impl ExchangeReader for Chained {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        Box::pin(async move {
            while let Some(reader) = self.readers.front_mut() {
                match reader.next().await? {
                    ExchangeFrame::End => {
                        self.readers.pop_front();
                    }
                    data @ ExchangeFrame::Data(_) => return Ok(data),
                }
            }
            Ok(ExchangeFrame::End)
        })
    }
}

#[cfg(test)]
mod tests;
