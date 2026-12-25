// SPDX-License-Identifier: Apache-2.0

//! What the coordinator knows about an epoch beside its acks: the late rows dropped so far and
//! the time through which the sources are in the query's output.

use std::collections::BTreeMap;

use crate::propagate::StatefulOpId;

/// Facts of one aligned epoch, for its manifest
/// ([`CoordinatorIo::epoch_facts`](super::io::CoordinatorIo::epoch_facts)).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochFacts {
    /// Late input rows per operator over the query's life, this epoch's among them.
    pub late_rows: BTreeMap<StatefulOpId, u64>,
    /// The data time, in microseconds since the epoch, once this epoch is committed; `None`
    /// while a source's newest position is not known.
    pub data_time_us: Option<i64>,
}
