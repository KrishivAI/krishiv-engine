// SPDX-License-Identifier: Apache-2.0
//! The active protocol version of a cluster: what it stands for, when it may
//! rise, and who may join.

use krishiv_common::error::{
    KrishivError, KrishivFinalizeRefused, KrishivProtocolVersionUnsupported,
};
use krishiv_types::stream::QueryId;

use super::{Record, Supported};

/// The versions of the other formats that a protocol version stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Formats {
    /// The exchange's batch frames.
    pub batch_frame: u32,
    /// The stream channel's frames.
    pub stream_frame: u32,
    /// The epoch of plans.
    pub plan_epoch: u32,
}

/// What `protocol` stands for; `None` for a version of another release.
#[must_use]
pub const fn formats_of(protocol: u32) -> Option<Formats> {
    match protocol {
        1 | 2 => Some(Formats {
            batch_frame: 1,
            stream_frame: 1,
            plan_epoch: 1,
        }),
        _ => None,
    }
}

/// A node of the cluster, whatever its role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// Its name.
    pub name: String,
    /// The protocol versions that it reads.
    pub reads: Supported,
    /// Whether it answers. A node that does not still counts, until an
    /// operator removes it.
    pub reachable: bool,
}

fn unsupported(node: &str, found: u32, reads: Supported, hint: String) -> KrishivError {
    KrishivProtocolVersionUnsupported {
        node: node.to_owned(),
        found: found.to_string(),
        min: reads.min.to_string(),
        max: reads.max.to_string(),
        hint,
    }
    .into()
}

/// The record that makes `target` the active version. `members` is every node:
/// leader, standbys, workers and compactors. `None` when `target` is already
/// active: asking twice is no error, and a second record would damage the log,
/// where the version has to rise.
///
/// # Errors
/// `KRISHIV_PROTOCOL_VERSION_UNSUPPORTED` when `target` is neither `active`
/// nor the next version. `KRISHIV_FINALIZE_REFUSED` with every node that does
/// not read `target`.
pub fn finalise(
    active: u32,
    target: u32,
    members: &[Member],
) -> Result<Option<Record>, KrishivError> {
    let next = active.saturating_add(1);
    if active == 0 || (target != active && target != next) {
        let reads = Supported {
            min: active,
            max: next,
        };
        let hint = format!(
            "The active version is {active}. It rises one step at a time and never goes down."
        );
        return Err(unsupported("cluster", target, reads, hint));
    }
    if target == active {
        return Ok(None);
    }
    let behind: Vec<&Member> = members.iter().filter(|m| m.reads.max < target).collect();
    if !behind.is_empty() {
        let list = |field: fn(&Member) -> String| {
            let fields: Vec<String> = behind.iter().map(|m| field(m)).collect();
            fields.join(", ")
        };
        return Err(KrishivFinalizeRefused {
            node: list(|m| m.name.clone()),
            max: list(|m| m.reads.max.to_string()),
            target: target.to_string(),
            reachable: list(|m| m.reachable.to_string()),
        }
        .into());
    }
    Ok(Some(Record::ClusterVersion { protocol: target }))
}

/// The oldest versions that a cluster still uses besides the active one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct InUse {
    /// The running query with the lowest version, and that version.
    pub query: Option<(QueryId, u32)>,
    /// The lowest version of a stored record. Only a coordinator reads those.
    pub record: Option<u32>,
}

/// Whether a node that reads `reads` may join a cluster whose active version
/// is `active`.
///
/// Version 1 is a log of release 0.4, whose single coordinator has no other
/// nodes: nobody joins before the operator finalises.
///
/// # Errors
/// `KRISHIV_PROTOCOL_VERSION_UNSUPPORTED` with the way out.
pub fn check_join(
    node: &str,
    reads: Supported,
    active: u32,
    in_use: InUse,
) -> Result<(), KrishivError> {
    if active < reads.min || active == 1 {
        let hint = format!("The active version is {active}: run finalise first.");
        return Err(unsupported(node, active, reads, hint));
    }
    if active > reads.max {
        let hint = format!("The active version is {active}: upgrade the node.");
        return Err(unsupported(node, active, reads, hint));
    }
    if let Some((query, version)) = in_use.query
        && version < reads.min
    {
        let hint = format!("Wait: query {query} still runs on version {version}.");
        return Err(unsupported(node, version, reads, hint));
    }
    if let Some(version) = in_use.record
        && version < reads.min
    {
        let hint = format!("The log still has records of version {version}: run a snapshot.");
        return Err(unsupported(node, version, reads, hint));
    }
    Ok(())
}
