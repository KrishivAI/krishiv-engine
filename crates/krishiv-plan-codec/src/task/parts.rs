// SPDX-License-Identifier: Apache-2.0
//! What several messages share: ids, digests, places, and the counts that
//! are checked before a body is read.

use std::collections::BTreeSet;

use krishiv_types::stream::QueryId;

use super::{TaskError, proto};

/// A SHA-256 digest.
pub type Digest = [u8; 32];

pub(super) fn narrow(value: u64, what: &str) -> Result<usize, TaskError> {
    usize::try_from(value).map_err(|_| TaskError::corrupt(format!("{what} is {value}")))
}

pub(super) fn write_query(query: QueryId) -> Vec<u8> {
    query.0.to_be_bytes().to_vec()
}

pub(super) fn read_query(bytes: &[u8]) -> Result<QueryId, TaskError> {
    let bytes: [u8; 16] = bytes
        .try_into()
        .map_err(|_| TaskError::corrupt("the query id is not 16 bytes long"))?;
    match u128::from_be_bytes(bytes) {
        0 => Err(TaskError::corrupt("the query id is zero")),
        id => Ok(QueryId(id)),
    }
}

pub(super) fn read_digest(bytes: &[u8], what: &str) -> Result<Digest, TaskError> {
    bytes
        .try_into()
        .map_err(|_| TaskError::corrupt(format!("the digest of {what} is not 32 bytes long")))
}

/// Refuses an id that is in the list twice.
pub(super) fn unique<T: Ord + std::fmt::Display>(
    ids: impl IntoIterator<Item = T>,
    what: &str,
) -> Result<(), TaskError> {
    let mut seen = BTreeSet::new();
    for id in ids {
        if seen.contains(&id) {
            return Err(TaskError::corrupt(format!("{what} {id} is there twice")));
        }
        seen.insert(id);
    }
    Ok(())
}

pub(super) fn some<T>(value: Option<T>, what: &str) -> Result<T, TaskError> {
    value.ok_or_else(|| TaskError::corrupt(format!("{what} is absent")))
}

pub(super) fn require(holds: bool, problem: &str) -> Result<(), TaskError> {
    if holds {
        Ok(())
    } else {
        Err(TaskError::corrupt(problem))
    }
}

/// A worker that holds an output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerPlace {
    /// The node.
    pub node_id: u64,
    /// Which life of the node: it changes when the process starts again.
    pub incarnation: u64,
    /// Where it listens.
    pub address: String,
}

impl WorkerPlace {
    pub(super) fn write(&self) -> proto::WorkerPlace {
        proto::WorkerPlace {
            node_id: self.node_id,
            incarnation: self.incarnation,
            address: self.address.clone(),
        }
    }

    pub(super) fn read(place: proto::WorkerPlace) -> Self {
        Self {
            node_id: place.node_id,
            incarnation: place.incarnation,
            address: place.address,
        }
    }

    pub(super) fn check(place: &proto::WorkerPlace) -> Result<(), TaskError> {
        require(place.node_id != 0, "the node id of a worker is 0")?;
        require(!place.address.is_empty(), "a worker has no address")
    }
}

/// The output of one map task. The stage attempt is per map: after a partial
/// rerun, one input has maps of several attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputMember {
    /// The map task.
    pub map: u32,
    /// The attempt of its stage.
    pub stage_attempt: u32,
    /// The attempt of the task.
    pub attempt: u64,
}

pub(super) fn write_members(members: &[OutputMember]) -> Vec<proto::Member> {
    members
        .iter()
        .map(|m| proto::Member {
            map: m.map,
            stage_attempt: m.stage_attempt,
            attempt: m.attempt,
        })
        .collect()
}

pub(super) fn read_members(members: Vec<proto::Member>) -> Vec<OutputMember> {
    members
        .into_iter()
        .map(|m| OutputMember {
            map: m.map,
            stage_attempt: m.stage_attempt,
            attempt: m.attempt,
        })
        .collect()
}

pub(super) fn check_members(members: &[proto::Member]) -> Result<(), TaskError> {
    require(!members.is_empty(), "an output has no map task")?;
    unique(members.iter().map(|m| m.map), "the map task")
}

/// How often a repeated message may be in a body: where it is (the field
/// numbers from the body down), the limit, and its name.
type Count = (&'static [u32], usize, &'static str);

/// The most tasks of a message.
pub const MAX_TASKS: usize = 100_000;
/// The most file splits of a message.
pub const MAX_SPLITS: usize = 1_000_000;
const MAX_ENTRIES: usize = 4_000_000;
const MAX_FEW: usize = 10_000;

const ERROR_COUNTS: [Count; 4] = [
    (&[2], MAX_FEW, "parameters"),
    (&[10], MAX_FEW, "contexts"),
    (&[11], MAX_FEW, "causes"),
    (&[11, 2], MAX_FEW, "parameters of causes"),
];

fn counts_of(kind: u32) -> &'static [Count] {
    use super::kind;
    match kind {
        kind::HELLO => &[(&[7], MAX_FEW, "plan features")],
        kind::HELLO_REPLY => &[
            (&[2, 2], MAX_FEW, "parameters"),
            (&[2, 10], MAX_FEW, "contexts"),
            (&[2, 11], MAX_FEW, "causes"),
            (&[2, 11, 2], MAX_FEW, "parameters of causes"),
        ],
        kind::ERROR => &ERROR_COUNTS,
        kind::RUN_STAGE => &[
            (&[7, 1], MAX_TASKS, "functions"),
            (&[7, 2, 2], MAX_TASKS, "artifacts"),
            (&[7, 3], MAX_TASKS, "settings of the Python runner"),
            (&[9], MAX_TASKS, "filters"),
        ],
        kind::RUN_TASKS => &[
            (&[4], MAX_TASKS, "tasks"),
            (&[4, 6], MAX_SPLITS, "inputs"),
            (&[4, 6, 6], MAX_ENTRIES, "extents"),
            (&[4, 6, 8], MAX_ENTRIES, "map ranges"),
            (&[4, 9], MAX_SPLITS, "scans"),
            (&[4, 9, 2], MAX_SPLITS, "files"),
            (&[4, 9, 3], MAX_SPLITS, "scan partitions"),
            (&[4, 9, 3, 2], MAX_SPLITS, "splits"),
            (&[4, 10], MAX_SPLITS, "filters"),
            (&[4, 11], MAX_SPLITS, "build bitmaps"),
            (&[4, 13], MAX_SPLITS, "connector scans of tasks"),
            (&[4, 13, 2], MAX_SPLITS, "connector splits"),
            (&[5], MAX_TASKS, "cache fills"),
            (&[6], MAX_TASKS, "connector scans"),
            (&[7], MAX_TASKS, "Python scans"),
        ],
        kind::TASK_REPORTS => &[
            (&[1], MAX_TASKS, "reports"),
            (&[1, 2, 2], MAX_SPLITS, "filters"),
            (&[1, 2, 3], MAX_SPLITS, "build bitmaps"),
            (&[1, 2, 4, 5], MAX_ENTRIES, "output members"),
            (&[1, 2, 4, 6], MAX_ENTRIES, "output partitions"),
            (&[1, 2, 6], MAX_SPLITS, "observed metrics"),
            (&[1, 3, 2], MAX_SPLITS, "parameters"),
            (&[1, 3, 10], MAX_SPLITS, "contexts"),
            (&[1, 3, 11], MAX_SPLITS, "causes"),
            (&[1, 3, 11, 2], MAX_SPLITS, "parameters of causes"),
        ],
        kind::CANCEL_TASKS => &[(&[2, 2, 1], MAX_SPLITS, "attempts")],
        kind::STAGE_INPUTS => &[
            (&[6], MAX_SPLITS, "locations"),
            (&[6, 4], MAX_ENTRIES, "output members"),
        ],
        kind::REPORTS_ACK => &[(&[1], MAX_TASKS, "answers")],
        _ => &[],
    }
}

/// Checks the counts of a body before a byte of it becomes a value: an empty
/// message is two bytes on the wire and some hundred in memory.
pub(super) fn check_counts(kind: u32, body: &[u8]) -> Result<(), TaskError> {
    for (path, limit, what) in counts_of(kind) {
        let mut left = *limit;
        if !count(body, path, &mut left)? {
            return Err(TaskError::corrupt(format!(
                "the message has more than {limit} {what}"
            )));
        }
    }
    Ok(())
}

/// Takes one from `left` for each field at `path`; `false` when there are
/// more. The depth is that of `path`.
fn count(mut bytes: &[u8], path: &[u32], left: &mut usize) -> Result<bool, TaskError> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(true);
    };
    while !bytes.is_empty() {
        let key = varint(&mut bytes)?;
        let length = match key & 7 {
            0 => {
                varint(&mut bytes)?;
                continue;
            }
            1 => 8,
            2 => varint(&mut bytes)?,
            5 => 4,
            _ => return Err(TaskError::corrupt("the body has a field without a type")),
        };
        let field = usize::try_from(length)
            .ok()
            .and_then(|length| bytes.split_at_checked(length));
        let Some((value, after)) = field else {
            return Err(TaskError::corrupt("the body ends inside a field"));
        };
        bytes = after;
        if key & 7 != 2 || key >> 3 != u64::from(*first) {
            continue;
        }
        if rest.is_empty() {
            match left.checked_sub(1) {
                Some(n) => *left = n,
                None => return Ok(false),
            }
        } else if !count(value, rest, left)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn varint(bytes: &mut &[u8]) -> Result<u64, TaskError> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let Some((byte, after)) = bytes.split_first() else {
            return Err(TaskError::corrupt("the body ends inside a number"));
        };
        *bytes = after;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(TaskError::corrupt(
        "the body has a number of more than 64 bits",
    ))
}
