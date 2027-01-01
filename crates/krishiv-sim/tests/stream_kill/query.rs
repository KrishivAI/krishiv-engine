// SPDX-License-Identifier: Apache-2.0
//! The query under test, a running count or a stream-stream join over a numbered source, and what it must output.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use bytes::Bytes;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, KeyRef, StateHandle, StateSlot, ValueSchemaId};
use krishiv_stream::plan_check::{OperatorDescriptor, OperatorKind};
use krishiv_stream::state_layout::StatePlace;
use krishiv_types::stream::EpochId;
use krishiv_types::{DataType, StructField};

/// The rows of one epoch.
pub(crate) const ROWS: u64 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The count of each key, one output row per key an epoch changes.
    Count,
    /// Every pair of an even and an odd row with the same key.
    Join,
}

fn key_of_row(i: u64) -> u64 {
    i * 7 % 37
}

fn group_of(key: u64) -> u32 {
    u32::try_from(key * 7919 % 4096).unwrap()
}

/// The output of each epoch, computed from the source rows alone.
pub(crate) fn expected_sink(kind: Kind, until: u64) -> BTreeMap<u64, Vec<String>> {
    let mut counts = BTreeMap::<u64, u64>::new();
    let mut seen = Vec::<u64>::new();
    let epoch_output = |epoch| {
        let rows = epoch * ROWS..(epoch + 1) * ROWS;
        let mut out = Vec::new();
        match kind {
            Kind::Count => {
                for i in rows.clone() {
                    *counts.entry(key_of_row(i)).or_default() += 1;
                }
                let changed: BTreeSet<u64> = rows.map(key_of_row).collect();
                out.extend(changed.iter().map(|k| format!("k{k}={}", counts[k])));
            }
            Kind::Join => {
                for i in rows {
                    for &j in &seen {
                        if key_of_row(i) == key_of_row(j) && i % 2 != j % 2 {
                            let (l, r) = if i % 2 == 0 { (i, j) } else { (j, i) };
                            out.push(format!("{l}x{r}"));
                        }
                    }
                    seen.push(i);
                }
            }
        }
        out.sort();
        (epoch, out)
    };
    (0..=until).map(epoch_output).collect()
}

pub(crate) fn operator(kind: Kind) -> OperatorDescriptor {
    let mut operator = OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        vec![StructField::new("k", DataType::String, true)],
        vec![StructField::new("count", DataType::Long, false)],
    )
    .with_lineage(7);
    if kind == Kind::Join {
        let schemas = operator
            .states
            .remove(OperatorDescriptor::DEFAULT_STATE)
            .unwrap();
        operator.kind = OperatorKind::SymmetricHashJoin;
        operator.states.insert("left".into(), schemas.clone());
        operator.states.insert("right".into(), schemas);
    }
    operator
}

/// Where the states of [`operator`] are: a first start gives them slots in the order of their names.
pub(crate) fn places(kind: Kind) -> BTreeMap<String, StatePlace> {
    let place = |slot| StatePlace {
        slot: StateSlot(slot),
        value_schema: ValueSchemaId(0),
    };
    let names = operator(kind).states.into_keys();
    names.zip((0..).map(place)).collect()
}

/// The values epoch `at` has under `keys`, which are sorted.
async fn load(
    handle: &mut Box<dyn StateHandle>,
    keys: &[KeyRef<'_>],
    at: Option<EpochId>,
) -> Vec<Vec<u64>> {
    let Some(at) = at else {
        return vec![Vec::new(); keys.len()];
    };
    let numbers = |v: Bytes| {
        let text = std::str::from_utf8(&v).unwrap();
        text.split(',').map(|n| n.parse().unwrap()).collect()
    };
    let read = handle.multi_get(keys, at).await.unwrap();
    read.into_iter()
        .map(|value| value.map_or_else(Vec::new, numbers))
        .collect()
}

/// One partition's epoch: reads what the last commit holds, writes the new values, flushes them and returns the
/// output. `slots` are those of the operator's states, in the order of their names.
pub(crate) async fn apply(
    kind: Kind,
    handle: &mut Box<dyn StateHandle>,
    slots: &[StateSlot],
    groups: Range<u32>,
    at: Option<EpochId>,
    rows: Range<u64>,
) -> Vec<String> {
    let mut keys = BTreeMap::new();
    for i in rows {
        let key = key_of_row(i);
        let group = group_of(key);
        if groups.contains(&group) {
            let group = KeyGroup::new(group).unwrap();
            let entry = keys.entry((group, key.to_be_bytes()));
            let entry = entry.or_insert_with(|| (key, Vec::new()));
            entry.1.push(i);
        }
    }
    let encoded = |slot: StateSlot| {
        let keys = keys.iter();
        keys.map(move |((group, key), _)| encode_key(*group, slot, key))
            .collect::<Vec<_>>()
    };
    let mut values = Vec::new();
    for slot in slots {
        let keys = encoded(*slot);
        let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
        values.push(load(handle, &refs, at).await);
    }
    let mut out = Vec::new();
    for (n, (key, rows)) in keys.values().enumerate() {
        match kind {
            Kind::Count => {
                let count = values[0][n].first().copied().unwrap_or(0) + rows.len() as u64;
                values[0][n] = vec![count];
                out.push(format!("k{key}={count}"));
            }
            Kind::Join => {
                for &i in rows {
                    let own = usize::from(i % 2 == 1);
                    out.extend(values[1 - own][n].iter().map(|&j| {
                        let (l, r) = if own == 0 { (i, j) } else { (j, i) };
                        format!("{l}x{r}")
                    }));
                    values[own][n].push(i);
                }
            }
        }
    }
    for (slot, values) in slots.iter().zip(&values) {
        for (key, values) in encoded(*slot).into_iter().zip(values) {
            if !values.is_empty() {
                let text: Vec<String> = values.iter().map(u64::to_string).collect();
                handle.put(key, Bytes::from(text.join(",")));
            }
        }
    }
    handle.flush().await.unwrap();
    out
}
