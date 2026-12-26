// SPDX-License-Identifier: Apache-2.0
//! Which actions of a log replay a checkpoint keeps: for each file, application, domain, and for
//! the protocol and the metadata, the newest, without what has expired.

use std::collections::HashSet;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, BooleanArray, RecordBatch, StringArray, StructArray};
use arrow_buffer::BooleanBufferBuilder;
use delta_kernel::{KernelError, KernelResult};
use krishiv_memory::Reservation;

/// Per key kept, beyond its text: the string's header, the hash table's slot at its lowest load
/// and the allocation.
const KEY_OVERHEAD: usize = 64;

/// Keys kept between two grants of the budget.
const GROW_EVERY: usize = 1024;

/// The first byte of a key says what it names.
const FILE: char = 'f';
const TXN: char = 't';
const DOMAIN: char = 'd';

/// Before this point in time (ms) a removed file or an application's transaction has expired.
#[derive(Debug, Clone, Copy)]
pub(super) struct Expiry {
    pub(super) tombstones: i64,
    /// `None`: transactions never expire (`delta.setTransactionRetentionDuration` is not set).
    pub(super) transactions: Option<i64>,
}

/// The state of a replay from the newest action to the oldest.
#[derive(Debug)]
pub(super) struct Reconciler {
    expiry: Expiry,
    seen: HashSet<Box<str>>,
    protocol: bool,
    metadata: bool,
    /// The memory of `seen`; `None` when the engine has no memory pool.
    budget: Option<Reservation>,
    pending: usize,
    since: usize,
    /// Actions kept so far.
    pub(super) actions: u64,
    /// `add` actions kept so far.
    pub(super) adds: u64,
}

impl Reconciler {
    pub(super) fn new(expiry: Expiry, budget: Option<Reservation>) -> Self {
        Self {
            expiry,
            seen: HashSet::new(),
            protocol: false,
            metadata: false,
            budget,
            pending: 0,
            since: 0,
            actions: 0,
            adds: 0,
        }
    }

    /// Whether a protocol and a metadata were kept: a checkpoint without them is no table.
    pub(super) fn complete(&self) -> bool {
        self.protocol && self.metadata
    }

    /// The rows of `batch` the checkpoint keeps. `log` says that the batch comes from commit
    /// files; the actions of an older checkpoint are already unique, so their keys are compared
    /// and not remembered.
    pub(super) fn keep(&mut self, batch: &RecordBatch, log: bool) -> KernelResult<BooleanArray> {
        let txn = Txns::of(batch)?;
        let add = Files::of(batch, "add")?;
        let remove = Files::of(batch, "remove")?;
        let deleted = longs(remove.action, "deletionTimestamp")?;
        let metadata = action(batch, "metaData")?;
        let protocol = action(batch, "protocol")?;
        let domain = action(batch, "domainMetadata")?;
        let domains = strings(domain, "domain")?;
        let removed = child(domain, "removed")?
            .as_boolean_opt()
            .ok_or_else(|| shape("removed"))?;
        let mut key = String::new();
        let mut out = BooleanBufferBuilder::new(batch.num_rows());
        for row in 0..batch.num_rows() {
            let keep = if add.action.is_valid(row) {
                add.key(row, &mut key)?;
                let new = self.first(&key, log)?;
                self.adds += u64::from(new);
                new
            } else if remove.action.is_valid(row) {
                remove.key(row, &mut key)?;
                let at = if deleted.is_valid(row) {
                    deleted.value(row)
                } else {
                    0
                };
                self.first(&key, log)? && at > self.expiry.tombstones
            } else if txn.action.is_valid(row) {
                start(&mut key, TXN, txn.app.value(row));
                let kept = match self.expiry.transactions {
                    Some(t) if txn.updated.is_valid(row) => txn.updated.value(row) > t,
                    _ => true,
                };
                self.first(&key, log)? && kept
            } else if domain.is_valid(row) {
                start(&mut key, DOMAIN, domains.value(row));
                let gone = removed.is_valid(row) && removed.value(row);
                self.first(&key, log)? && !gone
            } else if metadata.is_valid(row) {
                !std::mem::replace(&mut self.metadata, true)
            } else if protocol.is_valid(row) {
                !std::mem::replace(&mut self.protocol, true)
            } else {
                false
            };
            self.actions += u64::from(keep);
            out.append(keep);
        }
        Ok(BooleanArray::new(out.finish(), None))
    }

    /// Whether `key` is met for the first time.
    fn first(&mut self, key: &str, remember: bool) -> KernelResult<bool> {
        if self.seen.contains(key) {
            return Ok(false);
        }
        if remember {
            self.seen.insert(key.into());
            self.charge(key.len() + KEY_OVERHEAD)?;
        }
        Ok(true)
    }

    fn charge(&mut self, bytes: usize) -> KernelResult<()> {
        let Some(budget) = self.budget.as_mut() else {
            return Ok(());
        };
        self.pending += bytes;
        self.since += 1;
        if self.since < GROW_EVERY {
            return Ok(());
        }
        self.since = 0;
        if budget.try_grow(std::mem::take(&mut self.pending)).is_ok() {
            return Ok(());
        }
        self.seen = HashSet::new();
        let held = budget.size();
        budget.shrink(held);
        Err(KernelError::generic(
            "the file keys of a Delta checkpoint are over its memory budget",
        ))
    }
}

/// The `add` or `remove` column with what identifies a file: its path and deletion vector.
struct Files<'a> {
    action: &'a StructArray,
    path: &'a StringArray,
    dv: &'a StructArray,
    storage: &'a StringArray,
    dv_path: &'a StringArray,
    offset: &'a arrow_array::PrimitiveArray<Int32Type>,
}

impl<'a> Files<'a> {
    fn of(batch: &'a RecordBatch, name: &str) -> KernelResult<Self> {
        let action = action(batch, name)?;
        let dv = child(action, "deletionVector")?
            .as_struct_opt()
            .ok_or_else(|| shape("deletionVector"))?;
        Ok(Self {
            action,
            path: strings(action, "path")?,
            dv,
            storage: strings(dv, "storageType")?,
            dv_path: strings(dv, "pathOrInlineDv")?,
            offset: child(dv, "offset")?
                .as_primitive_opt()
                .ok_or_else(|| shape("offset"))?,
        })
    }

    /// Writes the key of `row`: the path, and the deletion vector's unique id as the protocol
    /// defines it.
    fn key(&self, row: usize, key: &mut String) -> KernelResult<()> {
        use std::fmt::Write as _;
        start(key, FILE, self.path.value(row));
        if self.dv.is_valid(row) && self.storage.is_valid(row) {
            key.push('\0');
            key.push_str(self.storage.value(row));
            key.push_str(self.dv_path.value(row));
            if self.offset.is_valid(row) {
                write!(key, "@{}", self.offset.value(row))
                    .map_err(|e| KernelError::generic(e.to_string()))?;
            }
        }
        Ok(())
    }
}

struct Txns<'a> {
    action: &'a StructArray,
    app: &'a StringArray,
    updated: &'a arrow_array::PrimitiveArray<Int64Type>,
}

impl<'a> Txns<'a> {
    fn of(batch: &'a RecordBatch) -> KernelResult<Self> {
        let action = action(batch, "txn")?;
        Ok(Self {
            action,
            app: strings(action, "appId")?,
            updated: longs(action, "lastUpdated")?,
        })
    }
}

fn start(key: &mut String, kind: char, name: &str) {
    key.clear();
    key.push(kind);
    key.push_str(name);
}

fn shape(name: &str) -> KernelError {
    KernelError::generic(format!(
        "a batch of the Delta log has no usable column {name}"
    ))
}

/// The action column `name` of `batch`.
pub(super) fn action<'a>(batch: &'a RecordBatch, name: &str) -> KernelResult<&'a StructArray> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_struct_opt())
        .ok_or_else(|| shape(name))
}

/// The field `name` of the struct `s`.
pub(super) fn child<'a>(s: &'a StructArray, name: &str) -> KernelResult<&'a arrow_array::ArrayRef> {
    s.column_by_name(name).ok_or_else(|| shape(name))
}

fn strings<'a>(s: &'a StructArray, name: &str) -> KernelResult<&'a StringArray> {
    child(s, name)?.as_string_opt().ok_or_else(|| shape(name))
}

fn longs<'a>(
    s: &'a StructArray,
    name: &str,
) -> KernelResult<&'a arrow_array::PrimitiveArray<Int64Type>> {
    child(s, name)?
        .as_primitive_opt()
        .ok_or_else(|| shape(name))
}

#[cfg(test)]
mod tests {
    use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};

    use super::*;

    fn over(limit: usize) -> KernelResult<()> {
        let pool: std::sync::Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let budget =
            ConsumerHandle::register(std::sync::Arc::clone(&pool), "t", None).reservation();
        let expiry = Expiry {
            tombstones: 0,
            transactions: None,
        };
        let mut r = Reconciler::new(expiry, Some(budget));
        let out = (0..100_000).try_for_each(|i| r.first(&format!("f{i}"), true).map(|_| ()));
        if out.is_err() {
            assert_eq!(pool.reserved(), 0, "a refusal gives the memory back");
        }
        out
    }

    #[test]
    fn keys_over_the_budget_are_refused() {
        assert!(over(1 << 30).is_ok());
        let refused = over(1 << 20).unwrap_err().to_string();
        assert!(refused.contains("over its memory budget"), "{refused}");
    }

    #[test]
    fn a_key_of_an_older_checkpoint_is_compared_and_not_kept() {
        let expiry = Expiry {
            tombstones: 0,
            transactions: None,
        };
        let mut r = Reconciler::new(expiry, None);
        assert!(r.first("fa", true).unwrap());
        assert!(!r.first("fa", false).unwrap());
        assert!(r.first("fb", false).unwrap());
        assert!(r.seen.len() == 1);
    }
}
