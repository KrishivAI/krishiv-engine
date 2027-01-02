// SPDX-License-Identifier: Apache-2.0
//! Damaged state: every value an incremental operator reads back is checked before it is used (design M1, §6.8).

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::ErrorClass;
use krishiv_exec::Result;
use krishiv_state::{
    KeyRef, MemoryBackend, Restore, StateBackend, StateHandle, StateNamespace, StateSlot,
    StateSlots, StateSnapshot, SweepReport, VerifyDepth, VerifyError,
};
use krishiv_types::stream::EpochId;

/// What happened to the committed values of a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Damage {
    /// A flipped bit in the flag byte.
    Flag,
    /// Another schema id after the flag.
    Schema,
    /// An unknown byte after the schema id: the kind or the first byte of a number.
    Body,
    /// The last byte is missing.
    Cut,
}

impl Damage {
    const ALL: [Self; 4] = [Self::Flag, Self::Schema, Self::Body, Self::Cut];

    fn of(self, value: &Bytes) -> Bytes {
        let mut value = value.to_vec();
        match self {
            Self::Flag => value[0] ^= 0x40,
            Self::Schema => value[1] ^= 0x40,
            Self::Body => value[3] = 0xff,
            Self::Cut => {
                value.pop();
            }
        }
        value.into()
    }
}

/// A memory backend that returns the committed values of one state damaged.
#[derive(Debug, Default)]
struct Damaged {
    inner: MemoryBackend,
    target: Option<(StateSlot, Damage)>,
    /// The states that were opened.
    opened: Mutex<BTreeSet<StateSlot>>,
}

struct DamagedHandle {
    inner: Box<dyn StateHandle>,
    target: Option<(StateSlot, Damage)>,
}

impl DamagedHandle {
    fn value(target: Option<(StateSlot, Damage)>, key: &[u8], value: Bytes) -> Bytes {
        // A key starts with its key group and its slot.
        match target {
            Some((slot, damage)) if key.get(2..4) == Some(&slot.0.to_be_bytes()[..]) => {
                damage.of(&value)
            }
            _ => value,
        }
    }
}

impl StateBackend for Damaged {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, slots, from).await?;
            self.opened.lock().expect("states").extend(slots.live());
            let target = self.target;
            Ok(Box::new(DamagedHandle { inner, target }) as Box<dyn StateHandle>)
        })
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, std::result::Result<(), VerifyError>> {
        self.inner.verify(snapshot, depth)
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        self.inner.sweep(generation, retained)
    }
}

impl StateHandle for DamagedHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        // A handle is not `Sync`, so the future may not hold `self`.
        let target = self.target;
        let values = self.inner.multi_get(keys, at);
        Box::pin(async move {
            let values = keys.iter().zip(values.await?);
            Ok(values
                .map(|(key, value)| value.map(|value| Self::value(target, key.0, value)))
                .collect())
        })
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let target = self.target;
        let entries = self.inner.scan_range(from, to, at);
        entries
            .map(move |entry| {
                entry.map(|(key, value)| {
                    let value = Self::value(target, &key, value);
                    (key, value)
                })
            })
            .boxed()
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.inner.commit_epoch(epoch)
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}

/// `run` commits a checkpoint to the backend it is given and then runs an epoch that reads each of the operator's
/// `states` states back; it returns that epoch's outcome. Undamaged it passes; with any one of the states damaged in any
/// way the epoch fails with `class`, and the error of a view names a state, another one for each.
pub(crate) async fn refuses_damage(
    states: usize,
    class: ErrorClass,
    run: impl AsyncFn(Arc<dyn StateBackend>) -> Result<()>,
) {
    let whole = Arc::new(Damaged::default());
    run(Arc::clone(&whole) as Arc<dyn StateBackend>)
        .await
        .expect("the state is whole");
    let slots = whole.opened.lock().expect("states").clone();
    assert_eq!(slots.len(), states, "{slots:?}");
    let mut named = BTreeSet::new();
    for slot in slots {
        let mut names = BTreeSet::new();
        for damage in Damage::ALL {
            let backend = Damaged {
                target: Some((slot, damage)),
                ..Damaged::default()
            };
            let Err(error) = run(Arc::new(backend)).await else {
                panic!("state {slot} was read with its values damaged: {damage:?}");
            };
            assert_eq!(
                error.error_class(),
                class,
                "state {slot}, {damage:?}: {error}"
            );
            if class == ErrorClass::KrishivIvmStateCorrupt {
                let error = error.to_string();
                let name = error.split_whitespace().find(|word| word.contains(".k"));
                names.insert(name.expect("the error names a state").to_owned());
            }
        }
        if class == ErrorClass::KrishivIvmStateCorrupt {
            assert_eq!(names.len(), 1, "state {slot}: {names:?}");
            assert!(
                named.is_disjoint(&names),
                "{names:?} is the name of two states"
            );
            named.extend(names);
        }
    }
}
