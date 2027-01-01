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
    KeyRef, MemoryBackend, StateBackend, StateHandle, StateNamespace, StateSnapshot, SweepReport,
    VerifyDepth, VerifyError,
};
use krishiv_types::stream::EpochId;

/// What happened to the committed values of a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Damage {
    /// A flipped bit in the flag byte.
    Flag,
    /// An unknown byte after the flag: the format, the kind or the first byte of a number.
    Format,
    /// The last byte is missing.
    Cut,
}

impl Damage {
    const ALL: [Self; 3] = [Self::Flag, Self::Format, Self::Cut];

    fn of(self, value: &Bytes) -> Bytes {
        let mut value = value.to_vec();
        match self {
            Self::Flag => value[0] ^= 0x40,
            Self::Format => value[1] = 0xff,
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
    target: Option<(String, Damage)>,
    /// The states that were opened.
    opened: Mutex<BTreeSet<String>>,
}

struct DamagedHandle {
    inner: Box<dyn StateHandle>,
    damage: Option<Damage>,
}

impl DamagedHandle {
    fn value(damage: Option<Damage>, value: Bytes) -> Bytes {
        match damage {
            Some(damage) => damage.of(&value),
            None => value,
        }
    }
}

impl StateBackend for Damaged {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        from: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, from).await?;
            self.opened
                .lock()
                .expect("states")
                .insert(ns.name.to_string());
            let damage = (self.target.as_ref())
                .filter(|(name, _)| **name == *ns.name)
                .map(|(_, damage)| *damage);
            Ok(Box::new(DamagedHandle { inner, damage }) as Box<dyn StateHandle>)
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
        let damage = self.damage;
        let values = self.inner.multi_get(keys, at);
        Box::pin(async move {
            let values = values.await?.into_iter();
            Ok(values
                .map(|value| value.map(|value| Self::value(damage, value)))
                .collect())
        })
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let damage = self.damage;
        let entries = self.inner.scan_range(from, to, at);
        entries
            .map(move |entry| entry.map(|(key, value)| (key, Self::value(damage, value))))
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
/// way the epoch fails with `class`, and an error of a view names the state.
pub(crate) async fn refuses_damage(
    states: usize,
    class: ErrorClass,
    run: impl AsyncFn(Arc<dyn StateBackend>) -> Result<()>,
) {
    let whole = Arc::new(Damaged::default());
    run(Arc::clone(&whole) as Arc<dyn StateBackend>)
        .await
        .expect("the state is whole");
    let names = whole.opened.lock().expect("states").clone();
    assert_eq!(names.len(), states, "{names:?}");
    for name in names {
        for damage in Damage::ALL {
            let backend = Damaged {
                target: Some((name.clone(), damage)),
                ..Damaged::default()
            };
            let Err(error) = run(Arc::new(backend)).await else {
                panic!("{name} was read with its values damaged: {damage:?}");
            };
            assert_eq!(error.error_class(), class, "{name}, {damage:?}: {error}");
            if class == ErrorClass::KrishivIvmStateCorrupt {
                assert!(
                    error.to_string().contains(&name),
                    "{name}, {damage:?}: {error}"
                );
            }
        }
    }
}
