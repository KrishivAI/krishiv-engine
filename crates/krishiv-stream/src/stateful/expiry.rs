// SPDX-License-Identifier: Apache-2.0
//! The time to live of state variables: the expiry times, their index, and the removal of what has expired.
//!
//! A value expires at the batch timestamp of its write plus the TTL of its variable. Reads do not extend it, and hide
//! a value from that time on. At the end of each epoch, also one without rows, [`KeyedStateServer::sweep_expired`]
//! removes the expired values of all keys, in the same commit as the epoch's writes. An epoch that runs again has the
//! same batch timestamp, so it removes the same values.
//!
//! In event time, which Spark refuses and `krishiv.stream.transformWithState.eventTimeTtl` allows, the epoch's
//! watermark takes the place of the batch timestamp. Before the first watermark there is no such time: a value written
//! then is [`Expiry::Pending`], can be read, and gets its expiry time at the end of the first epoch with a watermark,
//! counted from that watermark. Such values are at the start of the index, so that one sweep finds them all.
//!
//! The index is Spark's: it says at which times to remove which entry, and the removal does not look at the expiry
//! time the entry has now. The two differ only after the removal of a map key, see
//! [`map_remove`](KeyedStateServer::map_remove).

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Bytes, BytesMut};
use krishiv_exec::Result;
use krishiv_state::KeyGroup;
use krishiv_state::key::KEY_HEAD_BYTES;

use super::layout::{
    Expiry, TAG_LIST, TAG_LIST_LEN, TAG_MAP, TAG_VALUE, TimeIndex, corrupt, decode_value,
    encode_value, internal, prefix_end,
};
use super::overlay::PAGE_ROWS;
use super::server::{KeyedStateServer, VariableId};
use super::{ProcessorKind, TimeMode};

/// The bytes of a list index at the end of the key of a list item.
const INDEX_BYTES: usize = 8;

/// What the task knows about the expiry times in its state.
#[derive(Debug, Default)]
pub(super) struct Expiries {
    /// Per key group a time at or before the earliest one of the index.
    earliest: BTreeMap<u16, i64>,
    /// The entries removed because they expired.
    pub(super) removed: u64,
}

/// Whether a value with `expiry` can be read at `now_ms`, the [`KeyedStateServer::ttl_now_ms`].
pub(super) fn is_live(expiry: Option<Expiry>, now_ms: Option<i64>) -> bool {
    match (expiry, now_ms) {
        (Some(Expiry::At(ms)), Some(now_ms)) => now_ms < ms,
        _ => true,
    }
}

/// The key group of a state key, and the key after its head.
fn split_head(key: &[u8]) -> Result<(KeyGroup, &[u8])> {
    let (head, rest) = (key.split_first_chunk::<KEY_HEAD_BYTES>())
        .ok_or_else(|| corrupt("a state key is shorter than its head"))?;
    let [high, low, ..] = *head;
    let group = KeyGroup::new(u32::from(u16::from_be_bytes([high, low])))
        .ok_or_else(|| corrupt("a state key has no key group"))?;
    Ok((group, rest))
}

impl KeyedStateServer {
    /// The time that times to live are measured on; `None` in event time before the first watermark.
    pub(super) fn ttl_now_ms(&self) -> Option<i64> {
        match self.kind {
            ProcessorKind::TransformWithState(TimeMode::EventTime) => {
                Some(self.watermark_ms).filter(|ms| *ms > 0)
            }
            _ => Some(self.batch_ms),
        }
    }

    fn expiry_key(&self, entry: &[u8], ms: i64) -> Result<(KeyGroup, Bytes)> {
        let (group, rest) = split_head(entry)?;
        let index = TimeIndex::Expiries;
        Ok((group, self.layout.time_entry(index, group, ms, rest)?))
    }

    /// Writes `value` of `variable` at `key`; with a TTL also its expiry time.
    pub(super) async fn put_entry(
        &mut self,
        variable: VariableId,
        key: Bytes,
        value: &[u8],
    ) -> Result<()> {
        let Some(ttl_ms) = self.ttl_ms(variable) else {
            return self.store.put(key, encode_value(value, None));
        };
        let expiry = match self.ttl_now_ms() {
            Some(now_ms) => Expiry::At(now_ms.saturating_add(ttl_ms)),
            None => Expiry::Pending(ttl_ms),
        };
        let old = match self.store.get(&key).await? {
            Some(stored) => decode_value(&stored)?.1,
            None => None,
        };
        let old_ms = old.map(Expiry::index_ms);
        if old_ms != Some(expiry.index_ms()) {
            if let Some(old_ms) = old_ms {
                let (_, old) = self.expiry_key(&key, old_ms)?;
                self.store.delete(old)?;
            }
            self.note_expiry(&key, expiry)?;
        }
        self.store.put(key, encode_value(value, Some(expiry)))
    }

    /// Writes the index entry of the value at `key`.
    fn note_expiry(&mut self, key: &[u8], expiry: Expiry) -> Result<()> {
        let ms = expiry.index_ms();
        let (group, new) = self.expiry_key(key, ms)?;
        self.store.put(new, Bytes::from_static(&[0]))?;
        let earliest = self.expiries.earliest.entry(group.get()).or_insert(ms);
        *earliest = ms.min(*earliest);
        Ok(())
    }

    /// Deletes the value of `variable` at `key` and its expiry time.
    pub(super) async fn delete_entry(&mut self, variable: VariableId, key: Bytes) -> Result<()> {
        if self.ttl_ms(variable).is_some()
            && let Some(stored) = self.store.get(&key).await?
        {
            self.delete_expiring(key, &stored)
        } else {
            self.store.delete(key)
        }
    }

    /// Deletes all values that start with `prefix`, and their expiry times.
    pub(super) async fn delete_entries(&mut self, prefix: Bytes) -> Result<()> {
        let to = prefix_end(&prefix)?;
        let mut from = Some(prefix);
        while let Some(start) = from {
            let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
            for (key, stored) in page.entries {
                self.delete_expiring(key, &stored)?;
            }
            from = page.next;
        }
        Ok(())
    }

    fn delete_expiring(&mut self, key: Bytes, stored: &Bytes) -> Result<()> {
        if let Some(expiry) = decode_value(stored)?.1 {
            let (_, entry) = self.expiry_key(&key, expiry.index_ms())?;
            self.store.delete(entry)?;
        }
        self.store.delete(key)
    }

    /// Whether a value of `variable` that starts with `prefix` can be read.
    pub(super) async fn any_live(&mut self, variable: VariableId, prefix: Bytes) -> Result<bool> {
        let rows = self.ttl_ms(variable).map_or(1, |_| PAGE_ROWS);
        let now_ms = self.ttl_now_ms();
        let to = prefix_end(&prefix)?;
        let mut from = Some(prefix);
        while let Some(start) = from {
            let page = self.store.scan(&start, &to, rows).await?;
            for (_, stored) in &page.entries {
                if is_live(decode_value(stored)?.1, now_ms) {
                    return Ok(true);
                }
            }
            from = page.next;
        }
        Ok(false)
    }

    /// Deletes what the index of `group` has of the variable `name`, also of entries that are gone.
    pub(super) async fn forget_expiries(&mut self, name: &str, group: KeyGroup) -> Result<()> {
        let mut prefixes = Vec::new();
        for tag in [TAG_VALUE, TAG_LIST, TAG_MAP] {
            let prefix = self.layout.variable_prefix(tag, name, group)?;
            prefixes.push(prefix.slice(KEY_HEAD_BYTES..));
        }
        let index = TimeIndex::Expiries;
        let prefix = self.layout.time_prefix(index, group)?;
        let to = prefix_end(&prefix)?;
        let mut from = Some(prefix);
        while let Some(start) = from {
            let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
            for (key, _) in page.entries {
                let (_, entry) = index.split(&key)?;
                if prefixes.iter().any(|prefix| entry.starts_with(prefix)) {
                    self.store.delete(key)?;
                }
            }
            from = page.next;
        }
        Ok(())
    }

    /// Finds the earliest expiry time of every key group of a restored task. Every group is looked at, whatever the
    /// definitions say: after a rescale the definitions can be in another task's key groups, and this task learns of a
    /// time to live only from `init`, later.
    pub(super) async fn load_expiries(&mut self) -> Result<()> {
        for group in self.groups.clone() {
            let group = KeyGroup::new(group).ok_or_else(|| internal("no such key group"))?;
            let prefix = self.layout.time_prefix(TimeIndex::Expiries, group)?;
            self.load_earliest(group, prefix).await?;
        }
        Ok(())
    }

    /// Notes the first expiry time of `group` at or after the index key `from`.
    async fn load_earliest(&mut self, group: KeyGroup, from: Bytes) -> Result<()> {
        let index = TimeIndex::Expiries;
        let to = prefix_end(&self.layout.time_prefix(index, group)?)?;
        match self.first(from, &to).await? {
            Some(key) => {
                let (ms, _) = index.split(&key)?;
                self.expiries.earliest.insert(group.get(), ms);
            }
            None => {
                self.expiries.earliest.remove(&group.get());
            }
        }
        Ok(())
    }

    /// Removes every value that has expired, and gives the pending ones their expiry time. Nothing expires before the
    /// first watermark in event time.
    pub(super) async fn sweep_expired(&mut self) -> Result<()> {
        let Some(now_ms) = self.ttl_now_ms() else {
            return Ok(());
        };
        let due: Vec<(u16, i64)> = (self.expiries.earliest.iter())
            .filter(|(_, ms)| **ms <= now_ms)
            .map(|(group, ms)| (*group, *ms))
            .collect();
        for (group, earliest_ms) in due {
            let group =
                KeyGroup::new(u32::from(group)).ok_or_else(|| internal("no such key group"))?;
            let index = TimeIndex::Expiries;
            let to = match now_ms.checked_add(1) {
                Some(end) => self.layout.time_start(index, group, end)?,
                None => prefix_end(&self.layout.time_prefix(index, group)?)?,
            };
            let mut from = Some(self.layout.time_start(index, group, earliest_ms)?);
            while let Some(start) = from {
                let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
                self.remove_expired(group, now_ms, page.entries).await?;
                from = page.next;
            }
            self.load_earliest(group, to).await?;
        }
        Ok(())
    }

    /// Gives the value at `entry` its expiry time, if it is pending still. It was overwritten in this epoch, or is a
    /// removed map entry, if not.
    async fn start_pending(&mut self, entry: Bytes, now_ms: i64) -> Result<()> {
        let Some(stored) = self.store.get(&entry).await? else {
            return Ok(());
        };
        if let (value, Some(Expiry::Pending(ttl_ms))) = decode_value(&stored)? {
            // Later than `now_ms`, so the running sweep does not come to it.
            let expiry = Expiry::At(now_ms.saturating_add(ttl_ms));
            self.note_expiry(&entry, expiry)?;
            self.store.put(entry, encode_value(&value, Some(expiry)))?;
        }
        Ok(())
    }

    /// Removes the index entries `expired` of `group` and the values they name, except pending ones, which start to
    /// live at `now_ms`.
    async fn remove_expired(
        &mut self,
        group: KeyGroup,
        now_ms: i64,
        expired: Vec<(Bytes, Bytes)>,
    ) -> Result<()> {
        let mut lists = BTreeSet::new();
        for (key, _) in expired {
            let (ms, rest) = TimeIndex::Expiries.split(&key)?;
            let tag = rest.first().copied();
            if !matches!(tag, Some(TAG_VALUE | TAG_LIST | TAG_MAP)) {
                return Err(corrupt("an expiry time is of no state variable"));
            }
            let entry = self.layout.with_head(group, &rest);
            if ms == i64::MIN {
                self.store.delete(key)?;
                self.start_pending(entry, now_ms).await?;
                continue;
            }
            if tag == Some(TAG_LIST) {
                let list = (entry.len().checked_sub(INDEX_BYTES))
                    .filter(|len| *len > KEY_HEAD_BYTES)
                    .ok_or_else(|| corrupt("the key of a list item is too short"))?;
                lists.insert(entry.slice(..list));
            }
            self.store.delete(entry)?;
            self.store.delete(key)?;
            self.expiries.removed += 1;
        }
        // A list whose last value is gone has no length either. The other lists keep theirs: it is the index of the
        // next value.
        for list in lists {
            let to = prefix_end(&list)?;
            if self.first(list.clone(), &to).await?.is_none() {
                let mut len = BytesMut::from(list.as_ref());
                if let Some(tag) = len.get_mut(KEY_HEAD_BYTES) {
                    *tag = TAG_LIST_LEN;
                }
                self.store.delete(len.freeze())?;
            }
        }
        Ok(())
    }
}
