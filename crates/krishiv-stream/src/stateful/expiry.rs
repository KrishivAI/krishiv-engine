// SPDX-License-Identifier: Apache-2.0
//! The time to live of state variables: the expiry times, their index, and the removal of what has expired.
//!
//! A value expires at the batch timestamp of its write plus the TTL of its variable. Reads do not extend it, and hide
//! a value from that time on. At the end of each epoch, also one without rows, [`KeyedStateServer::sweep_expired`]
//! removes the expired values of all keys, in the same commit as the epoch's writes. An epoch that runs again has the
//! same batch timestamp, so it removes the same values.
//!
//! The index is Spark's: it says at which times to remove which entry, and the removal does not look at the expiry
//! time the entry has now. The two differ only after the removal of a map key, see
//! [`map_remove`](KeyedStateServer::map_remove).

use std::collections::{BTreeMap, BTreeSet};

use bytes::{BufMut, Bytes, BytesMut};
use krishiv_exec::Result;
use krishiv_state::KeyGroup;

use super::layout::{
    TAG_LIST, TAG_LIST_LEN, TAG_MAP, TAG_VALUE, TimeIndex, corrupt, decode_value, encode_value,
    internal, prefix_end,
};
use super::overlay::PAGE_ROWS;
use super::server::{KeyedStateServer, VariableId};

/// The bytes of the key group in front of a state key.
const GROUP_BYTES: usize = 2;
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

/// Whether a value that expires at `expires_ms` can be read at `batch_ms`.
pub(super) fn is_live(expires_ms: Option<i64>, batch_ms: i64) -> bool {
    expires_ms.is_none_or(|expires_ms| batch_ms < expires_ms)
}

/// The key group of a state key, and the rest of the key.
fn split_group(key: &[u8]) -> Result<(KeyGroup, &[u8])> {
    key.split_first_chunk::<GROUP_BYTES>()
        .and_then(|(group, rest)| {
            let group = KeyGroup::new(u32::from(u16::from_be_bytes(*group)))?;
            Some((group, rest))
        })
        .ok_or_else(|| corrupt("a state key has no key group"))
}

impl KeyedStateServer {
    fn expiry_key(&self, entry: &[u8], ms: i64) -> Result<(KeyGroup, Bytes)> {
        let (group, rest) = split_group(entry)?;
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
        let expires_ms = self.batch_ms.saturating_add(ttl_ms);
        let old_ms = match self.store.get(&key).await? {
            Some(stored) => decode_value(&stored)?.1,
            None => None,
        };
        if old_ms != Some(expires_ms) {
            if let Some(old_ms) = old_ms {
                let (_, old) = self.expiry_key(&key, old_ms)?;
                self.store.delete(old)?;
            }
            let (group, new) = self.expiry_key(&key, expires_ms)?;
            self.store.put(new, Bytes::from_static(&[0]))?;
            let earliest = &mut self.expiries.earliest;
            let earliest = earliest.entry(group.get()).or_insert(expires_ms);
            *earliest = expires_ms.min(*earliest);
        }
        self.store.put(key, encode_value(value, Some(expires_ms)))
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
        if let Some(ms) = decode_value(stored)?.1 {
            let (_, expiry) = self.expiry_key(&key, ms)?;
            self.store.delete(expiry)?;
        }
        self.store.delete(key)
    }

    /// Whether a value of `variable` that starts with `prefix` can be read.
    pub(super) async fn any_live(&mut self, variable: VariableId, prefix: Bytes) -> Result<bool> {
        let rows = self.ttl_ms(variable).map_or(1, |_| PAGE_ROWS);
        let to = prefix_end(&prefix)?;
        let mut from = Some(prefix);
        while let Some(start) = from {
            let page = self.store.scan(&start, &to, rows).await?;
            for (_, stored) in &page.entries {
                if is_live(decode_value(stored)?.1, self.batch_ms) {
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
            prefixes.push(prefix.slice(GROUP_BYTES..));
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

    /// Finds the earliest expiry time of every key group of a restored task.
    pub(super) async fn load_expiries(&mut self) -> Result<()> {
        if (self.definitions().iter()).all(|variable| variable.ttl_ms.is_none()) {
            return Ok(());
        }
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

    /// Removes every value that has expired at the batch timestamp.
    pub(super) async fn sweep_expired(&mut self) -> Result<()> {
        let due: Vec<(u16, i64)> = (self.expiries.earliest.iter())
            .filter(|(_, ms)| **ms <= self.batch_ms)
            .map(|(group, ms)| (*group, *ms))
            .collect();
        for (group, earliest_ms) in due {
            let group =
                KeyGroup::new(u32::from(group)).ok_or_else(|| internal("no such key group"))?;
            let index = TimeIndex::Expiries;
            let to = match self.batch_ms.checked_add(1) {
                Some(end) => self.layout.time_start(index, group, end)?,
                None => prefix_end(&self.layout.time_prefix(index, group)?)?,
            };
            let mut from = Some(self.layout.time_start(index, group, earliest_ms)?);
            while let Some(start) = from {
                let page = self.store.scan(&start, &to, PAGE_ROWS).await?;
                self.remove_expired(group, page.entries).await?;
                from = page.next;
            }
            self.load_earliest(group, to).await?;
        }
        Ok(())
    }

    /// Removes the index entries `expired` of `group` and the values they name.
    async fn remove_expired(
        &mut self,
        group: KeyGroup,
        expired: Vec<(Bytes, Bytes)>,
    ) -> Result<()> {
        let mut lists = BTreeSet::new();
        for (key, _) in expired {
            let (_, rest) = TimeIndex::Expiries.split(&key)?;
            let tag = rest.first().copied();
            if !matches!(tag, Some(TAG_VALUE | TAG_LIST | TAG_MAP)) {
                return Err(corrupt("an expiry time is of no state variable"));
            }
            let mut entry = BytesMut::with_capacity(GROUP_BYTES + rest.len());
            entry.put_u16(group.get());
            entry.put_slice(&rest);
            let entry = entry.freeze();
            if tag == Some(TAG_LIST) {
                let list = (entry.len().checked_sub(INDEX_BYTES))
                    .filter(|len| *len > GROUP_BYTES)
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
                if let Some(tag) = len.get_mut(GROUP_BYTES) {
                    *tag = TAG_LIST_LEN;
                }
                self.store.delete(len.freeze())?;
            }
        }
        Ok(())
    }
}
