// SPDX-License-Identifier: Apache-2.0
//! [`WideKeyState`]: the rows of many keys, each key a header and, once it is wide, one entry
//! per row in `(sort, seq)` order (S8 design D1, D2, D4, D5). Writes are puts; a batch loads the
//! headers of its keys first ([`WideKeyState::load_headers`]); rows are read in chunks with a byte
//! budget; evicting the rows below a bound is one `delete_range`. The state lives in one slot of the task's handle, which
//! every call that reads or writes takes.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;

use crate::backend::{Result, StateHandle, internal};
use crate::key::StateSlot;
use crate::snapshot::KeyGroup;
use crate::wide::encode::{
    SORT_CUT_BYTES, cut_sort, header_key, key_prefix, marker_key, row_key, row_seq, row_sort,
    rows_end, rows_from,
};
use crate::wide::header::{Form, Header, Row, RowValue};
use crate::wide::overlay::Overlay;
use crate::wide::runs::OverlaySpill;
use crate::wide::topk::{HotKey, TopK};

/// How much of a key an eviction reads at once.
const EVICT_CHUNK_BYTES: usize = 256 * 1024;

/// How much of a key the other whole-range reads take at once.
const READ_CHUNK_BYTES: usize = 64 * 1024;

/// The limits of [`WideKeyState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WideKeyLimits {
    /// A key's rows move out of its header once they reach this many bytes (inside the epoch).
    pub inline_bytes: u64,
    /// A key's rows move back into its header at a barrier when under this many bytes.
    pub back_inline_bytes: u64,
    /// A key with at least this many bytes is reported wide.
    pub report_bytes: u64,
    /// A key with at least this many rows is reported wide.
    pub report_rows: u64,
}

impl WideKeyLimits {
    /// The report on a key at or over a report limit.
    fn wide(&self, prefix: &Bytes, header: &Header) -> Option<WideKey> {
        let over = header.rows >= self.report_rows || header.bytes >= self.report_bytes;
        over.then(|| WideKey {
            prefix: prefix.clone(),
            rows: header.rows,
            bytes: header.bytes,
        })
    }
}

impl Default for WideKeyLimits {
    fn default() -> Self {
        Self {
            inline_bytes: 4096,
            back_inline_bytes: 1024,
            report_bytes: 128 << 20,
            report_rows: 1_000_000,
        }
    }
}

/// A key a barrier found wide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WideKey {
    /// The key's encoded prefix `(kg)(slot)(key)`.
    pub prefix: Bytes,
    /// Its rows.
    pub rows: u64,
    /// Its bytes.
    pub bytes: u64,
}

/// What a barrier found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BarrierReport {
    /// Writes counted in the epoch.
    pub rows: u64,
    /// Keys written this epoch that are at or over a report limit.
    pub wide: Vec<WideKey>,
    /// The most written keys since the last barrier.
    pub hot: Vec<HotKey>,
    /// Keys whose rows moved back into their header.
    pub moved_inline: u64,
}

#[derive(Debug)]
struct Cached {
    header: Header,
    dirty: bool,
}

impl Cached {
    /// The memory of this header under `prefix`: its inline rows count, those in entries do not.
    fn held(&self, prefix: &[u8]) -> usize {
        let rows = match &self.header.form {
            Form::Inline(rows) => {
                rows.len() * size_of::<Row>()
                    + usize::try_from(self.header.bytes).unwrap_or(usize::MAX)
            }
            Form::Rows => 0,
        };
        prefix.len() + size_of::<(Bytes, Self)>() + rows
    }
}

/// The rows of many keys, in one slot.
#[derive(Debug)]
pub struct WideKeyState {
    overlay: Overlay,
    slot: StateSlot,
    headers: HashMap<Bytes, Cached>,
    /// The sum of [`Cached::held`] over `headers`.
    headers_held: usize,
    /// The keys at or over a report limit when [`WideKeyState::unload_headers`] forgot them.
    unloaded_wide: BTreeMap<Bytes, WideKey>,
    limits: WideKeyLimits,
    topk: TopK,
}

fn sort_order(a: &Row, b_sort: &[u8], b_seq: u64) -> Ordering {
    a.sort.as_ref().cmp(b_sort).then(a.seq.cmp(&b_seq))
}

fn decode_row(prefix: &[u8], key: &Bytes, value: &Bytes) -> Result<Row> {
    let (Some(sort), Some(seq)) = (row_sort(prefix, key), row_seq(key)) else {
        return Err(internal("wide-key row key too short".to_owned()));
    };
    let start = prefix.len() + 1;
    Ok(Row {
        sort: key.slice(start..start + sort.len()),
        seq,
        value: RowValue::decode(value)?,
    })
}

impl WideKeyState {
    /// The state in `slot`, with `limits`.
    #[must_use]
    pub fn new(slot: StateSlot, limits: WideKeyLimits) -> Self {
        Self::with_spill(slot, limits, None)
    }

    /// [`WideKeyState::new`] whose [`spill`](Self::spill) spills the epoch's writes as `spill`
    /// says, for epochs that write more than the task's memory.
    #[must_use]
    pub fn with_spill(slot: StateSlot, limits: WideKeyLimits, spill: Option<OverlaySpill>) -> Self {
        Self {
            overlay: Overlay::with_spill(spill),
            slot,
            headers: HashMap::new(),
            headers_held: 0,
            unloaded_wide: BTreeMap::new(),
            limits,
            topk: TopK::default(),
        }
    }

    /// Bytes of the loaded headers with their inline rows and of the epoch's own writes held for
    /// reads (the handle counts its own buffer).
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.headers_held + self.overlay.held_bytes()
    }

    /// How many spill runs the epoch's writes are in now.
    #[must_use]
    pub fn spill_runs(&self) -> usize {
        self.overlay.spill_runs()
    }

    /// Loads the headers of `keys` (a key with none gets an empty one). Every other call names a
    /// loaded key; a barrier forgets them.
    ///
    /// # Errors
    /// The handle's read error, or a header this build cannot read.
    pub async fn load_headers(
        &mut self,
        handle: &dyn StateHandle,
        keys: &[(KeyGroup, &[u8])],
    ) -> Result<()> {
        let slot = self.slot;
        let mut want: Vec<(Bytes, Bytes)> = keys
            .iter()
            .map(|(g, k)| {
                (
                    Bytes::from(key_prefix(*g, slot, k)),
                    header_key(*g, slot, k),
                )
            })
            .filter(|(p, _)| !self.headers.contains_key(p))
            .collect();
        want.sort_by(|a, b| a.1.cmp(&b.1));
        want.dedup_by(|a, b| a.1 == b.1);
        if want.is_empty() {
            return Ok(());
        }
        let asks: Vec<&[u8]> = want.iter().map(|(_, h)| h.as_ref()).collect();
        let got = self.overlay.multi_get(handle, &asks).await?;
        for ((prefix, _), value) in want.into_iter().zip(got) {
            let header = match value {
                Some(v) => Header::decode(&v)?,
                None => Header::default(),
            };
            let c = Cached {
                header,
                dirty: false,
            };
            self.headers_held += c.held(&prefix);
            self.headers.insert(prefix, c);
        }
        Ok(())
    }

    /// The header of a loaded key.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn header(&self, group: KeyGroup, key: &[u8]) -> Result<&Header> {
        self.headers
            .get(key_prefix(group, self.slot, key).as_slice())
            .map(|c| &c.header)
            .ok_or_else(not_loaded)
    }

    fn cached(&mut self, prefix: &[u8]) -> Result<&mut Cached> {
        self.headers.get_mut(prefix).ok_or_else(not_loaded)
    }

    /// Changes a loaded header with `f` and keeps `headers_held` in step.
    fn change<T>(
        &mut self,
        prefix: &[u8],
        f: impl FnOnce(&mut Cached, &mut Overlay) -> T,
    ) -> Result<T> {
        let c = self.headers.get_mut(prefix).ok_or_else(not_loaded)?;
        let before = c.held(prefix);
        let out = f(c, &mut self.overlay);
        self.headers_held = self.headers_held - before + c.held(prefix);
        Ok(out)
    }

    /// Adds a row at `(sort, next_seq)` and returns its `seq` (list rows, design D1).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn append(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<u64> {
        let prefix = key_prefix(group, self.slot, key);
        let c = self.cached(&prefix)?;
        let seq = c.header.next_seq;
        c.header.next_seq += 1;
        let row = make_row(sort, seq, value);
        self.insert(handle, &prefix, row)?;
        Ok(seq)
    }

    /// Puts the entry whose full `sort` is `sort` (a counted multiset or map entry, design D1):
    /// at seq 0 when `sort` is uncut, else at the seq of the entry with this full `sort` or a new
    /// one. Returns the entry it replaced.
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded.
    pub async fn upsert(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<Option<Row>> {
        let prefix = key_prefix(group, self.slot, key);
        let (old, lone_marker) = self.find(handle, &prefix, sort).await?;
        let seq = match &old {
            Some(old) => {
                // Read just now, so its matched bit says whether a marker is there.
                self.remove(handle, &prefix, old, old.value.matched)?;
                old.seq
            }
            None if sort.len() > SORT_CUT_BYTES => {
                let c = self.cached(&prefix)?;
                c.header.next_seq += 1;
                c.header.next_seq - 1
            }
            None => {
                if lone_marker {
                    // A mark of a deleted row left it: the new row at that key is not matched.
                    self.overlay
                        .delete(handle, marker_key(&row_key(&prefix, sort, 0)));
                }
                0
            }
        };
        self.insert(handle, &prefix, make_row(sort, seq, value))?;
        Ok(old)
    }

    /// The entry whose full `sort` is `sort` (as [`WideKeyState::upsert`] finds it).
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded.
    pub async fn get(
        &self,
        handle: &dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
    ) -> Result<Option<Row>> {
        let (row, _) = self
            .find(handle, &key_prefix(group, self.slot, key), sort)
            .await?;
        Ok(row)
    }

    /// The entry whose full `sort` is `sort`, and whether an uncut `sort` with no entry has a
    /// matched marker.
    async fn find(
        &self,
        handle: &dyn StateHandle,
        prefix: &[u8],
        sort: &[u8],
    ) -> Result<(Option<Row>, bool)> {
        let c = self.headers.get(prefix).ok_or_else(not_loaded)?;
        let (cut, was_cut) = cut_sort(sort);
        if let Form::Inline(rows) = &c.header.form {
            let row = rows
                .iter()
                .find(|r| r.full_sort() == sort && (was_cut || r.seq == 0));
            return Ok((row.cloned(), false));
        }
        if !was_cut {
            let k = row_key(prefix, cut, 0);
            let marker = marker_key(&k);
            let mut got = self
                .overlay
                .multi_get(handle, &[&k, &marker])
                .await?
                .into_iter();
            let (row, marker) = (got.next().flatten(), got.next().flatten());
            let Some(v) = row else {
                return Ok((None, marker.is_some()));
            };
            let mut row = decode_row(prefix, &k, &v)?;
            row.value.matched = marker.is_some();
            return Ok((Some(row), false));
        }
        let from = rows_from(prefix, cut);
        let mut to = from.clone();
        to.extend_from_slice(&[0xFF; 9]);
        // Any number of rows may share a cut sort, so they are read in chunks too.
        let mut at = Some(Bytes::from(from));
        while let Some(start) = at {
            let (chunk, next) = self
                .read_chunk(handle, prefix, &start, &to, READ_CHUNK_BYTES)
                .await?;
            if let Some(row) = chunk.into_iter().find(|r| r.full_sort() == sort) {
                return Ok((Some(row), false));
            }
            at = next;
        }
        Ok((None, false))
    }

    fn insert(&mut self, handle: &mut dyn StateHandle, prefix: &[u8], row: Row) -> Result<()> {
        self.topk.observe(prefix, 1);
        let inline_limit = self.limits.inline_bytes;
        self.change(prefix, |c, overlay| {
            c.dirty = true;
            let h = &mut c.header;
            h.rows += 1;
            h.bytes += row.size();
            if let Some(e) = row.value.expiry {
                h.expiry = Some(h.expiry.map_or(e, |old| old.min(e)));
            }
            let Form::Inline(rows) = &mut h.form else {
                put_row(overlay, handle, prefix, row);
                return;
            };
            let at = rows.partition_point(|r| sort_order(r, &row.sort, row.seq).is_lt());
            rows.insert(at, row);
            if h.bytes >= inline_limit {
                for r in std::mem::take(rows) {
                    put_row(overlay, handle, prefix, r);
                }
                h.form = Form::Rows;
            }
        })
    }

    /// Removes `row`; `marker` says whether a rows-form key may hold its matched marker.
    fn remove(
        &mut self,
        handle: &mut dyn StateHandle,
        prefix: &[u8],
        row: &Row,
        marker: bool,
    ) -> Result<bool> {
        self.change(prefix, |c, overlay| {
            let h = &mut c.header;
            let size = match &mut h.form {
                Form::Inline(rows) => {
                    let Ok(at) = rows.binary_search_by(|r| sort_order(r, &row.sort, row.seq))
                    else {
                        return false;
                    };
                    let gone = rows.remove(at);
                    h.expiry = rows.iter().filter_map(|r| r.value.expiry).min();
                    gone.size()
                }
                Form::Rows => {
                    let k = row_key(prefix, &row.sort, row.seq);
                    if marker {
                        overlay.delete(handle, marker_key(&k));
                    }
                    overlay.delete(handle, k);
                    row.size()
                }
            };
            h.rows = h.rows.saturating_sub(1);
            h.bytes = h.bytes.saturating_sub(size);
            c.dirty = true;
            true
        })
    }

    /// Deletes `row` (as a read returned it). Returns whether an inline key held it; a key in
    /// rows form takes the delete as it is, so `row` must be one of its rows. Its matched marker
    /// goes too, also when `row` was read before [`WideKeyState::set_matched`].
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn delete(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) -> Result<bool> {
        self.remove(handle, &key_prefix(group, self.slot, key), row, true)
    }

    /// Marks a join row matched: the row's bit when inline, else a marker entry (design D1).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn set_matched(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        row: &Row,
    ) -> Result<()> {
        let prefix = key_prefix(group, self.slot, key);
        let c = self.cached(&prefix)?;
        match &mut c.header.form {
            Form::Inline(rows) => {
                if let Ok(at) = rows.binary_search_by(|r| sort_order(r, &row.sort, row.seq)) {
                    if let Some(r) = rows.get_mut(at) {
                        r.value.matched = true;
                    }
                    c.dirty = true;
                }
            }
            Form::Rows => {
                let k = row_key(&prefix, &row.sort, row.seq);
                self.overlay.put(handle, marker_key(&k), Bytes::new());
            }
        }
        Ok(())
    }

    /// The key's rows with full `sort` at least `from` (all when `None`), in `(sort, seq)`
    /// order, about `budget` bytes at a time: pass the returned cursor back for the next chunk
    /// (`None`: no more rows). An inline key returns all its rows at once.
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded.
    pub async fn rows(
        &self,
        handle: &dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        from: Option<&[u8]>,
        cursor: Option<Bytes>,
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        let prefix = key_prefix(group, self.slot, key);
        let c = self.headers.get(prefix.as_slice()).ok_or_else(not_loaded)?;
        let keep = |r: &Row| from.is_none_or(|f| r.full_sort() >= f);
        if let Form::Inline(rows) = &c.header.form {
            if cursor.is_some() {
                return Ok((Vec::new(), None));
            }
            return Ok((rows.iter().filter(|r| keep(r)).cloned().collect(), None));
        }
        let start = match cursor {
            Some(c) => c.to_vec(),
            None => rows_from(&prefix, from.unwrap_or_default()),
        };
        let (mut out, next) = self
            .read_chunk(handle, &prefix, &start, &rows_end(&prefix), budget)
            .await?;
        out.retain(|r| keep(r));
        Ok((out, next))
    }

    /// One chunk of a rows-form key's rows in `start..end`, markers folded into their rows' matched
    /// bit (a marker that would start the next chunk is taken into this one).
    async fn read_chunk(
        &self,
        handle: &dyn StateHandle,
        prefix: &[u8],
        start: &[u8],
        end: &[u8],
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        let (entries, mut next) = self.overlay.scan(handle, start, end, budget).await?;
        let mut out: Vec<Row> = Vec::with_capacity(entries.len());
        let mut last_key = Bytes::new();
        for (k, v) in entries {
            if v.is_empty() {
                if let Some(r) = out.last_mut()
                    && marker_key(&last_key) == k
                {
                    r.value.matched = true;
                }
                continue;
            }
            let row = decode_row(prefix, &k, &v)?;
            last_key = k;
            out.push(row);
        }
        if let Some(n) = &next
            && !last_key.is_empty()
            && marker_key(&last_key) == *n
        {
            if let Some(r) = out.last_mut() {
                r.value.matched = true;
            }
            let mut after = n.to_vec();
            after.push(0);
            next = Some(Bytes::from(after));
        }
        Ok((out, next))
    }

    /// Every row of a rows-form key under the move-back limit: one chunk in practice.
    async fn read_rows(&self, handle: &dyn StateHandle, prefix: &[u8]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        let end = rows_end(prefix);
        let mut at = Some(Bytes::from(rows_from(prefix, &[])));
        while let Some(start) = at {
            let (chunk, next) = self
                .read_chunk(handle, prefix, &start, &end, READ_CHUNK_BYTES)
                .await?;
            rows.extend(chunk);
            at = next;
        }
        Ok(rows)
    }

    /// The key's first row in `(sort, seq)` order.
    ///
    /// # Errors
    /// As [`WideKeyState::rows`].
    pub async fn first_row(
        &self,
        handle: &dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
    ) -> Result<Option<Row>> {
        let mut cursor = None;
        loop {
            // A chunk may hold no row (a marker alone), which does not mean that none is left.
            let (rows, next) = self.rows(handle, group, key, None, cursor, 0).await?;
            if let Some(row) = rows.into_iter().next() {
                return Ok(Some(row));
            }
            if next.is_none() {
                return Ok(None);
            }
            cursor = next;
        }
    }

    /// The first expiry among a rows-form key's rows from `start` on. The first row has it as a
    /// rule; rows without one are passed over in chunks.
    async fn first_expiry(
        &self,
        handle: &dyn StateHandle,
        prefix: &[u8],
        start: &[u8],
    ) -> Result<Option<i64>> {
        let end = rows_end(prefix);
        let mut at = Some(Bytes::copy_from_slice(start));
        let mut budget = 0;
        while let Some(start) = at {
            let (chunk, next) = self
                .read_chunk(handle, prefix, &start, &end, budget)
                .await?;
            if let Some(e) = chunk.iter().find_map(|r| r.value.expiry) {
                return Ok(Some(e));
            }
            budget = EVICT_CHUNK_BYTES;
            at = next;
        }
        Ok(None)
    }

    /// Evicts the key's rows with `sort` below `bound` (an uncut `sort`, such as an event time):
    /// one `delete_range`. The rows are read first, in chunks of which only the count and the bytes
    /// are kept, so that the header's counters stay exact. Returns the rows evicted.
    ///
    /// The expiries of the key's rows, where they have one, must not decrease with `sort`: the
    /// header's expiry becomes that of the first remaining row that has one.
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded or `bound`
    /// is longer than a row key's `sort`.
    pub async fn evict_below(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
        bound: &[u8],
    ) -> Result<u64> {
        if bound.len() > SORT_CUT_BYTES {
            return Err(internal(format!(
                "wide-key eviction bound of {} bytes is longer than {SORT_CUT_BYTES}",
                bound.len()
            )));
        }
        let prefix = key_prefix(group, self.slot, key);
        let inline = self.change(&prefix, |c, _| {
            let Form::Inline(rows) = &mut c.header.form else {
                return None;
            };
            let before = rows.len();
            let mut freed = 0;
            rows.retain(|r| {
                let keep = r.full_sort() >= bound;
                if !keep {
                    freed += r.size();
                }
                keep
            });
            let gone = (before - rows.len()) as u64;
            c.header.expiry = rows.iter().filter_map(|r| r.value.expiry).min();
            c.header.rows -= gone;
            c.header.bytes -= freed;
            c.dirty |= gone > 0;
            Some(gone)
        })?;
        if let Some(gone) = inline {
            return Ok(gone);
        }
        let from = rows_from(&prefix, &[]);
        let to = rows_from(&prefix, bound);
        let mut gone = 0;
        let mut freed = 0;
        // The counters need every evicted row, read in chunks: they may be most of a wide key.
        let mut at = Some(Bytes::copy_from_slice(&from));
        while let Some(start) = at {
            let (chunk, next) = self
                .overlay
                .scan(handle, &start, &to, EVICT_CHUNK_BYTES)
                .await?;
            for (k, v) in chunk {
                if !v.is_empty() {
                    gone += 1;
                    freed += decode_row(&prefix, &k, &v)?.size();
                }
            }
            at = next;
        }
        // The last read, before the first change: a failed eviction leaves the state as it was.
        // The header's expiry is never later than any row's, so without one no row has one.
        let expiry = match self.header(group, key)?.expiry {
            Some(_) => self.first_expiry(handle, &prefix, &to).await?,
            None => None,
        };
        self.overlay.delete_range(handle, &from, &to);
        let c = self.cached(&prefix)?;
        c.header.rows = c.header.rows.saturating_sub(gone);
        c.header.bytes = c.header.bytes.saturating_sub(freed);
        c.header.expiry = expiry;
        c.dirty = true;
        Ok(gone)
    }

    /// Deletes the key: its header and every row (one `delete_range`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn clear(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        key: &[u8],
    ) -> Result<()> {
        let prefix = key_prefix(group, self.slot, key);
        let was_rows = self.change(&prefix, |c, _| {
            let was_rows = matches!(c.header.form, Form::Rows);
            c.header = Header::default();
            c.dirty = false;
            was_rows
        })?;
        if was_rows {
            self.overlay
                .delete_range(handle, &rows_from(&prefix, &[]), &rows_end(&prefix));
        }
        self.overlay
            .delete(handle, header_key(group, self.slot, key));
        Ok(())
    }

    /// The barrier (design D2): moves the rows of every key written this epoch that is under the
    /// move-back limit into its header, writes the headers, reports wide and hot keys, and
    /// forgets the loaded headers.
    ///
    /// # Errors
    /// The handle's read error; the state is then as it was, so the barrier can be tried again.
    pub async fn barrier(&mut self, handle: &mut dyn StateHandle) -> Result<BarrierReport> {
        // Every read comes before the first change.
        let mut back: HashMap<Bytes, Vec<Row>> = HashMap::new();
        for (prefix, c) in &self.headers {
            let small = c.header.bytes < self.limits.back_inline_bytes;
            if c.dirty && small && matches!(c.header.form, Form::Rows) {
                back.insert(prefix.clone(), self.read_rows(handle, prefix).await?);
            }
        }
        let mut report = BarrierReport {
            rows: self.topk.total(),
            hot: self.topk.top(),
            ..BarrierReport::default()
        };
        self.topk.reset();
        self.headers_held = 0;
        for (prefix, mut c) in std::mem::take(&mut self.headers) {
            if !c.dirty {
                continue;
            }
            let h = &mut c.header;
            if let Some(rows) = back.remove(&prefix) {
                self.overlay
                    .delete_range(handle, &rows_from(&prefix, &[]), &rows_end(&prefix));
                h.expiry = rows.iter().filter_map(|r| r.value.expiry).min();
                h.form = Form::Inline(rows);
                report.moved_inline += 1;
            }
            self.unloaded_wide.remove(&prefix);
            report.wide.extend(self.limits.wide(&prefix, h));
            let mut hk = prefix.to_vec();
            hk.push(crate::wide::encode::HEADER_TAG);
            if h.rows == 0 {
                if matches!(h.form, Form::Rows) {
                    // Without its header nothing would find a marker left by a deleted row.
                    self.overlay
                        .delete_range(handle, &rows_from(&prefix, &[]), &rows_end(&prefix));
                }
                self.overlay.delete(handle, Bytes::from(hk));
            } else {
                self.overlay.put(handle, Bytes::from(hk), h.encode());
            }
        }
        let unloaded = std::mem::take(&mut self.unloaded_wide);
        report.wide.extend(unloaded.into_values());
        report.wide.sort_by(|a, b| a.prefix.cmp(&b.prefix));
        Ok(report)
    }

    /// Writes the changed headers among the epoch's writes and forgets the loaded ones, inside an
    /// epoch: with a [`spill`](Self::spill) after it, the memory of the keys written so far is
    /// free. A key must be loaded again before another call names it.
    ///
    /// Unlike [`barrier`](Self::barrier) it moves no rows, so a read of a key can go on from its
    /// cursor, and it keeps the header of a key that lost its last row: the key's `seq` goes on
    /// from there within the epoch.
    pub fn unload_headers(&mut self, handle: &mut dyn StateHandle) {
        self.headers_held = 0;
        for (prefix, c) in std::mem::take(&mut self.headers) {
            if !c.dirty {
                continue;
            }
            if c.header.rows == 0 {
                self.headers_held += c.held(&prefix);
                self.headers.insert(prefix, c);
                continue;
            }
            match self.limits.wide(&prefix, &c.header) {
                Some(wide) => self.unloaded_wide.insert(prefix.clone(), wide),
                None => self.unloaded_wide.remove(&prefix),
            };
            let mut key = prefix.to_vec();
            key.push(crate::wide::encode::HEADER_TAG);
            self.overlay
                .put(handle, Bytes::from(key), c.header.encode());
        }
    }

    /// With an [`OverlaySpill`], moves the epoch's writes to disk: call it, and flush the handle,
    /// when the task is over its budget.
    ///
    /// # Errors
    /// As [`Overlay::spill`].
    pub async fn spill(&mut self) -> Result<()> {
        self.overlay.spill().await
    }

    /// The handle committed the epoch whose [`barrier`](Self::barrier) went before
    /// ([`Overlay::committed`]).
    pub fn committed(&mut self) {
        self.overlay.committed();
    }
}

fn make_row(sort: &[u8], seq: u64, mut value: RowValue) -> Row {
    let (cut, was_cut) = cut_sort(sort);
    value.full_sort = was_cut.then(|| Bytes::copy_from_slice(sort));
    Row {
        sort: Bytes::copy_from_slice(cut),
        seq,
        value,
    }
}

fn put_row(overlay: &mut Overlay, handle: &mut dyn StateHandle, prefix: &[u8], row: Row) {
    let k = row_key(prefix, &row.sort, row.seq);
    let matched = row.value.matched;
    let stored = RowValue {
        matched: false,
        ..row.value
    };
    if matched {
        overlay.put(handle, marker_key(&k), Bytes::new());
    }
    overlay.put(handle, k, stored.encode());
}

fn not_loaded() -> krishiv_common::error::KrishivError {
    internal("wide-key header used before load_headers".to_owned())
}
