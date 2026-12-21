// SPDX-License-Identifier: Apache-2.0
//! [`WideKeyState`]: the rows of many keys, each key a header and, once it is wide, one entry
//! per row in `(sort, seq)` order (S8 design D1, D2, D4, D5). Writes are puts; a batch loads the
//! headers of its keys first ([`WideKeyState::load_headers`]); rows are read in chunks with a byte
//! budget; evicting the rows below a bound is one `delete_range`.

use std::cmp::Ordering;
use std::collections::HashMap;

use bytes::Bytes;
use krishiv_types::stream::EpochId;

use crate::backend::{Result, StateHandle, internal};
use crate::snapshot::{KeyGroup, StateSnapshot};
use crate::wide::encode::{
    SORT_CUT_BYTES, cut_sort, header_key, key_prefix, marker_key, row_key, row_seq, row_sort,
    rows_end, rows_from,
};
use crate::wide::header::{Form, Header, Row, RowValue};
use crate::wide::overlay::Overlay;
use crate::wide::topk::{HotKey, TopK};

/// How much of a key an eviction reads at once.
const EVICT_CHUNK_BYTES: usize = 256 * 1024;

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
    /// The key's encoded prefix `(kg)(key)`.
    pub prefix: Bytes,
    /// Its rows.
    pub rows: u64,
    /// Its bytes.
    pub bytes: u64,
}

/// What a barrier found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BarrierReport {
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

/// The rows of many keys, in one handle.
#[derive(Debug)]
pub struct WideKeyState {
    overlay: Overlay,
    headers: HashMap<Bytes, Cached>,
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
    /// The state over `handle`, with `limits`.
    #[must_use]
    pub fn new(handle: Box<dyn StateHandle>, limits: WideKeyLimits) -> Self {
        Self {
            overlay: Overlay::new(handle),
            headers: HashMap::new(),
            limits,
            topk: TopK::default(),
        }
    }

    /// Bytes held for reads of the epoch's own writes and buffered in the handle.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.overlay.held_bytes() + self.overlay.buffered_bytes()
    }

    /// Loads the headers of `keys` (a key with none gets an empty one). Every other call names a
    /// loaded key; a barrier forgets them.
    ///
    /// # Errors
    /// The handle's read error, or a header this build cannot read.
    pub async fn load_headers(&mut self, keys: &[(KeyGroup, &[u8])]) -> Result<()> {
        let mut want: Vec<(Bytes, Bytes)> = keys
            .iter()
            .map(|(g, k)| (Bytes::from(key_prefix(*g, k)), header_key(*g, k)))
            .filter(|(p, _)| !self.headers.contains_key(p))
            .collect();
        want.sort_by(|a, b| a.1.cmp(&b.1));
        want.dedup_by(|a, b| a.1 == b.1);
        if want.is_empty() {
            return Ok(());
        }
        let asks: Vec<&[u8]> = want.iter().map(|(_, h)| h.as_ref()).collect();
        let got = self.overlay.multi_get(&asks).await?;
        for ((prefix, _), value) in want.into_iter().zip(got) {
            let header = match value {
                Some(v) => Header::decode(&v)?,
                None => Header::default(),
            };
            self.headers.insert(
                prefix,
                Cached {
                    header,
                    dirty: false,
                },
            );
        }
        Ok(())
    }

    /// The header of a loaded key.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn header(&self, group: KeyGroup, key: &[u8]) -> Result<&Header> {
        self.headers
            .get(key_prefix(group, key).as_slice())
            .map(|c| &c.header)
            .ok_or_else(not_loaded)
    }

    fn cached(&mut self, prefix: &[u8]) -> Result<&mut Cached> {
        self.headers.get_mut(prefix).ok_or_else(not_loaded)
    }

    /// Adds a row at `(sort, next_seq)` and returns its `seq` (list rows, design D1).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn append(
        &mut self,
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<u64> {
        let prefix = key_prefix(group, key);
        let c = self.cached(&prefix)?;
        let seq = c.header.next_seq;
        c.header.next_seq += 1;
        let row = make_row(sort, seq, value);
        self.insert(&prefix, row)?;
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
        group: KeyGroup,
        key: &[u8],
        sort: &[u8],
        value: RowValue,
    ) -> Result<Option<Row>> {
        let prefix = key_prefix(group, key);
        let old = self.find(&prefix, sort).await?;
        let seq = match &old {
            Some(old) => {
                self.remove(&prefix, old)?;
                old.seq
            }
            None if sort.len() > SORT_CUT_BYTES => {
                let c = self.cached(&prefix)?;
                c.header.next_seq += 1;
                c.header.next_seq - 1
            }
            None => 0,
        };
        self.insert(&prefix, make_row(sort, seq, value))?;
        Ok(old)
    }

    /// The entry whose full `sort` is `sort` (as [`WideKeyState::upsert`] finds it).
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded.
    pub async fn get(&self, group: KeyGroup, key: &[u8], sort: &[u8]) -> Result<Option<Row>> {
        self.find(&key_prefix(group, key), sort).await
    }

    async fn find(&self, prefix: &[u8], sort: &[u8]) -> Result<Option<Row>> {
        let c = self.headers.get(prefix).ok_or_else(not_loaded)?;
        let (cut, was_cut) = cut_sort(sort);
        if let Form::Inline(rows) = &c.header.form {
            return Ok(rows
                .iter()
                .find(|r| r.full_sort() == sort && (was_cut || r.seq == 0))
                .cloned());
        }
        if !was_cut {
            let k = row_key(prefix, cut, 0);
            let marker = marker_key(&k);
            let mut got = self.overlay.multi_get(&[&k, &marker]).await?.into_iter();
            let (row, marker) = (got.next().flatten(), got.next().flatten());
            let Some(v) = row else {
                return Ok(None);
            };
            let mut row = decode_row(prefix, &k, &v)?;
            row.value.matched = marker.is_some();
            return Ok(Some(row));
        }
        let from = rows_from(prefix, cut);
        let mut to = from.clone();
        to.extend_from_slice(&[0xFF; 9]);
        let mut entries = self.overlay.scan_all(&from, &to).await?.into_iter();
        while let Some((k, v)) = entries.next() {
            if v.is_empty() {
                continue;
            }
            let mut row = decode_row(prefix, &k, &v)?;
            if row.full_sort() == sort {
                // A row's marker is the entry after it.
                row.value.matched = entries.next().is_some_and(|(m, _)| m == marker_key(&k));
                return Ok(Some(row));
            }
        }
        Ok(None)
    }

    fn insert(&mut self, prefix: &[u8], row: Row) -> Result<()> {
        self.topk.observe(prefix, 1);
        let inline_limit = self.limits.inline_bytes;
        let c = self.headers.get_mut(prefix).ok_or_else(not_loaded)?;
        c.dirty = true;
        let h = &mut c.header;
        h.rows += 1;
        h.bytes += row.size();
        if let Some(e) = row.value.expiry {
            h.expiry = Some(h.expiry.map_or(e, |old| old.min(e)));
        }
        match &mut h.form {
            Form::Inline(rows) => {
                let at = rows.partition_point(|r| sort_order(r, &row.sort, row.seq).is_lt());
                rows.insert(at, row);
                if h.bytes >= inline_limit {
                    let Form::Inline(rows) = std::mem::replace(&mut h.form, Form::Rows) else {
                        return Ok(());
                    };
                    for r in rows {
                        put_row(&mut self.overlay, prefix, r);
                    }
                }
            }
            Form::Rows => put_row(&mut self.overlay, prefix, row),
        }
        Ok(())
    }

    fn remove(&mut self, prefix: &[u8], row: &Row) -> Result<bool> {
        let c = self.headers.get_mut(prefix).ok_or_else(not_loaded)?;
        let h = &mut c.header;
        let size = match &mut h.form {
            Form::Inline(rows) => {
                let Ok(at) = rows.binary_search_by(|r| sort_order(r, &row.sort, row.seq)) else {
                    return Ok(false);
                };
                let gone = rows.remove(at);
                h.expiry = rows.iter().filter_map(|r| r.value.expiry).min();
                gone.size()
            }
            Form::Rows => {
                let k = row_key(prefix, &row.sort, row.seq);
                if row.value.matched {
                    self.overlay.delete(marker_key(&k));
                }
                self.overlay.delete(k);
                row.size()
            }
        };
        h.rows = h.rows.saturating_sub(1);
        h.bytes = h.bytes.saturating_sub(size);
        c.dirty = true;
        Ok(true)
    }

    /// Deletes `row` (as a read returned it). Returns whether an inline key held it; a key in
    /// rows form takes the delete as it is, so `row` must be one of its rows.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn delete(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<bool> {
        self.remove(&key_prefix(group, key), row)
    }

    /// Marks a join row matched: the row's bit when inline, else a marker entry (design D1).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn set_matched(&mut self, group: KeyGroup, key: &[u8], row: &Row) -> Result<()> {
        let prefix = key_prefix(group, key);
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
                self.overlay.put(marker_key(&k), Bytes::new());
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
        group: KeyGroup,
        key: &[u8],
        from: Option<&[u8]>,
        cursor: Option<Bytes>,
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        let prefix = key_prefix(group, key);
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
        let (mut out, next) = self.read_chunk(&prefix, &start, budget).await?;
        out.retain(|r| keep(r));
        Ok((out, next))
    }

    /// One chunk of a rows-form key's rows from `start`, markers folded into their rows' matched
    /// bit (a marker that would start the next chunk is taken into this one).
    async fn read_chunk(
        &self,
        prefix: &[u8],
        start: &[u8],
        budget: usize,
    ) -> Result<(Vec<Row>, Option<Bytes>)> {
        let (entries, mut next) = self.overlay.scan(start, &rows_end(prefix), budget).await?;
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

    /// The key's first row in `(sort, seq)` order.
    ///
    /// # Errors
    /// As [`WideKeyState::rows`].
    pub async fn first_row(&self, group: KeyGroup, key: &[u8]) -> Result<Option<Row>> {
        let (rows, _) = self.rows(group, key, None, None, 0).await?;
        Ok(rows.into_iter().next())
    }

    /// Evicts the key's rows with `sort` below `bound` (an uncut `sort`, such as an event time):
    /// one `delete_range`. The rows are read first so that the header's counters stay exact; the
    /// header's expiry becomes the first remaining row's. Returns the rows evicted.
    ///
    /// # Errors
    /// The handle's read error; `INTERNAL_ERROR` when the key's header is not loaded or `bound`
    /// is longer than a row key's `sort`.
    pub async fn evict_below(&mut self, group: KeyGroup, key: &[u8], bound: &[u8]) -> Result<u64> {
        if bound.len() > SORT_CUT_BYTES {
            return Err(internal(format!(
                "wide-key eviction bound of {} bytes is longer than {SORT_CUT_BYTES}",
                bound.len()
            )));
        }
        let prefix = key_prefix(group, key);
        let c = self.cached(&prefix)?;
        if let Form::Inline(rows) = &mut c.header.form {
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
            return Ok(gone);
        }
        let from = rows_from(&prefix, &[]);
        let to = rows_from(&prefix, bound);
        let mut gone = 0;
        let mut freed = 0;
        // The counters need every evicted row, read in chunks: they may be most of a wide key.
        let mut at = Some(Bytes::copy_from_slice(&from));
        while let Some(start) = at {
            let (chunk, next) = self.overlay.scan(&start, &to, EVICT_CHUNK_BYTES).await?;
            for (k, v) in chunk {
                if !v.is_empty() {
                    gone += 1;
                    freed += decode_row(&prefix, &k, &v)?.size();
                }
            }
            at = next;
        }
        self.overlay.delete_range(&from, &to);
        let first = self.first_row(group, key).await?;
        let c = self.cached(&prefix)?;
        c.header.rows = c.header.rows.saturating_sub(gone);
        c.header.bytes = c.header.bytes.saturating_sub(freed);
        c.header.expiry = first.and_then(|r| r.value.expiry);
        c.dirty = true;
        Ok(gone)
    }

    /// Deletes the key: its header and every row (one `delete_range`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the key's header is not loaded.
    pub fn clear(&mut self, group: KeyGroup, key: &[u8]) -> Result<()> {
        let prefix = key_prefix(group, key);
        let c = self.cached(&prefix)?;
        let was_rows = matches!(c.header.form, Form::Rows);
        c.header = Header::default();
        c.dirty = false;
        if was_rows {
            self.overlay
                .delete_range(&rows_from(&prefix, &[]), &rows_end(&prefix));
        }
        self.overlay.delete(header_key(group, key));
        Ok(())
    }

    /// The barrier (design D2): moves the rows of every key written this epoch that is under the
    /// move-back limit into its header, writes the headers, reports wide and hot keys, and
    /// forgets the loaded headers.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn barrier(&mut self) -> Result<BarrierReport> {
        let mut report = BarrierReport {
            hot: self.topk.top(),
            ..BarrierReport::default()
        };
        self.topk.reset();
        let headers = std::mem::take(&mut self.headers);
        for (prefix, mut c) in headers {
            if !c.dirty {
                continue;
            }
            let h = &mut c.header;
            if matches!(h.form, Form::Rows) && h.bytes < self.limits.back_inline_bytes {
                let mut rows = Vec::new();
                let mut cursor = None;
                // Under the move-back limit: one chunk in practice.
                loop {
                    let start = cursor.unwrap_or_else(|| Bytes::from(rows_from(&prefix, &[])));
                    let (chunk, next) = self.read_chunk(&prefix, &start, 64 * 1024).await?;
                    rows.extend(chunk);
                    match next {
                        Some(n) => cursor = Some(n),
                        None => break,
                    }
                }
                self.overlay
                    .delete_range(&rows_from(&prefix, &[]), &rows_end(&prefix));
                h.expiry = rows.iter().filter_map(|r| r.value.expiry).min();
                h.form = Form::Inline(rows);
                report.moved_inline += 1;
            }
            if h.rows >= self.limits.report_rows || h.bytes >= self.limits.report_bytes {
                report.wide.push(WideKey {
                    prefix: prefix.clone(),
                    rows: h.rows,
                    bytes: h.bytes,
                });
            }
            let mut hk = prefix.to_vec();
            hk.push(crate::wide::encode::HEADER_TAG);
            if h.rows == 0 {
                self.overlay.delete(Bytes::from(hk));
            } else {
                self.overlay.put(Bytes::from(hk), h.encode());
            }
        }
        report.wide.sort_by(|a, b| a.prefix.cmp(&b.prefix));
        Ok(report)
    }

    /// Flushes the handle's buffered writes.
    ///
    /// # Errors
    /// The handle's flush error.
    pub async fn flush(&mut self) -> Result<()> {
        self.overlay.flush().await
    }

    /// A barrier, then the commit of `epoch`.
    ///
    /// # Errors
    /// The handle's read or commit error.
    pub async fn commit_epoch(&mut self, epoch: EpochId) -> Result<(StateSnapshot, BarrierReport)> {
        let report = self.barrier().await?;
        let snapshot = self.overlay.commit_epoch(epoch).await?;
        Ok((snapshot, report))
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

fn put_row(overlay: &mut Overlay, prefix: &[u8], row: Row) {
    let k = row_key(prefix, &row.sort, row.seq);
    let matched = row.value.matched;
    let stored = RowValue {
        matched: false,
        ..row.value
    };
    if matched {
        overlay.put(marker_key(&k), Bytes::new());
    }
    overlay.put(k, stored.encode());
}

fn not_loaded() -> krishiv_common::error::KrishivError {
    internal("wide-key header used before load_headers".to_owned())
}
