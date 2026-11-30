// SPDX-License-Identifier: Apache-2.0
//! Looking rows up: the local and all-partition probes and find-or-insert.

use super::*;

impl RowTable {
    /// The row of each row of `keys`, inserting new groups.
    pub(super) fn lookup(&mut self, keys: &EncodedKeys, refs: &mut Vec<u32>) -> Result<()> {
        let (hashes, heap) = (keys.hashes(), keys.heap());
        match self.mode {
            Mode::Append => {
                self.unique &= keys.is_empty();
                // A batch with no two equal neighbouring hashes has no run:
                // every row pushes, with no run check carried across
                // `push` (TPC-H q13 SF100: the check cost 2.3% of its
                // instructions on input without runs).
                if !hashes.windows(2).any(|w| w[0] == w[1]) {
                    for (k, &h) in hashes.iter().enumerate() {
                        let r = self.push(keys.row(k), heap, h)?;
                        refs.push(r);
                    }
                    return Ok(());
                }
                // A row equal to the one before takes its row: a run of
                // one key makes one row (the batch's first row always
                // pushes; a run across batches makes two, merged later).
                // Fixed-width keys compare word-wise; view keys by bytes
                // (equal long values at other heap offsets only push again).
                let (stride, views) = (self.stride, self.views.is_some());
                let mut prev: Option<(u64, &[u8], u32)> = None;
                for (k, &h) in hashes.iter().enumerate() {
                    let key = keys.row(k);
                    if let Some((ph, pkey, pr)) = prev
                        && ph == h
                        && if views {
                            pkey == key
                        } else {
                            same_key(pkey, key, stride)
                        }
                    {
                        refs.push(pr);
                        continue;
                    }
                    let r = self.push(key, heap, h)?;
                    prev = Some((h, key, r));
                    refs.push(r);
                }
            }
            Mode::Fixed { limit } => {
                if !self.probe_local(keys, refs, limit)? {
                    self.probe_all(keys, refs, limit)?;
                }
            }
            Mode::Grow => {
                if !self.probe_local(keys, refs, usize::MAX)? {
                    self.probe_all(keys, refs, usize::MAX)?;
                }
            }
        }
        Ok(())
    }

    /// [`find_or_insert`](Self::find_or_insert) for every row of `keys`, in
    /// one loop per key shape: the probe's compare of fixed-width keys has
    /// no view branch, so it stays small enough to inline.
    pub(super) fn probe_all(
        &mut self,
        keys: &EncodedKeys,
        refs: &mut Vec<u32>,
        limit: usize,
    ) -> Result<()> {
        let mut count = ProbeCount::default();
        let fixed = if self.views.is_none() && crate::rows::k1_on() {
            self.stride
        } else {
            0
        };
        match (self.views.is_some(), self.probes.is_some()) {
            (false, false) if fixed == 16 => {
                self.probe_rows::<false, false, 16>(keys, refs, limit, &mut count)?;
            }
            (false, false) if fixed == 24 => {
                self.probe_rows::<false, false, 24>(keys, refs, limit, &mut count)?;
            }
            (true, false) => self.probe_rows::<true, false, 0>(keys, refs, limit, &mut count)?,
            (false, false) => self.probe_rows::<false, false, 0>(keys, refs, limit, &mut count)?,
            (true, true) => self.probe_rows::<true, true, 0>(keys, refs, limit, &mut count)?,
            (false, true) => self.probe_rows::<false, true, 0>(keys, refs, limit, &mut count)?,
        }
        if let Some(totals) = &self.probes
            && count.lookups > 0
        {
            totals.add(&count);
        }
        Ok(())
    }

    /// The loop of [`probe_all`](Self::probe_all) for one key shape;
    /// `COUNT` adds each lookup's key comparisons to `count`.
    ///
    /// The index's control bytes are mostly cached, the rows it points to
    /// are not (TPC-DS q22: 29% of the probe in the key compare). So each
    /// [`PREFETCH_ROWS`] rows' first tag-matching rows are prefetched
    /// before the rows are resolved in order; a candidate that an insert or
    /// a clear in between made stale is only a wasted prefetch.
    pub(super) fn probe_rows<const VIEWS: bool, const COUNT: bool, const S: usize>(
        &mut self,
        keys: &EncodedKeys,
        refs: &mut Vec<u32>,
        limit: usize,
        count: &mut ProbeCount,
    ) -> Result<()> {
        let (hashes, heap) = (keys.hashes(), keys.heap());
        let mut gs = [0_u64; PREFETCH_ROWS];
        // The previous row's hash, key and row: a row equal to it takes its
        // row without a lookup (input clustered by the key).
        let mut prev: Option<(u64, &[u8], u32)> = None;
        for (c, chunk) in hashes.chunks(PREFETCH_ROWS).enumerate() {
            for (g, &h) in gs.iter_mut().zip(chunk) {
                *g = fin(h, self.gseed);
            }
            let gs = &gs[..chunk.len()];
            if self.index.len() > PREFETCH_ROWS {
                let mut last = prev.map(|(h, ..)| h);
                for (&h, &g) in chunk.iter().zip(gs) {
                    if last == Some(h) {
                        continue;
                    }
                    last = Some(h);
                    if let Some(&r) = self.index.find(g, |_| true) {
                        prefetch_read(row_at(&self.parts, self.stride, self.refs, r), 0);
                    }
                }
            }
            for (i, (&h, &g)) in chunk.iter().zip(gs).enumerate() {
                let k = c * PREFETCH_ROWS + i;
                let key = keys.row(k);
                if let Some((ph, pkey, pr)) = prev
                    && ph == h
                    && (if S > 0 {
                        same_key_n::<S>(pkey, key)
                    } else {
                        pkey == key
                    })
                {
                    refs.push(pr);
                    continue;
                }
                let r =
                    self.find_or_insert_n::<VIEWS, COUNT, S>(key, heap, (h, g), limit, count)?;
                prev = Some((h, key, r));
                refs.push(r);
            }
        }
        Ok(())
    }

    /// The row of key row `key` (with hash `h` and index hash
    /// `g = fin(h, gseed)`; its long values in
    /// `key_heap`), inserting it if new; an index holding `limit` keys is
    /// cleared before it takes another (the rows stay: a key seen again
    /// gets a new row). `VIEWS`: the layout has string or binary views;
    /// `COUNT`: the lookup's key comparisons are added to `count`.
    #[inline(always)]
    pub(super) fn find_or_insert<const VIEWS: bool, const COUNT: bool>(
        &mut self,
        key: &[u8],
        key_heap: &[u8],
        hg: (u64, u64),
        limit: usize,
        count: &mut ProbeCount,
    ) -> Result<u32> {
        self.find_or_insert_n::<VIEWS, COUNT, 0>(key, key_heap, hg, limit, count)
    }

    /// [`find_or_insert`](Self::find_or_insert) for rows of a constant
    /// stride `S` (0: the table's stride): the compare is `S / 8` word
    /// compares with no loop (K1 step 2a prototype).
    #[inline(always)]
    pub(super) fn find_or_insert_n<const VIEWS: bool, const COUNT: bool, const S: usize>(
        &mut self,
        key: &[u8],
        key_heap: &[u8],
        (h, g): (u64, u64),
        limit: usize,
        count: &mut ProbeCount,
    ) -> Result<u32> {
        let Self {
            parts,
            sketches,
            groups,
            index,
            unique,
            abandons,
            stride,
            gseed,
            bits,
            refs,
            views,
            adapt,
            ..
        } = self;
        let (stride, gseed) = (*stride, *gseed);
        // A lookup first (hashbrown inlines `find`; most rows are hits),
        // then an insert on a miss.
        let mut compares = 0_u64;
        let found = index
            .find(g, |&r| {
                if COUNT {
                    compares += 1;
                }
                match views {
                    Some(l) if VIEWS => {
                        let (row, heap) = row_heap_at(parts, stride, *refs, r);
                        !row.is_empty() && l.eq(row, heap, key, key_heap)
                    }
                    _ if S > 0 => same_key_n::<S>(row_at(parts, S, *refs, r), key),
                    _ => same_key(row_at(parts, stride, *refs, r), key, stride),
                }
            })
            .copied();
        if COUNT {
            count.add(compares);
        }
        if let Some(r) = found {
            return Ok(r);
        }
        let r = if S > 0 {
            push_row_n::<S>(parts, sketches, groups, (*bits, *refs), key, h)?
        } else {
            let shape = (stride, *bits, *refs, views.as_ref());
            push_row(parts, sketches, groups, shape, (key, key_heap), h)?
        };
        if index.len() >= limit {
            index.clear();
            *unique = false;
            if let Some(a) = adapt {
                a.filled = true;
            }
            if let Some(c) = abandons {
                c.fetch_add(1, Ordering::Relaxed);
            }
        }
        let refs = *refs;
        index.insert_unique(g, r, |&o| {
            fin(word(row_at(parts, stride, refs, o), 0), gseed)
        });
        Ok(r)
    }

    pub(super) fn push(&mut self, key: &[u8], key_heap: &[u8], h: u64) -> Result<u32> {
        push_row(
            &mut self.parts,
            &mut self.sketches,
            &mut self.groups,
            (self.stride, self.bits, self.refs, self.views.as_ref()),
            (key, key_heap),
            h,
        )
    }
}

/// [`push_row`] for a table without views whose stride is the constant
/// `S`: the key row is copied as one `S`-byte chunk (K1 step 2b
/// prototype).
#[inline(always)]
fn push_row_n<const S: usize>(
    parts: &mut [Part],
    sketches: &mut Option<Vec<Hll>>,
    groups: &mut usize,
    (bits, refs): (u32, Refs),
    key: &[u8],
    h: u64,
) -> Result<u32> {
    let p = part_of(h, bits);
    let part = parts
        .get_mut(p)
        .ok_or_else(|| internal(format!("radix partition {p} out of range")))?;
    let row = part.rows.len() / S;
    if row > refs.mask() as usize {
        return Err(unsupported(format!(
            "more than 2^{} groups in one radix partition of an aggregation table",
            refs.row_bits()
        )));
    }
    let key = key
        .first_chunk::<S>()
        .ok_or_else(|| internal("a key row shorter than the stride".to_owned()))?;
    part.rows.extend_from_slice(key);
    if let Some(s) = sketches.as_mut().and_then(|s| s.get_mut(p)) {
        s.add(h);
    }
    *groups += 1;
    Ok(refs.make(p, row))
}

/// Whether the first `S` bytes of `row` and `key` are equal, as `S / 8`
/// word compares (`S` a multiple of 8; a shorter slice is unequal).
#[inline(always)]
fn same_key_n<const S: usize>(row: &[u8], key: &[u8]) -> bool {
    match (row.first_chunk::<S>(), key.first_chunk::<S>()) {
        (Some(a), Some(b)) => {
            let (a, _) = a.as_chunks::<8>();
            let (b, _) = b.as_chunks::<8>();
            a.iter().zip(b).fold(true, |eq, (x, y)| {
                eq & (u64::from_ne_bytes(*x) == u64::from_ne_bytes(*y))
            })
        }
        _ => false,
    }
}
