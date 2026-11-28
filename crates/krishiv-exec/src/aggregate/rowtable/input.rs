// SPDX-License-Identifier: Apache-2.0
//! A1 (design `P3-perf3-A1-encode-on-insert`): an input batch with long
//! string keys is hashed from its columns and looked up against the stored
//! rows without encoding its own; a row is written only for a new group.

use super::*;

impl RowTable {
    /// Turns A1 (looking input batches up from their columns) on or off.
    #[must_use]
    pub(crate) fn with_encode_on_insert(mut self, on: bool) -> Self {
        self.encode_on_insert = on;
        self
    }

    /// A batch prepared from its columns, applied in append mode: encoded
    /// now.
    pub(super) fn lookup_late(&mut self, cols: &[ArrayRef], refs: &mut Vec<u32>) -> Result<()> {
        let late = layout(&self.core)?.encode(cols)?;
        self.lookup(&late, refs)
    }

    /// A1: prepares an input batch from its key columns, hashing them and
    /// encoding no row (`None`: the batch is encoded as before). Taken
    /// only by an input batch of a table whose next mode keeps an index
    /// (Fixed or Grow), after a batch that inserted little, whose layout
    /// has views and whose keys hold a long value.
    pub(super) fn prepare_input(
        &self,
        b: &Batch,
        keys: &[ArrayRef],
        states: bool,
    ) -> Result<Option<RowPrepared>> {
        if states
            || !self.encode_on_insert
            || !self.insert_light
            || self.views.is_none()
            || matches!(self.next_mode(), Mode::Append)
        {
            return Ok(None);
        }
        let l = layout(&self.core)?;
        let input = l.key_input(keys)?;
        if !input.has_long(l) {
            return Ok(None);
        }
        let hashed = l.hash_columns(&input);
        let mut counts = [0; PARTS];
        let mut heap_counts = vec![0; PARTS];
        for (k, &h) in hashed.hashes().iter().enumerate() {
            let part = if self.bits == 0 {
                0
            } else {
                part_of(h, self.bits)
            };
            counts[part] += 1;
            heap_counts[part] += input.long_bytes(l, k);
        }
        Ok(Some(RowPrepared {
            local: None,
            keys: hashed,
            counts,
            heap_counts,
            cols: b.data().columns().to_vec(),
            weights: b.weights().clone(),
            states,
            key_cols: Some(keys.to_vec()),
        }))
    }
    /// [`lookup`](Self::lookup) of an input batch from its key columns
    /// (`keys` holds their hashes only): a row is written only for a new
    /// group. Fixed or Grow mode.
    pub(super) fn lookup_input(
        &mut self,
        keys: &EncodedKeys,
        cols: &[ArrayRef],
        refs: &mut Vec<u32>,
    ) -> Result<()> {
        let limit = match self.mode {
            Mode::Fixed { limit } => limit,
            Mode::Grow => usize::MAX,
            Mode::Append => return Err(internal("an input lookup in append mode".to_owned())),
        };
        let l = self
            .views
            .clone()
            .ok_or_else(|| internal("an input lookup without a view layout".to_owned()))?;
        let input = l.key_input(cols)?;
        let hashes = keys.hashes();
        let mut count = ProbeCount::default();
        let mut gs = [0_u64; PREFETCH_ROWS];
        let mut prev: Option<(u64, u32)> = None;
        for (c, chunk) in hashes.chunks(PREFETCH_ROWS).enumerate() {
            for (g, &h) in gs.iter_mut().zip(chunk) {
                *g = fin(h, self.gseed);
            }
            let gs = &gs[..chunk.len()];
            if self.index.len() > PREFETCH_ROWS {
                let mut last = prev.map(|(h, _)| h);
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
                if let Some((ph, pr)) = prev
                    && ph == h
                {
                    let (row, heap) = row_heap_at(&self.parts, self.stride, self.refs, pr);
                    if !row.is_empty() && l.eq_input(row, heap, &input, k, h) {
                        refs.push(pr);
                        continue;
                    }
                }
                let r = self.find_or_insert_input(&l, &input, k, (h, g), limit, &mut count)?;
                prev = Some((h, r));
                refs.push(r);
            }
        }
        if let Some(totals) = &self.probes
            && count.lookups > 0
        {
            totals.add(&count);
        }
        Ok(())
    }

    /// [`find_or_insert`](Self::find_or_insert) for input row `k`.
    #[inline(always)]
    fn find_or_insert_input(
        &mut self,
        l: &RowLayout,
        input: &KeyInput<'_>,
        k: usize,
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
            adapt,
            clears,
            probes,
            ..
        } = self;
        let (stride, gseed) = (*stride, *gseed);
        let mut compares = 0_u64;
        let found = index
            .find(g, |&r| {
                if probes.is_some() {
                    compares += 1;
                }
                let (row, heap) = row_heap_at(parts, stride, *refs, r);
                !row.is_empty() && l.eq_input(row, heap, input, k, h)
            })
            .copied();
        if probes.is_some() {
            count.add(compares);
        }
        if let Some(r) = found {
            return Ok(r);
        }
        let r = push_input_row(
            parts,
            sketches,
            groups,
            (stride, *bits, *refs),
            l,
            input,
            k,
            h,
        )?;
        if index.len() >= limit {
            index.clear();
            *clears += 1;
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
}

/// [`push_row`] for input row `k` of `input`: the row is written straight
/// into its partition.
#[expect(clippy::too_many_arguments, reason = "one row's inputs")]
#[inline]
pub(super) fn push_input_row(
    parts: &mut [Part],
    sketches: &mut Option<Vec<Hll>>,
    groups: &mut usize,
    (stride, bits, refs): (usize, u32, Refs),
    l: &RowLayout,
    input: &KeyInput<'_>,
    k: usize,
    h: u64,
) -> Result<u32> {
    let p = part_of(h, bits);
    let part = parts
        .get_mut(p)
        .ok_or_else(|| internal(format!("radix partition {p} out of range")))?;
    let row = part.rows.len() / stride;
    if row > refs.mask() as usize {
        return Err(unsupported(format!(
            "more than 2^{} groups in one radix partition of an aggregation table",
            refs.row_bits()
        )));
    }
    l.push_input(input, k, h, &mut part.rows, &mut part.heap)?;
    if let Some(s) = sketches.as_mut().and_then(|s| s.get_mut(p)) {
        s.add(h);
    }
    *groups += 1;
    Ok(refs.make(p, row))
}
