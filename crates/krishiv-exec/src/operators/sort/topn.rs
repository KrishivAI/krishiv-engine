// SPDX-License-Identifier: Apache-2.0
//! `ORDER BY … LIMIT k [OFFSET m]` as a bounded breaker.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{Array, Int64Array};
use arrow_row::Rows;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_io::{FilterId, KeyFilter};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::bound::TopBound;
use super::finalized;
use super::keys::{KeyEncoder, SortKey};
use super::merge::interleave_batches;
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::join::compact_views;
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus, Source};
use crate::operators::{global_ref, local_mut};
use crate::sync::{Mutex, lock};
use crate::values::ValueService;

/// The rows kept so far, sorted, with their key rows.
#[derive(Debug)]
struct Top {
    batch: Batch,
    rows: Rows,
    reservations: Vec<Reservation>,
}

impl Top {
    fn len(&self) -> usize {
        self.batch.num_rows()
    }

    fn bytes(batch: &Batch, rows: &Rows) -> usize {
        batch.data().get_array_memory_size() + rows.size()
    }
}

/// Keeps the first `offset + limit` rows of its input in key order, so it
/// never holds more than that many rows (plus the batch being sunk), and
/// emits rows `offset..offset + limit` of them. The planner uses it for
/// `ORDER BY … LIMIT` up to [`TopN::MAX_ROWS`] rows and a [`Sort`](super::Sort)
/// with a `Limit` above.
///
/// **Per batch** the sink compares every row with the current `k`-th row
/// and merges only the rows that beat it, so most batches of a long input
/// cost one comparison per row; a batch with candidates costs
/// `O(k + c log c)`. Ties keep the earlier row, so within one driver the
/// output is the stable sort's prefix. Drivers merge their tops in
/// `combine`.
///
/// **Bound** ([`Self::with_bound`]): a driver holding `offset + limit` rows
/// offers the first key of its last row to the scans below, as a runtime
/// filter. Any driver's last row bounds the whole top-N, because the global
/// last row is no worse. Ties pass, since the sink only drops strictly later
/// rows.
///
/// **Weights:** defined for insert-only input; weighted (change stream)
/// input is rejected with `KRISHIV_UNSUPPORTED_FEATURE` (incremental top-N
/// over a change stream needs retraction-aware state).
#[derive(Debug)]
pub struct TopN {
    schema: SchemaRef,
    encoder: Arc<KeyEncoder>,
    offset: usize,
    keep: usize,
    max_retained: AtomicU64,
    first_key: Option<SortKey>,
    bound: Option<(Arc<dyn ValueService>, FilterId)>,
    /// The bound a grouped aggregate below tests its output against.
    output_bound: Option<Arc<TopBound>>,
}

impl TopN {
    /// The largest `offset + limit` a `TopN` keeps; beyond it, plan a sort
    /// and a limit.
    pub const MAX_ROWS: usize = 1 << 16;

    /// `ORDER BY keys LIMIT limit OFFSET offset` over batches of `schema`.
    ///
    /// # Errors
    /// As [`Sort::new`](super::Sort::new); `INTERNAL_ERROR` for no keys (a
    /// limit without an order is a `Limit`), or if `offset + limit` exceeds
    /// [`Self::MAX_ROWS`].
    pub fn new(schema: SchemaRef, keys: &[SortKey], offset: usize, limit: usize) -> Result<Self> {
        if keys.is_empty() {
            return Err(internal("a TopN needs at least one key".to_owned()));
        }
        let keep = offset
            .checked_add(limit)
            .filter(|k| *k <= Self::MAX_ROWS)
            .ok_or_else(|| {
                internal(format!(
                    "TopN keeps at most {} rows; plan a Sort and a Limit for OFFSET {offset} LIMIT {limit}",
                    Self::MAX_ROWS
                ))
            })?;
        Ok(Self {
            encoder: KeyEncoder::new(&schema, keys)?,
            schema,
            offset,
            keep,
            max_retained: AtomicU64::new(0),
            first_key: keys.first().copied(),
            bound: None,
            output_bound: None,
        })
    }

    /// The same top-N, offering its bound on the first key as filter `id`.
    #[must_use]
    pub fn with_bound(mut self, values: Arc<dyn ValueService>, id: FilterId) -> Self {
        self.bound = Some((values, id));
        self
    }

    /// The same top-N, offering the first key of the last row it keeps to
    /// `bound`, which the grouped aggregate below tests (`bound.rs`). The
    /// first key must be a 64-bit integer column.
    #[must_use]
    pub(crate) fn with_output_bound(mut self, bound: Arc<TopBound>) -> Self {
        self.output_bound = Some(bound);
        self
    }

    /// Offers the first key of the last row of `batch` to the aggregate
    /// below, when that many rows are kept and the key isn't null.
    fn offer_output_bound(&self, batch: &Batch) -> Result<()> {
        let (Some(bound), Some(key)) = (&self.output_bound, self.first_key) else {
            return Ok(());
        };
        let rows = batch.num_rows();
        if rows < self.keep {
            return Ok(());
        }
        let column = batch
            .data()
            .columns()
            .get(key.column)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| {
                internal(format!(
                    "TopN key {} is not a 64-bit integer column",
                    key.column
                ))
            })?;
        if column.is_valid(rows - 1) {
            bound.offer(column.value(rows - 1));
        }
        Ok(())
    }

    /// Offers the first key of the last row of `batch`, when that many rows
    /// are kept and that key isn't the one `before` offered.
    fn offer_bound(&self, batch: &Batch, before: Option<&Top>) -> Result<()> {
        let (Some((values, id)), Some(key)) = (&self.bound, self.first_key) else {
            return Ok(());
        };
        let rows = batch.num_rows();
        if rows < self.keep {
            return Ok(());
        }
        let Some(column) = batch.data().columns().get(key.column) else {
            return Err(internal(format!("TopN key {} out of range", key.column)));
        };
        let last = column.slice(rows - 1, 1);
        // Only a later key of the same first key leaves the bound where it is.
        if let Some(top) = before.filter(|t| t.len() >= self.keep)
            && top
                .batch
                .data()
                .column(key.column)
                .slice(top.len() - 1, 1)
                .as_ref()
                == last.as_ref()
        {
            return Ok(());
        }
        if let Some(keys) = KeyFilter::top_n_bound(
            last.as_ref(),
            0,
            last.data_type(),
            key.descending,
            key.nulls_first,
        ) {
            values.tighten(*id, Arc::new(keys))?;
        }
        Ok(())
    }

    /// The most rows one driver's (or the combined) state held after a
    /// batch: at most `offset + limit`.
    pub fn max_retained_rows(&self) -> u64 {
        self.max_retained.load(Ordering::Relaxed)
    }

    /// The first `keep` rows of `a` merged with rows `b_idx` (sorted) of
    /// `b`; ties take `a` first.
    fn merge(
        &self,
        a: Option<&Top>,
        b: &Batch,
        b_rows: &Rows,
        b_idx: &[usize],
    ) -> Result<(Batch, Rows)> {
        let a_len = a.map_or(0, Top::len);
        let mut indices = Vec::with_capacity(self.keep.min(a_len + b_idx.len()));
        let (mut i, mut j) = (0, 0);
        while indices.len() < self.keep {
            let take_a = match (a.filter(|_| i < a_len), b_idx.get(j)) {
                (Some(a), Some(&bj)) => a.rows.row(i) <= b_rows.row(bj),
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            if take_a {
                indices.push((0, i));
                i += 1;
            } else {
                indices.push((1, b_idx[j]));
                j += 1;
            }
        }
        let mut rows = self.encoder.empty_rows(indices.len(), 0);
        for &(s, r) in &indices {
            match (s, a) {
                (0, Some(a)) => rows.push(a.rows.row(r)),
                _ => rows.push(b_rows.row(r)),
            }
        }
        let sources = match a {
            Some(a) => vec![a.batch.clone(), b.clone()],
            // Source 0 is never referenced without `a`.
            None => vec![b.clone(), b.clone()],
        };
        // `interleave` keeps the data buffers its views point into: a kept
        // row of a scan's batch would hold (and be charged for) a whole
        // decoded page per view column, and the tops of later merges every
        // page a kept row ever came from. Copy the kept strings out, but only
        // when the buffers are far larger than the rows (the rule of
        // `owned_rows`): kept rows compacted before, and only those, are not
        // copied again on every merge.
        let batch = interleave_batches(&self.schema, &sources, &indices)?;
        let batch = if batch.data().get_array_memory_size()
            > 2 * super::merge::data_bytes(&batch) + super::merge::SLICE_SLACK_BYTES
        {
            compact_views(batch)?
        } else {
            batch
        };
        Ok((batch, rows))
    }

    fn retained(&self, rows: usize) {
        self.max_retained.fetch_max(rows as u64, Ordering::Relaxed);
    }
}

struct TopLocal {
    top: Option<Top>,
    reservation: Option<Reservation>,
}

#[derive(Debug, Default)]
struct TopGlobal(Mutex<Option<Top>>);

impl Sink for TopN {
    fn name(&self) -> &'static str {
        "TopN"
    }

    /// Each driver keeps its own top rows; `combine` merges them, and under
    /// lanes it runs in lane order, so ties resolve the same at any thread count.
    fn lane_safe(&self) -> bool {
        true
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(TopGlobal::default()))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(TopLocal {
            top: None,
            reservation: Some(ctx.consumer().reservation()),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        if !input.is_unweighted() {
            return Err(KrishivUnsupportedFeature {
                feature: "ORDER BY … LIMIT over weighted (change stream) input".to_owned(),
            }
            .into());
        }
        if self.keep == 0 {
            return Ok(SinkStatus::Finished);
        }
        let l = local_mut::<TopLocal>(local, "TopN")?;
        let rows = self.encoder.encode(input.data())?;
        let threshold = l
            .top
            .as_ref()
            .filter(|t| t.len() >= self.keep)
            .map(|t| t.rows.row(t.len() - 1));
        let mut candidates: Vec<usize> = (0..input.num_rows())
            .filter(|&i| threshold.is_none_or(|t| rows.row(i) < t))
            .collect();
        if candidates.is_empty() {
            return Ok(SinkStatus::NeedMoreInput);
        }
        candidates.sort_unstable_by(|&a, &b| rows.row(a).cmp(&rows.row(b)).then(a.cmp(&b)));
        candidates.truncate(self.keep);
        let (batch, new_rows) = self.merge(l.top.as_ref(), &input, &rows, &candidates)?;
        let bytes = Top::bytes(&batch, &new_rows);
        // Reserve the new state before the old one goes.
        let mut reservation = match l.top.as_mut() {
            Some(t) => t.reservations.pop(),
            None => l.reservation.take(),
        }
        .ok_or_else(|| internal("TopN lost its reservation".to_owned()))?;
        let old = reservation.size();
        if reservation.try_grow(bytes).is_err() {
            match l.top.as_mut() {
                Some(t) => t.reservations.push(reservation),
                None => l.reservation = Some(reservation),
            }
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        reservation.shrink(old);
        self.retained(batch.num_rows());
        self.offer_bound(&batch, l.top.as_ref())?;
        self.offer_output_bound(&batch)?;
        l.top = Some(Top {
            batch,
            rows: new_rows,
            reservations: vec![reservation],
        });
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let g = global_ref::<TopGlobal>(global, "TopN")?;
        let l = local
            .downcast::<TopLocal>()
            .map_err(|_| internal("wrong local state for TopN".to_owned()))?;
        let Some(mine) = l.top else {
            return Ok(());
        };
        let mut shared = lock(&g.0);
        let Some(mut theirs) = shared.take() else {
            *shared = Some(mine);
            return Ok(());
        };
        let all: Vec<usize> = (0..mine.len()).collect();
        let (batch, rows) = self.merge(Some(&theirs), &mine.batch, &mine.rows, &all)?;
        // The merged rows are a subset of both states' rows, so both
        // drivers' reservations cover them until the source is done.
        theirs.reservations.extend(mine.reservations);
        self.retained(batch.num_rows());
        *shared = Some(Top {
            batch,
            rows,
            reservations: theirs.reservations,
        });
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        _global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// The source side: the kept rows from `offset`, in batches.
struct TopSource {
    top: Option<Top>,
    pos: usize,
    batch_rows: usize,
    started: bool,
}

impl Source for TopN {
    fn name(&self) -> &'static str {
        "TopN"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        finalized::<TopGlobal>(ctx, "TopN")
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        1
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(TopSource {
            top: None,
            pos: self.offset,
            batch_rows: ctx.query().config().batch_size.max(1),
            started: false,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        let next = (|| {
            let l = local_mut::<TopSource>(local, "TopN")?;
            if !l.started {
                l.started = true;
                l.top = lock(&global_ref::<TopGlobal>(global, "TopN")?.0).take();
            }
            let Some(top) = &l.top else {
                return Ok(None);
            };
            if l.pos >= top.len() {
                // Done: the kept rows and their memory go now.
                l.top = None;
                return Ok(None);
            }
            let n = l.batch_rows.min(top.len() - l.pos);
            let out = top.batch.slice(l.pos, n)?;
            l.pos += n;
            Ok(Some(out))
        })();
        Box::pin(std::future::ready(next))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::StringViewBuilder;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_types::batch::Batch;

    use super::super::bound::TopBound;
    use super::super::keys::SortKey;
    use super::{Top, TopN};

    fn batch(key: ArrayRef) -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            key.data_type().clone(),
            true,
        )]));
        Batch::new(RecordBatch::try_new(schema, vec![key]).unwrap())
    }

    #[test]
    fn an_output_bound_on_a_key_that_is_not_int64_is_an_internal_error() {
        let b = batch(Arc::new(Int32Array::from(vec![3, 1])));
        let top = TopN::new(b.data().schema(), &[SortKey::desc(0)], 0, 2)
            .unwrap()
            .with_output_bound(Arc::new(TopBound::new(true)));
        let err = top.offer_output_bound(&b).unwrap_err();
        assert!(
            err.to_string()
                .contains("TopN key 0 is not a 64-bit integer column"),
            "{err}"
        );
    }

    #[test]
    fn a_null_last_key_offers_no_bound() {
        let bound = Arc::new(TopBound::new(true));
        let b = batch(Arc::new(Int64Array::from(vec![Some(3), None])));
        let top = TopN::new(b.data().schema(), &[SortKey::desc(0)], 0, 2)
            .unwrap()
            .with_output_bound(Arc::clone(&bound));
        top.offer_output_bound(&b).unwrap();
        assert!(bound.test().is_none());
    }

    /// A batch of `n` rows: key `base + i`, a 64-byte string per row
    /// (`Utf8View`), all in one data buffer, as a decoded Parquet page's.
    fn wide(base: i64, n: usize) -> Batch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let keys = Int64Array::from_iter_values((0..n as i64).map(|i| base + i));
        let mut strings = StringViewBuilder::new().with_fixed_block_size(1 << 20);
        for i in 0..n {
            strings.append_value(format!("{i:064}"));
        }
        let strings = strings.finish();
        Batch::new(RecordBatch::try_new(schema, vec![Arc::new(keys), Arc::new(strings)]).unwrap())
    }

    /// The kept rows are charged for their own strings, not for the data
    /// buffers of every batch a kept row came from: two kept rows out of
    /// batches of 10,000 rows (~640 KB of strings each) stay a few KB, also
    /// when the drivers' tops are combined.
    #[test]
    fn kept_rows_do_not_hold_their_source_batches_view_buffers() {
        let first = wide(0, 10_000);
        let top = TopN::new(first.data().schema(), &[SortKey::asc(0)], 0, 2).unwrap();
        let mut kept: Option<Top> = None;
        for (i, b) in [first, wide(-10_000, 10_000), wide(-20_000, 10_000)]
            .into_iter()
            .enumerate()
        {
            let rows = top.encoder.encode(b.data()).unwrap();
            let (batch, rows) = top.merge(kept.as_ref(), &b, &rows, &[0, 1]).unwrap();
            let bytes = Top::bytes(&batch, &rows);
            assert!(bytes < 16 * 1024, "merge {i}: {bytes} bytes for 2 rows");
            kept = Some(Top {
                batch,
                rows,
                reservations: Vec::new(),
            });
        }
        let kept = kept.unwrap();
        let other = wide(-30_000, 10_000);
        let rows = top.encoder.encode(other.data()).unwrap();
        let (batch, rows) = top.merge(Some(&kept), &other, &rows, &[0, 1]).unwrap();
        assert!(Top::bytes(&batch, &rows) < 16 * 1024);
        let keys = batch.data().column(0).as_primitive::<Int64Type>();
        assert_eq!(keys.values(), &[-30_000, -29_999]);
        let strings = batch.data().column(1).as_string_view();
        assert_eq!(strings.value(1), format!("{:064}", 1));
    }

    /// The same for views inside a struct and a list: the kept rows do not
    /// keep the source batch's nested string buffers either.
    #[test]
    fn kept_rows_do_not_hold_nested_view_buffers() {
        use arrow_array::{Array, ListArray, StructArray};
        use arrow_buffer::OffsetBuffer;
        let n = 10_000;
        let strings = || {
            let mut b = StringViewBuilder::new().with_fixed_block_size(1 << 20);
            for i in 0..n {
                b.append_value(format!("{i:064}"));
            }
            Arc::new(b.finish()) as ArrayRef
        };
        let inner = Arc::new(Field::new("s", DataType::Utf8View, false));
        let item = Arc::new(Field::new("item", DataType::Utf8View, false));
        let st =
            StructArray::try_new(vec![Arc::clone(&inner)].into(), vec![strings()], None).unwrap();
        let list = ListArray::try_new(
            Arc::clone(&item),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, n)),
            strings(),
            None,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("st", st.data_type().clone(), false),
            Field::new("l", list.data_type().clone(), false),
        ]));
        let keys = Int64Array::from_iter_values(0..n as i64);
        let b = Batch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(keys), Arc::new(st), Arc::new(list)],
            )
            .unwrap(),
        );
        let top = TopN::new(schema, &[SortKey::asc(0)], 0, 2).unwrap();
        let rows = top.encoder.encode(b.data()).unwrap();
        let (batch, rows) = top.merge(None, &b, &rows, &[0, 1]).unwrap();
        let bytes = Top::bytes(&batch, &rows);
        assert!(bytes < 16 * 1024, "{bytes} bytes for 2 rows");
        let st = batch.data().column(1).as_struct();
        assert_eq!(st.column(0).as_string_view().value(0), format!("{:064}", 0));
        let l = batch.data().column(2).as_list::<i32>();
        assert_eq!(l.value(1).as_string_view().value(0), format!("{:064}", 1));
    }

    /// Rows whose buffers are already about their size are not copied again
    /// on a merge: the kept strings stay in the buffers they arrived in.
    #[test]
    fn compact_rows_are_not_copied_again() {
        use arrow_array::StringViewArray;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let strings =
            StringViewArray::from_iter_values([format!("{:064}", 0), format!("{:064}", 1)]);
        let buffer = strings.data_buffers()[0].as_ptr();
        let b = Batch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![0, 1])), Arc::new(strings)],
            )
            .unwrap(),
        );
        let top = TopN::new(schema, &[SortKey::asc(0)], 0, 2).unwrap();
        let rows = top.encoder.encode(b.data()).unwrap();
        let (batch, _) = top.merge(None, &b, &rows, &[0, 1]).unwrap();
        let kept = batch.data().column(1).as_string_view();
        assert_eq!(kept.data_buffers()[0].as_ptr(), buffer);
        assert_eq!(kept.value(1), format!("{:064}", 1));
    }
}

/// The estimated memory of a `TopN` (MEM-EST, design 4.2) keeping `keep`
/// (`offset + limit`, at most [`TopN::MAX_ROWS`]) of `rows` input rows of
/// `row_bytes` data bytes and `key_bytes` bytes of key row each, on
/// `drivers` drivers, as `(peak, min)`. Each driver's sink holds its top
/// ([`Top::bytes`]: the batch and its key rows) and reserves the merged top
/// before it releases the old one, so twice a top per driver. Bounded, so
/// the minimum is the peak.
pub(crate) fn topn_estimate(
    rows: u64,
    keep: usize,
    row_bytes: usize,
    key_bytes: usize,
    drivers: usize,
) -> (u64, u64) {
    let kept = rows.min(keep.min(TopN::MAX_ROWS) as u64);
    let per_row = row_bytes.saturating_add(key_bytes) as u64;
    let peak = kept
        .saturating_mul(per_row)
        .saturating_mul(2)
        .saturating_mul(drivers.max(1) as u64);
    (peak, peak)
}

#[cfg(test)]
mod estimate_tests {
    use super::{TopN, topn_estimate};

    #[test]
    fn topn_holds_two_tops_per_driver() {
        assert_eq!(topn_estimate(1_000_000, 100, 30, 10, 4), (32_000, 32_000));
    }

    #[test]
    fn topn_keeps_no_more_than_its_input() {
        assert_eq!(topn_estimate(10, 100, 30, 10, 1), (800, 800));
    }

    #[test]
    fn topn_keep_is_capped_and_saturates() {
        let (peak, min) = topn_estimate(u64::MAX, usize::MAX, usize::MAX, 1, usize::MAX);
        assert_eq!((peak, min), (u64::MAX, u64::MAX));
        let capped = topn_estimate(u64::MAX, usize::MAX, 1, 0, 1).0;
        assert_eq!(capped, 2 * TopN::MAX_ROWS as u64);
    }
}
