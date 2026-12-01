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
    /// The columns of the bound's tail keys (C5b), in order.
    output_tail: Vec<usize>,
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
            output_tail: Vec::new(),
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
    #[cfg(test)]
    pub(crate) fn with_output_bound(self, bound: Arc<TopBound>) -> Self {
        self.with_output_bound_tail(bound, Vec::new())
    }

    /// [`Self::with_output_bound`], also offering the integer keys of
    /// columns `tail` (the bound's tail, C5b) of the same row.
    #[must_use]
    pub(crate) fn with_output_bound_tail(mut self, bound: Arc<TopBound>, tail: Vec<usize>) -> Self {
        self.output_bound = Some(bound);
        self.output_tail = tail;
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
        if !column.is_valid(rows - 1) {
            return Ok(());
        }
        let value = column.value(rows - 1);
        let columns = batch.data().columns();
        // A null or unreadable tail key offers no tail (the first key still
        // tightens).
        let tail: Option<Vec<i64>> = self
            .output_tail
            .iter()
            .map(|&c| columns.get(c).and_then(|a| int_at(a, rows - 1)))
            .collect();
        match tail {
            Some(t) if !t.is_empty() => bound.offer_with_tail(value, &t),
            _ => bound.offer(value),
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
        Ok((interleave_batches(&self.schema, &sources, &indices)?, rows))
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

/// Row `i` of a signed integer or `DATE` column widened to `i64` (their
/// order survives it), `None` for a NULL or another type: the read of
/// [`RowLayout::int_key`](crate::rows::RowLayout::int_key) on a column.
fn int_at(a: &arrow_array::ArrayRef, i: usize) -> Option<i64> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Date32Type, Int8Type, Int16Type, Int32Type, Int64Type};
    use arrow_schema::DataType;
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Int8 => i64::from(a.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => i64::from(a.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => i64::from(a.as_primitive::<Int32Type>().value(i)),
        DataType::Date32 => i64::from(a.as_primitive::<Date32Type>().value(i)),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{Field, Schema};
    use krishiv_types::batch::Batch;

    use super::super::bound::TopBound;
    use super::super::keys::SortKey;
    use super::TopN;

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

    fn two(key: ArrayRef, tail: ArrayRef) -> Batch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", key.data_type().clone(), true),
            Field::new("t", tail.data_type().clone(), true),
        ]));
        Batch::new(RecordBatch::try_new(schema, vec![key, tail]).unwrap())
    }

    #[test]
    fn the_last_row_offers_its_tail_keys() {
        let bound = Arc::new(TopBound::with_tail(true, vec![false]));
        let b = two(
            Arc::new(Int64Array::from(vec![5, 1])),
            Arc::new(Int32Array::from(vec![0, -7])),
        );
        let top = TopN::new(
            b.data().schema(),
            &[SortKey::desc(0), SortKey::asc(1)],
            0,
            2,
        )
        .unwrap()
        .with_output_bound_tail(Arc::clone(&bound), vec![1]);
        top.offer_output_bound(&b).unwrap();
        let t = bound.test().unwrap();
        assert!(t.keeps(1, |_| Some(-7)));
        assert!(!t.keeps(1, |_| Some(-6)));
    }

    #[test]
    fn a_null_or_unreadable_tail_key_offers_the_first_key_alone() {
        for tail in [
            Arc::new(Int32Array::from(vec![Some(0), None])) as ArrayRef,
            Arc::new(arrow_array::StringArray::from(vec!["a", "b"])),
        ] {
            let bound = Arc::new(TopBound::with_tail(true, vec![false]));
            let b = two(Arc::new(Int64Array::from(vec![5, 1])), tail);
            let top = TopN::new(
                b.data().schema(),
                &[SortKey::desc(0), SortKey::asc(1)],
                0,
                2,
            )
            .unwrap()
            .with_output_bound_tail(Arc::clone(&bound), vec![1]);
            top.offer_output_bound(&b).unwrap();
            let t = bound.test().unwrap();
            assert!(!t.has_tail());
            assert!(t.keeps(1, |_| Some(i64::MAX)));
            assert!(!t.keeps(0, |_| None));
        }
    }

    #[test]
    fn int_at_widens_each_integer_type() {
        use arrow_array::{Date32Array, Int8Array, Int16Array};
        let cols: [ArrayRef; 5] = [
            Arc::new(Int8Array::from(vec![-1])),
            Arc::new(Int16Array::from(vec![-2])),
            Arc::new(Int32Array::from(vec![-3])),
            Arc::new(Date32Array::from(vec![-4])),
            Arc::new(Int64Array::from(vec![-5])),
        ];
        let got: Vec<_> = cols.iter().map(|c| super::int_at(c, 0)).collect();
        assert_eq!(got, [Some(-1), Some(-2), Some(-3), Some(-4), Some(-5)]);
    }
}
