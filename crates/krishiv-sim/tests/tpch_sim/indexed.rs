// SPDX-License-Identifier: Apache-2.0
//! `vi`: the `vt` table through a scan that serves a vector top-k (ADR 0047), as a table with a vector index
//! does. Its candidates are the best `k` rows of every batch it reads, so each task returns a superset of its
//! own share's best `k`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Float32Type;
use arrow_array::{Array as _, BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, RankOrder, Result, ScanPushdown,
    ScanPushdowns, Source, TaskContext, VectorMetric, VectorTopK, VectorTopKSupport,
};
use krishiv_io::FileRef;
use krishiv_io::split::FilePartition;
use krishiv_kernels::vector::{cosine_similarity, inner_product, l2_distance};
use krishiv_types::batch::Batch;

/// Rows the ranked scans of every host read, and rows they returned.
pub(super) static READ: AtomicUsize = AtomicUsize::new(0);
pub(super) static RETURNED: AtomicUsize = AtomicUsize::new(0);

/// `table`, whose scans serve a vector top-k.
#[derive(Debug)]
pub(super) struct Indexed {
    pub(super) table: Arc<dyn TableProvider>,
    pub(super) rows: u64,
}

impl TableProvider for Indexed {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(IndexedScan {
            scan: self.table.scan()?,
            rows: self.rows,
        }))
    }
}

struct IndexedScan {
    scan: Arc<dyn ScanPushdown>,
    rows: u64,
}

impl ScanPushdown for IndexedScan {
    fn table_schema(&self) -> SchemaRef {
        self.scan.table_schema()
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        self.scan.filter_pushdown(filter)
    }

    fn vector_top_k(&self, _: &VectorTopK, filters: &[PushedFilter]) -> VectorTopKSupport {
        if filters.is_empty() {
            VectorTopKSupport::Superset {
                max_candidates: self.rows,
            }
        } else {
            VectorTopKSupport::Unsupported
        }
    }

    fn with_file_splits(
        &self,
        files: Vec<FileRef>,
        partitions: Vec<FilePartition>,
    ) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(Self {
            scan: self.scan.with_file_splits(files, partitions)?,
            rows: self.rows,
        }))
    }

    fn build(&self, mut pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let request = pushdowns.vector_top_k.take();
        let source = self.scan.build(pushdowns)?;
        Ok(match request {
            Some(request) => Arc::new(Ranked { source, request }),
            None => source,
        })
    }
}

/// `source`, returning the best `k` rows of each batch.
struct Ranked {
    source: Arc<dyn Source>,
    request: VectorTopK,
}

impl Source for Ranked {
    fn schema(&self) -> SchemaRef {
        self.source.schema()
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        self.source.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.source.max_parallelism(global)
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        self.source.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let Some(batch) = self.source.get_data(local, global).await? else {
                return Ok(None);
            };
            let best = batch.filter(&best(batch.data(), &self.request))?;
            READ.fetch_add(batch.num_rows(), Ordering::Relaxed);
            RETURNED.fetch_add(best.num_rows(), Ordering::Relaxed);
            Ok(Some(best))
        })
    }
}

/// The rows ranked no worse than the `k`-th of `rows`, ties included. A row without a distance ranks last: the
/// scenario's queries all put NULL last, and its vectors have one length and only finite elements.
fn best(rows: &RecordBatch, request: &VectorTopK) -> BooleanArray {
    assert!(!request.nulls_first, "the scenario ranks NULL last");
    let vectors = rows
        .column_by_name(&request.column.0.join("."))
        .unwrap()
        .as_list::<i32>();
    let ranks: Vec<f32> = (0..rows.num_rows())
        .map(|r| {
            if vectors.is_null(r) {
                return f32::INFINITY;
            }
            let v = vectors.value(r);
            let v = v.as_primitive::<Float32Type>().values();
            assert_eq!(v.len(), request.query.len());
            let d = match request.metric {
                VectorMetric::L2 => Some(l2_distance(v, &request.query)),
                VectorMetric::InnerProduct => Some(inner_product(v, &request.query)),
                VectorMetric::Cosine => cosine_similarity(v, &request.query),
                other => panic!("no reference for {other:?}"),
            };
            d.map_or(f32::INFINITY, |d| match request.order {
                RankOrder::Smallest => d,
                RankOrder::Greatest => -d,
            })
        })
        .collect();
    let mut sorted = ranks.clone();
    sorted.sort_by(f32::total_cmp);
    let last = usize::try_from(request.k)
        .unwrap()
        .checked_sub(1)
        .and_then(|k| sorted.get(k))
        .copied()
        .unwrap_or(f32::INFINITY);
    ranks.iter().map(|r| Some(*r <= last)).collect()
}
