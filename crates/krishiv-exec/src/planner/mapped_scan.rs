// SPDX-License-Identifier: Apache-2.0
//! [`MappedScan`]: a scan whose every batch passes through a function that may change its schema and
//! drop rows. The build of an AI index reads a table through it: the function turns a row's vector
//! into the index entry (list, file, position, vector), so the rows can be sorted by list with the
//! engine's spilling sort.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_io::{ColumnPath, FilterId};
use krishiv_types::batch::Batch;

use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{GlobalState, LocalState, Source};
use crate::operators::{FilterPushdown, PushedFilter, ScanPushdown, ScanPushdowns};

/// The function of a [`MappedScan`]: from a batch of the columns it reads to a batch of the scan's
/// schema. It runs on a compute worker, once per batch, on several workers at once: it must not
/// block, and its work must be bounded by the batch.
pub type BatchMap = Arc<dyn Fn(&RecordBatch) -> Result<RecordBatch> + Send + Sync>;

/// A scan of `read` columns of another one, each batch passed through a [`BatchMap`].
///
/// No filter is pushed (the function's columns are not the table's), and the function runs whatever
/// columns a query asks for, since it decides which rows there are.
pub struct MappedScan {
    inner: Arc<dyn ScanPushdown>,
    read: Vec<ColumnPath>,
    schema: SchemaRef,
    map: BatchMap,
}

impl fmt::Debug for MappedScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MappedScan")
            .field("read", &self.read)
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl MappedScan {
    /// `inner`'s columns `read`, given to `map` in this order, which returns batches of `schema`.
    #[must_use]
    pub fn new(
        inner: Arc<dyn ScanPushdown>,
        read: Vec<ColumnPath>,
        schema: SchemaRef,
        map: BatchMap,
    ) -> Self {
        Self {
            inner,
            read,
            schema,
            map,
        }
    }
}

impl ScanPushdown for MappedScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        let _ = filter;
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let source = self.inner.build(ScanPushdowns {
            projection: Some(self.read.clone()),
            ..ScanPushdowns::default()
        })?;
        let indices = pushdowns
            .projection
            .map(|paths| {
                let mut out: Vec<usize> = Vec::with_capacity(paths.len());
                for p in &paths {
                    let i = self.schema.index_of(p.root()).map_err(|_| {
                        crate::error::internal(format!("a mapped scan has no column {}", p.root()))
                    })?;
                    if !out.contains(&i) {
                        out.push(i);
                    }
                }
                Ok::<_, krishiv_common::error::KrishivError>(out)
            })
            .transpose()?;
        let schema =
            match &indices {
                None => Arc::clone(&self.schema),
                Some(i) => Arc::new(self.schema.project(i).map_err(|e| {
                    crate::error::internal(format!("projecting a mapped scan: {e}"))
                })?),
            };
        Ok(Arc::new(Mapped {
            inner: source,
            map: Arc::clone(&self.map),
            whole: Arc::clone(&self.schema),
            indices,
            schema,
        }))
    }
}

/// The source of a [`MappedScan`].
struct Mapped {
    inner: Arc<dyn Source>,
    map: BatchMap,
    whole: SchemaRef,
    indices: Option<Vec<usize>>,
    schema: SchemaRef,
}

impl Mapped {
    fn mapped(&self, batch: &Batch) -> Result<Batch> {
        let out = (self.map)(batch.data())?;
        if out.schema_ref().fields() != self.whole.fields() {
            return Err(crate::error::internal(
                "a mapped scan's function returned another schema".to_owned(),
            ));
        }
        let out = Batch::new(out);
        match &self.indices {
            None => Ok(out),
            Some(i) => Ok(out.project(i)?),
        }
    }
}

impl Source for Mapped {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        self.inner.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.inner.max_parallelism(global)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        self.inner.deterministic_split(global)
    }

    fn partitions(&self, global: &GlobalState) -> usize {
        self.inner.partitions(global)
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        self.inner.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            match self.inner.get_data(local, global).await? {
                Some(b) => Ok(Some(self.mapped(&b)?)),
                None => Ok(None),
            }
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        self.inner.morsels_claimed(local)
    }

    fn runtime_filters(&self) -> Vec<FilterId> {
        self.inner.runtime_filters()
    }

    fn unmark_spark_dpp(&self, id: FilterId) {
        self.inner.unmark_spark_dpp(id);
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.inner.extra_metrics()
    }
}
