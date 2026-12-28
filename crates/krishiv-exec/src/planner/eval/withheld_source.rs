// SPDX-License-Identifier: Apache-2.0
//! The scan of a guarded table (E14): a decoder in `FAILFAST` mode puts the raw record in its error,
//! and it fails before the row filter or column mask above it runs. The errors of such a source are
//! withheld as those of the policy's own expressions are (`withheld.rs`); operators above the
//! barrier keep theirs.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_io::FilterId;
use krishiv_types::batch::Batch;

use super::withheld::withhold;
use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{ClaimReport, GlobalState, LocalState, Source};

/// The source of a guarded scan: every call goes to `inner`, and an error of reading is withheld.
pub(crate) struct WithheldSource {
    inner: Arc<dyn Source>,
    user: Arc<str>,
}

impl WithheldSource {
    /// `inner`, read for `user`.
    pub(crate) fn new(inner: Arc<dyn Source>, user: Arc<str>) -> Self {
        Self { inner, user }
    }
}

impl Source for WithheldSource {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        self.inner
            .global_state(ctx)
            .map_err(|error| withhold(&self.user, error))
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

    fn single_partition(&self, global: &GlobalState) -> bool {
        self.inner.single_partition(global)
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        self.inner
            .local_state(ctx, global)
            .map_err(|error| withhold(&self.user, error))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            self.inner
                .get_data(local, global)
                .await
                .map_err(|error| withhold(&self.user, error))
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        self.inner.morsels_claimed(local)
    }

    fn reports_positions(&self) -> bool {
        self.inner.reports_positions()
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        self.inner.position(local)
    }

    fn parked(&self, local: &LocalState, parked: bool) {
        self.inner.parked(local, parked);
    }

    fn set_turn(
        &self,
        local: &mut LocalState,
        turn: Arc<krishiv_io::ScanTurn>,
        claims: ClaimReport,
    ) {
        self.inner.set_turn(local, turn, claims);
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
