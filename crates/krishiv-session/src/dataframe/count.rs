// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::count`, as Spark's `Dataset.count`: an aggregate over the frame that keeps the
//! frame's statement, and the statement a derived frame inherits. A child of `dataframe` so that
//! it reads the frame's private fields and keeps `dataframe.rs` from growing
//! (`cargo xtask file-size`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::StreamExt;
use krishiv_common::error::KrishivError;

use super::{Analysis, DataFrame};
use crate::session::QueryEnv;

/// Holds the `system.queries` row id of a statement's last run.
pub(super) type RowSlot = Arc<Mutex<Option<String>>>;

/// The `system.queries` row of a table write's frame ([`DataFrame::for_write`]). Dropped, it leaves the id
/// where the frame's own runs would have, so the statement still knows its row and adds no second one.
#[derive(Debug)]
pub(crate) struct WriteRow {
    slot: RowSlot,
    original: Option<RowSlot>,
}

impl WriteRow {
    /// The row of the frame's last run, if it ran.
    pub(crate) fn id(&self) -> Option<String> {
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for WriteRow {
    fn drop(&mut self) {
        if let (Some(id), Some(original)) = (self.id(), &self.original) {
            *original.lock().unwrap_or_else(PoisonError::into_inner) = Some(id);
        }
    }
}

impl DataFrame {
    /// This frame as the source of one table write, with the row its runs record. The frame it came from
    /// keeps its analysis; the listing of files that analysis has not spent yet moves here.
    pub(crate) fn for_write(mut self) -> (Self, WriteRow) {
        let slot = RowSlot::default();
        let cached = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let original = cached
            .as_ref()
            .map(|a| &a.env)
            .or(self.statement.as_ref())
            .map(|env| Arc::clone(&env.row));
        let own = cached.map(|a| {
            let mut env = QueryEnv::clone(&a.env);
            env.row = Arc::clone(&slot);
            Arc::new(Analysis {
                env: Arc::new(env),
                analyzed: Arc::clone(&a.analyzed),
                policy_version: a.policy_version,
                unrun: AtomicBool::new(a.unrun.swap(false, Ordering::AcqRel)),
                ran: Arc::clone(&a.ran),
            })
        });
        self.analysis = Arc::new(Mutex::new(own));
        self.write_row = Some(Arc::clone(&slot));
        (self, WriteRow { slot, original })
    }

    /// This frame, derived from `source` for the same write: its runs are that write's.
    pub(crate) fn with_write_row_of(mut self, source: &Self) -> Self {
        self.write_row.clone_from(&source.write_row);
        self
    }

    /// The statement a frame derived from this one runs as: this frame's own analysis's, else the
    /// one it inherited, so a `limit` or `filter` of a `sql` frame shows that SQL in
    /// `system.queries`. Its `system.queries` row marker is its own, not the statement's.
    pub(crate) fn statement_for_derived(&self) -> Option<Arc<QueryEnv>> {
        let own = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|a| Arc::clone(&a.env));
        let source = own.or_else(|| self.statement.clone())?;
        source.text.as_ref()?;
        let mut env = QueryEnv::clone(&source);
        env.row = Arc::default();
        // The derived frame's reads are its own analysis', never its source's.
        env.used = Arc::new(source.used.carrying_writes());
        // A derived frame's unseeded sample draws again, whatever its source drew.
        env.sample_salt = self.session.query_env().sample_salt;
        Some(Arc::new(env))
    }

    /// Refuses a frame that reads an encrypted file: for a statement that stores what it computed
    /// from the rows where every reader of the table finds it. The frame is planned without the
    /// relation cache, whose rows would hide the files.
    pub(crate) async fn refuse_encrypted(&self) -> Result<(), KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let a = df.analysis().await?;
                df.session
                    .physical_counted(&a.analyzed, &a.env, true)
                    .await?;
                if a.env.catalog.reads_encrypted() {
                    return Err(crate::catalog::unsupported(
                        "ANALYZE TABLE that stores statistics of an encrypted Parquet file",
                    ));
                }
                Ok(())
            })
            .await
    }

    /// The number of result rows.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![3, 1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// assert_eq!(futures::executor::block_on(s.table("t").count())?, 3);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn count(&self) -> Result<u64, KrishivError> {
        // As Spark's `Dataset.count` (`groupBy().count()`): an aggregate over the frame, so column pruning
        // leaves the scan reading no column of its own (a count of a JSON/CSV read of only the corrupt-record
        // column is a count, not Spark's `QUERY_ONLY_CORRUPT_RECORD_COLUMN`).
        let mut frame = self.agg([crate::functions::count_star()]);
        // Still the frame's statement: its text (a run-time error's SQL context, `system.queries`), class,
        // row and span. The count frame is analyzed in the action, as any frame is.
        frame.trace.clone_from(&self.trace);
        frame.statement = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|a| Arc::clone(&a.env))
            .or_else(|| self.statement.clone());
        // Spans only for the `sql` frame itself: a derived frame's statement is its parent's text.
        frame.statement_spans = self.statement.is_none();
        let mut stream = frame.execute_stream().await?;
        let mut rows = 0_u64;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let counted = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .map(|a| a.value(0));
            let counted = counted.ok_or_else(|| {
                KrishivError::from(krishiv_common::error::InternalError {
                    message: "count(*) did not give a bigint".to_owned(),
                })
            })?;
            rows += u64::try_from(counted).map_err(|_| {
                KrishivError::from(krishiv_common::error::InternalError {
                    message: format!("count(*) gave a negative count {counted}"),
                })
            })?;
        }
        Ok(rows)
    }
}
