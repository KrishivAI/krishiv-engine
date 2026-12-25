// SPDX-License-Identifier: Apache-2.0
//! Batch == bounded-stream invariant harness (ADR 0015 / 0017).
//!
//! The same query must return the same multiset of rows whether it runs as a batch job or as a
//! streaming job replaying the same (bounded) input split into epochs. Row order is not compared.

use std::collections::BTreeMap;

mod tolerance;

pub use tolerance::{ColumnCompare, FloatTolerance, multiset_diff_with};

/// One result row; each cell is its canonical text form, `None` for SQL NULL.
pub type Row = Vec<Option<String>>;

/// Error from a [`QueryRunner`].
#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    /// The engine does not support this yet.
    #[error("not implemented: {0}")]
    NotImplemented(&'static str),
    /// The query failed.
    #[error("query failed: {0}")]
    Failed(String),
}

/// An engine that can run a query both ways.
pub trait QueryRunner {
    /// Run `sql` as a batch query.
    fn run_batch(&self, sql: &str) -> Result<Vec<Row>, RunnerError>;

    /// Run `sql` as a streaming query over the same input replayed as `epochs` epochs, and
    /// return the accumulated final result (the materialised output after the last epoch).
    fn run_stream_replay(&self, sql: &str, epochs: usize) -> Result<Vec<Row>, RunnerError>;
}

/// Difference between two row multisets. Empty means equal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MultisetDiff {
    /// Rows (with surplus count) present more often in batch than in stream.
    pub only_in_batch: Vec<(Row, usize)>,
    /// Rows (with surplus count) present more often in stream than in batch.
    pub only_in_stream: Vec<(Row, usize)>,
}

impl MultisetDiff {
    /// True when the multisets are equal.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.only_in_batch.is_empty() && self.only_in_stream.is_empty()
    }
}

/// Compare two row collections as multisets (order-insensitive, duplicates counted).
#[must_use]
pub fn multiset_diff(batch: &[Row], stream: &[Row]) -> MultisetDiff {
    let mut counts: BTreeMap<&Row, (usize, usize)> = BTreeMap::new();
    for r in batch {
        counts.entry(r).or_default().0 += 1;
    }
    for r in stream {
        counts.entry(r).or_default().1 += 1;
    }
    let mut diff = MultisetDiff::default();
    for (row, (b, s)) in counts {
        if b > s {
            diff.only_in_batch.push((row.clone(), b - s));
        } else if s > b {
            diff.only_in_stream.push((row.clone(), s - b));
        }
    }
    diff
}

/// Why the invariant check failed.
#[derive(Debug, thiserror::Error)]
pub enum InvariantError {
    /// A runner failed.
    #[error(transparent)]
    Runner(#[from] RunnerError),
    /// Results differ.
    #[error("batch != stream replay ({epochs} epochs) for `{sql}`: {diff:?}")]
    Mismatch {
        /// The query.
        sql: String,
        /// Epoch count used for the replay.
        epochs: usize,
        /// The difference.
        diff: MultisetDiff,
    },
}

/// Check the batch == stream invariant for `sql` with the input replayed as `epochs` epochs.
pub fn assert_batch_equals_stream(
    runner: &dyn QueryRunner,
    sql: &str,
    epochs: usize,
) -> Result<(), InvariantError> {
    assert_batch_equals_stream_with(runner, sql, epochs, &[])
}

/// [`assert_batch_equals_stream`] with floating-point aggregate columns compared within their [`FloatTolerance`]
/// (ADR 0017); every other column exactly.
pub fn assert_batch_equals_stream_with(
    runner: &dyn QueryRunner,
    sql: &str,
    epochs: usize,
    columns: &[ColumnCompare],
) -> Result<(), InvariantError> {
    let batch = runner.run_batch(sql)?;
    let stream = runner.run_stream_replay(sql, epochs)?;
    let diff = multiset_diff_with(&batch, &stream, columns);
    if diff.is_empty() {
        Ok(())
    } else {
        Err(InvariantError::Mismatch {
            sql: sql.to_owned(),
            epochs,
            diff,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use arrow_array::{Array, ArrayRef, RecordBatch};
    use arrow_cast::display::array_value_to_string;
    use futures::executor::block_on;
    use krishiv_common::error::KrishivError;
    use krishiv_session::Session;

    use super::*;

    fn row(cells: &[&str]) -> Row {
        cells.iter().map(|c| Some((*c).to_owned())).collect()
    }

    /// In-memory fake: fixed batch rows, and a stream result chosen by the test.
    struct Fake {
        batch: Vec<Row>,
        stream: Vec<Row>,
    }

    impl QueryRunner for Fake {
        fn run_batch(&self, _sql: &str) -> Result<Vec<Row>, RunnerError> {
            Ok(self.batch.clone())
        }
        fn run_stream_replay(&self, _sql: &str, _epochs: usize) -> Result<Vec<Row>, RunnerError> {
            Ok(self.stream.clone())
        }
    }

    #[test]
    fn order_insensitive_equal() {
        let f = Fake {
            batch: vec![row(&["1", "a"]), row(&["2", "b"]), row(&["1", "a"])],
            stream: vec![row(&["1", "a"]), row(&["1", "a"]), row(&["2", "b"])],
        };
        assert!(assert_batch_equals_stream(&f, "q", 3).is_ok());
    }

    #[test]
    fn duplicates_are_counted() {
        let f = Fake {
            batch: vec![row(&["1"]), row(&["1"])],
            stream: vec![row(&["1"])],
        };
        match assert_batch_equals_stream(&f, "q", 2) {
            Err(InvariantError::Mismatch { diff, .. }) => {
                assert_eq!(diff.only_in_batch, vec![(row(&["1"]), 1)]);
                assert!(diff.only_in_stream.is_empty());
            }
            other => assert!(other.is_err(), "expected mismatch, got {other:?}"),
        }
    }

    #[test]
    fn null_differs_from_text_null() {
        let a = vec![vec![None]];
        let b = vec![row(&["NULL"])];
        assert!(!multiset_diff(&a, &b).is_empty());
        assert!(multiset_diff(&a, &a).is_empty());
    }

    /// Rows of each epoch of the replayed input.
    const ROWS_PER_EPOCH: usize = 5;

    /// The engine's session: the view `input` with the column `value`, bounded for the batch run and
    /// `rate-micro-batch` for the streaming run.
    struct Krishiv {
        epochs: usize,
    }

    fn failed(e: impl std::fmt::Display) -> RunnerError {
        RunnerError::Failed(e.to_string())
    }

    fn rows(batches: &[RecordBatch]) -> Result<Vec<Row>, KrishivError> {
        let mut out = Vec::new();
        for batch in batches {
            for i in 0..batch.num_rows() {
                let cell =
                    |a: &ArrayRef| (!a.is_null(i)).then(|| array_value_to_string(a, i).unwrap());
                out.push(batch.columns().iter().map(cell).collect());
            }
        }
        Ok(out)
    }

    impl QueryRunner for Krishiv {
        fn run_batch(&self, sql: &str) -> Result<Vec<Row>, RunnerError> {
            let session = Session::new().map_err(failed)?;
            let total = ROWS_PER_EPOCH * self.epochs;
            block_on(async {
                session
                    .sql(&format!("SELECT id AS value FROM range({total})"))
                    .await?
                    .create_or_replace_temp_view("input")
                    .await?;
                rows(&session.sql(sql).await?.collect().await?)
            })
            .map_err(failed)
        }

        fn run_stream_replay(&self, sql: &str, epochs: usize) -> Result<Vec<Row>, RunnerError> {
            if epochs != self.epochs {
                return Err(failed("the runner was made for another epoch count"));
            }
            let session = Session::new().map_err(failed)?;
            let (tell, told) = mpsc::channel();
            block_on(async {
                session
                    .read_stream()
                    .format("rate-micro-batch")
                    .option("rowsPerBatch", &ROWS_PER_EPOCH.to_string())
                    .load()?
                    .create_or_replace_temp_view("input")
                    .await?;
                let query = session
                    .sql(sql)
                    .await?
                    .write_stream()
                    .foreach_batch(move |batch, id| {
                        let _ = tell.send((id, rows(&block_on(batch.collect())?)?));
                        Ok(())
                    })
                    .start()
                    .await?;
                // The source has no end: keep the first `epochs` epochs, then stop the query.
                let mut out = Vec::new();
                for expected in 0..epochs {
                    let (id, mut got) =
                        told.recv_timeout(Duration::from_secs(60))
                            .unwrap_or_else(|e| {
                                panic!("epoch {expected}: {e}: {:?}", query.exception())
                            });
                    assert_eq!(usize::try_from(id), Ok(expected), "epochs out of order");
                    out.append(&mut got);
                }
                query.stop().await?;
                Ok::<_, KrishivError>(out)
            })
            .map_err(failed)
        }
    }

    /// The queries a streaming query can run today: projections and filters. Aggregations, windows
    /// and joins join this list when a streaming query can run them.
    #[test]
    fn batch_equals_stream_for_projections_and_filters() {
        let runner = Krishiv { epochs: 4 };
        for sql in [
            "SELECT value FROM input",
            "SELECT value, value * 10 AS ten FROM input WHERE value % 2 = 0",
            "SELECT CAST(value AS STRING) AS s, IF(value % 3 = 0, NULL, value) AS n \
             FROM input WHERE value > 7",
            "SELECT value FROM input WHERE value < 0",
        ] {
            assert_batch_equals_stream(&runner, sql, runner.epochs).unwrap();
        }
    }
}
