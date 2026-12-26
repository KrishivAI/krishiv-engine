// SPDX-License-Identifier: Apache-2.0
//! Runs an action again when a file it listed is gone before any row was returned (AUDIT-G22, F-19).
//!
//! An `INSERT OVERWRITE` removes the files it replaced once its own are committed, so a query that
//! listed the table just before can find one of them gone. Until its first row reached the caller,
//! nobody has seen anything of that run: the query is analyzed again, which lists the files again,
//! and answers from the new ones. After a row was returned the error stands, since a second run
//! could repeat or contradict what the caller already has.

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use futures::{StreamExt, stream};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::DataFrame;
use crate::session::RecordBatchStream;

/// How often an action is run again after a listed file was gone, the first run not counted.
const RERUNS: u32 = 3;

/// What one run of an action leaves for the decision to run it again.
#[derive(Default)]
pub(super) struct RunNotes {
    /// An `Observation` hangs on the run: the first run completes it, so there is no second one.
    pub(super) observed: bool,
    /// The result's schema, once the query was analyzed.
    pub(super) schema: Option<SchemaRef>,
}

impl DataFrame {
    /// The result stream; with `edge`, on the carriers a caller reads (`carrier.rs`), else on the
    /// engine's own. Runs again as the module says; every run has its own row in `system.queries`.
    pub(crate) async fn execute_stream_here(
        &self,
        edge: bool,
    ) -> Result<RecordBatchStream, KrishivError> {
        let mut left = RERUNS;
        let mut first: Option<(KrishivError, Option<SchemaRef>)> = None;
        loop {
            let mut notes = RunNotes::default();
            let run = self.execute_once(edge, &mut notes).await;
            // An internal run reads for a statement that commits against the files it saw first.
            let once = notes.observed || self.is_internal();
            match run {
                Ok(stream) => {
                    if let Some((error, before)) = first
                        && before.is_some()
                        && before != notes.schema
                    {
                        return Err(error);
                    }
                    if once {
                        return Ok(stream);
                    }
                    let df = self.clone();
                    let schema = notes.schema;
                    return Ok(relisting(stream, left, move || {
                        let (df, schema) = (df.clone(), schema.clone());
                        Box::pin(async move { df.execute_again(edge, schema).await })
                    }));
                }
                Err(e) if !once && left > 0 && file_gone(&e) => {
                    left -= 1;
                    tracing::debug!(error = %e, "a listed file is gone; listing again");
                    first.get_or_insert((e, notes.schema));
                }
                Err(e) => return Err(or_first(e, first.map(|(first, _)| first))),
            }
        }
    }

    /// One more run on the session's executor, from the stream of an earlier run. `None` when the
    /// result now has another schema than `schema`: the caller was promised that one.
    async fn execute_again(
        &self,
        edge: bool,
        schema: Option<SchemaRef>,
    ) -> Result<Option<RecordBatchStream>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let mut notes = RunNotes::default();
                let stream = df.execute_once(edge, &mut notes).await?;
                Ok((notes.schema == schema).then_some(stream))
            })
            .await
    }
}

/// Whether `e` says that a listed file is not there any more.
fn file_gone(e: &KrishivError) -> bool {
    e.error_class() == ErrorClass::FailedReadFileFileNotExist
}

/// The error to report when a rerun failed with `e`: the first run's when the whole path is gone
/// (the table was dropped meanwhile), which names the file the caller's query lost.
fn or_first(e: KrishivError, first: Option<KrishivError>) -> KrishivError {
    match first {
        Some(first) if e.error_class() == ErrorClass::PathNotFound => first,
        _ => e,
    }
}

/// The state of [`relisting`].
struct Relisting<F> {
    stream: RecordBatchStream,
    /// How to run again, until a row was returned.
    rerun: Option<F>,
    left: u32,
}

/// `stream`, replaced by what `rerun` returns when it fails because a file is gone before it gave a
/// row, at most `left` times. A `rerun` that returns `None` has nothing to go on with: the stream's
/// own error is reported.
fn relisting<F>(stream: RecordBatchStream, left: u32, rerun: F) -> RecordBatchStream
where
    F: FnMut() -> BoxFuture<'static, Result<Option<RecordBatchStream>, KrishivError>>
        + Send
        + 'static,
{
    let state = Relisting {
        stream,
        rerun: Some(rerun),
        left,
    };
    stream::unfold(state, |mut s| async move {
        let mut first = None;
        loop {
            let error = match s.stream.next().await? {
                Ok(batch) => {
                    // An empty batch shows the caller nothing that another run could contradict.
                    if batch.num_rows() > 0 {
                        s.rerun = None;
                    }
                    return Some((Ok(batch), s));
                }
                Err(e) => e,
            };
            let Some(rerun) = s.rerun.as_mut().filter(|_| file_gone(&error)) else {
                return Some((Err(error), s));
            };
            // The failed run ends here, so that it holds no admission slot while the next one waits.
            s.stream = stream::empty().boxed();
            if s.left == 0 {
                return Some((Err(error), s));
            }
            s.left -= 1;
            tracing::debug!(error = %error, "a listed file is gone; listing again");
            first.get_or_insert(error);
            match rerun().await {
                Ok(Some(next)) => s.stream = next,
                Ok(None) => return first.map(|e| (Err(e), s)),
                // A run that fails at its start for the same reason counts as one more.
                Err(e) if file_gone(&e) => {
                    s.stream = stream::once(async move { Err(e) }).boxed();
                }
                Err(e) => return Some((Err(or_first(e, first)), s)),
            }
        }
    })
    // `unfold` panics when it is polled after its end, which callers may do.
    .fuse()
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use futures::executor::block_on;
    use krishiv_common::error::{FailedReadFileFileNotExist, PathNotFound};

    use super::*;

    type Item = Result<RecordBatch, KrishivError>;

    fn batch(values: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values.to_vec()))]).unwrap()
    }

    fn rows(values: &[i32]) -> Item {
        Ok(batch(values))
    }

    fn gone(path: &str) -> KrishivError {
        FailedReadFileFileNotExist { path: path.into() }.into()
    }

    /// The rows and the errors `first` gives with `reruns` behind it, and how many of them ran.
    fn read(
        first: Vec<Item>,
        reruns: Vec<Result<Option<Vec<Item>>, KrishivError>>,
    ) -> (Vec<i32>, Vec<String>, u32) {
        let ran = Arc::new(AtomicU32::new(0));
        let count = Arc::clone(&ran);
        let mut reruns = reruns.into_iter();
        let out = relisting(stream::iter(first).boxed(), RERUNS, move || {
            count.fetch_add(1, Ordering::Relaxed);
            let next = reruns.next().expect("one rerun too many");
            Box::pin(async move { next.map(|run| run.map(|items| stream::iter(items).boxed())) })
        });
        let (mut values, mut errors) = (Vec::new(), Vec::new());
        for item in block_on(out.collect::<Vec<_>>()) {
            match item {
                Ok(b) => {
                    let column = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                    values.extend(column.values().iter().copied());
                }
                Err(e) => errors.push(e.to_string()),
            }
        }
        (values, errors, ran.load(Ordering::Relaxed))
    }

    #[test]
    fn a_file_gone_before_the_first_row_is_read_from_a_new_listing() {
        let (values, errors, ran) = read(
            vec![rows(&[]), Err(gone("old"))],
            vec![Ok(Some(vec![rows(&[1]), rows(&[2])]))],
        );
        assert_eq!((values, errors, ran), (vec![1, 2], vec![], 1));
        // A rerun that loses a file too, at its start or while it reads, is followed by another.
        let (values, errors, ran) = read(
            vec![Err(gone("a"))],
            vec![
                Err(gone("b")),
                Ok(Some(vec![Err(gone("c"))])),
                Ok(Some(vec![rows(&[3])])),
            ],
        );
        assert_eq!((values, errors, ran), (vec![3], vec![], 3));
    }

    #[test]
    fn a_file_gone_after_a_row_was_returned_is_an_error() {
        let (values, errors, ran) = read(vec![rows(&[1]), Err(gone("old"))], vec![]);
        assert_eq!((values, ran), (vec![1], 0));
        assert!(errors.len() == 1 && errors[0].contains("old"), "{errors:?}");
        // Also when the row came from a rerun.
        let (values, errors, ran) = read(
            vec![Err(gone("old"))],
            vec![Ok(Some(vec![rows(&[1]), Err(gone("new"))]))],
        );
        assert_eq!((values, ran), (vec![1], 1));
        assert!(errors.len() == 1 && errors[0].contains("new"), "{errors:?}");
    }

    #[test]
    fn the_reruns_end() {
        let again = |path: &str| Ok(Some(vec![Err(gone(path))]));
        let (values, errors, ran) = read(
            vec![Err(gone("a"))],
            vec![again("b"), again("c"), again("d")],
        );
        assert_eq!((values, ran), (vec![], RERUNS));
        assert!(errors.len() == 1 && errors[0].contains('d'), "{errors:?}");
    }

    #[test]
    fn the_first_error_is_reported_when_the_table_is_gone_or_has_another_schema() {
        let dropped = Err(PathNotFound {
            path: "table".into(),
        }
        .into());
        for rerun in [dropped, Ok(None)] {
            let (values, errors, ran) = read(vec![Err(gone("old"))], vec![rerun]);
            assert_eq!((values, ran), (vec![], 1));
            assert!(errors.len() == 1 && errors[0].contains("old"), "{errors:?}");
        }
    }

    #[test]
    fn a_stream_that_ended_can_be_polled_again() {
        for first in [vec![], vec![rows(&[1])], vec![Err(gone("old"))]] {
            let items = first.len();
            let mut out = relisting(stream::iter(first).boxed(), RERUNS, || {
                Box::pin(async { Ok(None) })
            });
            for _ in 0..items {
                assert!(block_on(out.next()).is_some());
            }
            assert!(block_on(out.next()).is_none());
            assert!(block_on(out.next()).is_none());
        }
    }

    #[test]
    fn another_error_is_not_run_again() {
        let other: KrishivError = PathNotFound { path: "p".into() }.into();
        let (values, errors, ran) = read(vec![Err(other)], vec![]);
        assert_eq!((values, errors.len(), ran), (vec![], 1, 0));
    }
}
