// SPDX-License-Identifier: Apache-2.0
//! Lookup sources: point reads by key for the streaming lookup join (0.4 S18 part B, design note §3 L3).
//!
//! A lookup join reads an external system at processing time, one call per batch of distinct keys. The engine
//! holds a source as `Arc<dyn LookupSource>`, so the trait is dyn-compatible: methods return a [`BoxFuture`].

use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;

use crate::{BoxFuture, ConnectorError};

/// The rows a [`LookupSource`] found for one batch of keys.
///
/// `key_index[i]` is the row of the key batch that `rows` row `i` answers. A key row may have zero, one or many
/// answer rows; the rows need not be grouped or ordered by key.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct LookupAnswer {
    /// For each answer row, the index of the key row it matches.
    pub key_index: UInt32Array,
    /// The answer rows, in the source's [`LookupSource::schema`].
    pub rows: RecordBatch,
}

impl LookupAnswer {
    /// An answer from its parts, checked: one key index per row, no null index, every index below `key_rows`.
    ///
    /// # Errors
    /// [`ConnectorError::other`] with class `KRISHIV_LOOKUP_FAILED` when the parts disagree.
    pub fn try_new(
        key_index: UInt32Array,
        rows: RecordBatch,
        key_rows: usize,
    ) -> Result<Self, ConnectorError> {
        let answer = Self { key_index, rows };
        answer.validate(key_rows)?;
        Ok(answer)
    }

    /// An answer with no rows: every key missed.
    #[must_use]
    pub fn empty(schema: SchemaRef) -> Self {
        Self {
            key_index: UInt32Array::from(Vec::<u32>::new()),
            rows: RecordBatch::new_empty(schema),
        }
    }

    /// Checks the answer against a key batch of `key_rows` rows (the engine calls this on every answer).
    ///
    /// # Errors
    /// [`ConnectorError::other`] with class `KRISHIV_LOOKUP_FAILED` when the lengths differ, an index is null or an
    /// index is not below `key_rows`.
    pub fn validate(&self, key_rows: usize) -> Result<(), ConnectorError> {
        if self.key_index.len() != self.rows.num_rows() {
            return Err(invalid(&format!(
                "{} key indices for {} answer rows",
                self.key_index.len(),
                self.rows.num_rows()
            )));
        }
        if self.key_index.null_count() > 0 {
            return Err(invalid("a key index is null"));
        }
        if let Some(bad) = self
            .key_index
            .values()
            .iter()
            .find(|i| usize::try_from(**i).map_or(true, |i| i >= key_rows))
        {
            return Err(invalid(&format!(
                "key index {bad} is out of range for {key_rows} keys"
            )));
        }
        Ok(())
    }
}

fn invalid(message: &str) -> ConnectorError {
    ConnectorError::other(
        "KRISHIV_LOOKUP_FAILED",
        "58030",
        format!("invalid lookup answer: {message}"),
    )
}

/// A table the engine can read by key, a batch of keys per call.
///
/// Contract:
/// - **Cancel-safe:** dropping the future of [`lookup`](Self::lookup) leaves no partial effect; the engine drops
///   in-flight calls when an epoch aborts and replays the rows.
/// - **No order across calls:** concurrent calls may finish in any order; the engine restores the order the query
///   asks for.
/// - **Processing time:** an answer is the value the source held at some instant during the call. The engine does
///   not expect the same answer on replay.
/// - **Equality only:** a key row matches the rows whose [`lookup_key`](Self::lookup_key) columns equal it. The
///   engine never sends a key row with a null column.
pub trait LookupSource: Send + Sync {
    /// The schema of answer rows.
    fn schema(&self) -> SchemaRef;

    /// The key columns, by name in [`schema`](Self::schema); a key batch has these columns in this order.
    fn lookup_key(&self) -> &[String];

    /// The most key rows one call accepts (1 for a source that reads one point per call). At least 1.
    fn max_batch_keys(&self) -> usize;

    /// The rows matching each key row of `keys` (at most [`max_batch_keys`](Self::max_batch_keys) rows).
    fn lookup<'a>(
        &'a self,
        keys: &'a RecordBatch,
    ) -> BoxFuture<'a, Result<LookupAnswer, ConnectorError>>;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray, UInt32Array};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};

    use super::{LookupAnswer, LookupSource};
    use crate::{BoxFuture, ConnectorError};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
        ]))
    }

    fn rows(k: Vec<i64>, v: Vec<&str>) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(k)),
                Arc::new(StringArray::from(v)),
            ],
        )
        .unwrap_or_else(|e| unreachable!("{e}"))
    }

    #[test]
    fn answer_accepts_matching_parts() {
        let a = LookupAnswer::try_new(
            UInt32Array::from(vec![1, 0, 1]),
            rows(vec![2, 1, 2], vec!["b", "a", "c"]),
            2,
        );
        assert!(a.is_ok());
    }

    #[test]
    fn answer_refuses_length_mismatch_null_and_out_of_range() {
        let cases = [
            (
                UInt32Array::from(vec![0]),
                "1 key indices for 2 answer rows",
            ),
            (
                UInt32Array::from(vec![Some(0), None]),
                "a key index is null",
            ),
            (
                UInt32Array::from(vec![0, 2]),
                "key index 2 is out of range for 2 keys",
            ),
        ];
        for (idx, msg) in cases {
            let Err(e) = LookupAnswer::try_new(idx, rows(vec![1, 2], vec!["a", "b"]), 2) else {
                unreachable!("{msg}: accepted")
            };
            assert_eq!(e.class, "KRISHIV_LOOKUP_FAILED");
            assert!(e.message.ends_with(msg), "{}", e.message);
        }
    }

    #[test]
    fn empty_answer_is_valid_for_any_key_count() {
        let a = LookupAnswer::empty(schema());
        assert_eq!(a.rows.num_rows(), 0);
        assert!(a.validate(0).is_ok());
        assert!(a.validate(5).is_ok());
    }

    struct Echo {
        key: Vec<String>,
    }

    impl LookupSource for Echo {
        fn schema(&self) -> SchemaRef {
            schema()
        }
        fn lookup_key(&self) -> &[String] {
            &self.key
        }
        fn max_batch_keys(&self) -> usize {
            8
        }
        fn lookup<'a>(
            &'a self,
            keys: &'a RecordBatch,
        ) -> BoxFuture<'a, Result<LookupAnswer, ConnectorError>> {
            Box::pin(async move {
                let n = u32::try_from(keys.num_rows())
                    .map_err(|_| ConnectorError::unsupported("too many keys"))?;
                let k = Arc::clone(keys.column(0));
                let v = Arc::new(StringArray::from(vec!["x"; keys.num_rows()]));
                let rows = RecordBatch::try_new(schema(), vec![k, v])
                    .map_err(|e| ConnectorError::io(e.to_string()))?;
                LookupAnswer::try_new(UInt32Array::from_iter_values(0..n), rows, keys.num_rows())
            })
        }
    }

    #[test]
    fn trait_is_dyn_compatible_and_answers_through_arc() {
        let src: Arc<dyn LookupSource> = Arc::new(Echo {
            key: vec!["k".to_owned()],
        });
        let keys = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![7, 9]))],
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        let a =
            futures::executor::block_on(src.lookup(&keys)).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(a.key_index.values().as_ref(), &[0, 1]);
        assert_eq!(src.lookup_key(), ["k".to_owned()]);
        assert_eq!(src.max_batch_keys(), 8);
    }
}
