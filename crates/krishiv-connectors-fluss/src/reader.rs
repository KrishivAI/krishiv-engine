// SPDX-License-Identifier: Apache-2.0
//! Reads the rows of one bucket between two positions, or from one on.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;

use crate::client::{Bucket, Fetched, Lookup};
use crate::error::{FlussError, OFFSET_OUT_OF_RANGE};
use crate::log::next_batch;
use crate::offset::{Position, decode_unit};
use crate::options::{client_error, internal};
use crate::source::{Shared, is_gone};

/// The most rows of one batch for the query.
const BATCH_ROWS: usize = 8192;
/// About how much one request brings.
const FETCH_BYTES: i32 = 8 << 20;
/// The most one request asks for: what fits in an answer the connection accepts.
const MAX_FETCH_BYTES: i32 = 255 << 20;
/// How long a server waits for the first new row.
const WAIT: Duration = Duration::from_millis(500);

const REMOTE: &str =
    "the rows are only in the table's remote storage, which this version cannot read";

/// The reader of one unit.
#[derive(Debug)]
pub(crate) struct BucketReader {
    shared: Arc<Shared>,
    split: String,
    /// Known after the first call.
    bucket: Option<Bucket>,
    to: Option<Position>,
    position: Position,
    /// Batches that were fetched and not decoded.
    fetched: Bytes,
    /// The bytes to ask for, more than usual after the server cut the first batch.
    budget: i32,
    /// Decoded rows; the first one has the offset of `position`.
    rows: Option<RecordBatch>,
}

impl BucketReader {
    pub(crate) fn open(shared: Arc<Shared>, unit: &ReadUnit) -> Result<Self> {
        let (position, to) = decode_unit(unit)?;
        Ok(Self {
            shared,
            split: unit.split.as_str().to_owned(),
            bucket: None,
            to,
            position,
            fetched: Bytes::new(),
            budget: FETCH_BYTES,
            rows: None,
        })
    }

    async fn event(&mut self) -> Result<SplitEvent> {
        loop {
            if let Some(rows) = self.take() {
                return Ok(SplitEvent::Data(Batch::new(rows)));
            }
            if self.to.is_some_and(|to| self.position.reached(to)) {
                return Ok(self.end());
            }
            if self.decode().await? {
                continue;
            }
            let bucket = match self.bucket.clone() {
                Some(bucket) => bucket,
                None => match self.find().await? {
                    Some(bucket) => bucket,
                    None => return self.dropped(),
                },
            };
            let (table, at) = (self.shared.table(), self.position.offset);
            let fetched = self
                .shared
                .client
                .fetch(&table, &bucket, at, self.budget, WAIT);
            match fetched.await {
                Ok(Fetched::Records(records)) if records.is_empty() => {
                    if self.to.is_none() {
                        return Ok(SplitEvent::Idle);
                    }
                    // The end was in the log when the unit was made.
                    self.check_end(&bucket).await?;
                }
                Ok(Fetched::Records(records)) => {
                    self.fetched = records;
                    let before = self.position;
                    if self.decode().await? || self.position != before {
                        self.budget = FETCH_BYTES;
                    } else if self.budget < MAX_FETCH_BYTES {
                        // The first batch is larger than the request: ask for more.
                        self.budget = self.budget.saturating_mul(2).min(MAX_FETCH_BYTES);
                    } else {
                        let e = FlussError::Protocol("the server sent no whole batch");
                        return Err(client_error("read the table's log", &e));
                    }
                }
                Ok(Fetched::Remote(_)) => {
                    let e = FlussError::Unsupported(REMOTE.to_owned());
                    return Err(client_error("read the table's log", &e));
                }
                Err(e) if e.code() == Some(OFFSET_OUT_OF_RANGE) => {
                    self.out_of_range(&bucket, &e).await?;
                }
                Err(e) if is_gone(&bucket, &e) => return self.dropped(),
                Err(e) => return Err(client_error("read the table's log", &e)),
            }
        }
    }

    /// The next rows that are decoded already.
    fn take(&mut self) -> Option<RecordBatch> {
        let rows = self.rows.take()?;
        let count = rows.num_rows().min(BATCH_ROWS);
        if count == 0 {
            return None;
        }
        if count < rows.num_rows() {
            self.rows = Some(rows.slice(count, rows.num_rows() - count));
        }
        self.skip_to(self.position.offset.saturating_add(count_i64(count)));
        Some(rows.slice(0, count))
    }

    fn skip_to(&mut self, offset: i64) {
        self.position.offset = offset;
    }

    fn end(&mut self) -> SplitEvent {
        if let Some(to) = self.to {
            self.position = to;
        }
        SplitEvent::End
    }

    /// The partition is gone, and the rows with it.
    fn dropped(&mut self) -> Result<SplitEvent> {
        let wanted = self.position.to_string();
        self.shared
            .data_loss(&self.split, &wanted, "the partition was dropped")?;
        Ok(self.end())
    }

    /// Looks the bucket up, and moves to its first row when it is not the one the position is from.
    async fn find(&mut self) -> Result<Option<Bucket>> {
        let Some(bucket) = self.shared.bucket(&self.split).await? else {
            return Ok(None);
        };
        let log = self.shared.log_id(&bucket);
        if log != self.position.log {
            let wanted = self.position.to_string();
            let available = format!("the log was made again and has the id {log}");
            self.shared.data_loss(&self.split, &wanted, &available)?;
            if self.to.is_some_and(|to| to.log != log) {
                return Err(internal(
                    "a Fluss log was made again while the query read it",
                ));
            }
            let offset = self.look_up(&bucket, Lookup::Earliest).await?;
            self.position = Position { log, offset };
        }
        self.bucket = Some(bucket.clone());
        Ok(Some(bucket))
    }

    async fn look_up(&self, bucket: &Bucket, lookup: Lookup) -> Result<i64> {
        let table = self.shared.table();
        let found = self.shared.client.offset(&table, bucket, lookup);
        found
            .await
            .map_err(|e| client_error("look up an offset", &e))
    }

    /// Moves to the rows that are left after the log answered that it does not have the position.
    async fn out_of_range(&mut self, bucket: &Bucket, error: &FlussError) -> Result<()> {
        let begin = self.look_up(bucket, Lookup::Earliest).await?;
        let at = self.position.offset;
        if at >= begin {
            self.check_end(bucket).await?;
            if self.position.offset != at {
                return Ok(());
            }
            return Err(client_error("read the table's log", error));
        }
        let available = format!("the log begins at the offset {begin}");
        self.shared
            .data_loss(&self.split, &self.position.to_string(), &available)?;
        self.skip_to(self.to.map_or(begin, |to| begin.min(to.offset)));
        Ok(())
    }

    /// Checks that the log still reaches the position and the end of the unit.
    async fn check_end(&mut self, bucket: &Bucket) -> Result<()> {
        let end = self.look_up(bucket, Lookup::Latest).await?;
        let wanted = self.to.unwrap_or(self.position);
        if end < wanted.offset {
            let available = format!("the log ends at the offset {end}");
            self.shared
                .data_loss(&self.split, &wanted.to_string(), &available)?;
            self.skip_to(self.to.map_or(end, |to| to.offset));
        }
        Ok(())
    }

    /// Decodes fetched batches until there is enough for the query. False when nothing was left.
    async fn decode(&mut self) -> Result<bool> {
        let mut parts = Vec::new();
        let mut count = 0;
        let mut next = self.position.offset;
        let before = next;
        let until = self.to.map_or(i64::MAX, |to| to.offset);
        while count < BATCH_ROWS && next < until {
            let mut rest = self.fetched.clone();
            let batch =
                next_batch(&mut rest).map_err(|e| client_error("read the table's log", &e))?;
            let Some(batch) = batch else {
                // The rest of a batch the server cut: it comes whole with the next request.
                self.fetched = Bytes::new();
                break;
            };
            if batch.next <= next {
                self.fetched = rest;
                continue;
            }
            if batch.base > next {
                if !parts.is_empty() {
                    break;
                }
                let available = format!("the log goes on at the offset {}", batch.base);
                let wanted = Position {
                    offset: next,
                    ..self.position
                };
                self.shared
                    .data_loss(&self.split, &wanted.to_string(), &available)?;
                next = batch.base.min(until);
                self.skip_to(next);
                continue;
            }
            let rows = self.shared.rows(&batch).await?;
            if rows.num_rows() == 0 {
                if !parts.is_empty() {
                    break;
                }
                // Offsets without rows.
                next = batch.next.min(until);
                self.skip_to(next);
                self.fetched = rest;
                continue;
            }
            let from = usize::try_from(next - batch.base).unwrap_or(usize::MAX);
            let to = usize::try_from(batch.next.min(until) - batch.base).unwrap_or(usize::MAX);
            let to = to.min(rows.num_rows());
            let rows = rows.slice(from.min(to), to.saturating_sub(from));
            next = batch.next.min(until);
            count += rows.num_rows();
            parts.push(rows);
            self.fetched = rest;
        }
        if parts.is_empty() {
            return Ok(self.position.offset != before);
        }
        let rows = concat_batches(&self.shared.schema, &parts);
        self.rows = Some(rows.map_err(|e| internal(&format!("Fluss rows cannot be joined: {e}")))?);
        Ok(true)
    }
}

fn count_i64(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

impl SplitReader for BucketReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.event().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
