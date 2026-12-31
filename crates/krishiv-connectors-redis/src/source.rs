// SPDX-License-Identifier: Apache-2.0
//! The streaming source: one stream key, read by entry id without a consumer group.
//!
//! The position is the checkpoint's alone; nothing is acknowledged or deleted on the server. A position also counts the
//! entries added up to it, which is how entries that were trimmed before they were read are noticed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::KrishivStreamSourceDataLoss;
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};
use redis::Value;

use crate::client::RedisClient;
use crate::error::RedisFailure;
use crate::offset::{Position, unit};
use crate::options::{FORMAT, RedisOptions, Start, client_error, internal, invalid};
use crate::reader::RedisReader;
use crate::reply::{Entry, EntryId, StreamInfo, entries};

/// A Redis stream as a streaming source.
#[derive(Debug, Clone)]
pub struct RedisSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
}

/// What the source, its readers and a batch scan share.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) client: RedisClient,
    pub(crate) options: RedisOptions,
    /// Reading went on past data that is gone.
    pub(crate) lost: AtomicBool,
    /// The log has a warning that there is no such key.
    missing: AtomicBool,
}

/// What [`Source::check`] found gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Loss {
    None,
    /// Entries were trimmed or deleted; the reader goes on from where it is.
    Removed,
    /// The key was deleted or made again; the reader starts over.
    MadeAgain,
}

impl RedisSource {
    /// A source of `options` (names ignore case). It connects at the first read, and only to servers that `scope`
    /// allows.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option.
    pub fn try_new(
        id: SourceId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = RedisOptions::parse(options)?;
        let client = RedisClient::new(options.connection.client.clone(), scope);
        Ok(Self {
            id,
            schema: schema(),
            shared: Arc::new(Shared::new(client, options)),
        })
    }

    /// Whether the source went on past data that the stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.lost.load(Ordering::Relaxed)
    }
}

/// The columns of every read.
pub(crate) fn schema() -> SchemaRef {
    let field = StructType::new(vec![
        StructField::new("key", DataType::String, false),
        StructField::new("value", DataType::Binary, false),
    ]);
    let fields = DataType::Array(ArrayType::new(DataType::Struct(field), false).into());
    Arc::new(Schema::new(vec![
        DataType::Binary.to_arrow_field("value", true),
        fields.to_arrow_field("fields", false),
        DataType::String.to_arrow_field("id", false),
        DataType::Timestamp.to_arrow_field("timestamp", true),
        DataType::String.to_arrow_field("stream", false),
    ]))
}

impl Start {
    /// The position this start means now.
    pub(crate) fn position(self, info: &StreamInfo) -> Position {
        match self {
            Self::Earliest => Position::earliest(info),
            Self::Latest => Position::latest(info),
            Self::After(id) => Position::after(id),
        }
    }
}

impl Shared {
    pub(crate) fn new(client: RedisClient, options: RedisOptions) -> Self {
        Self {
            client,
            options,
            lost: AtomicBool::new(false),
            missing: AtomicBool::new(false),
        }
    }

    pub(crate) fn stream(&self) -> &str {
        &self.options.connection.stream
    }

    /// Fails for data that is gone, or notes it and goes on with `failOnDataLoss` = `false`.
    pub(crate) fn data_loss(&self, wanted: String, available: &str) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: self.stream().to_owned(),
                wanted,
                available: available.to_owned(),
            }
            .into());
        }
        self.lost.store(true, Ordering::Relaxed);
        tracing::warn!(
            stream = self.stream(),
            "Redis: some data may have been lost: the query needs {wanted}, but {available}"
        );
        Ok(())
    }

    /// What the server knows of the stream. A key that does not exist (yet) is an empty stream.
    pub(crate) async fn info(&self) -> Result<StreamInfo> {
        let mut command = redis::cmd("XINFO");
        command.arg("STREAM").arg(self.stream());
        let reply = self.client.read(self.stream(), &command).await;
        self.describe(reply)
    }

    fn describe(&self, reply: std::result::Result<Value, RedisFailure>) -> Result<StreamInfo> {
        const DESCRIBE: &str = "describe the stream";
        let info = match reply {
            Ok(reply) => StreamInfo::parse(&reply).map_err(|e| client_error(DESCRIBE, &e))?,
            Err(e) if e.code() == Some("ERR") && e.log_detail().contains("no such key") => {
                if !self.missing.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        stream = self.stream(),
                        "Redis: there is no such key; it is read as an empty stream until it is made"
                    );
                }
                StreamInfo {
                    added: Some(0),
                    ..StreamInfo::default()
                }
            }
            Err(e) => return Err(client_error(DESCRIBE, &e)),
        };
        if info.added.is_none() && self.options.fail_on_data_loss {
            let reason = "this server is older than Redis 7.0 and does not count the entries it had, so lost ones \
                          cannot be noticed; set the option to false to read without that check";
            return Err(invalid("failOnDataLoss", "true", reason));
        }
        Ok(info)
    }

    /// At most `count` entries after `after`, up to and with `to`, and the stream's counters at that same moment.
    pub(crate) async fn range(
        &self,
        after: EntryId,
        to: Option<EntryId>,
        count: usize,
    ) -> Result<(Vec<Entry>, StreamInfo)> {
        // Redis refuses a range that starts after the greatest id there is.
        if after
            == (EntryId {
                ms: u64::MAX,
                seq: u64::MAX,
            })
        {
            return Ok((Vec::new(), self.info().await?));
        }
        let end = to.map_or_else(|| "+".to_owned(), |id| id.to_string());
        let mut range = redis::cmd("XRANGE");
        range.arg(self.stream()).arg(format!("({after}")).arg(end);
        range.arg("COUNT").arg(count);
        let mut describe = redis::cmd("XINFO");
        describe.arg("STREAM").arg(self.stream());
        match self
            .client
            .read_together(self.stream(), &[range, describe])
            .await
        {
            Ok(mut replies) => {
                let info = replies
                    .pop()
                    .ok_or(RedisFailure::Protocol("a reply is missing"));
                let found = replies
                    .pop()
                    .ok_or(RedisFailure::Protocol("a reply is missing"))
                    .and_then(|reply| entries(reply, after))
                    .map_err(|e| client_error("read entries", &e))?;
                Ok((found, self.describe(info)?))
            }
            // A missing key fails `XINFO`; it has no entries.
            Err(e) => Ok((Vec::new(), self.describe(Err(e))?)),
        }
    }

    /// Whether the key was deleted or made again after `position`, a position with a count, was taken.
    pub(crate) fn made_again(position: &Position, info: &StreamInfo) -> bool {
        position.count.is_some_and(|count| {
            info.last < position.id || info.added.is_some_and(|added| added < count)
        })
    }

    /// Whether entries after `from` are gone, which is an error unless `failOnDataLoss` is `false`.
    pub(crate) fn check(&self, from: &Position, info: &StreamInfo) -> Result<Loss> {
        // Without a count the id may be one that a user named and that is still to come.
        let made_again = Self::made_again(from, info);
        let trimmed = info
            .removed()
            .zip(from.count)
            .is_some_and(|(removed, count)| removed > count);
        let (loss, available) = if made_again {
            (Loss::MadeAgain, "the key was deleted or made again")
        } else if trimmed || info.max_deleted > from.id.max(from.baseline) {
            (
                Loss::Removed,
                "some of them were trimmed or deleted before they were read",
            )
        } else {
            return Ok(Loss::None);
        };
        self.data_loss(format!("the entries after {}", from.id), available)?;
        Ok(loss)
    }

    /// At most `count` entries after `from`, and the position after them.
    ///
    /// The entries and the server's counters are read in one transaction, so an entry that is trimmed right after it was
    /// read does not count as lost.
    pub(crate) async fn page(
        &self,
        from: &Position,
        count: usize,
    ) -> Result<(Vec<Entry>, Position)> {
        let (mut found, mut info) = self.range(from.id, None, count).await?;
        let mut position = *from;
        let loss = self.check(from, &info)?;
        if loss == Loss::MadeAgain {
            position = Position::restarted();
            (found, info) = self.range(position.id, None, count).await?;
        }
        if loss != Loss::None {
            position.count = None;
            position.baseline = info.max_deleted;
        }
        if let Some(last) = found.last() {
            position.id = last.id;
        }
        // At the end, the entries before and the ones read now are all the stream ever had, unless some went unseen.
        if position.id == info.last
            && let Some((before, added)) = position.count.zip(info.added)
            && before + found.len() as u64 != added
        {
            self.data_loss(
                format!("the entries after {}", from.id),
                "some of them were trimmed or deleted before they were read",
            )?;
        }
        position.count = if position.id == info.last {
            info.added
        } else {
            position.count.map(|c| c + found.len() as u64)
        };
        Ok((found, position))
    }

    /// The position at most `limit` entries after `from`, or the stream's end.
    async fn cut(&self, from: Position, limit: Option<u64>) -> Result<Position> {
        let Some(mut left) = limit else {
            let info = self.info().await?;
            let lost = self.check(&from, &info)? != Loss::None;
            if !lost && info.last < from.id {
                return Ok(from);
            }
            let mut latest = Position::latest(&info);
            if !lost {
                latest.baseline = from.baseline;
            }
            return Ok(latest);
        };
        // Ids do not tell how many entries are between them, so they are counted by reading them.
        let mut position = from;
        while left > 0 {
            let most = self.options.max_records_per_fetch;
            let count = usize::try_from(left).map_or(most, |left| left.min(most));
            let (found, next) = self.page(&position, count).await?;
            position = next;
            left = left.saturating_sub(found.len() as u64);
            if found.len() < count {
                break;
            }
        }
        Ok(position)
    }
}

/// The smaller of the option and the trigger's row limit, none when the trigger asks for everything available.
fn row_limit(limit: &ReadLimit, option: Option<u64>) -> Option<u64> {
    fn rows(limit: &ReadLimit) -> Option<u64> {
        match limit {
            ReadLimit::MaxRows(rows) => Some(*rows),
            ReadLimit::Composite(limits) => limits.iter().filter_map(rows).min(),
            ReadLimit::SourceDefault
            | ReadLimit::All
            | ReadLimit::MaxFiles(_)
            | ReadLimit::MaxBytes(_) => None,
        }
    }
    if limit.reads_all() {
        return None;
    }
    rows(limit).into_iter().chain(option).min()
}

impl StreamSource for RedisSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn may_lose(&self) -> bool {
        !self.shared.options.fail_on_data_loss
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(self.shared.stream())])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move {
            let info = self.shared.info().await?;
            Ok(self.shared.options.starting.position(&info).encode())
        }
        .boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let limit = row_limit(limit, self.shared.options.max_offsets_per_trigger);
            let mut end = BTreeMap::new();
            for (split, from) in start {
                let to = self.shared.cut(Position::decode(from)?, limit).await?;
                end.insert(split.clone(), to.encode());
            }
            Ok(end)
        }
        .boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(unit(split, &from, to.as_ref()).map(|unit| unit.into_iter().collect())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        let reader = RedisReader::open(Arc::clone(&self.shared), self.schema(), &unit);
        ready(reader.map(|r| Box::new(r) as Box<dyn SplitReader>)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        positions: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        match positions {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a Redis stream is read by one reader")),
        }
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests;
