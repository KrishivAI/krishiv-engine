// SPDX-License-Identifier: Apache-2.0
//! Reads the messages between two positions, one page at a time.
//!
//! A pull consumer without acknowledgements delivers them. It is the reader's own, lives in the server's memory and is
//! made again from the reader's position whenever something is wrong with it, so no state on the server matters.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType, SchemaRef};
use async_nats::jetstream::Message;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;

use crate::client::{Session, pause};
use crate::error::NatsFailure;
use crate::offset::{Position, decode_unit};
use crate::options::{client_error, internal};
use crate::source::Shared;

/// The pause of an unbounded read after a page without messages.
const PACE: Duration = Duration::from_millis(200);
/// How long the server may hold a request for a page.
const WAIT: Duration = Duration::from_secs(1);
/// How often a page is tried.
const ATTEMPTS: u32 = 10;
/// The server drops a consumer that nobody asked for messages for this long.
const CONSUMER_LIFE: Duration = Duration::from_secs(60);
/// The bytes of a page, unless one message can be larger.
const PAGE_BYTES: usize = 8 << 20;
/// What a message has besides the payload that `max_payload` limits: its subjects.
const MESSAGE_EXTRA: usize = 64 << 10;

pub(crate) struct NatsReader {
    shared: Arc<Shared>,
    schema: SchemaRef,
    to: Option<Position>,
    /// Everything before it was returned.
    position: Position,
    pull: Option<Pull>,
    done: bool,
}

/// A consumer and what it is to deliver next.
struct Pull {
    session: Session,
    consumer: PullConsumer,
    /// The number of the next delivery. Another one tells that a delivery was lost on its way.
    expected: u64,
    /// Matching messages the server had not delivered yet.
    pending: u64,
}

struct Row {
    subject: String,
    sequence: u64,
    micros: i64,
    payload: Bytes,
    headers: Vec<(String, Vec<u8>)>,
}

/// One answer of the server, as the reader's next state.
struct Page {
    rows: Vec<Row>,
    position: Position,
    pull: Option<Pull>,
    done: bool,
}

/// The messages of one request.
#[derive(Default)]
struct Fetched {
    rows: Vec<Row>,
    /// The last sequence that was delivered, also when it is after the end.
    last: Option<u64>,
    /// The first sequence that was skipped: of a message that no longer exists or has another subject.
    hole: Option<u64>,
}

/// Why there is no page.
enum Fault {
    /// Worth another try with a new consumer, if the failure is one that passes.
    Nats(Option<Box<Session>>, NatsFailure),
    Fatal(KrishivError),
}

impl From<KrishivError> for Fault {
    fn from(error: KrishivError) -> Self {
        Self::Fatal(error)
    }
}

impl NatsReader {
    pub(crate) fn open(shared: Arc<Shared>, schema: SchemaRef, unit: &ReadUnit) -> Result<Self> {
        let (position, to) = decode_unit(unit)?;
        Ok(Self {
            shared,
            schema,
            to,
            position,
            pull: None,
            done: false,
        })
    }

    /// The next page. The position changes only after the last answer, so a call that is dropped can be made again:
    /// it only makes a new consumer.
    async fn advance(&mut self) -> Result<SplitEvent> {
        if self.done {
            return Ok(SplitEvent::End);
        }
        let mut pull = self.pull.take();
        let mut attempt = 0;
        let page = loop {
            let (session, failure) = match self.page(pull.take()).await {
                Ok(page) => break page,
                Err(Fault::Fatal(error)) => return Err(error),
                Err(Fault::Nats(session, failure)) => (session, failure),
            };
            if let Some(session) = &session {
                self.shared.client.failed(session, &failure).await;
            }
            attempt += 1;
            let passes = failure.is_transient()
                || failure.is_consumer_gone()
                || matches!(failure, NatsFailure::Protocol(_));
            if attempt >= ATTEMPTS || !passes {
                return Err(client_error("read messages", &failure));
            }
            tokio::time::sleep(pause(attempt)).await;
        };
        let event = if !page.rows.is_empty() {
            SplitEvent::Data(self.batch(page.rows)?)
        } else if page.done {
            SplitEvent::End
        } else {
            if self.to.is_none() {
                tokio::time::sleep(PACE).await;
            }
            SplitEvent::Idle
        };
        self.position = page.position;
        self.pull = page.pull;
        self.done = page.done;
        Ok(event)
    }

    /// A new consumer from the position on.
    async fn attach(&self) -> std::result::Result<Pull, Fault> {
        let session = self.shared.client.session().await;
        let session = session.map_err(|e| Fault::Nats(None, e))?;
        let fault = |failure| Fault::Nats(Some(Box::new(session.clone())), failure);
        let stream = session.jetstream.get_stream_no_info(self.shared.stream());
        let stream = stream.await.map_err(|e| fault(NatsFailure::of(&e)))?;
        let config = pull::Config {
            deliver_policy: DeliverPolicy::ByStartSequence {
                start_sequence: self.position.next.max(1),
            },
            ack_policy: AckPolicy::None,
            filter_subjects: self.shared.options.subjects.clone(),
            inactive_threshold: CONSUMER_LIFE,
            memory_storage: true,
            ..pull::Config::default()
        };
        let consumer = stream.create_consumer(config).await;
        let consumer = consumer.map_err(|e| fault(NatsFailure::of(&e)))?;
        let pending = consumer.cached_info().num_pending;
        Ok(Pull {
            session,
            consumer,
            expected: 1,
            pending,
        })
    }

    async fn page(&self, pull: Option<Pull>) -> std::result::Result<Page, Fault> {
        let mut position = self.position;
        let mut pull = if let Some(pull) = pull {
            pull
        } else {
            let pull = self.attach().await?;
            // Asked after the consumer was made, so that the answer is about the stream the consumer reads.
            let info = self.shared.info().await?;
            position = self.shared.check(&position, &info)?;
            if position.created != self.position.created || position.next < self.position.next {
                // The consumer begins too late. A bounded read has nothing more to find in this stream.
                return Ok(Page {
                    rows: Vec::new(),
                    position: self.to.unwrap_or(position),
                    pull: None,
                    done: self.to.is_some(),
                });
            }
            pull
        };
        let fetched = self.fetch(&mut pull, position).await;
        let fetched = fetched.map_err(|e| Fault::Nats(Some(Box::new(pull.session.clone())), e))?;
        let hole = fetched.hole;
        if let Some(last) = fetched.last {
            position.next = last.saturating_add(1);
        }
        let mut page = Page {
            rows: fetched.rows,
            position,
            pull: Some(pull),
            done: false,
        };
        let tail = match self.to {
            Some(to) => self.finish(&mut page, to).await?,
            None if fetched.last.is_none() => {
                self.skip(&mut page).await?;
                None
            }
            None => None,
        };
        if let Some(hole) = hole.or(tail) {
            self.check_hole(&page.position, hole).await?;
        }
        Ok(page)
    }

    /// Asks for one page of messages.
    async fn fetch(
        &self,
        pull: &mut Pull,
        position: Position,
    ) -> std::result::Result<Fetched, NatsFailure> {
        if self
            .to
            .is_some_and(|to| position.next >= to.next || pull.pending == 0)
        {
            return Ok(Fetched::default());
        }
        let limit = self.shared.options.client.timeout.saturating_add(WAIT);
        tokio::time::timeout(limit, self.request(pull, position))
            .await
            .unwrap_or(Err(NatsFailure::Timeout))
    }

    async fn request(
        &self,
        pull: &mut Pull,
        position: Position,
    ) -> std::result::Result<Fetched, NatsFailure> {
        let most = self.shared.options.max_records_per_fetch;
        let count = self.to.map_or(most, |to| {
            let left = to.next.saturating_sub(position.next.max(1)).max(1);
            usize::try_from(left).map_or(most, |left| left.min(most))
        });
        let largest = pull.session.client.server_info().max_payload;
        let request = pull.consumer.fetch().max_messages(count).expires(WAIT);
        let request = request.max_bytes(PAGE_BYTES.max(largest.saturating_add(MESSAGE_EXTRA)));
        let messages = request.messages().await;
        let mut messages = messages.map_err(|e| NatsFailure::of(&e))?;
        let mut fetched = Fetched::default();
        // Nothing is expected at the very start of a stream.
        let mut next = (position.next > 0).then_some(position.next);
        while let Some(message) = messages.next().await {
            let message = match message {
                Ok(message) => message,
                // The page was full, or the next request says what is wrong.
                Err(_) if fetched.last.is_some() => break,
                Err(e) => return Err(status(&*e)),
            };
            let info = message.info().map_err(|e| NatsFailure::of(&*e))?;
            if info.consumer_sequence != pull.expected {
                if fetched.last.is_some() {
                    // The next page finds the same gap and makes a new consumer.
                    break;
                }
                return Err(NatsFailure::Protocol("a delivery is missing"));
            }
            let (sequence, pending) = (info.stream_sequence, info.pending);
            let micros = i64::try_from(info.published.unix_timestamp_nanos() / 1000);
            let micros =
                micros.map_err(|_| NatsFailure::Protocol("a message has no valid time"))?;
            pull.expected += 1;
            pull.pending = pending;
            if next.is_some_and(|next| sequence < next) {
                return Err(NatsFailure::Protocol("a message came out of order"));
            }
            if fetched.hole.is_none() {
                fetched.hole = next.filter(|next| sequence > *next);
            }
            next = Some(sequence.saturating_add(1));
            fetched.last = Some(sequence);
            let end = self.to.map_or(u64::MAX, |to| to.next);
            if sequence < end {
                fetched.rows.push(self.row(message, sequence, micros));
            }
            if sequence.saturating_add(1) >= end || (self.to.is_some() && pending == 0) {
                break;
            }
        }
        Ok(fetched)
    }

    fn row(&self, message: Message, sequence: u64, micros: i64) -> Row {
        let message = message.message;
        let mut headers = Vec::new();
        if self.shared.options.include_headers
            && let Some(map) = &message.headers
        {
            for (name, values) in map.iter() {
                headers.extend(
                    values
                        .iter()
                        .map(|value| (name.to_string(), value.as_str().as_bytes().to_vec())),
                );
            }
            // The map has no order; the values of one name keep theirs.
            headers.sort_by(|a, b| a.0.cmp(&b.0));
        }
        Row {
            subject: message.subject.to_string(),
            sequence,
            micros,
            payload: message.payload,
            headers,
        }
    }

    /// Sets whether a bounded read is done after `page`. Returns where a hole at its end begins.
    async fn finish(
        &self,
        page: &mut Page,
        to: Position,
    ) -> std::result::Result<Option<u64>, Fault> {
        let next = page.position.next;
        let mut hole = None;
        if next < to.next {
            let more = page.pull.as_ref().is_some_and(|pull| pull.pending > 0);
            if more && !page.rows.is_empty() {
                return Ok(None);
            }
            // The consumer has no more, but it may be on a replica that is behind the stream's leader.
            if self
                .shared
                .next_match(next)
                .await?
                .is_some_and(|found| found < to.next)
            {
                let pull = page.pull.take();
                if page.rows.is_empty() {
                    let failure = NatsFailure::Protocol("the consumer does not have every message");
                    return Err(Fault::Nats(
                        pull.map(|pull| Box::new(pull.session)),
                        failure,
                    ));
                }
                return Ok(None);
            }
            hole = (next > 0).then_some(next);
        }
        page.position = to;
        page.done = true;
        Ok(hole)
    }

    /// Moves an unbounded read that found nothing past messages of other subjects, so that it does not count them as
    /// lost when the stream drops them.
    async fn skip(&self, page: &mut Page) -> Result<()> {
        let info = self.shared.info().await?;
        let position = self.shared.check(&page.position, &info)?;
        if position != page.position {
            page.position = position;
            page.pull = None;
            return Ok(());
        }
        match self.shared.next_match(position.next).await? {
            // It arrived just now, or was lost on its way: a new consumer has it in both cases.
            Some(found) if found <= info.last => page.pull = None,
            _ => {
                // The stream may have dropped messages between the two requests: they count as lost.
                let later = self.shared.info().await?;
                let checked = self.shared.check(&page.position, &later)?;
                if checked == page.position {
                    page.position.next = info.end().max(position.next);
                } else {
                    page.position = checked;
                    page.pull = None;
                }
            }
        }
        Ok(())
    }

    /// Messages that the stream dropped before they were delivered are lost. The server is asked after the page: what is
    /// there then was there before.
    async fn check_hole(&self, position: &Position, hole: u64) -> Result<()> {
        let info = self.shared.info().await?;
        let available = if info.created != position.created {
            "the stream was deleted and made again".to_owned()
        } else if info.first > hole {
            format!("the stream begins at {}", info.first)
        } else {
            return Ok(());
        };
        let wanted = format!("the messages from sequence {hole}");
        self.shared.data_loss(wanted, &available)
    }

    fn batch(&self, rows: Vec<Row>) -> Result<Batch> {
        self.record_batch(rows)
            .map(Batch::new)
            .map_err(|e| internal(&format!("NATS batch: {e}")))
    }

    fn record_batch(&self, rows: Vec<Row>) -> std::result::Result<RecordBatch, ArrowError> {
        let count = rows.len();
        let mut values = BinaryViewBuilder::with_capacity(count);
        let mut subjects = StringViewBuilder::with_capacity(count);
        let mut sequences = Vec::with_capacity(count);
        let mut times = Vec::with_capacity(count);
        let mut names = StringViewBuilder::new();
        let mut contents = BinaryViewBuilder::new();
        let mut lengths = Vec::with_capacity(count);
        for row in rows {
            values.append_value(&row.payload);
            subjects.append_value(&row.subject);
            let sequence = i64::try_from(row.sequence);
            sequences.push(sequence.map_err(|e| ArrowError::ExternalError(Box::new(e)))?);
            times.push(row.micros);
            lengths.push(row.headers.len());
            for (name, content) in row.headers {
                names.append_value(name);
                contents.append_value(content);
            }
        }
        let stream = std::iter::repeat_n(self.shared.stream(), count);
        let times = TimestampMicrosecondArray::from(times);
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            Arc::new(subjects.finish()),
            Arc::new(StringViewArray::from_iter_values(stream)),
            Arc::new(Int64Array::from(sequences)),
            Arc::new(times.with_data_type(DataType::Timestamp.to_arrow())),
        ];
        if self.shared.options.include_headers {
            let (names, contents) = (Arc::new(names.finish()), Arc::new(contents.finish()));
            columns.push(self.headers(lengths, names, contents)?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }

    /// The column `headers`, of the type the schema has.
    fn headers(
        &self,
        lengths: Vec<usize>,
        names: ArrayRef,
        values: ArrayRef,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let bad = || ArrowError::SchemaError("the column `headers` has another type".to_owned());
        let ArrowType::List(item) = self.schema.field_with_name("headers")?.data_type() else {
            return Err(bad());
        };
        let ArrowType::Struct(parts) = item.data_type() else {
            return Err(bad());
        };
        let items = StructArray::try_new(parts.clone(), vec![names, values], None)?;
        let offsets = OffsetBuffer::from_lengths(lengths);
        let list = ListArray::try_new(Arc::clone(item), offsets, Arc::new(items), None)?;
        Ok(Arc::new(list))
    }
}

/// The failure in an item of a page. A status of the server has no type of its own; it is about the consumer and not the
/// connection.
fn status(error: &(dyn std::error::Error + 'static)) -> NatsFailure {
    match NatsFailure::of(error) {
        NatsFailure::Transport { detail } => {
            tracing::debug!(detail, "NATS: a request for messages failed");
            NatsFailure::Protocol("the server ended a request for messages")
        }
        failure => failure,
    }
}

impl SplitReader for NatsReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.advance().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
