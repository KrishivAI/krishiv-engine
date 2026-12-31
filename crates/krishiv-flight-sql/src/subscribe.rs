// SPDX-License-Identifier: Apache-2.0
//! Table changelog subscriptions over `DoExchange` (0.4 S19).
//!
//! The client's first message carries a `FlightDescriptor` whose command is an `Any` of
//! [`Subscribe`]. The server answers with one Arrow stream of the table's commits: each data
//! message has a [`ChangeMetadata`] in `app_metadata`. The client may send [`Ack`]s; cursors are
//! client-side only, so the server reads and discards them. To resume, subscribe again with the
//! last acknowledged position (at least once). The stream ends with an error when its session is
//! closed or the caller's token expires.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::sql::Any;
use arrow_flight::{FlightData, FlightDescriptor};
use arrow_schema::SchemaRef;
use futures::stream::{BoxStream, Peekable};
use futures::{StreamExt, TryStreamExt};
use krishiv_session::TableSubscription;
use krishiv_session::auth::Authenticated;
use prost::Message;
use tokio::task::JoinSet;
use tonic::metadata::MetadataMap;
use tonic::{Response, Status, Streaming};

use crate::call::{CallSession, draining};
use crate::server::FlightSqlServer;
use crate::status::flight_status;

/// The `Any` type URL of [`Subscribe`].
pub(crate) const SUBSCRIBE_TYPE_URL: &str = "type.googleapis.com/krishiv.subscribe.v1.Subscribe";

/// The response header naming the position the subscription starts after; absent for a
/// subscription from the current state, whose position arrives with its last rows.
pub(crate) const POSITION_HEADER: &str = "x-krishiv-subscribe-position";

/// How long to wait before looking for a new commit again.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// The `DoExchange` response stream.
pub(crate) type ExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

/// `krishiv.subscribe.v1.Subscribe`.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct Subscribe {
    /// The table: `[catalog.][schema.]name` or ``delta.`path` ``.
    #[prost(string, tag = "1")]
    pub relation: String,
    /// `"full"` (the default, also when empty), `"latest"` or a position token.
    #[prost(string, tag = "2")]
    pub since: String,
    /// How long a subscriber may fall behind; `krishiv.subscribe.retention` when absent.
    #[prost(uint64, optional, tag = "3")]
    pub retention_ms: Option<u64>,
}

/// `krishiv.subscribe.v1.ChangeMetadata`: the `app_metadata` of a data message.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct ChangeMetadata {
    /// The position token of the commit these rows belong to.
    #[prost(string, tag = "1")]
    pub position: String,
    /// Whether this is the commit's last message: only then may `position` be acknowledged.
    #[prost(bool, tag = "2")]
    pub last_in_commit: bool,
}

/// What a subscription's response stream owns.
struct Cursor {
    server: FlightSqlServer,
    subscription: TableSubscription,
    /// Encoded messages of the current commit still to send.
    queue: VecDeque<FlightData>,
    /// The schema last sent.
    schema: Option<SchemaRef>,
    ended: bool,
    /// When the caller's token stops being valid, for a token that says so.
    expires_at: Option<SystemTime>,
    /// Keeps the Flight session in use for as long as the stream lives.
    _call: CallSession,
    /// Drains the client's messages (acks); aborted when the stream is dropped.
    _acks: JoinSet<()>,
}

/// The [`Subscribe`] of a first message's descriptor.
fn command_of(descriptor: Option<&FlightDescriptor>) -> Result<Subscribe, Status> {
    let malformed = || Status::invalid_argument("a malformed krishiv.subscribe.v1.Subscribe");
    let any = descriptor
        .and_then(|d| Any::decode(d.cmd.as_ref()).ok())
        .ok_or_else(malformed)?;
    Subscribe::decode(any.value.as_ref()).map_err(|_| malformed())
}

impl FlightSqlServer {
    /// `DoExchange(krishiv.subscribe.v1.Subscribe)`.
    pub(crate) async fn subscribe_exchange(
        &self,
        stream: Peekable<Streaming<FlightData>>,
        descriptor: Option<&FlightDescriptor>,
        metadata: &MetadataMap,
        caller: &Authenticated,
    ) -> Result<Response<ExchangeStream>, Status> {
        let command = command_of(descriptor)?;
        let mut call = self.call_session(metadata, caller).await?;
        let subscription = {
            let entry = Arc::clone(&call.entry);
            let _gate = entry.shared().await;
            entry
                .session()
                .subscribe(
                    &command.relation,
                    &command.since,
                    command.retention_ms.map(Duration::from_millis),
                )
                .await
                .map_err(|e| flight_status(&e))?
        };
        let position = subscription
            .position()
            .map(|p| p.parse())
            .transpose()
            .map_err(|_| Status::internal("a position that is not a header value"))?;
        let mut headers = Response::new(());
        call.cookie_on(&mut headers);
        call.kept();
        let mut acks = JoinSet::new();
        acks.spawn(async move {
            let mut stream = stream;
            while let Some(Ok(_)) = stream.next().await {}
        });
        let cursor = Cursor {
            server: self.clone(),
            subscription,
            queue: VecDeque::new(),
            schema: None,
            ended: false,
            expires_at: caller
                .credential
                .as_ref()
                .map(krishiv_session::auth::InboundCredential::expires_at),
            _call: call,
            _acks: acks,
        };
        let mut response = Response::new(futures::stream::unfold(cursor, next_message).boxed());
        *response.metadata_mut() = std::mem::take(headers.metadata_mut());
        if let Some(position) = position {
            response.metadata_mut().insert(POSITION_HEADER, position);
        }
        Ok(response)
    }
}

/// The next message of the stream; an error ends it.
async fn next_message(mut cursor: Cursor) -> Option<(Result<FlightData, Status>, Cursor)> {
    loop {
        if cursor.ended {
            return None;
        }
        let failed = if cursor.server.draining() {
            draining()
        } else if cursor.expires_at.is_some_and(|t| t <= SystemTime::now()) {
            Status::unauthenticated("the token of this subscription expired")
        } else if let Some(data) = cursor.queue.pop_front() {
            return Some((Ok(data), cursor));
        } else {
            match cursor.subscription.next_commit().await {
                Ok(Some(commit)) => match encode(commit, &mut cursor.schema).await {
                    Ok(messages) => {
                        cursor.queue = messages;
                        continue;
                    }
                    Err(s) => s,
                },
                Ok(None) => {
                    tokio::time::sleep(POLL_INTERVAL).await;
                    continue;
                }
                Err(e) => flight_status(&e),
            }
        };
        cursor.ended = true;
        return Some((Err(failed), cursor));
    }
}

/// The messages of one commit: the schema when it differs from the last one sent, then the rows.
/// A commit without rows sends nothing.
async fn encode(
    commit: krishiv_session::ChangeCommit,
    sent: &mut Option<SchemaRef>,
) -> Result<VecDeque<FlightData>, Status> {
    let mut messages = VecDeque::new();
    let batches: Vec<_> = commit
        .batches
        .into_iter()
        .filter(|b| b.num_rows() > 0)
        .collect();
    let Some(schema) = batches.first().map(RecordBatch::schema) else {
        return Ok(messages);
    };
    let encoded: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_schema(Arc::clone(&schema))
        .build(futures::stream::iter(batches.into_iter().map(Ok)))
        .try_collect()
        .await
        .map_err(|e| Status::internal(format!("cannot encode a commit: {e}")))?;
    let new_schema = sent.as_ref() != Some(&schema);
    messages.extend(encoded.into_iter().skip(usize::from(!new_schema)));
    *sent = Some(schema);
    let data = usize::from(new_schema);
    let last = messages.len().saturating_sub(1);
    for (i, message) in messages.iter_mut().enumerate().skip(data) {
        message.app_metadata = ChangeMetadata {
            position: commit.position.clone(),
            last_in_commit: commit.complete && i == last,
        }
        .encode_to_vec()
        .into();
    }
    Ok(messages)
}
