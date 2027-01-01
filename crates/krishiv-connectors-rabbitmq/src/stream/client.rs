// SPDX-License-Identifier: Apache-2.0
//! One connection of the stream protocol, and a subscription that survives the loss of its connection.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use tokio::time::{Instant, sleep_until, timeout, timeout_at};
use tracing::warn;

use super::chunk::Chunk;
use super::{Answer, Begin, Frame, Request};
use crate::broker::{Broker, Reader, Writer, halves};
use crate::connect::{Node, pause};
use crate::error::{RabbitError, response};

/// How many chunks the broker may send ahead.
const CREDIT: u16 = 10;
/// The only subscription of a connection.
const SUBSCRIPTION: u8 = 1;
/// A second one, to look at the end of the stream on the same connection.
const PROBE: u8 = 2;
/// How often a quiet subscription asks the broker whether it is still there.
const POLL: Duration = Duration::from_secs(1);

const UNEXPECTED: RabbitError = RabbitError::Protocol("the broker sent an unexpected answer");

/// What a stream holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stats {
    /// The first offset that is left; 0 for a new stream.
    pub(crate) first: u64,
    /// The first offset of the last chunk that readers can see, when there is a chunk.
    pub(crate) last_chunk: Option<u64>,
}

impl Stats {
    fn new(answer: Answer) -> Result<Self, RabbitError> {
        let Answer::Stats(values) = answer else {
            return Err(UNEXPECTED);
        };
        let get = |name: &str| {
            let value = values
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| *value);
            // The broker writes "none" as a negative number.
            value
                .map(|value| u64::try_from(value).ok())
                .ok_or(UNEXPECTED)
        };
        Ok(Self {
            first: get("first_chunk_id")?.unwrap_or(0),
            last_chunk: get("committed_chunk_id")?,
        })
    }
}

/// A connection that is logged in.
pub(crate) struct Client {
    reader: Reader<Frame>,
    writer: Writer,
    timeout: Duration,
    number: u32,
    /// Chunks that came while something else was waited for.
    chunks: VecDeque<Bytes>,
    /// The chunk that came for [`PROBE`].
    probed: Option<Bytes>,
}

impl Client {
    async fn open(broker: &Broker, node: &Node) -> Result<Self, RabbitError> {
        let (reader, writer) = halves(broker.open(node).await?);
        let timeout = broker.settings.timeout;
        let mut client = Self {
            reader,
            writer,
            timeout,
            number: 0,
            chunks: VecDeque::new(),
            probed: None,
        };
        let about = [
            ("product", "krishiv"),
            ("version", env!("CARGO_PKG_VERSION")),
            ("platform", "Rust"),
        ];
        let about = about.map(|(name, value)| (name.to_owned(), value.to_owned()));
        client.ask(Request::PeerProperties(about.to_vec())).await?;
        let Answer::Mechanisms(offered) = client.ask(Request::SaslHandshake).await? else {
            return Err(UNEXPECTED);
        };
        let (mechanism, answer) = broker.sasl(&offered.join(" "))?;
        let login = Request::SaslAuthenticate {
            mechanism: mechanism.to_owned(),
            response: Bytes::from(answer),
        };
        client.ask(login).await?;
        let frame = loop {
            match client.reader.read().await? {
                Frame::Tune { frame, .. } => break frame,
                Frame::Heartbeat | Frame::Other => {}
                _ => return Err(UNEXPECTED),
            }
        };
        // No heartbeats: a quiet subscription asks for the statistics, which shows a dead connection as well.
        client.writer.put(&Frame::Tune {
            frame,
            heartbeat: 0,
        })?;
        client
            .ask(Request::Open {
                virtual_host: broker.settings.virtual_host.clone(),
            })
            .await?;
        Ok(client)
    }

    /// A connection to any of the brokers.
    async fn any(broker: &Broker, attempt: u32) -> Result<(Self, Node), RabbitError> {
        let mut nodes = broker.settings.servers.clone();
        let count = nodes.len().max(1);
        nodes.rotate_left(usize::try_from(attempt).unwrap_or(0) % count);
        let open = |node| {
            let made = async move { Ok((Self::open(broker, node).await?, Node::clone(node))) };
            made.boxed()
        };
        broker.first(&nodes, open).await
    }

    /// A connection to a broker that has `stream`: its leader, or the given brokers in turn when the addresses the
    /// brokers name are of no use here.
    pub(crate) async fn of(
        broker: &Broker,
        advertised: bool,
        stream: &str,
        attempt: u32,
    ) -> Result<Self, RabbitError> {
        let (mut client, node) = Self::any(broker, attempt).await?;
        if !advertised {
            return Ok(client);
        }
        let Answer::Leader(leader) = client
            .ask(Request::Metadata {
                stream: stream.to_owned(),
            })
            .await?
        else {
            return Err(UNEXPECTED);
        };
        let (host, port) = leader.ok_or_else(|| RabbitError::response(response::NOT_AVAILABLE))?;
        let port = u16::try_from(port).map_err(|_| UNEXPECTED)?;
        let leader = Node { host, port };
        if leader == node {
            return Ok(client);
        }
        client.close().await;
        let open = |node| Self::open(broker, node).boxed();
        broker.first(std::slice::from_ref(&leader), open).await
    }

    fn request(&mut self, request: Request) -> Result<u32, RabbitError> {
        self.number = self.number.wrapping_add(1);
        self.writer.put(&Frame::Request(self.number, request))?;
        Ok(self.number)
    }

    /// The next answer, as its number, code and content. Chunks go to `chunks`. Nothing is lost when the future is
    /// dropped.
    async fn step(&mut self) -> Result<Option<(u32, u16, Answer)>, RabbitError> {
        self.writer.flush().await?;
        match self.reader.read().await? {
            Frame::Answer(number, _, code, answer) => return Ok(Some((number, code, answer))),
            Frame::Deliver {
                subscription: PROBE,
                chunk,
            } => self.probed = Some(chunk),
            Frame::Deliver { chunk, .. } => self.chunks.push_back(chunk),
            Frame::Request(number, Request::Close { .. }) => {
                let key = Request::Close {
                    code: 0,
                    reason: String::new(),
                }
                .key();
                self.writer
                    .put(&Frame::Answer(number, key, response::OK, Answer::Nothing))?;
                // The broker closes the connection either way.
                let _sent = self.writer.flush().now_or_never();
                return Err(RabbitError::Closed);
            }
            Frame::Changed { code } | Frame::CreditRefused { code } => {
                return Err(RabbitError::response(code));
            }
            Frame::Heartbeat | Frame::Other => {}
            Frame::Request(..) | Frame::Tune { .. } | Frame::Credit { .. } => {
                return Err(UNEXPECTED);
            }
        }
        Ok(None)
    }

    pub(crate) async fn ask(&mut self, request: Request) -> Result<Answer, RabbitError> {
        let wanted = self.request(request)?;
        let limit = self.timeout;
        let answer = async {
            loop {
                match self.step().await? {
                    Some((number, response::OK, answer)) if number == wanted => return Ok(answer),
                    Some((number, code, _)) if number == wanted => {
                        return Err(RabbitError::response(code));
                    }
                    _ => {}
                }
            }
        };
        timeout(limit, answer)
            .await
            .unwrap_or(Err(RabbitError::Timeout))
    }

    async fn stats(&mut self, stream: &str) -> Result<Stats, RabbitError> {
        Stats::new(
            self.ask(Request::Stats {
                stream: stream.to_owned(),
            })
            .await?,
        )
    }

    fn subscribe(stream: &str, begin: Begin, credit: u16) -> Request {
        Request::Subscribe {
            subscription: SUBSCRIPTION,
            stream: stream.to_owned(),
            begin,
            credit,
        }
    }

    /// The first chunk from `begin` on, when there is one now, and what the stream holds.
    async fn peek(
        mut self,
        stream: &str,
        begin: Begin,
    ) -> Result<(Option<Chunk>, Stats), RabbitError> {
        self.ask(Self::subscribe(stream, begin, 1)).await?;
        // The broker sends the chunks that are there before it answers the next request.
        let stats = self.stats(stream).await?;
        let chunk = self.chunks.pop_front().map(Chunk::decode).transpose()?;
        self.close().await;
        Ok((chunk, stats))
    }

    /// The first and the end offset of `stream` as the broker of this connection has it. Behind a load balancer
    /// another connection can reach another replica.
    async fn end_here(mut self, stream: &str) -> Result<(u64, u64), RabbitError> {
        let found = self.probe_end(stream).await?;
        self.close().await;
        Ok(found)
    }

    /// The end of `stream`, then the first chunk from `time` on, both from the broker of this connection.
    async fn end_and_chunk_at(
        mut self,
        stream: &str,
        time: i64,
    ) -> Result<(u64, Option<Chunk>), RabbitError> {
        let (_, end) = self.probe_end(stream).await?;
        let (chunk, _) = self.peek(stream, Begin::Time(time)).await?;
        Ok((end, chunk))
    }

    async fn probe_end(&mut self, stream: &str) -> Result<(u64, u64), RabbitError> {
        self.ask(Request::Subscribe {
            subscription: PROBE,
            stream: stream.to_owned(),
            begin: Begin::Last,
            credit: 1,
        })
        .await?;
        let first = self.stats(stream).await?.first;
        let chunk = self.probed.take().map(Chunk::decode).transpose()?;
        Ok((first, chunk.map_or(first, |chunk| chunk.next)))
    }

    async fn close(mut self) {
        let close = Request::Close {
            code: response::OK,
            reason: "done".to_owned(),
        };
        // The broker notices the end of the connection as well.
        let _closed = timeout(Duration::from_secs(1), self.ask(close)).await;
    }
}

/// Repeats `call` after an error that can pass, until the time for that is over. `call` gets the number of the attempt.
async fn retried<'a, T>(
    broker: &'a Broker,
    call: impl Fn(u32) -> BoxFuture<'a, Result<T, RabbitError>>,
) -> Result<T, RabbitError> {
    let deadline = Instant::now() + broker.settings.reconnect;
    let mut attempt = 0;
    loop {
        match call(attempt).await {
            Err(e) if e.is_transient() && Instant::now() + pause(attempt) < deadline => {
                warn!(error = %e, detail = e.log_detail(), "a call to RabbitMQ failed, trying again");
                sleep_until(Instant::now() + pause(attempt)).await;
                attempt = attempt.saturating_add(1);
            }
            done => return done,
        }
    }
}

/// The streams of a super stream, in the order of its partitions.
pub(crate) async fn partitions(
    broker: &Broker,
    super_stream: &str,
) -> Result<Vec<String>, RabbitError> {
    let call = |attempt| {
        async move {
            let (mut client, _) = Client::any(broker, attempt).await?;
            let answer = client
                .ask(Request::Partitions {
                    super_stream: super_stream.to_owned(),
                })
                .await?;
            client.close().await;
            match answer {
                Answer::Streams(streams) => Ok(streams),
                _ => Err(UNEXPECTED),
            }
        }
        .boxed()
    };
    retried(broker, call).await
}

/// The first and the end offset of a stream, and the time of its last chunk with messages. The end is the one of a chunk with messages, because the broker does not
/// send its own chunks, and a reader would wait for them.
pub(crate) async fn bounds(
    broker: &Broker,
    advertised: bool,
    stream: &str,
) -> Result<(u64, u64, Option<i64>), RabbitError> {
    let (chunk, stats) = peek(broker, advertised, stream, Begin::Last).await?;
    Ok(match chunk {
        Some(chunk) => (stats.first, chunk.next, Some(chunk.time)),
        None => (stats.first, stats.first, None),
    })
}

/// The offset of the first message that the broker wrote at `time` (milliseconds since 1970) or later. Without such a
/// message it is the end, taken from a broker that has the stream at least up to `reach`: a replica that is behind
/// gets the time to connect again, then the call fails.
pub(crate) async fn at_time(
    broker: &Broker,
    advertised: bool,
    stream: &str,
    time: i64,
    reach: u64,
) -> Result<u64, RabbitError> {
    let offset = |chunk: Chunk| {
        if chunk.time >= time {
            chunk.first
        } else {
            chunk.next
        }
    };
    // A message of the time or later settles it, and so does an offset at `reach` or later.
    let settled = |chunk: &Chunk| chunk.time >= time || chunk.next >= reach;
    if let Some(chunk) = peek(broker, advertised, stream, Begin::Time(time)).await?.0
        && settled(&chunk)
    {
        return Ok(offset(chunk));
    }
    let deadline = Instant::now() + broker.settings.reconnect;
    let mut attempt = 0_u32;
    loop {
        // Messages can be written between two requests. So the end is read and the time looked up again: a message
        // from `time` on is then found, and without one, every message before the end is older. Both come over one
        // connection, as another one can reach another replica, and each round starts at the next broker.
        let call = |retry: u32| {
            let from = attempt.saturating_add(retry);
            async move {
                Client::of(broker, advertised, stream, from)
                    .await?
                    .end_and_chunk_at(stream, time)
                    .await
            }
            .boxed()
        };
        let (end, chunk) = retried(broker, call).await?;
        match chunk {
            Some(chunk) if settled(&chunk) => return Ok(offset(chunk)),
            None if end >= reach => return Ok(end),
            _ => {}
        }
        if Instant::now() + pause(attempt) >= deadline {
            return Err(RabbitError::Client {
                reason: "no broker reached has the stream up to the end of the read",
                detail: String::new(),
            });
        }
        sleep_until(Instant::now() + pause(attempt)).await;
        attempt = attempt.saturating_add(1);
    }
}

/// The first chunk from `begin` on, when there is one now, and what the stream holds.
pub(crate) async fn peek(
    broker: &Broker,
    advertised: bool,
    stream: &str,
    begin: Begin,
) -> Result<(Option<Chunk>, Stats), RabbitError> {
    let call = |attempt| {
        async move {
            Client::of(broker, advertised, stream, attempt)
                .await?
                .peek(stream, begin)
                .await
        }
        .boxed()
    };
    retried(broker, call).await
}

/// What a subscription has to tell.
#[derive(Debug)]
pub(crate) enum Step {
    /// Holds messages at or after the offset asked for, and maybe some before it.
    Chunk(Chunk),
    /// The stream begins after the offset asked for. The subscription goes on at `available`.
    Lost { wanted: u64, available: u64 },
    /// Everything the stream has now was returned.
    Quiet,
}

/// Reads one stream from an offset on.
pub(crate) struct Subscription {
    broker: Arc<Broker>,
    advertised: bool,
    /// Set when the broker connected to can be a replica: without the advertised addresses.
    grace: Option<Grace>,
    stream: String,
    /// The next offset to return.
    next: u64,
    link: Option<Link>,
    /// How many connections have subscribed.
    connections: u64,
    attempt: u32,
    /// Since when there is no connection.
    failing: Option<Instant>,
}

/// The connection of a subscription.
struct Link {
    client: Client,
    /// The number of the request for the statistics that is under way, and until when it may take.
    asked: Option<(u32, Instant)>,
    /// Whether a chunk came after that request.
    fresh: bool,
    /// The last statistics, taken after the subscription began.
    stats: Option<Stats>,
    /// Whether the first chunk was compared with the offset asked for.
    checked: bool,
    /// The first offset of the chunk whose gap the statistics are asked about.
    gap: Option<u64>,
    /// When to ask again, after the stream was quiet.
    again: Instant,
}

/// How long a replica that is behind the offset wanted may take to catch up.
struct Grace {
    since: Option<Instant>,
    limit: Duration,
}

impl Grace {
    /// The time left, none when it does not run.
    fn left(&self) -> Option<Duration> {
        let left = self.limit.checked_sub(self.since?.elapsed())?;
        (!left.is_zero()).then_some(left)
    }
}

impl Subscription {
    pub(crate) fn new(broker: Arc<Broker>, advertised: bool, stream: String, from: u64) -> Self {
        let grace = (!advertised).then(|| Grace {
            since: None,
            limit: broker.settings.reconnect,
        });
        Self {
            broker,
            advertised,
            grace,
            stream,
            next: from,
            link: None,
            connections: 0,
            attempt: 0,
            failing: None,
        }
    }

    /// How many connections have subscribed so far. Each one can have found another stream of the same name.
    pub(crate) fn connections(&self) -> u64 {
        self.connections
    }

    /// The next step. Nothing is lost when the future is dropped.
    pub(crate) async fn next(&mut self) -> Result<Step, RabbitError> {
        loop {
            match self.attempt().await {
                Ok(step) => {
                    (self.attempt, self.failing) = (0, None);
                    return Ok(step);
                }
                Err(e) if !e.is_transient() => return Err(e),
                Err(e) => {
                    self.link = None;
                    // A replica that is behind has its own time, after which the loss is reported. That time does not
                    // count against the one to reconnect, which is as long and would end first.
                    // Its pauses end with its time, so that the next connection can report the loss.
                    let wait = pause(self.attempt);
                    let wait = if let Some(left) = self.grace.as_ref().and_then(Grace::left) {
                        self.failing = None;
                        wait.min(left)
                    } else {
                        let since = *self.failing.get_or_insert_with(Instant::now);
                        if since.elapsed() + wait >= self.broker.settings.reconnect {
                            return Err(e);
                        }
                        wait
                    };
                    warn!(error = %e, detail = e.log_detail(), "a RabbitMQ stream was interrupted, connecting again");
                    self.attempt = self.attempt.saturating_add(1);
                    sleep_until(Instant::now() + wait).await;
                }
            }
        }
    }

    async fn attempt(&mut self) -> Result<Step, RabbitError> {
        let link = match &mut self.link {
            Some(link) => link,
            empty => {
                let mut client =
                    Client::of(&self.broker, self.advertised, &self.stream, self.attempt).await?;
                client
                    .ask(Client::subscribe(
                        &self.stream,
                        Begin::Offset(self.next),
                        CREDIT,
                    ))
                    .await?;
                let again = Instant::now();
                self.connections += 1;
                empty.insert(Link {
                    client,
                    asked: None,
                    fresh: false,
                    stats: None,
                    checked: false,
                    gap: None,
                    again,
                })
            }
        };
        let mut step = link.next(&self.stream, self.next, &mut self.grace).await?;
        // A shorter stream that gets no more messages sends no chunk, which would end the grace.
        if matches!(step, Step::Quiet)
            && let Some(grace) = &mut self.grace
            && grace
                .since
                .is_some_and(|since| since.elapsed() >= grace.limit)
            && let Some(link) = self.link.take()
        {
            let (first, end) = link.client.end_here(&self.stream).await?;
            grace.since = None;
            if end < self.next {
                step = Step::Lost {
                    wanted: self.next,
                    available: first,
                };
            }
        }
        match &step {
            Step::Chunk(chunk) => {
                self.next = chunk.next;
                if let Some(grace) = &mut self.grace {
                    grace.since = None;
                }
            }
            Step::Lost { wanted, available } => {
                self.next = *available;
                if available < wanted {
                    // The broker began at the end of the new stream.
                    self.link = None;
                }
            }
            Step::Quiet => {}
        }
        Ok(step)
    }
}

impl Link {
    async fn next(
        &mut self,
        stream: &str,
        wanted: u64,
        grace: &mut Option<Grace>,
    ) -> Result<Step, RabbitError> {
        // A caller that dropped the last call may come back long after the question.
        if let Some((_, deadline)) = &mut self.asked {
            *deadline = Instant::now() + self.client.timeout;
        }
        loop {
            if let Some(step) = self.ready(wanted, grace)? {
                return Ok(step);
            }
            if self.asked.is_none() {
                // After a quiet moment the stream gets some time before the next question.
                if let Ok(answer) = timeout_at(self.again, self.client.step()).await {
                    answer?;
                    continue;
                }
                let number = self.client.request(Request::Stats {
                    stream: stream.to_owned(),
                })?;
                self.asked = Some((number, Instant::now() + self.client.timeout));
                self.fresh = false;
            }
            let Some((number, deadline)) = self.asked else {
                continue;
            };
            let before = self.client.chunks.len();
            let answer = timeout_at(deadline, self.client.step())
                .await
                .unwrap_or(Err(RabbitError::Timeout))?;
            self.fresh |= self.client.chunks.len() > before;
            match answer {
                Some((answered, code, answer)) if answered == number => {
                    self.asked = None;
                    if code != response::OK {
                        return Err(RabbitError::response(code));
                    }
                    let stats = Stats::new(answer)?;
                    self.stats = Some(stats);
                    if !self.fresh && self.client.chunks.is_empty() {
                        self.again = Instant::now() + POLL;
                        if !self.checked && stats.first > wanted {
                            self.checked = true;
                            return Ok(Step::Lost {
                                wanted,
                                available: stats.first,
                            });
                        }
                        return Ok(Step::Quiet);
                    }
                }
                _ => {}
            }
        }
    }

    /// A step for which the broker need not be asked.
    fn ready(
        &mut self,
        wanted: u64,
        grace: &mut Option<Grace>,
    ) -> Result<Option<Step>, RabbitError> {
        while let Some(bytes) = self.client.chunks.front() {
            let chunk = Chunk::decode(bytes.clone())?;
            if chunk.next <= wanted && !self.checked {
                // A broker that has the offset begins with the chunk that holds it. This one attached to the end of a
                // stream that is shorter, so it is a new stream with the old name. Without the advertised addresses it
                // can also be a replica that is behind, so the broker is connected to again until it has the offset.
                if let Some(grace) = grace
                    && grace.since.get_or_insert_with(Instant::now).elapsed() < grace.limit
                {
                    return Err(RabbitError::response(response::NOT_AVAILABLE));
                }
                let Some(stats) = self.stats else {
                    return Ok(None);
                };
                return Ok(Some(Step::Lost {
                    wanted,
                    available: stats.first,
                }));
            }
            if chunk.first > wanted {
                // Either messages are gone, or the broker's own chunks fill the gap. Retention can remove messages
                // at any time, so only statistics asked for after the chunk came can tell.
                if self.gap != Some(chunk.first) {
                    self.gap = Some(chunk.first);
                    (self.asked, self.stats) = (None, None);
                }
                let Some(stats) = self.stats else {
                    return Ok(None);
                };
                self.checked = true;
                if stats.first > wanted {
                    return Ok(Some(Step::Lost {
                        wanted,
                        available: stats.first,
                    }));
                }
            }
            self.checked = true;
            self.client.chunks.pop_front();
            self.client.writer.put(&Frame::Credit {
                subscription: SUBSCRIPTION,
                credit: 1,
            })?;
            self.again = Instant::now();
            if chunk.next > wanted {
                return Ok(Some(Step::Chunk(chunk)));
            }
        }
        Ok(None)
    }
}
