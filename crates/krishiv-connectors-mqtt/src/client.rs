// SPDX-License-Identifier: Apache-2.0
//! A connection to a broker, and the publisher over it. The subscriber is in `subscriber.rs`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use krishiv_store::egress::EgressScope;
use rustls::ClientConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::time::{Instant, timeout, timeout_at};

use crate::connect::{self, Login, Node, Stream, Tls, pause};
use crate::error::{MqttError, reason};
use crate::packet::{Connect, MAX_LENGTH, Packet, Properties, Publish, Qos, Version};

/// Unacknowledged messages of a publisher, when the broker allows as many.
const IN_FLIGHT: u16 = 1_000;
/// Bytes a publisher encodes ahead of the socket.
const AHEAD: usize = 1024 * 1024;

/// Where the broker is and how to talk to it.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) servers: Vec<Node>,
    pub(crate) tls: Option<Tls>,
    pub(crate) login: Login,
    pub(crate) version: Version,
    /// For one request.
    pub(crate) timeout: Duration,
    /// For getting a lost connection back.
    pub(crate) reconnect: Duration,
}

/// The settings, ready for use.
#[derive(Debug)]
pub(crate) struct Broker {
    pub(crate) settings: Settings,
    tls: Option<Arc<ClientConfig>>,
    scope: EgressScope,
}

/// How a connection treats the session of its client id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Session {
    /// Drops what the broker has, and leaves nothing.
    Clean,
    /// Goes on with what the broker has; the broker keeps it for so many seconds after the connection.
    Kept(u32),
}

/// An open connection.
pub(crate) struct Link {
    pub(crate) reader: Reader,
    pub(crate) writer: Writer,
    pub(crate) session_present: bool,
    /// What the broker said about itself.
    pub(crate) server: Properties,
}

pub(crate) struct Reader {
    stream: ReadHalf<Box<dyn Stream>>,
    input: BytesMut,
    version: Version,
}

pub(crate) struct Writer {
    stream: WriteHalf<Box<dyn Stream>>,
    output: BytesMut,
    version: Version,
}

impl Reader {
    /// The next packet. A dropped future loses nothing.
    pub(crate) async fn read(&mut self) -> Result<Packet, MqttError> {
        loop {
            if let Some(packet) = Packet::decode(self.version, &mut self.input)? {
                return Ok(packet);
            }
            let read = self.stream.read_buf(&mut self.input).await;
            if read.map_err(|e| MqttError::transport(&e))? == 0 {
                return Err(MqttError::Closed);
            }
        }
    }
}

impl Writer {
    pub(crate) fn put(&mut self, packet: &Packet) -> Result<(), MqttError> {
        packet.encode(self.version, &mut self.output)
    }

    pub(crate) fn waiting(&self) -> usize {
        self.output.len()
    }

    /// Writes what is waiting. A dropped future loses nothing.
    pub(crate) async fn flush(&mut self) -> Result<(), MqttError> {
        while self.output.has_remaining() {
            let written = self.stream.write_buf(&mut self.output).await;
            if written.map_err(|e| MqttError::transport(&e))? == 0 {
                return Err(MqttError::Closed);
            }
        }
        let flushed = self.stream.flush().await;
        flushed.map_err(|e| MqttError::transport(&e))
    }
}

impl Broker {
    pub(crate) fn try_new(settings: Settings, scope: EgressScope) -> Result<Self, MqttError> {
        let tls = settings.tls.as_ref().map(Tls::config).transpose()?;
        Ok(Self {
            settings,
            tls: tls.map(Arc::new),
            scope,
        })
    }

    /// Connects to the first server that answers.
    pub(crate) async fn connect(
        &self,
        client_id: &str,
        session: Session,
        keep_alive: u16,
    ) -> Result<Link, MqttError> {
        let mut last = MqttError::client("no server is given");
        for node in &self.settings.servers {
            let link = self.connect_to(node, client_id, session, keep_alive);
            match timeout(self.settings.timeout, link).await {
                Ok(Ok(link)) => return Ok(link),
                Ok(Err(e)) if !e.is_transient() => return Err(e),
                Ok(Err(e)) => last = e,
                Err(_) => last = MqttError::Timeout,
            }
        }
        Err(last)
    }

    async fn connect_to(
        &self,
        node: &Node,
        client_id: &str,
        session: Session,
        keep_alive: u16,
    ) -> Result<Link, MqttError> {
        let stream = connect::open(node, self.tls.as_ref(), &self.scope).await?;
        let (reader, writer) = tokio::io::split(stream);
        let version = self.settings.version;
        let mut reader = Reader {
            stream: reader,
            input: BytesMut::new(),
            version,
        };
        let mut writer = Writer {
            stream: writer,
            output: BytesMut::new(),
            version,
        };
        let login = &self.settings.login;
        writer.put(&Packet::Connect(Connect {
            clean: session == Session::Clean,
            keep_alive,
            client_id: client_id.to_owned(),
            user: login.user.clone(),
            password: login
                .password
                .as_ref()
                .map(|p| Bytes::copy_from_slice(p.expose_secret().as_bytes())),
            properties: Properties {
                session_expiry: match session {
                    Session::Clean => None,
                    Session::Kept(seconds) => Some(seconds),
                },
                ..Properties::default()
            },
        }))?;
        writer.flush().await?;
        match reader.read().await? {
            Packet::ConnAck {
                session_present,
                code: reason::SUCCESS,
                properties,
            } => Ok(Link {
                reader,
                writer,
                session_present,
                server: properties,
            }),
            Packet::ConnAck {
                code, properties, ..
            } => Err(MqttError::service(
                code,
                properties.reason.unwrap_or_default(),
            )),
            _ => Err(MqttError::Protocol("no answer to CONNECT")),
        }
    }

    /// Ends the session of a client id: its connection, its subscriptions and what is queued for it.
    pub(crate) async fn forget(&self, client_id: &str) -> Result<(), MqttError> {
        let mut link = self.connect(client_id, Session::Clean, 0).await?;
        link.writer.put(&bye())?;
        timeout(self.settings.timeout, link.writer.flush())
            .await
            .map_err(|_| MqttError::Timeout)?
    }
}

/// The packet that ends a connection in order.
pub(crate) fn bye() -> Packet {
    Packet::Disconnect {
        code: reason::SUCCESS,
        properties: Properties::default(),
    }
}

/// The error a DISCONNECT of the broker is.
pub(crate) fn disconnected(code: u8, properties: Properties) -> MqttError {
    if code == reason::SUCCESS {
        MqttError::Closed
    } else {
        MqttError::service(code, properties.reason.unwrap_or_default())
    }
}

/// Sends messages with QoS 1 or 2 and waits for the acknowledgements.
pub(crate) struct Publisher {
    broker: Arc<Broker>,
    client_id: String,
    link: Option<Link>,
}

impl std::fmt::Debug for Publisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publisher")
            .field("client_id", &self.client_id)
            .field("connected", &self.link.is_some())
            .finish_non_exhaustive()
    }
}

impl Publisher {
    pub(crate) fn new(broker: Arc<Broker>, client_id: String) -> Self {
        Self {
            broker,
            client_id,
            link: None,
        }
    }

    /// Returns when the broker has every message. A message whose acknowledgement is lost with the connection is sent
    /// again, so the broker can have it twice.
    pub(crate) async fn send(&mut self, messages: &[Publish]) -> Result<(), MqttError> {
        let mut acked = vec![false; messages.len()];
        let mut left = messages.len();
        let mut attempt = 0;
        let mut deadline = Instant::now() + self.broker.settings.reconnect;
        while left > 0 {
            let e = match self.attempt(messages, &mut acked).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            self.link = None;
            let now_left = acked.iter().filter(|done| !**done).count();
            if now_left < left {
                left = now_left;
                attempt = 0;
                deadline = Instant::now() + self.broker.settings.reconnect;
            }
            let wait = pause(attempt);
            if !e.is_transient() || Instant::now() + wait >= deadline {
                return Err(e);
            }
            tracing::debug!(
                detail = e.log_detail(),
                "MQTT publisher connects again: {e}"
            );
            tokio::time::sleep(wait).await;
            attempt += 1;
        }
        Ok(())
    }

    async fn attempt(&mut self, messages: &[Publish], acked: &mut [bool]) -> Result<(), MqttError> {
        // Taken out, so that a dropped or failed exchange leaves no connection in an unknown state.
        let mut link = match self.link.take() {
            Some(link) => link,
            None => {
                self.broker
                    .connect(&self.client_id, Session::Clean, 0)
                    .await?
            }
        };
        exchange(&mut link, messages, acked, self.broker.settings.timeout).await?;
        self.link = Some(link);
        Ok(())
    }

    /// Ends the connection in order.
    pub(crate) async fn close(&mut self) {
        if let Some(mut link) = self.link.take()
            && link.writer.put(&bye()).is_ok()
        {
            // The messages are acknowledged; what happens to the farewell does not matter.
            let _ = timeout(Duration::from_secs(1), link.writer.flush()).await;
        }
    }
}

/// Sends the messages that are not acknowledged, over one connection.
async fn exchange(
    link: &mut Link,
    messages: &[Publish],
    acked: &mut [bool],
    patience: Duration,
) -> Result<(), MqttError> {
    let window = usize::from(
        link.server
            .receive_maximum
            .unwrap_or(u16::MAX)
            .min(IN_FLIGHT),
    );
    if window == 0 {
        return Err(MqttError::Protocol("a receive maximum of 0"));
    }
    let largest = link
        .server
        .maximum_packet_size
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(MAX_LENGTH + 5);
    let mut flying: HashMap<u16, usize> = HashMap::new();
    let mut todo = messages
        .iter()
        .enumerate()
        .filter(|(i, _)| !acked.get(*i).copied().unwrap_or(true))
        .map(|(i, m)| (i, m.clone()))
        .collect::<Vec<_>>()
        .into_iter()
        .peekable();
    let mut id = 0_u16;
    let mut deadline = Instant::now() + patience;
    loop {
        while flying.len() < window && link.writer.waiting() < AHEAD {
            let Some((index, mut message)) = todo.next() else {
                break;
            };
            fits(&link.server, &message)?;
            loop {
                id = id.checked_add(1).unwrap_or(1);
                if !flying.contains_key(&id) {
                    break;
                }
            }
            message.id = id;
            let before = link.writer.waiting();
            link.writer.put(&Packet::Publish(message))?;
            if link.writer.waiting() - before > largest {
                return Err(MqttError::client(
                    "a message is larger than the broker accepts",
                ));
            }
            flying.insert(id, index);
        }
        if flying.is_empty() && todo.peek().is_none() && link.writer.waiting() == 0 {
            return Ok(());
        }
        let Link { reader, writer, .. } = link;
        let packet = timeout_at(deadline, async {
            tokio::select! {
                sent = writer.flush(), if writer.waiting() > 0 => sent.map(|()| None),
                packet = reader.read() => packet.map(Some),
            }
        })
        .await
        .map_err(|_| MqttError::Timeout)??;
        deadline = Instant::now() + patience;
        match packet {
            None | Some(Packet::PingResp) => {}
            Some(Packet::PubRec { id, code }) if code < 0x80 && flying.contains_key(&id) => {
                link.writer.put(&Packet::PubRel {
                    id,
                    code: reason::SUCCESS,
                })?;
            }
            Some(
                Packet::PubAck { id, code }
                | Packet::PubRec { id, code }
                | Packet::PubComp { id, code },
            ) => {
                let Some(index) = flying.remove(&id) else {
                    return Err(MqttError::Protocol("an acknowledgement of no message"));
                };
                if code >= 0x80 {
                    return Err(MqttError::service(code, ""));
                }
                if let Some(done) = acked.get_mut(index) {
                    *done = true;
                }
            }
            Some(Packet::Disconnect { code, properties }) => {
                return Err(disconnected(code, properties));
            }
            Some(_) => return Err(MqttError::Protocol("a packet that no publisher gets")),
        }
    }
}

/// Whether the broker takes such a message.
fn fits(server: &Properties, message: &Publish) -> Result<(), MqttError> {
    if server.maximum_qos.is_some_and(|q| message.qos.bits() > q) || message.qos == Qos::AtMostOnce
    {
        return Err(MqttError::client(
            "the broker does not take messages of this QoS",
        ));
    }
    if message.retain && server.retain_available == Some(false) {
        return Err(MqttError::client("the broker does not retain messages"));
    }
    Ok(())
}
