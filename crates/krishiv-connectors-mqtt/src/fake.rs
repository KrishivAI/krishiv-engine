// SPDX-License-Identifier: Apache-2.0
//! An MQTT broker in memory, for the tests: sessions, shared subscriptions, `QoS` 1 and 2 with
//! repeats, retained messages, and faults at a chosen packet. It uses the crate's own codec, whose
//! bytes `packet/tests.rs` compares with the standard.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::{Bytes, BytesMut};
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::packet::{Packet, Properties, Publish, Qos, Version};

/// Messages a session has on their way at once; Mosquitto's default.
const WINDOW: usize = 20;

/// A kind of packet that the broker gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Connect,
    Publish,
    PubAck,
    PubRec,
    PubRel,
    Subscribe,
    Unsubscribe,
    Other,
}

/// What goes wrong at a packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Nothing goes wrong; the faults behind it wait for a later packet.
    Pass,
    /// The connection ends and the packet has no effect.
    Lost,
    /// The packet has its effect, and the connection ends before the answer.
    Unanswered,
    /// The answer is this code, and there is no other effect.
    Code(u8),
}

#[derive(Debug)]
struct Sent {
    id: u16,
    message: Publish,
    /// A PUBREC came.
    received: bool,
}

#[derive(Debug, Default)]
struct Session {
    kept: bool,
    subscriptions: BTreeMap<String, Qos>,
    queue: VecDeque<Publish>,
    sent: Vec<Sent>,
    last_id: u16,
    /// Identifiers of `QoS` 2 messages of the client that it has not released.
    taken: BTreeSet<u16>,
    connection: Option<(u64, UnboundedSender<Packet>)>,
}

#[derive(Debug, Default)]
pub(crate) struct State {
    /// What the CONNACK says.
    pub(crate) server: Properties,
    /// The `QoS` a subscription gets at most.
    pub(crate) offered: Option<Qos>,
    /// Messages clients published, in order.
    pub(crate) published: Vec<Publish>,
    /// Client id, clean start, user, password.
    pub(crate) connects: Vec<(String, bool, Option<String>, Option<Bytes>)>,
    /// The clients speak 3.1.1, which keeps every session that is not clean.
    old: bool,
    faults: VecDeque<(Kind, Fault)>,
    sessions: BTreeMap<String, Session>,
    retained: BTreeMap<String, Publish>,
    connections: u64,
    turn: usize,
}

pub(crate) struct Fake {
    address: SocketAddr,
    version: Version,
    state: Arc<Mutex<State>>,
    task: JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
        self.state().sessions.clear();
    }
}

/// Egress rules that allow the loopback address.
pub(crate) fn scope() -> EgressScope {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    Arc::new(policy).scope(Vec::<String>::new())
}

pub(crate) fn message(topic: &str, payload: &str, qos: Qos) -> Publish {
    Publish {
        dup: false,
        qos,
        retain: false,
        topic: topic.to_owned(),
        id: 0,
        properties: Properties::default(),
        payload: Bytes::copy_from_slice(payload.as_bytes()),
    }
}

impl Fake {
    pub(crate) async fn start() -> Self {
        Self::with(Version::V5).await
    }

    pub(crate) async fn with(version: Version) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            old: version == Version::V311,
            ..State::default()
        }));
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, version, Arc::clone(&shared)));
            }
        });
        Self {
            address,
            version,
            state,
            task,
        }
    }

    /// Options with the broker's address and short timeouts.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let url = format!("mqtt://{}", self.address);
        let version = match self.version {
            Version::V311 => "3.1.1",
            Version::V5 => "5",
        };
        let base = [
            ("url", url.as_str()),
            ("tls", "false"),
            ("protocolVersion", version),
            ("requestTimeoutMs", "2000"),
            ("reconnectTimeoutMs", "5000"),
        ];
        let all = base.iter().chain(more);
        all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// The next packet of this kind goes wrong, once the faults before it have happened.
    pub(crate) fn fault(&self, kind: Kind, fault: Fault) {
        self.state().faults.push_back((kind, fault));
    }

    /// Every fault has happened.
    pub(crate) fn faultless(&self) -> bool {
        self.state().faults.is_empty()
    }

    /// Another client publishes a message.
    pub(crate) fn publish(&self, message: Publish) {
        self.state().deliver(message);
    }

    /// Ends every connection; the sessions stay.
    pub(crate) fn cut(&self) {
        for session in self.state().sessions.values_mut() {
            session.connection = None;
        }
    }

    /// Loses every session, as a broker without a disk does at a restart.
    pub(crate) fn restart_empty(&self) {
        self.state().sessions.clear();
    }

    /// A client's subscriptions.
    pub(crate) fn filters(&self, client: &str) -> Vec<String> {
        let state = self.state();
        let session = state.sessions.get(client);
        session.map_or_else(Vec::new, |s| s.subscriptions.keys().cloned().collect())
    }

    /// Messages that no client has acknowledged.
    pub(crate) fn unacknowledged(&self) -> usize {
        let state = self.state();
        let sessions = state.sessions.values();
        sessions.map(|s| s.queue.len() + s.sent.len()).sum()
    }

    /// Waits up to five seconds.
    pub(crate) async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..1000 {
            if done(self) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("not in time: {what}");
    }
}

/// Whether a filter without `$share` has the topic.
fn matches(filter: &str, topic: &str) -> bool {
    let mut levels = topic.split('/');
    for part in filter.split('/') {
        if part == "#" {
            return true;
        }
        match levels.next() {
            Some(level) if part == "+" || part == level => {}
            _ => return false,
        }
    }
    levels.next().is_none()
}

/// The group and the filter of a shared subscription.
fn group(filter: &str) -> Option<(&str, &str)> {
    filter.strip_prefix("$share/")?.split_once('/')
}

impl Session {
    fn send(&self, packet: Packet) {
        if let Some((_, to)) = &self.connection {
            let _ = to.send(packet);
        }
    }

    fn take(&mut self, message: &Publish, qos: Qos) {
        let mut message = message.clone();
        message.qos = message.qos.min(qos);
        if message.qos == Qos::AtMostOnce {
            self.send(Packet::Publish(message));
        } else if self.kept || self.connection.is_some() {
            self.queue.push_back(message);
            self.pump();
        }
    }

    fn pump(&mut self) {
        while self.connection.is_some() && self.sent.len() < WINDOW {
            let Some(mut message) = self.queue.pop_front() else {
                return;
            };
            loop {
                self.last_id = self.last_id.checked_add(1).unwrap_or(1);
                if self.sent.iter().all(|s| s.id != self.last_id) {
                    break;
                }
            }
            message.id = self.last_id;
            self.sent.push(Sent {
                id: message.id,
                message: message.clone(),
                received: false,
            });
            self.send(Packet::Publish(message));
        }
    }

    /// Sends again what the client did not acknowledge.
    fn repeat(&mut self) {
        for sent in &self.sent {
            if sent.received {
                self.send(Packet::PubRel {
                    id: sent.id,
                    code: 0,
                });
            } else {
                let mut message = sent.message.clone();
                message.dup = true;
                self.send(Packet::Publish(message));
            }
        }
        self.pump();
    }
}

impl State {
    fn deliver(&mut self, message: Publish) {
        if message.retain {
            if message.payload.is_empty() {
                self.retained.remove(&message.topic);
            } else {
                self.retained.insert(message.topic.clone(), message.clone());
            }
        }
        let mut message = message;
        message.retain = false;
        let mut groups: BTreeMap<String, Vec<(String, Qos)>> = BTreeMap::new();
        for (client, session) in &mut self.sessions {
            let mut plain = None;
            for (filter, qos) in &session.subscriptions {
                match group(filter) {
                    Some((_, inner)) if matches(inner, &message.topic) => {
                        let members = groups.entry(filter.clone()).or_default();
                        members.push((client.clone(), *qos));
                    }
                    None if matches(filter, &message.topic) => {
                        plain = plain.max(Some(*qos));
                    }
                    _ => {}
                }
            }
            if let Some(qos) = plain {
                session.take(&message, qos);
            }
        }
        for mut members in groups.into_values() {
            let here = |(client, _): &(String, Qos)| self.sessions[client].connection.is_some();
            if members.iter().any(here) {
                members.retain(here);
            }
            self.turn += 1;
            let (client, qos) = &members[self.turn % members.len()];
            if let Some(session) = self.sessions.get_mut(client) {
                session.take(&message, *qos);
            }
        }
    }

    fn fault_at(&mut self, kind: Kind) -> Option<Fault> {
        match self.faults.front() {
            Some((at, _)) if *at == kind => self.faults.pop_front().map(|(_, fault)| fault),
            _ => None,
        }
    }

    /// The CONNECT of a client. An older connection of the same client ends.
    fn connect(
        &mut self,
        packet: Packet,
        connection: u64,
        to: &UnboundedSender<Packet>,
    ) -> Option<String> {
        let Packet::Connect(connect) = packet else {
            return None;
        };
        self.connects.push((
            connect.client_id.clone(),
            connect.clean,
            connect.user,
            connect.password,
        ));
        let fault = self.fault_at(Kind::Connect);
        let answer = |code, session_present, properties| {
            let _ = to.send(Packet::ConnAck {
                session_present,
                code,
                properties,
            });
        };
        match fault {
            Some(Fault::Code(code)) => {
                answer(code, false, Properties::default());
                return None;
            }
            Some(Fault::Lost) => return None,
            Some(Fault::Pass | Fault::Unanswered) | None => {}
        }
        if connect.clean {
            self.sessions.remove(&connect.client_id);
        }
        let present = self.sessions.contains_key(&connect.client_id);
        let session = self.sessions.entry(connect.client_id.clone()).or_default();
        session.kept = if self.old {
            !connect.clean
        } else {
            connect.properties.session_expiry.unwrap_or(0) > 0
        };
        session.connection = Some((connection, to.clone()));
        if fault == Some(Fault::Unanswered) {
            session.connection = None;
            return None;
        }
        answer(0, present, self.server.clone());
        session.repeat();
        Some(connect.client_id)
    }

    /// False ends the connection.
    fn handle(&mut self, client: &str, packet: Packet) -> bool {
        let kind = match &packet {
            Packet::Publish(_) => Kind::Publish,
            Packet::PubAck { .. } => Kind::PubAck,
            Packet::PubRec { .. } => Kind::PubRec,
            Packet::PubRel { .. } => Kind::PubRel,
            Packet::Subscribe { .. } => Kind::Subscribe,
            Packet::Unsubscribe { .. } => Kind::Unsubscribe,
            _ => Kind::Other,
        };
        let fault = self.fault_at(kind);
        if fault == Some(Fault::Lost) {
            return false;
        }
        let refused = match fault {
            Some(Fault::Code(code)) => Some(code),
            _ => None,
        };
        let Some(session) = self.sessions.get_mut(client) else {
            return false;
        };
        let mut published = None;
        let answer = match packet {
            Packet::Publish(message) => {
                let id = message.id;
                let code = refused.unwrap_or(0);
                match message.qos {
                    Qos::AtMostOnce => {
                        published = Some(message);
                        None
                    }
                    Qos::AtLeastOnce => {
                        published = refused.is_none().then_some(message);
                        Some(Packet::PubAck { id, code })
                    }
                    Qos::ExactlyOnce => {
                        if refused.is_none() && session.taken.insert(id) {
                            published = Some(message);
                        }
                        Some(Packet::PubRec { id, code })
                    }
                }
            }
            Packet::PubRel { id, .. } => {
                let code = if session.taken.remove(&id) { 0 } else { 0x92 };
                Some(Packet::PubComp { id, code })
            }
            Packet::PubAck { id, .. } | Packet::PubComp { id, .. } => {
                session.sent.retain(|sent| sent.id != id);
                session.pump();
                None
            }
            Packet::PubRec { id, .. } => {
                for sent in session.sent.iter_mut().filter(|sent| sent.id == id) {
                    sent.received = true;
                }
                Some(Packet::PubRel { id, code: 0 })
            }
            Packet::Subscribe { id, filters } => {
                let mut codes = Vec::new();
                let mut kept = Vec::new();
                for filter in filters {
                    if let Some(code) = refused {
                        codes.push(code);
                        continue;
                    }
                    let qos = self.offered.map_or(filter.qos, |most| most.min(filter.qos));
                    codes.push(qos.bits());
                    let old = session.subscriptions.insert(filter.filter.clone(), qos);
                    if old.is_none() && group(&filter.filter).is_none() {
                        let all = self.retained.values();
                        kept.extend(all.filter(|m| matches(&filter.filter, &m.topic)).cloned());
                    }
                }
                session.send(Packet::SubAck { id, codes });
                for message in kept {
                    session.take(&message, Qos::ExactlyOnce);
                }
                None
            }
            Packet::Unsubscribe { id, filters } => {
                let codes = vec![refused.unwrap_or(0); filters.len()];
                if refused.is_none() {
                    for filter in filters {
                        session.subscriptions.remove(&filter);
                    }
                }
                Some(Packet::UnsubAck { id, codes })
            }
            Packet::PingReq => Some(Packet::PingResp),
            Packet::Disconnect { .. } => return false,
            other => panic!("a client sent {other:?}"),
        };
        if fault != Some(Fault::Unanswered)
            && let Some(answer) = answer
        {
            session.send(answer);
        }
        if let Some(message) = published {
            self.published.push(message.clone());
            self.deliver(message);
        }
        fault != Some(Fault::Unanswered)
    }

    fn gone(&mut self, client: &str, connection: u64) {
        if let Some(session) = self.sessions.get_mut(client)
            && matches!(&session.connection, Some((id, _)) if *id == connection)
        {
            session.connection = None;
        }
        // A session that is not kept ends with its connection.
        self.sessions
            .retain(|_, session| session.kept || session.connection.is_some());
    }
}

async fn serve(mut stream: TcpStream, version: Version, state: Arc<Mutex<State>>) {
    let connection = {
        let mut state = state.lock().unwrap();
        state.connections += 1;
        state.connections
    };
    let (to, mut out) = unbounded_channel::<Packet>();
    let mut to = Some(to);
    let mut client: Option<String> = None;
    let mut input = BytesMut::new();
    let mut open = true;
    while open {
        tokio::select! {
            biased;
            packet = out.recv() => {
                let Some(packet) = packet else { break };
                let mut bytes = BytesMut::new();
                packet.encode(version, &mut bytes).unwrap();
                if stream.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            read = stream.read_buf(&mut input) => {
                if !matches!(read, Ok(1..)) {
                    break;
                }
                while let Some(packet) = Packet::decode(version, &mut input).unwrap() {
                    let mut state = state.lock().unwrap();
                    if let Some(client) = &client {
                        open = state.handle(client, packet);
                    } else if let Some(to) = to.take() {
                        // The session has the only sender from here on, so a takeover ends the loop.
                        client = state.connect(packet, connection, &to);
                        open = client.is_some();
                    }
                    if !open {
                        break;
                    }
                }
            }
        }
    }
    // Answers from before the end still go out.
    while let Ok(packet) = out.try_recv() {
        let mut bytes = BytesMut::new();
        packet.encode(version, &mut bytes).unwrap();
        let _ = stream.write_all(&bytes).await;
    }
    if let Some(client) = client {
        state.lock().unwrap().gone(&client, connection);
    }
}
