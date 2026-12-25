// SPDX-License-Identifier: Apache-2.0
//! The brokers of one service and how frames go to and from one of them. Both protocols use it.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use futures::future::BoxFuture;
use krishiv_store::egress::EgressScope;
use rustls::ClientConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};

use crate::connect::{self, Login, Node, Stream, Tls};
use crate::error::RabbitError;

/// How to reach a service.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) servers: Vec<Node>,
    pub(crate) tls: Option<Tls>,
    pub(crate) login: Login,
    pub(crate) virtual_host: String,
    /// How long one request may take.
    pub(crate) timeout: Duration,
    /// How long the client tries again without any progress.
    pub(crate) reconnect: Duration,
}

/// A service and the policy for its addresses.
#[derive(Clone)]
pub(crate) struct Broker {
    pub(crate) settings: Settings,
    tls: Option<Arc<ClientConfig>>,
    scope: EgressScope,
}

impl fmt::Debug for Broker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Broker")
            .field("servers", &self.settings.servers)
            .finish_non_exhaustive()
    }
}

impl Broker {
    pub(crate) fn try_new(settings: Settings, scope: EgressScope) -> Result<Self, RabbitError> {
        let tls = match &settings.tls {
            Some(tls) => Some(Arc::new(tls.config()?)),
            None => None,
        };
        Ok(Self {
            settings,
            tls,
            scope,
        })
    }

    /// A stream of bytes to `node`.
    pub(crate) async fn open(&self, node: &Node) -> Result<Box<dyn Stream>, RabbitError> {
        connect::open(node, self.tls.as_ref(), &self.scope).await
    }

    /// The first of `nodes` for which `connect` succeeds. An error that another node would repeat ends the search.
    pub(crate) async fn first<'a, T>(
        &'a self,
        nodes: &'a [Node],
        connect: impl Fn(&'a Node) -> BoxFuture<'a, Result<T, RabbitError>>,
    ) -> Result<T, RabbitError> {
        let mut last = RabbitError::Closed;
        for node in nodes {
            match tokio::time::timeout(self.settings.timeout, connect(node)).await {
                Ok(Ok(made)) => return Ok(made),
                Ok(Err(e)) if !e.is_transient() => return Err(e),
                Ok(Err(e)) => last = e,
                Err(_) => last = RabbitError::Timeout,
            }
        }
        Err(last)
    }

    /// The SASL mechanism to log in with and its first answer. `offered` is what the broker takes.
    pub(crate) fn sasl(&self, offered: &str) -> Result<(&'static str, Vec<u8>), RabbitError> {
        use krishiv_common::secret::SecretString;
        let login = &self.settings.login;
        let (mechanism, answer) = match &login.user {
            Some(user) => {
                let password = login
                    .password
                    .as_ref()
                    .map_or("", SecretString::expose_secret);
                ("PLAIN", format!("\0{user}\0{password}").into_bytes())
            }
            None => ("EXTERNAL", Vec::new()),
        };
        if offered
            .split_ascii_whitespace()
            .any(|name| name == mechanism)
        {
            Ok((mechanism, answer))
        } else {
            Err(RabbitError::client(
                "the broker does not offer the kind of login that the options ask for",
            ))
        }
    }
}

/// A frame of a protocol.
pub(crate) trait Packet: Sized {
    /// The first frame of `input`, removed from it; None while it is incomplete.
    fn take(input: &mut BytesMut) -> Result<Option<Self>, RabbitError>;
    fn put(&self, output: &mut BytesMut) -> Result<(), RabbitError>;
}

/// The reading half of a connection.
pub(crate) struct Reader<P> {
    stream: ReadHalf<Box<dyn Stream>>,
    input: BytesMut,
    packets: PhantomData<fn() -> P>,
}

impl<P: Packet> Reader<P> {
    /// The next frame. Nothing is lost when the future is dropped.
    pub(crate) async fn read(&mut self) -> Result<P, RabbitError> {
        loop {
            if let Some(packet) = P::take(&mut self.input)? {
                return Ok(packet);
            }
            self.input.reserve(16 << 10);
            if self
                .stream
                .read_buf(&mut self.input)
                .await
                .map_err(|e| RabbitError::transport(&e))?
                == 0
            {
                return Err(RabbitError::Closed);
            }
        }
    }
}

/// The writing half of a connection.
pub(crate) struct Writer {
    stream: WriteHalf<Box<dyn Stream>>,
    output: BytesMut,
}

impl Writer {
    pub(crate) fn put<P: Packet>(&mut self, packet: &P) -> Result<(), RabbitError> {
        packet.put(&mut self.output)
    }

    pub(crate) fn put_bytes(&mut self, bytes: &[u8]) {
        self.output.extend_from_slice(bytes);
    }

    /// How many bytes wait to be sent.
    pub(crate) fn waiting(&self) -> usize {
        self.output.len()
    }

    /// Sends what waits. When the future is dropped, the rest still waits.
    pub(crate) async fn flush(&mut self) -> Result<(), RabbitError> {
        let io = |e: std::io::Error| RabbitError::transport(&e);
        while !self.output.is_empty() {
            if self.stream.write_buf(&mut self.output).await.map_err(io)? == 0 {
                return Err(RabbitError::Closed);
            }
        }
        self.stream.flush().await.map_err(io)
    }
}

/// The two halves of `stream`.
pub(crate) fn halves<P: Packet>(stream: Box<dyn Stream>) -> (Reader<P>, Writer) {
    let (read, write) = tokio::io::split(stream);
    (
        Reader {
            stream: read,
            input: BytesMut::new(),
            packets: PhantomData,
        },
        Writer {
            stream: write,
            output: BytesMut::new(),
        },
    )
}
