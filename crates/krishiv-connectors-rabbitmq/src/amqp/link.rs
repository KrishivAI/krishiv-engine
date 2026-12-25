// SPDX-License-Identifier: Apache-2.0
//! A connection with one open channel.

use bytes::{Bytes, BytesMut};
use futures::FutureExt;

use super::{FRAME_OVERHEAD, Frame, GREETING, MAX_FRAME, Method, Reply, Table};
use crate::broker::{Broker, Packet, Reader, Writer, halves};
use crate::connect::Node;
use crate::error::RabbitError;
use crate::value::Value;

/// The channel that everything goes over. A connection has no second one.
pub(crate) const CHANNEL: u16 = 1;

impl Packet for Frame {
    fn take(input: &mut BytesMut) -> Result<Option<Self>, RabbitError> {
        Self::decode(input)
    }

    fn put(&self, output: &mut BytesMut) -> Result<(), RabbitError> {
        self.encode(output)
    }
}

/// A connection that is logged in, with its channel open.
pub(crate) struct Link {
    pub(crate) reader: Reader<Frame>,
    pub(crate) writer: Writer,
    /// The most bytes of a message in one frame.
    pub(crate) body: usize,
}

impl Link {
    /// Connects to the first broker that answers. `heartbeat` is in seconds, 0 for none.
    pub(crate) async fn open(broker: &Broker, heartbeat: u16) -> Result<Self, RabbitError> {
        broker
            .first(&broker.settings.servers, |node| {
                Self::to(broker, node, heartbeat).boxed()
            })
            .await
    }

    async fn to(broker: &Broker, node: &Node, heartbeat: u16) -> Result<Self, RabbitError> {
        let (reader, writer) = halves(broker.open(node).await?);
        let mut link = Self {
            reader,
            writer,
            body: 0,
        };
        link.writer.put_bytes(GREETING);
        link.writer.flush().await?;
        let Method::Start { mechanisms } = link.method().await? else {
            return Err(UNEXPECTED);
        };
        let (mechanism, response) = broker.sasl(&mechanisms)?;
        link.send(Method::StartOk {
            properties: about(),
            mechanism: mechanism.to_owned(),
            response: Bytes::from(response),
        })
        .await?;
        let Method::Tune { frame, .. } = link.method().await? else {
            return Err(UNEXPECTED);
        };
        // The broker writes no limit as 0.
        let frame = if frame == 0 {
            MAX_FRAME
        } else {
            frame.min(MAX_FRAME)
        };
        link.body = usize::try_from(frame)
            .unwrap_or(0)
            .saturating_sub(FRAME_OVERHEAD);
        if link.body == 0 {
            return Err(RabbitError::Protocol("the limit of a frame is too small"));
        }
        link.writer.put(&Frame::Method(
            0,
            Method::TuneOk {
                channels: CHANNEL,
                frame,
                heartbeat,
            },
        ))?;
        let virtual_host = broker.settings.virtual_host.clone();
        link.send(Method::Open { virtual_host }).await?;
        link.answer(&Method::OpenOk).await?;
        link.ask(Method::ChannelOpen, &Method::ChannelOpenOk)
            .await?;
        Ok(link)
    }

    /// Sends a method of the connection.
    async fn send(&mut self, method: Method) -> Result<(), RabbitError> {
        self.writer.put(&Frame::Method(0, method))?;
        self.writer.flush().await
    }

    /// Sends a method of the channel and waits for `answer`.
    pub(crate) async fn ask(&mut self, method: Method, answer: &Method) -> Result<(), RabbitError> {
        self.writer.put(&Frame::Method(CHANNEL, method))?;
        self.writer.flush().await?;
        self.answer(answer).await
    }

    async fn answer(&mut self, wanted: &Method) -> Result<(), RabbitError> {
        if self.method().await? == *wanted {
            Ok(())
        } else {
            Err(UNEXPECTED)
        }
    }

    /// The next method that is an answer.
    async fn method(&mut self) -> Result<Method, RabbitError> {
        loop {
            match checked(self.reader.read().await?)? {
                Some(Frame::Method(_, method)) => return Ok(method),
                Some(_) => return Err(UNEXPECTED),
                None => {}
            }
        }
    }

    /// Says goodbye, so that the broker logs no lost connection. Whether it hears is not important.
    pub(crate) async fn close(mut self) {
        let bye = Method::Close(Reply {
            code: 200,
            text: String::new(),
        });
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            self.send(bye).await?;
            while !matches!(self.reader.read().await?, Frame::Method(_, Method::CloseOk)) {}
            Ok::<_, RabbitError>(())
        })
        .await;
    }
}

const UNEXPECTED: RabbitError = RabbitError::Protocol("the broker sent an unexpected frame");

/// `frame` when it is for the caller: a close is an error, and what only informs is None.
pub(crate) fn checked(frame: Frame) -> Result<Option<Frame>, RabbitError> {
    match frame {
        Frame::Method(_, Method::Close(reply) | Method::ChannelClose(reply)) => {
            Err(RabbitError::reply(reply.code, reply.text))
        }
        Frame::Heartbeat | Frame::Method(_, Method::Blocked | Method::Unblocked) => Ok(None),
        other => Ok(Some(other)),
    }
}

/// What the client says of itself: its name, and which additions to the protocol it knows.
fn about() -> Table {
    let known = [
        "authentication_failure_close",
        "basic.nack",
        "connection.blocked",
        "consumer_cancel_notify",
        "publisher_confirms",
    ];
    let known = known
        .iter()
        .map(|name| (Value::text(name), Value::Bool(true)))
        .collect();
    vec![
        ("product".to_owned(), Value::text("krishiv")),
        ("version".to_owned(), Value::text(env!("CARGO_PKG_VERSION"))),
        ("capabilities".to_owned(), Value::Map(known)),
    ]
}
