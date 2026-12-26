// SPDX-License-Identifier: Apache-2.0
//! Judges the server's first message after the startup packet before the Postgres driver reads it.
//!
//! The driver answers whatever the server asks, a cleartext password included, so the refusal has to sit
//! under it. [`SignInStream`] holds that message's first bytes back until it has decided; after that it
//! passes everything through.

use crate::limits::SIGN_IN_LIMIT;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Type byte, length and authentication code.
const HEAD: usize = 9;
/// The bytes of the type and the length.
const HEADER: usize = 5;

/// Authentication codes of the Postgres protocol.
const OK: u32 = 0;
const CLEARTEXT: u32 = 3;
const SASL: u32 = 10;

/// Which sign-in requests the client answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInPolicy {
    /// A registered connection: SASL only, so the driver signs in with SCRAM. No sign-in at all is refused
    /// too, because the server then never proved that it knows the secret.
    ScramOnly,
    /// A plain URL: what Spark's driver accepts, except a cleartext password without TLS to a peer that is
    /// not this machine.
    AsSpark {
        /// Whether the connection is encrypted.
        tls: bool,
        /// Whether the connected socket's peer is a loopback address ([`is_loopback`]).
        loopback: bool,
    },
}

/// Why a sign-in was refused. Nothing was sent to the server after the startup packet.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SignInRefused {
    /// A registered connection was asked for something other than SASL.
    #[error(
        "the Postgres server asked for {0}; a registered connection signs in with SCRAM-SHA-256 only, \
         so the role needs a scram-sha-256 line in pg_hba.conf"
    )]
    NotScram(&'static str),
    /// A cleartext password would have crossed the network unencrypted.
    #[error(
        "the Postgres server asked for a cleartext password on a connection without TLS; set \
         sslmode=require or stronger in the URL, or use scram-sha-256 in pg_hba.conf"
    )]
    CleartextWithoutTls,
    /// The server's first message is not one that answers a startup packet.
    #[error(
        "the Postgres server answered the startup packet with something that is not a sign-in request"
    )]
    NotSignIn,
}

/// Whether `peer`, the address of a connected socket, is this machine.
#[must_use]
pub fn is_loopback(peer: IpAddr) -> bool {
    peer.to_canonical().is_loopback()
}

fn method(code: u32) -> &'static str {
    match code {
        OK => "no sign-in (trust)",
        2 => "Kerberos V5",
        CLEARTEXT => "a cleartext password",
        5 => "an MD5 password",
        7 | 8 => "GSSAPI",
        9 => "SSPI",
        _ => "an unknown method",
    }
}

/// `None` while more bytes of the message are needed.
fn judge(policy: SignInPolicy, head: &[u8]) -> Option<Result<(), SignInRefused>> {
    match head.first()? {
        // An error answer, for example an unknown database: the driver reports it and stops.
        b'E' => Some(Ok(())),
        b'R' => {
            let &[_, l0, l1, l2, l3, ref code @ ..] = head else {
                return None;
            };
            // A shorter message has no code: these bytes would belong to the next one.
            if u32::from_be_bytes([l0, l1, l2, l3]) < 8 {
                return Some(Err(SignInRefused::NotSignIn));
            }
            let &[c0, c1, c2, c3] = code else {
                return None;
            };
            let code = u32::from_be_bytes([c0, c1, c2, c3]);
            Some(match policy {
                SignInPolicy::ScramOnly if code != SASL => {
                    Err(SignInRefused::NotScram(method(code)))
                }
                SignInPolicy::AsSpark {
                    tls: false,
                    loopback: false,
                } if code == CLEARTEXT => Err(SignInRefused::CleartextWithoutTls),
                _ => Ok(()),
            })
        }
        _ => Some(Err(SignInRefused::NotSignIn)),
    }
}

/// Whether `head` starts a sign-in request longer than any may be.
fn oversized(head: &[u8]) -> bool {
    matches!(head, &[b'R', l0, l1, l2, l3, ..]
        if usize::try_from(u32::from_be_bytes([l0, l1, l2, l3]))
            .map_or(true, |length| length > SIGN_IN_LIMIT))
}

#[derive(Debug)]
enum State {
    Judging {
        head: [u8; HEAD],
        have: usize,
    },
    Replaying {
        head: [u8; HEAD],
        have: usize,
        at: usize,
    },
    Open,
    /// The header is being given out to be refused for its length; nothing may follow it.
    Oversized {
        head: [u8; HEAD],
        at: usize,
    },
    Refused(SignInRefused),
}

/// A socket whose sign-in request is judged before the reader of this stream sees it.
///
/// It goes inside TLS, so that the first bytes written through it are the startup packet.
#[derive(Debug)]
pub struct SignInStream<S> {
    inner: S,
    policy: SignInPolicy,
    state: State,
}

impl<S> SignInStream<S> {
    /// Wraps `inner`, on which no startup packet has been answered yet.
    pub fn new(inner: S, policy: SignInPolicy) -> Self {
        Self {
            inner,
            policy,
            state: State::Judging {
                head: [0; HEAD],
                have: 0,
            },
        }
    }

    /// Why the sign-in was refused, if it was.
    pub fn refusal(&self) -> Option<&SignInRefused> {
        match &self.state {
            State::Refused(why) => Some(why),
            _ => None,
        }
    }
}

fn denied(why: &SignInRefused) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, why.clone())
}

impl<S: AsyncRead + Unpin> AsyncRead for SignInStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                State::Open => return Pin::new(&mut this.inner).poll_read(cx, buf),
                State::Refused(why) => return Poll::Ready(Err(denied(why))),
                State::Replaying { head, have, at } => {
                    let n = buf.remaining().min(*have - *at);
                    buf.put_slice(&head[*at..*at + n]);
                    *at += n;
                    if at == have {
                        this.state = State::Open;
                    }
                    return Poll::Ready(Ok(()));
                }
                State::Oversized { head, at } => {
                    if *at == HEADER {
                        this.state = State::Refused(SignInRefused::NotSignIn);
                        continue;
                    }
                    let n = buf.remaining().min(HEADER - *at);
                    buf.put_slice(&head[*at..*at + n]);
                    *at += n;
                    return Poll::Ready(Ok(()));
                }
                State::Judging { head, have } => {
                    // One byte first: it tells how many more the decision needs.
                    let want = if *have == 0 { 1 } else { HEAD };
                    let mut part = ReadBuf::new(&mut head[*have..want]);
                    ready!(Pin::new(&mut this.inner).poll_read(cx, &mut part))?;
                    let n = part.filled().len();
                    if n == 0 {
                        // The server closed: before any answer that is a plain end of stream.
                        if *have == 0 {
                            return Poll::Ready(Ok(()));
                        }
                        this.state = State::Refused(SignInRefused::NotSignIn);
                        continue;
                    }
                    *have += n;
                    let (head, have) = (*head, *have);
                    match judge(this.policy, &head[..have]) {
                        // Waiting for the code of a message that is too long would only time
                        // out: [`crate::limits::BoundedStream`] refuses it by its header.
                        None if oversized(&head[..have]) => {
                            this.state = State::Oversized { head, at: 0 };
                        }
                        None => {}
                        Some(Ok(())) => this.state = State::Replaying { head, have, at: 0 },
                        Some(Err(why)) => this.state = State::Refused(why),
                    }
                }
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for SignInStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        match &this.state {
            State::Refused(why) => Poll::Ready(Err(denied(why))),
            _ => Pin::new(&mut this.inner).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[path = "signin_tests.rs"]
mod tests;
