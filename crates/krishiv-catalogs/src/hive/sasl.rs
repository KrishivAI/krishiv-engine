// SPDX-License-Identifier: Apache-2.0
//! SASL below the metastore's Thrift calls, as Thrift's `TSaslClientTransport` speaks it: the handshake, the GSSAPI
//! mechanism's last step (RFC 4752), and the frames that follow. The Kerberos context itself is behind
//! [`GssContext`], so nothing here knows a ticket.
//!
//! What this refuses, because each would lower the protection the declaration asks for without a word: a server that
//! says it is done before the mechanism is, one that offers only weaker [`Protection`] than declared, and a frame
//! after the handshake that does not unwrap. A server's own text is never in an error here, only in the debug log.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex, PoisonError};

/// The longest handshake message accepted: a Kerberos token with its authorization data is below 64 KiB.
const MAX_HANDSHAKE: usize = 128 << 10;
/// The most this side says it takes in one wrapped token: the field has three bytes.
const MAX_RECEIVE: u32 = 0x00ff_ffff;
/// How much is read at a time, so that a length alone never makes a large allocation.
const CHUNK: usize = 64 << 10;

const START: u8 = 1;
const OK: u8 = 2;
const BAD: u8 = 3;
const ERROR: u8 = 4;
const COMPLETE: u8 = 5;

/// How the calls are protected once both sides know each other: SASL's quality of protection, weakest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(crate) enum Protection {
    /// `auth`: both sides are authenticated, the calls travel as they are.
    #[default]
    Authentication,
    /// `auth-int`: each frame is signed.
    Integrity,
    /// `auth-conf`: each frame is signed and encrypted.
    Privacy,
}

impl Protection {
    const ALL: [Self; 3] = [Self::Authentication, Self::Integrity, Self::Privacy];

    /// The bit of this layer in the server's offer (RFC 4752, section 3.3).
    fn bit(self) -> u8 {
        match self {
            Self::Authentication => 1,
            Self::Integrity => 2,
            Self::Privacy => 4,
        }
    }

    /// The weakest layer of `offer` that is not weaker than `self`.
    fn agreed(self, offer: u8) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|p| *p >= self && offer & p.bit() != 0)
    }
}

/// A token taken off its protection.
pub(crate) struct Unwrapped {
    pub(crate) data: Vec<u8>,
    /// Whether it was encrypted, not only signed.
    pub(crate) sealed: bool,
}

/// An initiator's GSS-API security context. Errors say what failed and hold no token, key or server text.
pub(crate) trait GssContext: Send {
    /// The next token for the server; `None` starts. Fails when the server does not prove its identity.
    fn step(&mut self, token: Option<&[u8]>) -> io::Result<Vec<u8>>;
    /// Whether the context is established, the server's proof included.
    fn is_established(&self) -> bool;
    /// `data` signed, and encrypted when `seal`.
    fn wrap(&mut self, data: &[u8], seal: bool) -> io::Result<Vec<u8>>;
    /// The data of a token of the server, its signature and its place in the sequence checked.
    fn unwrap(&mut self, token: &[u8]) -> io::Result<Unwrapped>;
    /// The most bytes [`Self::wrap`] adds to its data.
    fn overhead(&self) -> usize;
}

/// What the handshake settled.
struct Layer {
    context: Box<dyn GssContext>,
    protection: Protection,
    /// Most plain bytes in one frame to the server, so that the wrapped token fits what it takes.
    max_plain: usize,
}

fn refused(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, what.into())
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Exactly `length` bytes, allocated as they arrive.
fn read_body(from: &mut impl Read, length: usize) -> io::Result<Vec<u8>> {
    let mut body = Vec::with_capacity(length.min(CHUNK));
    let wanted = u64::try_from(length).map_err(io::Error::other)?;
    let read = from.take(wanted).read_to_end(&mut body)?;
    if read < length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(body)
}

fn length_of(bytes: usize) -> io::Result<[u8; 4]> {
    // Thrift's length is a signed 32-bit number.
    i32::try_from(bytes)
        .map(i32::to_be_bytes)
        .map_err(|_| invalid("a SASL message is too long to send"))
}

fn send(to: &mut impl Write, status: u8, payload: &[u8]) -> io::Result<()> {
    let mut message = Vec::with_capacity(payload.len() + 5);
    message.push(status);
    message.extend_from_slice(&length_of(payload.len())?);
    message.extend_from_slice(payload);
    to.write_all(&message)?;
    to.flush()
}

/// The server's next handshake message: whether it is its last, and the payload.
fn receive(from: &mut impl Read) -> io::Result<(bool, Vec<u8>)> {
    let mut head = [0; 5];
    from.read_exact(&mut head)?;
    let [status, length @ ..] = head;
    if !matches!(status, OK | BAD | ERROR | COMPLETE) {
        return Err(invalid(
            "the metastore does not answer with SASL (it may run without Kerberos)",
        ));
    }
    let length = usize::try_from(u32::from_be_bytes(length)).map_err(io::Error::other)?;
    if length > MAX_HANDSHAKE {
        return Err(invalid("a SASL handshake message is too long"));
    }
    let payload = read_body(from, length)?;
    if matches!(status, BAD | ERROR) {
        tracing::debug!(
            answer = %String::from_utf8_lossy(&payload).escape_debug(),
            "the metastore refused the SASL handshake"
        );
        return Err(refused("the metastore refused the Kerberos login"));
    }
    Ok((status == COMPLETE, payload))
}

/// The answer to the server's offer of layers (RFC 4752, section 3.1): the layer chosen, what this side takes, and no
/// authorization name, so the caller is the authenticated principal.
fn agree(
    mut context: Box<dyn GssContext>,
    declared: Protection,
    offer: &[u8],
) -> io::Result<(Vec<u8>, Layer)> {
    let offer = context.unwrap(offer)?.data;
    let [layers, size @ ..] = <[u8; 4]>::try_from(offer.as_slice())
        .map_err(|_| invalid("the metastore's offer of SASL layers is malformed"))?;
    let Some(protection) = declared.agreed(layers) else {
        return Err(refused(format!(
            "the metastore offers less protection than declared ({declared:?})"
        )));
    };
    let [a, b, c] = size;
    let server_takes =
        usize::try_from(u32::from_be_bytes([0, a, b, c])).map_err(io::Error::other)?;
    let max_plain = if protection == Protection::Authentication {
        usize::MAX
    } else {
        server_takes
            .checked_sub(context.overhead())
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("the metastore takes no wrapped message of any size"))?
    };
    let takes = if protection == Protection::Authentication {
        0
    } else {
        MAX_RECEIVE
    };
    let [_, a, b, c] = takes.to_be_bytes();
    let answer = context.wrap(&[protection.bit(), a, b, c], false)?;
    let layer = Layer {
        context,
        protection,
        max_plain,
    };
    Ok((answer, layer))
}

/// Logs in over `read` and `write` and returns both ends for the calls. A frame longer than `max_frame` is refused.
///
/// # Errors
/// The connection's failure, a refusal by either side, or a server that offers less than `declared`.
pub(crate) fn login<R: Read, W: Write>(
    mut read: R,
    mut write: W,
    mut context: Box<dyn GssContext>,
    declared: Protection,
    max_frame: usize,
) -> io::Result<(SaslRead<R>, SaslWrite<W>)> {
    send(&mut write, START, b"GSSAPI")?;
    let first = context.step(None)?;
    send(&mut write, OK, &first)?;
    let early = || refused("the metastore ended the Kerberos login before it proved who it is");
    while !context.is_established() {
        let (last, token) = receive(&mut read)?;
        if last {
            return Err(early());
        }
        let answer = context.step(Some(&token))?;
        send(&mut write, OK, &answer)?;
    }
    let (last, offer) = receive(&mut read)?;
    if last {
        return Err(early());
    }
    let (answer, layer) = agree(context, declared, &offer)?;
    send(&mut write, COMPLETE, &answer)?;
    let (last, _) = receive(&mut read)?;
    if !last {
        return Err(invalid(
            "the metastore goes on after the end of the Kerberos login",
        ));
    }
    let layer = Arc::new(Mutex::new(layer));
    Ok((
        SaslRead {
            inner: read,
            layer: Arc::clone(&layer),
            max_frame,
            plain: io::Cursor::new(Vec::new()),
        },
        SaslWrite {
            inner: write,
            layer,
            plain: Vec::new(),
        },
    ))
}

/// The server's frames, unwrapped.
pub(crate) struct SaslRead<R> {
    inner: R,
    layer: Arc<Mutex<Layer>>,
    max_frame: usize,
    plain: io::Cursor<Vec<u8>>,
}

impl<R: Read> SaslRead<R> {
    fn frame(&mut self) -> io::Result<Vec<u8>> {
        let mut head = [0; 4];
        self.inner.read_exact(&mut head)?;
        let length = usize::try_from(u32::from_be_bytes(head)).map_err(io::Error::other)?;
        if length > self.max_frame {
            return Err(invalid("a frame of the metastore is over the byte limit"));
        }
        let body = read_body(&mut self.inner, length)?;
        let mut layer = self.layer.lock().unwrap_or_else(PoisonError::into_inner);
        match layer.protection {
            Protection::Authentication => Ok(body),
            wanted => {
                let got = layer.context.unwrap(&body)?;
                if wanted == Protection::Privacy && !got.sealed {
                    return Err(refused("the metastore answered without encryption"));
                }
                Ok(got.data)
            }
        }
    }
}

impl<R: Read> Read for SaslRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.plain.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            // An empty frame is no end of the stream: the next one is read.
            self.plain = io::Cursor::new(self.frame()?);
        }
    }
}

/// The calls to the server: what is written is sent as one frame, or as few as fit, at each flush.
pub(crate) struct SaslWrite<W> {
    inner: W,
    layer: Arc<Mutex<Layer>>,
    plain: Vec<u8>,
}

impl<W: Write> Write for SaslWrite<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.plain.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        // Taken first: a call that failed half way is never sent again with the next one.
        let plain = std::mem::take(&mut self.plain);
        let mut layer = self.layer.lock().unwrap_or_else(PoisonError::into_inner);
        let (protection, max_plain) = (layer.protection, layer.max_plain);
        for part in plain.chunks(max_plain) {
            let wrapped;
            let body = if protection == Protection::Authentication {
                part
            } else {
                wrapped = layer
                    .context
                    .wrap(part, protection == Protection::Privacy)?;
                &wrapped
            };
            let mut frame = Vec::with_capacity(body.len() + 4);
            frame.extend_from_slice(&length_of(body.len())?);
            frame.extend_from_slice(body);
            self.inner.write_all(&frame)?;
        }
        self.inner.flush()
    }
}

#[cfg(test)]
#[path = "sasl_tests.rs"]
mod tests;
