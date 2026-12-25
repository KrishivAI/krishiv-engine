// SPDX-License-Identifier: Apache-2.0
//! The handshake and the frames against a scripted server: a fake context "signs" with a leading byte, so a test sees
//! what was wrapped and how. A real context and a real metastore are the container test's.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};

use super::{
    COMPLETE, ERROR, GssContext, MAX_HANDSHAKE, OK, Protection, SaslRead, SaslWrite, Unwrapped,
    login,
};

const SIGNED: u8 = b's';
const SEALED: u8 = b'e';

/// Established after one answer of the server, which must be `proof`.
struct Fake {
    established: bool,
}

impl GssContext for Fake {
    fn step(&mut self, token: Option<&[u8]>) -> io::Result<Vec<u8>> {
        match token {
            None => Ok(b"ticket".to_vec()),
            Some(b"proof") => {
                self.established = true;
                Ok(Vec::new())
            }
            Some(_) => Err(io::Error::other("the server did not prove its identity")),
        }
    }

    fn is_established(&self) -> bool {
        self.established
    }

    fn wrap(&mut self, data: &[u8], seal: bool) -> io::Result<Vec<u8>> {
        Ok([&[if seal { SEALED } else { SIGNED }][..], data].concat())
    }

    fn unwrap(&mut self, token: &[u8]) -> io::Result<Unwrapped> {
        match token.split_first() {
            Some((&how @ (SIGNED | SEALED), data)) => Ok(Unwrapped {
                data: data.to_vec(),
                sealed: how == SEALED,
            }),
            _ => Err(io::Error::other("a token without a signature")),
        }
    }

    fn overhead(&self) -> usize {
        1
    }
}

#[derive(Clone, Default)]
struct Sent(Arc<Mutex<Vec<u8>>>);

impl Write for Sent {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("a test thread panicked"))?
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Sent {
    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

fn message(status: u8, payload: &[u8]) -> Vec<u8> {
    let n = u32::try_from(payload.len()).unwrap().to_be_bytes();
    [&[status][..], &n, payload].concat()
}

fn frame(body: &[u8]) -> Vec<u8> {
    message(0, body).split_off(1)
}

/// A server that proves itself, offers `layers` and takes tokens of `size` bytes, then sends `after`.
fn server(layers: u8, size: u8, after: &[Vec<u8>]) -> Vec<u8> {
    [
        message(OK, b"proof"),
        message(OK, &[SIGNED, layers, 0, 0, size]),
        message(COMPLETE, b""),
        after.concat(),
    ]
    .concat()
}

type Ends = (SaslRead<io::Cursor<Vec<u8>>>, SaslWrite<Sent>);

fn log_in(answers: Vec<u8>, declared: Protection) -> (io::Result<Ends>, Sent) {
    let sent = Sent::default();
    let context = Box::new(Fake { established: false });
    let ends = login(
        io::Cursor::new(answers),
        sent.clone(),
        context,
        declared,
        100,
    );
    (ends, sent)
}

fn failure(answers: Vec<u8>, declared: Protection) -> String {
    match log_in(answers, declared).0 {
        Ok(_) => panic!("the login passed"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn the_handshake_is_thrifts_and_names_no_authorization_name() {
    let (ends, sent) = log_in(server(7, 50, &[]), Protection::Authentication);
    ends.unwrap();
    let expected = [
        message(1, b"GSSAPI"),
        message(OK, b"ticket"),
        message(OK, b""),
        message(COMPLETE, &[SIGNED, 1, 0, 0, 0]),
    ];
    assert_eq!(sent.take(), expected.concat());
}

#[test]
fn the_weakest_layer_that_is_not_below_the_declared_one_is_taken() {
    use Protection::{Authentication, Integrity, Privacy};
    for (offer, declared, taken) in [
        (7, Authentication, Some(1)),
        (6, Authentication, Some(2)),
        (4, Integrity, Some(4)),
        (7, Privacy, Some(4)),
        (3, Privacy, None),
        (1, Integrity, None),
        (0, Authentication, None),
        (8, Authentication, None),
    ] {
        let (ends, sent) = log_in(server(offer, 50, &[]), declared);
        let sent = sent.take();
        if let Some(layer) = taken {
            assert!(ends.is_ok(), "{offer} {declared:?}");
            assert_eq!(sent[sent.len() - 4], layer, "{offer} {declared:?}");
        } else {
            let e = ends.err().unwrap().to_string();
            assert!(e.contains("less protection than declared"), "{e}");
        }
    }
}

#[test]
fn a_server_that_stops_early_or_does_not_prove_itself_is_refused() {
    let before_proof = message(COMPLETE, b"proof");
    assert!(failure(before_proof, Protection::default()).contains("before it proved"));
    let before_offer = [message(OK, b"proof"), message(COMPLETE, b"")].concat();
    assert!(failure(before_offer, Protection::default()).contains("before it proved"));
    let wrong = message(OK, b"guess");
    assert!(failure(wrong, Protection::default()).contains("prove its identity"));
    let unsigned = [message(OK, b"proof"), message(OK, &[7, 0, 0, 50])].concat();
    assert!(failure(unsigned, Protection::default()).contains("signature"));
}

#[test]
fn a_refusal_does_not_repeat_the_servers_text() {
    let e = failure(message(ERROR, b"secret detail"), Protection::default());
    assert_eq!(e, "the metastore refused the Kerberos login");
}

#[test]
fn a_server_without_sasl_and_a_length_that_is_too_long_are_named() {
    let plain = b"\x80\x01\x00\x02\x00\x00".to_vec();
    assert!(failure(plain, Protection::default()).contains("does not answer with SASL"));
    let mut long = vec![OK];
    long.extend(u32::try_from(MAX_HANDSHAKE + 1).unwrap().to_be_bytes());
    assert!(failure(long, Protection::default()).contains("too long"));
}

#[test]
fn calls_travel_in_frames_wrapped_as_agreed() {
    for (declared, call, answer) in [
        (Protection::Authentication, &b"call"[..], &b"answer"[..]),
        (Protection::Integrity, b"scall", b"sanswer"),
        (Protection::Privacy, b"ecall", b"eanswer"),
    ] {
        // An empty frame is skipped, and a read may end inside a frame.
        let empty: &[u8] = if declared == Protection::Authentication {
            b""
        } else {
            b"e"
        };
        let (ends, sent) = log_in(server(7, 50, &[frame(empty), frame(answer)]), declared);
        let (mut read, mut write) = ends.unwrap();
        sent.take();
        write.write_all(b"ca").unwrap();
        write.write_all(b"ll").unwrap();
        assert!(sent.take().is_empty(), "nothing is sent before the flush");
        write.flush().unwrap();
        write.flush().unwrap();
        assert_eq!(sent.take(), frame(call), "{declared:?}");
        let (mut head, mut tail) = ([0; 2], [0; 4]);
        read.read_exact(&mut head).unwrap();
        read.read_exact(&mut tail).unwrap();
        assert_eq!([&head[..], &tail].concat(), b"answer", "{declared:?}");
    }
}

#[test]
fn a_call_longer_than_the_server_takes_is_split() {
    let (ends, sent) = log_in(server(4, 4, &[]), Protection::Privacy);
    let (_read, mut write) = ends.unwrap();
    sent.take();
    write.write_all(b"abcdefg").unwrap();
    write.flush().unwrap();
    assert_eq!(
        sent.take(),
        [frame(b"eabc"), frame(b"edef"), frame(b"eg")].concat()
    );
    let no_room = failure(server(4, 1, &[]), Protection::Privacy);
    assert!(no_room.contains("of any size"), "{no_room}");
}

#[test]
fn a_frame_that_is_too_long_unsigned_or_not_encrypted_is_refused() {
    for (declared, body, what) in [
        (Protection::Authentication, vec![0; 101], "byte limit"),
        (Protection::Integrity, b"plain".to_vec(), "signature"),
        (
            Protection::Privacy,
            b"signed only".to_vec(),
            "without encryption",
        ),
    ] {
        let (ends, _) = log_in(server(7, 50, &[frame(&body)]), declared);
        let e = ends.unwrap().0.read(&mut [0; 8]).unwrap_err().to_string();
        assert!(e.contains(what), "{declared:?}: {e}");
    }
    // The connection ending inside a frame is an error, never a short answer.
    let (ends, _) = log_in(server(1, 0, &[vec![0, 0, 0, 9, 1]]), Protection::default());
    let e = ends.unwrap().0.read(&mut [0; 8]).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
}
