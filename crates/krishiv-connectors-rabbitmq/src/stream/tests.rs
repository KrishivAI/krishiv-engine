// SPDX-License-Identifier: Apache-2.0
use super::*;

fn encoded(frame: &Frame) -> BytesMut {
    let mut out = BytesMut::new();
    frame.put(&mut out).unwrap();
    out
}

fn frames() -> Vec<Frame> {
    let name = || "orders".to_owned();
    let subscribe = |begin| Request::Subscribe {
        subscription: 3,
        stream: name(),
        begin,
        credit: 10,
    };
    let mut frames: Vec<Frame> = [
        Request::PeerProperties(vec![("product".into(), "krishiv".into())]),
        Request::SaslHandshake,
        Request::SaslAuthenticate {
            mechanism: "PLAIN".into(),
            response: Bytes::from_static(b"\0guest\0word"),
        },
        Request::Open {
            virtual_host: "/".into(),
        },
        Request::Close {
            code: 1,
            reason: "done".into(),
        },
        Request::Metadata { stream: name() },
        Request::Partitions {
            super_stream: name(),
        },
        Request::Stats { stream: name() },
        subscribe(Begin::First),
        subscribe(Begin::Last),
        subscribe(Begin::Offset(u64::MAX)),
        subscribe(Begin::Time(-5)),
    ]
    .into_iter()
    .zip(1..)
    .map(|(request, number)| Frame::Request(number, request))
    .collect();
    frames.extend([
        Frame::Answer(1, key::OPEN, response::OK, Answer::Nothing),
        Frame::Answer(2, key::SUBSCRIBE, response::NO_STREAM, Answer::Nothing),
        Frame::Answer(
            3,
            key::SASL_HANDSHAKE,
            response::OK,
            Answer::Mechanisms(vec!["PLAIN".into(), "EXTERNAL".into()]),
        ),
        Frame::Answer(
            4,
            key::PARTITIONS,
            response::OK,
            Answer::Streams(vec!["a-0".into(), "a-1".into()]),
        ),
        Frame::Answer(
            5,
            key::STREAM_STATS,
            response::OK,
            Answer::Stats(vec![("first_chunk_id".into(), -1)]),
        ),
        Frame::Answer(
            6,
            key::METADATA,
            response::OK,
            Answer::Leader(Some(("host".into(), 5552))),
        ),
        Frame::Answer(7, key::METADATA, response::NO_STREAM, Answer::Leader(None)),
        Frame::Tune {
            frame: 1_048_576,
            heartbeat: 60,
        },
        Frame::Credit {
            subscription: 3,
            credit: 1,
        },
        Frame::CreditRefused {
            code: response::NOT_AVAILABLE,
        },
        Frame::Deliver {
            subscription: 3,
            chunk: Bytes::from_static(b"chunk"),
        },
        Frame::Changed {
            code: response::NOT_AVAILABLE,
        },
        Frame::Heartbeat,
    ]);
    frames
}

#[test]
fn every_frame_reads_back() {
    for frame in frames() {
        let mut bytes = encoded(&frame);
        assert_eq!(Frame::take(&mut bytes).unwrap(), Some(frame));
        assert!(bytes.is_empty());
    }
}

#[test]
fn a_frame_waits_for_its_last_byte() {
    for frame in frames() {
        let bytes = encoded(&frame);
        for end in 0..bytes.len() {
            let mut part = BytesMut::from(&bytes[..end]);
            assert_eq!(Frame::take(&mut part).unwrap(), None);
            assert_eq!(part.len(), end, "nothing is taken from {frame:?}");
        }
    }
}

#[test]
fn the_bytes_are_those_of_the_protocol() {
    let request = Request::Subscribe {
        subscription: 1,
        stream: "s".into(),
        begin: Begin::Offset(5),
        credit: 10,
    };
    #[rustfmt::skip]
    let subscribe = [
        0, 0, 0, 28,
        0, 7, 0, 1, 0, 0, 0, 9, // key, version, number
        1, 0, 1, b's',
        0, 4, 0, 0, 0, 0, 0, 0, 0, 5, // from an offset
        0, 10, 0, 0, 0, 0, // credit, no properties
    ];
    assert_eq!(encoded(&Frame::Request(9, request))[..], subscribe);
    #[rustfmt::skip]
    let metadata = [
        0, 0, 0, 45,
        0x80, 15, 0, 1, 0, 0, 0, 2,
        0, 0, 0, 1, 0, 4, 0, 1, b'h', 0, 0, 0x15, 0xb0, // the brokers
        0, 0, 0, 1, 0, 1, b's', 0, 1, 0, 4, // the stream, its code, its leader
        0, 0, 0, 1, 0, 4, // one replica
    ];
    let leader = Answer::Leader(Some(("h".into(), 5552)));
    let mut metadata = metadata.to_vec();
    metadata[3] = u8::try_from(metadata.len() - 4).unwrap();
    assert_eq!(
        Frame::take(&mut BytesMut::from(&metadata[..])).unwrap(),
        Some(Frame::Answer(2, key::METADATA, response::OK, leader))
    );
}

#[test]
fn the_second_version_of_deliver_has_one_more_offset() {
    let mut bytes = BytesMut::from(&[0, 0, 0, 14, 0, 8, 0, 2, 3, 0, 0, 0, 0, 0, 0, 0, 9, b'x'][..]);
    let frame = Frame::Deliver {
        subscription: 3,
        chunk: Bytes::from_static(b"x"),
    };
    assert_eq!(Frame::take(&mut bytes).unwrap(), Some(frame));
}

#[test]
fn damaged_frames_are_errors() {
    for frame in frames() {
        let bytes = encoded(&frame);
        // The length says that the frame ends earlier.
        for size in 0..bytes.len() - 4 {
            let mut bytes = bytes.clone();
            bytes[..4].copy_from_slice(&u32::try_from(size).unwrap().to_be_bytes());
            // Some frames are whole before their end; none may panic.
            if size < 4 {
                assert!(Frame::take(&mut bytes).is_err(), "{frame:?} cut at {size}");
            } else {
                let _ = Frame::take(&mut bytes);
            }
        }
    }
    let mut large = BytesMut::from(&u32::MAX.to_be_bytes()[..]);
    assert!(matches!(
        Frame::take(&mut large),
        Err(RabbitError::Protocol(_))
    ));
    // A list of many names in a frame without them.
    let mut names = BytesMut::from(
        &[
            0, 0, 0, 14, 0x80, 25, 0, 1, 0, 0, 0, 1, 0, 1, 0xff, 0xff, 0xff, 0xff,
        ][..],
    );
    assert!(Frame::take(&mut names).is_err());
}

#[test]
fn an_unknown_request_is_passed_over() {
    let mut bytes = BytesMut::from(&[0, 0, 0, 8, 0, 99, 0, 1, 0, 0, 0, 1][..]);
    assert_eq!(Frame::take(&mut bytes).unwrap(), Some(Frame::Other));
}
