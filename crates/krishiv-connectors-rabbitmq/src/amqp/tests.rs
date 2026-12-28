// SPDX-License-Identifier: Apache-2.0
use super::*;

fn encoded(frame: &Frame) -> BytesMut {
    let mut out = BytesMut::new();
    frame.encode(&mut out).unwrap();
    out
}

#[test]
fn every_method_reads_back() {
    let reply = Reply {
        code: 404,
        text: "no queue".into(),
    };
    let name = || "name".to_owned();
    let methods = [
        Method::Start {
            mechanisms: "PLAIN EXTERNAL".into(),
        },
        Method::StartOk {
            properties: vec![("product".into(), Value::text("krishiv"))],
            mechanism: "PLAIN".into(),
            response: Bytes::from_static(b"\0user\0word"),
        },
        Method::Secure,
        Method::Tune {
            channels: 2047,
            frame: 131_072,
            heartbeat: 60,
        },
        Method::TuneOk {
            channels: 1,
            frame: 4096,
            heartbeat: 30,
        },
        Method::Open {
            virtual_host: "/".into(),
        },
        Method::OpenOk,
        Method::Close(reply.clone()),
        Method::CloseOk,
        Method::Blocked,
        Method::Unblocked,
        Method::ChannelOpen,
        Method::ChannelOpenOk,
        Method::Flow { active: false },
        Method::FlowOk { active: true },
        Method::ChannelClose(reply.clone()),
        Method::ChannelCloseOk,
        Method::Qos { prefetch: 500 },
        Method::QosOk,
        Method::Consume {
            queue: name(),
            tag: "t".into(),
        },
        Method::ConsumeOk { tag: "t".into() },
        Method::Cancel { tag: "t".into() },
        Method::Publish {
            exchange: name(),
            routing_key: "k".into(),
            mandatory: true,
        },
        Method::Return(reply),
        Method::Deliver {
            delivery: 7,
            redelivered: true,
            exchange: name(),
            routing_key: "k".into(),
        },
        Method::Ack {
            delivery: 7,
            multiple: true,
        },
        Method::Nack {
            delivery: 8,
            multiple: false,
        },
        Method::ConfirmSelect,
        Method::ConfirmSelectOk,
    ];
    for method in methods {
        let frame = Frame::Method(3, method);
        let mut bytes = encoded(&frame);
        assert_eq!(Frame::decode(&mut bytes).unwrap(), Some(frame));
        assert!(bytes.is_empty());
    }
}

#[test]
fn a_published_message_is_these_bytes() {
    let mut out = BytesMut::new();
    let publish = Method::Publish {
        exchange: "e".into(),
        routing_key: "k".into(),
        mandatory: true,
    };
    Frame::Method(1, publish).encode(&mut out).unwrap();
    let properties = Properties {
        content_type: Some("a".into()),
        delivery_mode: Some(PERSISTENT),
        ..Properties::default()
    };
    Frame::Header(
        1,
        Header {
            size: 2,
            properties,
        },
    )
    .encode(&mut out)
    .unwrap();
    Frame::Body(1, Bytes::from_static(b"hi"))
        .encode(&mut out)
        .unwrap();
    let expected: Vec<u8> = [
        // Basic.Publish: a ticket, the exchange, the key and the bits.
        &[
            1, 0, 1, 0, 0, 0, 11, 0, 60, 0, 40, 0, 0, 1, b'e', 1, b'k', 1, 0xce,
        ][..],
        // The content header: class, weight, size, flags, the type and the delivery mode.
        &[
            2, 0, 1, 0, 0, 0, 17, 0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0x90, 0, 1, b'a', 2, 0xce,
        ][..],
        &[3, 0, 1, 0, 0, 0, 2, b'h', b'i', 0xce][..],
    ]
    .concat();
    assert_eq!(out, expected);
}

#[test]
fn a_header_reads_back_with_all_that_a_message_can_have() {
    let properties = Properties {
        content_type: Some("text/plain".into()),
        content_encoding: Some("gzip".into()),
        headers: vec![
            ("text".into(), Value::text("v")),
            ("number".into(), Value::Int(-3)),
            ("none".into(), Value::Null),
            ("half".into(), Value::Double(0.5)),
            (
                "list".into(),
                Value::List(vec![Value::Bool(true), Value::Unsigned(9)]),
            ),
            (
                "table".into(),
                Value::Map(vec![(Value::text("a"), Value::Int(1))]),
            ),
        ],
        delivery_mode: Some(PERSISTENT),
        correlation_id: Some("c".into()),
        message_id: Some("m".into()),
        timestamp: Some(1_700_000_000),
    };
    let frame = Frame::Header(
        1,
        Header {
            size: 9,
            properties,
        },
    );
    assert_eq!(Frame::decode(&mut encoded(&frame)).unwrap(), Some(frame));
}

#[test]
fn properties_that_have_no_column_are_skipped() {
    // Priority, reply-to and expiration are set, then the message id.
    let flags: u16 = 1 << 11 | 1 << 9 | 1 << 8 | 1 << 7;
    let mut payload = vec![0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    payload.extend(flags.to_be_bytes());
    payload.extend([5, 1, b'r', 1, b'9', 2, b'i', b'd']);
    let header = Header::decode(&mut Input::new(payload.into())).unwrap();
    assert_eq!(header.properties.message_id.as_deref(), Some("id"));
    assert_eq!(header.properties.correlation_id, None);
}

#[test]
fn every_type_of_a_header_is_read() {
    let read = |bytes: &[u8]| field(&mut Input::new(Bytes::copy_from_slice(bytes)), 0).unwrap();
    assert_eq!(read(b"b\xff"), Value::Int(-1));
    assert_eq!(read(b"B\xff"), Value::Int(255));
    assert_eq!(read(b"s\xff\xfe"), Value::Int(-2));
    assert_eq!(read(b"u\xff\xfe"), Value::Int(65_534));
    assert_eq!(read(b"I\xff\xff\xff\xff"), Value::Int(-1));
    assert_eq!(read(b"i\xff\xff\xff\xff"), Value::Int(4_294_967_295));
    assert_eq!(read(b"D\x02\xff\xff\xff\xfb"), Value::text("-0.05"));
    assert_eq!(read(b"D\x00\x00\x00\x00\x07"), Value::text("7"));
    assert_eq!(
        read(b"x\x00\x00\x00\x01\xff"),
        Value::Bytes(Bytes::from_static(b"\xff"))
    );
}

#[test]
fn an_incomplete_frame_waits_and_a_damaged_one_is_an_error() {
    let whole = encoded(&Frame::Method(
        1,
        Method::Ack {
            delivery: 1,
            multiple: false,
        },
    ));
    for end in 0..whole.len() {
        let mut part = BytesMut::from(&whole[..end]);
        assert_eq!(Frame::decode(&mut part).unwrap(), None, "{end}");
        assert_eq!(part.len(), end);
    }
    let failed = |bytes: &[u8]| Frame::decode(&mut BytesMut::from(bytes)).is_err();
    let mut no_end = whole.clone();
    *no_end.last_mut().unwrap() = 0;
    assert!(failed(&no_end));
    assert!(failed(&[1, 0, 0, 0xff, 0, 0, 0]), "a frame of 4 GB");
    assert!(failed(b"AMQP\x00\x01\x00\x00"));
    assert!(
        failed(&[1, 0, 0, 0, 0, 0, 4, 0, 99, 0, 1, 0xce]),
        "an unknown method"
    );
    assert!(
        failed(&[1, 0, 0, 0, 0, 0, 5, 0, 60, 0, 80, 0, 0xce]),
        "an ack that is cut short"
    );
    // A list in a list in a list …
    let mut nested = Vec::new();
    for _ in 0..DEEPEST + 2 {
        let mut outer = vec![b'A'];
        outer.extend(u32::try_from(nested.len()).unwrap().to_be_bytes());
        outer.append(&mut nested);
        nested = outer;
    }
    assert!(field(&mut Input::new(nested.into()), 0).is_err());
}

#[test]
fn headers_and_properties_count_toward_the_byte_window() {
    let header = |value: Value| vec![("h".to_owned(), value)];
    let small = header(Value::Bytes(vec![0; 1].into()));
    let large = header(Value::Bytes(vec![0; 1 << 20].into()));
    assert!(large[0].1.held() - small[0].1.held() >= (1 << 20) - 1);
}
