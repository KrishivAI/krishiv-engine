// SPDX-License-Identifier: Apache-2.0
use super::*;

fn bytes(packet: &Packet, version: Version) -> BytesMut {
    let mut out = BytesMut::new();
    packet.encode(version, &mut out).unwrap();
    out
}

fn message(size: usize) -> Publish {
    Publish {
        dup: true,
        qos: Qos::ExactlyOnce,
        retain: true,
        topic: "a/ü".to_owned(),
        id: 513,
        properties: Properties::default(),
        payload: Bytes::from(vec![7; size]),
    }
}

fn all() -> Vec<Packet> {
    vec![
        Packet::Connect(Connect {
            clean: true,
            keep_alive: 30,
            client_id: "c".to_owned(),
            user: Some("u".to_owned()),
            password: Some(Bytes::from_static(b"p")),
            properties: Properties::default(),
        }),
        Packet::ConnAck {
            session_present: true,
            code: 0,
            properties: Properties::default(),
        },
        Packet::Publish(message(200)),
        Packet::PubAck { id: 1, code: 0 },
        Packet::PubRec { id: 2, code: 0 },
        Packet::PubRel { id: 3, code: 0 },
        Packet::PubComp { id: 4, code: 0 },
        Packet::Subscribe {
            id: 5,
            filters: vec![Filter {
                filter: "a/#".to_owned(),
                qos: Qos::AtLeastOnce,
                retained_once: false,
            }],
        },
        Packet::SubAck {
            id: 6,
            codes: vec![1, 0x80],
        },
        Packet::Unsubscribe {
            id: 7,
            filters: vec!["a".to_owned(), "b".to_owned()],
        },
        Packet::UnsubAck {
            id: 8,
            codes: Vec::new(),
        },
        Packet::PingReq,
        Packet::PingResp,
        Packet::Disconnect {
            code: 0,
            properties: Properties::default(),
        },
    ]
}

#[test]
fn every_packet_reads_back_in_both_versions() {
    for version in [Version::V311, Version::V5] {
        for packet in all() {
            let mut input = bytes(&packet, version);
            input.put_u8(0xc0);
            assert_eq!(
                Packet::decode(version, &mut input).unwrap(),
                Some(packet.clone())
            );
            assert_eq!(&input[..], [0xc0], "{packet:?} took bytes of the next one");
        }
    }
}

#[test]
fn the_bytes_are_those_of_the_standard() {
    let ack = Packet::PubAck {
        id: 0x0102,
        code: 0,
    };
    assert_eq!(&bytes(&ack, Version::V5)[..], [0x40, 2, 1, 2]);
    let refused = Packet::PubAck {
        id: 0x0102,
        code: 0x87,
    };
    assert_eq!(&bytes(&refused, Version::V5)[..], [0x40, 3, 1, 2, 0x87]);
    assert_eq!(&bytes(&refused, Version::V311)[..], [0x40, 2, 1, 2]);
    let subscribe = Packet::Subscribe {
        id: 1,
        filters: vec![Filter {
            filter: "a".to_owned(),
            qos: Qos::AtLeastOnce,
            retained_once: true,
        }],
    };
    assert_eq!(
        &bytes(&subscribe, Version::V5)[..],
        [0x82, 7, 0, 1, 0, 0, 1, b'a', 0x11]
    );
    assert_eq!(
        &bytes(&subscribe, Version::V311)[..],
        [0x82, 6, 0, 1, 0, 1, b'a', 0x01]
    );
}

#[test]
fn properties_read_back_and_an_unknown_one_is_refused() {
    let properties = Properties {
        session_expiry: Some(9),
        server_keep_alive: Some(8),
        receive_maximum: Some(7),
        maximum_qos: Some(1),
        retain_available: Some(false),
        maximum_packet_size: Some(6),
        shared_available: Some(true),
        topic_alias: Some(5),
        content_type: Some("text/plain".to_owned()),
        reason: Some("why".to_owned()),
        user: vec![
            ("k".to_owned(), "1".to_owned()),
            ("k".to_owned(), "2".to_owned()),
        ],
    };
    let mut out = BytesMut::new();
    properties.encode(&mut out).unwrap();
    assert_eq!(Properties::decode(&mut out.freeze()).unwrap(), properties);
    assert_eq!(
        Properties::decode(&mut Bytes::from_static(&[2, 0x7f, 0])),
        Err(MqttError::Protocol("an unknown property"))
    );
    // A subscription identifier of two bytes is skipped, and so is a format indicator.
    let mut skipped = Bytes::from_static(&[5, 0x0b, 0x80, 0x01, 0x01, 0x01]);
    assert_eq!(
        Properties::decode(&mut skipped).unwrap(),
        Properties::default()
    );
}

#[test]
fn a_packet_waits_for_its_last_byte_and_no_cut_panics() {
    for version in [Version::V311, Version::V5] {
        for packet in all() {
            let whole = bytes(&packet, version);
            for end in 0..whole.len() {
                let mut part = BytesMut::from(&whole[..end]);
                assert_eq!(Packet::decode(version, &mut part).unwrap(), None);
                assert_eq!(part.len(), end);
            }
            // The header says the body is complete, but it is cut.
            for end in 2..whole.len().min(100) {
                let mut cut = BytesMut::new();
                cut.put_u8(whole[0]);
                put_length(&mut cut, end - 2).unwrap();
                cut.put_slice(&whole[2..end]);
                let _ = Packet::decode(version, &mut cut);
            }
        }
    }
}

#[test]
fn bad_bytes_are_errors() {
    for (bad, why) in [
        (&[0x40, 2, 0, 0][..], "packet identifier 0"),
        (&[0x41, 2, 0, 1], "wrong flags in a packet header"),
        (&[0x00, 0], "an unknown packet type"),
        (&[0x36, 3, 0, 1, b'a'], "a message with an unknown QoS"),
        (&[0x30, 3, 0, 1, 0xff], "a text that is not UTF-8"),
        (&[0x30, 3, 0, 1, 0], "a text with a NUL"),
        (
            &[0xc0, 0x80, 0x80, 0x80, 0x80, 1],
            "a length of more than four bytes",
        ),
        (&[0xc0, 1, 0], "bytes after the end of a packet"),
    ] {
        let mut input = BytesMut::from(bad);
        assert_eq!(
            Packet::decode(Version::V311, &mut input),
            Err(MqttError::Protocol(why)),
            "{bad:?}"
        );
    }
}

#[test]
fn an_unsubscribe_answer_keeps_its_reason_codes() {
    let mut input = BytesMut::from(&[0xb0, 4, 0, 1, 0, 0x87][..]);
    assert_eq!(
        Packet::decode(Version::V5, &mut input).unwrap(),
        Some(Packet::UnsubAck {
            id: 1,
            codes: vec![0x87],
        })
    );
}

#[test]
fn the_login_is_not_in_the_debug_text() {
    let connect = &all()[0];
    assert_eq!(format!("{connect:?}"), "Connect(Connect(c, clean: true))");
}

#[test]
fn return_codes_of_the_old_version_are_translated() {
    let mut input = BytesMut::from(&[0x20, 2, 0, 5][..]);
    assert_eq!(
        Packet::decode(Version::V311, &mut input).unwrap(),
        Some(Packet::ConnAck {
            session_present: false,
            code: reason::NOT_AUTHORIZED,
            properties: Properties::default(),
        })
    );
}
