// SPDX-License-Identifier: Apache-2.0
use super::*;

/// A section with the number `section` around `value`.
fn section(section: u8, value: &[u8]) -> Vec<u8> {
    [&[0x00, 0x53, section], value].concat()
}

/// A list (`0xc0`) or map (`0xc1`) of `count` values.
fn compound_of(code: u8, count: u8, values: &[u8]) -> Vec<u8> {
    let length = u8::try_from(values.len() + 1).unwrap();
    [&[code, length, count], values].concat()
}

/// A short text, or bytes with the code `0xa0`.
fn short(code: u8, text: &str) -> Vec<u8> {
    [&[code, u8::try_from(text.len()).unwrap()], text.as_bytes()].concat()
}

fn decode(sections: &[Vec<u8>]) -> Result<Message, RabbitError> {
    Message::decode(sections.concat().into())
}

/// The one value of a message whose body is `bytes`.
fn header(bytes: &[u8]) -> Result<Value, RabbitError> {
    let entry = [short(0xa1, "k").as_slice(), bytes].concat();
    let mut message = decode(&[section(0x74, &compound_of(0xc1, 2, &entry))])?;
    Ok(message.headers.pop().unwrap().1)
}

#[test]
fn every_section_is_read_or_passed_over() {
    let fields = [
        short(0xa1, "id-1"),
        vec![0x40, 0x40, 0x40, 0x40],
        short(0xa1, "c-1"),
        short(0xa3, "text/plain"),
    ];
    let headers = [
        short(0xa1, "a"),
        short(0xa1, "x"),
        short(0xa1, "b"),
        vec![0x55, 0xff],
    ]
    .concat();
    let message = decode(&[
        section(0x70, &compound_of(0xc0, 1, &[0x41])),
        section(0x71, &compound_of(0xc1, 0, &[])),
        section(0x72, &compound_of(0xc1, 0, &[])),
        section(0x73, &compound_of(0xc0, 7, &fields.concat())),
        section(0x74, &compound_of(0xc1, 4, &headers)),
        section(0x75, &short(0xa0, "one ")),
        section(0x75, &short(0xa0, "two")),
        section(0x78, &compound_of(0xc1, 0, &[])),
    ])
    .unwrap();
    assert_eq!(message.body.as_deref(), Some(b"one two".as_slice()));
    assert_eq!(message.message_id.as_deref(), Some("id-1"));
    assert_eq!(message.correlation_id.as_deref(), Some("c-1"));
    assert_eq!(message.content_type.as_deref(), Some("text/plain"));
    assert_eq!(
        message.headers,
        [
            ("a".to_owned(), Value::text("x")),
            ("b".to_owned(), Value::Int(-1))
        ]
    );
}

#[test]
fn a_message_without_properties_has_nulls() {
    let message = decode(&[section(0x75, &short(0xa0, "x"))]).unwrap();
    assert_eq!(
        message,
        Message {
            body: Some(Bytes::from_static(b"x")),
            ..Message::default()
        }
    );
    let empty = decode(&[section(0x73, &[0x45]), section(0x75, &short(0xa0, ""))]).unwrap();
    assert_eq!(
        empty,
        Message {
            body: Some(Bytes::new()),
            ..Message::default()
        }
    );
}

#[test]
fn a_body_that_is_a_value_is_read_when_it_is_text() {
    let text = decode(&[section(0x77, &short(0xa1, "hello"))]).unwrap();
    assert_eq!(text.body.as_deref(), Some(b"hello".as_slice()));
    let list = decode(&[section(0x76, &compound_of(0xc0, 1, &[0x41]))]).unwrap();
    assert_eq!(list.body, None);
}

#[test]
fn every_kind_of_value_is_read() {
    let id = [
        0x98, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
        0xee, 0xff,
    ];
    for (bytes, value) in [
        ([0x40].as_slice(), Value::Null),
        (&[0x41], Value::Bool(true)),
        (&[0x56, 0], Value::Bool(false)),
        (&[0x44], Value::Unsigned(0)),
        (&[0x52, 7], Value::Unsigned(7)),
        (&[0x60, 1, 0], Value::Unsigned(256)),
        (&[0x70, 0, 1, 0, 0], Value::Unsigned(65_536)),
        (&[0x80, 0, 0, 0, 0, 0, 0, 0, 9], Value::Unsigned(9)),
        (&[0x51, 0xfe], Value::Int(-2)),
        (&[0x61, 0xff, 0xfd], Value::Int(-3)),
        (&[0x71, 0xff, 0xff, 0xff, 0xfc], Value::Int(-4)),
        (
            &[0x81, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfb],
            Value::Int(-5),
        ),
        (&[0x83, 0, 0, 0, 0, 0, 0, 0, 6], Value::Int(6)),
        (&[0x72, 0x3f, 0, 0, 0], Value::Double(0.5)),
        (&[0x82, 0xbf, 0xe0, 0, 0, 0, 0, 0, 0], Value::Double(-0.5)),
        (&[0x73, 0, 0, 0, b'k'], Value::text("k")),
        (&[0xb1, 0, 0, 0, 2, b'h', b'i'], Value::text("hi")),
        (&[0x00, 0x53, 0x01, 0x41], Value::Bool(true)),
        (
            &[0xc0, 3, 2, 0x41, 0x40],
            Value::List(vec![Value::Bool(true), Value::Null]),
        ),
        (
            &[0xd0, 0, 0, 0, 5, 0, 0, 0, 1, 0x42],
            Value::List(vec![Value::Bool(false)]),
        ),
        (
            &[0xc1, 3, 2, 0x41, 0x42],
            Value::Map(vec![(Value::Bool(true), Value::Bool(false))]),
        ),
        (
            &[0xe0, 4, 2, 0x50, 1, 2],
            Value::List(vec![Value::Unsigned(1), Value::Unsigned(2)]),
        ),
        (
            &[0xe0, 2, 2, 0x43],
            Value::List(vec![Value::Unsigned(0), Value::Unsigned(0)]),
        ),
        (
            id.as_slice(),
            Value::text("00112233-4455-6677-8899-aabbccddeeff"),
        ),
    ] {
        assert_eq!(header(bytes).unwrap(), value, "{bytes:x?}");
    }
}

#[test]
fn a_section_can_be_named_by_its_symbol() {
    let data = [
        &[0x00, 0xa3, 16][..],
        b"amqp:data:binary",
        &short(0xa0, "x"),
    ]
    .concat();
    let message = Message::decode(data.into()).unwrap();
    assert_eq!(message.body.as_deref(), Some(&b"x"[..]));
}

#[test]
fn damaged_messages_are_errors() {
    let fields = [short(0xa1, "id"), short(0xa0, "user")].concat();
    let good = [
        section(0x73, &compound_of(0xc0, 2, &fields)),
        section(0x75, &short(0xa0, "abc")),
    ]
    .concat();
    let edge = good.len() - section(0x75, &short(0xa0, "abc")).len();
    for end in 1..good.len() {
        if end != edge {
            assert!(
                Message::decode(good[..end].to_vec().into()).is_err(),
                "cut at {end}"
            );
        }
    }
    for (name, bytes) in [
        ("no section", vec![0x41]),
        ("a section without a number", vec![0x00, 0x41, 0x41]),
        ("an unknown section", section(0x79, &[0x41])),
        ("data that is not bytes", section(0x75, &[0x41])),
        (
            "a map with a name alone",
            section(0x74, &compound_of(0xc1, 1, &[0x41])),
        ),
        ("text that is not UTF-8", section(0x77, &[0xa1, 1, 0xff])),
        ("an unknown value", section(0x77, &[0x3f])),
        (
            "an array of many values without bytes",
            section(0x77, &[0xf0, 0, 0, 0, 5, 0xff, 0xff, 0xff, 0xff, 0x40]),
        ),
    ] {
        assert!(
            matches!(Message::decode(bytes.into()), Err(RabbitError::Protocol(_))),
            "{name}"
        );
    }
}

#[test]
fn deep_nesting_is_an_error_and_not_a_stack_overflow() {
    // Each described value holds the next one.
    let deep = [0x00, 0x53, 0x01].repeat(100_000);
    let result = Message::decode(section(0x77, &deep).into());
    assert!(
        matches!(
            result,
            Err(RabbitError::Protocol(
                "a value in a message is nested too deep"
            ))
        ),
        "{result:?}"
    );
}
