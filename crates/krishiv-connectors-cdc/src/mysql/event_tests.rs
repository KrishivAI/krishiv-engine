// SPDX-License-Identifier: Apache-2.0
//! Tests of events, their checksums and compressed transactions.

use super::*;

fn started() -> Decoder {
    let mut decoder = Decoder::default();
    let event = written::event(FORMAT, 0, 0, &written::format(), true);
    decoder.read(&event.into()).expect("a description");
    decoder
}

fn read(event: Vec<u8>) -> Result<Event, EventError> {
    started().read(&event.into()).map(|(_, event)| event)
}

#[test]
fn the_made_up_rotate_comes_before_the_description() {
    let mut decoder = Decoder::default();
    for sum in [false, true] {
        let event = written::event(
            ROTATE,
            0,
            ARTIFICIAL,
            &written::rotate("binlog.000007"),
            sum,
        );
        let (header, event) = decoder.read(&event.into()).expect("a rotate");
        assert!(header.artificial());
        let Event::Rotate { offset: 4, name } = event else {
            panic!("{event:?}");
        };
        assert_eq!(name, "binlog.000007");
    }
    let xid = written::event(XID, 0, 0, &[0; 8], true);
    assert_eq!(
        decoder.read(&xid.into()).map(|_| ()),
        Err(EventError::NoFormat)
    );
}

#[test]
fn the_description_says_whether_events_have_checksums() {
    let mut body = written::format();
    *body.last_mut().expect("the kind of checksum") = 0;
    body.extend([0; 4]);
    let mut decoder = Decoder::default();
    let event = written::event(FORMAT, 0, 0, &body, false);
    let (header, event) = decoder.read(&event.into()).expect("a description");
    assert_eq!(header.time, written::TIME);
    let Event::Format { version } = event else {
        panic!("{event:?}");
    };
    assert_eq!(version, "8.4.3");
    let xid = written::event(XID, 0, 0, &[0; 8], false);
    assert!(matches!(decoder.read(&xid.into()), Ok((_, Event::Commit))));
}

#[test]
fn every_flipped_byte_is_found() {
    let event = written::event(QUERY, 0, 0, &written::query("shop", "BEGIN"), true);
    for at in 0..event.len() {
        let mut event = event.clone();
        event[at] ^= 0x10;
        assert!(read(event).is_err(), "byte {at}");
    }
}

#[test]
fn a_cut_event_is_an_error_and_never_a_panic() {
    let table = written::table(
        9,
        "shop",
        "orders",
        &[3, 15],
        &[40, 0],
        &written::names(&["a", "b"]),
    );
    let (kind, rows) = written::rows(9, Action::Update, 2, &[0; 4]);
    for (kind, body, fixed) in [
        (QUERY, written::query("shop", ""), 28),
        (TABLE_MAP, table, 29),
        (kind, rows, 13),
        (PAYLOAD, written::payload(&[0; 40], 255), 55),
    ] {
        let bodies =
            (0..body.len()).map(|len| (len, read(written::event(kind, 0, 0, &body[..len], true))));
        for (len, event) in bodies {
            assert!(
                len >= fixed || event == Err(EventError::Damaged(kind)),
                "{kind} {len}"
            );
        }
        read(written::event(kind, 0, 0, &body, true)).expect("the whole event");
    }
}

impl PartialEq for Event {
    fn eq(&self, other: &Self) -> bool {
        format!("{self:?}") == format!("{other:?}")
    }
}

#[test]
fn a_statement_has_its_database_and_mode() {
    let mut body = written::query("shop", "DROP TABLE t");
    body[13 + 6] = 4;
    let event = read(written::event(QUERY, 0, 0, &body, true)).expect("a statement");
    let Event::Query(query) = event else {
        panic!("{event:?}");
    };
    assert_eq!(query.database, "shop");
    assert_eq!(query.text, "DROP TABLE t");
    assert_eq!(query.mode, 4);
}

#[test]
fn an_unknown_event_stops_the_reader_unless_the_server_says_it_may_be_passed_over() {
    let event = |flags| read(written::event(0x70, 0, flags, &[1, 2], true));
    assert_eq!(event(0), Err(EventError::Unknown(0x70)));
    assert_eq!(event(MAY_IGNORE), Ok(Event::Nothing));
    let incident = written::event(INCIDENT, 0, 0, &[1, 0, 0], true);
    assert_eq!(read(incident), Err(EventError::Incident));
}

#[test]
fn a_prepared_transaction_is_not_a_commit() {
    let event = |one_phase| read(written::event(XA_PREPARE, 0, 0, &[one_phase, 0, 0], true));
    assert_eq!(event(0), Ok(Event::Prepare));
    assert_eq!(event(1), Ok(Event::Commit));
}

fn transaction() -> Vec<u8> {
    [
        written::event(QUERY, 0, 0, &written::query("shop", "BEGIN"), false),
        written::event(XID, 0, 0, &[0; 8], false),
    ]
    .concat()
}

fn unpack(body: &[u8], limit: u64) -> Result<Vec<Event>, EventError> {
    let Event::Payload(payload) = read(written::event(PAYLOAD, 0, 0, body, true))? else {
        panic!("not a payload");
    };
    let mut events = payload.events(limit)?;
    let mut found = Vec::new();
    while let Some(event) = events.next()? {
        found.push(inner(&event)?.1);
    }
    Ok(found)
}

#[test]
fn a_transaction_in_one_event_is_unpacked() {
    let found = unpack(&written::payload(&transaction(), 255), 1 << 20).expect("a transaction");
    assert!(matches!(found[..], [Event::Query(_), Event::Commit]));
}

#[test]
fn a_damaged_transaction_in_one_event_is_an_error() {
    let events = transaction();
    let size = events.len() as u64;
    assert_eq!(
        unpack(&written::payload(&events, 255), size - 1),
        Err(EventError::TooLarge {
            size,
            limit: size - 1
        })
    );
    let cut = written::payload(&events[..events.len() - 1], 255);
    assert_eq!(unpack(&cut, 1 << 20), Err(EventError::Damaged(PAYLOAD)));
    // Events after the size the header declares.
    let longer = [&events[..], &[0]].concat();
    let longer = written::packed(&longer, events.len(), 255);
    assert_eq!(unpack(&longer, 1 << 20), Err(EventError::Damaged(PAYLOAD)));
    // An event that says it is longer than what is left.
    let mut long = events.clone();
    let claimed = u32::try_from(size).unwrap() + 1;
    long.splice(9..13, claimed.to_le_bytes());
    let long = written::payload(&long, 255);
    assert_eq!(unpack(&long, 1 << 20), Err(EventError::Damaged(PAYLOAD)));
    // Not zstd.
    let other = written::payload(&events, 0);
    assert_eq!(unpack(&other, 1 << 20), Err(EventError::Damaged(PAYLOAD)));
    // A transaction inside a transaction.
    let nested = written::event(PAYLOAD, 0, 0, &written::payload(&events, 255), false);
    assert_eq!(
        unpack(&written::payload(&nested, 255), 1 << 20),
        Err(EventError::Damaged(PAYLOAD))
    );
}
