// SPDX-License-Identifier: Apache-2.0
//! The decoder over the messages a real Postgres 16 sent (`tests/data/generate.sh` holds the statements).
#![cfg(feature = "postgres-cdc")]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test fails by panicking"
)]

use bytes::Bytes;
use krishiv_connectors_cdc::postgres::pgoutput::{Message, OldRow, ReplicaIdentity, Value};
use krishiv_connectors_cdc::postgres::{Lsn, ProtocolError};

fn raw() -> Vec<(Lsn, Bytes)> {
    include_str!("data/pgoutput-16.txt")
        .lines()
        .map(|line| {
            let (lsn, hex) = line.split_once(' ').unwrap();
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            (lsn.parse().unwrap(), bytes.into())
        })
        .collect()
}

/// One value per column: `~` NULL, `=` unchanged, long text by its length.
fn row(values: &[Value]) -> String {
    let show = |v: &Value| match v {
        Value::Null => "~".to_owned(),
        Value::Unchanged => "=".to_owned(),
        Value::Text(t) if t.len() > 100 => {
            assert!(
                t.iter().all(|&b| b == b'x'),
                "not the text that was inserted"
            );
            format!("<{}>", t.len())
        }
        Value::Text(t) => format!("'{}'", std::str::from_utf8(t).unwrap()),
        Value::Binary(_) => panic!("binary was not asked for"),
    };
    values.iter().map(show).collect::<Vec<_>>().join(",")
}

fn old(o: &OldRow) -> String {
    match o {
        OldRow::Key(v) => format!("key {}", row(v)),
        OldRow::Full(v) => format!("full {}", row(v)),
    }
}

/// The changes, without the messages the other tests check.
fn changes() -> Vec<String> {
    let mut names = std::collections::HashMap::new();
    let mut out = Vec::new();
    for (_, bytes) in raw() {
        match Message::decode(bytes).unwrap() {
            Message::Begin { .. } => out.push("begin".to_owned()),
            Message::Commit { .. } => out.push("commit".to_owned()),
            Message::Type { schema, name, .. } => out.push(format!("type {schema}.{name}")),
            Message::Relation(r) => {
                let cols: Vec<_> = r
                    .columns
                    .iter()
                    .map(|c| format!("{}{}", c.name, if c.key { "*" } else { "" }))
                    .collect();
                out.push(format!("table {}.{} {}", r.schema, r.name, cols.join(",")));
                names.insert(r.id, r.name);
            }
            Message::Insert { relation, new } => {
                out.push(format!("insert {} {}", names[&relation], row(&new)));
            }
            Message::Update {
                relation,
                old: o,
                new,
            } => {
                let before = o.as_ref().map(|o| format!("{} -> ", old(o)));
                out.push(format!(
                    "update {} {}{}",
                    names[&relation],
                    before.unwrap_or_default(),
                    row(&new)
                ));
            }
            Message::Delete { relation, old: o } => {
                out.push(format!("delete {} {}", names[&relation], old(&o)));
            }
            Message::Truncate {
                relations,
                cascade,
                restart_identity,
            } => {
                let tables: Vec<_> = relations.iter().map(|r| names[r].as_str()).collect();
                out.push(format!(
                    "truncate {} cascade={cascade} restart={restart_identity}",
                    tables.join(",")
                ));
            }
            other => panic!("not in the recording: {other:?}"),
        }
    }
    out
}

#[test]
fn every_change_is_read_as_it_was_made() {
    let want = "\
begin
type public.mood
table public.t id*,v,big,n,m
insert t '1','a',<3000>,'12.50','ok'
insert t '2',~,'',~,~
commit
begin
update t '1','é',=,'12.50','ok'
commit
begin
update t key '1',~,~,~,~ -> '10','é',=,'12.50','ok'
update t key '10',~,~,~,~ -> '11','é',=,'12.50','ok'
delete t key '11',~,~,~,~
commit
begin
table public.f a*,b*
insert f '1','one'
commit
begin
update f full '1','one' -> '1','two'
commit
begin
delete f full '1','two'
commit
begin
table s2.Odd Name id*
insert Odd Name '9223372036854775807'
commit
begin
type public.mood
table public.t id*,w,big,n,m
update t '2','after','',~,~
commit
begin
type public.mood
table public.t id*,w,big,n,m
table public.f a*,b*
truncate t,f cascade=true restart=true
commit";
    assert_eq!(changes().join("\n"), want);
}

#[test]
fn relation_carries_types_and_identity() {
    let relations: Vec<_> = raw()
        .into_iter()
        .filter_map(|(_, b)| match Message::decode(b).unwrap() {
            Message::Relation(r) => Some(r),
            _ => None,
        })
        .collect();
    assert_eq!(relations[0].replica_identity, ReplicaIdentity::Default);
    let n = &relations[0].columns[3];
    // numeric(10,2): the modifier is ((10 << 16) | 2) + 4.
    assert_eq!((n.type_id, n.type_modifier), (1700, ((10 << 16) | 2) + 4));
    assert_eq!(relations[1].replica_identity, ReplicaIdentity::Full);
}

/// The peek function reports a commit message at the transaction's end, so the server itself says which
/// of the two positions in a commit is the one to resume from.
#[test]
fn commit_end_is_the_position_after_the_transaction() {
    let mut begun = None;
    let mut last_end = Lsn(0);
    let mut commits = 0;
    for (lsn, bytes) in raw() {
        match Message::decode(bytes).unwrap() {
            Message::Begin { commit, .. } => begun = Some(commit),
            Message::Commit { commit, end, .. } => {
                assert_eq!(begun.take(), Some(commit));
                assert!(commit < end && last_end < end);
                assert_eq!(lsn, end);
                last_end = end;
                commits += 1;
            }
            _ => assert!(begun.is_some(), "a change outside a transaction"),
        }
    }
    assert_eq!(commits, 9);
}

/// Every message cut at every length, and with a byte added, is an error and never a panic.
#[test]
fn damaged_messages_are_refused() {
    for (_, bytes) in raw() {
        for cut in 0..bytes.len() {
            assert_eq!(
                Message::decode(bytes.slice(..cut)),
                Err(ProtocolError::Truncated)
            );
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert_eq!(
            Message::decode(longer.into()),
            Err(ProtocolError::TrailingBytes(1))
        );
    }
}

#[test]
fn a_count_larger_than_the_message_allocates_nothing() {
    let truncate = Bytes::from_static(&[b'T', 0xFF, 0xFF, 0xFF, 0xFF, 0]);
    assert_eq!(Message::decode(truncate), Err(ProtocolError::Truncated));
    let insert = Bytes::from_static(&[b'I', 0, 0, 0, 1, b'N', 0xFF, 0xFF]);
    assert_eq!(Message::decode(insert), Err(ProtocolError::Truncated));
}
