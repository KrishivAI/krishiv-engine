// SPDX-License-Identifier: Apache-2.0
use bytes::Bytes;

use super::*;

fn row(columns: &[Option<&str>]) -> Row {
    columns
        .iter()
        .map(|c| c.map(|text| Bytes::copy_from_slice(text.as_bytes())))
        .collect()
}

fn slot(columns: [Option<&str>; 7]) -> SlotStatus {
    read_slot("s", &[row(&columns)]).unwrap()
}

const HEALTHY: [Option<&str>; 7] = [
    Some("0/200"),
    Some("0/100"),
    Some("reserved"),
    None,
    None,
    None,
    None,
];

#[test]
fn the_server_is_read_with_its_timeout() {
    let system = [row(&[Some("7301"), Some("3"), Some("1/A0"), Some("shop")])];
    let read = |ms| read_identity(&system, &[row(&[Some(ms)])]).unwrap();
    let identity = read("60000");
    assert_eq!(identity.server.system, "7301");
    assert_eq!(identity.server.timeline, 3);
    assert_eq!(identity.flushed, Lsn(0x1_0000_00A0));
    assert_eq!(identity.status_every(), Duration::from_secs(10));
    assert_eq!(read("6000").status_every(), Duration::from_secs(2));
    assert_eq!(read("0").timeout, None);
    assert_eq!(read("0").status_every(), Duration::from_secs(10));
    assert!(matches!(
        read_identity(&[], &[]),
        Err(ServerError::Answer(_))
    ));
}

#[test]
fn a_healthy_slot_can_be_read_and_shows_what_it_holds() {
    let status = slot(HEALTHY);
    status.check().unwrap();
    assert_eq!(status.confirmed, Lsn(0x200));
    assert_eq!(status.kept_bytes(Lsn(0x500)), 0x400);
    // The slot was asked after the server's position, so it can be ahead of it.
    assert_eq!(status.kept_bytes(Lsn(0x50)), 0);
}

#[test]
fn an_unreserved_slot_is_only_a_warning() {
    let mut columns = HEALTHY;
    columns[2] = Some("unreserved");
    columns[3] = Some("-4096");
    let status = slot(columns);
    status.check().unwrap();
    assert_eq!(status.wal_status, WalStatus::Unreserved);
    assert_eq!(status.safe_wal_size, Some(-4096));
}

#[test]
fn a_slot_that_cannot_be_read_is_a_named_error() {
    assert!(matches!(read_slot("s", &[]), Err(ServerError::NoSlot(s)) if s == "s"));

    let mut lost = HEALTHY;
    lost[1] = None;
    lost[2] = Some("lost");
    assert!(matches!(slot(lost).check(), Err(ServerError::Lost { .. })));
    lost[6] = Some("idle_timeout");
    assert!(matches!(
        slot(lost).check(),
        Err(ServerError::Lost { reason, .. }) if reason == "idle_timeout"
    ));
    // Postgres 16 calls a slot conflicting also when it removed the slot's log, and gives no reason.
    lost[5] = Some("true");
    lost[6] = None;
    assert!(matches!(
        slot(lost).check(),
        Err(ServerError::Lost { reason, .. }) if reason == "wal_status = lost"
    ));
    // A real conflict there keeps the restart position. The server calls it lost as well: the conflict is the
    // better answer.
    lost[1] = HEALTHY[1];
    assert!(matches!(
        slot(lost).check(),
        Err(ServerError::Conflicting(_))
    ));
    // Later versions give the reason.
    lost[6] = Some("rows_removed");
    assert!(matches!(
        slot(lost).check(),
        Err(ServerError::Conflicting(_))
    ));

    let mut busy = HEALTHY;
    busy[4] = Some("4711");
    assert!(matches!(
        slot(busy).check(),
        Err(ServerError::InUse { pid: 4711, .. })
    ));

    // A physical slot has no confirmed position.
    let mut physical = HEALTHY;
    physical[0] = None;
    assert!(matches!(
        read_slot("s", &[row(&physical)]),
        Err(ServerError::Answer(_))
    ));
}

#[test]
fn a_slot_warns_before_it_is_lost() {
    let flushed = Lsn(0x300);
    // It keeps 0x200 bytes.
    let healthy = slot(HEALTHY);
    assert_eq!(healthy.warnings(flushed, None), []);
    assert_eq!(healthy.warnings(flushed, Some(0x200)), []);
    let [warning] = &healthy.warnings(flushed, Some(0x1ff))[..] else {
        panic!("one warning");
    };
    assert!(matches!(
        warning,
        SlotWarning::KeepsLog {
            kept: 0x200,
            limit: 0x1ff,
            ..
        }
    ));
    assert!(warning.to_string().contains("`s` keeps 512 bytes"));

    let with = |status, left| {
        let mut columns = HEALTHY;
        columns[2] = Some(status);
        columns[3] = left;
        slot(columns).warnings(flushed, None)
    };
    assert_eq!(with("reserved", Some("512")), []);
    // The server may still call it reserved.
    let little = |left| SlotWarning::LittleLeft {
        slot: "s".to_owned(),
        kept: 0x200,
        left,
    };
    assert_eq!(with("reserved", Some("511")), [little(511)]);
    assert_eq!(with("extended", Some("-1")), [little(0)]);
    let unreserved = SlotWarning::Unreserved {
        slot: "s".to_owned(),
    };
    assert_eq!(with("unreserved", Some("-4096")), [unreserved]);
    // An error, and not a warning.
    assert_eq!(with("lost", None), []);
}

#[test]
fn the_reader_of_a_slot_is_named_as_far_as_the_server_tells() {
    let read = |columns: [Option<&str>; 5]| read_reader("s", &[row(&columns)]).unwrap();
    assert_eq!(read([None; 5]), None);
    let whole = read([
        Some("4711"),
        Some("cdc"),
        Some("krishiv"),
        Some("10.0.0.7"),
        Some("2026-12-23 10:00:00+00"),
    ])
    .unwrap();
    assert_eq!(whole.pid, 4711);
    assert_eq!(whole.user.as_deref(), Some("cdc"));
    assert_eq!(whole.address.as_deref(), Some("10.0.0.7"));
    let hidden = read([Some("4711"), None, Some(""), None, None]).unwrap();
    assert_eq!(
        hidden,
        SlotReader {
            pid: 4711,
            user: None,
            application_name: None,
            address: None,
            started: None,
        }
    );
    assert!(matches!(read_reader("s", &[]), Err(ServerError::NoSlot(_))));
}

#[test]
fn a_publication_must_have_the_table_every_change_and_an_identity() {
    let yes = Some("t");
    let no = Some("f");
    let tables = [
        row(&[Some("16384"), Some("public"), Some("orders"), yes]),
        row(&[Some("16390"), Some("public"), Some("notes"), no]),
    ];
    let whole = read_publication("p", &[row(&[yes; 5])], &tables).unwrap();
    assert_eq!(whole.table("public", "orders").unwrap().oid, 16384);
    assert!(matches!(
        whole.table("sales", "orders"),
        Err(ServerError::NotPublished { table, .. }) if table == "sales.orders"
    ));
    assert!(matches!(
        whole.table("public", "notes"),
        Err(ServerError::NoIdentity(table)) if table == "public.notes"
    ));

    let partial = read_publication("p", &[row(&[yes, yes, no, no, yes])], &tables).unwrap();
    assert!(matches!(
        partial.table("public", "orders"),
        Err(ServerError::LeavesOut { missing, .. }) if missing == "deletes, truncates"
    ));
    assert!(matches!(
        read_publication("p", &[], &[]),
        Err(ServerError::NoPublication(_))
    ));
}

#[test]
fn a_name_cannot_leave_its_literal() {
    assert_eq!(literal(r"it's \' p"), r"E'it''s \\'' p'");
}
