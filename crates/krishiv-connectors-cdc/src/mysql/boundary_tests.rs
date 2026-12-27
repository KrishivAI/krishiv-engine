// SPDX-License-Identifier: Apache-2.0
//! Tests of the places the log may be cut at.

use bytes::Bytes;

use super::super::event::Query;
use super::*;

const ARTIFICIAL: u16 = 0x20;

/// A stream of events of 100 bytes.
struct Log(Boundaries);

impl Log {
    fn at(file: u64, offset: u64, max_bytes: u64) -> Self {
        let (names, _) = FileNames::split("binlog.000001").unwrap();
        Self(Boundaries::new(
            names,
            Place::new(file, offset).unwrap(),
            max_bytes,
        ))
    }

    fn take(&mut self, event: &Event) -> Result<Step, OrderError> {
        let end = self.0.at().offset() + 100;
        self.told(
            event,
            u32::try_from(end & 0xFFFF_FFFF).unwrap_or(u32::MAX),
            0,
            None,
        )
    }

    fn told(
        &mut self,
        event: &Event,
        end: u32,
        flags: u16,
        statement: Option<&Statement>,
    ) -> Result<Step, OrderError> {
        let header = Header {
            time: 0,
            kind: 0,
            size: 100,
            end,
            flags,
        };
        self.0.event(&header, event, statement)
    }

    fn says(&mut self, statement: &Statement) -> Result<Step, OrderError> {
        let end = u32::try_from(self.0.at().offset() + 100).unwrap_or(u32::MAX);
        let query = Event::Query(Query {
            database: Bytes::new(),
            text: Bytes::new(),
            mode: 0,
        });
        self.told(&query, end, 0, Some(statement))
    }
}

fn rotate(name: &'static str, offset: u64) -> Event {
    Event::Rotate {
        offset,
        name: Bytes::from_static(name.as_bytes()),
    }
}

fn rows() -> Event {
    Event::PartialRows { table: 1 }
}

fn ends(file: u64, offset: u64) -> Step {
    Step::Boundary {
        end: Place::new(file, offset).unwrap(),
        full: false,
    }
}

#[test]
fn a_transaction_is_never_cut() {
    let mut log = Log::at(1, 1000, 1 << 20);
    assert_eq!(log.take(&Event::Gtid), Ok(Step::Continue));
    assert!(!log.0.is_whole());
    assert_eq!(log.says(&Statement::Begin), Ok(Step::Continue));
    assert!(log.0.is_open());
    assert_eq!(log.take(&rows()), Ok(Step::Continue));
    assert_eq!(log.says(&Statement::RollbackTo), Ok(Step::Continue));
    assert_eq!(log.take(&Event::Nothing), Ok(Step::Continue));
    assert_eq!(log.take(&Event::Commit), Ok(ends(1, 1600)));
    assert!(log.0.is_whole());

    // A statement of its own ends where it ends, and so does a compressed transaction.
    log.take(&Event::Gtid).unwrap();
    assert_eq!(log.says(&Statement::Other), Ok(ends(1, 1800)));
    log.says(&Statement::Begin).unwrap();
    assert_eq!(log.says(&Statement::Commit), Ok(ends(1, 2000)));
    log.says(&Statement::Begin).unwrap();
    assert_eq!(log.take(&Event::Prepare), Ok(ends(1, 2200)));
}

#[test]
fn a_full_segment_waits_for_the_end_of_its_transaction() {
    let mut log = Log::at(1, 1000, 250);
    log.says(&Statement::Begin).unwrap();
    log.take(&rows()).unwrap();
    log.take(&rows()).unwrap();
    let full = |step| matches!(step, Ok(Step::Boundary { full: true, .. }));
    assert!(full(log.take(&Event::Commit)));
    log.0.next_segment();
    assert_eq!(log.take(&Event::Nothing), Ok(ends(1, 1500)));
}

#[test]
fn an_order_that_no_server_writes_is_refused() {
    let mut log = Log::at(1, 4, 1000);
    assert_eq!(log.take(&rows()), Err(OrderError::Outside));
    let mut log = Log::at(1, 4, 1000);
    assert_eq!(log.take(&Event::Commit), Err(OrderError::Outside));
    let mut log = Log::at(1, 4, 1000);
    log.says(&Statement::Begin).unwrap();
    assert_eq!(log.says(&Statement::Begin), Err(OrderError::Nested));
    let mut log = Log::at(1, 4, 1000);
    assert!(matches!(
        log.told(&Event::Nothing, 105, 0, None),
        Err(OrderError::Offset { found: 105, .. })
    ));
}

#[test]
fn what_is_in_no_file_does_not_move_the_place() {
    let mut log = Log::at(2, 1000, 1000);
    let format = Event::Format {
        version: "8.4.3".to_owned(),
    };
    assert_eq!(
        log.told(&rotate("binlog.000002", 1000), 0, ARTIFICIAL, None),
        Ok(Step::Continue)
    );
    assert_eq!(log.told(&format, 0, 0, None), Ok(Step::Continue));
    assert_eq!(
        log.told(&Event::Heartbeat, 1000, 0, None),
        Ok(Step::Continue)
    );
    assert_eq!(log.0.at(), Place::new(2, 1000).unwrap());
    assert!(log.0.is_whole());
}

#[test]
fn the_next_file_starts_after_this_one() {
    // Told twice by a server that ended its file, once by a server that died.
    let mut log = Log::at(9, 1000, 1000);
    assert_eq!(log.take(&rotate("binlog.000010", 4)), Ok(ends(10, 4)));
    assert_eq!(
        log.told(&rotate("binlog.000010", 4), 0, ARTIFICIAL, None),
        Ok(Step::Continue)
    );
    assert_eq!(
        log.told(&rotate("binlog.000011", 4), 0, ARTIFICIAL, None),
        Ok(ends(11, 4))
    );
    for (name, offset) in [
        ("binlog.000013", 4),
        ("binlog.000011", 4),
        ("binlog.000012", 120),
        ("other.000012", 4),
    ] {
        let mut log = Log::at(11, 1000, 1000);
        assert!(
            matches!(
                log.take(&rotate(name, offset)),
                Err(OrderError::File { .. })
            ),
            "{name} {offset}"
        );
    }
    let mut log = Log::at(11, 1000, 1000);
    log.says(&Statement::Begin).unwrap();
    assert_eq!(
        log.told(&rotate("binlog.000012", 4), 0, ARTIFICIAL, None),
        Err(OrderError::Torn(Place::new(11, 1100).unwrap()))
    );
}

#[test]
fn past_four_gigabytes_only_the_next_file_is_a_boundary() {
    let last = u64::from(u32::MAX) - 50;
    let mut log = Log::at(1, last, 1 << 40);
    assert_eq!(log.take(&Event::Nothing), Ok(Step::Continue));
    assert_eq!(log.0.at(), Place::new(1, last + 100).unwrap());
    assert_eq!(log.0.last(), Place::new(1, last).unwrap());
    assert_eq!(log.take(&rotate("binlog.000002", 4)), Ok(ends(2, 4)));
}
