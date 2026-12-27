// SPDX-License-Identifier: Apache-2.0
//! A server for the tests: it answers a statement by a part of its text, and notes what it was asked.

use std::sync::{Arc, Mutex, PoisonError};

use futures::future::{BoxFuture, FutureExt};
use futures::stream::{self, StreamExt};
use tiberius::{ColumnData, ColumnType, Row};

use super::position::CommitLsn;
use super::query::{Connect, Param, QueryError, Rows, Session};

/// What a statement gives back: rows of values, or a refusal.
type Answer = Result<Vec<Vec<ColumnData<'static>>>, QueryError>;

/// The answers of a server. The first whose text is in the statement counts.
#[derive(Clone, Default)]
pub(super) struct Fake {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    answers: Vec<(String, Answer)>,
    asked: Vec<(String, Vec<Param>)>,
    connections: usize,
}

impl Fake {
    fn with<T>(&self, act: impl FnOnce(&mut State) -> T) -> T {
        act(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Answers statements with `part` from now on, in place of an earlier answer for the same text.
    pub(super) fn answer(&self, part: &str, rows: Vec<Vec<ColumnData<'static>>>) -> &Self {
        self.set(part, Ok(rows))
    }

    /// Refuses statements with `part`.
    pub(super) fn refuse(&self, part: &str, error: QueryError) -> &Self {
        self.set(part, Err(error))
    }

    fn set(&self, part: &str, answer: Answer) -> &Self {
        self.with(|state| {
            state.answers.retain(|(old, _)| old != part);
            state.answers.push((part.to_owned(), answer));
        });
        self
    }

    /// What the statements with `part` were given.
    pub(super) fn asked(&self, part: &str) -> Vec<Vec<Param>> {
        self.with(|state| {
            let asked = state.asked.iter().filter(|(sql, _)| sql.contains(part));
            asked.map(|(_, params)| params.clone()).collect()
        })
    }

    /// The statements, in order.
    pub(super) fn statements(&self) -> Vec<String> {
        self.with(|state| state.asked.iter().map(|(sql, _)| sql.clone()).collect())
    }

    /// How often it was connected to.
    pub(super) fn connections(&self) -> usize {
        self.with(|state| state.connections)
    }
}

impl Session for Fake {
    fn query<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Param],
    ) -> BoxFuture<'a, Result<Rows<'a>, QueryError>> {
        let answer = self.with(|state| {
            state.asked.push((sql.to_owned(), params.to_vec()));
            let known = state.answers.iter().find(|(part, _)| sql.contains(part));
            known.map(|(_, answer)| answer.clone())
        });
        async move {
            let rows = answer.unwrap_or_else(|| panic!("no answer for: {sql}"))?;
            Ok(stream::iter(rows.into_iter().map(|cells| Ok(row(cells)))).boxed())
        }
        .boxed()
    }

    fn run<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<(), QueryError>> {
        self.with(|state| state.asked.push((sql.to_owned(), Vec::new())));
        async { Ok(()) }.boxed()
    }
}

impl Connect for Fake {
    fn connect(&self) -> BoxFuture<'_, Result<Box<dyn Session>, QueryError>> {
        self.with(|state| state.connections += 1);
        let session: Box<dyn Session> = Box::new(self.clone());
        async move { Ok(session) }.boxed()
    }
}

/// A row with these values.
pub(super) fn row(cells: Vec<ColumnData<'static>>) -> Row {
    // The code reads values by their place, never the type a column was announced with.
    cells
        .into_iter()
        .fold(Row::builder(), |row, cell| {
            row.column("", ColumnType::Null, cell)
        })
        .build()
}

/// The LSN whose last byte is `last`.
pub(super) fn at(last: u8) -> CommitLsn {
    CommitLsn([0, 0, 0, 1, 0, 0, 0, 0, 0, last])
}

pub(super) fn int(value: i32) -> ColumnData<'static> {
    ColumnData::I32(Some(value))
}

pub(super) fn long(value: i64) -> ColumnData<'static> {
    ColumnData::I64(Some(value))
}

pub(super) fn string(value: &str) -> ColumnData<'static> {
    ColumnData::String(Some(value.to_owned().into()))
}

pub(super) fn binary(value: &[u8]) -> ColumnData<'static> {
    ColumnData::Binary(Some(value.to_vec().into()))
}

pub(super) fn commit(last: u8) -> ColumnData<'static> {
    binary(&at(last).0)
}

/// 2026-01-01 00:00:00 UTC.
pub(super) fn time() -> ColumnData<'static> {
    use tiberius::time::{Date, DateTime2, Time};
    ColumnData::DateTime2(Some(DateTime2::new(Date::new(739_616), Time::new(0, 3))))
}
/// The microseconds of [`time`].
pub(super) const TIME: i64 = 1_767_225_600_000_000;

/// A row of the captured columns: name, ordinal, type, size, large, today's name, key.
pub(super) fn captured(
    name: &str,
    ordinal: i32,
    kind: &str,
    large: bool,
    today: Option<&str>,
    key: bool,
) -> Vec<ColumnData<'static>> {
    vec![
        string(name),
        int(ordinal),
        string(kind),
        int(0),
        int(0),
        int(large.into()),
        ColumnData::String(today.map(|today| today.to_owned().into())),
        int(key.into()),
    ]
}

/// A row of the instances.
pub(super) fn instance(name: &str, start: u8, lowest: u8) -> Vec<ColumnData<'static>> {
    let table = format!("{name}_CT");
    vec![
        string(name),
        string(&table),
        commit(start),
        commit(lowest),
        int(0),
        int(1),
    ]
}

pub(super) const DATABASE: &str = "FROM sys.databases";
pub(super) const LAST: &str = "fn_cdc_get_max_lsn";
pub(super) const FORK: &str = "recovery_fork_guid";
pub(super) const INSTANCES: &str = "ct.partition_switch";
pub(super) const CAPTURED: &str = "COALESCE(cc.is_computed";
pub(super) const DROPS: &str = "ddl_command";

/// A server with the table `dbo.t` (`id int` key, `name nvarchar`, `body nvarchar(max)`), captured since 1 and read up
/// to `last`.
pub(super) fn server(last: u8) -> Fake {
    let fake = Fake::default();
    fake.answer(DATABASE, vec![vec![int(1), int(1)]])
        .answer(LAST, vec![vec![commit(last)]])
        .answer(FORK, vec![vec![binary(&[7; 16])]])
        .answer(INSTANCES, vec![instance("dbo_t", 1, 1)])
        .answer(
            CAPTURED,
            vec![
                captured("id", 1, "int", false, Some("id"), true),
                captured("name", 2, "nvarchar", false, Some("name"), false),
                captured("body", 3, "nvarchar", true, Some("body"), false),
            ],
        )
        .answer(DROPS, Vec::new());
    fake
}
