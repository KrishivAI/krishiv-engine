// SPDX-License-Identifier: Apache-2.0
//! Requests to create a table or to add columns to it, combined per table.
//!
//! Many rows and many tasks meet the same new column at about the same time. A [`Combiner`] has one
//! call in flight per table name; the requests that arrive meanwhile are joined into the next call.
//! A task's combiner asks through a [`Remote`], which sends the request to the combiner in the
//! coordinator, so requests are joined across tasks as well.
//!
//! None of this is needed for correctness: each call compares with a freshly loaded table and
//! commits on condition. When the coordinator gives no answer, the task asks the catalog itself.
//! `Ok` means only that the table was changed; the caller loads it and fits its rows again, a
//! limited number of times.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::{Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::{DataType, StructField, StructType};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::route::Target;

/// The version of the messages. Tasks and coordinator can differ during an upgrade; a message of
/// another version is not answered, and the task asks the catalog itself.
const VERSION: u32 = 1;

/// Why a table was not changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The rows do not fit the table. Another request for the table may still fit.
    Conflict(KrishivError),
    /// The catalog failed, or its answer is unknown.
    Failed(KrishivError),
}

/// Creates or changes a table so that rows fit.
#[async_trait::async_trait]
pub(crate) trait Changer: Send + Sync {
    /// Changes `table` so that it takes rows of type `rows`. Does nothing when it already does.
    async fn change(&self, table: &Target, rows: &StructType) -> Result<(), Refusal>;
}

type Answer = Result<(), Refusal>;

/// A request that waits for its answer.
struct Waiter {
    rows: StructType,
    to: oneshot::Sender<Answer>,
}

/// The requests for one table name.
#[derive(Default)]
struct Name {
    waiting: Mutex<Vec<Waiter>>,
    /// Held by the request that makes the call for all.
    turn: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Seats {
    name: Arc<Name>,
    taken: usize,
}

/// Joins requests for the same table.
pub(crate) struct Combiner<C> {
    changer: C,
    case_sensitive: bool,
    names: Mutex<HashMap<Target, Seats>>,
}

impl<C: Changer> Combiner<C> {
    /// `case_sensitive` is `spark.sql.caseSensitive`.
    pub(crate) fn new(changer: C, case_sensitive: bool) -> Self {
        Self {
            changer,
            case_sensitive,
            names: Mutex::default(),
        }
    }

    /// Makes the calls for every waiting request of `table`.
    async fn serve(&self, table: &Target, name: &Name) {
        // A dropped task's request is left out.
        let waiting = std::mem::take(&mut *lock(&name.waiting))
            .into_iter()
            .filter(|w| !w.to.is_closed());
        for call in join(waiting, self.case_sensitive) {
            let answer = self.changer.change(table, &call.rows).await;
            // The joined columns can conflict, or be too many, where each request alone is not.
            let split = call.requests.len() > 1 && matches!(answer, Err(Refusal::Conflict(_)));
            for (rows, waiters) in call.requests {
                let answer = if split {
                    self.changer.change(table, &rows).await
                } else {
                    answer.clone()
                };
                for to in waiters {
                    // A task that was dropped meanwhile needs no answer.
                    let _ = to.send(answer.clone());
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl<C: Changer> Changer for Combiner<C> {
    async fn change(&self, table: &Target, rows: &StructType) -> Answer {
        let seat = Seat::take(&self.names, table);
        loop {
            let (to, answer) = oneshot::channel();
            lock(&seat.name.waiting).push(Waiter {
                rows: rows.clone(),
                to,
            });
            let turn = pin!(seat.name.turn.lock());
            let (_turn, mut answer) = match select(answer, turn).await {
                Either::Left((Ok(answer), _)) => return answer,
                // The request that made the call was dropped: ask again.
                Either::Left((Err(_), _)) => continue,
                Either::Right(turn) => turn,
            };
            // The request may have been taken before it was this one's turn.
            match answer.try_recv() {
                Ok(answer) => return answer,
                Err(oneshot::error::TryRecvError::Closed) => continue,
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
            self.serve(table, &seat.name).await;
            if let Ok(answer) = answer.try_recv() {
                return answer;
            }
        }
    }
}

/// Keeps a table name's entry while a request uses it, also when the request is dropped.
struct Seat<'a> {
    names: &'a Mutex<HashMap<Target, Seats>>,
    table: &'a Target,
    name: Arc<Name>,
}

impl<'a> Seat<'a> {
    fn take(names: &'a Mutex<HashMap<Target, Seats>>, table: &'a Target) -> Self {
        let mut map = lock(names);
        let seats = map.entry(table.clone()).or_default();
        seats.taken += 1;
        let name = Arc::clone(&seats.name);
        drop(map);
        Self { names, table, name }
    }
}

impl Drop for Seat<'_> {
    fn drop(&mut self) {
        let mut map = lock(self.names);
        if let Some(seats) = map.get_mut(self.table) {
            seats.taken -= 1;
            if seats.taken == 0 {
                map.remove(self.table);
            }
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while a lock is held, and each change under it is complete.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One call to the catalog.
struct Call {
    /// The columns of all its requests.
    rows: StructType,
    /// The requests by their type.
    requests: Vec<(StructType, Vec<oneshot::Sender<Answer>>)>,
}

/// Joins the requests into as few calls as possible, in the order of their arrival.
fn join(waiting: impl Iterator<Item = Waiter>, case_sensitive: bool) -> Vec<Call> {
    let mut calls: Vec<Call> = Vec::new();
    'next: for Waiter { rows, to } in waiting {
        for call in &mut calls {
            if let Some((_, waiters)) = call.requests.iter_mut().find(|(r, _)| *r == rows) {
                waiters.push(to);
                continue 'next;
            }
            if let Some(joined) = union(&call.rows, &rows, case_sensitive) {
                call.rows = joined;
                call.requests.push((rows, vec![to]));
                continue 'next;
            }
        }
        calls.push(Call {
            rows: rows.clone(),
            requests: vec![(rows, vec![to])],
        });
    }
    calls
}

/// The columns of `a`, then those that only `b` has. `None` when a column's types differ in more
/// than the fields of a struct: which one wins is for the comparison with the table to decide.
fn union(a: &StructType, b: &StructType, case_sensitive: bool) -> Option<StructType> {
    let same =
        |x: &str, y: &str| x == y || (!case_sensitive && x.to_lowercase() == y.to_lowercase());
    let mut fields = a.fields().to_vec();
    for new in b.fields() {
        // Only among the columns of `a`: two new columns with one name stay a conflict.
        let mut found = a.fields().iter().enumerate();
        let Some((at, _)) = found.find(|(_, f)| same(f.name(), new.name())) else {
            fields.push(new.clone());
            continue;
        };
        let old = fields.get_mut(at)?;
        let data_type = match (old.data_type(), new.data_type()) {
            (x, y) if x == y => x.clone(),
            (DataType::Struct(x), DataType::Struct(y)) => union(x, y, case_sensitive)?.into(),
            _ => return None,
        };
        let nullable = old.nullable() || new.nullable();
        *old =
            StructField::new(old.name(), data_type, nullable).with_metadata(old.metadata().clone());
    }
    Some(StructType::new(fields))
}

/// Carries a request to the coordinator's half of the sink and its reply back.
#[async_trait::async_trait]
pub(crate) trait Channel: Send + Sync {
    async fn ask(&self, request: Vec<u8>) -> Result<Vec<u8>, KrishivError>;
}

/// A task's way to change a table: through the coordinator, or directly when that gives no
/// success within `wait`. A refusal is not taken over either: asking directly gives the task the
/// error itself.
pub(crate) struct Remote<H, C> {
    pub(crate) channel: H,
    pub(crate) direct: C,
    pub(crate) wait: Duration,
}

#[async_trait::async_trait]
impl<H: Channel, C: Changer> Changer for Remote<H, C> {
    async fn change(&self, table: &Target, rows: &StructType) -> Answer {
        if let Ok(request) = Request::encode(table, rows) {
            let reply = tokio::time::timeout(self.wait, self.channel.ask(request)).await;
            if let Ok(Ok(reply)) = reply
                && Reply::changed(&reply)
            {
                return Ok(());
            }
        }
        self.direct.change(table, rows).await
    }
}

/// The coordinator's answer to a task's request.
///
/// # Errors
/// The request cannot be read.
pub(crate) async fn answer(by: &impl Changer, request: &[u8]) -> Result<Vec<u8>, KrishivError> {
    let (table, rows) = Request::decode(request)?;
    let changed = by.change(&table, &rows).await.is_ok();
    serde_json::to_vec(&Reply {
        version: VERSION,
        changed,
    })
    .map_err(|e| unreadable(&e.to_string()))
}

#[derive(Serialize, Deserialize)]
struct Request {
    version: u32,
    namespace: Vec<String>,
    table: String,
    /// The rows' type as Spark's JSON.
    rows: String,
}

impl Request {
    fn encode(table: &Target, rows: &StructType) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(&Self {
            version: VERSION,
            namespace: table.namespace.clone(),
            table: table.table.clone(),
            rows: DataType::from(rows.clone()).json(),
        })
    }

    fn decode(bytes: &[u8]) -> Result<(Target, StructType), KrishivError> {
        let request: Self =
            serde_json::from_slice(bytes).map_err(|e| unreadable(&e.to_string()))?;
        if request.version != VERSION {
            return Err(unreadable(&format!("version {}", request.version)));
        }
        let DataType::Struct(rows) = DataType::from_json(&request.rows)? else {
            return Err(unreadable("the rows' type is no struct"));
        };
        let table = Target {
            namespace: request.namespace,
            table: request.table,
        };
        Ok((table, rows))
    }
}

#[derive(Serialize, Deserialize)]
struct Reply {
    version: u32,
    changed: bool,
}

impl Reply {
    /// Whether `bytes` is a reply that says that the table was changed.
    fn changed(bytes: &[u8]) -> bool {
        serde_json::from_slice::<Self>(bytes).is_ok_and(|r| r.version == VERSION && r.changed)
    }
}

fn unreadable(why: &str) -> KrishivError {
    InternalError {
        message: format!("a table request of the dynamic sink cannot be read: {why}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
