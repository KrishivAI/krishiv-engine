// SPDX-License-Identifier: Apache-2.0
//! A stateful fake metastore over real Thrift binary (tests only): it reads each call's arguments as a
//! [`TValue`], keeps databases and tables, applies creates, drops and alters (honouring Hive 4's
//! `expected_parameter_key`/`expected_parameter_value` when asked to), grants table locks after a scripted number of
//! `WAITING` answers, and can lose an answer (apply, then close the connection) or refuse a call. Every connection is
//! served on a thread of its own, so a client's pool can open several.

use std::collections::{BTreeMap, VecDeque};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use thrift::protocol::{
    TBinaryInputProtocol, TBinaryOutputProtocol, TInputProtocol, TMessageIdentifier, TMessageType,
    TOutputProtocol, TStructIdentifier, TType,
};
use thrift::transport::{TBufferedReadTransport, TBufferedWriteTransport, TIoChannel, TTcpChannel};

use super::limits::Budget;
use super::value::{TValue, write_fields};

/// What the next `alter_table_with_environment_context` does.
#[derive(Debug, Clone)]
pub(crate) enum AlterFault {
    /// Applied, and the connection closes without an answer.
    LoseAfterApply,
    /// Not applied; the connection closes without an answer.
    LoseBeforeApply,
    /// Not applied; `MetaException` with this message.
    Meta(String),
}

/// The metastore's state, open to the test.
#[derive(Debug, Default)]
pub(crate) struct State {
    /// Databases by name.
    pub(crate) databases: BTreeMap<String, TValue>,
    /// Tables by (database, table).
    pub(crate) tables: BTreeMap<(String, String), TValue>,
    /// Partitions by (database, table): each one's name (`k=a`) and its `Partition`.
    pub(crate) partitions: BTreeMap<(String, String), Vec<(String, TValue)>>,
    /// Check `expected_parameter_*` as Hive 4 does.
    pub(crate) hive4: bool,
    /// Every call's method name, in order.
    pub(crate) calls: Vec<String>,
    /// Every alter's environment context.
    pub(crate) environments: Vec<BTreeMap<String, String>>,
    /// Every lock request.
    pub(crate) lock_requests: Vec<TValue>,
    /// How many `WAITING` answers a lock gets before it is granted (`usize::MAX`: never).
    pub(crate) lock_waits: usize,
    /// `lock` fails with this application error (a metastore without lock tables answers
    /// "Internal error processing lock").
    pub(crate) lock_error: Option<String>,
    /// `heartbeat` refuses (`NoSuchLockException`).
    pub(crate) heartbeat_refused: bool,
    /// The locks held, by id.
    pub(crate) held: BTreeMap<i64, usize>,
    /// Locks released.
    pub(crate) unlocked: Vec<i64>,
    pub(crate) next_lock: i64,
    /// What the next alters do (empty: answer normally).
    pub(crate) alter_faults: VecDeque<AlterFault>,
    /// The next `create_table` is applied, other writers commit these `metadata_location`s on top of it in order, and
    /// the connection closes without an answer. Empty: a normal create.
    pub(crate) lose_create_after_commit: Vec<String>,
    /// The next `create_table` is applied and answered "already exists" (a retry inside the metastore), and from then
    /// on [`Self::blind`] is set.
    pub(crate) create_exists_then_blind: bool,
    /// Every `get_table` closes the connection without an answer.
    pub(crate) blind: bool,
    /// Answers for the next `get_table` calls in place of the stored table (a stale read, to race a
    /// writer: the store moves on while the client holds what it read).
    pub(crate) get_table_answers: VecDeque<TValue>,
}

/// A running fake metastore.
pub(crate) struct FakeMetastore {
    /// `127.0.0.1:port`.
    pub(crate) address: String,
    /// Its state.
    pub(crate) state: Arc<Mutex<State>>,
}

impl FakeMetastore {
    /// Starts one, serving connections until the process ends.
    pub(crate) fn start(state: State) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let state = Arc::new(Mutex::new(state));
        let shared = Arc::clone(&state);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let state = Arc::clone(&shared);
                thread::spawn(move || serve(stream, &state));
            }
        });
        Self { address, state }
    }

    /// The state, locked.
    pub(crate) fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// An Iceberg table as a metastore holds it: name, database, owner, `EXTERNAL_TABLE`, parameters
/// `table_type=ICEBERG` and `metadata_location`, and a storage descriptor at `location`.
pub(crate) fn iceberg_table(
    db: &str,
    name: &str,
    metadata_location: &str,
    location: &str,
) -> TValue {
    let params = BTreeMap::from([
        ("EXTERNAL".to_owned(), "TRUE".to_owned()),
        ("table_type".to_owned(), "ICEBERG".to_owned()),
        ("metadata_location".to_owned(), metadata_location.to_owned()),
        ("transient_lastDdlTime".to_owned(), "1796871866".to_owned()),
    ]);
    TValue::Struct(vec![
        (1, TValue::string(name)),
        (2, TValue::string(db)),
        (3, TValue::string("spark")),
        (4, TValue::I32(1_796_871_866)),
        (5, TValue::I32(1_796_871_866)),
        (6, TValue::I32(i32::MAX)),
        (
            7,
            TValue::Struct(vec![
                (1, TValue::List(TType::Struct, Vec::new())),
                (2, TValue::string(location)),
            ]),
        ),
        (8, TValue::List(TType::Struct, Vec::new())),
        (9, TValue::string_map(&params)),
        (12, TValue::string("EXTERNAL_TABLE")),
        // Fields a typed reader would drop: they must come back from an alter.
        (17, TValue::string("hive")),
        (18, TValue::I32(1)),
        (19, TValue::I64(-1)),
    ])
}

enum Answer {
    /// The result struct's fields.
    Reply(Vec<(i16, TValue)>),
    /// Close without answering.
    Close,
    /// A `TApplicationException` (an undeclared server failure).
    Application(String),
}

fn exception(id: i16, message: &str) -> Answer {
    Answer::Reply(vec![(
        id,
        TValue::Struct(vec![(1, TValue::string(message))]),
    )])
}

fn ok() -> Answer {
    Answer::Reply(Vec::new())
}

fn str_arg(args: &TValue, id: i16) -> String {
    args.field(id)
        .and_then(TValue::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn lock_response(id: i64, state: i32) -> Answer {
    Answer::Reply(vec![(
        0,
        TValue::Struct(vec![(1, TValue::I64(id)), (2, TValue::I32(state))]),
    )])
}

fn handle(method: &str, args: &TValue, s: &mut State) -> Answer {
    s.calls.push(method.to_owned());
    match method {
        "get_all_databases" => Answer::Reply(vec![(
            0,
            TValue::List(
                TType::String,
                s.databases.keys().map(|k| TValue::string(k)).collect(),
            ),
        )]),
        "get_partition_names" => {
            let key = (str_arg(args, 1), str_arg(args, 2));
            let names = s.partitions.get(&key).into_iter().flatten();
            let names = names.map(|(name, _)| TValue::string(name)).collect();
            Answer::Reply(vec![(0, TValue::List(TType::String, names))])
        }
        "get_partitions_by_names" => {
            let key = (str_arg(args, 1), str_arg(args, 2));
            let wanted: Vec<&str> = match args.field(3) {
                Some(TValue::List(_, names)) => names.iter().filter_map(TValue::as_str).collect(),
                _ => Vec::new(),
            };
            let found = s.partitions.get(&key).into_iter().flatten();
            let found = found.filter(|(name, _)| wanted.contains(&name.as_str()));
            let found = found.map(|(_, p)| p.clone()).collect();
            Answer::Reply(vec![(0, TValue::List(TType::Struct, found))])
        }
        "get_table" if s.blind => Answer::Close,
        "get_table" => {
            if let Some(stale) = s.get_table_answers.pop_front() {
                return Answer::Reply(vec![(0, stale)]);
            }
            let key = (str_arg(args, 1), str_arg(args, 2));
            match s.tables.get(&key) {
                Some(t) => Answer::Reply(vec![(0, t.clone())]),
                None => exception(2, "no such table"),
            }
        }
        "get_database" => match s.databases.get(&str_arg(args, 1)) {
            Some(db) => Answer::Reply(vec![(0, db.clone())]),
            None => exception(1, "no such database"),
        },
        "get_all_tables" => {
            let db = str_arg(args, 1);
            let names = s
                .tables
                .keys()
                .filter(|(d, _)| *d == db)
                .map(|(_, t)| TValue::string(t))
                .collect();
            Answer::Reply(vec![(0, TValue::List(TType::String, names))])
        }
        "create_database" => {
            let db = args.field(1).cloned().unwrap_or(TValue::Struct(Vec::new()));
            let name = str_arg(&db, 1);
            if s.databases.contains_key(&name) {
                return exception(1, &format!("Database {name} already exists"));
            }
            s.databases.insert(name, db);
            ok()
        }
        "drop_database" => {
            let name = str_arg(args, 1);
            let cascade = matches!(args.field(3), Some(TValue::Bool(true)));
            if !s.databases.contains_key(&name) {
                return exception(1, "no such database");
            }
            if !cascade && s.tables.keys().any(|(d, _)| *d == name) {
                return exception(2, &format!("Database {name} is not empty"));
            }
            s.tables.retain(|(d, _), _| *d != name);
            s.databases.remove(&name);
            ok()
        }
        "create_table" => {
            let t = args.field(1).cloned().unwrap_or(TValue::Struct(Vec::new()));
            let key = (str_arg(&t, 2), str_arg(&t, 1));
            if !s.databases.contains_key(&key.0) {
                return exception(4, "no such database");
            }
            if s.tables.contains_key(&key) {
                return exception(1, "Table already exists");
            }
            if std::mem::take(&mut s.create_exists_then_blind) {
                s.tables.insert(key, t);
                s.blind = true;
                return exception(1, "Table already exists");
            }
            let newer = std::mem::take(&mut s.lose_create_after_commit);
            if newer.is_empty() {
                s.tables.insert(key, t);
                return ok();
            }
            let mut t = t;
            let mut params = t
                .field(9)
                .and_then(TValue::as_string_map)
                .unwrap_or_default();
            for newer in newer {
                if let Some(first) = params.insert("metadata_location".to_owned(), newer) {
                    params.insert("previous_metadata_location".to_owned(), first);
                }
            }
            t.set_field(9, TValue::string_map(&params));
            s.tables.insert(key, t);
            Answer::Close
        }
        "drop_table" => {
            let key = (str_arg(args, 1), str_arg(args, 2));
            if s.tables.remove(&key).is_none() {
                return exception(1, "no such table");
            }
            ok()
        }
        "alter_table_with_environment_context" => {
            let key = (str_arg(args, 1), str_arg(args, 2));
            let env = args
                .field(4)
                .and_then(|e| e.field(1))
                .and_then(TValue::as_string_map)
                .unwrap_or_default();
            s.environments.push(env.clone());
            let fault = s.alter_faults.pop_front();
            if matches!(fault, Some(AlterFault::LoseBeforeApply)) {
                return Answer::Close;
            }
            if let Some(AlterFault::Meta(m)) = fault {
                return exception(2, &m);
            }
            let Some(current) = s.tables.get(&key) else {
                return exception(1, "table does not exist");
            };
            if s.hive4
                && let (Some(k), Some(v)) = (
                    env.get("expected_parameter_key"),
                    env.get("expected_parameter_value"),
                )
            {
                let now = current
                    .field(9)
                    .and_then(TValue::as_string_map)
                    .and_then(|p| p.get(k).cloned());
                if now.as_deref() != Some(v.as_str()) {
                    return exception(
                        1,
                        &format!(
                            "The table has been modified. The parameter value for key '{k}' is \
                             '{}'. The expected was value was '{v}'",
                            now.unwrap_or_default()
                        ),
                    );
                }
            }
            let new = args.field(3).cloned().unwrap_or(TValue::Struct(Vec::new()));
            let new_key = (str_arg(&new, 2), str_arg(&new, 1));
            if new_key != key {
                if s.tables.contains_key(&new_key) {
                    // `HiveAlterHandler`'s words for a rename onto a table that is there.
                    let (db, table) = &new_key;
                    return exception(1, &format!("new table {db}.{table} already exists"));
                }
                s.tables.remove(&key);
            }
            s.tables.insert(new_key, new);
            if matches!(fault, Some(AlterFault::LoseAfterApply)) {
                return Answer::Close;
            }
            ok()
        }
        "lock" => {
            s.lock_requests
                .push(args.field(1).cloned().unwrap_or(TValue::Struct(Vec::new())));
            if let Some(m) = s.lock_error.clone() {
                return Answer::Application(m);
            }
            s.next_lock += 1;
            let id = s.next_lock;
            s.held.insert(id, 0);
            lock_response(id, if s.lock_waits == 0 { 1 } else { 2 })
        }
        "check_lock" => {
            let id = match args.field(1).and_then(|r| r.field(1)) {
                Some(TValue::I64(id)) => *id,
                _ => -1,
            };
            let waits = s.lock_waits;
            let Some(n) = s.held.get_mut(&id) else {
                return exception(3, "no such lock");
            };
            *n += 1;
            lock_response(id, if *n >= waits { 1 } else { 2 })
        }
        "unlock" => {
            if let Some(TValue::I64(id)) = args.field(1).and_then(|r| r.field(1)) {
                s.held.remove(id);
                s.unlocked.push(*id);
            }
            ok()
        }
        "heartbeat" => {
            if s.heartbeat_refused {
                exception(1, "no such lock")
            } else {
                ok()
            }
        }
        _ => Answer::Close,
    }
}

fn serve(stream: std::net::TcpStream, state: &Mutex<State>) {
    let channel = TTcpChannel::with_stream(stream);
    let Ok((read, write)) = channel.split() else {
        return;
    };
    let mut input = TBinaryInputProtocol::new(TBufferedReadTransport::new(read), true);
    let mut output = TBinaryOutputProtocol::new(TBufferedWriteTransport::new(write), true);
    let budget = Budget::new(std::time::Duration::from_secs(3600), usize::MAX, usize::MAX);
    loop {
        budget.begin();
        let Ok(head) = input.read_message_begin() else {
            return;
        };
        let Ok(args) = TValue::read(&mut input, TType::Struct, &budget, 64) else {
            return;
        };
        if input.read_message_end().is_err() {
            return;
        }
        let answer = handle(
            &head.name,
            &args,
            &mut state.lock().unwrap_or_else(PoisonError::into_inner),
        );
        let fields = match answer {
            Answer::Reply(fields) => fields,
            Answer::Close => return,
            Answer::Application(message) => {
                let e = thrift::ApplicationError::new(
                    thrift::ApplicationErrorKind::InternalError,
                    message,
                );
                let written = (|| -> thrift::Result<()> {
                    output.write_message_begin(&TMessageIdentifier::new(
                        &head.name,
                        TMessageType::Exception,
                        head.sequence_number,
                    ))?;
                    thrift::Error::write_application_error_to_out_protocol(&e, &mut output)?;
                    output.write_message_end()?;
                    output.flush()
                })();
                if written.is_err() {
                    return;
                }
                continue;
            }
        };
        let written = (|| -> thrift::Result<()> {
            output.write_message_begin(&TMessageIdentifier::new(
                &head.name,
                TMessageType::Reply,
                head.sequence_number,
            ))?;
            output.write_struct_begin(&TStructIdentifier::new("result"))?;
            write_fields(&mut output, &fields)?;
            output.write_field_stop()?;
            output.write_struct_end()?;
            output.write_message_end()?;
            output.flush()
        })();
        if written.is_err() {
            return;
        }
    }
}
