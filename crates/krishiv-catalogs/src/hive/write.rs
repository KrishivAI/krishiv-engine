// SPDX-License-Identifier: Apache-2.0
//! The metastore's write calls (design `0.4-hms-glue.md` §4, IF-2 PR 3), on the same bounded connection as the reads
//! ([`HmsClient`]): `create_database`, `drop_database`, `create_table`, `drop_table`,
//! `alter_table_with_environment_context`, `lock`, `check_lock`, `unlock`, `heartbeat`, and `get_table` read as a
//! [`TValue`] so an alter sends back every field it did not change. Method names, argument ids and exception ids are
//! from `hive_metastore.thrift` at `rel/release-2.3.10`, `rel/release-3.1.3` and `rel/release-4.0.0`, identical for
//! these calls.
//!
//! A void call's reply holds no field 0: an empty reply is success here, never "no result". Each call is sent once;
//! nothing here retries.

use std::collections::BTreeMap;
use std::sync::Arc;

use thrift::protocol::{TFieldIdentifier, TOutputProtocol, TType};

use super::client::{HmsClient, HmsError, Reply, no_result, string_arg};
use super::types::read_fields;
use super::value::TValue;

type Result<T> = std::result::Result<T, HmsError>;

/// `LockType.EXCLUSIVE`.
pub const LOCK_EXCLUSIVE: i32 = 3;
/// `LockLevel.TABLE`.
pub const LOCK_LEVEL_TABLE: i32 = 2;
/// `DataOperationType.UNSET`, the default a Java client sends.
pub const OPERATION_UNSET: i32 = 5;

/// `LockState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockState {
    /// `ACQUIRED = 1`.
    Acquired,
    /// `WAITING = 2`: ask again with `check_lock`.
    Waiting,
    /// `ABORT = 3`.
    Abort,
    /// `NOT_ACQUIRED = 4`.
    NotAcquired,
    /// A value this client does not know.
    Other(i32),
}

impl LockState {
    fn from_i32(n: i32) -> Self {
        match n {
            1 => Self::Acquired,
            2 => Self::Waiting,
            3 => Self::Abort,
            4 => Self::NotAcquired,
            n => Self::Other(n),
        }
    }
}

/// `LockResponse`: 1 lockid, 2 state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockResponse {
    /// The lock's id.
    pub lock_id: i64,
    /// Its state.
    pub state: LockState,
}

/// A table-level exclusive lock request, as Iceberg's `MetastoreLock` sends it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLock {
    /// The database.
    pub database: String,
    /// The table.
    pub table: String,
    /// `LockRequest.user` (shown by `SHOW LOCKS`).
    pub user: String,
    /// `LockRequest.hostname`.
    pub hostname: String,
    /// `LockRequest.agentInfo`: `Iceberg-<uuid>` in Java; `Krishiv-<uuid>` here.
    pub agent_info: String,
}

impl TableLock {
    /// `LockRequest`: 1 component (one `LockComponent`: 1 type, 2 level, 3 dbname, 4 tablename, 6 operationType, 7
    /// isAcid / isTransactional, 8 isDynamicPartitionWrite, the optional fields with their IDL defaults, as Java's
    /// generated code sends them), 3 user, 4 hostname, 5 agentInfo.
    fn to_value(&self) -> TValue {
        let component = TValue::Struct(vec![
            (1, TValue::I32(LOCK_EXCLUSIVE)),
            (2, TValue::I32(LOCK_LEVEL_TABLE)),
            (3, TValue::string(&self.database)),
            (4, TValue::string(&self.table)),
            (6, TValue::I32(OPERATION_UNSET)),
            (7, TValue::Bool(false)),
            (8, TValue::Bool(false)),
        ]);
        TValue::Struct(vec![
            (1, TValue::List(TType::Struct, vec![component])),
            (3, TValue::string(&self.user)),
            (4, TValue::string(&self.hostname)),
            (5, TValue::string(&self.agent_info)),
        ])
    }
}

/// What a create call found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Created {
    /// Created.
    Created,
    /// It already existed (`AlreadyExistsException`).
    AlreadyExists,
}

/// What a drop call found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    /// Dropped.
    Dropped,
    /// It did not exist (`NoSuchObjectException`).
    Missing,
}

fn struct_arg(o: &mut dyn TOutputProtocol, id: i16, value: &TValue) -> thrift::Result<()> {
    o.write_field_begin(&TFieldIdentifier::new("arg", TType::Struct, id))?;
    value.write(o)?;
    o.write_field_end()
}

fn bool_arg(o: &mut dyn TOutputProtocol, id: i16, value: bool) -> thrift::Result<()> {
    o.write_field_begin(&TFieldIdentifier::new("arg", TType::Bool, id))?;
    o.write_bool(value)?;
    o.write_field_end()
}

fn void(reply: Reply<()>) -> Result<Option<(i16, String)>> {
    match reply {
        Reply::Success(()) | Reply::Nothing => Ok(None),
        Reply::Declared { id, message } => Ok(Some((id, message))),
    }
}

impl HmsClient {
    /// A void call: `None` on success, the declared exception's id and message otherwise.
    fn call_void(
        &mut self,
        method: &str,
        args: impl FnOnce(&mut dyn TOutputProtocol) -> thrift::Result<()>,
    ) -> Result<Option<(i16, String)>> {
        self.send(method, args)?;
        void(self.receive(method, |_, _| Ok(None::<()>))?)
    }

    /// `get_table(1: dbname, 2: tbl_name) -> Table` as a [`TValue`], every field kept; `None` when it does not exist.
    ///
    /// # Errors
    /// [`HmsError`].
    pub fn get_table_value(&mut self, db_name: &str, table_name: &str) -> Result<Option<TValue>> {
        self.send("get_table", |o| {
            string_arg(o, "dbname", 1, db_name)?;
            string_arg(o, "tbl_name", 2, table_name)
        })?;
        let budget = Arc::clone(&self.budget);
        let depth = self.max_depth;
        let reply = self.receive("get_table", |p, t| {
            (t == TType::Struct)
                .then(|| TValue::read(p, t, &budget, depth))
                .transpose()
        })?;
        match reply {
            Reply::Success(table) => Ok(Some(table)),
            // throws (1: MetaException o1, 2: NoSuchObjectException o2)
            Reply::Declared { id: 2, .. } => Ok(None),
            Reply::Declared { message, .. } => Err(HmsError::Meta(message)),
            Reply::Nothing => Err(no_result("get_table")),
        }
    }

    /// `create_database(1: Database)`.
    ///
    /// # Errors
    /// [`HmsError`]; `InvalidObjectException` is [`HmsError::Refused`].
    pub fn create_database(&mut self, database: &TValue) -> Result<Created> {
        // throws (1: AlreadyExistsException, 2: InvalidObjectException, 3: MetaException)
        match self.call_void("create_database", |o| struct_arg(o, 1, database))? {
            None => Ok(Created::Created),
            Some((1, _)) => Ok(Created::AlreadyExists),
            Some((3, message)) => Err(HmsError::Meta(message)),
            Some((_, message)) => Err(HmsError::Refused(message)),
        }
    }

    /// `drop_database(1: name, 2: deleteData, 3: cascade)`.
    ///
    /// # Errors
    /// [`HmsError`]; a database that is not empty (without `cascade`) is [`HmsError::Refused`]
    /// (`InvalidOperationException`).
    pub fn drop_database(
        &mut self,
        name: &str,
        delete_data: bool,
        cascade: bool,
    ) -> Result<Dropped> {
        // throws (1: NoSuchObjectException, 2: InvalidOperationException, 3: MetaException)
        let reply = self.call_void("drop_database", |o| {
            string_arg(o, "name", 1, name)?;
            bool_arg(o, 2, delete_data)?;
            bool_arg(o, 3, cascade)
        })?;
        match reply {
            None => Ok(Dropped::Dropped),
            Some((1, _)) => Ok(Dropped::Missing),
            Some((3, message)) => Err(HmsError::Meta(message)),
            Some((_, message)) => Err(HmsError::Refused(message)),
        }
    }

    /// `create_table(1: Table)`.
    ///
    /// # Errors
    /// [`HmsError`]; `InvalidObjectException` or a missing database (`NoSuchObjectException`) is
    /// [`HmsError::Refused`].
    pub fn create_table(&mut self, table: &TValue) -> Result<Created> {
        // throws (1: AlreadyExistsException, 2: InvalidObjectException, 3: MetaException, 4: NoSuchObjectException)
        match self.call_void("create_table", |o| struct_arg(o, 1, table))? {
            None => Ok(Created::Created),
            Some((1, _)) => Ok(Created::AlreadyExists),
            Some((3, message)) => Err(HmsError::Meta(message)),
            Some((_, message)) => Err(HmsError::Refused(message)),
        }
    }

    /// `drop_table(1: dbname, 2: name, 3: deleteData)`.
    ///
    /// # Errors
    /// [`HmsError`].
    pub fn drop_table(&mut self, db_name: &str, name: &str, delete_data: bool) -> Result<Dropped> {
        // throws (1: NoSuchObjectException o1, 2: MetaException o3)
        let reply = self.call_void("drop_table", |o| {
            string_arg(o, "dbname", 1, db_name)?;
            string_arg(o, "name", 2, name)?;
            bool_arg(o, 3, delete_data)
        })?;
        match reply {
            None => Ok(Dropped::Dropped),
            Some((1, _)) => Ok(Dropped::Missing),
            Some((_, message)) => Err(HmsError::Meta(message)),
        }
    }

    /// `alter_table_with_environment_context(1: dbname, 2: tbl_name, 3: new_tbl, 4: environment_context)`, the
    /// context's `properties` (field 1) being `environment`.
    ///
    /// # Errors
    /// [`HmsError`]: `InvalidOperationException` is [`HmsError::Refused`] (on Hive 4 with
    /// `expected_parameter_key` it is how a moved pointer is refused), `MetaException` [`HmsError::Meta`].
    pub fn alter_table_with_environment_context(
        &mut self,
        db_name: &str,
        table_name: &str,
        table: &TValue,
        environment: &BTreeMap<String, String>,
    ) -> Result<()> {
        let context = TValue::Struct(vec![(1, TValue::string_map(environment))]);
        // throws (1: InvalidOperationException o1, 2: MetaException o2)
        let reply = self.call_void("alter_table_with_environment_context", |o| {
            string_arg(o, "dbname", 1, db_name)?;
            string_arg(o, "tbl_name", 2, table_name)?;
            struct_arg(o, 3, table)?;
            struct_arg(o, 4, &context)
        })?;
        match reply {
            None => Ok(()),
            Some((1, message)) => Err(HmsError::Refused(message)),
            Some((_, message)) => Err(HmsError::Meta(message)),
        }
    }

    /// `lock(1: LockRequest) -> LockResponse`.
    ///
    /// # Errors
    /// [`HmsError`]; `NoSuchTxnException` / `TxnAbortedException` are [`HmsError::Refused`].
    pub fn lock(&mut self, request: &TableLock) -> Result<LockResponse> {
        let value = request.to_value();
        self.send("lock", |o| struct_arg(o, 1, &value))?;
        self.lock_response("lock")
    }

    /// `check_lock(1: CheckLockRequest { 1: lockid }) -> LockResponse`.
    ///
    /// # Errors
    /// [`HmsError`]; an unknown or aborted lock is [`HmsError::Refused`].
    pub fn check_lock(&mut self, lock_id: i64) -> Result<LockResponse> {
        let request = TValue::Struct(vec![(1, TValue::I64(lock_id))]);
        self.send("check_lock", |o| struct_arg(o, 1, &request))?;
        self.lock_response("check_lock")
    }

    /// `unlock(1: UnlockRequest { 1: lockid })`.
    ///
    /// # Errors
    /// [`HmsError`]; `NoSuchLockException` / `TxnOpenException` are [`HmsError::Refused`].
    pub fn unlock(&mut self, lock_id: i64) -> Result<()> {
        let request = TValue::Struct(vec![(1, TValue::I64(lock_id))]);
        match self.call_void("unlock", |o| struct_arg(o, 1, &request))? {
            None => Ok(()),
            Some((_, message)) => Err(HmsError::Refused(message)),
        }
    }

    /// `heartbeat(1: HeartbeatRequest { 1: lockid })`.
    ///
    /// # Errors
    /// [`HmsError`]; a lock the metastore no longer holds is [`HmsError::Refused`].
    pub fn heartbeat(&mut self, lock_id: i64) -> Result<()> {
        let request = TValue::Struct(vec![(1, TValue::I64(lock_id))]);
        match self.call_void("heartbeat", |o| struct_arg(o, 1, &request))? {
            None => Ok(()),
            Some((_, message)) => Err(HmsError::Refused(message)),
        }
    }

    fn lock_response(&mut self, method: &str) -> Result<LockResponse> {
        let reply = self.receive(method, |p, t| {
            if t != TType::Struct {
                return Ok(None);
            }
            let (mut id, mut state) = (None, None);
            read_fields(p, |p, field, t| {
                match (field, t) {
                    (1, TType::I64) => id = Some(p.read_i64()?),
                    (2, TType::I32) => state = Some(LockState::from_i32(p.read_i32()?)),
                    _ => return Ok(false),
                }
                Ok(true)
            })?;
            Ok(id
                .zip(state)
                .map(|(lock_id, state)| LockResponse { lock_id, state }))
        })?;
        match reply {
            Reply::Success(r) => Ok(r),
            Reply::Declared { message, .. } => Err(HmsError::Refused(message)),
            Reply::Nothing => Err(no_result(method)),
        }
    }
}

/// A `Database` (1 name, 2 description, 3 locationUri, 4 parameters, 6 ownerName, 7 ownerType = USER) as Iceberg's
/// `HiveCatalog.convertToDatabase` builds it.
#[must_use]
pub fn database_value(
    name: &str,
    location: Option<&str>,
    description: Option<&str>,
    parameters: &BTreeMap<String, String>,
    owner: &str,
) -> TValue {
    let mut fields = vec![(1, TValue::string(name))];
    if let Some(d) = description {
        fields.push((2, TValue::string(d)));
    }
    if let Some(l) = location {
        fields.push((3, TValue::string(l)));
    }
    fields.push((4, TValue::string_map(parameters)));
    fields.push((6, TValue::string(owner)));
    // PrincipalType.USER
    fields.push((7, TValue::I32(1)));
    TValue::Struct(fields)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::client::HmsConfig;
    use super::super::fake_metastore::{FakeMetastore, State, iceberg_table};
    use super::*;

    fn client(fake: &FakeMetastore) -> HmsClient {
        let mut config = HmsConfig::new(fake.address.clone());
        config.request_timeout = Duration::from_secs(5);
        HmsClient::connect(&config).unwrap()
    }

    #[test]
    fn databases_and_tables_are_created_and_dropped() {
        let fake = FakeMetastore::start(State::default());
        let mut c = client(&fake);
        let db = database_value(
            "db",
            Some("file:/w/db.db"),
            Some("the db"),
            &BTreeMap::from([("k".to_owned(), "v".to_owned())]),
            "etl",
        );
        assert_eq!(c.create_database(&db).unwrap(), Created::Created);
        assert_eq!(c.create_database(&db).unwrap(), Created::AlreadyExists);
        assert_eq!(c.get_all_databases().unwrap(), ["db"]);
        let stored = fake.state().databases["db"].clone();
        assert_eq!(stored.field(6).and_then(TValue::as_str), Some("etl"));
        assert_eq!(stored.field(7), Some(&TValue::I32(1)));
        let t = iceberg_table("db", "t", "file:/w/m.json", "file:/w");
        assert_eq!(c.create_table(&t).unwrap(), Created::Created);
        assert_eq!(c.create_table(&t).unwrap(), Created::AlreadyExists);
        // A table read as a value comes back exactly as it was stored.
        assert_eq!(c.get_table_value("db", "t").unwrap(), Some(t.clone()));
        assert_eq!(c.get_table_value("db", "nope").unwrap(), None);
        // A database that is not empty is refused without cascade.
        assert!(matches!(
            c.drop_database("db", false, false),
            Err(HmsError::Refused(_))
        ));
        assert_eq!(c.drop_table("db", "t", false).unwrap(), Dropped::Dropped);
        assert_eq!(c.drop_table("db", "t", false).unwrap(), Dropped::Missing);
        assert_eq!(
            c.drop_database("db", false, true).unwrap(),
            Dropped::Dropped
        );
        assert_eq!(
            c.drop_database("db", false, true).unwrap(),
            Dropped::Missing
        );
        // A table in a missing database.
        assert!(matches!(c.create_table(&t), Err(HmsError::Refused(_))));
    }

    #[test]
    fn a_lock_is_taken_checked_kept_and_released() {
        let fake = FakeMetastore::start(State {
            lock_waits: 1,
            ..State::default()
        });
        let mut c = client(&fake);
        let request = TableLock {
            database: "db".to_owned(),
            table: "t".to_owned(),
            user: "etl".to_owned(),
            hostname: "h".to_owned(),
            agent_info: "Krishiv-1".to_owned(),
        };
        let first = c.lock(&request).unwrap();
        assert_eq!(first.state, LockState::Waiting);
        let checked = c.check_lock(first.lock_id).unwrap();
        assert_eq!(
            checked,
            LockResponse {
                lock_id: first.lock_id,
                state: LockState::Acquired
            }
        );
        c.heartbeat(first.lock_id).unwrap();
        c.unlock(first.lock_id).unwrap();
        assert!(matches!(
            c.check_lock(first.lock_id),
            Err(HmsError::Refused(_))
        ));
        fake.state().heartbeat_refused = true;
        assert!(matches!(
            c.heartbeat(first.lock_id),
            Err(HmsError::Refused(_))
        ));
        assert_eq!(LockState::from_i32(3), LockState::Abort);
        assert_eq!(LockState::from_i32(4), LockState::NotAcquired);
        assert_eq!(LockState::from_i32(9), LockState::Other(9));
    }

    #[test]
    fn an_alter_sends_the_environment_and_names_its_refusals() {
        let fake = FakeMetastore::start(State {
            hive4: true,
            ..State::default()
        });
        let mut c = client(&fake);
        let t = iceberg_table("db", "t", "file:/w/a.json", "file:/w");
        fake.state()
            .tables
            .insert(("db".to_owned(), "t".to_owned()), t.clone());
        let env = BTreeMap::from([
            (
                "expected_parameter_key".to_owned(),
                "metadata_location".to_owned(),
            ),
            (
                "expected_parameter_value".to_owned(),
                "file:/w/other.json".to_owned(),
            ),
        ]);
        let Err(HmsError::Refused(m)) = c.alter_table_with_environment_context("db", "t", &t, &env)
        else {
            panic!()
        };
        assert!(m.contains("The table has been modified"), "{m}");
        fake.state()
            .alter_faults
            .push_back(super::super::fake_metastore::AlterFault::Meta(
                "no".to_owned(),
            ));
        assert_eq!(
            c.alter_table_with_environment_context("db", "t", &t, &BTreeMap::new()),
            Err(HmsError::Meta("no".to_owned()))
        );
        c.alter_table_with_environment_context("db", "t", &t, &BTreeMap::new())
            .unwrap();
    }
}
