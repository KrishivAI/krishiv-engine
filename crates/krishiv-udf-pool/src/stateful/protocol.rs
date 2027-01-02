// SPDX-License-Identifier: Apache-2.0
//! The state requests of PySpark's `StatefulProcessorApiClient`, answered from a [`KeyedStateServer`]: one request
//! message in, one response message out. Reading and writing the socket is the caller's work.
//!
//! The answers are those of Spark 4.2.0's `TransformWithStateInPySparkStateServer`: status 0, 1 for a wrong use of a
//! name, 2 for "nothing there". A request that fails for a reason of the user's code (a value that does not fit its
//! schema, a timer in the wrong time mode) is answered with status 1 and the error's text, which PySpark raises in
//! that code ([`StateProtocol::respond`]). Any other error ends the attempt: a breach of the protocol, and a state,
//! memory or cancellation error, which a handler that catches everything must not hide. The worker is not trusted:
//! its key must be one of the call's keys, and everything it opens is dropped with the key or the call.
//!
//! Differences from Spark, none of which its client can see: a list sent as Arrow batches (`fetchWithArrow`) is
//! refused, since the 4.2 client never sends one, and the text of "no such map key" does not show the key.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::Schema;
use bytes::Bytes;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivUnsupportedFeature,
    StatefulProcessorIncorrectTimeModeToAssignTtl, StatefulProcessorTtlDurationMustBePositive,
};
use krishiv_exec::rows::row_value::encode_row;
use krishiv_stream::stateful::{
    IteratorId, KeyedStateServer, StatePage, VariableDefinition, VariableId, VariableKind,
};
use krishiv_types::{DataType, StructType};
use prost::Message;

use super::convert::RowCodec;
use super::pickle;
use super::wire;

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// Parses a schema in Spark's DDL (`"id LONG, name STRING"`). The SQL parser belongs to the session.
pub type SchemaParser = Arc<dyn Fn(&str) -> Result<StructType> + Send + Sync>;

/// The protocol version of Spark 4.0 and later.
const VERSION: i32 = 0;
/// "Nothing there": PySpark's client turns it into `False` or the end of an iterator.
const NOTHING: i32 = 2;
/// Expired timers in one answer.
const PAGE_TIMERS: usize = 1_000;
/// Iterators one key may have, ended ones included. Beyond it the ended ones are forgotten.
const MAX_ITERATORS: usize = 10_000;
/// The longest iterator id a worker may use. PySpark sends UUIDs.
const MAX_ITERATOR_ID: usize = 256;
/// The longest name of a state variable, in bytes.
const MAX_VARIABLE_NAME: usize = 4_096;
/// The most state variables of one operator.
const MAX_VARIABLES: usize = 1_024;

fn misuse(what: impl std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("the Python worker sent a wrong state request: {what}"),
    }
    .into()
}

/// The ids are kept as keys, so their length is bounded as well as their number.
fn check_iterator(id: &str) -> Result<()> {
    if id.len() > MAX_ITERATOR_ID {
        return Err(misuse("the id of an iterator is too long"));
    }
    Ok(())
}

/// Whether the user's code caused `error`: what it asked for is unsupported (SQLSTATE class 0A), its data is wrong
/// (22) or its call is (42), or Spark's own error for it is internal. A list of what may be answered, not of what may
/// not: an error that is not on it ends the attempt.
fn is_of_the_users_code(error: &KrishivError) -> bool {
    error.is_spark_internal_reproduced()
        || error
            .sql_state()
            .is_some_and(|s| ["0A", "22", "42"].iter().any(|class| s.starts_with(class)))
}

/// The answer to a request that failed. PySpark raises its message in the user's code.
fn failure(error: &KrishivError) -> Vec<u8> {
    status(1, error.to_string())
}

fn status(status_code: i32, error_message: impl Into<String>) -> Vec<u8> {
    wire::StateResponse {
        status_code,
        error_message: error_message.into(),
        value: Vec::new(),
    }
    .encode_to_vec()
}

fn ok() -> Vec<u8> {
    status(0, "")
}

fn found(there: bool, nothing: impl FnOnce() -> String) -> Vec<u8> {
    if there {
        ok()
    } else {
        status(NOTHING, nothing())
    }
}

/// A pickled row, or status 0 with no bytes: PySpark's `None`.
fn optional(value: Option<Vec<u8>>) -> Vec<u8> {
    let value = value.unwrap_or_default();
    wire::StateResponse {
        status_code: 0,
        error_message: String::new(),
        value,
    }
    .encode_to_vec()
}

fn long(value: i64) -> Vec<u8> {
    wire::StateResponseWithLongTypeVal {
        status_code: 0,
        error_message: String::new(),
        value,
    }
    .encode_to_vec()
}

fn kind_name(kind: VariableKind) -> &'static str {
    match kind {
        VariableKind::Value => "Value",
        VariableKind::List => "List",
        VariableKind::Map => "Map",
    }
}

/// A state variable as the worker names it.
struct Variable {
    name: String,
    kind: VariableKind,
    id: VariableId,
    ttl_ms: Option<i64>,
    value: RowCodec,
    /// The codec of a map's keys.
    key: Option<RowCodec>,
}

impl Variable {
    fn key_codec(&self) -> Result<&RowCodec> {
        self.key
            .as_ref()
            .ok_or_else(|| misuse(format_args!("state {} is not a map", self.name)))
    }

    fn map_key(&self, pickled: &[u8]) -> Result<Bytes> {
        decode_one(self.key_codec()?, pickled)
    }
}

fn decode_one(codec: &RowCodec, pickled: &[u8]) -> Result<Bytes> {
    codec
        .decode(&[pickled])?
        .pop()
        .ok_or_else(|| misuse("a value is missing"))
}

fn encode_all(codec: &RowCodec, values: &[Bytes]) -> Result<Vec<Vec<u8>>> {
    codec.encode(&values.iter().map(AsRef::as_ref).collect::<Vec<_>>())
}

fn encode_one(codec: &RowCodec, value: Option<Bytes>) -> Result<Option<Vec<u8>>> {
    value
        .map(|v| Ok(codec.encode(&[&v])?.pop().unwrap_or_default()))
        .transpose()
}

/// What a worker's iterator reads.
#[derive(Clone, Copy, PartialEq)]
enum Scan {
    List(VariableId),
    Map(VariableId),
    Timers,
}

/// An iterator of the worker: `next` is the page after the last one sent, read ahead to know whether there is one.
struct Cursor {
    scan: Scan,
    id: IteratorId,
    next: Option<StatePage>,
}

/// The first page at or after the iterator's position that is not empty.
async fn read_page(state: &mut KeyedStateServer, id: IteratorId) -> Result<Option<StatePage>> {
    while let Some(page) = state.next_page(id).await? {
        let empty = match &page {
            StatePage::Values(rows) => rows.is_empty(),
            StatePage::Entries(rows) => rows.is_empty(),
            StatePage::Timers(rows) => rows.is_empty(),
        };
        if !empty {
            return Ok(Some(page));
        }
    }
    Ok(None)
}

/// The worker's side of one operator task: its variables, the keys of the running call and its open iterators.
pub(crate) struct StateProtocol {
    key: RowCodec,
    binary_as_bytes: bool,
    parse: SchemaParser,
    /// The variables that the worker of this epoch defined.
    variables: Vec<Arc<Variable>>,
    /// Those of earlier epochs that it has not defined yet. The state keeps them.
    earlier: Vec<Arc<Variable>>,
    /// Whether an epoch before this one ran `init`, so the state's variables are fixed.
    fixed: bool,
    /// The call's keys as `RowValue` bytes, to their place in the call.
    keys: HashMap<Bytes, usize>,
    /// How many keys the call has.
    rows: usize,
    /// The timers of a call for expired timers, by time.
    expired: Vec<(Bytes, i64)>,
    /// `None`: read to its end.
    cursors: HashMap<String, Option<Cursor>>,
    /// Iterators over `expired`: the next position.
    expired_cursors: BTreeMap<String, usize>,
    /// The watermark the code sees in place of the operator's: a batch query has none.
    watermark: Option<i64>,
}

impl StateProtocol {
    /// `key` is the schema of the grouping key.
    pub(crate) fn new(
        key: &StructType,
        binary_as_bytes: bool,
        parse: SchemaParser,
    ) -> Result<Self> {
        Ok(Self {
            key: RowCodec::new(key, binary_as_bytes)?,
            binary_as_bytes,
            parse,
            variables: Vec::new(),
            earlier: Vec::new(),
            fixed: false,
            keys: HashMap::new(),
            rows: 0,
            expired: Vec::new(),
            cursors: HashMap::new(),
            expired_cursors: BTreeMap::new(),
            watermark: None,
        })
    }

    /// With `watermark` set, the watermark that the code sees.
    pub(crate) fn with_watermark(mut self, watermark: Option<i64>) -> Self {
        self.watermark = watermark;
        self
    }

    /// Of the call's expired timers, only those due by `until` stay.
    pub(crate) fn keep_expired(&mut self, until: i64) {
        self.expired.retain(|(_, at)| *at <= until);
    }

    /// Starts a further epoch. As in Spark, each epoch has a new processor, which runs `init` again: it defines the
    /// variables that the state has already.
    pub(crate) fn start_epoch(&mut self) {
        self.end_call();
        self.earlier.append(&mut self.variables);
        self.fixed = true;
    }

    /// Starts a call over `rows` keys, in the call's order: `columns` has a row for each. The count is its own
    /// argument because a query may group by no column. `expiry_ms` has a time for each key in a call for expired
    /// timers, and is empty in any other call.
    pub(crate) fn start_call(
        &mut self,
        columns: &[ArrayRef],
        rows: usize,
        expiry_ms: &[i64],
    ) -> Result<()> {
        self.end_call();
        if !expiry_ms.is_empty() && expiry_ms.len() != rows {
            return Err(InternalError {
                message: "a call has not one expiry time for each key".to_owned(),
            }
            .into());
        }
        self.rows = rows;
        for row in 0..rows {
            let mut bytes = Vec::new();
            encode_row(columns, row, &mut bytes)
                .map_err(|e| misuse(format_args!("a grouping key: {e}")))?;
            let bytes = Bytes::from(bytes);
            if let Some(at) = expiry_ms.get(row) {
                self.expired.push((bytes.clone(), *at));
            }
            // A key with several expired timers is there more than once; any of its places names the same key.
            self.keys.entry(bytes).or_insert(row);
        }
        Ok(())
    }

    /// Ends the call: the worker has no key until the next one.
    pub(crate) fn end_call(&mut self) {
        self.keys.clear();
        self.rows = 0;
        self.expired.clear();
        self.expired_cursors.clear();
        self.cursors.clear();
    }

    /// Answers one `StateRequest`, an error of the user's code included. `version` is the number in front of it on the
    /// socket.
    ///
    /// # Errors
    /// A breach of the protocol, or a failure of the engine. The attempt must end.
    pub(crate) async fn respond(
        &mut self,
        state: &mut KeyedStateServer,
        version: i32,
        request: &[u8],
    ) -> Result<Vec<u8>> {
        match self.answer(state, version, request).await {
            Err(e) if is_of_the_users_code(&e) => Ok(failure(&e)),
            answer => answer,
        }
    }

    /// The answer to one request.
    ///
    /// # Errors
    /// Every error, that of the user's code too.
    async fn answer(
        &mut self,
        state: &mut KeyedStateServer,
        version: i32,
        request: &[u8],
    ) -> Result<Vec<u8>> {
        use wire::state_request::Method;
        if version != VERSION {
            return Err(misuse(format_args!(
                "protocol version {version}, not {VERSION}"
            )));
        }
        let request = wire::StateRequest::decode(request).map_err(misuse)?;
        match request.method {
            Some(Method::StatefulProcessorCall(call)) => self.processor_call(state, call).await,
            Some(Method::StateVariableRequest(call)) => self.variable_call(state, call).await,
            Some(Method::ImplicitGroupingKeyRequest(call)) => self.key_call(state, call),
            Some(Method::TimerRequest(call)) => self.timer_call(state, call),
            Some(Method::UtilsRequest(call)) => self.utils_call(call),
            None => Err(misuse("Invalid method call")),
        }
    }

    /// The place in the call of the key that a request names.
    ///
    /// Krishiv's worker names a key by its number, a pickled `int`: of the call's keys, or of its expired timers. What
    /// the code sees of a key does not always lead back to it: a timestamp is shown in the session's zone, as a local
    /// time that a clock change can repeat, and a null may be shown as `nan`. A key by its values is a row, so the two
    /// cannot be mixed up.
    fn key_at(&self, named: &[u8]) -> Result<Option<usize>> {
        let Some(number) = pickle::number(named) else {
            return Ok(self.keys.get(&decode_one(&self.key, named)?).copied());
        };
        let Ok(number) = usize::try_from(number) else {
            return Ok(None);
        };
        Ok(if self.expired.is_empty() {
            (number < self.rows).then_some(number)
        } else {
            let timer = self.expired.get(number);
            timer.and_then(|(key, _)| self.keys.get(key)).copied()
        })
    }

    fn key_call(
        &mut self,
        state: &mut KeyedStateServer,
        call: wire::ImplicitGroupingKeyRequest,
    ) -> Result<Vec<u8>> {
        use wire::implicit_grouping_key_request::Method;
        self.cursors.clear();
        match call.method {
            Some(Method::SetImplicitKey(set)) => {
                let at = self
                    .key_at(&set.key)?
                    .ok_or_else(|| misuse("the key is not one of the call's keys"))?;
                state.set_key(at)?;
            }
            Some(Method::RemoveImplicitKey(_)) => state.clear_key(),
            None => return Err(misuse("Invalid method call")),
        }
        Ok(ok())
    }

    fn utils_call(&self, call: wire::UtilsRequest) -> Result<Vec<u8>> {
        use wire::utils_request::Method;
        let Some(Method::ParseStringSchema(parse)) = call.method else {
            return Err(misuse("Invalid method call"));
        };
        let value = DataType::Struct((self.parse)(&parse.schema)?).json();
        Ok(wire::StateResponseWithStringTypeVal {
            status_code: 0,
            error_message: String::new(),
            value,
        }
        .encode_to_vec())
    }

    fn timer_call(
        &mut self,
        state: &KeyedStateServer,
        call: wire::TimerRequest,
    ) -> Result<Vec<u8>> {
        use wire::timer_request::Method;
        use wire::timer_value_request::Method as Clock;
        match call.method {
            Some(Method::TimerValueRequest(request)) => match request.method {
                Some(Clock::GetProcessingTimer(_)) => Ok(long(state.batch_timestamp_ms())),
                Some(Clock::GetWatermark(_)) => {
                    Ok(long(self.watermark.unwrap_or_else(|| state.watermark_ms())))
                }
                None => Err(misuse("Invalid timer value method call")),
            },
            Some(Method::ExpiryTimerRequest(request)) => self.expired_timers(request.iterator_id),
            None => Err(misuse("Invalid timer request method call")),
        }
    }

    /// The call's timers are the ones that are due, so the time in the request adds nothing.
    fn expired_timers(&mut self, iterator: String) -> Result<Vec<u8>> {
        check_iterator(&iterator)?;
        if self.expired_cursors.len() >= MAX_ITERATORS
            && !self.expired_cursors.contains_key(&iterator)
        {
            return Err(misuse("too many iterators over the expired timers"));
        }
        let at = self.expired_cursors.entry(iterator).or_default();
        let page = self.expired.get(*at..).unwrap_or_default();
        let page = &page[..page.len().min(PAGE_TIMERS)];
        if page.is_empty() {
            return Ok(status(NOTHING, "No expired timer."));
        }
        let keys = self
            .key
            .encode(&page.iter().map(|(key, _)| key.as_ref()).collect::<Vec<_>>())?;
        let timers = keys.into_iter().zip(page);
        let timer = timers
            .map(|(key, (_, at))| wire::TimerInfo {
                key: Some(key),
                timestamp_ms: *at,
            })
            .collect();
        *at += page.len();
        Ok(wire::StateResponseWithTimer {
            status_code: 0,
            error_message: String::new(),
            timer,
            require_next_fetch: *at < self.expired.len(),
        }
        .encode_to_vec())
    }

    async fn processor_call(
        &mut self,
        state: &mut KeyedStateServer,
        call: wire::StatefulProcessorCall,
    ) -> Result<Vec<u8>> {
        use wire::stateful_processor_call::Method;
        use wire::timer_state_call_command::Method as Timer;
        match call.method {
            Some(Method::SetHandleState(set)) => {
                // The operator moves the handle from state to state; the worker only says where its driver is.
                wire::HandleState::try_from(set.state).map_err(misuse)?;
                Ok(ok())
            }
            Some(Method::GetValueState(call)) => self.define(state, call, VariableKind::Value),
            Some(Method::GetListState(call)) => self.define(state, call, VariableKind::List),
            Some(Method::GetMapState(call)) => self.define(state, call, VariableKind::Map),
            Some(Method::TimerStateCall(call)) => match call.method {
                Some(Timer::Register(timer)) => {
                    state.register_timer(timer.expiry_timestamp_ms).await?;
                    Ok(ok())
                }
                Some(Timer::Delete(timer)) => {
                    state.delete_timer(timer.expiry_timestamp_ms)?;
                    Ok(ok())
                }
                Some(Timer::List(list)) => {
                    let Some((StatePage::Timers(times), require_next_fetch)) =
                        self.page(state, list.iterator_id, Scan::Timers).await?
                    else {
                        return Ok(status(
                            NOTHING,
                            "List timer iterator doesn't contain any value.",
                        ));
                    };
                    let timer = times
                        .into_iter()
                        .map(|timestamp_ms| wire::TimerInfo {
                            key: None,
                            timestamp_ms,
                        })
                        .collect();
                    Ok(wire::StateResponseWithTimer {
                        status_code: 0,
                        error_message: String::new(),
                        timer,
                        require_next_fetch,
                    }
                    .encode_to_vec())
                }
                None => Err(misuse("Invalid timer state method call")),
            },
            Some(Method::DeleteIfExists(call)) => {
                let known = self
                    .variables
                    .iter()
                    .chain(&self.earlier)
                    .any(|v| v.name == call.state_name);
                if self.fixed && !known {
                    return Ok(ok());
                }
                state.delete_if_exists(&call.state_name).await?;
                self.variables.retain(|v| v.name != call.state_name);
                // Else a later definition of the name would bring the deleted variable back.
                self.earlier.retain(|v| v.name != call.state_name);
                Ok(ok())
            }
            None => Err(misuse("Invalid method call")),
        }
    }

    fn define(
        &mut self,
        state: &mut KeyedStateServer,
        call: wire::StateCallCommand,
        kind: VariableKind,
    ) -> Result<Vec<u8>> {
        if self.find(&call.state_name, kind).is_some() {
            return Ok(status(
                1,
                format!(
                    "{} state {} already exists",
                    kind_name(kind),
                    call.state_name
                ),
            ));
        }
        if call.state_name.len() > MAX_VARIABLE_NAME {
            return Err(misuse("the name of a state variable is too long"));
        }
        // A length of zero is no time to live.
        if let Some(ttl) = call.ttl.filter(|ttl| ttl.duration_ms != 0) {
            let state_name = call.state_name.clone();
            if let Some(mode) = (state.time_mode()).filter(|_| !state.accepts_ttl()) {
                let time_mode = mode.spark_name().to_owned();
                return Err(StatefulProcessorIncorrectTimeModeToAssignTtl {
                    state_name,
                    time_mode,
                }
                .into());
            }
            if ttl.duration_ms < 0 {
                return Err(StatefulProcessorTtlDurationMustBePositive {
                    operation_type: "update".to_owned(),
                    state_name,
                }
                .into());
            }
        }
        let ttl_ms = (call.ttl.map(|ttl| ttl.duration_ms)).filter(|duration_ms| *duration_ms != 0);
        let codec = |json: &str| match DataType::from_json(json)? {
            DataType::Struct(schema) => RowCodec::new(&schema, self.binary_as_bytes),
            other => Err(misuse(format_args!(
                "a state schema of type {}",
                other.sql()
            ))),
        };
        let (key, value) = match kind {
            VariableKind::Map => (
                Some(codec(&call.schema)?),
                codec(&call.map_state_value_schema)?,
            ),
            VariableKind::Value | VariableKind::List => (None, codec(&call.schema)?),
        };
        let same = |v: &Arc<Variable>| {
            v.name == call.state_name
                && v.kind == kind
                && v.ttl_ms == ttl_ms
                && v.value.fields() == value.fields()
                && v.key.as_ref().map(RowCodec::fields) == key.as_ref().map(RowCodec::fields)
        };
        if let Some(at) = self.earlier.iter().position(same) {
            self.variables.push(self.earlier.swap_remove(at));
            return Ok(ok());
        }
        if self.variables.len() + self.earlier.len() >= MAX_VARIABLES {
            return Err(misuse("too many state variables"));
        }
        let schema = |codec: &RowCodec| Arc::new(Schema::new(codec.declared().clone()));
        let id = state.define(VariableDefinition {
            name: call.state_name.clone(),
            kind,
            key_schema: key.as_ref().map(schema),
            value_schema: schema(&value),
            ttl_ms,
        })?;
        self.variables.push(Arc::new(Variable {
            name: call.state_name,
            kind,
            id,
            ttl_ms,
            value,
            key,
        }));
        Ok(ok())
    }

    fn find(&self, name: &str, kind: VariableKind) -> Option<Arc<Variable>> {
        self.variables
            .iter()
            .find(|v| v.kind == kind && v.name == name)
            .cloned()
    }

    /// The next page of a worker's iterator and whether another follows; `None` when it has no more rows.
    async fn page(
        &mut self,
        state: &mut KeyedStateServer,
        iterator: String,
        scan: Scan,
    ) -> Result<Option<(StatePage, bool)>> {
        check_iterator(&iterator)?;
        let (id, page) = match self.cursors.get_mut(&iterator) {
            Some(None) => return Ok(None),
            Some(Some(cursor)) if cursor.scan != scan => {
                return Err(misuse("an iterator is used for another state"));
            }
            Some(Some(cursor)) => (cursor.id, cursor.next.take()),
            None => {
                if self.cursors.len() >= MAX_ITERATORS {
                    self.cursors.retain(|_, cursor| cursor.is_some());
                }
                if self.cursors.len() >= MAX_ITERATORS {
                    return Err(misuse("too many open iterators for one key"));
                }
                let id = match scan {
                    Scan::List(variable) => state.list_iterator(variable)?,
                    Scan::Map(variable) => state.map_iterator(variable)?,
                    Scan::Timers => state.timer_iterator()?,
                };
                (id, read_page(state, id).await?)
            }
        };
        let next = match page {
            Some(_) => read_page(state, id).await?,
            None => None,
        };
        let more = next.is_some();
        self.cursors
            .insert(iterator, more.then_some(Cursor { scan, id, next }));
        Ok(page.map(|page| (page, more)))
    }

    async fn variable_call(
        &mut self,
        state: &mut KeyedStateServer,
        call: wire::StateVariableRequest,
    ) -> Result<Vec<u8>> {
        use wire::state_variable_request::Method;
        let (name, kind) = match &call.method {
            Some(Method::ValueStateCall(call)) => (&call.state_name, VariableKind::Value),
            Some(Method::ListStateCall(call)) => (&call.state_name, VariableKind::List),
            Some(Method::MapStateCall(call)) => (&call.state_name, VariableKind::Map),
            None => return Err(misuse("Invalid method call")),
        };
        let Some(variable) = self.find(name, kind) else {
            return Ok(status(
                1,
                format!("{} state {name} is not initialized.", kind_name(kind)),
            ));
        };
        match call.method {
            Some(Method::ValueStateCall(call)) => value_call(state, &variable, call).await,
            Some(Method::ListStateCall(call)) => self.list_call(state, &variable, call).await,
            Some(Method::MapStateCall(call)) => self.map_call(state, &variable, call).await,
            None => Err(misuse("Invalid method call")),
        }
    }

    async fn list_call(
        &mut self,
        state: &mut KeyedStateServer,
        variable: &Variable,
        call: wire::ListStateCall,
    ) -> Result<Vec<u8>> {
        use wire::list_state_call::Method;
        let (id, name) = (variable.id, &variable.name);
        let rows = |values: &[Vec<u8>], fetch_with_arrow: bool| {
            if fetch_with_arrow {
                let feature = "list state sent as Arrow batches by the Python worker".to_owned();
                return Err(KrishivUnsupportedFeature { feature }.into());
            }
            variable
                .value
                .decode(&values.iter().map(Vec::as_slice).collect::<Vec<_>>())
        };
        match call.method {
            Some(Method::Exists(_)) => {
                let there = state.list_exists(id).await?;
                return Ok(found(there, || format!("state {name} doesn't exist")));
            }
            Some(Method::ListStateGet(get)) => {
                let Some((StatePage::Values(values), require_next_fetch)) =
                    self.page(state, get.iterator_id, Scan::List(id)).await?
                else {
                    return Ok(status(
                        NOTHING,
                        format!("List state {name} doesn't contain any value."),
                    ));
                };
                return Ok(wire::StateResponseWithListGet {
                    status_code: 0,
                    error_message: String::new(),
                    value: encode_all(&variable.value, &values)?,
                    require_next_fetch,
                }
                .encode_to_vec());
            }
            Some(Method::ListStatePut(put)) => {
                state
                    .list_put(id, &rows(&put.value, put.fetch_with_arrow)?)
                    .await?;
            }
            Some(Method::AppendValue(append)) => {
                state
                    .list_append(id, &[decode_one(&variable.value, &append.value)?])
                    .await?;
            }
            Some(Method::AppendList(append)) => {
                state
                    .list_append(id, &rows(&append.value, append.fetch_with_arrow)?)
                    .await?;
            }
            Some(Method::Clear(_)) => state.list_clear(id).await?,
            None => return Err(misuse("Invalid method call")),
        }
        Ok(ok())
    }

    async fn map_call(
        &mut self,
        state: &mut KeyedStateServer,
        variable: &Variable,
        call: wire::MapStateCall,
    ) -> Result<Vec<u8>> {
        use wire::map_state_call::Method;
        let (id, name) = (variable.id, &variable.name);
        match call.method {
            Some(Method::Exists(_)) => {
                let there = state.map_exists(id).await?;
                return Ok(found(there, || format!("state {name} doesn't exist")));
            }
            Some(Method::GetValue(get)) => {
                let value = state.map_get(id, &variable.map_key(&get.user_key)?).await?;
                return Ok(optional(encode_one(&variable.value, value)?));
            }
            Some(Method::ContainsKey(get)) => {
                let there = state
                    .map_get(id, &variable.map_key(&get.user_key)?)
                    .await?
                    .is_some();
                return Ok(found(there, || {
                    format!("Map state {name} doesn't contain the key")
                }));
            }
            Some(Method::UpdateValue(put)) => {
                let value = decode_one(&variable.value, &put.value)?;
                let key = variable.map_key(&put.user_key)?;
                state.map_put(id, &key, &value).await?;
            }
            Some(Method::RemoveKey(remove)) => {
                state.map_remove(id, &variable.map_key(&remove.user_key)?)?;
            }
            Some(Method::Clear(_)) => state.map_clear(id).await?,
            Some(Method::Iterator(call)) => {
                let Some((entries, require_next_fetch)) =
                    self.entries(state, call.iterator_id, id).await?
                else {
                    return Ok(status(
                        NOTHING,
                        format!("Map state {name} doesn't contain any entry."),
                    ));
                };
                let (keys, values): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
                let keys = encode_all(variable.key_codec()?, &keys)?;
                let values = encode_all(&variable.value, &values)?;
                let kv_pair = keys
                    .into_iter()
                    .zip(values)
                    .map(|(key, value)| wire::KeyAndValuePair { key, value })
                    .collect();
                return Ok(wire::StateResponseWithMapIterator {
                    status_code: 0,
                    error_message: String::new(),
                    kv_pair,
                    require_next_fetch,
                }
                .encode_to_vec());
            }
            Some(Method::Keys(call)) => {
                let Some((entries, more)) = self.entries(state, call.iterator_id, id).await? else {
                    return Ok(status(
                        NOTHING,
                        format!("Map state {name} doesn't contain any key."),
                    ));
                };
                let keys: Vec<Bytes> = entries.into_iter().map(|(key, _)| key).collect();
                return Ok(keys_or_values(
                    encode_all(variable.key_codec()?, &keys)?,
                    more,
                ));
            }
            Some(Method::Values(call)) => {
                let Some((entries, more)) = self.entries(state, call.iterator_id, id).await? else {
                    return Ok(status(
                        NOTHING,
                        format!("Map state {name} doesn't contain any value."),
                    ));
                };
                let values: Vec<Bytes> = entries.into_iter().map(|(_, value)| value).collect();
                return Ok(keys_or_values(encode_all(&variable.value, &values)?, more));
            }
            None => return Err(misuse("Invalid method call")),
        }
        Ok(ok())
    }

    async fn entries(
        &mut self,
        state: &mut KeyedStateServer,
        iterator: String,
        map: VariableId,
    ) -> Result<Option<(Vec<(Bytes, Bytes)>, bool)>> {
        Ok(match self.page(state, iterator, Scan::Map(map)).await? {
            Some((StatePage::Entries(entries), more)) => Some((entries, more)),
            _ => None,
        })
    }
}

fn keys_or_values(value: Vec<Vec<u8>>, require_next_fetch: bool) -> Vec<u8> {
    wire::StateResponseWithMapKeysOrValues {
        status_code: 0,
        error_message: String::new(),
        value,
        require_next_fetch,
    }
    .encode_to_vec()
}

async fn value_call(
    state: &mut KeyedStateServer,
    variable: &Variable,
    call: wire::ValueStateCall,
) -> Result<Vec<u8>> {
    use wire::value_state_call::Method;
    let id = variable.id;
    match call.method {
        Some(Method::Exists(_)) => {
            let there = state.value(id).await?.is_some();
            return Ok(found(there, || {
                format!("state {} doesn't exist", variable.name)
            }));
        }
        Some(Method::Get(_)) => {
            let value = state.value(id).await?;
            return Ok(optional(encode_one(&variable.value, value)?));
        }
        Some(Method::ValueStateUpdate(update)) => {
            let value = decode_one(&variable.value, &update.value)?;
            state.set_value(id, &value).await?;
        }
        Some(Method::Clear(_)) => state.clear_value(id).await?,
        None => return Err(misuse("Invalid method call")),
    }
    Ok(ok())
}

#[cfg(test)]
#[path = "protocol_tests.rs"]
mod tests;
