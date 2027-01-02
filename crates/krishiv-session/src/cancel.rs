// SPDX-License-Identifier: Apache-2.0
//! Why a query was cancelled, and the statement timeout (design P2-E1 §4):
//! [`CancelReason`], the error each reason ends the query's stream with,
//! [`Deadlines`], one timer task per engine runtime that cancels
//! queries past `krishiv.query.maxExecutionTime`, [`watch_scan_bytes`],
//! the read budget that cancels a query past `krishiv.query.maxScanBytes`, and [`cap_result`],
//! which cancels a query that returns more than its resource group's result caps.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use krishiv_common::config::{Config, ConfigValue, QUERY_MAX_SCAN_BYTES};
use krishiv_common::error::{
    KrishivError, KrishivQueryKilled, KrishivQueryResultLimit, KrishivQueryScanLimit,
    KrishivQueryTimeout, OperationCanceled,
};
use krishiv_exec::{Executor, QueryContext, TaskHandle, TokioClock, WorkloadClass};
use krishiv_memory::Clock as _;
use tokio::sync::Notify;

use crate::admission::QueryLimits;
use crate::history::QueryHistory;

/// Why a query was cancelled (`system.queries.cancel_reason`). The first
/// reason recorded wins; later cancellations of a cancelled query are
/// no-ops.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CancelReason {
    /// The client asked ([`Session::cancel`](crate::Session::cancel),
    /// [`Session::interrupt_all`](crate::Session::interrupt_all)):
    /// `OPERATION_CANCELED`.
    User,
    /// The query ran past its time limit: `KRISHIV_QUERY_TIMEOUT`.
    Timeout,
    /// An operator stopped it: `KRISHIV_QUERY_KILLED`.
    Admin,
    /// A quota stopped it: `KRISHIV_QUERY_KILLED` until quotas have a class
    /// of their own.
    Quota,
    /// The server is draining: `KRISHIV_QUERY_KILLED`.
    Drain,
    /// The client's session closed ([`Session::close`](crate::Session::close)):
    /// `OPERATION_CANCELED`.
    ClientGone,
    /// The query read more bytes from storage than `krishiv.query.maxScanBytes`:
    /// `KRISHIV_QUERY_SCAN_LIMIT` with the bytes read and the limit. Given to a cancel API for a
    /// query that has not read past a scan limit, it ends the query with `KRISHIV_QUERY_KILLED`
    /// ("it was stopped for its scan limit"): there is no excess to report.
    ScanLimit,
    /// The query returned more rows or bytes than its resource group allows
    /// (`perQueryResultRowsLimit`, `perQueryResultBytesLimit`): `KRISHIV_QUERY_RESULT_LIMIT`
    /// with the limit passed. Given to a cancel API, it ends the query with
    /// `KRISHIV_QUERY_KILLED` ("it was stopped for its result limit").
    ResultLimit,
}

/// A query's time limit and the setting that fixed it: the error names the setting and words its
/// advice from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimeLimit {
    /// How long the query may run.
    pub(crate) after: Duration,
    /// Which setting holds it: one of the `SETTING_*` names.
    pub(crate) setting: &'static str,
}

/// The session's own time limit.
pub(crate) const SETTING_SESSION_TIME: &str = "krishiv.query.maxExecutionTime";
/// A statement's own deadline ([`crate::QueryOptions::deadline`]).
pub(crate) const SETTING_STATEMENT_DEADLINE: &str = "the statement's deadline";
/// A resource group's time limit.
pub(crate) const SETTING_GROUP_TIME: &str = "perQueryExecutionTimeLimit";
/// The session's own scan limit.
pub(crate) const SETTING_SESSION_SCAN: &str = "krishiv.query.maxScanBytes";
/// A resource group's scan limit.
pub(crate) const SETTING_GROUP_SCAN: &str = "perQueryScanLimit";

/// What to do about a limit `setting` holds: a limit a resource group fixes only an administrator
/// can raise, the session's own the session can.
fn advice(setting: &str, make_cheaper: &str) -> String {
    match setting {
        SETTING_GROUP_TIME | SETTING_GROUP_SCAN => format!(
            "The resource group fixes this limit and only an administrator can raise it; {make_cheaper}."
        ),
        SETTING_STATEMENT_DEADLINE => {
            format!("Give the statement a longer deadline, or {make_cheaper}.")
        }
        _ => format!("Raise it for this session (0 is no limit), or {make_cheaper}."),
    }
}

impl CancelReason {
    /// The reason as `system.queries.cancel_reason` shows it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Timeout => "timeout",
            Self::Admin => "admin",
            Self::Quota => "quota",
            Self::Drain => "drain",
            Self::ClientGone => "client_gone",
            Self::ScanLimit => "scan_limit",
            Self::ResultLimit => "result_limit",
        }
    }

    /// The error the query's stream ends with for this reason. `limit` is
    /// the time limit a timeout passed.
    pub(crate) fn error(self, query_id: &str, limit: Option<TimeLimit>) -> KrishivError {
        let killed = |why: &str| -> KrishivError {
            KrishivQueryKilled {
                query_id: query_id.to_owned(),
                reason: why.to_owned(),
            }
            .into()
        };
        match self {
            Self::User | Self::ClientGone => OperationCanceled {}.into(),
            Self::Timeout => KrishivQueryTimeout {
                query_id: query_id.to_owned(),
                limit: limit.map_or_else(
                    || "an unknown duration".to_owned(),
                    |l| format!("{:?}", l.after),
                ),
                setting: limit
                    .map_or("the session or its resource group", |l| l.setting)
                    .to_owned(),
                advice: advice(limit.map_or("", |l| l.setting), "make the query cheaper"),
            }
            .into(),
            Self::Admin => killed("an operator cancelled it"),
            Self::Quota => killed("it exceeded a quota"),
            Self::Drain => killed("the server is shutting down"),
            // The scan-limit class needs the bytes read past the limit, which only an exceeded
            // budget knows ([`apply`], [`watch_scan_bytes`]): without one there is none to report.
            Self::ScanLimit => killed("it was stopped for its scan limit"),
            // As for the scan limit: only [`cap_result`] knows which cap was passed.
            Self::ResultLimit => killed("it was stopped for its result limit"),
        }
    }
}

impl fmt::Display for CancelReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Cancels `query` (row `id` of session `session` in `history`) with
/// `reason`; whether this call cancelled it (`false` once it finished,
/// failed or was cancelled before).
pub(crate) fn apply(
    query: &QueryContext,
    reason: CancelReason,
    limit: Option<TimeLimit>,
    history: &QueryHistory,
    session: &str,
    id: &str,
) -> bool {
    let error = match (reason, query.read_budget()) {
        (CancelReason::ScanLimit, Some(budget)) if budget.is_exceeded() => {
            scan_limit_error(id, budget.used(), budget.limit(), SETTING_SESSION_SCAN)
        }
        _ => reason.error(id, limit),
    };
    apply_error(query, reason, error, history, session, id)
}

/// `KRISHIV_QUERY_SCAN_LIMIT` for query `id`, which read `read` bytes past its `limit`.
pub(crate) fn scan_limit_error(id: &str, read: u64, limit: u64, setting: &str) -> KrishivError {
    KrishivQueryScanLimit {
        query_id: id.to_owned(),
        bytes_read: read.to_string(),
        limit: limit.to_string(),
        setting: setting.to_owned(),
        advice: advice(
            setting,
            "make the query read less: filter on partition columns, or select fewer columns",
        ),
    }
    .into()
}

/// [`apply`] with the error the query ends with given. A result cap holds for a query that
/// already finished too ([`QueryContext::fail_delivery`]): a small result is complete before a
/// slow caller reads the row past the cap.
fn apply_error(
    query: &QueryContext,
    reason: CancelReason,
    error: KrishivError,
    history: &QueryHistory,
    session: &str,
    id: &str,
) -> bool {
    let first = match reason {
        CancelReason::ResultLimit => query.fail_delivery(error),
        _ => query.cancel_with(error),
    };
    if !first {
        return false;
    }
    history.update(session, id, |row| {
        if row.cancel_reason.is_none() {
            row.cancel_reason = Some(reason.as_str());
        }
    });
    true
}

/// Ends `stream`, the result of `query` (row `id` of session `session`), once what it returned
/// passes one of `limits`' result caps: the batch that passes it is not returned, the query is
/// cancelled with [`CancelReason::ResultLimit`] and the stream ends with
/// `KRISHIV_QUERY_RESULT_LIMIT` naming the cap. Rows are counted as they reach the caller, after
/// every operator and UDF of the plan; bytes by the size of the rows each batch holds
/// ([`delivered_bytes`]), not of the buffers behind them.
pub(crate) fn cap_result(
    stream: crate::RecordBatchStream,
    query: Arc<QueryContext>,
    limits: QueryLimits,
    history: Arc<QueryHistory>,
    session: &str,
    id: &str,
) -> crate::RecordBatchStream {
    use futures::StreamExt as _;
    let (session, id): (Arc<str>, Arc<str>) = (session.into(), id.into());
    // (rows, bytes, ended)
    Box::pin(stream.scan((0_u64, 0_u64, false), move |seen, item| {
        let (rows, bytes, ended) = seen;
        if *ended {
            return std::future::ready(None);
        }
        let out = item.and_then(|batch| {
            *rows = rows.saturating_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
            *bytes = bytes.saturating_add(delivered_bytes(&batch));
            let passed = match (limits.max_result_rows, limits.max_result_bytes) {
                (Some(cap), _) if *rows > cap => Some((cap, "rows", "perQueryResultRowsLimit")),
                (_, Some(cap)) if *bytes > cap => Some((cap, "bytes", "perQueryResultBytesLimit")),
                _ => None,
            };
            let Some((cap, unit, setting)) = passed else {
                return Ok(batch);
            };
            *ended = true;
            let error: KrishivError = KrishivQueryResultLimit {
                query_id: id.to_string(),
                limit: cap.to_string(),
                unit: unit.to_owned(),
                setting: setting.to_owned(),
            }
            .into();
            // Another reason may have cancelled the query first: the stream then ends with that
            // one, as the row shows it.
            if apply_error(
                &query,
                CancelReason::ResultLimit,
                error.clone(),
                &history,
                &session,
                &id,
            ) {
                Err(error)
            } else if let Some(other) = query.error() {
                Err(other)
            } else {
                // The query finished before the cap saw the batch: the caller still gets the
                // cap's error, so the row says so.
                history.update(&session, &id, |row| {
                    if row.cancel_reason.is_none() {
                        row.cancel_reason = Some(CancelReason::ResultLimit.as_str());
                        row.state = "cancelled";
                        row.error_class = None;
                    }
                });
                Err(error)
            }
        });
        std::future::ready(Some(out))
    }))
}

/// The bytes of the rows `batch` holds: per column the values and offsets of its own slice (for a
/// string-view or binary-view column the views and the bytes they refer to), plus the validity
/// bits. A sliced array (`LIMIT`) or one sharing a buffer with its source batch (a filter over
/// views) counts what it returns, not the buffers it refers to (`get_array_memory_size`).
/// A dictionary, fixed-size-list or nested (list, struct, map, union) column falls back to its
/// buffers as they are (`get_array_memory_size`), so a slice of one counts all of them.
pub(crate) fn delivered_bytes(batch: &arrow_array::RecordBatch) -> u64 {
    batch.columns().iter().map(column_bytes).sum()
}

fn column_bytes(array: &arrow_array::ArrayRef) -> u64 {
    use arrow_array::cast::AsArray as _;
    use arrow_array::{
        Array as _,
        types::{BinaryViewType, StringViewType},
    };
    use arrow_schema::DataType;
    let len = array.len() as u64;
    let validity = if array.null_count() > 0 {
        len.div_ceil(8)
    } else {
        0
    };
    let bytes = match array.data_type() {
        DataType::Boolean => len.div_ceil(8),
        DataType::Utf8 => {
            let a = array.as_string::<i32>();
            len.saturating_mul(4) + offsets_span(a.value_offsets())
        }
        DataType::LargeUtf8 => {
            let a = array.as_string::<i64>();
            len.saturating_mul(8) + offsets_span(a.value_offsets())
        }
        DataType::Binary => {
            let a = array.as_binary::<i32>();
            len.saturating_mul(4) + offsets_span(a.value_offsets())
        }
        DataType::LargeBinary => {
            let a = array.as_binary::<i64>();
            len.saturating_mul(8) + offsets_span(a.value_offsets())
        }
        DataType::Utf8View => view_bytes(array.as_byte_view::<StringViewType>().views()),
        DataType::BinaryView => view_bytes(array.as_byte_view::<BinaryViewType>().views()),
        t => match t.primitive_width() {
            Some(width) => len.saturating_mul(width as u64),
            None => array.get_array_memory_size() as u64,
        },
    };
    bytes.saturating_add(validity)
}

/// The bytes between the first and last of a slice's `offsets`.
fn offsets_span<T: Copy + Into<i64>>(offsets: &[T]) -> u64 {
    match (offsets.first(), offsets.last()) {
        (Some(first), Some(last)) => u64::try_from((*last).into() - (*first).into()).unwrap_or(0),
        _ => 0,
    }
}

/// The views of a view array (16 bytes each) and the bytes of the values longer than the 12 a view
/// holds inline.
fn view_bytes(views: &[u128]) -> u64 {
    views.iter().fold(0_u64, |sum, view| {
        // The low 32 bits of a view are its length.
        let len = u64::try_from(*view & u128::from(u32::MAX)).unwrap_or(0);
        sum + 16 + if len > 12 { len } else { 0 }
    })
}

/// `krishiv.query.maxScanBytes` of `config`: `None` when unset or zero (no limit).
fn scan_limit(config: &Config) -> Option<u64> {
    config
        .get(&QUERY_MAX_SCAN_BYTES)
        .and_then(|v| match v {
            ConfigValue::Size(n) => Some(*n),
            _ => None,
        })
        .filter(|n| *n > 0)
}

/// The scan limit a query runs under and the setting it comes from: the smaller of its resource
/// group's `perQueryScanLimit` (`group`) and `krishiv.query.maxScanBytes` of `config`.
pub(crate) fn scan_limit_of(config: &Config, group: Option<u64>) -> Option<(u64, &'static str)> {
    // The group's limit first: on a tie it is the one only an administrator can raise.
    [
        group.map(|n| (n, SETTING_GROUP_SCAN)),
        scan_limit(config).map(|n| (n, SETTING_SESSION_SCAN)),
    ]
    .into_iter()
    .flatten()
    .min_by_key(|(n, _)| *n)
}

/// Gives `query` (row `id` of session `session`) the read budget of `krishiv.query.maxScanBytes`
/// in `config`, when it has one ([`QueryContext::read_budget`]): its scans read through contexts
/// forked for this execution (`IoContext::charging`), so every byte this query reads from storage
/// is charged to it and no other execution's (one analyzed frame collected twice at once is two
/// budgets), its remote tasks' bytes too as each task ends, and the first charge past the limit
/// cancels the query with
/// [`CancelReason::ScanLimit`] (`KRISHIV_QUERY_SCAN_LIMIT`). `fixed` is the limit its admission
/// fixed (a resource group's `perQueryScanLimit`): the smaller of the two holds, so the session
/// can lower it but not raise it. Holds the query and the history weakly: the budget lives in
/// the query.
pub(crate) fn watch_scan_bytes(
    query: &Arc<QueryContext>,
    config: &Config,
    fixed: Option<u64>,
    history: &Arc<QueryHistory>,
    session: &str,
    id: &str,
) {
    let Some((limit, setting)) = scan_limit_of(config, fixed) else {
        return;
    };
    let (weak_query, weak_history) = (Arc::downgrade(query), Arc::downgrade(history));
    let (session, id): (Arc<str>, Arc<str>) = (session.into(), id.into());
    let budget = krishiv_io::ReadBudget::new(
        limit,
        Box::new(move |read| {
            let (Some(query), Some(history)) = (weak_query.upgrade(), weak_history.upgrade())
            else {
                return;
            };
            let error = scan_limit_error(&id, read, limit, setting);
            apply_error(
                &query,
                CancelReason::ScanLimit,
                error,
                &history,
                &session,
                &id,
            );
        }),
    );
    query.set_read_budget(budget);
}

/// A query's deadline.
struct Deadline {
    at: Instant,
    /// Insertion order: equal instants keep their order.
    seq: u64,
    query: Weak<QueryContext>,
    limit: TimeLimit,
    session: Arc<str>,
    id: Arc<str>,
}

impl PartialEq for Deadline {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}

impl Eq for Deadline {}

impl PartialOrd for Deadline {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Deadline {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.at, self.seq).cmp(&(other.at, other.seq))
    }
}

/// The deadlines of one runtime's queries and the one task that fires them:
/// a min-heap of `(instant, query)` with the queries held weakly, so a
/// deadline never keeps a query alive. A new deadline earlier than the
/// heap's head wakes the task; a query that ended is skipped when its
/// deadline comes, and every [`SWEEP_EVERY`] additions drop the entries of
/// ended queries, so a long limit does not let them pile up. The task holds
/// the heap weakly and is aborted when the runtime drops.
pub(crate) struct Deadlines {
    shared: Arc<Shared>,
    wake: Arc<Notify>,
    task: TaskHandle,
}

/// Additions between two sweeps of ended queries' deadlines.
const SWEEP_EVERY: u64 = 1024;

struct Shared {
    heap: Mutex<BinaryHeap<Reverse<Deadline>>>,
    seq: AtomicU64,
    history: Arc<QueryHistory>,
}

impl fmt::Debug for Deadlines {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pending = self
            .shared
            .heap
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("Deadlines")
            .field("pending", &pending)
            .finish_non_exhaustive()
    }
}

impl Deadlines {
    /// Starts the timer task on `executor`.
    pub(crate) fn start(executor: &dyn Executor, history: Arc<QueryHistory>) -> Self {
        let shared = Arc::new(Shared {
            heap: Mutex::new(BinaryHeap::new()),
            seq: AtomicU64::new(0),
            history,
        });
        let wake = Arc::new(Notify::new());
        let task = executor.spawn(
            WorkloadClass::Background,
            Box::pin(run(Arc::downgrade(&shared), Arc::clone(&wake))),
        );
        Self { shared, wake, task }
    }

    /// Cancels `query` with `KRISHIV_QUERY_TIMEOUT` once `limit` has passed
    /// from now, unless it ended first.
    pub(crate) fn add(&self, query: &Arc<QueryContext>, limit: TimeLimit, session: &str, id: &str) {
        let at = TokioClock.now() + limit.after;
        let seq = self.shared.seq.fetch_add(1, Ordering::Relaxed);
        let deadline = Deadline {
            at,
            seq,
            query: Arc::downgrade(query),
            limit,
            session: Arc::from(session),
            id: Arc::from(id),
        };
        let mut heap = self
            .shared
            .heap
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if seq % SWEEP_EVERY == SWEEP_EVERY - 1 {
            heap.retain(|Reverse(d)| d.query.strong_count() > 0);
        }
        let earliest = heap.peek().is_none_or(|Reverse(head)| at < head.at);
        heap.push(Reverse(deadline));
        drop(heap);
        if earliest {
            // A stored permit if the task is not waiting yet: it re-reads
            // the heap before it sleeps again.
            self.wake.notify_one();
        }
    }
}

impl Drop for Deadlines {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The timer task: holds the heap weakly (the runtime's [`Deadlines`] owns
/// it) and the wake-up strongly; it ends when the heap is gone or when it is
/// aborted.
async fn run(shared: Weak<Shared>, wake: Arc<Notify>) {
    loop {
        let Some(s) = shared.upgrade() else {
            return;
        };
        let now = TokioClock.now();
        let mut due = Vec::new();
        let next = {
            let mut heap = s.heap.lock().unwrap_or_else(PoisonError::into_inner);
            while heap.peek().is_some_and(|Reverse(d)| d.at <= now) {
                if let Some(Reverse(d)) = heap.pop() {
                    due.push(d);
                }
            }
            heap.peek().map(|Reverse(d)| d.at)
        };
        for d in due {
            if let Some(query) = d.query.upgrade() {
                apply(
                    &query,
                    CancelReason::Timeout,
                    Some(d.limit),
                    &s.history,
                    &d.session,
                    &d.id,
                );
            }
        }
        // Not held while waiting: only the runtime keeps the heap alive.
        drop(s);
        let notified = wake.notified();
        match next.map(|at| TokioClock.sleep_until(at)) {
            Some(Ok(sleep)) => {
                futures::future::select(Box::pin(notified), sleep).await;
            }
            // No deadline (or no timer to sleep on): wait for one to arrive.
            Some(Err(_)) | None => notified.await,
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_exec::{ExecutorConfig, TokioExecutor};

    use super::*;

    /// Dropping the runtime's deadlines ends the timer task: nothing it
    /// holds keeps the heap alive, and the task is aborted.
    #[test]
    fn dropping_the_deadlines_stops_the_timer() {
        let executor = TokioExecutor::new(&ExecutorConfig::default()).unwrap();
        let deadlines = Deadlines::start(&*executor, Arc::new(QueryHistory::default()));
        let heap = Arc::downgrade(&deadlines.shared);
        let wake = Arc::downgrade(&deadlines.wake);
        drop(deadlines);
        let until = Instant::now() + Duration::from_secs(10);
        while wake.upgrade().is_some() {
            assert!(
                Instant::now() < until,
                "the timer task outlived its deadlines"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(heap.upgrade().is_none());
    }

    fn bytes_of(array: arrow_array::ArrayRef) -> u64 {
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "c",
            array.data_type().clone(),
            true,
        )]);
        delivered_bytes(&arrow_array::RecordBatch::try_new(Arc::new(schema), vec![array]).unwrap())
    }

    /// A slice counts its own rows, not the buffers behind it.
    #[test]
    fn delivered_bytes_counts_the_slice_not_the_buffers() {
        use arrow_array::{Array as _, Int64Array, StringArray};
        let ints: arrow_array::ArrayRef = Arc::new(Int64Array::from_iter_values(0..1000));
        assert_eq!(bytes_of(Arc::clone(&ints)), 8000);
        assert_eq!(bytes_of(ints.slice(0, 10)), 80);
        let strings: arrow_array::ArrayRef =
            Arc::new(StringArray::from_iter_values((0..100).map(|_| "abcd")));
        // 4 offset bytes + 4 value bytes per row.
        assert_eq!(bytes_of(Arc::clone(&strings)), 800);
        assert_eq!(bytes_of(strings.slice(10, 5)), 40);
    }

    #[test]
    fn offsets_span_is_the_distance_between_first_and_last() {
        assert_eq!(offsets_span::<i32>(&[]), 0);
        assert_eq!(offsets_span(&[4_i32, 9, 20]), 16);
        assert_eq!(offsets_span(&[4_i64, 4]), 0);
    }

    /// 16 bytes a view, and the bytes of a value past the 12 a view holds inline.
    #[test]
    fn view_bytes_adds_only_values_longer_than_twelve() {
        let short = 5_u128;
        let long = 40_u128;
        assert_eq!(view_bytes(&[short, long]), 16 + 16 + 40);
        assert_eq!(view_bytes(&[]), 0);
    }

    /// A nested column falls back to its buffers.
    #[test]
    fn a_nested_column_counts_its_buffers() {
        use arrow_array::{Array as _, ListArray, types::Int32Type};
        let list: arrow_array::ArrayRef =
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                (0..10).map(|i| Some(vec![Some(i), Some(i)])),
            ));
        assert_eq!(
            bytes_of(Arc::clone(&list)),
            list.get_array_memory_size() as u64
        );
    }
}
