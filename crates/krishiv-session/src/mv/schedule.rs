// SPDX-License-Identifier: Apache-2.0
//! `REFRESH EVERY`: one task per engine runtime that refreshes views when their interval has passed.
//!
//! A view is due one interval after the start of its newest refresh, whatever asked for that refresh and
//! however it ended; the history says when that was, so the cadence survives a restart. Refreshes that were
//! missed (the server was down, or one took longer than the interval) are made up by one, not by one each.
//! Of the servers over one store, one at a time runs the schedule (`mv/lease.rs`).
//! A refresh runs in a session of its own, as the view's owner, and goes through `MvRefresher` like any other.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use krishiv_common::config::{ConfigValue, IVM_MIN_REFRESH_INTERVAL};
use krishiv_common::error::{KrishivError, KrishivMvRefreshIntervalTooShort};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_exec::{TaskHandle, WorkloadClass};
use krishiv_types::interval_parse::{Calendar, parse_string};
use tokio::sync::oneshot;
use tokio::task::{AbortHandle, JoinSet};

use crate::mv::data_time::now_us;
use crate::mv::lease::Lease;
use crate::mv::refresh::{quoted, unsupported};
use crate::mv::refresher::MvRefresher;
use crate::mv::store::{MvEntry, MvName, MvOwner, MvStorage};
use crate::runtime::EngineRuntime;
use crate::session::Session;
use crate::store::CatalogStore;

/// How many scheduled refreshes run at once. The others wait, the longest due first.
const MOST_AT_ONCE: usize = 4;

/// The longest and shortest pause between two looks at the views.
const LONGEST_PAUSE: Duration = Duration::from_secs(5);
const SHORTEST_PAUSE: Duration = Duration::from_millis(20);

/// What a principal that the schedule acts for has in [`Principal::definer_for`]: it holds only what is
/// granted to its own name.
const SCHEDULER: &str = "scheduler";

const DAY_US: i64 = 86_400_000_000;

/// Opens the session that a view's owner refreshes it in: under the policy that owner's own sessions have.
pub type OwnerSessions = dyn Fn(Principal) -> Result<Session, KrishivError> + Send + Sync;

/// The running schedule of an engine runtime ([`Session::start_view_schedule`]). Dropping it stops the
/// schedule and cancels the refreshes it started; [`Self::stop`] also waits for them to end.
#[derive(Debug)]
pub struct ViewSchedule {
    stop: oneshot::Sender<()>,
    task: TaskHandle,
}

impl ViewSchedule {
    /// Cancels the running scheduled refreshes, starts no more, and returns when they have ended. A
    /// cancelled refresh leaves the view as it was, as a crash would.
    pub async fn stop(self) {
        drop(self.stop);
        // The task ends by itself; a panic in it has nothing left to stop.
        let _ = self.task.await;
    }
}

impl Session {
    /// Starts refreshing the views of this session's engine runtime that were created with
    /// `REFRESH EVERY`, until the returned handle is dropped. Such views can be created only while a
    /// schedule runs. `sessions` opens the session of each refresh, for the view's owner.
    ///
    /// The schedule keeps the engine runtime alive.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the runtime already has a running schedule.
    pub fn start_view_schedule(
        &self,
        sessions: Arc<OwnerSessions>,
    ) -> Result<ViewSchedule, KrishivError> {
        let runtime = Arc::clone(self.runtime());
        if runtime.mvs.scheduled.swap(true, Ordering::AcqRel) {
            return Err(unsupported(
                "a second schedule of materialized views on one engine",
            ));
        }
        let (stop, stopped) = oneshot::channel();
        let schedule = Schedule {
            on: Scheduled(Arc::clone(&runtime)),
            sessions,
            due: HashMap::new(),
            running: HashMap::new(),
            tasks: JoinSet::new(),
            lease: Lease::new(),
        };
        let task = runtime
            .executor()
            .spawn(WorkloadClass::Background, Box::pin(schedule.run(stopped)));
        Ok(ViewSchedule { stop, task })
    }

    /// Whether a view of this session's engine runtime was created with `REFRESH EVERY`.
    ///
    /// # Errors
    /// The records of the views cannot be read.
    pub fn has_scheduled_views(&self) -> Result<bool, KrishivError> {
        let views = self.runtime().mvs.store.list()?;
        Ok(views.iter().any(|v| v.entry.definition.every.is_some()))
    }

    /// Checks the interval `every` of a new view.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when nothing would refresh the view, and
    /// `KRISHIV_MV_REFRESH_INTERVAL_TOO_SHORT`.
    pub(super) fn check_schedule(&self, every: &str) -> Result<(), KrishivError> {
        let runtime = self.runtime();
        if !runtime.mvs.scheduled.load(Ordering::Acquire) {
            return Err(unsupported(
                "REFRESH EVERY on a materialized view where no refresh schedule runs",
            ));
        }
        let (interval, _) = parse_string(every)?;
        let minimum = minimum(runtime);
        if next_due(0, interval, Duration::ZERO) < micros(minimum) {
            return Err(KrishivMvRefreshIntervalTooShort {
                interval: every.to_owned(),
                minimum: ConfigValue::Duration(minimum).to_string(),
            }
            .into());
        }
        Ok(())
    }
}

/// Marks its runtime as having a schedule for as long as it lives.
struct Scheduled(Arc<EngineRuntime>);

impl Drop for Scheduled {
    fn drop(&mut self) {
        self.0.mvs.scheduled.store(false, Ordering::Release);
    }
}

/// When a view is due, for the view with this id.
struct Due {
    id: String,
    at_us: i64,
    /// When this was worked out. Later than now: the clock was set back since.
    from_us: i64,
    /// The start of the view's newest refresh at that time.
    newest: Option<i64>,
}

struct Schedule {
    on: Scheduled,
    sessions: Arc<OwnerSessions>,
    /// The next time to look at a view's history. A refresh somebody else asked for since only makes the
    /// view due later, so the history is read again when this time has come, not at every look.
    due: HashMap<MvName, Due>,
    running: HashMap<MvName, AbortHandle>,
    tasks: JoinSet<()>,
    lease: Lease,
}

impl Schedule {
    async fn run(mut self, mut stopped: oneshot::Receiver<()>) {
        let pause = (minimum(&self.on.0) / 10).clamp(SHORTEST_PAUSE, LONGEST_PAUSE);
        loop {
            while self.tasks.try_join_next().is_some() {}
            self.running.retain(|_, task| !task.is_finished());
            if let Err(e) = self.look(now_us()) {
                tracing::warn!(target: "krishiv::mv", error = %e,
                    "cannot read which materialized views to refresh");
            }
            // Sent or dropped, the other end wants no more refreshes.
            if tokio::time::timeout(pause, &mut stopped).await.is_ok() {
                break;
            }
        }
        self.tasks.shutdown().await;
        // A refresh's run on its saved state ends on its own, shortly after it was told to. Until then it can
        // commit, so the lease stays.
        let runs = Arc::clone(&self.on.0);
        let ended = async {
            for view in self.running.keys() {
                drop(runs.mvs.writing_of(view).await);
            }
        };
        tokio::pin!(ended);
        while tokio::time::timeout(pause, &mut ended).await.is_err() {
            if let Err(e) = self.lease.hold(&*runs.mvs.store, now_us()) {
                tracing::warn!(target: "krishiv::mv", error = %e,
                    "the lease of the refresh schedule was not renewed");
            }
        }
        self.lease.release(&*self.on.0.mvs.store, now_us());
    }

    /// Starts what is due, unless another server runs the schedule or this one is shutting down. While it
    /// shuts down it keeps the lease, for the refreshes that still run.
    fn look(&mut self, now: i64) -> Result<(), KrishivError> {
        if self.lease.hold(&*self.on.0.mvs.store, now)? && !self.on.0.is_draining() {
            self.start_due(now)?;
        }
        Ok(())
    }

    /// Starts the refreshes that are due at `now`, as many as there is room for.
    fn start_due(&mut self, now: i64) -> Result<(), KrishivError> {
        let minimum = minimum(&self.on.0);
        let mut ready = Vec::new();
        let views = self.on.0.mvs.store.list()?;
        self.due
            .retain(|name, _| views.iter().any(|v| v.entry.name == *name));
        for view in views {
            let entry = view.entry;
            let Some(every) = &entry.definition.every else {
                continue;
            };
            if self.running.contains_key(&entry.name) {
                continue;
            }
            let known =
                (self.due.get(&entry.name)).filter(|d| d.id == entry.id && d.from_us <= now);
            if known.is_some_and(|d| now < d.at_us) {
                continue;
            }
            // Somebody refreshes it right now. The history tells when that began once it has ended.
            if self.on.0.mvs.lock_of(&entry.name).try_lock().is_err() {
                continue;
            }
            let interval = match parse_string(every) {
                Ok((interval, _)) => interval,
                Err(e) => {
                    tracing::warn!(target: "krishiv::mv", view = %quoted(&entry.name), error = %e,
                        "the refresh interval of a materialized view cannot be read");
                    continue;
                }
            };
            let newest = match self.on.0.mvs.store.history(&entry.name) {
                Ok(history) => history.last().map(|r| r.started_us),
                Err(e) => {
                    tracing::warn!(target: "krishiv::mv", view = %quoted(&entry.name), error = %e,
                        "the refresh history of a materialized view cannot be read");
                    continue;
                }
            };
            let at_us = match (known, newest) {
                // Nobody refreshed it since: its time has come.
                (Some(known), newest) if known.newest == newest => known.at_us,
                // A clock that was set back must not put the next refresh off until it has caught up.
                (_, Some(newest)) => next_due(newest.min(now), interval, minimum),
                (_, None) => now,
            };
            if now < at_us {
                let due = Due {
                    id: entry.id,
                    at_us,
                    from_us: now,
                    newest,
                };
                self.due.insert(entry.name, due);
            } else {
                ready.push((at_us, next_due(now, interval, minimum), newest, entry));
            }
        }
        ready.sort_by_key(|(at_us, ..)| *at_us);
        let room = MOST_AT_ONCE.saturating_sub(self.running.len());
        for (_, next, newest, entry) in ready.into_iter().take(room) {
            // Also for an attempt that ends before it can write a history record: it is not made again at
            // every look.
            let due = Due {
                id: entry.id.clone(),
                at_us: next,
                from_us: now,
                newest,
            };
            self.due.insert(entry.name.clone(), due);
            let name = entry.name.clone();
            let sessions = Arc::clone(&self.sessions);
            let task = self.tasks.spawn(async move {
                let view = quoted(&entry.name);
                if let Err(e) = refresh(&*sessions, entry, newest).await {
                    tracing::warn!(target: "krishiv::mv", view = %view, error = %e,
                        "a scheduled refresh of a materialized view failed");
                }
            });
            self.running.insert(name, task);
        }
        Ok(())
    }
}

/// Closes the session of a refresh when the refresh ends or is cancelled.
struct Opened(Session);

impl Drop for Opened {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Whether the table of the view was dropped after the schedule read the view's record. After a restart the
/// catalog does not know the table either, but its files are still there. A view whose first refresh failed
/// before it made the table has no files to miss.
fn table_dropped(session: &Session, entry: &MvEntry) -> bool {
    let [_, namespace, table] = entry.name.as_slice() else {
        return false;
    };
    if entry.table_id.is_none() {
        return false;
    }
    let MvStorage::Lake { location, .. } = &entry.storage;
    let files = url::Url::parse(location)
        .ok()
        .and_then(|url| url.to_file_path().ok());
    session
        .state
        .catalog
        .store
        .table(namespace, table)
        .is_none()
        && files.is_some_and(|dir| matches!(dir.try_exists(), Ok(false)))
}

/// Refreshes the view of `entry` as its owner, who needs the rights that the statement does. Does nothing for a
/// view that was dropped, or refreshed since its newest refresh started at `newest`.
async fn refresh(
    sessions: &OwnerSessions,
    entry: MvEntry,
    newest: Option<i64>,
) -> Result<(), KrishivError> {
    let opened = Opened(sessions(owner(&entry.owner))?);
    let session = &opened.0;
    if table_dropped(session, &entry) {
        return Ok(());
    }
    if !session.owns(&entry) {
        return Err(unsupported(
            "a scheduled refresh for an owner that this server opens no session for",
        ));
    }
    let definition = &entry.definition;
    // The query's names are read from where the view was created.
    let mut position = vec![definition.current_catalog.clone()];
    position.extend(definition.current_namespace.iter().cloned());
    session
        .sql(&format!("USE {}", quoted(&position)))
        .await?
        .collect()
        .await?;
    let statement = format!("REFRESH MATERIALIZED VIEW {}", quoted(&entry.name));
    session.authorize_as(&statement).await?;
    MvRefresher::new(session.clone())
        .refresh_due(&entry, newest)
        .await?;
    Ok(())
}

/// The principal that the schedule acts as for `owner`.
fn owner(owner: &MvOwner) -> Principal {
    let kind = if owner.service {
        PrincipalKind::Service
    } else {
        PrincipalKind::User
    };
    let mut principal = Principal::new(owner.name.clone(), kind);
    principal.tenant.clone_from(&owner.tenant);
    principal.definer_for = Some(SCHEDULER.to_owned());
    principal
}

fn minimum(runtime: &EngineRuntime) -> Duration {
    runtime
        .current_config()
        .get(&IVM_MIN_REFRESH_INTERVAL)
        .and_then(ConfigValue::as_duration)
        .unwrap_or_default()
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// One `interval` after `last`, but at least `minimum` after it. Months are calendar months in UTC.
fn next_due(last: i64, interval: Calendar, minimum: Duration) -> i64 {
    krishiv_kernels::datetime::add_months_to_timestamp(last, i64::from(interval.months), None)
        .unwrap_or(i64::MAX)
        .saturating_add(i64::from(interval.days).saturating_mul(DAY_US))
        .saturating_add(interval.micros)
        .max(last.saturating_add(micros(minimum)))
}

#[cfg(test)]
mod tests;
