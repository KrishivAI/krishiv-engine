// SPDX-License-Identifier: Apache-2.0
//! [`Session::subscribe`]: a consumer's cursor over one Delta table's changelog
//! (design 0.4-S19), its commits read one at a time as the consumer asks.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use krishiv_common::config::{ConfigValue, SUBSCRIBE_RETENTION};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_delta::cdf::{Commit, Position, Since, SnapshotChanges, Subscription};
use krishiv_connectors_delta::table::DeltaTable;
use krishiv_exec::CancellationToken;
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_sql::ast::{DdlName, DeltaTarget};

use super::delta_writes::is_delta_path;
use super::*;
use crate::delta::DELTA;
use crate::delta::columns_of;
use crate::session::RecordBatchStream;

/// One commit of a subscribed table.
#[derive(Debug)]
pub struct ChangeCommit {
    /// The token to resume after once these rows are processed.
    pub position: String,
    /// Whether this is the last part of the commit: only then may `position` be resumed from.
    /// A commit, and the current state of a table (`since = "full"`), arrive in parts.
    pub complete: bool,
    /// The changed rows, in the change data feed's columns.
    pub batches: Vec<RecordBatch>,
}

/// A consumer's cursor over one table's changelog. Its position is the client's: nothing is kept
/// on the server after it is dropped.
#[derive(Debug)]
pub struct TableSubscription {
    session: Session,
    /// What `Select` is asked on again before each part.
    target: Target,
    inner: Subscription,
    /// The commit whose parts are being delivered.
    open: Option<OpenCommit>,
    /// The current state still to deliver, before the commits after it.
    snapshot: Option<Snapshot>,
    cancel: Arc<CancellationToken>,
}

/// What a subscription reads, as the access policy names it.
#[derive(Debug)]
enum Target {
    Table(Securable),
    /// A root named by path, qualified.
    Path(String),
}

/// A commit part way through its delivery.
#[derive(Debug)]
struct OpenCommit {
    commit: Commit,
    /// Read ahead, so that the last part is known to be the last.
    next: RecordBatch,
}

/// The rows of the table at the subscription's first position, part by part.
struct Snapshot {
    changes: SnapshotChanges,
    rows: RecordBatchStream,
    /// Read ahead, so that the last part is known to be the last. `None` once a read failed
    /// or was abandoned: rows are lost then, so the subscription cannot go on.
    next: Option<RecordBatch>,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("changes", &self.changes)
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    /// The next part with rows.
    async fn read(&mut self) -> Result<Option<RecordBatch>, KrishivError> {
        while let Some(batch) = self.rows.next().await {
            let batch = batch?;
            if batch.num_rows() > 0 {
                return self.changes.inserts(&batch).map(Some);
            }
        }
        Ok(None)
    }
}

impl Drop for TableSubscription {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl TableSubscription {
    /// Where the subscription stands; `None` until the current state it started from has been
    /// delivered.
    #[must_use]
    pub fn position(&self) -> Option<String> {
        self.snapshot
            .is_none()
            .then(|| self.inner.position().to_string())
    }

    /// The next part of a commit that changed rows, or `None` when the consumer has caught up
    /// (ask again later). Writers never wait for a subscriber.
    ///
    /// After an error the parts already received of an incomplete commit are delivered again;
    /// after an error in the current state (`since = "full"`), subscribe again.
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` once the session is closed;
    /// `KRISHIV_INSUFFICIENT_PERMISSIONS` once `Select` is revoked, and the refusal of a table
    /// that gained a row filter or column mask; `KRISHIV_SUBSCRIPTION_EXPIRED` when the log no
    /// longer holds the next commit, or the table was rolled back or replaced; and the change
    /// feed's errors.
    pub async fn next_commit(&mut self) -> Result<Option<ChangeCommit>, KrishivError> {
        self.session.check_open()?;
        authorize(&self.session, &self.target).await?;
        if let Some(snapshot) = &mut self.snapshot {
            let Some(part) = snapshot.next.take() else {
                return Err(InternalError {
                    message: "reading the current state failed: subscribe again".to_owned(),
                }
                .into());
            };
            let next = snapshot.read().await?;
            self.inner.check_current().await?;
            snapshot.next = next;
            let complete = snapshot.next.is_none();
            if complete {
                self.snapshot = None;
            }
            return Ok(Some(ChangeCommit {
                position: self.inner.position().to_string(),
                complete,
                batches: vec![part],
            }));
        }
        // Out of `self` while reading: a failed read drops it, and the position has not moved.
        let open = match self.open.take() {
            Some(open) => open,
            None => {
                let Some(mut commit) = self.inner.next().await? else {
                    return Ok(None);
                };
                let Some(next) = commit.next_batch(&mut self.inner).await? else {
                    return Err(InternalError {
                        message: "a changed commit without rows".to_owned(),
                    }
                    .into());
                };
                OpenCommit { commit, next }
            }
        };
        let OpenCommit {
            mut commit,
            next: part,
        } = open;
        let position = commit.position().to_string();
        let next = commit.next_batch(&mut self.inner).await?;
        let complete = next.is_none();
        self.open = next.map(|next| OpenCommit { commit, next });
        Ok(Some(ChangeCommit {
            position,
            complete,
            batches: vec![part],
        }))
    }
}

/// `Select` now: a grant, row filter or mask may have changed since the last part.
async fn authorize(session: &Session, target: &Target) -> Result<(), KrishivError> {
    let (select, class) = (Privilege::Select, StatementClass::Read);
    match target {
        Target::Table(table) => {
            session.authorize_privilege(table, select, class).await?;
        }
        Target::Path(qualified) => match qualified.strip_prefix("file:") {
            Some(local) => {
                let local = krishiv_exec::files::native_path(local);
                session.authorize_path(&local, &[select], class).await?;
            }
            None => {
                let path = OptionValue::from_user("path", qualified.clone());
                session
                    .authorize_privilege(&Securable::Path(path), select, class)
                    .await?;
            }
        },
    }
    Ok(())
}

impl Session {
    /// Subscribes to the changelog of the Delta table `relation` (a table name, or
    /// `` delta.`path` ``). `since` is `"full"` or empty (the current rows as inserts, then the
    /// later commits), `"latest"` (only later commits) or a position a previous
    /// subscription returned. `retention` overrides `krishiv.subscribe.retention`.
    ///
    /// Delivery is at least once: a consumer that resumes from the last position it processed
    /// may see the commit after it again.
    ///
    /// # Errors
    /// The name's errors and `TABLE_OR_VIEW_NOT_FOUND`; `DELTA_TABLE_ONLY_OPERATION` for another
    /// format; `KRISHIV_INSUFFICIENT_PERMISSIONS` without `Select`, and the refusal of a table
    /// with a row filter or column mask; `KRISHIV_SUBSCRIPTION_EXPIRED` for a position that
    /// cannot be resumed and for a table without `delta.enableChangeDataFeed`.
    pub async fn subscribe(
        &self,
        relation: &str,
        since: &str,
        retention: Option<Duration>,
    ) -> Result<TableSubscription, KrishivError> {
        let full = since.is_empty() || since.eq_ignore_ascii_case("full");
        let since = if full || since.eq_ignore_ascii_case("latest") {
            Since::Latest
        } else {
            Since::Position(since.parse::<Position>()?)
        };
        let env = self.query_env();
        let retention = retention
            .or_else(|| {
                env.config
                    .get(&SUBSCRIBE_RETENTION)
                    .and_then(ConfigValue::as_duration)
            })
            .unwrap_or(Duration::from_secs(24 * 60 * 60));
        let object = krishiv_sql::parse_multipart_identifier(
            relation,
            &krishiv_sql::ParserOptions::default(),
        )?;
        let parts: Vec<String> = object.parts.iter().map(|p| p.value.clone()).collect();
        let written = DdlName::Parts(object);
        let name = self.table_name(&written, &env)?;
        // A root named by path is checked by `delta_command_table`; a table name is checked
        // here, before the catalog answers anything about it (no statement does it for us).
        let by_path = matches!(parts.as_slice(), [format, path]
            if format.eq_ignore_ascii_case(DELTA)
                && is_delta_path(path)
                && self.state.catalog.store.table(&name.namespace, &name.name).is_none()
                && !self.temp_entry_of(&name, &env));
        let target = match parts.as_slice() {
            [_, path] if by_path => Target::Path(self.qualify_path(path)?),
            _ => {
                let table = Securable::Table(TableIdent {
                    catalog: crate::catalog::CATALOG.to_owned(),
                    namespace: vec![name.namespace.clone()],
                    name: name.name.clone(),
                });
                self.authorize_privilege(&table, Privilege::Select, StatementClass::Read)
                    .await?;
                Target::Table(table)
            }
        };
        let found = self
            .delta_command_table(
                &DeltaTarget::Table(written),
                "subscribe",
                Privilege::Select,
                StatementClass::Read,
                &env,
            )
            .await?;
        let (engine, cancel) = env.catalog.delta.long_lived_engine(&found.source)?;
        let pinned = engine.clone();
        let inner = Subscription::open(engine, since, retention).await?;
        let snapshot = if full {
            // The pinned version is scanned directly: a session refuses Delta time travel.
            let version = inner.position().version();
            let table = Arc::new(DeltaTable::open(pinned, Some(version), &env.config).await?);
            let columns = columns_of(&table)?;
            let (hidden, entry) = self
                .state
                .catalog
                .put_hidden_provider(columns.clone(), table);
            let changes = inner.snapshot().await?;
            let rows = self
                .hidden_frame(&hidden, entry, &columns)
                .execute_stream()
                .await?;
            let mut snapshot = Snapshot {
                changes,
                rows,
                next: None,
            };
            // An empty table has no current state to deliver: its position stands at once.
            snapshot.next = snapshot.read().await?;
            // The scan opened the path again: a table replaced meanwhile is not delivered.
            inner.check_current().await?;
            snapshot.next.is_some().then_some(snapshot)
        } else {
            None
        };
        Ok(TableSubscription {
            session: self.clone(),
            target,
            inner,
            open: None,
            snapshot,
            cancel,
        })
    }
}
