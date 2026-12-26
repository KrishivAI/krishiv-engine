// SPDX-License-Identifier: Apache-2.0
//! [`Session::subscribe`]: a consumer's cursor over one Delta table's changelog
//! (design 0.4-S19), its commits read one at a time as the consumer asks.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use krishiv_common::config::{ConfigValue, SUBSCRIBE_RETENTION};
use krishiv_connectors_delta::cdf::{Position, Since, SnapshotChanges, Subscription};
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
    /// The current state of a table (`since = "full"`) arrives in parts.
    pub complete: bool,
    /// The changed rows, in the change data feed's columns.
    pub batches: Vec<RecordBatch>,
}

/// A consumer's cursor over one table's changelog. Its position is the client's: nothing is kept
/// on the server after it is dropped.
#[derive(Debug)]
pub struct TableSubscription {
    session: Session,
    /// What `Select` is asked on again before each commit; `None` for a table named by path,
    /// whose root was checked when the subscription opened.
    table: Option<Securable>,
    inner: Subscription,
    /// The current state still to deliver, before the commits after it.
    snapshot: Option<Snapshot>,
    cancel: Arc<CancellationToken>,
}

/// The rows of the table at the subscription's first position, part by part.
struct Snapshot {
    changes: SnapshotChanges,
    rows: RecordBatchStream,
    /// Read ahead, so that the last part is known to be the last.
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

    /// The next commit that changed rows, or `None` when the consumer has caught up (ask again
    /// later). Writers never wait for a subscriber.
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` once the session is closed;
    /// `KRISHIV_INSUFFICIENT_PERMISSIONS` once `Select` is revoked;
    /// `KRISHIV_SUBSCRIPTION_EXPIRED` when the log no longer holds the next commit, or the
    /// table was rolled back or replaced; and the change feed's errors.
    pub async fn next_commit(&mut self) -> Result<Option<ChangeCommit>, KrishivError> {
        self.session.check_open()?;
        if let Some(table) = &self.table {
            self.session
                .authorize_privilege(table, Privilege::Select, StatementClass::Read)
                .await?;
        }
        if let Some(snapshot) = &mut self.snapshot {
            let part = match snapshot.next.take() {
                Some(part) => Some(part),
                None => snapshot.read().await?,
            };
            if let Some(part) = part {
                snapshot.next = snapshot.read().await?;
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
            self.snapshot = None;
        }
        let Some(mut commit) = self.inner.next().await? else {
            return Ok(None);
        };
        let position = commit.position().to_string();
        let mut batches = Vec::new();
        while let Some(batch) = commit.next_batch().await? {
            batches.push(batch);
        }
        Ok(Some(ChangeCommit {
            position,
            complete: true,
            batches,
        }))
    }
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
        let table = (!by_path).then(|| {
            Securable::Table(TableIdent {
                catalog: crate::catalog::CATALOG.to_owned(),
                namespace: vec![name.namespace.clone()],
                name: name.name.clone(),
            })
        });
        if let Some(table) = &table {
            self.authorize_privilege(table, Privilege::Select, StatementClass::Read)
                .await?;
        }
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
            Some(Snapshot {
                changes,
                rows,
                next: None,
            })
        } else {
            None
        };
        Ok(TableSubscription {
            session: self.clone(),
            table,
            inner,
            snapshot,
            cancel,
        })
    }
}
