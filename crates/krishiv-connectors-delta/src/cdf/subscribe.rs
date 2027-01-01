// SPDX-License-Identifier: Apache-2.0
//! Reading a table's changelog commit by commit for a push subscription (design S19, ADR 0018).
//!
//! The unit is one table commit that changed rows: its [`Position`] and its change-feed batches,
//! in commit order. The reader pulls one batch at a time, so a large commit is never held in
//! memory and a slow consumer never blocks the table's writers. The position moves only when the
//! consumer asks past a commit's last batch; a consumer resumes from the last [`Position`] it
//! processed, so delivery is at least once.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::SchemaRef;
use delta_kernel::Snapshot;
use krishiv_common::error::{ErrorClass, InternalError, KrishivError, KrishivSubscriptionExpired};

use super::bounds::ChangeRange;
use super::read::{CHANGE_COLUMNS, ChangeBatches, ChangeFeed, ENABLE_KEY, conform_columns};
use crate::engine::DeltaEngine;
use crate::features::snapshot_error;
use crate::table::hadoop_path;

/// The token format this build writes and reads.
const PREFIX: &str = "ks1";

/// A place in one table's changelog: everything up to and including `version` was delivered.
///
/// Its text form is opaque to clients: `ks1:<version>:<table id>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    table_id: String,
    version: u64,
}

impl Position {
    /// The table version of the position.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{PREFIX}:{}:{}", self.version, self.table_id)
    }
}

impl FromStr for Position {
    type Err = KrishivError;

    fn from_str(token: &str) -> Result<Self, KrishivError> {
        let mut parts = token.splitn(3, ':');
        let parsed = match (parts.next(), parts.next(), parts.next()) {
            (Some(PREFIX), Some(version), Some(id)) if !id.is_empty() => {
                version.parse().ok().map(|version| Self {
                    table_id: id.to_owned(),
                    version,
                })
            }
            _ => None,
        };
        parsed.ok_or_else(|| {
            refused(
                "the given position",
                "it is not a position token of this format",
            )
        })
    }
}

/// Where a subscription starts.
#[derive(Debug, Clone)]
pub enum Since {
    /// Only commits made after the subscription opens.
    Latest,
    /// The commits after a position a consumer processed.
    Position(Position),
}

/// One commit's changes, read batch by batch with [`Commit::next_batch`].
///
/// Dropping it before the end leaves the subscription's position where it was.
#[derive(Debug)]
pub struct Commit {
    /// The `latest` of its subscription when it was returned.
    ticket: Arc<()>,
    position: Position,
    /// The batch read to find that the commit changed rows.
    first: Option<RecordBatch>,
    /// `None` after the last batch, and after a failed or abandoned read.
    rows: Option<ChangeBatches>,
    complete: bool,
}

impl Commit {
    /// Where to resume once all of this commit's rows are processed.
    #[must_use]
    pub fn position(&self) -> &Position {
        &self.position
    }

    /// The next rows, in the change feed's columns ([`CHANGE_COLUMNS`] last). `None` after the
    /// last batch: that call moves `subscription`, the one that returned this commit, to
    /// [`Self::position`].
    ///
    /// # Errors
    /// As [`Subscription::next`], and an internal error for another subscription, or once the
    /// subscription has returned a newer commit. After an
    /// error of the read, or a call dropped before it finished, the
    /// commit cannot be read further; the position has not moved.
    pub async fn next_batch(
        &mut self,
        subscription: &mut Subscription,
    ) -> Result<Option<RecordBatch>, KrishivError> {
        if !Arc::ptr_eq(&self.ticket, &subscription.latest) {
            return Err(InternalError {
                message: "not the latest commit of this subscription".to_owned(),
            }
            .into());
        }
        if let Some(batch) = self.first.take() {
            return Ok(Some(batch));
        }
        if self.complete {
            return Ok(None);
        }
        // Put back only on success, so a lost batch can never be acknowledged.
        let Some(mut rows) = self.rows.take() else {
            return Err(InternalError {
                message: "this commit's read failed: ask the subscription for it again".to_owned(),
            }
            .into());
        };
        let batch = subscription.pull(&mut rows).await?;
        if batch.is_some() {
            self.rows = Some(rows);
        } else {
            self.complete = true;
            subscription.at = self.position.clone();
            subscription.resumed = false;
        }
        Ok(batch)
    }
}

/// One consumer's cursor over one table's changelog.
#[derive(Debug)]
pub struct Subscription {
    /// Held by the last commit returned: only that one may move the position.
    latest: Arc<()>,
    engine: DeltaEngine,
    name: String,
    at: Position,
    retention: Duration,
    /// Until the first commit after a resume has been checked against `retention`.
    resumed: bool,
}

/// What the latest snapshot says about the table.
struct Head {
    version: u64,
    table_id: String,
    feed_on: bool,
}

impl Subscription {
    /// Subscribes to the table at `engine`'s root. A resumed position whose next commit is older
    /// than `retention` is refused.
    ///
    /// # Errors
    /// The kernel's errors reading the log; `KRISHIV_SUBSCRIPTION_EXPIRED` for a position of
    /// another table (also one dropped and created again) or past the latest version (a
    /// rollback), and for a table without `delta.enableChangeDataFeed`.
    pub async fn open(
        engine: DeltaEngine,
        since: Since,
        retention: Duration,
    ) -> Result<Self, KrishivError> {
        let name = hadoop_path(engine.table_root());
        let head = head(&engine).await?;
        if !head.feed_on {
            return Err(refused(
                &name,
                &format!("the table has no changelog: set {ENABLE_KEY} = true"),
            ));
        }
        let (at, resumed) = match since {
            Since::Latest => (
                Position {
                    table_id: head.table_id.clone(),
                    version: head.version,
                },
                false,
            ),
            Since::Position(p) => (p, true),
        };
        let this = Self {
            latest: Arc::new(()),
            engine,
            name,
            at,
            retention,
            resumed,
        };
        this.check(&head)?;
        Ok(this)
    }

    /// Where the subscription stands.
    #[must_use]
    pub fn position(&self) -> &Position {
        &self.at
    }

    /// How the table's rows at the current position read as changes: what a subscription that
    /// starts from the current state delivers before the commits after it.
    ///
    /// # Errors
    /// The kernel's errors reading the log, and the change feed's at that version.
    pub async fn snapshot(&self) -> Result<SnapshotChanges, KrishivError> {
        let version = self.at.version;
        let v = as_i64(version)?;
        let range = ChangeRange::versions(v, Some(v));
        let schema = ChangeFeed::open(self.engine.clone(), range, None)
            .await?
            .schema();
        let root = self.engine.table_root().as_str().to_owned();
        let millis = self
            .engine
            .delta_blocking(move |e| -> Result<i64, KrishivError> {
                Snapshot::builder_for(&root)
                    .with_cancellation_token(e.kernel_cancellation())
                    .at_version(version)
                    .build(e)
                    .and_then(|s| s.get_timestamp(e))
                    .map_err(|err| snapshot_error(&err, &root))
            })
            .await??;
        Ok(SnapshotChanges {
            version: v,
            committed_us: millis.saturating_mul(1000),
            schema,
        })
    }

    /// The next commit that changed rows, `None` when the consumer has caught up (ask again
    /// later). Commits that change no rows are passed over.
    ///
    /// # Errors
    /// As [`Self::open`], and the change feed's errors. A commit the log no longer holds is
    /// `KRISHIV_SUBSCRIPTION_EXPIRED`. After an error the position has not moved.
    pub async fn next(&mut self) -> Result<Option<Commit>, KrishivError> {
        let head = head(&self.engine).await?;
        self.check(&head)?;
        let mut version = self.at.version;
        while version < head.version {
            version += 1;
            let mut rows = self.read(version).await?;
            let Some(first) = self.pull(&mut rows).await? else {
                continue;
            };
            if self.resumed {
                self.check_age(&first)?;
            }
            let position = Position {
                table_id: self.at.table_id.clone(),
                version,
            };
            self.latest = Arc::new(());
            return Ok(Some(Commit {
                ticket: Arc::clone(&self.latest),
                position,
                first: Some(first),
                rows: Some(rows),
                complete: false,
            }));
        }
        self.at.version = version;
        // Caught up: what comes next is new, not what the consumer was away from.
        self.resumed = false;
        Ok(None)
    }

    /// Checks that the path still holds the table of this subscription. For a caller that reads
    /// the table itself, as the current state is: the read resolves the path again.
    ///
    /// # Errors
    /// `KRISHIV_SUBSCRIPTION_EXPIRED` when the table was replaced or rolled back, and the errors
    /// of reading the log.
    pub async fn check_current(&self) -> Result<(), KrishivError> {
        self.check(&head(&self.engine).await?)
    }

    fn check(&self, head: &Head) -> Result<(), KrishivError> {
        if head.table_id != self.at.table_id {
            return Err(refused(
                &self.name,
                "the position belongs to another table (it was dropped and created again)",
            ));
        }
        if self.at.version > head.version {
            return Err(refused(
                &self.name,
                &format!(
                    "version {} is past the latest version {} (the table was rolled back)",
                    self.at.version, head.version
                ),
            ));
        }
        Ok(())
    }

    async fn read(&self, version: u64) -> Result<ChangeBatches, KrishivError> {
        let v = as_i64(version)?;
        let range = ChangeRange::versions(v, Some(v));
        let feed = ChangeFeed::open(self.engine.clone(), range, None)
            .await
            .map_err(|e| self.expired_if_gone(e))?;
        feed.batches().await.map_err(|e| self.expired_if_gone(e))
    }

    /// The next batch with rows.
    async fn pull(&self, rows: &mut ChangeBatches) -> Result<Option<RecordBatch>, KrishivError> {
        let batch = loop {
            match rows.next().await.map_err(|e| self.expired_if_gone(e))? {
                Some(b) if b.num_rows() == 0 => {}
                other => break other,
            }
        };
        // The read resolves the path again: the table may have been replaced meanwhile.
        self.check_current().await?;
        Ok(batch)
    }

    /// Log cleanup or `VACUUM` removed a file of a commit the consumer has not read.
    fn expired_if_gone(&self, e: KrishivError) -> KrishivError {
        // Rolled back between the check of the latest version and the read.
        if e.error_class() == ErrorClass::DeltaCdcStartVersionAfterLatest {
            return refused(&self.name, "the table was rolled back");
        }
        if matches!(
            e.error_class(),
            ErrorClass::DeltaLogFileNotFound | ErrorClass::FailedReadFileFileNotExist
        ) {
            return refused(&self.name, "the log no longer holds the next commit");
        }
        e
    }

    fn check_age(&self, batch: &RecordBatch) -> Result<(), KrishivError> {
        let Some(committed) = commit_micros(batch) else {
            return Err(InternalError {
                message: format!("a change feed batch without {}", CHANGE_COLUMNS[2]),
            }
            .into());
        };
        // A clock before 1970 makes nothing expire.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros());
        let age = now.saturating_sub(u128::try_from(committed).unwrap_or(0));
        if age > self.retention.as_micros() {
            return Err(refused(
                &self.name,
                &format!(
                    "the next commit is older than the retention of {} seconds",
                    self.retention.as_secs()
                ),
            ));
        }
        Ok(())
    }
}

/// The table's rows at one version as inserts of that version's commit.
#[derive(Debug, Clone)]
pub struct SnapshotChanges {
    version: i64,
    committed_us: i64,
    schema: SchemaRef,
}

impl SnapshotChanges {
    /// `rows`, the table's columns at the version, with the change columns appended.
    ///
    /// # Errors
    /// An internal error for rows that are not the table's columns.
    pub fn inserts(&self, rows: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        let n = rows.num_rows();
        let mut columns: Vec<ArrayRef> = rows.columns().to_vec();
        columns.push(Arc::new(StringArray::from_iter_values(
            std::iter::repeat_n("insert", n),
        )));
        columns.push(Arc::new(Int64Array::from_value(self.version, n)));
        columns.push(Arc::new(
            TimestampMicrosecondArray::from_value(self.committed_us, n).with_timezone("UTC"),
        ));
        if columns.len() != self.schema.fields().len() {
            return Err(InternalError {
                message: format!(
                    "a snapshot of {} columns for a change feed of {}",
                    columns.len(),
                    self.schema.fields().len()
                ),
            }
            .into());
        }
        conform_columns(&self.schema, &columns)
    }
}

fn as_i64(version: u64) -> Result<i64, KrishivError> {
    i64::try_from(version).map_err(|_| {
        InternalError {
            message: format!("Delta version {version} is past i64"),
        }
        .into()
    })
}

/// The commit instant of a feed batch, microseconds since the epoch.
fn commit_micros(batch: &RecordBatch) -> Option<i64> {
    let column = batch.column_by_name(CHANGE_COLUMNS[2])?;
    let stamps = column.as_primitive_opt::<TimestampMicrosecondType>()?;
    (!stamps.is_empty() && !stamps.is_null(0)).then(|| stamps.value(0))
}

async fn head(engine: &DeltaEngine) -> Result<Head, KrishivError> {
    let root = engine.table_root().as_str().to_owned();
    engine
        .delta_blocking(move |e| -> Result<Head, KrishivError> {
            let snapshot = Snapshot::builder_for(&root)
                .with_cancellation_token(e.kernel_cancellation())
                .build(e)
                .map_err(|err| snapshot_error(&err, &root))?;
            let metadata = snapshot.table_configuration().metadata();
            Ok(Head {
                version: snapshot.version(),
                table_id: metadata.id().to_owned(),
                feed_on: metadata
                    .configuration()
                    .get(ENABLE_KEY)
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")),
            })
        })
        .await?
}

fn refused(table: &str, reason: &str) -> KrishivError {
    KrishivSubscriptionExpired {
        table: table.to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}
