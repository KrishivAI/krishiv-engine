// SPDX-License-Identifier: Apache-2.0
//! A push ingest stream: groups of a caller's rows appended to one Delta or Iceberg table, each
//! committed with the caller's offset.
//!
//! The table keeps the stream's last offset (its *mark*), written by the same commit as the rows,
//! so a caller that lost the connection opens the stream again, learns the mark and goes on after
//! it. A commit succeeds only while the table's mark is the one this stream last wrote: of two
//! callers with one stream id, the later commit fails (`KRISHIV_INGEST_FENCED`). Within one runtime
//! the newer caller ends the older one as soon as it opens the stream.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::{Either, select};
use futures::{Stream, StreamExt as _};
use krishiv_common::error::{
    KrishivError, KrishivIngestMarkLost, KrishivIngestOffset, KrishivIngestUnsupportedTable,
    KrishivServerDraining, KrishivUnsupportedFeature,
};
use krishiv_exec::planner::check_stream_id;
use krishiv_plan::Canonical;
use krishiv_plan::analyzer::TableColumn;
use tokio::sync::{oneshot, watch};

use super::declared_writes::write_branch;
use super::ingest::{IfTableExists, IfTableMissing, IngestTarget, carried, columns_of};
use super::push_group::{Call, Member, PushClock, Submission, fenced, taken_over};
use crate::catalog_registry::DeclaredKey;
use crate::ingest_streams::{Listed, Record};
use crate::session::Session;

/// The table and the stream of a push ingest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTarget {
    /// The catalog; needs `schema`.
    pub catalog: Option<String>,
    /// The database; the current one when unset.
    pub schema: Option<String>,
    /// The table's name. The table must exist.
    pub table: String,
    /// The caller's name of the stream: 1 to 64 letters, digits, `_` and `-`.
    pub stream: String,
}

/// Whether the caller has sent rows of this stream before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushStart {
    /// The stream may be new; a table that already has its mark answers it.
    New,
    /// The table must have the stream's mark (`KRISHIV_INGEST_MARK_LOST` otherwise).
    Resume,
}

/// An open push ingest stream ([`Session::open_push`]).
#[derive(Debug)]
pub struct PushIngest {
    session: Session,
    /// The table as the caller named it, which errors name.
    target: IngestTarget,
    /// The table's name as resolved at open, quoted: what every later read and write names, so a
    /// change of the current catalog or database does not move the stream to another table.
    table: String,
    stream: String,
    /// The schema of the caller's batches.
    schema: SchemaRef,
    /// The table's columns when the stream was opened.
    matched: Vec<TableColumn>,
    committed: Option<i64>,
    /// A group failed or was dropped midway: the table's mark is no longer known here.
    ended: bool,
    call: Call,
    /// Its entry in `system.ingest_streams`.
    listed: Listed,
    /// The commit joined for the next group.
    member: Option<Member>,
}

/// What a check of the target finds.
pub(super) struct Found {
    /// The table's resolved name.
    name: Vec<String>,
    pub(super) columns: Vec<TableColumn>,
    pub(super) mark: Option<i64>,
}

impl PushIngest {
    /// The last offset the table holds for this stream.
    #[must_use]
    pub fn committed(&self) -> Option<i64> {
        self.committed
    }

    /// Ends when a newer call of this runtime opens the same stream, with this call's error
    /// (`KRISHIV_INGEST_FENCED`); it never ends otherwise. [`Self::append`] watches for it by
    /// itself: this is for the time between groups.
    pub fn taken_over(&self) -> impl Future<Output = KrishivError> + Send + 'static {
        let over = self.call.watch();
        let error = fenced(&self.target, &self.stream, self.committed);
        async move {
            taken_over(over).await;
            error
        }
    }

    /// Joins the next commit into the table, for the group that starts now: the groups of the
    /// streams that are open on one table at the same time go into it in one commit, which is due
    /// `linger` after its first stream joined, or once they hold `max_bytes` together.
    ///
    /// Streams share a commit when they have the same principal, session settings and columns.
    /// The caller ends the batches it gives [`Self::append`] when the clock says so: the others
    /// wait for them. A stream that fails, or is dropped, leaves the commit to the others. A
    /// second call before `append` returns a clock of the same commit.
    pub fn join(&mut self, linger: Duration, max_bytes: u64) -> PushClock {
        self.member
            .get_or_insert_with(|| {
                Member::join(self.call.lane(), &self.session, &self.schema, linger)
            })
            .clock(max_bytes)
    }

    /// Appends one group in one commit, and returns how many rows it held. After [`Self::join`]
    /// other streams' groups are in the same commit; without it the group has its own.
    ///
    /// Each batch comes with its last offset; the last one becomes the table's mark. A group ends
    /// where `batches` ends. A group without a batch commits nothing.
    ///
    /// After an error, or when the returned future is dropped, the stream takes no more groups:
    /// open it again to learn what the table holds, and send what follows that offset. A commit
    /// that had started can still land after the error.
    ///
    /// # Errors
    /// The stream's first error; `KRISHIV_INGEST_OFFSET` for a negative offset;
    /// `KRISHIV_INGEST_FENCED` when another call moved the mark or, in this runtime, opened the
    /// stream; `KRISHIV_INGEST_TABLE_CHANGED` when the table's columns are no longer those the
    /// stream was opened on; `KRISHIV_SERVER_DRAINING` for a group begun while the server drains;
    /// the access and write errors of an `INSERT`.
    pub async fn append(
        &mut self,
        batches: impl Stream<Item = Result<(RecordBatch, i64), KrishivError>> + Send + 'static,
    ) -> Result<u64, KrishivError> {
        // Taken before any refusal: the other streams of the joined commit wait for it.
        let member = self.member.take();
        if std::mem::replace(&mut self.ended, true) {
            return Err(crate::session::internal(
                "a group for a push ingest stream that has ended".to_owned(),
            ));
        }
        self.session
            .refuse_push_while_draining()
            .inspect_err(|e| self.listed.record().failed(e))?;
        let group = Group {
            session: self.session.clone(),
            target: self.target.clone(),
            table: self.table.clone(),
            stream: self.stream.clone(),
            schema: Arc::clone(&self.schema),
            matched: self.matched.clone(),
            committed: self.committed,
            over: self.call.watch(),
            record: Arc::clone(self.listed.record()),
        };
        let member = member.unwrap_or_else(|| Member::alone(self.call.lane(), &self.session));
        let batches = Box::pin(batches);
        let written = self
            .session
            .on_executor(async move { group.append(batches, member).await })
            .await
            .inspect_err(|e| self.listed.record().failed(e))?;
        self.ended = false;
        let Some((rows, last)) = written else {
            return Ok(0);
        };
        self.committed = Some(last);
        Ok(rows)
    }
}

impl PushIngest {
    /// Records `error` as what ended the call, for a caller that ends it between groups:
    /// `system.ingest_streams` shows the first one.
    pub fn fail(&self, error: &KrishivError) {
        self.listed.record().failed(error);
    }
}

impl Drop for PushIngest {
    fn drop(&mut self) {
        if *self.call.watch().borrow() {
            let error = fenced(&self.target, &self.stream, self.committed);
            self.listed.record().failed(&error);
        }
    }
}

/// One group on its way to disk.
struct Group {
    session: Session,
    target: IngestTarget,
    table: String,
    stream: String,
    schema: SchemaRef,
    matched: Vec<TableColumn>,
    committed: Option<i64>,
    over: watch::Receiver<bool>,
    record: Arc<Record>,
}

impl Group {
    /// The rows written and the new mark; `None` for a group without a batch.
    async fn append(
        self,
        batches: impl Stream<Item = Result<(RecordBatch, i64), KrishivError>> + Send + Unpin + 'static,
        member: Member,
    ) -> Result<Option<(u64, i64)>, KrishivError> {
        // The group fills for as long as the caller takes: the runtime is not idle meanwhile.
        let _work = self.session.state.runtime.begin_work();
        let (viewed, carry) = carried(Arc::clone(&self.schema))?;
        // Offsets are 0 or more, so a negative one says that no batch came.
        let last = Arc::new(AtomicI64::new(-1));
        let seen = Arc::clone(&last);
        let record = Arc::clone(&self.record);
        let (stream, committed) = (self.stream.clone(), self.committed);
        let batches = batches.map(move |item| {
            let (batch, offset) = item?;
            if offset < 0 {
                return Err(negative_offset(&stream, committed, offset));
            }
            let batch = carry(batch)?;
            seen.store(offset, Ordering::Relaxed);
            record.staged(batch.num_rows(), batch.get_array_memory_size());
            Ok(batch)
        });
        let table = {
            let ready = std::future::ready(Ok(viewed));
            let spool = Box::pin(self.session.spool("push_ingest", batches, ready));
            // Once the group is handed in, its commit looks at `over` and answers.
            match select(spool, Box::pin(taken_over(self.over.clone()))).await {
                Either::Left((table, _)) => table?,
                Either::Right(_) => {
                    return Err(fenced(&self.target, &self.stream, self.committed));
                }
            }
        };
        let last = last.load(Ordering::Relaxed);
        if last < 0 {
            return Ok(None);
        }
        let (done, landed) = oneshot::channel();
        let superseded = fenced(&self.target, &self.stream, self.committed);
        member.submit(Submission {
            rows: table.file().num_rows(),
            spilled: Arc::new(table),
            session: self.session,
            target: self.target,
            table: self.table,
            stream: self.stream,
            schema: self.schema,
            matched: self.matched,
            committed: self.committed,
            last,
            over: self.over.clone(),
            record: self.record,
            done,
        });
        // A newer call ends this one while it waits for the others of its commit. The commit
        // leaves out a group nobody waits for, and the newer call waits for one that runs.
        let landed = match select(landed, Box::pin(taken_over(self.over))).await {
            Either::Left((landed, _)) => landed.map_err(|_| {
                crate::session::internal("a push ingest commit ended without a result".to_owned())
            })?,
            Either::Right(_) => Err(superseded),
        };
        landed.map(Some)
    }
}

impl Session {
    /// Opens a push ingest stream of batches of `schema` into an existing Delta or Iceberg table.
    ///
    /// An older call of this runtime with the same stream id ends (`KRISHIV_INGEST_FENCED`); a
    /// commit of it that is running is waited for, so the offset answered here is the last one.
    ///
    /// The caller continues after [`PushIngest::committed`]. The columns are matched by name, as
    /// `DataFrame.writeTo(table).append()` matches them, when the first group is written.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_STREAM_ID` for a stream id of another form; the refusals of an `INSERT`
    /// (access first, so a refusal tells nothing of the table); `TABLE_OR_VIEW_NOT_FOUND`;
    /// `KRISHIV_INGEST_UNSUPPORTED_TABLE` for a table of another format;
    /// `KRISHIV_INGEST_MARK_LOST` for [`PushStart::Resume`] on a table without the stream's mark;
    /// `KRISHIV_SERVER_DRAINING` while the server drains; a column type that is not supported.
    pub async fn open_push(
        &self,
        target: PushTarget,
        schema: SchemaRef,
        start: PushStart,
    ) -> Result<PushIngest, KrishivError> {
        if self.state.mode.reads_only() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
        self.refuse_push_while_draining()?;
        check_stream_id(&target.stream)?;
        let stream = target.stream;
        let target = IngestTarget {
            catalog: target.catalog,
            schema: target.schema,
            table: target.table,
            temporary: false,
            if_missing: IfTableMissing::Fail,
            if_exists: IfTableExists::Append,
        };
        target.check()?;
        columns_of(&schema)?;
        let session = self.clone();
        self.on_executor(async move {
            let mut found = match session.push_table(&target.quoted(), &stream).await {
                Ok(found) => found,
                Err(e) => {
                    // A refused call is listed too, under the name the caller gave.
                    let listed = session.state.runtime.ingest_streams.open(
                        &session.state.principal,
                        target.quoted(),
                        &stream,
                    );
                    listed.record().failed(&e);
                    return Err(e);
                }
            };
            let table = krishiv_common::names::quote_parts(&found.name);
            let listed = session.state.runtime.ingest_streams.open(
                &session.state.principal,
                table.clone(),
                &stream,
            );
            let lane = session
                .state
                .runtime
                .pushes
                .lane(std::mem::take(&mut found.name));
            let (call, _) = Call::open(&lane, &stream);
            // A commit may have run, or be running, since the read above (of an older call, or of
            // one whose connection broke): read the mark again once none is.
            lane.settled().await;
            found = session
                .push_table(&table, &stream)
                .await
                .inspect_err(|e| listed.record().failed(e))?;
            if start == PushStart::Resume && found.mark.is_none() {
                let lost = KrishivError::from(KrishivIngestMarkLost {
                    table_name: target.quoted(),
                    stream_id: stream,
                });
                listed.record().failed(&lost);
                return Err(lost);
            }
            listed.record().opened(found.mark);
            Ok(PushIngest {
                session,
                target,
                table,
                stream,
                schema,
                matched: found.columns,
                committed: found.mark,
                ended: false,
                call,
                listed,
                member: None,
            })
        })
        .await
    }

    /// A drain takes no new stream and no new group; a group begun before it is still committed
    /// (`push_group`'s `write`).
    fn refuse_push_while_draining(&self) -> Result<(), KrishivError> {
        if self.state.runtime.is_draining() {
            return Err(KrishivServerDraining {}.into());
        }
        Ok(())
    }

    /// The target's columns and mark now, after the access check of an `INSERT` into it.
    pub(super) async fn push_table(
        &self,
        quoted: &str,
        stream: &str,
    ) -> Result<Found, KrishivError> {
        let env = self.query_env();
        // The key would make every group after the first a duplicate that writes nothing.
        if env
            .config
            .get(&krishiv_common::config::WRITE_IDEMPOTENCY_KEY)
            .is_some()
        {
            return Err(KrishivUnsupportedFeature {
                feature: "krishiv.write.idempotencyKey with push ingest, which deduplicates by \
                          offset; unset it"
                    .to_owned(),
            }
            .into());
        }
        if let Some(parts) = self.writer_declared_parts(quoted, &env)? {
            let text = format!(
                "INSERT INTO {} SELECT 1",
                krishiv_common::names::quote_parts(&parts)
            );
            let statement =
                krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
            let class = krishiv_sql::classify(&statement);
            self.authorize_statement(&statement, class, &env).await?;
            // Where the append would go: by the name, `spark.wap.branch` or `spark.wap.id`.
            let read = write_branch(&mut BTreeMap::new(), &env.config).into_read();
            let loaded = self.load_declared_as(&parts, &read, &env).await?;
            // The table keeps one mark per stream, not one per branch: a mark moved by rows on a
            // branch would outlive the branch, and the caller never sends those rows again.
            if loaded.meta.canonical != Canonical::Current {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "push ingest into a branch of {quoted} or as a staged write (named in the \
                         table's name, by spark.wap.branch or by spark.wap.id)"
                    ),
                }
                .into());
            }
            let key = DeclaredKey::of(&loaded.meta);
            env.catalog.open_write_target(&key).await?;
            let provider = env
                .catalog
                .declared_provider(&key)
                .filter(|p| p.capabilities().ingest_marks)
                .ok_or_else(|| unsupported(quoted))?;
            return Ok(Found {
                name: loaded.meta.ident.parts(),
                mark: provider.ingest_mark(stream).await?,
                columns: loaded.meta.columns.clone(),
            });
        }
        let name = self.writer_table_name(quoted, &env)?;
        self.authorize_table_write(&name, false, &env).await?;
        let table = self.table_for_write(&name, "INSERT", &env)?;
        #[cfg(feature = "delta")]
        if super::delta::is_delta_table(&table) {
            let source = crate::catalog::table_source(&table);
            let label = Some(format!("{}.{}", table.namespace, table.name));
            let columns = env.catalog.delta.columns(&source, label.clone()).await?;
            let opened = env.catalog.delta.open(&source, label).await?;
            return Ok(Found {
                name: vec![
                    "spark_catalog".to_owned(),
                    table.namespace.clone(),
                    table.name.clone(),
                ],
                mark: opened.ingest_mark(stream).await?,
                columns,
            });
        }
        #[cfg(not(feature = "delta"))]
        let _ = table;
        Err(unsupported(quoted))
    }
}

fn negative_offset(stream: &str, committed: Option<i64>, offset: i64) -> KrishivError {
    let seen = committed.map_or_else(|| "none".to_owned(), |o| o.to_string());
    KrishivIngestOffset {
        stream_id: stream.to_owned(),
        prev: seen.clone(),
        last: offset.to_string(),
        seen,
    }
    .into()
}

fn unsupported(table: &str) -> KrishivError {
    KrishivIngestUnsupportedTable {
        table_name: table.to_owned(),
    }
    .into()
}
