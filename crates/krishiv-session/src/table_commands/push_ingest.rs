// SPDX-License-Identifier: Apache-2.0
//! A push ingest stream: groups of a caller's rows appended to one Delta or Iceberg table, each
//! in one commit with the caller's offset.
//!
//! The table keeps the stream's last offset (its *mark*), written by the same commit as the rows,
//! so a caller that lost the connection opens the stream again, learns the mark and goes on after
//! it. A commit succeeds only while the table's mark is the one this stream last wrote: of two
//! callers with one stream id, the later commit fails (`KRISHIV_INGEST_FENCED`).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::{Stream, StreamExt as _};
use krishiv_common::error::{
    KrishivError, KrishivIngestMarkLost, KrishivIngestTableChanged, KrishivIngestUnsupportedTable,
};
use krishiv_exec::planner::{INGEST_MARK_OPTION, IngestMark, check_stream_id, shown_offset};
use krishiv_plan::analyzer::TableColumn;

use super::declared_writes::refuse_changed_columns;
use super::ingest::{IfTableExists, IfTableMissing, IngestTarget, carried, columns_of};
use super::row_level::Swept;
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
    target: IngestTarget,
    stream: String,
    /// The schema of the caller's batches.
    schema: SchemaRef,
    /// The table's columns when the stream was opened.
    matched: Vec<TableColumn>,
    committed: Option<i64>,
    /// A group failed or was dropped midway: the table's mark is no longer known here.
    ended: bool,
}

/// What a check of the target finds.
struct Found {
    columns: Vec<TableColumn>,
    mark: Option<i64>,
}

impl PushIngest {
    /// The last offset the table holds for this stream.
    #[must_use]
    pub fn committed(&self) -> Option<i64> {
        self.committed
    }

    /// Appends one group in one commit, and returns how many rows it held.
    ///
    /// Each batch comes with its last offset; the last one becomes the table's mark. A group ends
    /// where `batches` ends. A group without a batch commits nothing.
    ///
    /// After an error, or when the returned future is dropped, the stream takes no more groups:
    /// open it again to learn what the table holds.
    ///
    /// # Errors
    /// The stream's first error, with nothing written; `KRISHIV_INGEST_FENCED` when another call
    /// moved the mark; `KRISHIV_INGEST_TABLE_CHANGED` when the table's columns are no longer those
    /// the stream was opened on; the access and write errors of an `INSERT`.
    pub async fn append(
        &mut self,
        batches: impl Stream<Item = Result<(RecordBatch, i64), KrishivError>> + Send + 'static,
    ) -> Result<u64, KrishivError> {
        if std::mem::replace(&mut self.ended, true) {
            return Err(crate::session::internal(
                "a group for a push ingest stream that has ended".to_owned(),
            ));
        }
        let group = Group {
            session: self.session.clone(),
            target: self.target.clone(),
            stream: self.stream.clone(),
            schema: Arc::clone(&self.schema),
            matched: self.matched.clone(),
            committed: self.committed,
        };
        let batches = Box::pin(batches);
        let written = self
            .session
            .on_executor(async move {
                let catalog = Arc::clone(&group.session.state.catalog);
                // The spill file of the group goes with it, written or not.
                Swept::new(catalog, group.append(batches)).await
            })
            .await?;
        self.ended = false;
        let Some((rows, last)) = written else {
            return Ok(0);
        };
        self.committed = Some(last);
        Ok(rows)
    }
}

/// One group on its way into the table.
struct Group {
    session: Session,
    target: IngestTarget,
    stream: String,
    schema: SchemaRef,
    matched: Vec<TableColumn>,
    committed: Option<i64>,
}

impl Group {
    /// The rows written and the new mark; `None` for a group without a batch.
    async fn append(
        self,
        batches: impl Stream<Item = Result<(RecordBatch, i64), KrishivError>> + Send + Unpin + 'static,
    ) -> Result<Option<(u64, i64)>, KrishivError> {
        let columns = columns_of(&self.schema)?;
        let (viewed, carry) = carried(Arc::clone(&self.schema))?;
        // Offsets are 0 or more, so a negative one says that no batch came.
        let last = Arc::new(AtomicI64::new(-1));
        let seen = Arc::clone(&last);
        let batches = batches.map(move |item| {
            let (batch, offset) = item?;
            let batch = carry(batch)?;
            seen.store(offset, Ordering::Relaxed);
            Ok(batch)
        });
        let table = self
            .session
            .spool("push_ingest", batches, std::future::ready(Ok(viewed)))
            .await?;
        let last = last.load(Ordering::Relaxed);
        if last < 0 {
            return Ok(None);
        }
        let rows = table.file().num_rows();
        let mark = IngestMark::new(&self.stream, self.committed, last)?;
        // Access and the table are looked at again for every group: a stream is open for long.
        let now = self.session.push_table(&self.target, &self.stream).await?;
        let quoted = self.target.quoted();
        mark.check(now.mark, &quoted)?;
        let case_sensitive = self.session.query_env().analysis.conf.case_sensitive;
        refuse_changed_columns(&quoted, &self.matched, &now.columns, case_sensitive).map_err(
            |e| {
                KrishivError::from(KrishivIngestTableChanged {
                    table_name: quoted.clone(),
                    stream_id: self.stream.clone(),
                    change: e.to_string(),
                    committed: shown_offset(self.committed),
                })
            },
        )?;
        let (hidden, entry) = self
            .session
            .state
            .catalog
            .put_hidden_provider(columns.clone(), Arc::new(table));
        self.session
            .hidden_frame(&hidden, entry, &columns)
            .write_to_table(&quoted)
            .option(INGEST_MARK_OPTION, &mark.to_string())
            .append()
            .await?;
        Ok(Some((rows, last)))
    }
}

impl Session {
    /// Opens a push ingest stream of batches of `schema` into an existing Delta or Iceberg table.
    ///
    /// The caller continues after [`PushIngest::committed`]. The columns are matched by name, as
    /// `DataFrame.writeTo(table).append()` matches them, when the first group is written.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_STREAM_ID` for a stream id of another form; the refusals of an `INSERT`
    /// (access first, so a refusal tells nothing of the table); `TABLE_OR_VIEW_NOT_FOUND`;
    /// `KRISHIV_INGEST_UNSUPPORTED_TABLE` for a table of another format;
    /// `KRISHIV_INGEST_MARK_LOST` for [`PushStart::Resume`] on a table without the stream's mark;
    /// a column type that is not supported.
    pub async fn open_push(
        &self,
        target: PushTarget,
        schema: SchemaRef,
        start: PushStart,
    ) -> Result<PushIngest, KrishivError> {
        if self.state.mode.reads_only() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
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
            let found = session.push_table(&target, &stream).await?;
            if start == PushStart::Resume && found.mark.is_none() {
                return Err(KrishivIngestMarkLost {
                    table_name: target.quoted(),
                    stream_id: stream,
                }
                .into());
            }
            Ok(PushIngest {
                session,
                target,
                stream,
                schema,
                matched: found.columns,
                committed: found.mark,
                ended: false,
            })
        })
        .await
    }

    /// The target's columns and mark now, after the access check of an `INSERT` into it.
    async fn push_table(&self, target: &IngestTarget, stream: &str) -> Result<Found, KrishivError> {
        let env = self.query_env();
        let quoted = target.quoted();
        if let Some(parts) = self.writer_declared_parts(&quoted, &env)? {
            let text = format!(
                "INSERT INTO {} SELECT 1",
                krishiv_common::names::quote_parts(&parts)
            );
            let statement =
                krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
            let class = krishiv_sql::classify(&statement);
            self.authorize_statement(&statement, class, &env).await?;
            let declared = self.load_declared_target(&parts, &env).await?;
            self.ensure_declared_writable(&declared, &env).await?;
            let provider = env
                .catalog
                .declared_provider(&declared.meta.ident.parts(), None)
                .filter(|p| p.capabilities().ingest_marks)
                .ok_or_else(|| unsupported(&quoted))?;
            return Ok(Found {
                mark: provider.ingest_mark(stream).await?,
                columns: declared.meta.columns.clone(),
            });
        }
        let name = self.writer_table_name(&quoted, &env)?;
        self.authorize_table_write(&name, false, &env).await?;
        let table = self.table_for_write(&name, "INSERT", &env)?;
        #[cfg(feature = "delta")]
        if super::delta::is_delta_table(&table) {
            let source = crate::catalog::table_source(&table);
            let label = Some(format!("{}.{}", table.namespace, table.name));
            let columns = env.catalog.delta.columns(&source, label.clone()).await?;
            let opened = env.catalog.delta.open(&source, label).await?;
            return Ok(Found {
                mark: opened.ingest_mark(stream).await?,
                columns,
            });
        }
        #[cfg(not(feature = "delta"))]
        let _ = table;
        Err(unsupported(&quoted))
    }
}

fn unsupported(table: &str) -> KrishivError {
    KrishivIngestUnsupportedTable {
        table_name: table.to_owned(),
    }
    .into()
}
