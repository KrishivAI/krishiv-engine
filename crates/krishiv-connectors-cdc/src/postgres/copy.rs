// SPDX-License-Identifier: Apache-2.0
//! The first copy of a table: every row it has at one position of the log, as changes the stream continues from.
//!
//! The order is what makes it exact, and each step is durable before the next:
//!
//! 1. The slot's record holds the log for the table ([`Slot::join`](super::slot::Slot::join)).
//! 2. [`publish`] adds the table to the publication, so the log has its changes from here on.
//! 3. [`export`] makes a temporary slot, which gives a position P and a snapshot of exactly the commits below P.
//! 4. The record keeps P ([`Slot::copy_from`](super::slot::Slot::copy_from)).
//! 5. [`TableCopy::begin`] takes the snapshot on a second connection, [`release`] drops the temporary slot, and
//!    [`TableCopy::next`] gives the rows. The target commits them **once, at the end**, with position P.
//! 6. For a partitioned table the record keeps which partitions the copy has
//!    ([`Slot::keep_partitions`](super::slot::Slot::keep_partitions)). Then it lets the hold go
//!    ([`Slot::attach`](super::slot::Slot::attach)); the stream continues from P.
//!
//! A snapshot does not outlive its connection, so after a failure anywhere the table starts again at step 1. The
//! hold of the earlier try stays, and nothing of a broken copy may be visible in the target.
//!
//! What it costs the server: one spare replication slot for the length of steps 3 to 5, the log from step 1 on, and
//! dead rows that a vacuum cannot remove while the copy reads.

use arrow_array::RecordBatch;
use krishiv_common::error::{KrishivError, KrishivPostgresCdcFailed};
use tokio::io::{AsyncRead, AsyncWrite};

use super::Lsn;
use super::client::{Client, ClientError, Field, Row, identifier};
use super::partitions::{self, Partitions};
use super::pgoutput::{Column, Relation, ReplicaIdentity, Value};
use super::rows::{Change, ChangeRows, RowError, TableSchema};
use super::server::{
    HAS_IDENTITY, PublishedTable, ServerError, literal, publication, required, text, truth,
};

/// Why a copy did not start or did not end. Nothing of it may be kept.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CopyError {
    /// The connection failed or the server refused a statement.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The table or its publication cannot be read.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// A column or value cannot be read.
    #[error(transparent)]
    Row(#[from] RowError),
    /// There is no such table.
    #[error("the server has no table `{0}`")]
    NoTable(String),
    /// The table was altered, emptied or made again after the snapshot; a new copy sees it as it is now.
    #[error("table `{table}` was changed while its copy started; start the copy again")]
    Changed {
        /// The table.
        table: String,
    },
    /// An earlier read failed or was given up halfway.
    #[error("the copy of table `{table}` broke off; start it again")]
    Broken {
        /// The table.
        table: String,
    },
}

impl From<CopyError> for KrishivError {
    fn from(error: CopyError) -> Self {
        KrishivPostgresCdcFailed {
            reason: super::source::reason(&error),
        }
        .into()
    }
}

/// Adds `schema.table` to the publication, if it is not in it. A table without a usable replica identity is refused
/// **before** that: once published, the server would refuse the customer's own updates and deletes of it.
///
/// # Errors
/// There is no such publication or table, the publication leaves out a kind of change, the table has no replica
/// identity, or the user may not change the publication.
pub async fn publish<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
    schema: &str,
    table: &str,
) -> Result<PublishedTable, CopyError> {
    match publication(client, name).await?.table(schema, table) {
        Ok(found) => return Ok(found.clone()),
        Err(ServerError::NotPublished { .. }) => {}
        Err(other) => return Err(other.into()),
    }
    check_identity(client, schema, table).await?;
    // `ONLY`: the tables that inherit from this one are tables of their own.
    let added = client
        .query(&format!(
            "ALTER PUBLICATION {} ADD TABLE ONLY {}",
            identifier(name),
            quoted(schema, table),
        ))
        .await;
    match added {
        // Somebody else added it in the meantime.
        Err(ClientError::Server { code, .. }) if code == "42710" => {}
        other => drop(other?),
    }
    Ok(publication(client, name)
        .await?
        .table(schema, table)?
        .clone())
}

/// Whether `schema.table` exists and may be published. Without a usable replica identity it may not: once it is
/// published, the server refuses the customer's own updates and deletes of it.
pub(super) async fn check_identity<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    schema: &str,
    table: &str,
) -> Result<(), CopyError> {
    let rows = client
        .query(&format!(
            "SELECT {HAS_IDENTITY} FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = {} AND c.relname = {} AND c.relkind IN ('r', 'p')",
            literal(schema),
            literal(table),
        ))
        .await?;
    let shown = || format!("{schema}.{table}");
    let row = rows.first().ok_or_else(|| CopyError::NoTable(shown()))?;
    if !truth(row, 0, "replica identity")? {
        return Err(ServerError::NoIdentity(shown()).into());
    }
    Ok(())
}

/// A snapshot of the database at a position of its log. It can be taken until the connection that made it does
/// something else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exported {
    /// The snapshot has every commit that ends at or below this position, and no other.
    pub point: Lsn,
    snapshot: String,
    slot: String,
}

/// Makes the temporary slot `slot` and with it a snapshot. `client` must stay idle until a [`TableCopy`] began. The
/// server drops the slot with the connection, if [`release`] does not.
///
/// # Errors
/// The server refuses, for example because it has no slot to spare, or its answer is not usable.
pub async fn export<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    slot: &str,
) -> Result<Exported, CopyError> {
    let rows = client
        .query(&format!(
            "CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT",
            identifier(slot)
        ))
        .await?;
    let row = rows.first().ok_or(ServerError::Answer("snapshot"))?;
    let snapshot = text(row, 2, "snapshot")?.ok_or(ServerError::Answer("snapshot"))?;
    Ok(Exported {
        point: required(row, 1, "consistent point")?,
        snapshot: snapshot.to_owned(),
        slot: slot.to_owned(),
    })
}

/// Drops the temporary slot, which else holds the log for the whole copy. Only after [`TableCopy::begin`]: the
/// snapshot is gone from `client` then, and the copy has its own hold on it.
///
/// # Errors
/// The connection fails or the server refuses.
pub async fn release<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    exported: &Exported,
) -> Result<(), CopyError> {
    let drop_slot = format!("DROP_REPLICATION_SLOT {}", identifier(&exported.slot));
    client.query(&drop_slot).await?;
    Ok(())
}

/// Reads one table at a snapshot.
#[derive(Debug)]
pub struct TableCopy<S> {
    client: Client<S>,
    /// The table's name, for errors.
    table: String,
    schema: TableSchema,
    rows: ChangeRows,
    partitions: Option<Partitions>,
    point: Lsn,
    /// When the snapshot was taken by the server's clock, in microseconds since 2000.
    time: i64,
    /// The rows given so far.
    read: u64,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Reading,
    Done,
    Unusable,
}

impl<S: AsyncRead + AsyncWrite + Unpin> TableCopy<S> {
    /// Takes the snapshot on `client`, a connection of its own, and starts to read `table` the way `publication`
    /// sends it: its columns, and only the rows of its row filter.
    ///
    /// # Errors
    /// The snapshot is gone, the table is no longer as it was at the snapshot ([`CopyError::Changed`]) or not in the
    /// publication, a column's type is not supported, or row security hides rows from the user.
    pub async fn begin(
        mut client: Client<S>,
        exported: &Exported,
        publication: &str,
        table: &PublishedTable,
    ) -> Result<Self, CopyError> {
        let shown = format!("{}.{}", table.schema, table.name);
        let name = quoted(&table.schema, &table.name);
        for statement in [
            // A long copy must not run into a limit meant for the application. Not every version has all three.
            "SELECT pg_catalog.set_config(name, '0', false) FROM pg_catalog.pg_settings WHERE name IN \
             ('statement_timeout', 'idle_in_transaction_session_timeout', 'transaction_timeout')",
            // An error instead of rows silently left out.
            "SET row_security = off",
            // The shortest text that gives the same number again, as the stream sends it.
            "SET extra_float_digits = 1",
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        ] {
            client.query(statement).await?;
        }
        let take = format!("SET TRANSACTION SNAPSHOT {}", literal(&exported.snapshot));
        client.query(&take).await?;
        // From here on nobody alters or empties the table. What was done before the lock is looked for below.
        client
            .query(&format!("LOCK TABLE {name} IN ACCESS SHARE MODE"))
            .await
            .map_err(|e| gone(e, &shown))?;

        let changed = || CopyError::Changed {
            table: shown.clone(),
        };
        let header = client.query(&header_sql(publication, table)).await?;
        let header = Header::read(header.first().ok_or_else(changed)?)?;
        if !header.same {
            return Err(changed());
        }
        if !header.published {
            return Err(ServerError::NotPublished {
                publication: publication.to_owned(),
                table: shown,
            }
            .into());
        }
        let columns = client.query(&columns_sql(publication, table.oid)).await?;
        for row in &columns {
            if truth(row, 5, "dropped column")? {
                return Err(changed());
            }
        }
        let (columns, numbers) = read_columns(&columns)?;
        let relation = Relation {
            id: table.oid,
            schema: table.schema.clone(),
            name: table.name.clone(),
            replica_identity: header.identity,
            columns,
        };
        let schema = TableSchema::new(&relation)?;
        let partitions = if header.partitioned {
            Some(partitions::read(&mut client, table.oid).await?)
        } else {
            None
        };
        let select = select_sql(&relation, header.partitioned, header.filter.as_deref());
        let fields = client
            .start_select(&select)
            .await
            .map_err(|e| gone(e, &shown))?;
        // The catalog is read at the snapshot and the rows are read with today's columns: they must be the same.
        if !matches(&fields, &relation, &numbers) {
            return Err(changed());
        }
        Ok(Self {
            client,
            table: shown,
            rows: ChangeRows::new(schema.clone()),
            schema,
            partitions,
            point: exported.point,
            time: header.time,
            read: 0,
            state: State::Reading,
        })
    }

    /// The partitions whose rows the copy has, for [`Slot::keep_partitions`](super::slot::Slot::keep_partitions).
    /// `None` for a table that is not partitioned.
    #[must_use]
    pub fn partitions(&self) -> Option<&Partitions> {
        self.partitions.as_ref()
    }

    /// The table's columns.
    #[must_use]
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// The position the copy stands for. It belongs to the target's one commit of the copy.
    #[must_use]
    pub fn point(&self) -> Lsn {
        self.point
    }

    /// How many rows [`Self::next`] has given. The target has them only after the copy's one commit.
    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.read
    }

    /// The next rows, about `max_bytes` of them and at least one, each an insert at [`Self::point`]. `None` only
    /// after the server said that these were all: without it the copy is not complete.
    ///
    /// # Errors
    /// The connection fails, the server gives up, or a value does not fit its column. The copy is then of no more
    /// use, and neither is it after this future was dropped before its end: a row may be lost with it.
    pub async fn next(&mut self, max_bytes: usize) -> Result<Option<RecordBatch>, CopyError> {
        match self.state {
            State::Done => return Ok(None),
            State::Unusable => {
                return Err(CopyError::Broken {
                    table: self.table.clone(),
                });
            }
            State::Reading => self.state = State::Unusable,
        }
        let mut state = State::Reading;
        let mut values = Vec::with_capacity(self.schema.rows().fields().len());
        loop {
            let Some(row) = self.client.next_row().await? else {
                // Every row is here, so the answer does not matter. It lets the server's vacuum go on early.
                drop(self.client.query("COMMIT").await);
                state = State::Done;
                break;
            };
            values.clear();
            values.extend(row.into_iter().map(|v| v.map_or(Value::Null, Value::Text)));
            self.rows
                .push(Change::Insert(&values), self.point, self.time)?;
            if self.rows.bytes() >= max_bytes {
                break;
            }
        }
        let batch = if self.rows.is_empty() {
            None
        } else {
            let count = self.rows.len();
            let spooled = self.rows.finish()?;
            self.read = self.read.saturating_add(count as u64);
            Some(self.schema.complete(&spooled, [(count, self.point)])?)
        };
        self.state = state;
        Ok(batch)
    }
}

/// The table as the snapshot's catalog has it.
#[derive(Debug)]
struct Header {
    partitioned: bool,
    identity: ReplicaIdentity,
    /// Its name still means this table, and its files are those of the snapshot: `TRUNCATE` and a rewrite give it
    /// new ones, which an older snapshot reads as empty.
    same: bool,
    published: bool,
    filter: Option<String>,
    time: i64,
}

impl Header {
    fn read(row: &Row) -> Result<Self, ServerError> {
        let identity = match text(row, 1, "replica identity")? {
            Some("d") => ReplicaIdentity::Default,
            Some("n") => ReplicaIdentity::Nothing,
            Some("f") => ReplicaIdentity::Full,
            Some("i") => ReplicaIdentity::Index,
            _ => return Err(ServerError::Answer("replica identity")),
        };
        Ok(Self {
            partitioned: truth(row, 0, "table kind")?,
            identity,
            same: truth(row, 2, "table")?,
            published: truth(row, 3, "publication")?,
            filter: text(row, 4, "row filter")?.map(str::to_owned),
            time: required(row, 5, "snapshot time")?,
        })
    }
}

/// `to_jsonb` because the row filter and column list exist only since Postgres 15.
fn header_sql(publication: &str, table: &PublishedTable) -> String {
    format!(
        "SELECT c.relkind = 'p', c.relreplident, \
         n.nspname = {schema} AND c.relname = {name} \
           AND coalesce(pg_catalog.to_regclass({quoted})::pg_catalog.oid = c.oid, false) \
           AND NOT coalesce((SELECT pg_catalog.bool_or(l.relfilenode <> pg_catalog.pg_relation_filenode(l.oid)) \
             FROM pg_catalog.pg_class l WHERE l.oid = c.oid OR l.oid IN \
             (SELECT p.relid::pg_catalog.oid FROM pg_catalog.pg_partition_tree(c.oid) p)), false), \
         t.tablename IS NOT NULL, pg_catalog.to_jsonb(t) ->> 'rowfilter', \
         (extract(epoch FROM pg_catalog.now() - '2000-01-01 00:00:00+00'::pg_catalog.timestamptz) \
           * 1000000)::pg_catalog.int8 \
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         LEFT JOIN pg_catalog.pg_publication_tables t \
           ON t.pubname = {publication} AND t.schemaname = n.nspname AND t.tablename = c.relname \
         WHERE c.oid = {oid}",
        schema = literal(&table.schema),
        name = literal(&table.name),
        quoted = literal(&quoted(&table.schema, &table.name)),
        publication = literal(publication),
        oid = table.oid,
    )
}

/// The published columns. A generated one is sent only by Postgres 18, and only when the publication names it.
///
/// `attnames` follows today's catalog, not the snapshot: a column dropped since is not in it, as if the publication
/// left it out. The last value tells the two apart: `has_column_privilege` is NULL for a column that is gone today.
fn columns_sql(publication: &str, oid: u32) -> String {
    format!(
        "SELECT a.attname, a.attnum, a.atttypid, a.atttypmod, \
         c.relreplident = 'f' OR EXISTS (SELECT FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid \
           AND (c.relreplident = 'd' AND i.indisprimary OR c.relreplident = 'i' AND i.indisreplident) \
           AND a.attnum = ANY ((i.indkey::pg_catalog.int2[])[0:i.indnkeyatts - 1])), \
         gone.today \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
         LEFT JOIN pg_catalog.pg_publication_tables t \
           ON t.pubname = {publication} AND t.schemaname = n.nspname AND t.tablename = c.relname \
         CROSS JOIN LATERAL (SELECT pg_catalog.to_jsonb(t) -> 'attnames' AS names) listed \
         CROSS JOIN LATERAL (SELECT pg_catalog.has_column_privilege(c.oid, a.attnum, 'SELECT') IS NULL AS today) gone \
         WHERE c.oid = {oid} \
         AND (gone.today OR listed.names IS NULL OR listed.names ? a.attname::pg_catalog.text) \
         AND (a.attgenerated = '' OR listed.names IS NOT NULL \
           AND pg_catalog.current_setting('server_version_num')::pg_catalog.int4 >= 180000) \
         ORDER BY a.attnum",
        publication = literal(publication),
    )
}

/// The columns, and their numbers in the table.
fn read_columns(rows: &[Row]) -> Result<(Vec<Column>, Vec<u16>), ServerError> {
    let mut columns = Vec::with_capacity(rows.len());
    let mut numbers = Vec::with_capacity(rows.len());
    for row in rows {
        columns.push(Column {
            name: text(row, 0, "column name")?
                .ok_or(ServerError::Answer("column name"))?
                .to_owned(),
            key: truth(row, 4, "key column")?,
            type_id: required(row, 2, "column type")?,
            type_modifier: required(row, 3, "column type")?,
        });
        numbers.push(required(row, 1, "column number")?);
    }
    Ok((columns, numbers))
}

/// `filter` is SQL that the server itself wrote from the publication's expression.
fn select_sql(relation: &Relation, partitioned: bool, filter: Option<&str>) -> String {
    let columns: Vec<_> = relation
        .columns
        .iter()
        .map(|c| identifier(&c.name))
        .collect();
    // The rows of a partitioned table are all in its partitions; those of inheriting tables are their own.
    let only = if partitioned { "" } else { "ONLY " };
    let filter = filter.map_or_else(String::new, |f| format!(" WHERE ({f})"));
    format!(
        "SELECT {} FROM {only}{}{filter}",
        columns.join(", "),
        quoted(&relation.schema, &relation.name),
    )
}

fn matches(fields: &[Field], relation: &Relation, numbers: &[u16]) -> bool {
    fields.len() == relation.columns.len()
        && fields
            .iter()
            .zip(&relation.columns)
            .zip(numbers)
            .all(|((field, column), number)| {
                field.name == column.name
                    && field.table == relation.id
                    && field.number == *number
                    && field.type_id == column.type_id
                    && field.type_modifier == column.type_modifier
            })
}

/// A table, schema or column that is not there now but was when the table was looked up: it was changed.
fn gone(error: ClientError, table: &str) -> CopyError {
    match &error {
        ClientError::Server { code, .. } if ["42703", "42P01", "3F000"].contains(&&**code) => {
            CopyError::Changed {
                table: table.to_owned(),
            }
        }
        _ => error.into(),
    }
}

pub(super) fn quoted(schema: &str, table: &str) -> String {
    format!("{}.{}", identifier(schema), identifier(table))
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
