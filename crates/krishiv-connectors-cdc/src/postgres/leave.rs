// SPDX-License-Identifier: Apache-2.0
//! Tables that leave a pipeline: out of the slot's record first, and only then out of the publication.
//!
//! While the record has a table as attached, the next start goes on from its position. If the table were out of the
//! publication by then, the changes made in between would be missing without a sign. So nothing is taken out of the
//! publication before the record that the table left is durable, and a table that returns needs a new copy.
//!
//! [`leave`] belongs between [`Slot::open`] and the reader. Every step can be repeated: a start that was killed
//! anywhere in it is followed by one that reports the same and does what is left.

use krishiv_connector_sdk::ConnectorError;
use tokio::io::{AsyncRead, AsyncWrite};

use super::client::{Client, ClientError, identifier};
use super::copy::quoted;
use super::create::{CreateError, Permission, PublicationChoice, TableName, object_name};
use super::server::{ServerError, literal, publication, required};
use super::slot::{Slot, SlotError, TableState};
use super::source::SourceError;

/// `undefined_object`: here, the table is not in the publication any more.
const NOT_THERE: &str = "42704";
/// `undefined_table`.
const NO_TABLE: &str = "42P01";

/// A table as the slot's record and the server name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTable {
    /// Its source key, as in [`SlotRecord::tables`](super::slot::SlotRecord::tables).
    pub key: String,
    /// Its name on the server.
    pub name: TableName,
}

/// A table to take out, for a stream that was dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leaving {
    /// The id of the stream, to report under.
    pub stream: String,
    /// What the stream read.
    pub table: SourceTable,
}

/// The tables of a pipeline at its start.
#[derive(Debug, Clone, Copy)]
pub struct Membership<'a> {
    /// The id of the pipeline.
    pub pipeline: &'a str,
    /// What this start may create. [`Permission::ResumeCreation`] also sets the list of a managed publication.
    pub permission: Permission,
    /// Whose publication the slot reads.
    pub choice: &'a PublicationChoice,
    /// The tables that the pipeline reads now.
    pub reads: &'a [SourceTable],
    /// The tables to take out. One whose source key is in `reads` came back: it is passed over without a report.
    pub leaving: &'a [Leaving],
}

/// What happened to a leaving table. A repeated start reports it again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaveEvent {
    /// The slot's record does not have the table any more, durably: the slot does not wait for it, and it needs a
    /// new copy to return.
    Detached {
        /// The id of the stream.
        stream: String,
        /// The source key.
        key: String,
        /// The number of the slot file that says so, or of a later one.
        file: u64,
    },
    /// The publication does not have the table.
    Unpublished {
        /// The id of the stream.
        stream: String,
    },
    /// The publication still has the table: it is the customer's, or the pipeline reads the same table under
    /// another source key.
    StillPublished {
        /// The id of the stream.
        stream: String,
        /// The publication.
        publication: String,
        /// The table.
        table: TableName,
    },
}

/// Why a table could not leave.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LeaveError {
    /// The slot's record could not be written.
    #[error(transparent)]
    Slot(#[from] SlotError),
    /// The connection failed or the server refused a statement.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The publication cannot be read.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// The pipeline id cannot be part of the name of a publication.
    #[error(transparent)]
    Name(#[from] CreateError),
}

impl From<LeaveError> for ConnectorError {
    fn from(error: LeaveError) -> Self {
        match error {
            LeaveError::Slot(error) => SourceError::Slot(error).into(),
            LeaveError::Client(error) => CreateError::Client(error).into(),
            LeaveError::Server(error) => CreateError::Server(error).into(),
            LeaveError::Name(error) => error.into(),
        }
    }
}

/// Takes the leaving tables out of the slot's record and then out of a managed publication, and gives each step to
/// `report` once it is done. A provided publication is never changed.
///
/// A start that resumes a creation also takes out every other table that the pipeline does not read, without a
/// report.
///
/// # Errors
/// The record cannot be written, or the server fails or refuses. What was reported stays true.
pub async fn leave<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    slot: &mut Slot,
    membership: Membership<'_>,
    mut report: impl FnMut(LeaveEvent),
) -> Result<(), LeaveError> {
    let Membership {
        pipeline,
        permission,
        choice,
        reads,
        leaving,
    } = membership;
    let own = object_name(pipeline)?;
    let reads_key = |key: &str| reads.iter().any(|t| t.key == key);
    let reads_table = |name: &TableName| reads.iter().any(|t| t.name == *name);
    let leaving: Vec<&Leaving> = leaving
        .iter()
        .filter(|l| !reads_key(&l.table.key))
        .collect();

    for Leaving { stream, table } in leaving.iter().copied() {
        detach(slot, &table.key).await?;
        report(LeaveEvent::Detached {
            stream: stream.clone(),
            key: table.key.clone(),
            file: slot.file(),
        });
    }

    // A resumed creation left the slot's record unsettled, whoever owns the publication.
    let resumes = permission == Permission::ResumeCreation;
    if leaving.is_empty() && !resumes {
        return Ok(());
    }
    let (publication_name, mut members) = match choice {
        PublicationChoice::Provided(name) if leaving.is_empty() => (name, Vec::new()),
        PublicationChoice::Provided(name) => {
            let found = publication(client, name).await?;
            let tables = found.tables.into_iter().map(|t| TableName {
                schema: t.schema,
                name: t.name,
            });
            (name, tables.collect())
        }
        PublicationChoice::Managed => (&own, members(client, &own).await?),
    };
    let managed = *choice == PublicationChoice::Managed;

    for Leaving { stream, table } in leaving.iter().copied() {
        let is_member = members.contains(&table.name);
        if is_member && (!managed || reads_table(&table.name)) {
            report(LeaveEvent::StillPublished {
                stream: stream.clone(),
                publication: publication_name.clone(),
                table: table.name.clone(),
            });
            continue;
        }
        if is_member {
            drop_table(client, publication_name, &table.name).await?;
            members.retain(|m| *m != table.name);
        }
        report(LeaveEvent::Unpublished {
            stream: stream.clone(),
        });
    }

    if resumes {
        // The record names tables by source key and the server by name, so every key that is not read goes first.
        let strays: Vec<String> = slot
            .record()
            .tables
            .keys()
            .filter(|key| !reads_key(key))
            .cloned()
            .collect();
        for key in &strays {
            detach(slot, key).await?;
        }
        for member in members.iter().filter(|m| managed && !reads_table(m)) {
            drop_table(client, publication_name, member).await?;
        }
    }
    Ok(())
}

/// Takes `key` out of the set, unless it is out already.
async fn detach(slot: &mut Slot, key: &str) -> Result<(), SlotError> {
    match slot.record().tables.get(key) {
        None | Some(TableState::Detached) => Ok(()),
        Some(_) => slot.detach(key).await,
    }
}

/// The tables that were added to the publication `name`.
async fn members<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<Vec<TableName>, LeaveError> {
    // Not `pg_publication_tables`: it shows a partitioned table's root or its partitions, not what was added.
    let rows = client
        .query(&format!(
            "SELECT n.nspname, c.relname FROM pg_catalog.pg_publication_rel r \
             JOIN pg_catalog.pg_publication p ON p.oid = r.prpubid \
             JOIN pg_catalog.pg_class c ON c.oid = r.prrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE p.pubname = {} ORDER BY 1, 2",
            literal(name)
        ))
        .await?;
    rows.iter()
        .map(|row| {
            Ok(TableName {
                schema: required(row, 0, "table schema")?,
                name: required(row, 1, "table name")?,
            })
        })
        .collect()
}

async fn drop_table<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    publication: &str,
    table: &TableName,
) -> Result<(), ClientError> {
    let sql = format!(
        "ALTER PUBLICATION {} DROP TABLE ONLY {}",
        identifier(publication),
        quoted(&table.schema, &table.name)
    );
    match client.query(&sql).await {
        // Somebody else took it out, or dropped the table, in the meantime.
        Err(ClientError::Server { code, .. }) if code == NOT_THERE || code == NO_TABLE => Ok(()),
        other => other.map(drop),
    }
}

#[cfg(test)]
#[path = "leave_tests.rs"]
mod tests;
