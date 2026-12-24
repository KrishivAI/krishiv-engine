// SPDX-License-Identifier: Apache-2.0
//! The publication and the slot of a pipeline: made only with the caller's permission, and checked when they exist.
//!
//! A slot holds back the log of the customer's database until somebody reads it, so nothing here makes one unasked.
//! [`prepare`] is the only place that creates the pipeline's own slot, and [`Permission`] says whether it may.
//! Both objects have one name, [`object_name`], which carries the pipeline's id: a slot with another name is not
//! read, and no option gives one.
//!
//! The publication comes first, then the slot: a slot that is older than its publication meets changes from before
//! the publication, for which Postgres has no publication to look in, and its stream ends with an error.
//!
//! No slot is dropped here, whatever its state: that loses the changes it holds.

use krishiv_common::error::{KrishivError, KrishivPostgresCdcFailed};
use tokio::io::{AsyncRead, AsyncWrite};

use super::client::{Client, ClientError, identifier};
use super::copy::{CopyError, check_identity, quoted};
use super::server::{
    Publication, ServerError, SlotStatus, literal, publication, required, slot_status, text,
};

/// `duplicate_object`.
const EXISTS: &str = "42710";
/// `undefined_object`: here, the table is not in the publication any more.
const NOT_THERE: &str = "42704";
/// `undefined_table`.
const NO_TABLE: &str = "42P01";
/// `feature_not_supported`: here, a failover slot on a standby.
const NOT_SUPPORTED: &str = "0A000";

/// What a start may create on the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    /// Nothing. A missing publication or slot is an error.
    Existing,
    /// Both, for the first time (`create_confirmed`). One that exists already is somebody else's: an error, and
    /// nothing made in this start is left behind.
    CreateConfirmed,
    /// What an earlier start did not get to (`resume_creation`). One that exists is read, if it is as this module
    /// would have made it.
    ResumeCreation,
}

/// Whose publication the slot reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationChoice {
    /// The engine's own, with the name of the slot. Its role owns it, and the engine adds and drops its tables.
    Managed,
    /// The customer's, by name. The engine never changes it.
    Provided(String),
}

/// A table by its schema and name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TableName {
    /// Its schema.
    pub schema: String,
    /// Its name.
    pub name: String,
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

/// Why the publication and the slot are not ready.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The connection failed or the server refused a statement.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The publication or the slot cannot be read, or another client reads the slot.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// A table does not exist or must not be published.
    #[error(transparent)]
    Table(#[from] CopyError),
    /// The pipeline id cannot be part of the name of a slot.
    #[error("the pipeline id must be 26 lower-case letters and digits")]
    PipelineId,
    /// A first start found the publication. Nothing was made.
    #[error("publication `{0}` exists already, and this start may only make a new one")]
    PublicationExists(String),
    /// A first start found the slot. The publication it made is dropped again, unless `left` says why not.
    #[error(
        "replication slot `{slot}` exists already, and this start may only make a new one{}",
        left.as_ref().map(|why| format!(
            "; the publication `{slot}` that it made could not be dropped again: {why}"
        )).unwrap_or_default()
    )]
    SlotExists {
        /// The slot.
        slot: String,
        /// Why the publication made in this start is still there.
        left: Option<String>,
    },
    /// The publication has the engine's name, but the engine's role did not make it like this.
    #[error("publication `{name}` is not this pipeline's (its {field} differs); drop or rename it")]
    OtherPublication {
        /// The publication.
        name: String,
        /// What differs: `owner` or `puballtables`.
        field: String,
    },
    /// The slot has the engine's name, but the engine did not make it like this.
    #[error(
        "replication slot `{slot}` is not this pipeline's (its {field} differs); drop it if nothing reads it"
    )]
    OtherSlot {
        /// The slot.
        slot: String,
        /// What differs: `slot_type`, `temporary`, `plugin` or `database`.
        field: String,
    },
    /// The customer's publication does not have the table, and the engine does not change it.
    #[error("publication `{publication}` does not have table `{table}`; add it with: {statement}")]
    Unpublished {
        /// The publication.
        publication: String,
        /// The table.
        table: String,
        /// The statement that adds it.
        statement: String,
    },
}

impl From<CreateError> for KrishivError {
    fn from(error: CreateError) -> Self {
        KrishivPostgresCdcFailed {
            reason: super::source::reason(&error),
        }
        .into()
    }
}

/// The publication and the slot, ready to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    /// The publication. A managed one may not have every table yet: [`publish`](super::copy::publish) adds a table
    /// once the slot's record holds the log for it.
    pub publication: Publication,
    /// The slot. The record of a slot made now starts at its `confirmed` position.
    pub slot: SlotStatus,
    /// This start made the publication.
    pub made_publication: bool,
    /// This start made the slot.
    pub made_slot: bool,
}

/// The name of a pipeline's slot, and of its managed publication.
///
/// # Errors
/// The id is not 26 lower-case letters and digits ([`CreateError::PipelineId`]).
pub fn object_name(pipeline: &str) -> Result<String, CreateError> {
    let fits = pipeline.len() == 26
        && pipeline
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    if fits {
        Ok(format!("krishiv_{pipeline}"))
    } else {
        Err(CreateError::PipelineId)
    }
}

/// The name of the temporary slot for the first copy of the table with number `table`
/// ([`export`](super::copy::export)).
///
/// # Errors
/// As [`object_name`].
pub fn copy_slot_name(pipeline: &str, table: u32) -> Result<String, CreateError> {
    Ok(format!("{}_c{table}", object_name(pipeline)?))
}

/// Makes what `permission` allows, checks what exists, and gives both. `tables` are the tables that the pipeline
/// reads now.
///
/// Making a slot waits until every transaction that writes at that moment has ended, so a long one holds it up.
///
/// After an error of the connection the publication may be there without the slot, or both without the caller
/// knowing: the next start needs [`Permission::ResumeCreation`].
///
/// # Errors
/// Something is missing that must not be made, exists and must not, or is not as this pipeline's would be; another
/// client reads the slot; or a customer's publication leaves out a table or a kind of change.
pub async fn prepare<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    permission: Permission,
    pipeline: &str,
    choice: &PublicationChoice,
    tables: &[TableName],
) -> Result<Prepared, CreateError> {
    let name = object_name(pipeline)?;
    if let PublicationChoice::Provided(provided) = choice {
        check_provided(client, provided, tables).await?;
    }
    let managed = *choice == PublicationChoice::Managed;
    let (made_publication, made_slot) = match permission {
        Permission::CreateConfirmed => {
            if managed {
                create_publication(client, &name)
                    .await
                    .map_err(|error| match error {
                        ClientError::Server { ref code, .. } if code == EXISTS => {
                            CreateError::PublicationExists(name.clone())
                        }
                        other => other.into(),
                    })?;
            }
            match create_slot(client, &name).await {
                Err(CreateError::Client(ClientError::Server { code, .. })) if code == EXISTS => {
                    let mut left = None;
                    if managed {
                        let undo = format!("DROP PUBLICATION {}", identifier(&name));
                        left = client.query(&undo).await.err().map(|e| e.to_string());
                    }
                    return Err(CreateError::SlotExists { slot: name, left });
                }
                other => other?,
            }
            (managed, true)
        }
        Permission::Existing | Permission::ResumeCreation => {
            // Both are looked at before either is changed: a slot that another client reads ends the start here.
            let has_publication = !managed || publication_exists(client, &name).await?;
            let has_slot = slot_exists(client, &name).await?;
            if has_slot {
                slot_status(client, &name).await?.check()?;
            }
            if permission == Permission::Existing {
                if !has_publication {
                    return Err(ServerError::NoPublication(name).into());
                }
                if !has_slot {
                    return Err(ServerError::NoSlot(name).into());
                }
            } else {
                if !has_publication {
                    create_publication(client, &name).await?;
                } else if managed {
                    drop_strays(client, &name, tables).await?;
                }
                if !has_slot {
                    create_slot(client, &name).await?;
                }
            }
            (!has_publication, !has_slot)
        }
    };
    let publication_name = match choice {
        PublicationChoice::Managed => &name,
        PublicationChoice::Provided(provided) => provided,
    };
    Ok(Prepared {
        publication: publication(client, publication_name).await?,
        slot: slot_status(client, &name).await?,
        made_publication,
        made_slot,
    })
}

/// A customer's publication must have every table and kind of change already.
async fn check_provided<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
    tables: &[TableName],
) -> Result<(), CreateError> {
    let found = publication(client, name).await?;
    for table in tables {
        match found.table(&table.schema, &table.name) {
            Ok(_) => {}
            Err(ServerError::NotPublished { .. }) => {
                // Never advise to publish a table whose updates the server would then refuse.
                check_identity(client, &table.schema, &table.name).await?;
                return Err(CreateError::Unpublished {
                    publication: name.to_owned(),
                    table: table.to_string(),
                    statement: format!(
                        "ALTER PUBLICATION {} ADD TABLE ONLY {}",
                        identifier(name),
                        quoted(&table.schema, &table.name)
                    ),
                });
            }
            Err(other) => return Err(other.into()),
        }
    }
    Ok(())
}

/// An empty publication: a table is added when the slot's record holds the log for it.
async fn create_publication<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<(), ClientError> {
    let sql = format!(
        "CREATE PUBLICATION {} WITH (publish = 'insert, update, delete, truncate', \
         publish_via_partition_root = true)",
        identifier(name)
    );
    client.query(&sql).await.map(drop)
}

/// The slot, without a snapshot: each table's copy takes its own.
async fn create_slot<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<(), CreateError> {
    let version = client
        .query("SELECT pg_catalog.current_setting('server_version_num')")
        .await?;
    let version = version
        .first()
        .ok_or(ServerError::Answer("server version"))?;
    let version: u32 = required(version, 0, "server version")?;
    let start = format!(
        "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput",
        identifier(name)
    );
    if version >= 170_000 {
        // The standbys keep the slot too, so it outlives the primary.
        let failover = format!("{start} (SNAPSHOT 'nothing', FAILOVER true)");
        match client.query(&failover).await {
            Err(ClientError::Server { code, .. }) if code == NOT_SUPPORTED => {}
            other => return Ok(other.map(drop)?),
        }
    }
    client.query(&format!("{start} NOEXPORT_SNAPSHOT")).await?;
    Ok(())
}

/// Whether the managed publication exists.
async fn publication_exists<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<bool, CreateError> {
    let sql = format!(
        "SELECT CASE WHEN pg_catalog.pg_get_userbyid(p.pubowner) <> current_user THEN 'owner' \
         WHEN p.puballtables THEN 'puballtables' END \
         FROM pg_catalog.pg_publication p WHERE p.pubname = {}",
        literal(name)
    );
    match differs(client, &sql).await? {
        Found::Absent => Ok(false),
        Found::Same => Ok(true),
        Found::Other(field) => Err(CreateError::OtherPublication {
            name: name.to_owned(),
            field,
        }),
    }
}

/// Whether the slot exists. That it is on the server the pipeline knows is checked with the slot's record
/// ([`Slot::open`](super::slot::Slot::open)).
async fn slot_exists<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<bool, CreateError> {
    let sql = format!(
        "SELECT CASE WHEN s.slot_type <> 'logical' THEN 'slot_type' WHEN s.temporary THEN 'temporary' \
         WHEN s.plugin <> 'pgoutput' THEN 'plugin' \
         WHEN s.database <> pg_catalog.current_database() THEN 'database' END \
         FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = {}",
        literal(name)
    );
    match differs(client, &sql).await? {
        Found::Absent => Ok(false),
        Found::Same => Ok(true),
        Found::Other(field) => Err(CreateError::OtherSlot {
            slot: name.to_owned(),
            field,
        }),
    }
}

enum Found {
    Absent,
    Same,
    /// The first field that differs.
    Other(String),
}

/// Runs a query that gives no row for an absent object, and else one with the first field that differs or null.
async fn differs<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    sql: &str,
) -> Result<Found, CreateError> {
    let rows = client.query(sql).await?;
    let Some(row) = rows.first() else {
        return Ok(Found::Absent);
    };
    Ok(match text(row, 0, "state of the slot or publication")? {
        None => Found::Same,
        Some(field) => Found::Other(field.to_owned()),
    })
}

/// Takes the tables out of the managed publication that the pipeline does not read. Those it lacks are added by
/// [`publish`](super::copy::publish), after the slot's record holds the log for them.
async fn drop_strays<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
    tables: &[TableName],
) -> Result<(), CreateError> {
    // Not `pg_publication_tables`: it shows a partitioned table's root or its partitions, not what was added.
    let members = client
        .query(&format!(
            "SELECT n.nspname, c.relname FROM pg_catalog.pg_publication_rel r \
             JOIN pg_catalog.pg_publication p ON p.oid = r.prpubid \
             JOIN pg_catalog.pg_class c ON c.oid = r.prrelid \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE p.pubname = {} ORDER BY 1, 2",
            literal(name)
        ))
        .await?;
    for row in &members {
        let member = TableName {
            schema: required(row, 0, "table schema")?,
            name: required(row, 1, "table name")?,
        };
        if tables.contains(&member) {
            continue;
        }
        let dropped = client
            .query(&format!(
                "ALTER PUBLICATION {} DROP TABLE ONLY {}",
                identifier(name),
                quoted(&member.schema, &member.name)
            ))
            .await;
        match dropped {
            // Somebody else took it out, or dropped the table, in the meantime.
            Err(ClientError::Server { code, .. }) if code == NOT_THERE || code == NO_TABLE => {}
            other => drop(other?),
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
