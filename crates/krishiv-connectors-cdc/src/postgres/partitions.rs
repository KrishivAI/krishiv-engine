// SPDX-License-Identifier: Apache-2.0
//! Partitions that came or went without a word in the stream (design `0.4-postgres-cdc.md`, decision 11).
//!
//! A partitioned table is published as its root. The server then sends the rows written to a partition while it
//! belongs to the table, and nothing when a partition with rows is attached, detached or dropped. So the source keeps
//! the list of partitions its copy has seen ([`read`], in the copy's snapshot) and compares it at start and at
//! intervals ([`compare`]). What it finds is a reason to offer a new copy; the stream itself goes on.
//!
//! Not every new partition is one. Its rows were all sent when it was made in place (`CREATE TABLE ... PARTITION OF`),
//! or was empty when it was attached. The catalog has no time for either, but each of its rows names the transaction
//! that wrote it:
//!
//! - A partition's **link** is its row in `pg_inherits`, written when it is made in place or attached. With partitions
//!   of partitions it is the youngest of the links up to the root.
//! - The row of the partition's own system column `ctid` in `pg_attribute` is written once, when the table is made. A
//!   table made by the transaction of its link was made in place, or made, loaded and attached at once: then its
//!   first block has rows of an earlier command than the link.
//! - Any other partition was attached. A row older than the link was not sent.
//!
//! Whatever cannot be told counts as missed, and so does a row of the link's own transaction that a rolled-back change
//! touched since, because its command is then lost. Two things are not found: a truncate of one partition, and rows
//! that a savepoint of the attaching transaction loaded, which carry an id of their own.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};

use super::client::{Client, ClientError, Row};
use super::copy::quoted;
use super::server::{ServerError, required, text, truth};

/// How much of an attached partition is searched for a row from before. A larger one without such a row at its start
/// counts as missed.
const SEARCHED_BLOCKS: u64 = 1024;

/// The partitions of a table that hold rows themselves, by their id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Partitions(BTreeMap<u32, Partition>);

/// A partition as it was when it was last looked at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Partition {
    /// Its name with its schema, for messages.
    name: String,
    /// The transactions that wrote its links, from the root down. Another path means that it was attached again.
    links: String,
}

/// A partition whose rows the stream did not send, or did not take back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Missed {
    /// It was attached and may have had rows: the target does not have them.
    Attached {
        /// Its name with its schema.
        name: String,
    },
    /// It was detached or dropped: the target still has its rows.
    Gone {
        /// The name it had, with its schema.
        name: String,
    },
}

/// What [`compare`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compared {
    /// What to compare with next time. It has the changes that need nothing, and not the missed ones, which are
    /// therefore found again until the table has a new copy.
    pub settled: Partitions,
    /// The partitions as they are. To compare with these is to accept what was missed, as when old partitions are
    /// dropped on purpose and the target is to keep their rows.
    pub current: Partitions,
    /// What the target does not have right, by partition id.
    pub missed: Vec<Missed>,
}

/// A partition as the catalog has it now.
#[derive(Debug)]
struct Found {
    id: u32,
    schema: String,
    table: String,
    links: String,
    /// The transaction of the youngest link, and its command in it.
    link: u32,
    command: u32,
    /// Made by the transaction of its youngest link.
    in_place: bool,
    blocks: u64,
}

impl Found {
    fn read(row: &Row) -> Result<Self, ServerError> {
        let word = |column, what| {
            text(row, column, what)?
                .map(str::to_owned)
                .ok_or(ServerError::Answer(what))
        };
        Ok(Self {
            id: required(row, 0, "partition")?,
            schema: word(1, "partition's schema")?,
            table: word(2, "partition's name")?,
            links: word(3, "partition's links")?,
            link: required(row, 4, "partition's link")?,
            command: required(row, 5, "partition's link")?,
            in_place: truth(row, 6, "partition's origin")?,
            blocks: required(row, 7, "partition's size")?,
        })
    }

    fn partition(&self) -> Partition {
        Partition {
            name: format!("{}.{}", self.schema, self.table),
            links: self.links.clone(),
        }
    }
}

/// The partitions of the table with id `root`, in the client's snapshot if it has one. None for a table that is not
/// partitioned.
///
/// # Errors
/// The server refused the query or gave no usable answer.
pub async fn read<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    root: u32,
) -> Result<Partitions, ServerError> {
    let found = list(client, root).await?;
    Ok(Partitions(
        found.iter().map(|p| (p.id, p.partition())).collect(),
    ))
}

/// Compares the partitions of the table with id `root` with those `known`. `client` is an ordinary connection outside
/// a transaction, not the one that streams; its `row_security` is off afterwards, so that hidden rows are an error and
/// not an empty partition. It reads at most the first blocks of each new partition. A partition that somebody has
/// locked exclusively makes it wait: the caller sets the limit.
///
/// # Errors
/// The server refused a query or gave no usable answer.
pub async fn compare<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    root: u32,
    known: &Partitions,
) -> Result<Compared, ServerError> {
    client.query("SET row_security = off").await?;
    let found = list(client, root).await?;
    let mut settled = Partitions::default();
    let mut current = Partitions::default();
    let mut missed = BTreeMap::new();
    for now in &found {
        let partition = now.partition();
        current.0.insert(now.id, partition.clone());
        let before = known.0.get(&now.id);
        if before.is_some_and(|b| b.links == now.links) || !had_rows(client, now).await? {
            settled.0.insert(now.id, partition);
            continue;
        }
        let name = partition.name;
        missed.insert(now.id, Missed::Attached { name });
        if let Some(before) = before {
            settled.0.insert(now.id, before.clone());
        }
    }
    for (&id, before) in &known.0 {
        if !current.0.contains_key(&id) {
            let name = before.name.clone();
            missed.insert(id, Missed::Gone { name });
            settled.0.insert(id, before.clone());
        }
    }
    Ok(Compared {
        settled,
        current,
        missed: missed.into_values().collect(),
    })
}

async fn list<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    root: u32,
) -> Result<Vec<Found>, ServerError> {
    let rows = client.query(&list_sql(root)).await?;
    rows.iter().map(Found::read).collect()
}

/// Whether a new partition may have had rows before it belonged to the table.
async fn had_rows<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    partition: &Found,
) -> Result<bool, ServerError> {
    if partition.blocks == 0 {
        return Ok(false);
    }
    match client.query(&older_sql(partition)).await {
        Ok(rows) => {
            let row = rows
                .first()
                .ok_or(ServerError::Answer("partition's rows"))?;
            let older = truth(row, 0, "partition's rows")?;
            Ok(older || !partition.in_place && partition.blocks > SEARCHED_BLOCKS)
        }
        // Dropped or renamed since the list was read: the next comparison sees it.
        Err(ClientError::Server { code, .. }) if ["42P01", "3F000"].contains(&&*code) => Ok(false),
        // The user may read the table only through its root. One made in place is the normal case.
        Err(ClientError::Server { code, .. }) if code == "42501" => Ok(!partition.in_place),
        Err(e) => Err(e.into()),
    }
}

/// `xmin` keeps the transaction's number when the row is frozen. Ages are compared only to find the youngest link: they
/// turn around after two thousand million transactions, so what is kept is the whole path.
fn list_sql(root: u32) -> String {
    format!(
        "WITH RECURSIVE tree(part, links, link, command) AS (\
           SELECT i.inhrelid, i.xmin::pg_catalog.text, i.xmin, i.cmin::pg_catalog.text::pg_catalog.int8 \
           FROM pg_catalog.pg_inherits i WHERE i.inhparent = {root} AND NOT i.inhdetachpending \
           UNION ALL \
           SELECT i.inhrelid, t.links || '/' || i.xmin::pg_catalog.text, \
             CASE WHEN y.younger THEN i.xmin ELSE t.link END, \
             CASE WHEN y.younger THEN i.cmin::pg_catalog.text::pg_catalog.int8 ELSE t.command END \
           FROM tree t JOIN pg_catalog.pg_inherits i ON i.inhparent = t.part AND NOT i.inhdetachpending \
           CROSS JOIN LATERAL (SELECT pg_catalog.age(i.xmin) < pg_catalog.age(t.link) \
             OR i.xmin = t.link AND i.cmin::pg_catalog.text::pg_catalog.int8 > t.command AS younger) y) \
         SELECT c.oid, n.nspname, c.relname, t.links, t.link, t.command, coalesce(a.xmin = t.link, false), \
           coalesce(pg_catalog.pg_relation_size(c.oid) \
             / pg_catalog.current_setting('block_size')::pg_catalog.int8, 1) \
         FROM tree t JOIN pg_catalog.pg_class c ON c.oid = t.part AND c.relkind = 'r' \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = -1 \
         ORDER BY c.oid"
    )
}

/// Whether the start of the partition has a row from before its youngest link.
fn older_sql(partition: &Found) -> String {
    let Found { link, command, .. } = partition;
    let (blocks, earlier) = if partition.in_place {
        // The table is as old as the link, so only the same transaction can have loaded it before.
        (1, String::new())
    } else {
        let earlier =
            format!("pg_catalog.age(xmin) > pg_catalog.age('{link}'::pg_catalog.xid) OR ");
        (SEARCHED_BLOCKS, earlier)
    };
    format!(
        "SELECT EXISTS (SELECT FROM ONLY {} WHERE ctid < '({blocks},0)'::pg_catalog.tid AND ({earlier}\
         xmin = '{link}'::pg_catalog.xid AND cmin::pg_catalog.text::pg_catalog.int8 < {command}))",
        quoted(&partition.schema, &partition.table)
    )
}

#[cfg(test)]
#[path = "partitions_tests.rs"]
mod tests;
