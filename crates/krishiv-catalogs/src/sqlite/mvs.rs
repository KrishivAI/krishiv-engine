// SPDX-License-Identifier: Apache-2.0
//! Materialized views, their refresh history and their drift checks in the embedded catalog's file (ADR 0014 item 6).

use krishiv_common::error::KrishivError;
use krishiv_session::mv::store::{
    CheckRecord, MvEntry, MvStore, RefreshRecord, ScheduleLease, StoredMv,
};
use rusqlite::{Connection, OptionalExtension, params};

use super::SqliteCatalog;
use super::store::Failure;

/// The name as one key. JSON of the parts: no two names give the same text.
fn key(name: &[String]) -> Result<String, Failure> {
    serde_json::to_string(name).map_err(|e| Failure::Sql(e.to_string()))
}

fn number(value: i64) -> Result<u64, Failure> {
    u64::try_from(value).map_err(|e| Failure::Sql(e.to_string()))
}

fn stored(bytes: &[u8], revision: i64) -> Result<StoredMv, Failure> {
    Ok(StoredMv {
        entry: MvEntry::decode(bytes)?,
        revision: number(revision)?,
    })
}

/// The next revision. One counter for all views, so a view made again never repeats one.
fn next_revision(conn: &Connection) -> Result<i64, Failure> {
    conn.execute("UPDATE mv_revision SET value = value + 1 WHERE id = 0", [])?;
    Ok(
        conn.query_row("SELECT value FROM mv_revision WHERE id = 0", [], |r| {
            r.get(0)
        })?,
    )
}

impl MvStore for SqliteCatalog {
    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError> {
        self.read(&name.join("."), |c| {
            let row: Option<(Vec<u8>, i64)> = c
                .query_row(
                    "SELECT entry, revision FROM mv_entries WHERE name = ?1",
                    [key(name)?],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            row.map(|(bytes, revision)| stored(&bytes, revision))
                .transpose()
        })
    }

    fn list(&self) -> Result<Vec<StoredMv>, KrishivError> {
        self.read("", |c| {
            let mut statement = c.prepare("SELECT entry, revision FROM mv_entries")?;
            let rows = statement
                .query_map([], |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            let mut views = rows
                .iter()
                .map(|(bytes, revision)| stored(bytes, *revision))
                .collect::<Result<Vec<_>, _>>()?;
            // By the parts of the name, which the order of the key text is not.
            views.sort_by(|a, b| a.entry.name.cmp(&b.entry.name));
            Ok(views)
        })
    }

    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError> {
        self.change(&entry.name.join("."), |c| {
            let name = key(&entry.name)?;
            let bytes = entry.encode()?;
            let revision = next_revision(c)?;
            let added = c.execute(
                "INSERT OR IGNORE INTO mv_entries (name, id, revision, entry) VALUES (?1, ?2, ?3, ?4)",
                params![name, entry.id, revision, bytes],
            )? == 1;
            // A taken name writes nothing: the revision is rolled back with the transaction.
            Ok((added.then(|| number(revision)).transpose()?, added))
        })
    }

    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError> {
        self.change(&entry.name.join("."), |c| {
            let Ok(old) = i64::try_from(revision) else {
                return Ok((None, false));
            };
            let name = key(&entry.name)?;
            let bytes = entry.encode()?;
            let next = next_revision(c)?;
            let id: Option<String> = c
                .query_row(
                    "SELECT id FROM mv_entries WHERE name = ?1 AND revision = ?2",
                    params![name, old],
                    |r| r.get(0),
                )
                .optional()?;
            if id.is_some_and(|id| id != entry.id) {
                c.execute("DELETE FROM mv_history WHERE name = ?1", [&name])?;
                c.execute("DELETE FROM mv_checks WHERE name = ?1", [&name])?;
            }
            let changed = c.execute(
                "UPDATE mv_entries SET id = ?1, revision = ?2, entry = ?3 WHERE name = ?4 AND revision = ?5",
                params![entry.id, next, bytes, name, old],
            )? == 1;
            Ok((changed.then(|| number(next)).transpose()?, changed))
        })
    }

    fn remove(&self, name: &[String]) -> Result<bool, KrishivError> {
        self.change(&name.join("."), |c| {
            let name = key(name)?;
            let removed = c.execute("DELETE FROM mv_entries WHERE name = ?1", [&name])? == 1;
            c.execute("DELETE FROM mv_history WHERE name = ?1", [&name])?;
            c.execute("DELETE FROM mv_checks WHERE name = ?1", [&name])?;
            Ok((removed, removed))
        })
    }

    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.append(&HISTORY, name, id, &record.encode()?, keep)
    }

    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError> {
        self.records(&HISTORY, name)?
            .iter()
            .map(|bytes| RefreshRecord::decode(bytes))
            .collect()
    }

    fn record_check(
        &self,
        name: &[String],
        id: &str,
        record: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.append(&CHECKS, name, id, &record.encode()?, keep)
    }

    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        self.records(&CHECKS, name)?
            .iter()
            .map(|bytes| CheckRecord::decode(bytes))
            .collect()
    }

    fn lease_schedule(
        &self,
        holder: &str,
        now_us: i64,
        length_us: i64,
    ) -> Result<bool, KrishivError> {
        self.change("", |c| {
            let held = c
                .query_row(
                    "SELECT holder, taken_us, until_us FROM mv_schedule WHERE id = 0",
                    [],
                    |r| {
                        Ok(ScheduleLease {
                            holder: r.get(0)?,
                            taken_us: r.get(1)?,
                            until_us: r.get(2)?,
                        })
                    },
                )
                .optional()?;
            let Some(lease) = ScheduleLease::take(held.as_ref(), holder, now_us, length_us) else {
                return Ok((false, false));
            };
            c.execute(
                "INSERT OR REPLACE INTO mv_schedule (id, holder, taken_us, until_us) VALUES (0, ?1, ?2, ?3)",
                params![lease.holder, lease.taken_us, lease.until_us],
            )?;
            Ok((true, true))
        })
    }
}

/// The statements over one table of records per view.
struct Records {
    insert: &'static str,
    trim: &'static str,
    select: &'static str,
}

const HISTORY: Records = Records {
    insert: "INSERT INTO mv_history (name, record) VALUES (?1, ?2)",
    trim: "DELETE FROM mv_history WHERE name = ?1 AND seq NOT IN
           (SELECT seq FROM mv_history WHERE name = ?1 ORDER BY seq DESC LIMIT ?2)",
    select: "SELECT record FROM mv_history WHERE name = ?1 ORDER BY seq",
};

const CHECKS: Records = Records {
    insert: "INSERT INTO mv_checks (name, record) VALUES (?1, ?2)",
    trim: "DELETE FROM mv_checks WHERE name = ?1 AND seq NOT IN
           (SELECT seq FROM mv_checks WHERE name = ?1 ORDER BY seq DESC LIMIT ?2)",
    select: "SELECT record FROM mv_checks WHERE name = ?1 ORDER BY seq",
};

impl SqliteCatalog {
    /// Appends to the view with id `id` and keeps the newest `keep`; nothing for another id.
    fn append(
        &self,
        records: &Records,
        name: &[String],
        id: &str,
        record: &[u8],
        keep: usize,
    ) -> Result<(), KrishivError> {
        self.change(&name.join("."), |c| {
            let name = key(name)?;
            let held: Option<String> = c
                .query_row("SELECT id FROM mv_entries WHERE name = ?1", [&name], |r| {
                    r.get(0)
                })
                .optional()?;
            if held.as_deref() != Some(id) {
                return Ok(((), false));
            }
            c.execute(records.insert, params![name, record])?;
            c.execute(
                records.trim,
                params![name, i64::try_from(keep).unwrap_or(i64::MAX)],
            )?;
            Ok(((), true))
        })
    }

    /// The stored records of `name`, oldest first.
    fn records(&self, records: &Records, name: &[String]) -> Result<Vec<Vec<u8>>, KrishivError> {
        self.read(&name.join("."), |c| {
            let mut statement = c.prepare(records.select)?;
            let rows = statement
                .query_map([key(name)?], |r| r.get::<_, Vec<u8>>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }
}

#[cfg(test)]
mod tests;
