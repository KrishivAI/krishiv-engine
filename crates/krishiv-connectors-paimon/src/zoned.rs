// SPDX-License-Identifier: Apache-2.0
//! What would depend on the zone the library finds for the host.
//!
//! The library converts between time types in jiff 0.2's system zone and stamps files with the
//! local time there, and that is silently UTC when it finds no zone. A read whose file
//! needs such a conversion is refused by name, and so is a write while the library's zone is not
//! the one Spark would use.

use std::sync::Arc;

use jiff::tz::TimeZone;
use krishiv_common::error::KrishivError;
use paimon::spec::{DataField, DataType, FileKind, Manifest, ManifestList, Snapshot, TableSchema};
use paimon::table::{DataSplit, Table};

use crate::error::{from_paimon, unsupported};
use crate::incremental::host_zone;

/// Refuses `splits` when a file of them has a column that the library would convert in its zone.
/// `name` names the table in errors.
pub(crate) async fn check_read(
    table: &Table,
    splits: &[&DataSplit],
    name: &str,
) -> Result<(), KrishivError> {
    let current = table.schema().id();
    let files = splits.iter().flat_map(|split| split.data_files());
    let mut older: Vec<i64> = files
        .map(|file| file.schema_id)
        .filter(|id| *id != current)
        .collect();
    older.sort_unstable();
    older.dedup();
    check_schemas(table, older, table.schema(), name).await
}

/// Refuses the files that `snapshot` added when one has a column that the library would convert:
/// what the compaction after an overwrite reads.
pub(crate) async fn check_added(
    table: &Table,
    snapshot: &Snapshot,
    name: &str,
) -> Result<(), KrishivError> {
    let folder = format!("{}/manifest", table.location().trim_end_matches('/'));
    let list = format!("{folder}/{}", snapshot.delta_manifest_list());
    let manifests = ManifestList::read(table.file_io(), &list).await;
    let mut older = Vec::new();
    for manifest in manifests.map_err(|e| from_paimon(&e, name))? {
        let path = format!("{folder}/{}", manifest.file_name());
        let entries = Manifest::read(table.file_io(), &path).await;
        let added = entries.map_err(|e| from_paimon(&e, name))?;
        let added = added.iter().filter(|entry| *entry.kind() == FileKind::Add);
        older.extend(added.map(|entry| entry.file().schema_id));
    }
    let current = current_schema(table, name).await?;
    older.retain(|id| *id != current.id());
    older.sort_unstable();
    older.dedup();
    check_schemas(table, older, &current, name).await
}

/// Refuses a table that any of its older schemas would have converted in the library's zone, for
/// a compaction, which reads whatever files there are.
pub(crate) async fn check_history(table: &Table, name: &str) -> Result<(), KrishivError> {
    let current = current_schema(table, name).await?;
    check_schemas(table, 0..current.id(), &current, name).await
}

/// The schema the library compacts with: the latest one, not the one `table` was planned with.
async fn current_schema(table: &Table, name: &str) -> Result<Arc<TableSchema>, KrishivError> {
    let latest = table.schema_manager().latest().await;
    let latest = latest.map_err(|e| from_paimon(&e, name))?;
    Ok(latest.unwrap_or_else(|| Arc::new(table.schema().clone())))
}

async fn check_schemas(
    table: &Table,
    ids: impl IntoIterator<Item = i64>,
    current: &TableSchema,
    name: &str,
) -> Result<(), KrishivError> {
    for id in ids {
        let stored = table.schema_manager().schema(id).await;
        let stored = stored.map_err(|e| from_paimon(&e, name))?;
        if let Some((column, from, to)) = changed(stored.fields(), current.fields()) {
            let what = format!(
                "reading a Paimon data file whose column `{column}` changed from {from} to {to}, \
                 a conversion that depends on the time zone"
            );
            return Err(unsupported(name, &what));
        }
    }
    Ok(())
}

/// The first column of `new` that is converted from its form in `old` by the zone, with both types.
fn changed<'a>(
    old: &'a [DataField],
    new: &'a [DataField],
) -> Option<(&'a str, &'a DataType, &'a DataType)> {
    new.iter().find_map(|field| {
        let before = old.iter().find(|before| before.id() == field.id())?;
        by_zone(before.data_type(), field.data_type())
            .then(|| (field.name(), before.data_type(), field.data_type()))
    })
}

/// Whether the library's schema evolution from `from` to `to` may use the zone.
fn by_zone(from: &DataType, to: &DataType) -> bool {
    use DataType::{Array, BigInt, Char, LocalZonedTimestamp as Ltz, Map, Multiset, Row, VarChar};
    match (from, to) {
        (Ltz(_), Ltz(_) | BigInt(_)) => false,
        (Ltz(_), _) | (_, Ltz(_)) => true,
        (Row(old), Row(new)) => changed(old.fields(), new.fields()).is_some(),
        (Array(old), Array(new)) => by_zone(old.element_type(), new.element_type()),
        (Multiset(old), Multiset(new)) => by_zone(old.element_type(), new.element_type()),
        (Map(old), Map(new)) => {
            by_zone(old.key_type(), new.key_type()) || by_zone(old.value_type(), new.value_type())
        }
        // The text of a container shows the local times in it.
        (Row(_) | Array(_) | Map(_), Char(_) | VarChar(_)) => holds_ltz(from),
        _ => false,
    }
}

fn holds_ltz(data_type: &DataType) -> bool {
    match data_type {
        DataType::LocalZonedTimestamp(_) => true,
        DataType::Row(row) => row.fields().iter().any(|f| holds_ltz(f.data_type())),
        DataType::Array(array) => holds_ltz(array.element_type()),
        DataType::Multiset(set) => holds_ltz(set.element_type()),
        DataType::Map(map) => holds_ltz(map.key_type()) || holds_ltz(map.value_type()),
        _ => false,
    }
}

/// Refuses a write while the library's zone is not the host's.
pub(crate) fn check_write(name: &str) -> Result<(), KrishivError> {
    // As the library does: a zone it cannot find is UTC. Only its own lookup says what it finds,
    // so this one use of jiff's global database is listed in `xtask` (`ZONE_PROBES`).
    let library = jiff02::tz::TimeZone::try_system().unwrap_or(jiff02::tz::TimeZone::UTC);
    same_zone(host_zone(), &library, name)
}

/// `library` must be at the offset `ours` is at now.
fn same_zone(
    ours: Option<TimeZone>,
    library: &jiff02::tz::TimeZone,
    name: &str,
) -> Result<(), KrishivError> {
    let theirs = library.to_offset(jiff02::Timestamp::now()).seconds();
    let ours = ours.map(|zone| zone.to_offset(jiff::Timestamp::now()).seconds());
    if ours == Some(theirs) {
        return Ok(());
    }
    let what = "writing a Paimon table where the Paimon library does not find the host's time zone \
                (set TZ to its name)";
    Err(unsupported(name, what))
}

#[cfg(test)]
mod tests {
    use paimon::spec::{
        ArrayType, BigIntType, DateType, IntType, LocalZonedTimestampType, TimestampType,
        VarCharType,
    };

    use super::*;

    fn ltz() -> DataType {
        DataType::LocalZonedTimestamp(LocalZonedTimestampType::default())
    }

    fn array(element: DataType) -> DataType {
        DataType::Array(ArrayType::new(element))
    }

    #[test]
    fn the_conversions_that_need_a_zone() {
        let ntz = DataType::Timestamp(TimestampType::default());
        let date = DataType::Date(DateType::new());
        let int = DataType::Int(IntType::new());
        let long = DataType::BigInt(BigIntType::new());
        let text = DataType::VarChar(VarCharType::string_type());
        for (from, to) in [
            (ltz(), ntz.clone()),
            (ntz.clone(), ltz()),
            (ltz(), date.clone()),
            (date.clone(), ltz()),
            (ltz(), text.clone()),
            (text.clone(), ltz()),
            (int.clone(), ltz()),
            (array(ltz()), array(ntz.clone())),
            (array(ltz()), text.clone()),
        ] {
            assert!(by_zone(&from, &to), "{from} to {to}");
        }
        for (from, to) in [
            (ltz(), ltz()),
            (ltz(), long),
            (ntz.clone(), date.clone()),
            (ntz.clone(), text.clone()),
            (date, ntz),
            (array(int), text),
        ] {
            assert!(!by_zone(&from, &to), "{from} to {to}");
        }
    }

    #[test]
    fn a_write_needs_the_library_to_find_the_zone() {
        let tokyo = jiff::tz::Offset::from_seconds(9 * 3600).unwrap();
        let tokyo = TimeZone::fixed(tokyo);
        let utc = jiff02::tz::TimeZone::UTC;
        assert!(same_zone(Some(TimeZone::UTC), &utc, "t").is_ok());
        assert!(same_zone(Some(tokyo), &utc, "t").is_err());
        assert!(same_zone(None, &utc, "t").is_err());
    }
}
