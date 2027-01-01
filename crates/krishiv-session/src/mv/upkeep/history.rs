// SPDX-License-Identifier: Apache-2.0
//! The versions of a table that views still read changes from, for the `VACUUM` of that table (§1).

use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::vacuum::HistoryFloor;

use crate::mv::refresh::{quoted, source_marks};
use crate::mv::store::MvStore;

/// The version each view of `store` last read of the table `table_id`. The id decides, not the path: a table
/// created again at the same root shares no history with the one before.
///
/// A full refresh that has not finished counts with the versions it began at and those of every refresh that took it
/// over, beside those of the saved state it is to replace. Any of them may be the one the next refresh goes on from,
/// and the log may have lost the older ones.
///
/// Every view counts, also one that is always recomputed: its drift check reads that version again.
///
/// # Errors
/// The store cannot be read, or an entry in it: without every view, the files one needs are not known.
pub(crate) fn history_floors(
    store: &dyn MvStore,
    table_id: &str,
) -> Result<Vec<HistoryFloor>, KrishivError> {
    let mut floors = Vec::new();
    for stored in store.list()? {
        let state = &stored.entry.state;
        // An entry of format 1 has the same versions, only as text.
        let of_format_1;
        let reads = if state.source_reads.is_empty() {
            of_format_1 = source_marks(&state.source_versions)?;
            &of_format_1
        } else {
            &state.source_reads
        };
        floors.extend(
            (reads.values())
                .chain(
                    (state.pending_root.iter())
                        .flat_map(|p| p.source_reads.values().chain(&p.taken_over_at)),
                )
                .filter(|mark| mark.table_id == table_id)
                .map(|mark| HistoryFloor {
                    version: mark.version,
                    reader: quoted(&stored.entry.name),
                }),
        );
    }
    Ok(floors)
}

#[cfg(test)]
mod tests;
