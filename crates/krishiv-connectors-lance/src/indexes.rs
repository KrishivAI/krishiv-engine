// SPDX-License-Identifier: Apache-2.0
//! Which index of a table answers a search on one column, and for which fragments.
//!
//! An index is one or more segments of the same name; each covers its own fragments. Fragments
//! that no segment covers were written after the index and are searched row by row.

use std::collections::BTreeMap;

use lance_table::format::IndexMetadata;
use lance_table::io::manifest::read_manifest_indexes;
use lance_table::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use lance_table_runtime::Table;
use roaring::RoaringBitmap;

/// The index chosen for a column.
#[derive(Debug, PartialEq)]
pub(crate) struct ChosenIndex<'a> {
    /// The segments that cover at least one live fragment, no fragment in two of them.
    pub(crate) segments: Vec<&'a IndexMetadata>,
    /// The live fragments the segments cover.
    pub(crate) covered: RoaringBitmap,
    /// The live fragments they do not.
    pub(crate) uncovered: RoaringBitmap,
}

/// The indexes `table` lists; one read of the manifest file when it has any, else none.
pub(crate) async fn list(table: &Table) -> lance_core::Result<Vec<IndexMetadata>> {
    if table.manifest().index_section.is_none() {
        return Ok(Vec::new());
    }
    let store = table.object_store(None).await?;
    read_manifest_indexes(&store, table.manifest_location(), table.manifest()).await
}

/// The index of `indexes` on the column `field` alone that covers the most fragments of `live`,
/// among those `usable` accepts every segment of. On a tie the newest one wins.
///
/// `None` when no index covers a live fragment, or when the table defers the remapping of moved
/// rows: its indexes then name rows by their old addresses.
pub(crate) fn choose<'a>(
    indexes: &'a [IndexMetadata],
    field: i32,
    live: &RoaringBitmap,
    usable: impl Fn(&IndexMetadata) -> bool,
) -> Option<ChosenIndex<'a>> {
    if indexes.iter().any(|i| i.name == FRAG_REUSE_INDEX_NAME) {
        return None;
    }
    let mut named: BTreeMap<&str, Vec<&IndexMetadata>> = BTreeMap::new();
    for index in indexes {
        if index.keyed_field() == Some(field) {
            named.entry(&index.name).or_default().push(index);
        }
    }
    named
        .into_values()
        .filter(|segments| segments.iter().all(|s| usable(s)))
        .filter_map(|segments| {
            let newest = segments.iter().map(|s| s.dataset_version).max()?;
            Some((cover(segments, live)?, newest))
        })
        .max_by_key(|(chosen, newest)| (chosen.covered.len(), *newest))
        .map(|(chosen, _)| chosen)
}

/// What `segments` cover of `live`. `None` when that is nothing, is unknown, or when two segments
/// cover the same fragment: its rows would be found twice.
fn cover<'a>(segments: Vec<&'a IndexMetadata>, live: &RoaringBitmap) -> Option<ChosenIndex<'a>> {
    let mut covered = RoaringBitmap::new();
    let mut kept = Vec::with_capacity(segments.len());
    for segment in segments {
        let part = segment.fragment_bitmap.as_ref()? & live;
        if part.is_empty() {
            continue;
        }
        if !covered.is_disjoint(&part) {
            return None;
        }
        covered |= part;
        kept.push(segment);
    }
    (!kept.is_empty()).then(|| ChosenIndex {
        uncovered: live - &covered,
        segments: kept,
        covered,
    })
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn index(name: &str, fields: &[i32], version: u64, fragments: &[u32]) -> IndexMetadata {
        IndexMetadata {
            uuid: Uuid::from_u128(u128::from(version)),
            fields: fields.to_vec(),
            covering_fields: Vec::new(),
            name: name.to_owned(),
            dataset_version: version,
            fragment_bitmap: Some(fragments.iter().copied().collect()),
            index_details: None,
            index_version: 1,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
        }
    }

    fn live(fragments: &[u32]) -> RoaringBitmap {
        fragments.iter().copied().collect()
    }

    fn versions(chosen: &ChosenIndex<'_>) -> Vec<u64> {
        chosen.segments.iter().map(|s| s.dataset_version).collect()
    }

    #[test]
    fn segments_add_up_and_later_fragments_stay_uncovered() {
        let all = [
            index("v", &[2], 3, &[0, 1]),
            index("v", &[2], 5, &[2]),
            index("other", &[7], 9, &[0, 1, 2, 3]),
        ];
        let chosen = choose(&all, 2, &live(&[1, 2, 3]), |_| true).unwrap();
        assert_eq!(versions(&chosen), [3, 5]);
        assert_eq!(chosen.covered, live(&[1, 2]));
        assert_eq!(chosen.uncovered, live(&[3]));
    }

    #[test]
    fn a_segment_whose_fragments_are_gone_is_left_out() {
        let all = [index("v", &[2], 3, &[0]), index("v", &[2], 5, &[1])];
        let chosen = choose(&all, 2, &live(&[1]), |_| true).unwrap();
        assert_eq!(versions(&chosen), [5]);
    }

    #[test]
    fn the_widest_index_wins_then_the_newest() {
        let all = [
            index("a", &[2], 9, &[0]),
            index("b", &[2], 4, &[0, 1]),
            index("c", &[2], 6, &[0, 1]),
        ];
        let live = live(&[0, 1]);
        assert_eq!(versions(&choose(&all, 2, &live, |_| true).unwrap()), [6]);
        let without_c = choose(&all, 2, &live, |i| i.name != "c").unwrap();
        assert_eq!(versions(&without_c), [4]);
    }

    #[test]
    fn an_index_that_could_miss_or_repeat_rows_is_refused() {
        let live = live(&[0, 1]);
        let refused = |all: &[IndexMetadata]| choose(all, 2, &live, |_| true).is_none();
        assert!(refused(&[]));
        assert!(refused(&[index("dropped fragments", &[2], 1, &[8])]));
        assert!(refused(&[index("two columns", &[2, 3], 1, &[0, 1])]));
        assert!(refused(&[
            index("overlap", &[2], 1, &[0, 1]),
            index("overlap", &[2], 2, &[1]),
        ]));
        let mut unknown = index("unknown cover", &[2], 1, &[]);
        unknown.fragment_bitmap = None;
        assert!(refused(&[unknown]));
        assert!(refused(&[
            index("v", &[2], 1, &[0, 1]),
            index(FRAG_REUSE_INDEX_NAME, &[], 2, &[]),
        ]));
        let one_unusable = [index("v", &[2], 1, &[0]), index("v", &[2], 2, &[1])];
        assert!(choose(&one_unusable, 2, &live, |i| i.dataset_version == 1).is_none());
    }
}
