// SPDX-License-Identifier: Apache-2.0
//! The index statements on Lance tables: `SHOW INDEXES`, and `ALTER TABLE` with `CREATE INDEX`,
//! `DROP INDEX` and `OPTIMIZE INDEX`.
//!
//! An index is one or more *segments*: entries of the manifest with one name, each covering some
//! fragments. Listing and dropping need only the manifest. Building one needs Lance's index code,
//! which this build does not have (see `design/lance.md` §8): `CREATE INDEX` checks the whole
//! statement ([`IndexSpec`]) and `OPTIMIZE INDEX` whether there is anything to do, and what is
//! left is refused with `UNSUPPORTED_FEATURE.TABLE_OPERATION`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::{IndexNotFound, KrishivError};
use krishiv_common::names::quote_parts;
use lance_table::format::{Fragment, IndexMetadata};
use lance_table::system_index::frag_reuse::is_frag_reuse_index_entry;
use lance_table::system_index::is_system_index;
use lance_table::transaction::Operation;
use lance_table_runtime::Table;

use crate::alter::{commit, refused};
use crate::error::from_lance;
use crate::table::LanceTable;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the index search that asks for an index is not written yet"
    )
)]
mod choose;
mod spec;

pub use spec::{
    Codes, Distance, FullTextSpec, Graph, IndexRequest, IndexSpec, Tokenizer, VectorSpec,
};

/// One index of a table: a row of `SHOW INDEXES`, in lance-spark's column order.
///
/// The counts are of the version the table is read at. They are `None` when the table does not
/// say: a segment without its list of fragments, a fragment without its number of deleted rows,
/// or fragments that were replaced under the index and wait for it to be remapped.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct IndexListing {
    /// The index's name.
    pub name: String,
    /// The indexed columns, each as its dotted path.
    pub fields: Vec<String>,
    /// The kind of index in lower case: `btree`, `zonemap`, `inverted`, `vector`, or the name
    /// Lance gives another kind.
    pub index_type: String,
    /// Fragments and rows, when they are known.
    pub coverage: Option<Coverage>,
    /// Manifest entries with this name.
    pub num_segments: i64,
    /// Bytes of the index's files; `None` when a segment does not record them.
    pub size_bytes: Option<i64>,
}

/// How much of a table an index covers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Coverage {
    /// Fragments of the table that a segment covers.
    pub indexed_fragments: i64,
    /// Rows left in those fragments.
    pub indexed_rows: i64,
    /// Fragments of the table that no segment covers.
    pub unindexed_fragments: i64,
    /// Rows left in those fragments.
    pub unindexed_rows: i64,
}

impl Coverage {
    /// The share of the table's rows that is indexed, from 0 to 100; `None` for no rows.
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        reason = "a percentage of row counts needs no more than f64 holds"
    )]
    pub fn percent(&self) -> Option<f64> {
        let rows = self.indexed_rows.saturating_add(self.unindexed_rows);
        (rows > 0).then(|| self.indexed_rows as f64 * 100.0 / rows as f64)
    }
}

/// What `CREATE INDEX` did: its result row.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexCreated {
    /// Fragments the new index covers.
    pub fragments_indexed: i64,
    /// The index's name.
    pub index_name: String,
}

/// What `OPTIMIZE INDEX` did: its result row.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexOptimized {
    /// The index's name.
    pub index_name: String,
    /// Fragments that were not indexed before.
    pub fragments_indexed: i64,
    /// Segments before.
    pub segments_before: i64,
    /// Segments now.
    pub segments_after: i64,
}

impl LanceTable {
    /// The table's indexes in the order of their names, without the ones Lance keeps for itself.
    /// `table` is the table in an error.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` on an old version or a branch, and a failed read.
    pub async fn indexes(&self, table: &str) -> Result<Vec<IndexListing>, KrishivError> {
        list(self.newest(table, "SHOW INDEXES")?, table).await
    }

    /// Checks `CREATE INDEX` against the table, then refuses it: this build cannot write the
    /// files of an index.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION`, `UNRESOLVED_COLUMN` and
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`.
    pub fn create_index(&self, request: &IndexRequest) -> Result<IndexCreated, KrishivError> {
        let table = self.newest(&request.table, "CREATE INDEX")?;
        IndexSpec::parse(request, table.schema())?;
        Err(refused(
            &request.table,
            &format!(
                "CREATE INDEX USING {} (this build has no Lance index builder)",
                request.method.to_ascii_lowercase()
            ),
        ))
    }

    /// Drops every segment of the index `name` in one new version, which is returned. The files
    /// stay until `VACUUM`, for the versions that still use them.
    ///
    /// # Errors
    /// `INDEX_NOT_FOUND`, `KRISHIV_CONCURRENT_COMMIT`, and `UNSUPPORTED_FEATURE.TABLE_OPERATION`
    /// on an old version or a branch.
    pub async fn drop_index(&self, table: &str, name: &str) -> Result<u64, KrishivError> {
        drop(self.newest(table, "DROP INDEX")?, table, name).await
    }

    /// Indexes the fragments that the index `name` does not cover. With none it changes nothing;
    /// otherwise it is refused, as [`LanceTable::create_index`] is.
    ///
    /// # Errors
    /// `INDEX_NOT_FOUND` and `UNSUPPORTED_FEATURE.TABLE_OPERATION`.
    pub async fn optimize_index(
        &self,
        table: &str,
        name: &str,
    ) -> Result<IndexOptimized, KrishivError> {
        optimize(self.newest(table, "OPTIMIZE INDEX")?, table, name).await
    }

    /// The newest version of the main branch, which index statements work on.
    fn newest(&self, table: &str, statement: &str) -> Result<&Arc<Table>, KrishivError> {
        self.inner
            .latest
            .as_ref()
            .ok_or_else(|| refused(table, &format!("{statement} on an old version or a branch")))
    }
}

async fn list(table: &Arc<Table>, name: &str) -> Result<Vec<IndexListing>, KrishivError> {
    let entries = entries(table, name).await?;
    let mut groups: BTreeMap<&str, Vec<&IndexMetadata>> = BTreeMap::new();
    for entry in entries.iter().filter(|e| !is_system_index(e)) {
        groups.entry(&entry.name).or_default().push(entry);
    }
    groups
        .into_iter()
        .map(|(index, segments)| {
            let mut ids = BTreeSet::new();
            let mut fields = Vec::new();
            for id in segments.iter().flat_map(|s| &s.fields) {
                if ids.insert(*id) {
                    let path = table.schema().field_path(*id);
                    fields.push(path.map_err(|e| from_lance(&e, name))?);
                }
            }
            Ok(IndexListing {
                name: index.to_owned(),
                fields,
                index_type: index_type(&segments),
                coverage: if entries.iter().any(is_frag_reuse_index_entry) {
                    None
                } else {
                    coverage(&table.manifest().fragments, &segments)
                },
                num_segments: count(segments.len()),
                size_bytes: segments
                    .iter()
                    .try_fold(0_u64, |sum, s| sum.checked_add(s.total_size_bytes()?))
                    .and_then(|bytes| i64::try_from(bytes).ok()),
            })
        })
        .collect()
}

async fn drop(table: &Arc<Table>, name: &str, index: &str) -> Result<u64, KrishivError> {
    let removed_indices = segments(&entries(table, name).await?, name, index)?;
    let operation = Operation::CreateIndex {
        new_indices: Vec::new(),
        removed_indices,
    };
    commit(table, operation, name).await
}

async fn optimize(
    table: &Arc<Table>,
    name: &str,
    index: &str,
) -> Result<IndexOptimized, KrishivError> {
    let entries = entries(table, name).await?;
    let segments = segments(&entries, name, index)?;
    let refuse = |why: &str| Err(refused(name, &format!("OPTIMIZE INDEX {why}")));
    if entries.iter().any(is_frag_reuse_index_entry) {
        return refuse("on a table whose indexes wait to be remapped");
    }
    let mut unindexed = 0_usize;
    for fragment in table.manifest().fragments.iter() {
        match covered(&segments.iter().collect::<Vec<_>>(), fragment) {
            Some(true) => {}
            Some(false) => unindexed += 1,
            None => return refuse("on an index that does not record its fragments"),
        }
    }
    if unindexed > 0 {
        return refuse(&format!(
            "with {unindexed} fragments to index (this build has no Lance index builder)"
        ));
    }
    let segments = count(segments.len());
    Ok(IndexOptimized {
        index_name: index.to_owned(),
        fragments_indexed: 0,
        segments_before: segments,
        segments_after: segments,
    })
}

/// Every index entry of the manifest at the version of `table`, as Lance stores it.
pub(crate) async fn entries(
    table: &Table,
    name: &str,
) -> Result<Arc<Vec<IndexMetadata>>, KrishivError> {
    let entries = table.load_index_metadata().await;
    entries.map_err(|e| from_lance(&e, name))
}

/// The segments of the index `index`; its name is compared exactly, as Lance does.
fn segments(
    entries: &[IndexMetadata],
    table: &str,
    index: &str,
) -> Result<Vec<IndexMetadata>, KrishivError> {
    let segments: Vec<_> = entries
        .iter()
        .filter(|e| e.name == index && !is_system_index(e))
        .cloned()
        .collect();
    if segments.is_empty() {
        return Err(IndexNotFound {
            index_name: quote_parts(&[index.to_owned()]),
            table_name: table.to_owned(),
        }
        .into());
    }
    Ok(segments)
}

/// The kind of the newest segment that names one. Lance puts it in the name of the message that
/// describes the index: `/lance.table.VectorIndexDetails`.
fn index_type(segments: &[&IndexMetadata]) -> String {
    let details = segments.iter().rev().find_map(|s| s.index_details.as_ref());
    let message = details.map_or("", |d| d.type_url.as_str());
    let message = message.rsplit(['/', '.']).next().unwrap_or_default();
    let kind = message.strip_suffix("IndexDetails").unwrap_or(message);
    if kind.is_empty() {
        "unknown".to_owned()
    } else {
        kind.to_ascii_lowercase()
    }
}

/// Whether a segment covers `fragment`; `None` when no segment is known to and one does not say.
fn covered(segments: &[&IndexMetadata], fragment: &Fragment) -> Option<bool> {
    let id = u32::try_from(fragment.id).ok();
    let mut known = true;
    for segment in segments {
        match &segment.fragment_bitmap {
            Some(bitmap) if id.is_some_and(|id| bitmap.contains(id)) => return Some(true),
            Some(_) => {}
            None => known = false,
        }
    }
    known.then_some(false)
}

fn coverage(fragments: &[Fragment], segments: &[&IndexMetadata]) -> Option<Coverage> {
    let mut coverage = Coverage::default();
    for fragment in fragments {
        let rows = i64::try_from(fragment.num_rows()?).ok()?;
        let (fragments, sum) = if covered(segments, fragment)? {
            (&mut coverage.indexed_fragments, &mut coverage.indexed_rows)
        } else {
            (
                &mut coverage.unindexed_fragments,
                &mut coverage.unindexed_rows,
            )
        };
        *fragments += 1;
        *sum = sum.checked_add(rows)?;
    }
    Some(coverage)
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}
