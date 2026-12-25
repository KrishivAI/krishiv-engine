// SPDX-License-Identifier: Apache-2.0
//! `SHOW INDEXES`, `DROP INDEX` and `OPTIMIZE INDEX` on tables whose manifest names indexes.
//!
//! The entries are made up: these statements never open the files of an index.

use a59::Array as _;
use lance_table::format::{IndexFile, IndexMetadata};
use roaring::RoaringBitmap;
use uuid::Uuid;

use super::*;
use crate::index::{Coverage, IndexRequest};

/// A segment of an index on the first column that covers `fragments`.
fn segment(name: &str, kind: &str, fragments: Option<&[u32]>) -> IndexMetadata {
    IndexMetadata {
        uuid: Uuid::new_v4(),
        fields: vec![0],
        covering_fields: Vec::new(),
        name: name.to_owned(),
        dataset_version: 1,
        fragment_bitmap: fragments.map(|f| f.iter().copied().collect::<RoaringBitmap>()),
        index_details: Some(Arc::new(prost_types::Any {
            type_url: format!("/lance.table.{kind}IndexDetails"),
            value: Vec::new(),
        })),
        index_version: 0,
        created_at: None,
        base_id: None,
        files: Some(vec![IndexFile {
            path: "page_data.lance".to_owned(),
            size_bytes: 100,
            file_metadata_size_bytes: None,
        }]),
        clustering_id: None,
        metadata: std::collections::HashMap::new(),
    }
}

/// Two fragments: rows 0 to 3 and rows 4 to 5.
async fn table(folder: &Path) -> Table {
    let session = lance_session(&local(), folder);
    append(&session, &url(folder), batch(0..4)).await.unwrap();
    append(&session, &url(folder), batch(4..6)).await.unwrap()
}

async fn add(table: &Table, segments: Vec<IndexMetadata>) {
    let operation = Operation::CreateIndex {
        new_indices: segments,
        removed_indices: Vec::new(),
    };
    let table = Arc::new(table.clone());
    crate::alter::commit(&table, operation, "`t`")
        .await
        .unwrap();
}

async fn latest(folder: &Path) -> LanceTable {
    plan(folder, LanceRef::Latest, nowhere()).await.unwrap()
}

fn class<T: std::fmt::Debug>(result: Result<T, KrishivError>) -> ErrorClass {
    result.unwrap_err().error_class()
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_indexes_by_name_with_what_they_cover() {
    let dir = tempfile::tempdir().unwrap();
    let written = table(dir.path()).await;
    assert_eq!(latest(dir.path()).await.indexes("`t`").await.unwrap(), []);
    let segments = vec![
        segment("z", "BTree", Some(&[0])),
        segment("z", "BTree", Some(&[1])),
        segment("a", "ZoneMap", Some(&[0])),
        segment("m", "Inverted", None),
    ];
    add(&written, segments).await;

    let listed = latest(dir.path()).await.indexes("`t`").await.unwrap();
    let names: Vec<_> = listed
        .iter()
        .map(|i| (i.name.as_str(), i.index_type.as_str(), i.num_segments))
        .collect();
    assert_eq!(
        names,
        [("a", "zonemap", 1), ("m", "inverted", 1), ("z", "btree", 2)]
    );
    assert!(listed.iter().all(|i| i.fields == ["a"]));
    let coverage: Vec<_> = listed.iter().map(|i| i.coverage).collect();
    let part = Coverage {
        indexed_fragments: 1,
        indexed_rows: 4,
        unindexed_fragments: 1,
        unindexed_rows: 2,
    };
    let whole = Coverage {
        indexed_fragments: 2,
        indexed_rows: 6,
        unindexed_fragments: 0,
        unindexed_rows: 0,
    };
    assert_eq!(coverage, [Some(part), None, Some(whole)]);
    assert_eq!(whole.percent(), Some(100.0));
    assert_eq!(Coverage::default().percent(), None);
    let sizes: Vec<_> = listed.iter().map(|i| i.size_bytes).collect();
    assert_eq!(sizes, [Some(100), Some(100), Some(200)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn drops_every_segment_of_one_index() {
    let dir = tempfile::tempdir().unwrap();
    let written = table(dir.path()).await;
    let segments = vec![
        segment("i", "BTree", Some(&[0])),
        segment("i", "BTree", Some(&[1])),
        segment("other", "BTree", Some(&[0])),
    ];
    add(&written, segments).await;

    let open = latest(dir.path()).await;
    let missing = ErrorClass::IndexNotFound;
    assert_eq!(class(open.drop_index("`t`", "I").await), missing);
    // Two appends, the indexes, and the drop.
    assert_eq!(open.drop_index("`t`", "i").await.unwrap(), 4);

    let after = latest(dir.path()).await;
    let left = after.indexes("`t`").await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left.first().unwrap().name, "other");
    assert_eq!(class(after.drop_index("`t`", "i").await), missing);
    assert_eq!(numbers(&after).await.unwrap(), [0, 1, 2, 3, 4, 5]);
}

#[tokio::test(flavor = "multi_thread")]
async fn optimize_does_nothing_when_all_is_indexed_and_refuses_otherwise() {
    let dir = tempfile::tempdir().unwrap();
    let written = table(dir.path()).await;
    let segments = vec![
        segment("whole", "BTree", Some(&[0, 1])),
        segment("part", "BTree", Some(&[0])),
        segment("unknown", "BTree", None),
    ];
    add(&written, segments).await;

    let open = latest(dir.path()).await;
    let done = open.optimize_index("`t`", "whole").await.unwrap();
    assert_eq!(
        (
            done.fragments_indexed,
            done.segments_before,
            done.segments_after
        ),
        (0, 1, 1)
    );
    let unsupported = ErrorClass::UnsupportedFeatureTableOperation;
    for name in ["part", "unknown"] {
        assert_eq!(class(open.optimize_index("`t`", name).await), unsupported);
    }
    let missing = class(open.optimize_index("`t`", "nosuch").await);
    assert_eq!(missing, ErrorClass::IndexNotFound);
}

#[tokio::test(flavor = "multi_thread")]
async fn create_checks_the_statement_then_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let values = a59::FixedSizeListArray::from_iter_primitive::<a59::types::Float32Type, _, _>(
        [Some(vec![Some(1.0), Some(2.0)])],
        2,
    );
    let field = Field::new("v", values.data_type().clone(), true);
    let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(values)]);
    let session = lance_session(&local(), dir.path());
    append(&session, &url(dir.path()), rows.unwrap())
        .await
        .unwrap();
    let open = latest(dir.path()).await;
    let request = |column: &str| IndexRequest {
        table: "`t`".to_owned(),
        name: "i".to_owned(),
        method: "ivf_flat".to_owned(),
        columns: vec![vec![column.to_owned()]],
        options: BTreeMap::new(),
        case_sensitive: false,
    };
    let error = open.create_index(&request("v")).unwrap_err().to_string();
    assert!(error.contains("no Lance index builder"), "{error}");
    let error = open.create_index(&request("nope")).unwrap_err().to_string();
    assert!(error.contains("UNRESOLVED_COLUMN"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_version_has_no_index_statements() {
    let dir = tempfile::tempdir().unwrap();
    table(dir.path()).await;
    let old = plan(dir.path(), LanceRef::Version(1), nowhere())
        .await
        .unwrap();
    let unsupported = ErrorClass::UnsupportedFeatureTableOperation;
    assert_eq!(class(old.indexes("`t`").await), unsupported);
    assert_eq!(class(old.drop_index("`t`", "i").await), unsupported);
}
