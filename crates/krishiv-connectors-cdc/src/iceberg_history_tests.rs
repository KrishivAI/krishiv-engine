// SPDX-License-Identifier: Apache-2.0
//! The stream start over the snapshots of a real Iceberg table.

use krishiv_connectors_iceberg::testing::{LocalIo, write_table};
use krishiv_connectors_iceberg::{IcebergTable, StorageRegistration};

use super::IcebergHistory;
use crate::position::{
    Gap, Kind, PROPERTY, Position, Recorded, SourceKey, Start, StartError, Target, start,
};

#[test]
fn a_start_walks_the_snapshots_of_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let written = write_table(dir.path()).unwrap();
    let [first, second] = written.snapshots[..] else {
        panic!("two appends: {:?}", written.snapshots);
    };
    let local = LocalIo::new(dir.path()).unwrap();
    let registration = StorageRegistration::new(local.io(), local.paths());
    let source = SourceKey {
        connection: "c1".to_owned(),
        object: "public.orders".to_owned(),
    };
    let position = Position {
        source: source.clone(),
        kind: Kind::Cdc,
        at: "0/1".to_owned(),
        checkpoint: Some(1),
    };

    // The same table with the stream's position on its older snapshot.
    let mut metadata = written.metadata.clone();
    let snapshot = metadata["snapshots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["snapshot-id"] == first)
        .unwrap();
    snapshot["summary"][PROPERTY] = position.encode().unwrap().into();
    let path = dir.path().join("positioned.metadata.json");
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    let positioned = format!("file://{}", path.display());

    local.handle().block_on(async {
        let load = |location| IcebergTable::load(&registration, location, "db", "t");
        let head = second.to_string();
        let target = || Target {
            table: "db.t",
            head: Some(head.as_str()),
            has_rows: true,
        };

        let table = load(&positioned).await.unwrap();
        let history = IcebergHistory(&table);
        let found = start(&history, target(), &source, &Kind::Cdc, Recorded::NotKept)
            .await
            .unwrap();
        let Start::Resume(found) = found else {
            panic!("expected a resume: {found:?}");
        };
        assert_eq!(found.commit, first.to_string());
        assert_eq!(found.position, position);

        // A commit the checkpoint knows and the chain, read to its start, does not have.
        let recorded = Recorded::Entry { last: Some("1") };
        let error = start(&history, target(), &source, &Kind::Cdc, recorded)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, StartError::Gap { gap: Gap::Restored(last), .. } if last == "1"),
            "{error}"
        );

        // Without a position the rows are not this stream's.
        let table = load(&written.metadata_location).await.unwrap();
        let error = start(
            &IcebergHistory(&table),
            target(),
            &source,
            &Kind::Cdc,
            Recorded::NotKept,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, StartError::NotEmpty { .. }), "{error}");
    });
}
