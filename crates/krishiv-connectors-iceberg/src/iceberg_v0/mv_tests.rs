// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::mv`] on hand-written table metadata (design `0.4-M3-lake-mvs.md` §3.1,
//! §10 items 21-22).

use std::sync::Arc;

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    ConstraintChange, MetadataChange, MvTable, SinkMark, TableCheck, TableVersion,
};
use serde_json::{Map, Value, json};

use super::commit::{CommitOutcome, CommitTable};
use super::mv::{IcebergMvTable, check_metadata, newest_own};

const UUID: &str = "9c12d441-03fe-4693-9a96-a0705ddf69c1";
const OTHER_UUID: &str = "11111111-2222-4333-8444-555555555555";

fn own() -> SinkMark {
    SinkMark::new("0b6a3c1e-7e1d-4b55-9e83-3a9d5b0f6c11", "mv_out").unwrap()
}

fn other() -> SinkMark {
    SinkMark::new("5f0e2d7c-1a2b-4c3d-8e9f-0a1b2c3d4e5f", "mv_out").unwrap()
}

fn long(id: i32, name: &str, required: bool) -> Value {
    json!({"id": id, "name": name, "required": required, "type": "long"})
}

fn schema(id: i32, fields: &[Value]) -> Value {
    json!({"type": "struct", "schema-id": id, "fields": fields})
}

/// A table under construction: schemas, snapshots, properties and refs.
struct Meta {
    uuid: &'static str,
    schemas: Vec<Value>,
    current_schema: i32,
    props: Map<String, Value>,
    snapshots: Vec<Value>,
    main: Option<i64>,
    branches: Vec<(&'static str, i64)>,
}

impl Meta {
    /// Schema 0 `(k long, v long)`, both modes `merge-on-read` (§2.4), snapshot 1 own under
    /// schema 0 on `main`.
    fn new() -> Self {
        let mut props = Map::new();
        props.insert("write.delete.mode".into(), "merge-on-read".into());
        props.insert("write.merge.mode".into(), "merge-on-read".into());
        let mut m = Self {
            uuid: UUID,
            schemas: vec![schema(0, &[long(1, "k", false), long(2, "v", false)])],
            current_schema: 0,
            props,
            snapshots: Vec::new(),
            main: None,
            branches: Vec::new(),
        };
        m.snap(1, None, "overwrite", 0, Some((&own(), 0)));
        m
    }

    /// Adds snapshot `id` (and moves `main` to it).
    fn snap(
        &mut self,
        id: i64,
        parent: Option<i64>,
        op: &str,
        schema_id: i32,
        mark: Option<(&SinkMark, u64)>,
    ) -> &mut Self {
        let mut summary = Map::new();
        summary.insert("operation".into(), op.into());
        summary.insert("krishiv.write-id".into(), format!("w{id}").into());
        if let Some((m, epoch)) = mark {
            for (k, v) in m.iceberg_summary(epoch) {
                summary.insert(k.into(), v.into());
            }
        }
        let mut s = json!({
            "snapshot-id": id,
            "sequence-number": self.snapshots.len() + 1,
            "timestamp-ms": 1_700_000_000_000_i64 + id,
            "manifest-list": format!("/t/metadata/snap-{id}.avro"),
            "summary": summary,
            "schema-id": schema_id,
        });
        if let Some(p) = parent {
            s["parent-snapshot-id"] = p.into();
        }
        self.snapshots.push(s);
        self.main = Some(id);
        self
    }

    /// Adds schema `s` and makes it current.
    fn alter(&mut self, s: Value) -> &mut Self {
        self.current_schema = i32::try_from(s["schema-id"].as_i64().unwrap()).unwrap();
        self.schemas.push(s);
        self
    }

    fn prop(&mut self, key: &str, value: Option<&str>) -> &mut Self {
        match value {
            Some(v) => self.props.insert(key.into(), v.into()),
            None => self.props.remove(key),
        };
        self
    }

    fn build(&self) -> TableMetadata {
        let mut refs = Map::new();
        if let Some(h) = self.main {
            refs.insert("main".into(), json!({"snapshot-id": h, "type": "branch"}));
        }
        for (name, id) in &self.branches {
            refs.insert((*name).into(), json!({"snapshot-id": id, "type": "branch"}));
        }
        let last_column_id = 100;
        let mut v = json!({
            "format-version": 2,
            "table-uuid": self.uuid,
            "location": "/t",
            "last-sequence-number": self.snapshots.len(),
            "last-updated-ms": 1_700_000_100_000_i64,
            "last-column-id": last_column_id,
            "current-schema-id": self.current_schema,
            "schemas": self.schemas,
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": self.props,
            "snapshots": self.snapshots,
            "refs": refs,
            "snapshot-log": [],
            "metadata-log": [],
        });
        if let Some(h) = self.main {
            v["current-snapshot-id"] = h.into();
        }
        serde_json::from_value(v).unwrap()
    }
}

fn version(id: Option<i64>) -> TableVersion {
    TableVersion::Iceberg {
        table_uuid: UUID.to_owned(),
        ref_name: "main".to_owned(),
        snapshot_id: id,
    }
}

fn check(m: &Meta, since: i64) -> TableCheck {
    check_metadata(&m.build(), "main", since, &own(), UUID).unwrap()
}

fn changed(head: i64, at: i64, change: MetadataChange, writer: Option<SinkMark>) -> TableCheck {
    TableCheck::MetadataChanged {
        head: version(Some(head)),
        version: version(Some(at)),
        change,
        writer,
    }
}

#[test]
fn own_and_replace_snapshots_are_clean() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "overwrite", 0, Some((&own(), 1)))
        .snap(3, Some(2), "replace", 0, None)
        .snap(4, Some(3), "delete", 0, Some((&own(), 2)));
    assert_eq!(
        check(&m, 1),
        TableCheck::Clean {
            head: version(Some(4))
        }
    );
    assert!(check(&m, 4).is_clean());
}

#[test]
fn a_foreign_append_is_modified_externally() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "replace", 0, None)
        .snap(3, Some(2), "append", 0, None)
        .snap(4, Some(3), "delete", 0, None);
    assert_eq!(
        check(&m, 1),
        TableCheck::ModifiedExternally {
            head: version(Some(4)),
            version: version(Some(3)),
            writer: None,
        }
    );
}

#[test]
fn another_sinks_snapshot_names_its_writer() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "overwrite", 0, Some((&other(), 7)));
    let c = check(&m, 1);
    assert_eq!(
        c,
        TableCheck::ModifiedExternally {
            head: version(Some(2)),
            version: version(Some(2)),
            writer: Some(other()),
        }
    );
    assert_eq!(c.writer(), Some(&other()));
}

#[test]
fn an_expired_since_is_history_expired() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, Some((&own(), 1)));
    assert_eq!(
        check(&m, 99),
        TableCheck::HistoryExpired {
            head: version(Some(2))
        }
    );
}

#[test]
fn a_head_that_does_not_descend_is_modified_externally() {
    // A rollback: main moved back to snapshot 1, so 2 (since) is not an ancestor.
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, Some((&own(), 1)));
    m.main = Some(1);
    let head = TableCheck::ModifiedExternally {
        head: version(Some(1)),
        version: version(Some(1)),
        writer: None,
    };
    assert_eq!(check(&m, 2), head);
    // A cherry-pick onto a sibling branch line: 3's parent is 1, not 2.
    m.snap(3, Some(1), "append", 0, None);
    assert!(matches!(
        check(&m, 2),
        TableCheck::ModifiedExternally { version, .. } if version == super::mv_tests::version(Some(3))
    ));
    // The head check comes before the head metadata.
    m.prop("write.delete.mode", None);
    assert!(matches!(
        check(&m, 2),
        TableCheck::ModifiedExternally { .. }
    ));
}

#[test]
fn another_table_uuid_is_table_replaced() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, None);
    let replaced = check_metadata(&m.build(), "main", 1, &own(), OTHER_UUID).unwrap();
    assert_eq!(replaced, changed(2, 2, MetadataChange::TableReplaced, None));
    // The UUID in either case is the same table.
    let upper = check_metadata(&m.build(), "main", 1, &own(), &UUID.to_ascii_uppercase()).unwrap();
    assert!(matches!(upper, TableCheck::ModifiedExternally { .. }));
    // A replaced table whose snapshots do not hold `since` is still TableReplaced.
    m.uuid = OTHER_UUID;
    let gone = check_metadata(&m.build(), "main", 99, &own(), UUID).unwrap();
    assert!(matches!(
        gone,
        TableCheck::MetadataChanged {
            change: MetadataChange::TableReplaced,
            ..
        }
    ));
}

#[test]
fn row_level_modes_are_property_changes() {
    for (key, value) in [
        ("write.delete.mode", None),
        ("write.delete.mode", Some("copy-on-write")),
        ("write.merge.mode", None),
        ("write.merge.mode", Some("copy-on-write")),
    ] {
        let mut m = Meta::new();
        m.prop(key, value);
        assert_eq!(
            check(&m, 1),
            changed(
                1,
                1,
                MetadataChange::Property {
                    key: key.to_owned()
                },
                None
            ),
            "{key} = {value:?}"
        );
    }
    // Other properties (the update mode included) are accepted.
    let mut m = Meta::new();
    m.prop("write.update.mode", Some("copy-on-write"))
        .prop("comment", Some("x"));
    assert!(check(&m, 1).is_clean());
}

#[test]
fn a_property_change_comes_before_a_data_change() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, None)
        .prop("write.merge.mode", Some("copy-on-write"));
    assert_eq!(
        check(&m, 1),
        changed(
            2,
            2,
            MetadataChange::Property {
                key: "write.merge.mode".to_owned()
            },
            None
        )
    );
}

#[test]
fn a_property_change_names_no_writer() {
    // A doc-only schema change under another sink's snapshot, plus a changed mode.
    let mut m = Meta::new();
    let mut k = long(1, "k", false);
    k["doc"] = "the key".into();
    m.alter(schema(1, &[k, long(2, "v", false)]))
        .snap(2, Some(1), "append", 1, Some((&other(), 3)))
        .prop("write.delete.mode", Some("copy-on-write"));
    assert_eq!(
        check(&m, 1),
        changed(
            2,
            2,
            MetadataChange::Property {
                key: "write.delete.mode".to_owned()
            },
            None
        )
    );
}

#[test]
fn iceberg_drop_readd_column_is_metadata_changed() {
    // `ALTER TABLE DROP COLUMN v, ADD COLUMN v`: same name and type, a new field id.
    let mut m = Meta::new();
    m.alter(schema(1, &[long(1, "k", false), long(3, "v", false)]));
    assert_eq!(check(&m, 1), changed(1, 1, MetadataChange::Schema, None));
}

#[test]
fn a_nested_drop_readd_is_metadata_changed() {
    let s = |id: i32, inner: i32| {
        schema(
            id,
            &[
                long(1, "k", false),
                json!({"id": 2, "name": "s", "required": false, "type": {
                    "type": "struct", "fields": [long(inner, "a", false)]}}),
                json!({"id": 4, "name": "l", "required": false, "type": {
                    "type": "list", "element-id": 5, "element-required": false, "element": "long"}}),
            ],
        )
    };
    let mut m = Meta::new();
    m.schemas = vec![s(0, 3)];
    m.alter(s(1, 6));
    assert_eq!(check(&m, 1), changed(1, 1, MetadataChange::Schema, None));
    // The same schema under a new id (docs aside) is no change.
    let mut same = Meta::new();
    same.schemas = vec![s(0, 3)];
    same.alter(s(1, 3));
    assert!(check(&same, 1).is_clean());
}

#[test]
fn schema_differences_by_name_order_and_type() {
    for fields in [
        vec![long(1, "key", false), long(2, "v", false)],
        vec![long(2, "v", false), long(1, "k", false)],
        vec![
            long(1, "k", false),
            json!({"id": 2, "name": "v", "required": false, "type": "int"}),
        ],
        vec![
            long(1, "k", false),
            long(2, "v", false),
            long(3, "w", false),
        ],
        vec![long(1, "k", false)],
        // A required field made optional is a schema change, not a constraint.
        vec![long(1, "k", false), long(2, "v", false)],
    ]
    .into_iter()
    .enumerate()
    {
        let (i, fields) = fields;
        let mut m = Meta::new();
        if i == 5 {
            m.schemas = vec![schema(0, &[long(1, "k", false), long(2, "v", true)])];
        }
        m.alter(schema(1, &fields));
        assert_eq!(
            check(&m, 1),
            changed(1, 1, MetadataChange::Schema, None),
            "case {i}"
        );
    }
}

#[test]
fn a_field_made_required_is_a_not_null_constraint() {
    let mut m = Meta::new();
    m.alter(schema(1, &[long(1, "k", false), long(2, "v", true)]));
    let not_null = |column: &str| {
        MetadataChange::Constraint(ConstraintChange::NotNull {
            column: column.to_owned(),
        })
    };
    assert_eq!(check(&m, 1), changed(1, 1, not_null("v"), None));
    // Nested, and ranked above another schema change in the same schema.
    let mut n = Meta::new();
    n.schemas = vec![schema(
        0,
        &[json!({"id": 1, "name": "s", "required": false, "type": {
            "type": "struct", "fields": [long(2, "a", false)]}})],
    )];
    n.alter(schema(
        1,
        &[
            json!({"id": 1, "name": "s", "required": false, "type": {
                "type": "struct", "fields": [long(2, "a", true)]}}),
            long(3, "extra", false),
        ],
    ));
    assert_eq!(check(&n, 1), changed(1, 1, not_null("s.a"), None));
}

#[test]
fn a_stale_overwrite_putting_a_schema_back_names_its_writer() {
    // d2's MV wrote snapshot 1 under schema 0; an abandoned root (d1) lands an overwrite
    // under schema 1, which it made current.
    let d1 = schema(1, &[long(1, "k", false), long(3, "old", false)]);
    let mut m = Meta::new();
    m.alter(d1.clone())
        .snap(2, Some(1), "overwrite", 1, Some((&other(), 4)));
    assert_eq!(
        check(&m, 1),
        changed(2, 2, MetadataChange::Schema, Some(other()))
    );
    // A foreign append under the old schema before it is not the snapshot named.
    let mut later = Meta::new();
    later
        .snap(2, Some(1), "append", 0, None)
        .alter(d1.clone())
        .snap(3, Some(2), "overwrite", 1, Some((&other(), 4)));
    assert_eq!(
        check(&later, 1),
        changed(3, 3, MetadataChange::Schema, Some(other()))
    );
    // The same change by ALTER alone names the head and no writer.
    let mut alter = Meta::new();
    alter
        .snap(2, Some(1), "append", 0, Some((&own(), 1)))
        .alter(d1);
    assert_eq!(
        check(&alter, 1),
        changed(2, 2, MetadataChange::Schema, None)
    );
}

#[test]
fn the_newest_own_snapshot_is_the_comparison_base() {
    // The MV's own full refresh replaced the schema (snapshot 3 under schema 1).
    let mut m = Meta::new();
    m.snap(2, Some(1), "replace", 0, None)
        .alter(schema(1, &[long(1, "k", false), long(4, "w", false)]))
        .snap(3, Some(2), "overwrite", 1, Some((&own(), 5)));
    assert!(check(&m, 1).is_clean());
    // A later ALTER is compared with snapshot 3's schema; a foreign snapshot before the
    // base under the current id is not named.
    m.alter(schema(2, &[long(1, "k", false)]));
    assert_eq!(check(&m, 1), changed(3, 3, MetadataChange::Schema, None));
}

#[test]
fn a_base_without_schema_id_is_unrecognized() {
    let mut m = Meta::new();
    let s = m.snapshots[0].as_object_mut().unwrap();
    s.remove("schema-id");
    assert!(matches!(
        check(&m, 1),
        TableCheck::MetadataChanged {
            change: MetadataChange::Unrecognized { .. },
            ..
        }
    ));
}

#[test]
fn a_branch_is_checked_on_its_own_line() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, Some((&own(), 1)))
        .snap(3, Some(1), "append", 0, None);
    m.main = Some(3);
    m.branches.push(("mv", 2));
    let on_branch = check_metadata(&m.build(), "mv", 1, &own(), UUID).unwrap();
    assert!(on_branch.is_clean(), "{on_branch:?}");
    // A branch that does not exist has no head: not a descendant.
    let missing = check_metadata(&m.build(), "gone", 1, &own(), UUID).unwrap();
    assert!(matches!(missing, TableCheck::ModifiedExternally { .. }));
}

#[test]
fn newest_own_commit_walks_the_ref() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, Some((&own(), 4)))
        .snap(3, Some(2), "append", 0, Some((&other(), 9)))
        .snap(4, Some(3), "replace", 0, None);
    let found = newest_own(&m.build(), "main", &own()).unwrap().unwrap();
    assert_eq!(found.version, version(Some(2)));
    assert_eq!(found.epoch, 4);
    let keys: Vec<&str> = found.tags.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(
        keys,
        [
            "krishiv.epoch",
            "krishiv.query-id",
            "krishiv.sink-id",
            "krishiv.write-id"
        ]
    );
    // A snapshot of ours off the ref's line is not committed there.
    m.snap(5, Some(1), "append", 0, None);
    let off = newest_own(&m.build(), "main", &own()).unwrap();
    assert_eq!(off.unwrap().version, version(Some(1)));
    assert_eq!(
        newest_own(&m.build(), "main", &SinkMark::new(UUID, "x").unwrap()).unwrap(),
        None
    );
}

/// A catalog that answers every load with one metadata.
struct Fixed(TableMetadata);

#[async_trait]
impl CommitTable for Fixed {
    fn name(&self) -> String {
        "lake.db.mv".to_owned()
    }

    async fn commit(&self, _: Vec<TableRequirement>, _: Vec<TableUpdate>) -> CommitOutcome {
        CommitOutcome::Unknown("not in this test".to_owned())
    }

    async fn load(&self, all: bool) -> Result<TableMetadata, KrishivError> {
        assert!(all, "the MV check loads every snapshot");
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn mv_table_through_the_trait() {
    let mut m = Meta::new();
    m.snap(2, Some(1), "append", 0, Some((&own(), 1)));
    let t = IcebergMvTable::new(Arc::new(Fixed(m.build())), "main");
    let c = t.check(version(Some(1)), &own(), UUID).await.unwrap();
    assert_eq!(c.head(), &version(Some(2)));
    let newest = t.newest_own_commit(&own()).await.unwrap().unwrap();
    assert_eq!(newest.version, version(Some(2)));

    for wrong in [
        TableVersion::Delta { version: 1 },
        TableVersion::Iceberg {
            table_uuid: UUID.to_owned(),
            ref_name: "other".to_owned(),
            snapshot_id: Some(1),
        },
        version(None),
    ] {
        let err = t.check(wrong, &own(), UUID).await.unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::InternalError);
    }
}
