// SPDX-License-Identifier: Apache-2.0
//! P4-T025's acceptance property: over random histories of appends, copy-on-write and
//! merge-on-read deletes and updates, equality deletes and their conversion, compactions,
//! rollbacks and changes of the partition spec, the changes
//! of `(s0, s1]` applied to the table at `s0` give the table at `s1`, for every ancestor `s0` of
//! every snapshot `s1`; a snapshot a rollback left behind is refused as a start.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_schema::DataType as A;
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, Literal, SnapshotReference,
    SnapshotRetention, Struct, Transform, UnboundPartitionSpec,
};
use iceberg::transform::create_transform_function;
use krishiv_exec::planner::{
    REWRITE_GROUP_OPTION, REWRITE_WRITE_MAX_OPTION, RowLevelOperation, RowLevelWrite,
};
use proptest::prelude::*;

use super::file_changes;
use super::rows::tests::{Rows, delta, table_at};
use crate::iceberg_v0::convert_race_tests::convert;
use crate::iceberg_v0::cow_tests::{Dml, add_deletes_in_spec, append, create};
use crate::iceberg_v0::maintenance_tests::{edit, make_current};
use crate::iceberg_v0::mor_tests::Mor;
use crate::iceberg_v0::provider_tests::{Env, batch, env, id_field, write_parquet};
use crate::iceberg_v0::sink_tests::{Catalog, range};
use crate::iceberg_v0::table::IcebergTable;

#[derive(Debug, Clone)]
enum Op {
    /// Appends this many rows with new ids.
    Append(i64),
    /// Deletes the rows with `id % 4 = .1`, merge-on-read when `.0`.
    Delete(bool, i64),
    /// Renames the rows with `id % 4 = .1`, merge-on-read when `.0`.
    Update(bool, i64),
    /// Another writer's equality delete of the ids `.1` and `.1 + 1`: under the
    /// table's default spec when `.0`, otherwise under the unpartitioned spec 0, which reaches
    /// the files of every spec.
    Equality(bool, i64),
    /// Makes [`spec_of`] this kind the default partition spec.
    Respec(u8),
    /// Converts the equality deletes to deletion vectors (v3 only).
    Convert,
    /// Rewrites the small files into one: a `replace` snapshot.
    Compact,
    /// Sets `main` back to an earlier snapshot.
    Rollback(prop::sample::Index),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (1..6i64).prop_map(Op::Append),
        3 => (any::<bool>(), 0..4i64).prop_map(|(m, k)| Op::Delete(m, k)),
        3 => (any::<bool>(), 0..4i64).prop_map(|(m, k)| Op::Update(m, k)),
        2 => (any::<bool>(), 0..12i64).prop_map(|(own, id)| Op::Equality(own, id)),
        2 => (0..4u8).prop_map(Op::Respec),
        2 => Just(Op::Compact),
        1 => Just(Op::Convert),
        1 => any::<prop::sample::Index>().prop_map(Op::Rollback),
    ]
}

/// Kind 0 is unpartitioned; the others partition by `x`, a bucket of `id` and a prefix of `name`.
fn spec_of(kind: u8) -> UnboundPartitionSpec {
    let builder = UnboundPartitionSpec::builder();
    match kind {
        0 => builder,
        1 => builder
            .add_partition_field(2, "x_identity", Transform::Identity)
            .unwrap(),
        2 => builder
            .add_partition_field(1, "id_bucket", Transform::Bucket(4))
            .unwrap(),
        _ => builder
            .add_partition_field(3, "name_trunc", Transform::Truncate(1))
            .unwrap(),
    }
    .build()
}

/// The partition of the row `id` (`range`'s columns; an update only appends to the name) under
/// the table's default spec.
fn partition_of(catalog: &Catalog, id: i64) -> Struct {
    let metadata = catalog.metadata();
    let fields = metadata.default_partition_spec().fields();
    Struct::from_iter(fields.iter().map(|f| {
        let value = match f.source_id {
            1 => Datum::long(id),
            2 => Datum::int(i32::try_from(id % 3).unwrap()),
            _ => Datum::string(format!("n{id}")),
        };
        let part = create_transform_function(&f.transform)
            .unwrap()
            .transform_literal(&value)
            .unwrap()
            .unwrap();
        Some(Literal::Primitive(part.literal().clone()))
    }))
}

fn equality_delete(
    env: &Env,
    name: &str,
    ids: &[i64],
    spec_id: i32,
    partition: Struct,
) -> iceberg::spec::DataFile {
    let path = env.at(name);
    let b = batch(
        vec![id_field("id", A::Int64, 1)],
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    );
    let size = write_parquet(&path, &b);
    let mut d = DataFileBuilder::default();
    d.content(DataContentType::EqualityDeletes)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(size)
        .record_count(u64::try_from(ids.len()).unwrap())
        .equality_ids(Some(vec![1]))
        .partition(partition)
        .partition_spec_id(spec_id);
    d.build().unwrap()
}

fn compact(env: &Env, catalog: &Arc<Catalog>) {
    let dml = Dml::open(env, catalog, RowLevelOperation::Delete);
    let options = BTreeMap::from([("min-input-files".to_owned(), "2".to_owned())]);
    for group in dml
        .table
        .plan_rewrite(
            &options,
            &krishiv_exec::planner::RewriteOrder::default(),
            None,
        )
        .unwrap()
    {
        let dml = Dml::open(env, catalog, RowLevelOperation::Delete);
        // On v3 the columns include the row lineage, which a rewrite keeps.
        let schema = dml.input();
        let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let select = format!("SELECT {} FROM t", columns.join(", "));
        let rows: Vec<_> = dml
            .query(dml.table.scan_files(&group.files).unwrap(), &select)
            .into_iter()
            .map(|b| arrow_array::RecordBatch::try_new(Arc::clone(&schema), b.columns().to_vec()))
            .collect::<Result<_, _>>()
            .unwrap();
        let all = arrow_select::concat::concat_batches(&schema, &rows).unwrap();
        let mut request = RowLevelWrite::new(
            RowLevelOperation::Delete,
            "`db`.`t`",
            Arc::clone(&schema),
            group.files.clone(),
            None,
        );
        request.write_id = Some(format!("compact-{}", crate::iceberg_v0::sink::unique_u64()));
        request
            .options
            .insert(REWRITE_GROUP_OPTION.to_owned(), String::new());
        request.options.insert(
            REWRITE_WRITE_MAX_OPTION.to_owned(),
            group.write_max_file_size.to_string(),
        );
        let sink = dml.table.group_rewriter(&request).unwrap();
        let input = krishiv_exec::testing::Batches::new(
            schema,
            vec![krishiv_types::batch::Batch::new(all)],
        );
        crate::iceberg_v0::sink_tests::run(env, sink, input, None)
            .0
            .unwrap();
    }
}

fn respec(catalog: &Arc<Catalog>, kind: u8) {
    let meta = edit(catalog.metadata(), |b| {
        b.add_partition_spec(spec_of(kind))
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
    });
    let name = format!("respec-{}", crate::iceberg_v0::sink::unique_u64());
    make_current(catalog, meta, &name);
}

fn apply(env: &Env, catalog: &Arc<Catalog>, op: &Op, next_id: &mut i64, seen: &[i64]) {
    let open = |kind| Dml::open(env, catalog, kind);
    let empty = catalog.metadata().current_snapshot().is_none();
    let only = |k: i64| format!("id % 4 = {k}");
    match op {
        Op::Append(n) => {
            append(env, catalog, range(*next_id, *next_id + n));
            *next_id += n;
        }
        Op::Respec(kind) => respec(catalog, *kind),
        _ if empty => {}
        Op::Delete(false, k) => open(RowLevelOperation::Delete).delete(&only(*k)).unwrap(),
        Op::Delete(true, k) => {
            Mor::open(env, catalog, RowLevelOperation::Delete)
                .delete(&only(*k))
                .unwrap();
        }
        Op::Update(false, k) => open(RowLevelOperation::Update)
            .update(&only(*k), "concat(name, '+')")
            .unwrap(),
        Op::Update(true, k) => {
            Mor::open(env, catalog, RowLevelOperation::Update)
                .update(&only(*k), "concat(name, '+')")
                .unwrap();
        }
        Op::Equality(own_spec, id) => {
            let m = catalog.metadata();
            let seq = m.last_sequence_number();
            let spec = if *own_spec {
                m.default_partition_spec_id()
            } else {
                0
            };
            add_deletes_in_spec(env, catalog, spec, |_| {
                [*id, *id + 1]
                    .iter()
                    .map(|id| {
                        let partition = if spec == 0 {
                            Struct::empty()
                        } else {
                            partition_of(catalog, *id)
                        };
                        let name = format!("eq-{seq}-{id}.parquet");
                        equality_delete(env, &name, &[*id], spec, partition)
                    })
                    .collect()
            });
        }
        Op::Convert => {
            if catalog.metadata().format_version() as u8 == 3 {
                convert(env, catalog, &[]).unwrap();
            }
        }
        Op::Compact => compact(env, catalog),
        Op::Rollback(at) => {
            let id = *at.get(seen);
            let meta = edit(catalog.metadata(), |b| {
                let branch = SnapshotRetention::branch(None, None, None);
                b.set_ref("main", SnapshotReference::new(id, branch))
                    .unwrap()
            });
            let name = format!("rollback-{}", crate::iceberg_v0::sink::unique_u64());
            make_current(catalog, meta, &name);
        }
    }
}

fn check(version: u8, ops: &[Op]) {
    let env = env();
    let t = create(&env, version, false, &[]);
    let catalog = Catalog::new(&t);
    let mut next_id = 0;
    let mut seen: Vec<i64> = Vec::new();
    for op in ops {
        apply(&env, &catalog, op, &mut next_id, &seen);
        // One operation may commit more than once (a compaction commits each file group).
        let metadata = catalog.metadata();
        let mut new = Vec::new();
        let mut at = metadata.current_snapshot_id();
        while let Some(id) = at.filter(|id| !seen.contains(id)) {
            new.push(id);
            at = metadata.snapshot_by_id(id).unwrap().parent_snapshot_id();
        }
        seen.extend(new.into_iter().rev());
    }
    let Some(head) = catalog.metadata().current_snapshot_id() else {
        return;
    };
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap();
    let metadata = catalog.metadata();
    let tables: BTreeMap<i64, Rows> = seen
        .iter()
        .map(|id| (*id, table_at(&env.rt, &table, *id)))
        .collect();
    for to in &seen {
        assert_eq!(
            delta(&env.rt, &table, None, *to),
            tables[to],
            "v{version} {ops:?}: from empty to {to}"
        );
        let mut at = metadata.snapshot_by_id(*to).unwrap().parent_snapshot_id();
        while let Some(from) = at {
            let mut got = tables[&from].clone();
            for (row, weight) in delta(&env.rt, &table, Some(from), *to) {
                let sum = got.entry(row.clone()).or_default();
                *sum += weight;
                if *sum == 0 {
                    got.remove(&row);
                }
            }
            assert_eq!(got, tables[to], "v{version} {ops:?}: ({from}, {to}]");
            at = metadata.snapshot_by_id(from).unwrap().parent_snapshot_id();
        }
    }
    let mut ancestors = vec![head];
    while let Some(p) = metadata
        .snapshot_by_id(*ancestors.last().unwrap())
        .unwrap()
        .parent_snapshot_id()
    {
        ancestors.push(p);
    }
    for left_behind in seen.iter().filter(|id| !ancestors.contains(id)) {
        let e = env
            .rt
            .block_on(file_changes(&table, Some(*left_behind), head))
            .unwrap_err();
        assert!(e.to_string().contains("is not a parent ancestor"), "{e}");
    }
}

#[test]
fn a_compaction_is_no_change() {
    for version in [2, 3] {
        check(
            version,
            &[
                Op::Append(3),
                Op::Append(3),
                Op::Delete(true, 1),
                Op::Compact,
                Op::Update(true, 2),
            ],
        );
    }
}

/// More files than the write has drivers, in one statement of each mode.
#[test]
fn a_statement_over_many_files() {
    for merge_on_read in [false, true] {
        let mut ops = vec![Op::Append(4); 6];
        ops.push(Op::Delete(merge_on_read, 0));
        ops.push(Op::Update(merge_on_read, 1));
        check(2, &ops);
    }
}

#[test]
fn a_conversion_is_no_change() {
    check(
        3,
        &[
            Op::Append(5),
            Op::Equality(false, 1),
            Op::Append(4),
            Op::Update(true, 3),
            Op::Equality(false, 5),
            Op::Convert,
            Op::Delete(false, 0),
        ],
    );
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    let mut next_id = 0;
    for op in [Op::Append(5), Op::Equality(false, 1)] {
        apply(&env, &catalog, &op, &mut next_id, &[]);
    }
    let before = catalog.metadata().current_snapshot_id().unwrap();
    assert_eq!(convert(&env, &catalog, &[]).unwrap().rows, 2);
    let after = catalog.metadata().current_snapshot_id().unwrap();
    assert_ne!(before, after);
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap();
    assert_eq!(
        delta(&env.rt, &table, Some(before), after),
        Rows::new(),
        "the conversion's own snapshot"
    );
}

#[test]
fn equality_deletes_between_other_commits() {
    check(
        2,
        &[
            Op::Append(5),
            Op::Equality(false, 1),
            Op::Append(4),
            Op::Update(true, 3),
            Op::Equality(false, 5),
            Op::Delete(false, 0),
        ],
    );
}

/// The files of the older spec keep their deletes, take new ones and lose them again to a
/// compaction, all after the default spec moved on.
#[test]
fn a_spec_change_keeps_the_deletes_of_older_files() {
    for version in [2, 3] {
        for (before, after) in [(0, 1), (1, 2), (2, 0), (1, 3)] {
            check(
                version,
                &[
                    Op::Respec(before),
                    Op::Append(6),
                    Op::Delete(true, 1),
                    Op::Respec(after),
                    Op::Append(6),
                    Op::Update(true, 2),
                    Op::Delete(false, 3),
                    Op::Compact,
                    Op::Delete(true, 0),
                ],
            );
        }
    }
}

/// An equality delete of a partitioned spec reaches the older files of that spec only, one of the
/// unpartitioned spec every older file.
#[test]
fn equality_deletes_written_under_an_older_spec() {
    check(
        2,
        &[
            Op::Respec(1),
            Op::Append(6),
            Op::Equality(true, 1),
            Op::Respec(2),
            Op::Append(6),
            Op::Equality(true, 3),
            Op::Equality(false, 7),
            Op::Append(3),
            Op::Compact,
        ],
    );
}

/// [`check`] compares the changelog with the scan; these are the rows themselves.
#[test]
fn the_changes_across_a_spec_change_are_these_rows() {
    let env = env();
    let catalog = Catalog::new(&create(&env, 2, false, &[]));
    let mut next_id = 0;
    let mut run = |op: Op| {
        apply(&env, &catalog, &op, &mut next_id, &[]);
        catalog.metadata().current_snapshot_id()
    };
    run(Op::Respec(1));
    let from = run(Op::Append(6));
    run(Op::Equality(true, 1));
    run(Op::Respec(2));
    run(Op::Append(2));
    // Ids 3 and 4 are in files of the identity spec, which a bucket's delete does not reach.
    run(Op::Equality(true, 3));
    let to = run(Op::Delete(true, 0)).unwrap();
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap();
    let expected: Rows = [
        ("0|0|n0", -1),
        ("1|1|n1", -1),
        ("2|2|n2", -1),
        ("4|1|n4", -1),
        ("6|0|n6", 1),
        ("7|1|n7", 1),
    ]
    .map(|(row, weight)| (row.to_owned(), weight))
    .into();
    assert_eq!(delta(&env.rt, &table, from, to), expected);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn the_changes_of_a_range_are_the_difference_of_its_ends(
        version in 2..=3u8,
        ops in prop::collection::vec(op(), 1..10),
    ) {
        check(version, &ops);
    }
}
