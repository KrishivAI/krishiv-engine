// SPDX-License-Identifier: Apache-2.0
//! `a_file_with_a_matching_row_always_conflicts`: the random rows, partition
//! specs, writers and predicates of `plan::prop_tests`, as files a concurrent
//! commit added. A file holding a row the filter accepts must fail the commit
//! whatever its kind (data file, position delete file, deletion vector,
//! equality delete file), whichever of its bounds and counts are missing, and
//! when its spec is not the table's newest.

use iceberg::spec::Operation;
use krishiv_io::PushdownExpr;
use proptest::prelude::*;

use super::validate::{Change, Checks, History, Judge, Validation, check};
use crate::plan::entry::{
    ContentFile, ContentKind, DataFileEntry, DeleteFileEntry, DeleteKind, EntryStatus,
    FileFormatKind, LiveEntry, ManifestContent, ManifestFileEntry,
};
use crate::plan::prop_tests::{
    Case, Row, build, candidate_fields, case, eval, fields, metrics, row_strategy,
};

/// The spec the second half of the files is written with.
const OLDER_SPEC: i32 = 2;

#[derive(Debug, Clone, Copy)]
enum Kind {
    Data,
    /// A position delete file without `row` metrics.
    PositionDeletes,
    DeletionVector,
    /// An equality delete file on this column, whose metrics on the other
    /// columns describe another row than those it deletes.
    EqualityDeletes(i32),
}

/// What a writer left out.
#[derive(Debug, Clone)]
struct Missing {
    /// Per column, bits: lower bound, upper bound, value, null, NaN count.
    columns: Vec<u8>,
    /// Per partition field, bits: lower bound, upper bound, `contains_nan`.
    summaries: Vec<u8>,
    /// The manifest has no partition summaries.
    no_summaries: bool,
}

fn kind() -> impl Strategy<Value = Kind> {
    prop_oneof![
        Just(Kind::Data),
        Just(Kind::PositionDeletes),
        Just(Kind::DeletionVector),
        (1..=6_i32).prop_map(Kind::EqualityDeletes),
    ]
}

/// Nothing missing half of the time.
fn missing() -> impl Strategy<Value = Missing> {
    let bits = |top: u8, len: usize| {
        prop_oneof![Just(vec![0; len]), prop::collection::vec(0..top, len..=len),]
    };
    (
        bits(32, fields().len()),
        bits(8, 4),
        prop::bool::weighted(0.1),
    )
        .prop_map(|(columns, summaries, no_summaries)| Missing {
            columns,
            summaries,
            no_summaries,
        })
}

/// `f`, holding `rows`, as a file of `kind`.
fn of_kind(mut f: ContentFile, rows: &[Row], other: &Row, kind: Kind, case: &Case) -> ContentFile {
    let clear = |f: &mut ContentFile| {
        f.value_counts.clear();
        f.null_counts.clear();
        f.nan_counts.clear();
        f.lower_bounds.clear();
        f.upper_bounds.clear();
    };
    match kind {
        Kind::Data => {}
        Kind::PositionDeletes => {
            f.content = ContentKind::PositionDeletes;
            clear(&mut f);
        }
        Kind::DeletionVector => {
            f.content = ContentKind::PositionDeletes;
            f.format = FileFormatKind::Puffin;
            f.referenced_data_file = Some("of.parquet".to_owned());
            f.content_offset = Some(4);
            f.content_size_in_bytes = Some(40);
            clear(&mut f);
        }
        Kind::EqualityDeletes(key) => {
            f.content = ContentKind::EqualityDeletes;
            f.equality_ids = Some(vec![key]);
            clear(&mut f);
            metrics(std::slice::from_ref(other), case.writer, &mut f);
            let mut own = f.clone();
            clear(&mut own);
            metrics(rows, case.writer, &mut own);
            let copy = |to: &mut std::collections::BTreeMap<i32, u64>, from: Option<&u64>| {
                to.remove(&key);
                to.extend(from.map(|n| (key, *n)));
            };
            copy(&mut f.value_counts, own.value_counts.get(&key));
            copy(&mut f.null_counts, own.null_counts.get(&key));
            copy(&mut f.nan_counts, own.nan_counts.get(&key));
            f.lower_bounds.remove(&key);
            f.upper_bounds.remove(&key);
            f.lower_bounds.extend(own.lower_bounds.remove_entry(&key));
            f.upper_bounds.extend(own.upper_bounds.remove_entry(&key));
        }
    }
    f
}

fn drop_metrics(f: &mut ContentFile, missing: &Missing) {
    for (field, bits) in fields().iter().zip(&missing.columns) {
        if bits & 1 != 0 {
            f.lower_bounds.remove(&field.id);
        }
        if bits & 2 != 0 {
            f.upper_bounds.remove(&field.id);
        }
        if bits & 4 != 0 {
            f.value_counts.remove(&field.id);
        }
        if bits & 8 != 0 {
            f.null_counts.remove(&field.id);
        }
        if bits & 16 != 0 {
            f.nan_counts.remove(&field.id);
        }
    }
}

fn drop_summaries(m: &mut ManifestFileEntry, missing: &Missing) {
    if missing.no_summaries {
        m.partitions = None;
    }
    for (s, bits) in m.partitions.iter_mut().flatten().zip(&missing.summaries) {
        if bits & 1 != 0 {
            s.lower = None;
        }
        if bits & 2 != 0 {
            s.upper = None;
        }
        if bits & 4 != 0 {
            s.contains_nan = None;
        }
    }
}

/// The history of one snapshot that added `file` in `manifest`.
fn added(file: ContentFile, kind: Kind, mut manifest: ManifestFileEntry) -> History {
    let entry = DataFileEntry {
        file,
        status: EntryStatus::Added,
        snapshot_id: 2,
        data_sequence_number: Some(2),
        file_sequence_number: Some(2),
    };
    let delete = |entry, kind| LiveEntry::Delete(DeleteFileEntry { entry, kind });
    let entry = match kind {
        Kind::Data => LiveEntry::Data(entry),
        Kind::PositionDeletes => delete(entry, DeleteKind::PositionDelete),
        Kind::DeletionVector => delete(entry, DeleteKind::DeletionVector),
        Kind::EqualityDeletes(_) => delete(entry, DeleteKind::EqualityDelete),
    };
    manifest.content = match kind {
        Kind::Data => ManifestContent::Data,
        _ => ManifestContent::Deletes,
    };
    History {
        snapshots: vec![(2, Operation::Overwrite)],
        changes: vec![Change {
            snapshot_id: 2,
            operation: Operation::Overwrite,
            manifest,
            entries: vec![entry],
        }],
        start_sequence: 1,
        v1: false,
        default_spec: 1,
    }
}

/// A serializable statement's checks of added files, with `filter`.
fn validation(filter: &PushdownExpr) -> Validation {
    Validation {
        checks: Checks {
            added_data_files: true,
            added_delete_files: true,
            added_dvs: false,
            removed_data_files: false,
            new_deletes_for_replaced: false,
            deleted_data_files: false,
            history: false,
        },
        filter: Some(filter.clone()),
        filter_text: "true".to_owned(),
        ..Validation::none()
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    #[test]
    fn a_file_with_a_matching_row_always_conflicts(
        c in case(),
        older in prop::collection::vec(0..candidate_fields().len(), 0..4),
        kinds in prop::collection::vec(kind(), 1..8),
        missing in missing(),
        other in row_strategy(),
    ) {
        let (mut specs, files, manifests) = build(&c);
        let mut halves = vec![(files, manifests)];
        let (older_specs, mut files, mut manifests) = build(&Case { spec_fields: older, ..c.clone() });
        for mut spec in older_specs.into_values() {
            spec.spec_id = OLDER_SPEC;
            specs.insert(OLDER_SPEC, spec);
        }
        files.iter_mut().for_each(|(f, _)| f.spec_id = OLDER_SPEC);
        manifests.iter_mut().for_each(|(m, _)| m.spec_id = OLDER_SPEC);
        halves.push((files, manifests));
        let judge = Judge::new(fields(), specs);

        for (files, manifests) in halves {
            for (mut manifest, members) in manifests {
                drop_summaries(&mut manifest, &missing);
                for i in members {
                    let (file, rows) = &files[i];
                    let kind = kinds[i % kinds.len()];
                    let mut file = of_kind(file.clone(), rows, &other, kind, &c);
                    drop_metrics(&mut file, &missing);
                    let history = added(file, kind, manifest.clone());
                    for e in &c.predicates {
                        if rows.iter().any(|r| eval(e, r) == Some(true)) {
                            prop_assert!(
                                check(&history, &validation(e), &judge).is_some(),
                                "{:?} misses a {:?} file: {:?}", e, kind, history.changes[0].entries
                            );
                        }
                    }
                }
            }
        }
    }
}
