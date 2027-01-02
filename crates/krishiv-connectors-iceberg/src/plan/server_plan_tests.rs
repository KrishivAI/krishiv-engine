// SPDX-License-Identifier: Apache-2.0
//! Tests of the scan tasks a REST catalog plans ([`super::server_plan`]): the
//! JSON of the REST specification and of Java's client library, and what is refused.

use krishiv_io::{ColumnPath, ScalarValue};
use krishiv_types::StructType;
use serde_json::{Value, json};

use super::bounds::decode;
use super::entry::PartitionValue;
use super::rest_filter::{SnapshotNames, rest_filter};
use super::server_plan::{PlanBuilder, ScanTasks};
use super::snapshot::TableSnapshot;
use super::types::{IcebergType, PartitionFieldInfo, PartitionSpecInfo, SchemaField, Transform};
use super::{DeleteIndex, FileFormatKind, ScanPlan};

/// A table of `id` (int) and `name` (string): spec 0 has no fields, spec 1 is `id`.
pub(crate) fn snapshot() -> TableSnapshot {
    let field = |id, name: &str, ty| SchemaField {
        id,
        path: ColumnPath::new(name),
        ty,
    };
    let by_id = PartitionFieldInfo::new(
        1000,
        1,
        "id".to_owned(),
        Transform::Identity,
        Some(IcebergType::Int),
    );
    let spec = |spec_id, fields| (spec_id, PartitionSpecInfo { spec_id, fields });
    TableSnapshot {
        table_uuid: "9c12d441-03fe-4693-9a96-a0705ddf69c1".to_owned(),
        format_version: 3,
        snapshot_id: Some(7),
        sequence_number: Some(3),
        timestamp_ms: Some(1),
        manifest_list: None,
        encrypted: false,
        manifest_list_key: None,
        schema_id: 0,
        schema: StructType::new(Vec::new()),
        fields: vec![
            field(1, "id", IcebergType::Int),
            field(2, "name", IcebergType::String),
        ],
        partition_specs: [spec(0, Vec::new()), spec(1, vec![by_id])].into(),
    }
}

/// `base` with the members of `more` set.
fn with(mut base: Value, more: Value) -> Value {
    if let (Some(base), Value::Object(more)) = (base.as_object_mut(), more) {
        base.extend(more);
    }
    base
}

pub(crate) fn data(path: &str) -> Value {
    json!({
        "spec-id": 0, "partition": [], "content": "data", "file-path": path,
        "file-format": "parquet", "file-size-in-bytes": 100, "record-count": 10,
    })
}

fn position(path: &str) -> Value {
    with(data(path), json!({ "content": "position-deletes" }))
}

fn equality(path: &str) -> Value {
    with(
        data(path),
        json!({ "content": "equality-deletes", "equality-ids": [1] }),
    )
}

fn vector(path: &str, offset: i64) -> Value {
    with(
        position(path),
        json!({ "file-format": "puffin", "content-offset": offset, "content-size-in-bytes": 40 }),
    )
}

fn task(file: &Value, deletes: &[u64]) -> Value {
    json!({ "data-file": file, "delete-file-references": deletes })
}

fn plan(answers: &[Value]) -> Result<(ScanPlan, DeleteIndex), String> {
    let mut builder = PlanBuilder::new(&snapshot(), &[], None);
    for answer in answers {
        let tasks: ScanTasks = serde_json::from_value(answer.clone()).map_err(|e| e.to_string())?;
        builder.add(
            tasks.delete_files.unwrap_or_default(),
            tasks.file_scan_tasks.unwrap_or_default(),
        )?;
    }
    Ok(builder.finish())
}

fn answer(deletes: &[Value], tasks: &[Value]) -> Value {
    json!({ "delete-files": deletes, "file-scan-tasks": tasks })
}

#[track_caller]
fn refused(answers: &[Value], part: &str) {
    match plan(answers) {
        Ok(_) => panic!("not refused: {part}"),
        Err(e) => assert!(e.contains(part), "{e}"),
    }
}

#[test]
fn deletes_are_those_the_catalog_names() {
    let (plan, index) = plan(&[
        answer(
            &[position("p"), equality("e")],
            &[task(&data("b"), &[1, 0, 1]), task(&data("a"), &[1])],
        ),
        // Indexes are per answer; the same file again is one file.
        answer(
            &[equality("e")],
            &[task(&data("c"), &[0]), task(&data("d"), &[])],
        ),
    ])
    .unwrap();
    let paths: Vec<_> = plan
        .tasks
        .iter()
        .map(|t| t.file.file.path.as_str())
        .collect();
    assert_eq!(paths, ["a", "b", "c", "d"]);
    assert_eq!(plan.snapshot_id, Some(7));
    assert_eq!(plan.delete_files.len(), 2);
    assert!(index.has_equality_deletes());
    let counts: Vec<_> = plan
        .tasks
        .iter()
        .map(|t| {
            let d = index.for_data_file(&t.file).unwrap();
            (d.position_deletes.len(), d.equality_deletes.len())
        })
        .collect();
    assert_eq!(counts, [(0, 1), (1, 1), (0, 1), (0, 0)]);
}

#[test]
fn a_file_outside_the_plan_has_unknown_deletes() {
    let one = answer(&[position("p")], &[task(&data("a"), &[0])]);
    let (_, index) = plan(&[one]).unwrap();
    let (other, _) = plan(&[answer(&[], &[task(&data("x"), &[])])]).unwrap();
    assert!(index.for_data_file(&other.tasks[0].file).is_err());
}

#[test]
fn a_deletion_vector_replaces_position_deletes() {
    let (plan, _) = plan(&[answer(
        &[position("p"), vector("v", 4), vector("v", 44)],
        &[task(&data("a"), &[0, 1]), task(&data("b"), &[2])],
    )])
    .unwrap();
    let deletes = &plan.tasks[0].deletes;
    assert!(deletes.position_deletes.is_empty());
    let file = &deletes.deletion_vector.as_ref().unwrap().entry.file;
    assert_eq!(file.format, FileFormatKind::Puffin);
    assert_eq!(file.content_offset, Some(4));
    assert_eq!(file.referenced_data_file.as_deref(), Some("a"));
    assert!(plan.tasks[1].deletes.deletion_vector.is_some());
}

#[test]
fn both_forms_of_a_partition_are_read() {
    let spec = |partition| with(data("a"), json!({ "spec-id": 1, "partition": partition }));
    let read = |file| {
        let (plan, _) = plan(&[answer(&[], &[task(&file, &[])])]).unwrap();
        plan.tasks[0].file.file.partition.clone()
    };
    let array = read(spec(json!([5])));
    assert_eq!(array.len(), 1);
    assert_eq!(array, read(spec(json!({ "1000": 5 }))));
    let null = read(spec(json!([null])));
    assert_ne!(array, null);
    // Java leaves a null value out of the object.
    assert_eq!(null, read(spec(json!({}))));
    assert_eq!(null, read(spec(json!({ "1000": null }))));
    // Java's names, and no partition for a spec without fields.
    let java = json!({
        "spec-id": 0, "content": "DATA", "file-path": "a", "file-format": "PARQUET",
        "file-size-in-bytes": 1, "record-count": 1,
    });
    assert!(read(java).is_empty());
}

/// The snapshot was written with `x float`, `n int` and `d date`, and is read with the types they were
/// promoted to: the catalog writes the shortest text of the float, which is another `double`.
#[test]
fn values_are_read_with_the_types_of_the_snapshots_schema() {
    let field = |id, name: &str, ty| SchemaField {
        id,
        path: ColumnPath::new(name),
        ty,
    };
    let by = |field_id, source_id, name: &str, ty| {
        let name = name.to_owned();
        PartitionFieldInfo::new(field_id, source_id, name, Transform::Identity, Some(ty))
    };
    let mut snapshot = snapshot();
    snapshot.fields = vec![
        field(1, "x", IcebergType::Double),
        field(2, "n", IcebergType::Long),
        field(3, "d", IcebergType::Timestamp),
    ];
    let fields = vec![
        by(1000, 1, "x", IcebergType::Double),
        by(1001, 2, "n", IcebergType::Long),
        by(1002, 3, "d", IcebergType::Timestamp),
    ];
    let spec = PartitionSpecInfo { spec_id: 1, fields };
    snapshot.partition_specs = [(1, spec)].into();
    let recorded = [
        field(1, "x", IcebergType::Float),
        field(2, "n", IcebergType::Int),
        field(3, "d", IcebergType::Date),
    ];
    let read = |recorded: &[SchemaField], tuple: &Value| {
        let bounds = json!({ "keys": [1, 2, 3], "values": tuple });
        let file = with(
            data("a"),
            json!({ "spec-id": 1, "partition": tuple, "lower-bounds": bounds, "upper-bounds": bounds }),
        );
        let tasks: ScanTasks =
            serde_json::from_value(answer(&[], &[task(&file, &[])])).map_err(|e| e.to_string())?;
        let mut builder = PlanBuilder::new(&snapshot, recorded, None);
        builder.add(Vec::new(), tasks.file_scan_tasks.unwrap_or_default())?;
        Ok::<_, String>(builder.finish().0.tasks.remove(0).file.file.clone())
    };
    let float = f64::from(0.1_f32);
    let day = 19_723 * 86_400_000_000;
    let types = [
        IcebergType::Double,
        IcebergType::Long,
        IcebergType::Timestamp,
    ];
    let want = [
        ScalarValue::Float64(float),
        ScalarValue::Int64(7),
        ScalarValue::TimestampMicros(day),
    ];
    // The second tuple is of a catalog that answers in the promoted types.
    for tuple in [
        json!([0.1, 7, "2024-01-01"]),
        json!([float, 7, "2024-01-01T00:00:00"]),
    ] {
        let file = read(&recorded, &tuple).unwrap();
        for (i, (ty, want)) in types.iter().zip(&want).enumerate() {
            let PartitionValue::Value(bytes) = &file.partition[i] else {
                panic!("{tuple}: {:?}", file.partition);
            };
            assert_eq!(decode(bytes, ty).as_ref(), Some(want), "{tuple}");
        }
        for bounds in [&file.lower_bounds, &file.upper_bounds] {
            assert_eq!(
                decode(&bounds[&1], &types[0]).as_ref(),
                Some(&want[0]),
                "{tuple}"
            );
            assert_eq!(
                decode(&bounds[&2], &types[1]).as_ref(),
                Some(&want[1]),
                "{tuple}"
            );
        }
    }
    // With no schema recorded the types are those of the read.
    let file = read(&[], &json!([0.1, 7, "2024-01-01T00:00:00"])).unwrap();
    assert_eq!(
        decode(&file.upper_bounds[&1], &types[0]),
        Some(ScalarValue::Float64(0.1))
    );
    assert!(read(&[], &json!([0.1, 7, "2024-01-01"])).is_err());
    assert!(read(&recorded, &json!([0.1, 7, "x"])).is_err());
    // Halfway between two floats, or past the largest: not the `double` of that number either.
    for x in [
        json!(16_777_217),
        json!(18_014_399_583_223_809_i64),
        json!(1e39),
    ] {
        let error = read(&recorded, &json!([x, 7, "2024-01-01"])).unwrap_err();
        assert!(error.contains("partition value of x"), "{x}: {error}");
        assert!(
            read(&[], &json!([x, 7, "2024-01-01T00:00:00"])).is_ok(),
            "{x}"
        );
    }
    // A float's own text is taken, and so is one without a number.
    for (x, want) in [
        (json!(16_777_216), 16_777_216.0),
        (json!("Infinity"), f64::INFINITY),
    ] {
        let file = read(&recorded, &json!([x, 7, "2024-01-01"])).unwrap();
        let PartitionValue::Value(bytes) = &file.partition[0] else {
            panic!("{x}: {:?}", file.partition);
        };
        assert_eq!(
            decode(bytes, &types[0]),
            Some(ScalarValue::Float64(want)),
            "{x}"
        );
    }
}

#[test]
fn only_a_residual_filter_that_is_true_is_taken() {
    let with_filter = |filter: &Value| {
        let mut task = task(&data("a"), &[]);
        task["residual-filter"] = filter.clone();
        [answer(&[], &[task])]
    };
    for filter in [
        json!(true),
        json!({ "type": "true" }),
        json!({ "type": "literal", "value": true }),
    ] {
        let (plan, _) = plan(&with_filter(&filter)).unwrap();
        assert_eq!(plan.tasks.len(), 1, "{filter}");
    }
    for filter in [
        json!(false),
        json!(null),
        json!({ "type": "false" }),
        json!({ "type": "literal", "value": false }),
        json!({ "type": "eq", "term": "id", "value": 1 }),
    ] {
        refused(&with_filter(&filter), "residual filter");
    }
}

#[test]
fn with_a_filter_sent_a_residual_filter_is_what_is_left_of_it() {
    let add = |filter: Value| {
        let mut task = task(&data("a"), &[]);
        task["residual-filter"] = filter;
        let tasks: ScanTasks = serde_json::from_value(answer(&[], &[task])).unwrap();
        let snapshot = snapshot();
        let id = krishiv_io::PushdownExpr::cmp(
            krishiv_io::ColumnPath::new("id"),
            krishiv_io::CmpOp::Eq,
            krishiv_io::ScalarValue::Int32(1),
        );
        let names = SnapshotNames::unchanged(&snapshot.fields);
        let sent = rest_filter([&id], &snapshot.fields, &names);
        let mut builder = PlanBuilder::new(&snapshot, &[], sent);
        builder
            .add(Vec::new(), tasks.file_scan_tasks.unwrap())
            .map(|()| builder.finish().0.tasks.len())
    };
    let eq = |v: i64| json!({ "type": "eq", "term": "id", "value": v });
    assert_eq!(add(json!(true)), Ok(1));
    assert_eq!(add(eq(1)), Ok(1));
    assert_eq!(add(json!(false)), Ok(0), "no row of the file matches");
    // What the query did not ask for would be dropped without a word.
    assert!(add(eq(2)).unwrap_err().contains("does not follow"));
    assert!(add(json!(null)).unwrap_err().contains("null"));
}

/// Answers arrive in any order, so the first description of a delete file must not win over another.
#[test]
fn a_delete_file_is_described_in_one_way() {
    let of = |name: &str, delete: &Value| {
        answer(std::slice::from_ref(delete), &[task(&data(name), &[0])])
    };
    let (e, read) = (equality("e"), plan);
    let (plan, _) = read(&[of("a", &e), of("b", &e)]).unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &plan.tasks[0].deletes.equality_deletes[0],
        &plan.tasks[1].deletes.equality_deletes[0],
    ));
    for change in [
        json!({ "equality-ids": [2] }),
        json!({ "file-size-in-bytes": 99_999 }),
        // No vector, whatever its format says.
        json!({ "file-format": "puffin", "equality-ids": [2] }),
        json!({ "file-format": "puffin" }),
    ] {
        let other = with(equality("e"), change);
        refused(&[of("a", &e), of("b", &other)], "described in two ways");
        // Such a file is read once per path: a range is no second file.
        let ranged = with(
            other,
            json!({ "content-offset": 4, "content-size-in-bytes": 40 }),
        );
        refused(&[of("a", &e), of("b", &ranged)], "described in two ways");
    }
    for file in [equality("e"), position("e")] {
        let ranged = with(file.clone(), json!({ "content-offset": 4 }));
        let (both, _) = read(&[of("a", &file), of("b", &ranged)]).unwrap();
        assert_eq!(both.delete_files.len(), 1);
    }
}

/// The errors come before the check of the locations, so a path may hold anything.
#[test]
fn an_error_shows_no_more_of_a_path_than_a_file_name() {
    for (path, shown) in [
        (
            "s3://key:hidden@bucket/hidden/f-1.parquet?X-Amz-Signature=hidden#hidden",
            "f-1.parquet",
        ),
        ("https://h/f.parquet?next=/hidden", "f.parquet"),
        ("s3://key:hidden@bucket", "bucket"),
        ("s3://h/f.parquet%3Fsig=hidden", "f.parquet"),
        ("s3://h/hidden/", "(name not shown)"),
        ("s3://h/\u{e9}hidden", "(name not shown)"),
    ] {
        let (a, e) = (data(path), equality(path));
        let no_columns = with(e.clone(), json!({ "equality-ids": [] }));
        let other = with(e.clone(), json!({ "record-count": 11 }));
        let meant = with(
            position(path),
            json!({ "referenced-data-file": format!("{path}x") }),
        );
        let v = vector(path, 4);
        let twice = [task(&a, &[]), task(&a, &[])];
        for wrong in [
            answer(
                &[],
                &[task(&with(a.clone(), json!({ "key-metadata": "00" })), &[])],
            ),
            answer(&[], &[task(&with(a.clone(), json!({ "spec-id": 9 })), &[])]),
            answer(
                &[],
                &[task(&with(a.clone(), json!({ "partition": [1] })), &[])],
            ),
            answer(&[], &[task(&e, &[])]),
            answer(&[], &[task(&a, &[7])]),
            answer(&[], &twice),
            answer(std::slice::from_ref(&a), &[]),
            answer(&[no_columns], &[]),
            answer(&[meant], &[task(&a, &[0])]),
            answer(&[e.clone(), other], &[task(&a, &[0, 1])]),
            answer(
                std::slice::from_ref(&v),
                &[task(&a, &[0]), task(&data("b"), &[0])],
            ),
            answer(&[v, vector(path, 44)], &[task(&a, &[0, 1])]),
        ] {
            let e = plan(&[wrong]).err().unwrap();
            assert!(e.contains(shown) && !e.contains("hidden"), "{e}");
        }
    }
}

#[test]
fn wrong_answers_are_refused() {
    let one = |file| [answer(&[], &[task(&file, &[])])];
    let a = || data("a");
    refused(
        &one(with(a(), json!({ "spec-id": 9 }))),
        "unknown partition spec 9",
    );
    refused(&one(with(a(), json!({ "partition": [1] }))), "has 1 values");
    let in_spec_1 = |p: Value| with(a(), json!({ "spec-id": 1, "partition": p }));
    refused(&one(in_spec_1(json!([]))), "has 0 values");
    refused(&one(in_spec_1(json!(["x"]))), "not of its type");
    refused(
        &one(in_spec_1(json!({ "1000": 1, "1001": 1 }))),
        "not in spec 1",
    );
    refused(
        &one(with(a(), json!({ "key-metadata": "00" }))),
        "encrypted",
    );
    refused(
        &one(with(a(), json!({ "file-format": "lance" }))),
        "unknown format",
    );
    refused(
        &one(with(a(), json!({ "content": "other" }))),
        "unknown content",
    );
    refused(&one(position("p")), "a delete file as data");
    let counts = json!({ "value-counts": { "keys": [1, 2], "values": [1] } });
    refused(&one(with(a(), counts)), "2 keys and 1 values");

    let twice = answer(&[], &[task(&a(), &[])]);
    refused(&[twice.clone(), twice], "in two scan tasks");
    refused(
        &[answer(&[position("p")], &[task(&a(), &[1])])],
        "delete file 1",
    );
    refused(&[answer(&[a()], &[])], "in the list of delete files");
    let no_columns = with(equality("e"), json!({ "equality-ids": [] }));
    refused(&[answer(&[no_columns], &[])], "names no columns");
    let no_offset = with(vector("v", 4), json!({ "content-offset": null }));
    refused(&[answer(&[no_offset], &[])], "no offset");
    let two = [task(&a(), &[0]), task(&data("b"), &[0])];
    refused(
        &[answer(&[vector("v", 4)], &two)],
        "named by two data files",
    );
    refused(
        &[answer(
            &[vector("v", 4), vector("v", 44)],
            &[task(&a(), &[0, 1])],
        )],
        "two deletion vectors",
    );
    let for_b = with(position("p"), json!({ "referenced-data-file": "b" }));
    refused(&[answer(&[for_b], &[task(&a(), &[0])])], "which is for b");
}
