// SPDX-License-Identifier: Apache-2.0
//! The plan file: what it keeps, and what a damaged or edited one is refused
//! for.

use super::*;

fn unit(path: &str, version: VersionToken, group: u32, rows: u64) -> LoaderUnit {
    let start = u64::from(group) * 1_000 + 4;
    LoaderUnit {
        kind: UnitKind::ParquetRowGroup,
        file: SplitFileRef {
            store: StoreId::new("s3://bucket"),
            path: Path::parse(path).unwrap(),
            size: 10_000,
            version,
            modified_micros: Some(1_700_000_000_000_000),
        },
        group,
        bytes: start..start + 1_000,
        group_rows: 100,
        size: UnitSize {
            rows,
            bytes: rows * 8,
            decoded_bytes: 800,
        },
    }
}

fn plan() -> LoaderPlan {
    let units = vec![
        unit("t/a.parquet", VersionToken::ETag("\"x\"".into()), 0, 90),
        unit("t/a.parquet", VersionToken::ETag("\"x\"".into()), 2, 0),
        unit("t/b.parquet", VersionToken::Modified(5), 0, 100),
        unit("t/c \u{e9}.parquet", VersionToken::Immutable, 1, 7),
    ];
    let order = OrderSettings {
        global_batch: 16,
        lanes: 2,
        window_units: 1,
        seed: u64::MAX,
        shuffle: true,
        epoch_end: EpochEnd::Pad,
    };
    let settings = BTreeMap::from([("ansi".to_owned(), "true".to_owned())]);
    LoaderPlan {
        table: "s3://bucket/t".to_owned(),
        table_version: None,
        plan_hash: plan_hash(&units, &order, &settings, b"query"),
        units: units.into(),
        query: vec![0, 1, 0xfe, 0xff],
        schema: "{\"type\":\"struct\"}".to_owned(),
        keep_arrow: vec!["caption".to_owned()],
        order,
        settings,
        read_hash: ReadHash {
            version: 1,
            hash: "ab".to_owned(),
        },
    }
}

/// The plan file with one text replaced and the checksum computed again.
fn edited(from: &str, to: &str) -> Vec<u8> {
    let text = String::from_utf8(plan().to_bytes()).unwrap();
    let (_, body) = text.trim_end().split_once('\n').unwrap();
    assert!(body.contains(from), "{from} is not in {body}");
    let body = body.replacen(from, to, 1);
    let sum = checksum(PLAN_FORMAT_VERSION, body.as_bytes());
    format!("{MAGIC} {PLAN_FORMAT_VERSION} sha256:{sum}\n{body}\n").into_bytes()
}

fn refusal(bytes: &[u8]) -> String {
    let error = LoaderPlan::from_bytes(bytes).unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("KRISHIV_ML_LOADER.INVALID_PLAN_FILE"),
        "{text}"
    );
    text
}

#[test]
fn a_plan_file_gives_the_plan_back() {
    let plan = plan();
    let bytes = plan.to_bytes();
    assert_eq!(LoaderPlan::from_bytes(&bytes).unwrap(), plan);
    assert_eq!(plan.to_bytes(), bytes);
}

#[test]
fn damage_is_found_at_every_byte() {
    let bytes = plan().to_bytes();
    // The last byte is the final newline, which carries nothing.
    for at in 0..bytes.len() - 1 {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        assert!(LoaderPlan::from_bytes(&damaged).is_err(), "byte {at}");
        assert!(LoaderPlan::from_bytes(&bytes[..at]).is_err(), "cut at {at}");
    }
}

#[test]
fn another_version_is_named_before_anything_else_is_read() {
    let newer = format!("{MAGIC} 2 sha512:zz\nnot json");
    assert!(refusal(newer.as_bytes()).contains("format version 2"));
    assert!(refusal(b"PAR1").contains("not a loader plan"));
    assert!(refusal(b"").contains("not a loader plan"));
    let order = edited(
        "\"version\":1,\"window_units\"",
        "\"version\":9,\"window_units\"",
    );
    assert!(refusal(&order).contains("order version 9"));
}

#[test]
fn an_edited_file_is_refused_for_what_no_planner_writes() {
    for (from, to, message) in [
        ("parquet_row_group", "python_call", "kind `python_call`"),
        ("\"deletes\":null", "\"deletes\":[1]", "has deletes"),
        ("t/a.parquet", "t/../a.parquet", "the path"),
        ("t/a.parquet", "t/z.parquet", "not in order"),
        ("t/a.parquet", "t/b.parquet", "not in order"),
        ("[2,2004,3004", "[0,2004,3004", "a row group"),
        ("[2,2004,3004", "[2,4,1004", "a row group"),
        ("[2,2004,3004", "[2,3004,3004", "a row group"),
        ("[2,2004,3004", "[2,2004,30040", "a row group"),
        ("[2,2004,3004", "[4294967296,2004,3004", "a row group"),
        ("[2,2004,3004", "[-2,2004,3004", "a row group"),
        (",100,90,", ",100,101,", "a row group"),
        (
            ",100,90,",
            ",18446744073709551615,18446744073709551615,",
            "a row count",
        ),
        ("\"lanes\":2", "\"lanes\":0", "lanes"),
        ("\"lanes\":2", "\"lanes\":3", "lanes"),
        ("\"lanes\":2", "\"lanes\":\"2\"", "wrong type"),
        ("\"epoch_end\":\"pad\"", "\"epoch_end\":\"wrap\"", "`wrap`"),
        ("\"ansi\":\"true\"", "\"ansi\":true", "ansi"),
        ("\"query\":\"0001feff\"", "\"query\":\"0001fef\"", "hex"),
        ("\"query\":\"0001feff\"", "\"query\":\"0001fe+f\"", "hex"),
        ("\"schema\"", "\"scheme\"", "no `schema`"),
    ] {
        let error = refusal(&edited(from, to));
        assert!(error.contains(message), "{from} -> {to}: {error}");
    }
}

#[test]
fn the_plan_hash_follows_every_part_that_moves_a_row() {
    let base = plan();
    let of = |p: &LoaderPlan, query: &[u8]| plan_hash(&p.units, &p.order, &p.settings, query);
    // Computed outside this code from the documented fields. Never edit: a
    // state saved by an earlier release must still fit.
    assert_eq!(
        base.plan_hash,
        "0de005dffc901dc9522976bd449c3739cc00440fdf563238b022b6ab75313756"
    );
    let mut hashes = vec![base.plan_hash.clone(), of(&base, b"query2")];
    let mut units = |edit: &dyn Fn(&mut LoaderUnit)| {
        let mut p = plan();
        let mut list = p.units.to_vec();
        edit(&mut list[0]);
        p.units = list.into();
        hashes.push(of(&p, b"query"));
    };
    units(&|u| u.size.rows -= 1);
    units(&|u| u.group = 1);
    units(&|u| u.group_rows += 1);
    units(&|u| u.file.size += 1);
    units(&|u| u.file.version = VersionToken::ETag("\"y\"".into()));
    for edit in [
        (|o| o.seed = 1) as fn(&mut OrderSettings),
        |o| o.shuffle = false,
        |o| o.global_batch = 32,
        |o| o.lanes = 4,
        |o| o.window_units = 2,
        |o| o.epoch_end = EpochEnd::Drop,
    ] {
        let mut p = plan();
        edit(&mut p.order);
        hashes.push(of(&p, b"query"));
    }
    for (name, value) in [("ansi", "false"), ("zone", "UTC")] {
        let mut p = plan();
        p.settings.insert(name.to_owned(), value.to_owned());
        hashes.push(of(&p, b"query"));
    }
    let count = hashes.len();
    hashes.sort();
    hashes.dedup();
    assert_eq!(hashes.len(), count);

    let mut estimate = plan();
    let mut list = estimate.units.to_vec();
    list[0].size.bytes = 1;
    estimate.units = list.into();
    let reads = "krishiv.io.coalesceBytes".to_owned();
    estimate.settings.insert(reads, "1".to_owned());
    assert_eq!(of(&estimate, b"query"), base.plan_hash);
}

#[test]
fn like_keeps_the_old_hash_only_for_the_same_rows_in_the_same_order() {
    let mut old = plan();
    old.plan_hash = "from an older release".to_owned();
    let mut new = plan();
    let reads = "krishiv.io.coalesceBytes".to_owned();
    new.settings.insert(reads, "1".to_owned());
    assert!(new.take_hash(&old, b"q", b"q").is_empty());
    assert_eq!(new.plan_hash, old.plan_hash);

    let mut other = plan();
    other.order.seed = 1;
    other.settings.clear();
    let before = other.plan_hash.clone();
    assert_eq!(
        other.take_hash(&old, b"q", b"p"),
        ["the query", "the order settings", "the engine settings"]
    );
    assert_eq!(other.plan_hash, before);
}

#[test]
fn a_plan_is_outdated_when_the_query_reads_something_else() {
    let plan = plan();
    let hash = |version, hash: &str| ReadHash {
        version,
        hash: hash.to_owned(),
    };
    let settings = plan.settings.clone();
    // A later release computes its own version and the previous one.
    plan.check_current(&[hash(2, "cd"), hash(1, "ab")], &settings)
        .unwrap();
    let reason = |now: &[ReadHash], settings: &BTreeMap<_, _>| {
        let text = plan.check_current(now, settings).unwrap_err().to_string();
        assert!(text.contains("KRISHIV_ML_LOADER.PLAN_OUTDATED"), "{text}");
        text
    };
    assert!(reason(&[hash(1, "cd")], &settings).contains("reads other columns"));
    assert!(reason(&[hash(2, "ab")], &settings).contains("version 1"));
    let mut changed = settings;
    changed.insert("ansi".to_owned(), "false".to_owned());
    assert!(reason(&[hash(1, "ab")], &changed).contains("ansi was `true` and is now `false`"));
    let mut reads = plan.settings.clone();
    reads.insert("krishiv.io.coalesceBytes".to_owned(), "1".to_owned());
    assert!(reason(&[hash(1, "ab")], &reads).contains("krishiv.io.coalesceBytes was not set"));
    changed.clear();
    assert!(reason(&[hash(1, "ab")], &changed).contains("not set"));
}

#[test]
fn a_plan_file_holds_the_place_of_a_store_and_not_what_opened_it() {
    let mut plan = plan();
    let mut units = plan.units.to_vec();
    for unit in &mut units {
        unit.file.store = StoreId::new("s3://user:hunter2@bucket#cfg:12ab");
    }
    let hash = plan_hash(&units, &plan.order, &plan.settings, b"query");
    plan.units = units.into();
    let bytes = plan.to_bytes();
    let text = String::from_utf8(bytes.clone()).unwrap();
    assert!(
        !text.contains("hunter2") && !text.contains("12ab"),
        "{text}"
    );

    // The units of the file read nothing until they are bound to the stores
    // the query opens now.
    let read = LoaderPlan::from_bytes(&bytes).unwrap();
    assert_eq!(
        plan_hash(&read.units, &read.order, &read.settings, b"query"),
        hash
    );
    let files: Vec<_> = plan.units.iter().map(|u| u.file.clone()).collect();
    let (bound, new) = crate::loader::bind_units(&read.units, &files).unwrap();
    assert_eq!((bound, new), (Arc::clone(&plan.units), 0));

    let mut again = plan;
    again.plan_hash.clear();
    assert!(again.take_hash(&read, b"q", b"q").is_empty());
}
