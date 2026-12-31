// SPDX-License-Identifier: Apache-2.0
//! What may be deleted from a bucket, and above all what may not.

use super::*;

const CLUSTER: &str = "11111111-1111-4111-8111-111111111111";
const OTHER_CLUSTER: &str = "22222222-2222-4222-8222-222222222222";
const SESSION: &str = "019438a0-0000-7000-8000-00000000000a";
const OTHER_SESSION: &str = "019438a0-0000-7000-8000-00000000000b";
const CHECKPOINT: &str = "019438a0-0000-7001-8000-00000000000c";
const OTHER_CHECKPOINT: &str = "019438a0-0000-7001-8000-00000000000d";

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const NOW: i64 = 1_800_000_000_000;

fn id(text: &str) -> Id {
    Id::parse(text).unwrap()
}

fn cluster(dir: &str, cluster: &str) -> ClusterPlace {
    ClusterPlace::new(&Path::parse(dir).unwrap(), &id(cluster))
}

fn part(partition: u32) -> Part {
    Part {
        partition,
        node: 0,
        incarnation: 0,
        counter: 7,
    }
}

fn object(dir: &str, of: &str, session: &str, checkpoint: &str) -> Path {
    cluster(dir, of)
        .checkpoint(id(session), id(checkpoint))
        .object(part(3))
}

/// What a scan of `CLUSTER` under `data/ck` deletes when every listed object is two days old and nothing is in use.
fn scanned(listed: &[Path]) -> Vec<Path> {
    cluster("data/ck", CLUSTER)
        .aged(listed.iter().map(|p| (p.clone(), NOW - 2 * DAY)), NOW, DAY)
        .unused(|_, _| false)
}

#[test]
fn a_name_has_the_documented_form_and_reads_back() {
    let place = cluster("data/ck", CLUSTER);
    let of = place.checkpoint(id(SESSION), id(CHECKPOINT));
    let part = Part {
        partition: u32::MAX,
        node: u64::MAX,
        incarnation: 2,
        counter: u64::MAX,
    };
    let path = of.object(part);
    assert_eq!(
        path.as_ref(),
        format!(
            "data/ck/krishiv-checkpoint/{CLUSTER}/{SESSION}/{CHECKPOINT}/p4294967295-n18446744073709551615-i2-18446744073709551615"
        )
    );
    assert_eq!(place.parse(&path), Some((of, part)));
}

#[test]
fn the_directory_can_be_the_bucket_itself_or_hold_encoded_characters() {
    for dir in ["", "a b/50%/ü"] {
        let dir = Path::from(dir);
        let place = ClusterPlace::new(&dir, &id(CLUSTER));
        let of = place.checkpoint(id(SESSION), id(CHECKPOINT));
        let path = of.object(part(0));
        assert_eq!(of.owned([path.clone()]), [path.clone()], "{dir}");
        let found = place.aged([(path.clone(), 0)], NOW, DAY);
        assert_eq!(found.unused(|_, _| false), [path], "{dir}");
    }
}

#[test]
fn an_id_is_a_canonical_uuid_only() {
    assert!(Id::parse(CLUSTER).is_some());
    for bad in [
        "",
        "..",
        "*",
        "00000000-0000-0000-0000-000000000000",
        "019438A0-0000-7000-8000-00000000000A",
        "019438a0000070008000-00000000000a",
        "019438a0-0000-7000-8000-00000000000",
        "019438a0-0000-7000-8000-00000000000g",
        "019438a0/0000-7000-8000-00000000000a",
        "{019438a0-0000-7000-8000-00000000000a}",
    ] {
        assert_eq!(Id::parse(bad), None, "{bad}");
    }
}

#[test]
fn a_cleanup_deletes_the_objects_of_its_own_checkpoint_only() {
    let mine = object("data/ck", CLUSTER, SESSION, CHECKPOINT);
    let of = cluster("data/ck", CLUSTER).checkpoint(id(SESSION), id(CHECKPOINT));
    let written = [
        mine.clone(),
        object("data/ck", CLUSTER, SESSION, OTHER_CHECKPOINT),
        object("data/ck", CLUSTER, OTHER_SESSION, CHECKPOINT),
        object("data/ck", OTHER_CLUSTER, SESSION, CHECKPOINT),
        object("data/other", CLUSTER, SESSION, CHECKPOINT),
        Path::from("data/ck/orders/part-0.parquet"),
        Path::from("data/ck"),
        Path::from(""),
    ];
    assert_eq!(of.owned(written), [mine]);
}

#[test]
fn a_scan_keeps_every_name_it_could_not_have_written() {
    let good = object("data/ck", CLUSTER, SESSION, CHECKPOINT);
    let folder = format!("data/ck/krishiv-checkpoint/{CLUSTER}");
    let in_checkpoint = |name: &str| format!("{folder}/{SESSION}/{CHECKPOINT}/{name}");
    let kept: Vec<Path> = [
        // Not a part name, or not in its one form.
        in_checkpoint("orders.parquet"),
        in_checkpoint("p3-n0-i0-7.bak"),
        in_checkpoint("p3-n0-i0-7/more"),
        in_checkpoint("p3-n0-i0"),
        in_checkpoint("p3-n0-i0-7-8"),
        in_checkpoint("p03-n0-i0-7"),
        in_checkpoint("p+3-n0-i0-7"),
        in_checkpoint("P3-n0-i0-7"),
        in_checkpoint("p4294967296-n0-i0-7"),
        // Not in a checkpoint of a session.
        format!("{folder}/{SESSION}/p3-n0-i0-7"),
        format!("{folder}/{SESSION}/{CHECKPOINT}"),
        format!("{folder}/backup/{CHECKPOINT}/p3-n0-i0-7"),
        format!("{folder}/{SESSION}/backup/p3-n0-i0-7"),
        folder.clone(),
        // Beside the folder, one with the cluster's id as the start of its name included.
        format!("{folder}0/{SESSION}/{CHECKPOINT}/p3-n0-i0-7"),
        format!("data/ck/{CLUSTER}/{SESSION}/{CHECKPOINT}/p3-n0-i0-7"),
        format!("krishiv-checkpoint/{CLUSTER}/{SESSION}/{CHECKPOINT}/p3-n0-i0-7"),
        format!("x/{folder}/{SESSION}/{CHECKPOINT}/p3-n0-i0-7"),
        "data/ck/orders/part-0.parquet".to_owned(),
    ]
    .iter()
    .map(|p| Path::parse(p).unwrap())
    .collect();
    let mut listed = kept;
    listed.push(good.clone());
    listed.push(object("data/ck", OTHER_CLUSTER, SESSION, CHECKPOINT));
    listed.push(object("data/other", CLUSTER, SESSION, CHECKPOINT));
    assert_eq!(scanned(&listed), [good]);
}

#[test]
fn a_scan_keeps_what_is_not_older_than_the_limit() {
    let place = cluster("data/ck", CLUSTER);
    let path = object("data/ck", CLUSTER, SESSION, CHECKPOINT);
    let deletes = |changed: i64, now: i64, min_age: i64| {
        !place
            .aged([(path.clone(), changed)], now, min_age)
            .unused(|_, _| false)
            .is_empty()
    };
    assert!(deletes(NOW - DAY - 1, NOW, DAY));
    assert!(!deletes(NOW - DAY, NOW, DAY));
    assert!(!deletes(NOW, NOW, DAY));
    // The store's clock is ahead, with any limit.
    assert!(!deletes(NOW + 1, NOW, 0));
    assert!(!deletes(NOW + 1, NOW, -DAY));
    // Times that cannot be subtracted.
    assert!(!deletes(i64::MIN, NOW, DAY));
    assert!(!deletes(i64::MAX, i64::MIN, DAY));
}

#[test]
fn a_scan_keeps_live_sessions_and_checkpoints_still_read() {
    let place = cluster("data/ck", CLUSTER);
    let live = object("data/ck", CLUSTER, SESSION, CHECKPOINT);
    let still_read = object("data/ck", CLUSTER, OTHER_SESSION, CHECKPOINT);
    let gone = object("data/ck", CLUSTER, OTHER_SESSION, OTHER_CHECKPOINT);
    let listed = [live, still_read, gone.clone()].map(|p| (p, NOW - 2 * DAY));
    let deleted = place.aged(listed, NOW, DAY).unused(|session, checkpoint| {
        session.as_str() == SESSION
            || (session.as_str() == OTHER_SESSION && checkpoint.as_str() == CHECKPOINT)
    });
    assert_eq!(deleted, [gone]);
}
