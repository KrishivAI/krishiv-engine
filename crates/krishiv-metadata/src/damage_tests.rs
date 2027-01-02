// SPDX-License-Identifier: Apache-2.0
//! Damages the files of a log and starts on them, on the [`crate::disk`]
//! model: missing files, changed bytes, a cut tail, and contents that only
//! another release writes.
//!
//! A start either refuses and changes nothing, or keeps every entry that was
//! durable. It never reads a changed entry as a good one.

use std::path::{Path, PathBuf};

use crate::LogError;
use crate::disk::{Disk, ids};
use crate::entry::{Batch, Campaign, Entry, MemberId, Membership, Node, Payload, checksum};
use crate::log::{
    FileFormat, LAST_SLOT_LEN, LAST_SLOTS, Last, SEGMENT_HEADER_LEN, SegmentHeader, VolumeId, Vote,
};
use crate::start::FIRST_START_MAX;

/// Never reached.
const NO_ROLL: u64 = u64::MAX;

/// A new segment at every start.
const ALWAYS_ROLL: u64 = 1;

fn bytes(disk: &Disk, path: &PathBuf) -> Vec<u8> {
    disk.files().remove(path).unwrap()
}

/// `disk` with other bytes in one file.
fn with(disk: &Disk, path: &Path, bytes: Vec<u8>) -> Disk {
    let disk = disk.clone();
    disk.put(path, Some(bytes));
    disk
}

/// `disk` without some files.
fn without(disk: &Disk, paths: &[&PathBuf]) -> Disk {
    let disk = disk.clone();
    for path in paths {
        disk.put(path, None);
    }
    disk
}

/// Starts, expects a refusal and checks that nothing changed.
fn refused(disk: &Disk, what: &str) -> LogError {
    let before = disk.files();
    let error = match disk.start(0x20, NO_ROLL) {
        Err(error) => error,
        Ok(started) => panic!("{what}: it started: {started:?}"),
    };
    assert!(disk.files() == before, "{what}: a refused start wrote");
    assert!(!error.way_out().is_empty());
    error
}

fn refused_as_damaged(disk: &Disk, what: &str, says: &str) {
    let error = refused(disk, what);
    assert!(matches!(error, LogError::Damaged { .. }), "{what}: {error}");
    assert!(error.to_string().contains(says), "{what}: {error}");
}

fn refused_as_newer(disk: &Disk, what: &str, says: &str) {
    let error = refused(disk, what);
    assert!(matches!(error, LogError::Newer { .. }), "{what}: {error}");
    assert!(error.to_string().contains(says), "{what}: {error}");
}

fn refused_as_mark_lost(disk: &Disk, what: &str) {
    let error = refused(disk, what);
    assert!(
        matches!(error, LogError::MarkLost { .. }),
        "{what}: {error}"
    );
}

/// Starts and checks that the log is `kept` and the two entries of the start.
fn goes_on(disk: &Disk, kept: &[Entry], what: &str) {
    let started = disk
        .start(0x20, NO_ROLL)
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    assert!(!started.first_start, "{what}");
    let after = disk.view().unwrap().unwrap().entries;
    assert_eq!(after.len(), kept.len() + 2, "{what}");
    assert!(after.starts_with(kept), "{what}");
}

fn entries(disk: &Disk) -> Vec<Entry> {
    disk.view().unwrap().unwrap().entries
}

/// A log of three starts whose `last` still names the first one, as if no
/// later write of it had reached the disk.
fn far_beyond_last() -> Disk {
    let last = Disk::names().last();
    with(
        &Disk::after(3, NO_ROLL),
        &last,
        bytes(&Disk::after(1, NO_ROLL), &last),
    )
}

/// The frame of a payload that [`Payload`] cannot hold.
fn raw_frame(index: u64, term: u64, payload: &[u8]) -> Vec<u8> {
    let mut frame = u32::try_from(payload.len()).unwrap().to_le_bytes().to_vec();
    frame.extend(index.to_le_bytes());
    frame.extend(term.to_le_bytes());
    frame.extend(payload);
    frame.extend(checksum(&frame).to_le_bytes());
    frame
}

fn frame(entry: &Entry) -> Vec<u8> {
    raw_frame(entry.index, entry.term, &entry.payload.encode())
}

/// `disk` with the frames in its first segment replaced.
fn with_frames(disk: &Disk, frames: &[Vec<u8>]) -> Disk {
    let segment = Disk::names().segment(0);
    let mut all = bytes(disk, &segment);
    all.truncate(SEGMENT_HEADER_LEN);
    all.extend(frames.concat());
    with(disk, &segment, all)
}

/// A log of one start, with one of its entries changed.
fn with_entry(index: usize, change: impl FnOnce(&mut Entry)) -> Disk {
    let disk = Disk::after(1, NO_ROLL);
    let mut all = entries(&disk);
    change(&mut all[index]);
    let frames: Vec<_> = all.iter().map(frame).collect();
    with_frames(&disk, &frames)
}

fn membership(entry: &mut Entry) -> &mut Membership {
    match &mut entry.payload {
        Payload::Membership(m) => m,
        other => panic!("{other:?}"),
    }
}

fn campaign(entry: &mut Entry) -> &mut Campaign {
    match &mut entry.payload {
        Payload::Campaign(c) => c,
        other => panic!("{other:?}"),
    }
}

fn batch(entry: &mut Entry) -> &mut Batch {
    match &mut entry.payload {
        Payload::Batch(b) => b,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_missing_file_is_refused() {
    for starts in [1, 2] {
        let disk = Disk::after(starts, NO_ROLL);
        let mark = Disk::names().mark();
        let segment = Disk::names().segment(0);
        let paths: Vec<PathBuf> = disk.files().into_keys().collect();
        assert_eq!(paths.len(), 5);
        for one in &paths {
            for other in &paths {
                let what = format!("{starts} starts, without {one:?} and {other:?}");
                let left = without(&disk, &[one, other]);
                if *one == segment && *other == segment {
                    // The other files are read first; `last` names the entry.
                    refused_as_damaged(&left, &what, "was durable and is not in the log");
                } else if *one != mark && *other != mark {
                    refused_as_damaged(&left, &what, "it is missing");
                } else if starts == 2 || [one, other].contains(&&Disk::names().volume_id()) {
                    refused_as_mark_lost(&left, &what);
                } else {
                    // What a crash of the first start can leave. Nobody has
                    // seen its cluster id.
                    let started = left.start(0x20, NO_ROLL).unwrap();
                    assert!(started.first_start, "{what}");
                    assert_eq!(started.cluster_id, ids(0x20).cluster_id, "{what}");
                    assert_eq!(started.volume_id, ids(1).volume_id, "{what}");
                }
            }
        }
    }
}

/// Without `mark`, `vote` and `last`, only the length of the log says that it
/// had more than one start.
#[test]
fn a_log_of_two_starts_is_never_an_unfinished_first_start() {
    let names = Disk::names();
    let bare = without(
        &Disk::after(2, NO_ROLL),
        &[&names.mark(), &names.vote(), &names.last()],
    );
    refused_as_mark_lost(&bare, "undamaged");
    let segment = names.segment(0);
    let good = bytes(&bare, &segment);
    assert!(good.len() > FIRST_START_MAX);
    for at in 0..good.len() {
        let mut changed = good.clone();
        changed[at] ^= 0xFF;
        let (changed, what) = (with(&bare, &segment, changed), format!("byte {at}"));
        // The four bytes of the version.
        if (8..12).contains(&at) {
            refused_as_newer(&changed, &what, "it has format version");
        } else {
            refused_as_mark_lost(&changed, &what);
        }
    }
}

#[test]
fn a_changed_byte_is_never_served() {
    let disk = Disk::after(2, NO_ROLL);
    let good = disk.view().unwrap().unwrap();
    for (path, content) in disk.files() {
        let is_last = path == Disk::names().last();
        for at in 0..content.len() {
            // Between the slots of `last` there is nothing.
            if is_last
                && !LAST_SLOTS.iter().any(|slot| {
                    let slot = usize::try_from(*slot).unwrap();
                    (slot..slot + LAST_SLOT_LEN).contains(&at)
                })
            {
                continue;
            }
            for flip in [0x01, 0x80, 0xFF] {
                let what = format!("byte {at} of {path:?} with {flip:#x}");
                let mut changed = content.clone();
                changed[at] ^= flip;
                match with(&disk, &path, changed).view() {
                    Err(e) => assert!(
                        matches!(e, LogError::Damaged { .. } | LogError::Newer { .. }),
                        "{what}: {e}"
                    ),
                    Ok(view) => {
                        assert!(is_last, "{what}: it was not noticed");
                        let view = view.unwrap();
                        assert_eq!(view.entries, good.entries, "{what}");
                        assert_eq!(view.state, good.state, "{what}");
                        assert_eq!(view.vote_term, good.vote_term, "{what}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_changed_byte_beyond_last_ends_the_log_there() {
    let disk = far_beyond_last();
    let all = entries(&disk);
    let segment = Disk::names().segment(0);
    let good = bytes(&disk, &segment);
    let mut end = SEGMENT_HEADER_LEN;
    for (index, entry) in all.iter().enumerate() {
        let size = frame(entry).len();
        if index > 2 {
            for at in end..end + size {
                let mut changed = good.clone();
                changed[at] ^= 0xFF;
                goes_on(
                    &with(&disk, &segment, changed),
                    &all[..index],
                    &format!("byte {at}"),
                );
            }
        }
        end += size;
    }
    assert_eq!(end, good.len());
}

#[test]
fn a_log_can_be_cut_only_beyond_last() {
    let segment = Disk::names().segment(0);
    let disk = far_beyond_last();
    let all = entries(&disk);
    let good = bytes(&disk, &segment);
    // Where the entries end.
    let ends: Vec<usize> = all
        .iter()
        .scan(SEGMENT_HEADER_LEN, |end, entry| {
            *end += frame(entry).len();
            Some(*end)
        })
        .collect();
    for length in 0..good.len() {
        let kept = ends.iter().filter(|end| **end <= length).count();
        let what = format!("cut at byte {length}");
        let cut = with(&disk, &segment, good[..length].to_vec());
        if kept > 2 {
            goes_on(&cut, &all[..kept], &what);
        } else {
            refused_as_damaged(&cut, &what, "");
        }
        // Some file systems leave zeros where data was not written.
        let mut zeros = good[..length].to_vec();
        zeros.resize(good.len(), 0);
        let zeros = with(&disk, &segment, zeros);
        if kept > 2 {
            goes_on(&zeros, &all[..kept], &format!("{what}, then zeros"));
        } else {
            refused(&zeros, &format!("{what}, then zeros"));
        }
    }
}

#[test]
fn zeros_after_the_log_are_removed() {
    let disk = Disk::after(2, NO_ROLL);
    let segment = Disk::names().segment(0);
    for zeros in [1, 27, 28, 29, 4096] {
        let mut longer = bytes(&disk, &segment);
        longer.resize(longer.len() + zeros, 0);
        goes_on(
            &with(&disk, &segment, longer),
            &entries(&disk),
            &format!("{zeros} zeros"),
        );
    }
}

#[test]
fn an_unfinished_segment_beyond_last_is_removed() {
    let names = Disk::names();
    let disk = Disk::after(2, ALWAYS_ROLL);
    let new = names.segment(5);
    let header = SegmentHeader {
        volume_id: ids(1).volume_id,
        first_index: 5,
    }
    .encode();
    for length in 0..header.len() {
        let half = with(&disk, &new, header[..length].to_vec());
        goes_on(&half, &entries(&disk), &format!("{length} bytes"));
    }
    // One that `last` names is not removed.
    let second = names.segment(3);
    let half = bytes(&disk, &second)[..20].to_vec();
    refused_as_damaged(
        &with(&disk, &second, half),
        "a durable segment",
        "too short",
    );
}

#[test]
fn a_frame_out_of_order_is_refused_also_beyond_last() {
    let disk = Disk::after(2, NO_ROLL);
    let segment = Disk::names().segment(0);
    let good = bytes(&disk, &segment);
    let next = |index, term| {
        let campaign = Payload::Campaign(Campaign {
            member: MemberId {
                node_id: 1,
                process_start: 7,
            },
            term,
            next_at: 3,
        });
        let mut longer = good.clone();
        longer.extend(raw_frame(index, term, &campaign.encode()));
        with(&disk, &segment, longer)
    };
    let mut all = entries(&disk);
    let right = next(5, 3);
    all = {
        let longer = entries(&right);
        assert!(longer.starts_with(&all));
        longer
    };
    goes_on(&right, &all, "the right one");
    refused_as_damaged(&next(6, 3), "a gap", "it says that it is entry 6");
    refused_as_damaged(&next(4, 3), "an old index", "it says that it is entry 4");
    refused_as_damaged(&next(5, 1), "an old term", "lower than the one before");
    refused_as_damaged(&next(5, 2), "the same term", "a second campaign");
}

#[test]
fn a_gap_between_segments_is_refused() {
    let names = Disk::names();
    let disk = Disk::after(3, ALWAYS_ROLL);
    refused_as_damaged(
        &without(&disk, &[&names.segment(3)]),
        "without the middle one",
        "but entry 3 is next",
    );
    refused_as_damaged(
        &without(&disk, &[&names.segment(0)]),
        "without the first one",
        "but entry 0 is next",
    );
    let moved = bytes(&disk, &names.segment(5));
    refused_as_damaged(
        &with(
            &without(&disk, &[&names.segment(5)]),
            &names.segment(6),
            moved,
        ),
        "a segment with another name",
        "but entry 5 is next",
    );
}

#[test]
fn a_file_of_another_volume_is_refused() {
    let names = Disk::names();
    let disk = Disk::after(1, NO_ROLL);
    let other = [9; 16];
    let foreign = [
        (names.volume_id(), VolumeId(other).encode()),
        (
            names.vote(),
            Vote {
                volume_id: other,
                term: 1,
                node_id: 1,
                committed: true,
            }
            .encode(),
        ),
        (
            names.last(),
            Last {
                volume_id: other,
                counter: 1,
                index: 2,
                term: 1,
            }
            .encode(),
        ),
        (names.segment(0), {
            let mut all = SegmentHeader {
                volume_id: other,
                first_index: 0,
            }
            .encode();
            all.extend(&bytes(&disk, &names.segment(0))[SEGMENT_HEADER_LEN..]);
            all
        }),
    ];
    for (path, content) in foreign {
        let what = format!("{path:?}");
        refused_as_damaged(&with(&disk, &path, content), &what, "another volume");
    }
    refused_as_damaged(
        &with_entry(0, |e| membership(e).nodes[0].volume_id = other),
        "the member",
        "another volume",
    );
}

#[test]
fn a_newer_file_is_named() {
    let disk = Disk::after(1, NO_ROLL);
    for (path, content) in disk.files() {
        let mut newer = content.clone();
        newer[8] = 2;
        // The checksum of the header or slot is of no account.
        refused_as_newer(
            &with(&disk, &path, newer),
            &format!("{path:?}"),
            "it has format version 2",
        );
    }
    refused_as_newer(
        &with(&disk, &Disk::names().raft.join("snapshot-1"), vec![1]),
        "another file",
        "this release has no such file",
    );
}

/// The way out of a newer file is another one than that of a lost mark.
#[test]
fn a_newer_file_is_named_also_without_the_mark() {
    let names = Disk::names();
    let bare = without(&Disk::after(1, NO_ROLL), &[&names.mark()]);
    let second_slot = usize::try_from(LAST_SLOTS[1]).unwrap();
    for (path, at) in [
        (names.volume_id(), 0),
        (names.segment(0), 0),
        (names.vote(), 0),
        (names.last(), 0),
        (names.last(), second_slot),
    ] {
        let mut newer = bytes(&bare, &path);
        let slot = newer[..LAST_SLOT_LEN.min(newer.len())].to_vec();
        if at > 0 {
            newer.resize(at, 0);
            newer.extend(slot);
        }
        newer[at + 8] = 2;
        refused_as_newer(
            &with(&bare, &path, newer),
            &format!("{path:?} at {at}"),
            "it has format version 2",
        );
    }
}

#[test]
fn a_parent_that_cannot_be_synced_ends_the_first_start() {
    let disk = Disk::new();
    disk.above_fails.set(Some(std::io::ErrorKind::StorageFull));
    let error = refused(&disk, "the parent fails");
    assert!(
        matches!(error, LogError::Io { action: "sync", .. }),
        "{error}"
    );
    // A parent that this process may not open is not its concern.
    disk.above_fails
        .set(Some(std::io::ErrorKind::PermissionDenied));
    assert!(disk.start(1, NO_ROLL).unwrap().first_start);
}

#[test]
fn a_folder_with_other_things_is_refused() {
    let disk = Disk::new();
    disk.put(&Disk::names().dir.join("notes.txt"), Some(vec![1]));
    let error = refused(&disk, "a file of somebody else");
    assert!(matches!(error, LogError::NotEmpty { .. }), "{error}");
}

#[test]
fn a_replicated_log_is_named_as_newer() {
    let names = Disk::names();
    let disk = Disk::after(1, NO_ROLL);
    for (node_id, committed) in [(2, true), (1, false)] {
        let vote = Vote {
            volume_id: ids(1).volume_id,
            term: 5,
            node_id,
            committed,
        };
        refused_as_newer(
            &with(&disk, &names.vote(), vote.encode()),
            "a vote",
            "a vote",
        );
    }
    let second = Node {
        id: 2,
        volume_id: [2; 16],
        address: "http://two".to_owned(),
    };
    refused_as_newer(
        &with_entry(0, |e| {
            let m = membership(e);
            m.configs[0].push(2);
            m.nodes.push(second.clone());
        }),
        "a second voter",
        "members other than the single node 1",
    );
    refused_as_newer(
        &with_entry(0, |e| membership(e).nodes.push(second)),
        "a learner",
        "members other than the single node 1",
    );
    refused_as_newer(
        &with_entry(1, |e| campaign(e).member.node_id = 2),
        "a campaign of another node",
        "a campaign of node 2",
    );
    refused_as_newer(
        &with_entry(1, |e| e.payload = Payload::Blank),
        "a blank entry",
        "a blank entry",
    );
}

#[test]
fn terms_and_numbers_that_do_not_agree_are_refused() {
    refused_as_damaged(
        &with_entry(1, |e| campaign(e).term = 2),
        "the campaign",
        "its campaign 2",
    );
    refused_as_damaged(
        &with_entry(2, |e| batch(e).term = 2),
        "the batch",
        "its batch 2",
    );
    // The record in the batch of the third entry has the term of the log it
    // came from.
    let other = entries(&Disk::after(2, NO_ROLL)).pop();
    let Some(Payload::Batch(other)) = other.map(|e| e.payload) else {
        panic!("the last entry is not a batch");
    };
    refused_as_damaged(
        &with_entry(2, |e| batch(e).records.clone_from(&other.records)),
        "a record",
        "a record in it 2",
    );
    refused_as_damaged(
        &with_entry(2, |e| batch(e).at = 2),
        "the batch number",
        "the next is 1",
    );
    refused_as_damaged(
        &with_entry(1, |e| campaign(e).next_at = 2),
        "the campaign's next batch",
        "it is 1",
    );
    refused_as_damaged(
        &with_entry(1, |e| campaign(e).member.process_start += 1),
        "another process",
        "another process than the campaign",
    );
    refused_as_damaged(
        &with_entry(2, |e| batch(e).records.clear()),
        "no records",
        "no records",
    );
    refused_as_damaged(
        &with_entry(2, |e| {
            batch(e).records.remove(0);
        }),
        "no TermStart",
        "TermStart",
    );
}

/// The bytes of an envelope: protocol, kind, required feature, term, body.
fn envelope(protocol: u8, kind: u8, feature: Option<&str>) -> Vec<u8> {
    let mut bytes = vec![0x08, protocol, 0x10, kind];
    if let Some(name) = feature {
        bytes.extend([0x1A, u8::try_from(name.len()).unwrap()]);
        bytes.extend(name.as_bytes());
    }
    // Term 1, and a body of one field.
    bytes.extend([0x20, 1, 0x32, 2, 0x08, 2]);
    bytes
}

#[test]
fn a_record_of_another_release_is_named() {
    let cases = [
        (envelope(2, 100, None), "protocol version 2"),
        (envelope(1, 104, None), "the kind 104 is not known"),
        (envelope(1, 100, Some("x.new")), "[x.new]"),
    ];
    for (record, says) in cases {
        refused_as_newer(
            &with_entry(2, |e| batch(e).records.push(record)),
            says,
            says,
        );
    }
    // No release stores a message between servers.
    refused_as_damaged(
        &with_entry(2, |e| batch(e).records.push(envelope(1, 1, None))),
        "a message",
        "the kind 1 is a message, not a stored record",
    );
}

#[test]
fn an_unknown_field_or_payload_is_named() {
    let disk = Disk::after(1, NO_ROLL);
    let all = entries(&disk);
    let good = all[2].payload.encode();
    // Field 15 of the entry, after a known payload, and field 9 alone.
    let field = [good, vec![0x78, 1]].concat();
    for payload in [field, vec![0x4A, 0]] {
        let changed = with_frames(
            &disk,
            &[frame(&all[0]), frame(&all[1]), raw_frame(2, 1, &payload)],
        );
        refused_as_newer(&changed, "an unknown field", "not known to this release");
    }
}

#[test]
fn a_refused_folder_keeps_its_files_and_gets_no_lock() {
    let open = |dir: &std::path::Path| crate::Coordinator::open(dir, "test");
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::write(dir.join("notes.txt"), "theirs").unwrap();
    assert!(matches!(open(dir), Err(LogError::NotEmpty { .. })));
    assert!(!dir.join("lock").exists());

    // A file of somebody else with the lock's name is not written over.
    for other_files in [true, false] {
        if !other_files {
            std::fs::remove_file(dir.join("notes.txt")).unwrap();
        }
        std::fs::write(dir.join("lock"), "the lock of another program").unwrap();
        assert!(matches!(open(dir), Err(LogError::NotEmpty { .. })));
        let kept = std::fs::read_to_string(dir.join("lock")).unwrap();
        assert_eq!(kept, "the lock of another program");
    }

    // What a crash of our own first start can leave is taken.
    for left in [&b""[..], b"0123abcd", &[0; 16]] {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("lock"), left).unwrap();
        assert!(open(tmp.path()).unwrap().is_first_start());
    }
}
