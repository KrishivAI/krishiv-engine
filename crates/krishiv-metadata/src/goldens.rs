// SPDX-License-Identifier: Apache-2.0
//! The bytes on disk, compared with the files in `tests/golden/`.
//!
//! The format is frozen from 0.4.0-rc.1 on. A golden is never written again:
//! `KRISHIV_BLESS_GOLDEN=1 cargo nextest run -p krishiv-metadata goldens`
//! writes only the ones that are missing. A change of a file that is there
//! needs a new format version, and a reader for the old one.

use std::path::{Path, PathBuf};

use crate::disk::{Disk, ids};
use crate::entry::{Entry, Payload, encode_frame};
use crate::log::{LAST_SLOT_LEN, LAST_SLOTS};

fn golden(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name)
}

/// Compares, or writes a golden that is missing.
fn same(name: &str, bytes: &[u8]) {
    let path = golden(name);
    if !path.exists() && std::env::var_os("KRISHIV_BLESS_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
    }
    let good = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    assert!(good == bytes, "{name}: the format has changed");
}

/// The files of a folder after `starts` starts. Of `last`, which is 1 MiB of
/// nothing between two slots, only the slots. A name has `-` between the
/// folder and the file.
fn files(starts: u8, roll: u64) -> Vec<(String, Vec<u8>)> {
    let names = Disk::names();
    let mut files = Vec::new();
    for (path, bytes) in Disk::after(starts, roll).files() {
        let name = path
            .strip_prefix(&names.dir)
            .unwrap()
            .iter()
            .map(|part| part.to_str().unwrap())
            .collect::<Vec<_>>()
            .join("-");
        if path == names.last() {
            for (slot, offset) in LAST_SLOTS.iter().enumerate() {
                let offset = usize::try_from(*offset).unwrap();
                if let Some(bytes) = bytes.get(offset..offset + LAST_SLOT_LEN) {
                    files.push((format!("{name}.{slot}"), bytes.to_vec()));
                }
            }
        } else {
            files.push((name, bytes));
        }
    }
    files
}

#[test]
fn the_files_have_not_changed() {
    for (folder, starts, roll) in [
        ("one-start", 1, u64::MAX),
        ("two-starts", 2, u64::MAX),
        ("two-segments", 2, 1),
    ] {
        for (name, bytes) in files(starts, roll) {
            same(&format!("{folder}/{name}.bin"), &bytes);
        }
    }
}

/// The goldens as they are in the repository still open. This is the check
/// that a later release repeats.
#[test]
fn the_files_can_be_read() {
    let written = Disk::after(2, u64::MAX);
    let disk = written.clone();
    let names = Disk::names();
    for (path, name) in [
        (names.volume_id(), "volume-id"),
        (names.mark(), "mark"),
        (names.vote(), "raft-vote"),
        (names.segment(0), "raft-log-00000000000000000000"),
    ] {
        let bytes = std::fs::read(golden(&format!("two-starts/{name}.bin"))).unwrap();
        disk.put(&path, Some(bytes));
    }
    let view = disk.view().unwrap().unwrap();
    assert_eq!(view.vote_term, 2);
    assert_eq!(view.last, (4, 2));
    assert_eq!(view.state.origin, Some((ids(1).cluster_id, 1)));
    assert_eq!(view.entries, written.view().unwrap().unwrap().entries);
}

/// The one payload that 0.4 never writes.
#[test]
fn the_blank_entry_has_not_changed() {
    let entry = Entry {
        index: 5,
        term: 3,
        payload: Payload::Blank,
    };
    same("entries/blank.bin", &encode_frame(&entry).unwrap());
    assert_eq!(Payload::decode(&entry.payload.encode()), Ok(Payload::Blank));
}
