// SPDX-License-Identifier: Apache-2.0

use super::super::types::LAST_PART;
use super::*;

fn dir(n: u128) -> StoreDir {
    StoreDir {
        generation: 3,
        uuid: Uuid::from_u128(n),
    }
}

fn at(epoch: u64, part: u32) -> Stamp {
    Stamp {
        epoch: EpochId(epoch),
        part,
    }
}

/// An entry with bounds of the largest size and as many slots as an entry may tell apart.
fn entry(dir: StoreDir, number: u64, at: Stamp, valid: Valid) -> Arc<FileEntry> {
    Arc::new(FileEntry {
        name: dir.data_file(number),
        size: 16 << 20,
        footer_crc: 0xdead_beef,
        at,
        level: 2,
        first: Bytes::from(vec![0xff; MAX_BOUND_BYTES]),
        last: KeyEnd {
            bytes: Bytes::from(vec![0xff; MAX_BOUND_BYTES]),
            open: true,
        },
        rows: 1 << 20,
        cuts: 7,
        slots: (0..64)
            .map(|s| SlotBounds {
                from: StateSlot(1_000 + s),
                to: StateSlot(1_000 + s),
                min: [1; 8],
                max: [0xff; 8],
            })
            .collect(),
        version: 9,
        features: 0,
        largest_block: 1 << 15,
        valid,
        cuts_applied: Some(EpochId(6)),
        cut_bytes: 1 << 40,
    })
}

fn sample() -> Manifest {
    let part = Valid::Slots(Arc::from([
        (StateSlot(1), vec![0..2, 8..9]),
        (StateSlot(5), vec![3..4, 6..4_096]),
    ]));
    let cut = |to: Option<&'static [u8]>, part| Cut {
        slot: StateSlot(5),
        groups: 0..4_096,
        from: Bytes::new(),
        to: to.map(Bytes::from_static),
        at: CutStamp::Fixed(at(8, part)),
    };
    Manifest {
        query: QueryId(77),
        dir: dir(1),
        epoch: EpochId(9),
        next_file: 12,
        files: vec![
            entry(dir(1), 11, at(9, LAST_PART), Valid::All),
            entry(dir(1), 10, at(9, 0), part.clone()),
            entry(dir(2), 10, at(4, 1), part),
        ],
        cuts: Arc::from([cut(None, 0), cut(Some(b""), 1), cut(Some(b"x"), LAST_PART)]),
    }
}

/// The checksum of `bytes` set right again after a change.
fn sealed(mut bytes: Vec<u8>) -> Bytes {
    let end = bytes.len() - CRC_BYTES;
    let crc = crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
    Bytes::from(bytes)
}

#[test]
fn a_manifest_reads_back_as_written() {
    let m = sample();
    let name = m.dir.manifest(m.epoch);
    assert_eq!(Manifest::decode(&name, &m.encode().unwrap()).unwrap(), m);
}

#[test]
fn no_cuts_applied_is_not_epoch_0() {
    let with = |applied: Option<u64>| {
        let mut m = sample();
        for file in &mut m.files {
            Arc::make_mut(file).cuts_applied = applied.map(EpochId);
        }
        m
    };
    let (none, zero) = (with(None), with(Some(0)));
    let bytes = [&none, &zero].map(|m| m.encode().unwrap());
    // A manifest without the field, as one written before the field existed, has no cuts applied.
    assert!(bytes[0].len() < bytes[1].len());
    for (m, bytes) in [&none, &zero].into_iter().zip(&bytes) {
        let name = m.dir.manifest(m.epoch);
        assert_eq!(&Manifest::decode(&name, bytes).unwrap(), m);
    }
}

#[test]
fn every_flipped_bit_and_every_lost_end_is_damage() {
    let m = Manifest {
        files: Vec::new(),
        ..sample()
    };
    let name = m.dir.manifest(m.epoch);
    let good = m.encode().unwrap();
    for bit in 0..good.len() * 8 {
        let mut bad = good.to_vec();
        bad[bit / 8] ^= 1 << (bit % 8);
        let read = Manifest::decode(&name, &Bytes::from(bad));
        assert!(matches!(read, Err(StoreError::Damaged { file, .. }) if file == name));
    }
    for end in 0..good.len() {
        let read = Manifest::decode(&name, &good.slice(..end));
        assert!(matches!(read, Err(StoreError::Damaged { .. })));
    }
}

#[test]
fn an_unknown_version_or_feature_is_no_damage_and_another_name_is() {
    let m = sample();
    let name = m.dir.manifest(m.epoch);
    let good = m.encode().unwrap().to_vec();
    let mut newer = good.clone();
    newer[4..6].copy_from_slice(&(CURRENT_VERSION + 1).to_le_bytes());
    let read = Manifest::decode(&name, &sealed(newer));
    assert!(
        matches!(read, Err(StoreError::Version { version, .. }) if version == CURRENT_VERSION + 1)
    );
    let mut feature = good.clone();
    feature[6] = 2;
    let read = Manifest::decode(&name, &sealed(feature));
    assert!(matches!(read, Err(StoreError::Version { features: 2, .. })));
    let other = m.dir.manifest(EpochId(10));
    let read = Manifest::decode(&other, &Bytes::from(good));
    assert!(matches!(read, Err(StoreError::Damaged { .. })));
}

#[test]
fn three_hundred_files_with_the_longest_keys_stay_under_a_mebibyte() {
    let m = Manifest {
        files: (0..300)
            .map(|n| entry(dir(1), n, at(9, LAST_PART), Valid::All))
            .collect(),
        ..sample()
    };
    let len = m.encode().unwrap().len();
    assert!(len < 1 << 20, "{len}");
}

#[test]
fn too_many_files_and_too_many_bytes_are_named_errors() {
    let files = |n| {
        let one = entry(dir(1), 0, at(9, 0), Valid::All);
        vec![one; n]
    };
    let with = |files, cuts| Manifest {
        files,
        cuts,
        ..sample()
    };
    let refused = |m: Manifest| m.encode().unwrap_err().to_string();
    // KrishivError prints the class; the cause has the numbers.
    let why = refused(with(files(MAX_FILES + 1), Arc::from([])));
    assert!(why.contains("4001 files"), "{why}");
    let wide = Cut {
        slot: StateSlot(1),
        groups: 0..1,
        from: Bytes::from(vec![1; MAX_BOUND_BYTES]),
        to: Some(Bytes::from(vec![2; MAX_BOUND_BYTES])),
        at: CutStamp::Fixed(at(1, 0)),
    };
    let why = refused(with(files(10), vec![wide; 130_000].into()));
    assert!(why.contains("the limit is 16777216"), "{why}");
}

#[test]
fn names_that_this_store_does_not_write_are_refused() {
    let d = dir(u128::MAX);
    assert_eq!(StoreDir::parse(&d.data_file(7), "f"), Some((d, 7)));
    assert_eq!(StoreDir::parse(&d.manifest(EpochId(8)), "m"), Some((d, 8)));
    assert_eq!(StoreDir::parse(&d.data_file(7), "m"), None);
    let base = d.path();
    for bad in [
        format!("{base}/f/07"),
        format!("{base}/f/+7"),
        format!("{base}/f/7/8"),
        format!("{base}/f/../../x"),
        format!("/{base}/f/7"),
        base.to_uppercase() + "/f/7",
        base,
    ] {
        assert_eq!(StoreDir::parse(&bad, "f"), None, "{bad}");
    }
}
