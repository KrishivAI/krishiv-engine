// SPDX-License-Identifier: Apache-2.0
//! The names read back what was written, and the sweep keeps every file it is unsure about.

use super::super::super::data_file::file_name;
use super::*;

const QUERY: QueryId = QueryId(0xabc);
const TABLE: &str = "0192f0c1a2b37c4d8e5f60718293a4b5";

fn staged(generation: u32, epoch: u64) -> Staged {
    Staged {
        generation,
        epoch,
        writer: WriterId([7; 16]).hex(),
    }
}

#[test]
fn a_name_reads_back() {
    let sink = SinkId::parse("a-b_1").unwrap();
    let file = staged(3, 12);
    for format in ["parquet", "avro", "orc"] {
        let name = file_name(4, 99, &file.write_id(TABLE, QUERY, &sink), 100_001, format);
        assert_eq!(
            Staged::parse(&name, TABLE, QUERY, &sink).as_ref(),
            Some(&file),
            "{name}"
        );
    }
}

#[test]
fn names_of_others_are_not_read() {
    let sink = SinkId::parse("a").unwrap();
    let name = file_name(
        0,
        1,
        &staged(0, 0).write_id(TABLE, QUERY, &sink),
        1,
        "parquet",
    );
    assert!(Staged::parse(&name, TABLE, QUERY, &sink).is_some());
    assert_eq!(Staged::parse(&name, TABLE, QueryId(0xabd), &sink), None);
    let other_table = TABLE.replace('0', "1");
    assert_eq!(Staged::parse(&name, &other_table, QUERY, &sink), None);
    assert_eq!(
        Staged::parse(&name, TABLE, QUERY, &SinkId::parse("a-1").unwrap()),
        None
    );
    for other in [
        "00000-1-6b0c5b7e-00001.parquet",
        "part-0.parquet",
        "x.avro",
        "",
        &name.replace(".parquet", "-deletes.parquet"),
        &name.replace("-g0", "-gx"),
        &name.replace(&format!("-t{TABLE}"), ""),
        &name.replace(".parquet", ".puffin"),
        name.trim_end_matches(".parquet"),
    ] {
        assert_eq!(Staged::parse(other, TABLE, QUERY, &sink), None, "{other}");
    }
}

#[test]
fn the_sweep_deletes_only_what_no_one_can_name() {
    let mut sweep = Sweep {
        generation: 3,
        committed_through: Some(5),
        floor: None,
        keep: BTreeSet::from(["kept"]),
        writers: hex_ids([&WriterId([7; 16])]),
    };
    assert!(sweep.deletes("f", &staged(2, 6)));
    assert!(!sweep.deletes("kept", &staged(2, 6)));
    assert!(!sweep.deletes("f", &staged(3, 6)), "this generation's own");
    assert!(!sweep.deletes("f", &staged(2, 5)), "may be committed");
    let stranger = Staged {
        writer: WriterId([8; 16]).hex(),
        ..staged(2, 6)
    };
    assert!(!sweep.deletes("f", &stranger));
    sweep.floor = Some((2, EpochId(6)));
    assert!(
        !sweep.deletes("f", &staged(2, 6)),
        "an older manifest names it"
    );
    assert!(sweep.deletes("f", &staged(2, 7)));
    sweep.floor = None;
    sweep.committed_through = None;
    assert!(sweep.deletes("f", &staged(0, 0)));
}
