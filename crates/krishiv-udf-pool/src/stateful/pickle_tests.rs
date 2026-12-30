// SPDX-License-Identifier: Apache-2.0
//! Pickles written by CPython 3.13 and PySpark 4.2.0 (protocol 5), read back; the writer's pickles read back.

use super::*;

const BASIC: &str = "8005954800000000000000284e88894b014d2c014afbffffff4a701101008a060000000000018a090000000000000000c0473ff80000000000008c02c3a994430200ff9496020000000000000061629474942e";
const NESTED: &str = "8005952b00000000000000285d94284b014b02655d944b03617d948c016b944b014e8694735d947d948c0161944b018694680874942e";
const DECIMALS: &str = "8005955000000000000000288c07646563696d616c948c07446563696d616c9493948c04312e3530948594529468028c034e614e948594529468028c092d496e66696e697479948594529468028c0431452b32948594529474942e";
const DATE: &str =
    "80059522000000000000008c086461746574696d65948c0464617465949394430407e80102948594529485942e";
const HUGE: &str =
    "8005951f000000000000008a1a000000000000000000000000000000000000000000000000000185942e";
const CYCLE: &str = "80059508000000000000005d9468006185942e";
const SYSTEM: &str = "80059516000000000000008c05706f736978948c0673797374656d94939485942e";
const ROW: &str = "8005953d000000000000008c117079737061726b2e73716c2e7479706573948c0b5f6372656174655f726f779493945d94288c0161948c016294654b018c0178948694869452942e";

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// The value as Python-like text.
fn show(pickled: &Pickled<'_>, id: NodeId) -> String {
    let all = |ids: &[NodeId]| {
        ids.iter()
            .map(|id| show(pickled, *id))
            .collect::<Vec<_>>()
            .join(",")
    };
    match pickled.node(id) {
        Node::Int(v) => v.to_string(),
        Node::Str(v) => format!("'{v}'"),
        Node::Tuple(ids) => format!("({})", all(ids)),
        Node::List(ids) => format!("[{}]", all(ids)),
        Node::Dict(entries) => {
            let entries: Vec<String> = entries
                .iter()
                .map(|(k, v)| format!("{}:{}", show(pickled, *k), show(pickled, *v)))
                .collect();
            format!("{{{}}}", entries.join(","))
        }
        other => format!("{other:?}"),
    }
}

fn text(bytes: &[u8]) -> String {
    let pickled = read(bytes).unwrap();
    show(&pickled, pickled.root())
}

fn refusal(bytes: &[u8]) -> String {
    read(bytes).unwrap_err().to_string()
}

#[test]
fn reads_what_cpython_writes() {
    assert_eq!(
        text(&hex(BASIC)),
        "(None,Bool(true),Bool(false),1,300,-5,70000,1099511627776,-1180591620717411303424,Float(1.5),'é',\
         Bytes([0, 255]),Bytes([97, 98]))"
    );
    assert_eq!(
        text(&hex(NESTED)),
        "([1,2],[3],{'k':(1,None)},[],{},('a',1),('a',1))"
    );
    assert_eq!(
        text(&hex(DECIMALS)),
        "(Decimal(\"1.50\"),Float(NaN),Float(-inf),Decimal(\"1E+2\"))"
    );
    assert_eq!(text(&hex(DATE)), "(DateTime)");
    assert_eq!(text(&hex(HUGE)), "(HugeInt)");
    assert_eq!(text(&hex(ROW)), "(1,'x')");
}

#[test]
fn a_cycle_is_read_as_ids() {
    let bytes = hex(CYCLE);
    let pickled = read(&bytes).unwrap();
    let Node::Tuple(root) = pickled.node(pickled.root()) else {
        panic!("a tuple");
    };
    assert_eq!(pickled.node(root[0]), &Node::List(vec![root[0]]));
}

#[test]
fn a_row_named_many_times_is_one_tuple() {
    // `_create_row` called twice on one memoized tuple.
    let mut w = Writer::new();
    w.mark();
    w.mark();
    w.int(7);
    w.tuple();
    let values = w.remember();
    for _ in 0..2 {
        w.global("pyspark.sql.types", "_create_row");
        w.mark();
        w.list();
        w.recall(values);
        w.call();
    }
    w.tuple();
    let bytes = w.finish();
    let pickled = read(&bytes).unwrap();
    let Node::Tuple(root) = pickled.node(pickled.root()) else {
        panic!("a tuple");
    };
    assert_eq!(root, &vec![root[0]; 3]);
}

#[test]
fn refuses_code_and_damage() {
    assert!(refusal(&hex(SYSTEM)).contains("posix.system"));
    for vector in [BASIC, NESTED, DECIMALS, DATE, HUGE, CYCLE, ROW] {
        let bytes = hex(vector);
        for len in 0..bytes.len() {
            assert!(read(&bytes[..len]).is_err(), "{vector} cut at {len}");
        }
        let mut longer = bytes.clone();
        longer.push(b'.');
        assert!(refusal(&longer).contains("after its end"));
    }
    // Any single damaged byte is read or refused, never a panic.
    for vector in [BASIC, NESTED, DECIMALS, ROW] {
        let bytes = hex(vector);
        for at in 0..bytes.len() {
            for value in 0..=u8::MAX {
                let mut damaged = bytes.clone();
                damaged[at] = value;
                let _ = read(&damaged);
            }
        }
    }
    // Protocol 1; an empty stack; a mark left open; INST, which names a class.
    for bytes in [
        &b"\x80\x01N."[..],
        b"\x80\x05.",
        b"\x80\x05(N.",
        b"\x80\x05(ios\nsystem\n.",
    ] {
        assert!(read(bytes).is_err(), "{bytes:?}");
    }
}

#[test]
fn reads_back_what_it_writes() {
    let mut w = Writer::new();
    w.mark();
    w.none();
    w.bool(true);
    w.int(-1);
    w.int(i64::MIN);
    w.float(-0.5);
    w.str("é").unwrap();
    w.bytes(&[1, 2]).unwrap();
    w.bytearray(&[3]).unwrap();
    w.decimal("-1.20").unwrap();
    w.list();
    w.mark();
    w.int(1);
    w.append();
    w.dict();
    w.mark();
    w.int(1);
    w.none();
    w.set_items();
    w.list();
    w.mark();
    w.append();
    w.tuple();
    assert_eq!(
        text(&w.finish()),
        "(None,Bool(true),-1,-9223372036854775808,Float(-0.5),'é',Bytes([1, 2]),Bytes([3]),\
         Decimal(\"-1.20\"),[1],{1:None},[])"
    );
}

/// A mark is not a value, but each takes memory until the pickle ends.
#[test]
fn too_many_open_marks_are_refused() {
    let mut bytes = b"\x80\x05".to_vec();
    bytes.resize(MAX_NODES + 3, b'(');
    assert!(refusal(&bytes).contains("it holds too many values"));
}

/// The memo keeps a value for each entry, and each read of it copies the value: both are one or two bytes of input.
#[test]
fn a_memo_used_too_often_is_refused() {
    let mut memoized = b"\x80\x05N".to_vec();
    memoized.resize(MAX_NODES + 4, 0x94);
    assert!(refusal(&memoized).contains("it holds too many values"));

    let mut read = b"\x80\x05N\x94".to_vec();
    read.extend(b"h\x00".repeat(MAX_NODES + 1));
    assert!(refusal(&read).contains("it holds too many values"));
}
