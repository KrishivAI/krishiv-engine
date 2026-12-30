// SPDX-License-Identifier: Apache-2.0
//! Reads whole stores written by zarr-python (`fixtures/make_stores.py`) and
//! compares every element with what zarr-python reads back.
#![cfg(feature = "zarr")]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use krishiv_format_arrays::{ArrayBuilder, ArrayMeta, Elements, GroupMeta, NodeMeta, v2, v3};

fn stores() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/stores")
}

fn read(path: &Path) -> Option<Vec<u8>> {
    match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("{}: {e}", path.display()),
    }
}

fn sizes(lengths: &[u64]) -> Vec<usize> {
    lengths
        .iter()
        .map(|n| usize::try_from(*n).unwrap())
        .collect()
}

/// All elements of the array whose chunks are below `dir`.
fn whole(dir: &Path, array: &ArrayMeta) -> Elements {
    let grid = array.grid();
    let fill = array.codecs().fill().to_vec();
    let mut out = ArrayBuilder::new(sizes(grid.shape()), array.element().size(), fill).unwrap();
    let counts = grid.counts();
    for n in 0..counts.iter().product::<u64>() {
        let mut rest = n;
        let mut index = vec![0; counts.len()];
        for (at, count) in index.iter_mut().zip(&counts).rev() {
            *at = rest % count;
            rest /= count;
        }
        let stored = read(&dir.join(array.keys().key(&index)));
        let chunk = array.decode_chunk(stored.as_deref(), 1 << 20).unwrap();
        let origin = sizes(&grid.origin(&index).unwrap());
        out.paste(&origin, &sizes(grid.chunk_shape()), &chunk)
            .unwrap();
    }
    out.finish().unwrap()
}

/// Compares every array of `store`; returns how many there are.
fn check(store: &str, root: &GroupMeta, alone: impl Fn(&Path) -> ArrayMeta) -> usize {
    assert_eq!(root.attributes()["title"], "fixtures");
    let mut arrays = 0;
    for name in root.paths().unwrap() {
        let Some(NodeMeta::Array(array)) = root.node(name).unwrap() else {
            panic!("{store}/{name} is not an array");
        };
        let dir = stores().join(store).join(name);
        let expected = stores().join(format!("{store}.expected"));
        for array in [*array, alone(&dir)] {
            match whole(&dir, &array) {
                Elements::Fixed(bytes) => {
                    let expected = read(&expected.join(name)).unwrap();
                    assert!(bytes == expected, "{store}/{name} differs");
                }
                Elements::Variable { offsets, bytes } => {
                    let expected = read(&expected.join(format!("{name}.json"))).unwrap();
                    let expected: Vec<String> = serde_json::from_slice(&expected).unwrap();
                    let values: Vec<&str> = offsets
                        .windows(2)
                        .map(|w| std::str::from_utf8(&bytes[w[0]..w[1]]).unwrap())
                        .collect();
                    assert_eq!(values, expected, "{store}/{name}");
                }
            }
        }
        arrays += 1;
    }
    arrays
}

#[test]
fn version_2() {
    let root = read(&stores().join("v2/.zmetadata")).unwrap();
    let arrays = check("v2", &v2::consolidated(&root).unwrap(), |dir| {
        let attributes = read(&dir.join(".zattrs"));
        v2::array(&read(&dir.join(".zarray")).unwrap(), attributes.as_deref()).unwrap()
    });
    assert_eq!(arrays, 57);
}

#[test]
fn version_3() {
    let root = read(&stores().join("v3/zarr.json")).unwrap();
    let NodeMeta::Group(root) = v3::parse(&root).unwrap() else {
        panic!("the root is not a group");
    };
    let arrays = check("v3", &root, |dir| {
        match v3::parse(&read(&dir.join("zarr.json")).unwrap()).unwrap() {
            NodeMeta::Array(array) => *array,
            NodeMeta::Group(_) => panic!("{} is not an array", dir.display()),
        }
    });
    assert_eq!(arrays, 29);
}
