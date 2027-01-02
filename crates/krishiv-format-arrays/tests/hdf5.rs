// SPDX-License-Identifier: Apache-2.0
//! Reads whole files written by h5py and netCDF4 (`fixtures/make_hdf5.py`)
//! and compares every element with what h5py reads back.
#![cfg(feature = "hdf5")]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::fs;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_format_arrays::Elements;
use krishiv_format_arrays::hdf5::{Hdf5Chunk, Hdf5File, Hdf5Type, Limits};
use krishiv_io::{FormatError, FormatResult, ReadAt};
use serde_json::Value;

struct Memory(Bytes);

impl ReadAt for Memory {
    fn size(&self) -> u64 {
        u64::try_from(self.0.len()).unwrap()
    }

    fn read_at(&self, range: Range<u64>) -> BoxFuture<'_, FormatResult<Bytes>> {
        let at = |n| usize::try_from(n).unwrap();
        let bytes = self.0.slice(at(range.start)..at(range.end));
        async move { Ok(bytes) }.boxed()
    }
}

fn fixture(name: &str) -> Vec<u8> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hdf5");
    fs::read(dir.join(name)).unwrap()
}

fn open_with(bytes: Vec<u8>, limits: Limits) -> FormatResult<Hdf5File> {
    Hdf5File::open(Arc::new(Memory(bytes.into())), limits)
}

fn open(name: &str) -> Hdf5File {
    open_with(fixture(name), Limits::default()).unwrap()
}

fn unhex(text: &Value) -> Vec<u8> {
    (text.as_str().unwrap().as_bytes().chunks(2))
        .map(|d| u8::from_str_radix(std::str::from_utf8(d).unwrap(), 16).unwrap())
        .collect()
}

/// The elements of a column of `expected.json`.
fn elements(column: &Value) -> Elements {
    if let Some(fixed) = column.get("fixed") {
        return Elements::Fixed(unhex(fixed));
    }
    let mut offsets = vec![0];
    let mut bytes = Vec::new();
    for value in column["variable"].as_array().unwrap() {
        bytes.extend(unhex(value));
        offsets.push(bytes.len());
    }
    Elements::Variable { offsets, bytes }
}

fn check(name: &str) -> usize {
    let expected: Value = serde_json::from_slice(&fixture("expected.json")).unwrap();
    let expected = expected[name].as_object().unwrap();
    let file = open(name);
    let paths = file.dataset_paths().unwrap();
    for path in expected.keys() {
        assert!(paths.contains(path), "{path} is not listed in {paths:?}");
    }
    for (path, want) in expected {
        let dataset = (file.dataset(path)).unwrap_or_else(|e| panic!("{name}{path}: {e}"));
        let shape: Vec<u64> = (want["shape"].as_array().unwrap().iter())
            .map(|n| n.as_u64().unwrap())
            .collect();
        assert_eq!(dataset.shape(), shape, "{name}{path}");
        let got = (dataset.read()).unwrap_or_else(|e| panic!("{name}{path}: {e}"));
        let want = want["columns"].as_object().unwrap();
        assert_eq!(got.len(), want.len(), "{name}{path}");
        for (column, got) in dataset.columns().iter().zip(&got) {
            let want = elements(&want[&column.name]);
            assert_eq!(*got, want, "{name}{path} {}", column.name);
        }
        for chunk in dataset.chunks().unwrap() {
            chunk.unwrap_or_else(|e| panic!("{name}{path}: {e}"));
        }
    }
    expected.len()
}

#[test]
fn files_with_the_old_layout() {
    assert!(check("earliest.h5") > 60);
}

#[test]
fn files_with_the_new_layout() {
    assert!(check("latest.h5") > 60);
}

#[test]
fn netcdf4_files() {
    assert!(check("netcdf.nc") >= 4);
}

#[test]
fn chunks_have_their_place() {
    for name in ["earliest.h5", "latest.h5"] {
        let file = open(name);
        let dataset = file.dataset("/filter/gzip").unwrap();
        assert_eq!(dataset.chunk_shape(), Some(vec![7, 8]));
        let whole = dataset.read().unwrap();
        let chunks: Vec<Hdf5Chunk> = (dataset.chunks().unwrap()).map(Result::unwrap).collect();
        assert_eq!(chunks.len(), 12);
        let four = |e: &Elements, i: u64| {
            let Elements::Fixed(b) = e else { panic!() };
            let at = usize::try_from(i * 4).unwrap();
            b[at..at + 4].to_vec()
        };
        for chunk in &chunks {
            assert_eq!(chunk.shape, [7, 8]);
            for i in 0..56 {
                let (row, col) = (chunk.offset[0] + i / 8, chunk.offset[1] + i % 8);
                if row < 20 && col < 30 {
                    let want = four(&whole[0], row * 30 + col);
                    assert_eq!(four(&chunk.columns[0], i), want, "{row} {col}");
                }
            }
        }
        // Only what was written.
        let sparse = file.dataset("/layout/sparse").unwrap();
        let chunks: Vec<Hdf5Chunk> = (sparse.chunks().unwrap()).map(Result::unwrap).collect();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].offset, [16]);
    }
}

#[test]
fn types_are_named() {
    let file = open("latest.h5");
    let one = |path: &str| {
        let dataset = file.dataset(path).unwrap();
        assert_eq!(dataset.columns().len(), 1, "{path}");
        dataset.columns()[0].data_type.clone()
    };
    assert_eq!(one("/type/bool"), Hdf5Type::Bool);
    assert_eq!(one("/type/f2_be"), Hdf5Type::Float { size: 2 });
    assert_eq!(one("/type/c16_le"), Hdf5Type::Complex { part: 8 });
    assert_eq!(one("/type/text"), Hdf5Type::String);
    assert_eq!(one("/type/fixed_text"), Hdf5Type::String);
    let int = |size, signed| Hdf5Type::Int { size, signed };
    assert_eq!(one("/type/u8_be"), int(8, false));
    assert_eq!(
        one("/type/lists"),
        Hdf5Type::Sequence(Box::new(int(4, true)))
    );
    let Hdf5Type::Enum {
        size: 2, members, ..
    } = one("/type/enum")
    else {
        panic!()
    };
    assert!(members.contains(&("GREEN".into(), vec![44, 1])));
    let rows = file.dataset("/type/rows").unwrap();
    let names: Vec<_> = rows.columns().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "at", "name", "z", "inner", "text"]);
}

#[test]
fn links_end_and_are_reported() {
    for name in ["earliest.h5", "latest.h5"] {
        let file = open(name);
        let paths = file.dataset_paths().unwrap();
        assert!(paths.iter().all(|p| !p.contains("back/")), "{paths:?}");
        assert_eq!(file.linked_files(), ["other.h5"]);
        assert!(file.dataset("/links/elsewhere").is_err());
        assert!(file.dataset("/links/dangling").is_err());
        assert_eq!(file.dataset("/links/soft").unwrap().shape(), [3]);
    }
}

#[test]
fn what_is_not_supported_is_named() {
    let file = open("refused.h5");
    for (path, word) in [
        ("/reference", "references"),
        ("/virtual", "virtual datasets"),
        ("/external", "other.raw"),
        ("/blosc2", "32026"),
        ("/twelve_bits", "bit layout"),
        ("/twelve_bits_in_struct", "bit layout"),
        ("/twelve_bits_in_array", "bit layout"),
        ("/twelve_bits_in_list", "bit layout"),
        ("/lists_of_text", "variable length"),
    ] {
        let e = (file.dataset(path).and_then(|d| d.read())).unwrap_err();
        assert!(matches!(e, FormatError::Other(_)), "{path}: {e:?}");
        assert!(e.to_string().contains(word), "{path}: {e}");
    }
    assert_eq!(file.dataset("/data").unwrap().shape(), [4]);
}

#[test]
fn limits_hold() {
    let small = |limits| open_with(fixture("latest.h5"), limits).unwrap();
    let limits = Limits::default();
    let read = |file: &Hdf5File, path: &str| file.dataset(path).unwrap().read();
    let file = small(Limits {
        read_bytes: 2399,
        ..limits
    });
    let e = read(&file, "/filter/gzip").unwrap_err();
    assert!(matches!(e, FormatError::ChunkTooLarge { .. }), "{e:?}");
    let file = small(Limits {
        read_bytes: 100,
        ..limits
    });
    assert!(read(&file, "/type/text").is_err());
    let file = small(Limits {
        chunk_bytes: 223,
        ..limits
    });
    for filter in ["gzip", "lzf", "bzip2", "lz4", "zstd", "blosc_lz4"] {
        assert!(
            read(&file, &format!("/filter/{filter}")).is_err(),
            "{filter}"
        );
    }
    let file = small(Limits {
        objects: 10,
        ..limits
    });
    assert!(file.dataset_paths().is_err());
}

#[test]
fn all_columns_share_one_budget() {
    // A row of 32 bytes becomes 16 of one column, and 16 and two offsets of
    // the other.
    let needed = 32 + 2 * size_of::<usize>();
    for (read_bytes, fits) in [(32, false), (needed - 1, false), (needed, true)] {
        let limits = Limits {
            read_bytes,
            ..Limits::default()
        };
        let file = open_with(fixture("full_rows.h5"), limits).unwrap();
        let one = file.dataset("/one").unwrap().read();
        let chunked = file.dataset("/chunked").unwrap();
        let chunks: FormatResult<Vec<Hdf5Chunk>> = chunked.chunks().unwrap().collect();
        assert_eq!((one.is_ok(), chunks.is_ok()), (fits, fits), "{read_bytes}");
        if let Err(e) = one {
            assert!(matches!(e, FormatError::ChunkTooLarge { .. }), "{e:?}");
        }
    }
}

/// What a column drops of its stored elements is not charged.
#[test]
fn padding_does_not_count_toward_the_limit() {
    // A row of 48 bytes, more than its 17 bytes of values and two offsets.
    let limits = Limits {
        read_bytes: 48,
        ..Limits::default()
    };
    let file = open_with(fixture("padded_rows.h5"), limits).unwrap();
    let columns = file.dataset("/one").unwrap().read().unwrap();
    let text = Elements::Variable {
        offsets: vec![0, 16],
        bytes: vec![b't'; 16],
    };
    assert_eq!(columns, [Elements::Fixed(vec![7]), text]);
}

/// Reads everything; only that it returns matters.
fn exercise(bytes: Vec<u8>) {
    let limits = Limits {
        chunk_bytes: 1 << 20,
        header_bytes: 1 << 20,
        read_bytes: 1 << 20,
        objects: 1000,
    };
    let Ok(file) = open_with(bytes, limits) else {
        return;
    };
    for path in file.dataset_paths().unwrap_or_default() {
        if let Ok(dataset) = file.dataset(&path) {
            let _ = dataset.read();
            if let Ok(chunks) = dataset.chunks() {
                chunks.for_each(drop);
            }
        }
    }
}

#[test]
fn damaged_files_do_not_panic() {
    for name in ["earliest.h5", "latest.h5"] {
        let good = fixture(name);
        for part in 0..16 {
            exercise(good[..good.len() * part / 16].to_vec());
        }
        // Other bytes at places spread over the file.
        for (n, at) in (0..good.len()).step_by(good.len() / 60).enumerate() {
            let mut bad = good.clone();
            for b in bad.iter_mut().skip(at).step_by(977).take(40) {
                *b = [0, 255, *b ^ 1, 127][n % 4];
            }
            exercise(bad);
        }
    }
}
