// SPDX-License-Identifier: Apache-2.0
//! The committed modules belong to the guest sources beside them. No compiler is needed: `modules/BUILD` records the
//! hashes, and the nightly job builds the modules again.
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

const BUILD: &str = include_str!("../modules/BUILD");

fn hash(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut text, byte| {
            write!(text, "{byte:02x}").unwrap();
            text
        })
}

fn sources(folder: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            if name != "target" && name != "tests" {
                sources(&path, found);
            }
        } else if name.ends_with(".rs")
            || name.ends_with(".toml")
            || name == "Cargo.lock"
            || name == "build.sh"
        {
            found.push(path);
        }
    }
}

#[test]
fn the_modules_are_the_recorded_ones() {
    for (name, module) in [
        ("js.wasm", krishiv_ext_js::JAVASCRIPT_MODULE),
        ("ts.wasm", krishiv_ext_js::TYPESCRIPT_MODULE),
    ] {
        assert!(module.starts_with(b"\0asm"), "{name}");
        let line = format!("{}  {name}", hash(module));
        assert!(BUILD.lines().any(|l| l == line), "{name} is not in BUILD");
    }
}

/// The same hash as `guest/build.sh` writes: `sha256sum` over the sorted list, then over its output.
#[test]
fn the_modules_are_built_from_these_sources() {
    let guest = Path::new(env!("CARGO_MANIFEST_DIR")).join("guest");
    if !guest.exists() {
        return; // the published package has no guest sources
    }
    let mut files = Vec::new();
    sources(&guest, &mut files);
    let mut names: Vec<String> = files
        .iter()
        .map(|f| {
            let parts: Vec<_> = f
                .strip_prefix(&guest)
                .unwrap()
                .components()
                .map(|c| c.as_os_str().to_str().unwrap())
                .collect();
            format!("./{}", parts.join("/"))
        })
        .collect();
    names.sort();
    let list: String = names
        .iter()
        .map(|n| format!("{}  {n}\n", hash(&fs::read(guest.join(n)).unwrap())))
        .collect();
    let line = format!("sources {}", hash(list.as_bytes()));
    assert!(
        BUILD.lines().any(|l| l == line),
        "guest/ changed: run guest/build.sh and commit modules/ ({line})"
    );
}
