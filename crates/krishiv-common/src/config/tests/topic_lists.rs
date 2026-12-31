// SPDX-License-Identifier: Apache-2.0
//! Every entry declared under `src/config` is in its file's `ENTRIES`, and every such list is in `REGISTRY`.

use std::path::{Path, PathBuf};

use crate::config::registry::REGISTRY;

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for item in std::fs::read_dir(dir).unwrap() {
        let path = item.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n != "tests") {
                sources(&path, out);
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_declared_entry_is_listed() {
    let mut files = Vec::new();
    sources(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src/config"),
        &mut files,
    );
    let mut declared = 0;
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        let list = text
            .split_once("const ENTRIES: &[&ConfigEntry] =")
            .and_then(|(_, rest)| rest.split_once("];"))
            .map_or("", |(list, _)| list);
        let listed: Vec<&str> = list
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .collect();
        for line in text.lines() {
            let Some((name, _)) = line
                .strip_prefix("pub static ")
                .and_then(|rest| rest.split_once(": ConfigEntry"))
            else {
                continue;
            };
            declared += 1;
            assert!(
                listed.contains(&name),
                "add `&{name}` to `ENTRIES` in {}",
                file.display()
            );
        }
    }
    assert_eq!(
        declared,
        REGISTRY.len(),
        "a file's `ENTRIES` is missing from `TOPICS` in registry.rs, or listed twice"
    );
}
