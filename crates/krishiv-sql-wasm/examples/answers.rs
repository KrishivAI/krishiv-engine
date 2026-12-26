// SPDX-License-Identifier: Apache-2.0
//! Prints the native parser's answers over the repository's SQL files, one JSON object per line.
//! `tests/module.mjs` gives the same texts to the WebAssembly module and compares.

use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use krishiv_sql_wasm::{RELEASES, answer};
use serde_json::json;

fn main() -> io::Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/spark-golden");
    let mut files = Vec::new();
    sql_files(&root, &mut files)?;
    files.sort();
    let mut texts = Vec::new();
    for file in files {
        // The generated scripts file is large and repeats itself; a part is enough.
        let mut text = std::fs::read_to_string(&file)?;
        text.truncate(text.floor_char_boundary(200_000));
        texts.push(text);
    }
    texts.extend(made_up());

    let mut out = BufWriter::new(io::stdout().lock());
    for sql in &texts {
        for release in RELEASES {
            line(&mut out, sql, "", release)?;
        }
        line(&mut out, sql, r#"{"spark.sql.ansi.enabled":false}"#, 43)?;
    }
    out.flush()
}

fn line(out: &mut impl Write, sql: &str, conf: &str, release: u8) -> io::Result<()> {
    let answer = answer(sql, conf, release.into());
    let case = json!({ "sql": sql, "conf": conf, "release": release, "answer": answer });
    writeln!(out, "{case}")
}

fn sql_files(dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            sql_files(&path, out)?;
        } else if path.extension().is_some_and(|e| e == "sql") {
            out.push(path);
        }
    }
    Ok(())
}

/// Texts the files do not have: nesting around the parser's and the module's limits, places after characters of
/// two UTF-16 units, no text, and a long text.
fn made_up() -> Vec<String> {
    let mut texts = vec![
        String::new(),
        "SELECT '😀é' 1 2; SELECT 3 4 5".to_owned(),
        "SELECT '\u{FFFD}' 1 2".to_owned(),
        "SELECT DATE '2024-13-01', TIMESTAMP '2024-01-01 25:00:00', DATE 'today'".to_owned(),
        "SELECT TIMESTAMP '2024-01-01 00:00:00 Europe/Paris', INTERVAL '1' DAY".to_owned(),
        "SELECT 1;\n".repeat(100_000),
    ];
    for depth in [15, 16, 17, 100, 249, 250, 251, 1000, 5000] {
        texts.push(format!(
            "SELECT {}1{}",
            "(".repeat(depth),
            ")".repeat(depth)
        ));
        texts.push(format!(
            "SELECT {}1{}",
            "CASE WHEN true THEN ".repeat(depth),
            " END".repeat(depth)
        ));
        texts.push(format!(
            "SELECT {}1{}",
            "abs(".repeat(depth),
            ")".repeat(depth)
        ));
        texts.push(format!(
            "SELECT CAST(NULL AS {}INT{})",
            "ARRAY<".repeat(depth),
            ">".repeat(depth)
        ));
        texts.push(format!(
            "SELECT * FROM {}SELECT 1{}",
            "(".repeat(depth),
            ")".repeat(depth)
        ));
        // The shape that takes the most stack for a level.
        texts.push(format!(
            "SELECT {}1{}",
            "(SELECT ".repeat(depth),
            ")".repeat(depth)
        ));
        for chain in [" UNION SELECT 1", " EXCEPT SELECT 1", " AND true"] {
            texts.push(format!("SELECT 1{}", chain.repeat(depth)));
        }
        for prefix in ["NOT ", "- ", "~ "] {
            texts.push(format!("SELECT {}1", prefix.repeat(depth)));
        }
        // `end` is a name here and closes nothing.
        texts.push(format!(
            "SELECT {}1{}",
            "(SELECT end + ".repeat(depth),
            ")".repeat(depth)
        ));
    }
    texts
}
