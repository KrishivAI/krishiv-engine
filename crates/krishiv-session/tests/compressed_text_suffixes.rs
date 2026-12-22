// SPDX-License-Identifier: Apache-2.0
//! Which file suffixes the line sources decompress, per Spark line.
//!
//! Observed with Spark 3.5.9, 4.0.5, 4.1.4, 4.2.0, 4.2.1 and 4.3.0 (`spark.read.text` and the CSV and
//! JSON sources): 3.5 knows the codecs' own suffixes in lower case; 4.0 knows them in any case; from
//! 4.1 `.gzip` is gzip too and Zstandard is read as `.zst` and `.zstd`. Stock 3.5 and 4.0 fail on a
//! `.zst` file, which Krishiv refuses there, as it refuses `.zstd` (those lines read the compressed
//! bytes as text).
#![cfg(test)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

/// A Zstandard frame holding `data` as one raw block (under 256 bytes).
fn zstd_frame(data: &[u8]) -> Vec<u8> {
    let n = u8::try_from(data.len()).expect("a short file");
    // Magic; a single segment with a one-byte content size; the last block, raw.
    let mut out = vec![0x28, 0xB5, 0x2F, 0xFD, 0x20, n];
    let block = (u32::from(n) << 3) | 1;
    out.extend_from_slice(&block.to_le_bytes()[..3]);
    out.extend_from_slice(data);
    out
}

/// The gzip file the engine writes for the lines `x` and `y`.
fn gzip_bytes() -> Vec<u8> {
    written("gzip", "gz", "explode(array('x', 'y'))")
}

/// The file the engine writes with `codec` (suffix `suffix`) for the lines of
/// the expression `lines`.
fn written(codec: &str, suffix: &str, lines: &str) -> Vec<u8> {
    let out = tempfile::tempdir().expect("temp dir");
    let out = out.path().join("t");
    let s = Session::builder().build().expect("session");
    block_on(async {
        s.sql(&format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING text OPTIONS (compression '{codec}') \
             SELECT {lines}",
            out.display()
        ))
        .await?
        .collect()
        .await
    })
    .expect("write the file");
    let part = std::fs::read_dir(&out)
        .expect("list the output")
        .map(|e| e.expect("entry").path())
        .find(|p| p.extension().is_some_and(|e| e == suffix))
        .expect("a part file");
    std::fs::read(part).expect("read the file")
}

/// A file called `name` holding `bytes`, in a directory of its own.
fn file(name: &str, bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join(name);
    std::fs::write(&path, bytes).expect("write the file");
    (dir, path)
}

fn lines(profile: SparkProfile, name: &str, bytes: &[u8]) -> Result<Vec<String>, KrishivError> {
    let (_dir, path) = file(name, bytes);
    let s = Session::builder().profile(profile).build()?;
    let batches = block_on(async {
        s.sql(&format!("SELECT value FROM text.`{}`", path.display()))
            .await?
            .collect()
            .await
    })?;
    Ok(batches
        .iter()
        .flat_map(|b| {
            let values = b.columns()[0].as_string_view();
            (0..b.num_rows()).map(|i| values.value(i).to_owned())
        })
        .collect())
}

/// The lines of `bytes` read as text, undecompressed: cut at `\n`, `\r` and
/// `\r\n` (Hadoop's line reader), invalid UTF-8 shown as replacement
/// characters.
fn raw_lines(bytes: &[u8]) -> Vec<String> {
    let mut lines = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let end = rest.iter().position(|b| matches!(b, b'\n' | b'\r'));
        let len = end.unwrap_or(rest.len());
        lines.push(String::from_utf8_lossy(&rest[..len]).into_owned());
        let skip = match end {
            Some(i) if rest[i..].starts_with(b"\r\n") => 2,
            Some(_) => 1,
            None => 0,
        };
        rest = &rest[len + skip..];
    }
    lines
}

/// What a read of a file holding `bytes` gave: the two lines, the file's bytes
/// as text, the error class, or the other rows.
fn outcome(r: Result<Vec<String>, KrishivError>, bytes: &[u8]) -> String {
    match r {
        Ok(v) if v == ["x", "y"] => "decompressed".to_owned(),
        Ok(v) if v == raw_lines(bytes) => "raw".to_owned(),
        Ok(v) => format!("rows {v:?}"),
        Err(e) => e.error_class().name().to_owned(),
    }
}

#[test]
fn a_compressed_text_file_is_known_by_its_suffix_as_each_spark_line_knows_it() {
    const REFUSED: &str = "KRISHIV_UNSUPPORTED_FEATURE";
    const D: &str = "decompressed";
    let gzip = gzip_bytes();
    let zstd = zstd_frame(b"x\ny\n");
    // Suffix, bytes, then what 3.5, 4.0 and 4.1 or later give.
    let cases: [(&str, &[u8], [&str; 3]); 8] = [
        ("f.gz", &gzip, [D, D, D]),
        ("f.GZ", &gzip, ["raw", D, D]),
        ("f.gzip", &gzip, ["raw", "raw", D]),
        ("f.GZip", &gzip, ["raw", "raw", D]),
        ("f.zst", &zstd, [REFUSED, REFUSED, D]),
        ("f.ZST", &zstd, ["raw", REFUSED, D]),
        ("f.zstd", &zstd, [REFUSED, REFUSED, D]),
        ("f.Zstd", &zstd, ["raw", REFUSED, D]),
    ];
    let mut wrong = Vec::new();
    for profile in SparkProfile::ALL {
        let line = match profile {
            SparkProfile::V3_5 => 0,
            SparkProfile::V4_0 => 1,
            _ => 2,
        };
        for (name, bytes, want) in cases {
            let got = outcome(lines(profile, name, bytes), bytes);
            if got != want[line] {
                wrong.push(format!("{profile:?} {name}: {got}, want {}", want[line]));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_broken_zstd_file_fails_the_read() {
    let whole = zstd_frame(b"x\ny\n");
    for bytes in [&whole[..whole.len() - 1], b"nozstdhere".as_slice()] {
        let got = outcome(lines(SparkProfile::V4_3, "f.zst", bytes), bytes);
        assert_eq!(got, "FAILED_READ_FILE.NO_HINT", "{} bytes", bytes.len());
    }
    // Two frames in one file are one stream, as Hadoop's codec reads them.
    let two = [whole.clone(), whole].concat();
    let got = lines(SparkProfile::V4_3, "f.zst", &two).expect("two frames");
    assert_eq!(got, ["x", "y", "x", "y"]);
}

#[test]
fn schema_inference_names_the_file_whose_chunk_inflates_past_the_limit() {
    // 13 bzip2 streams of 10 MiB each: one chunk that inflates past 128 MiB
    // (one chunk of gzip cannot).
    let big = written("bzip2", "bz2", "repeat('a', 10485760)").repeat(13);
    let small = written("bzip2", "bz2", "'{\"a\":1}'");
    for (format, options) in [
        ("json", ""),
        ("json", ", multiLine 'true'"),
        ("csv", ", inferSchema 'true'"),
        ("csv", ", inferSchema 'true', multiLine 'true'"),
    ] {
        let dir = tempfile::tempdir().expect("temp dir");
        for (name, bytes) in [("a", &small), ("b", &big)] {
            let path = dir.path().join(format!("{name}.{format}.bz2"));
            std::fs::write(path, bytes).expect("write the file");
        }
        let s = Session::builder().build().expect("session");
        let read = block_on(async {
            s.sql(&format!(
                "CREATE TEMPORARY VIEW v USING {format} OPTIONS (path '{}'{options})",
                dir.path().display()
            ))
            .await?
            .collect()
            .await?;
            // The schema is inferred when the view is read.
            s.sql("SELECT * FROM v").await?.collect().await
        });
        let e = read
            .map(|_| ())
            .expect_err(&format!("{format}{options} read past the limit"));
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_COMPRESSED_CHUNK_TOO_LARGE",
            "{format}{options}: {e}"
        );
        let message = e.to_string();
        assert!(
            message.contains(&format!("b.{format}.bz2")),
            "{format}{options}: {message}"
        );
        assert!(
            !message.contains(&format!("a.{format}.bz2")),
            "{format}{options}: {message}"
        );
    }
}
