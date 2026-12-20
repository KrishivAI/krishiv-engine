// SPDX-License-Identifier: Apache-2.0
//! The reader's limits: memory on the engine's scan path, archives the zip
//! crate could read differently, positions outside a sheet, wide and sparse
//! frames, long texts, encrypted and cut files.

use super::*;
use crate::excel::zip_guard;

fn strings_schema(n: usize) -> SchemaRef {
    Arc::new(Schema::new(
        (0..n)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8View, true))
            .collect::<Vec<_>>(),
    ))
}

fn refused_for_memory(e: &KrishivError) -> bool {
    std::iter::once(e)
        .chain(e.causes())
        .any(|c| c.error_class() == krishiv_common::error::ErrorClass::UnableToAcquireMemory)
}

/// `n` different shared strings of `len` bytes, one per row.
fn many_strings(n: u32, len: usize) -> Vec<u8> {
    let strings: Vec<String> = (0..n).map(|i| format!("{i:0len$}")).collect();
    let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
    let body: String = (0..n)
        .map(|i| row(i + 1, &[shared(&format!("A{}", i + 1), i as usize)]))
        .collect();
    let mut parts = workbook_parts(&[("S", &body)], &strings);
    for p in &mut parts {
        p.deflate = true;
    }
    zip(&parts)
}

/// The scan gate grants shares without memory behind them, so the decoder's
/// own reservation has to fail the read.
#[test]
fn a_small_memory_limit_fails_the_gated_scan() {
    let env = Env::new();
    let req = ScanRequest::all(strings_schema(1));
    let files = [
        env.put("strings.xlsx", many_strings(4000, 2000)),
        env.put(
            "strings.xls",
            xls(
                &sst(&["x".repeat(4000).as_str()]),
                &[(0..4000).flat_map(|r| label_sst(r, 0, 0)).collect()],
            ),
        ),
        env.fixture("people.xlsx"),
        env.fixture("people.xls"),
    ];
    for (file, small) in files.iter().zip([16 << 20, 16 << 20, 1 << 20, 1 << 20]) {
        let name = file.display_path();
        let (got, peak) = env.scan_gated(file, &req, &options(&[]), None);
        let rows: usize = got.unwrap().iter().map(RecordBatch::num_rows).sum();
        assert!(rows >= 5, "{name}");
        assert!(peak > small, "{name}: {peak}");
        let (got, _) = env.scan_gated(file, &req, &options(&[]), Some(small));
        let e = got.expect_err(&name);
        assert!(refused_for_memory(&e), "{name}: {e}");
        // With just the room it took, it reads.
        let (got, _) = env.scan_gated(file, &req, &options(&[]), Some(2 * peak));
        got.unwrap();
    }
}

/// Where the end record of an archive without a comment starts.
fn end_record(b: &[u8]) -> usize {
    b.len() - 22
}

fn word(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn set_word(b: &mut [u8], at: usize, v: usize) {
    b[at..at + 4].copy_from_slice(&u32::try_from(v).unwrap().to_le_bytes());
}

/// What calamine, with its zip crate, reads from `b`: the sheet names.
fn calamine_names(b: &[u8]) -> Option<Vec<String>> {
    use calamine::Reader as _;
    calamine::Xlsx::new(std::io::Cursor::new(b))
        .ok()
        .map(|w| w.sheet_names())
}

fn refused(b: &[u8], why: &str) {
    match zip_guard::check(b) {
        Err(FormatError::CorruptFooter(m)) => assert!(m.contains(why), "{m} (not {why})"),
        other => panic!("not refused for `{why}`: {other:?}"),
    }
}

fn small(name: &str) -> Vec<u8> {
    xlsx(&[(name, &row(1, &[num("A1", "1")]))], &[])
}

/// An archive with two directories: the end record states the first, the
/// second ends at the record, where the zip crate looks first.
#[test]
fn two_directories_are_refused() {
    let honest = small("Honest");
    let eocd = end_record(&honest);
    let (size, start) = (
        word(&honest, eocd + 12) as usize,
        word(&honest, eocd + 16) as usize,
    );
    let directory = &honest[start..eocd];
    assert_eq!(directory.len(), size);
    zip_guard::check(&honest).unwrap();
    // A second copy of the directory, whose sharedStrings entry lies.
    let mut lying = directory.to_vec();
    set_word(&mut lying, 24, 7);
    let two = [&honest[..eocd], &lying, &honest[eocd..]].concat();
    // The zip crate reads the second one: the guard must not prove the first.
    assert!(zip_guard::check(&honest).is_ok());
    refused(&two, "does not end at its end record");
    // The record states the second one: one reading, which is checked.
    let mut moved = two;
    let end = end_record(&moved);
    set_word(&mut moved, end + 16, eocd);
    refused(&moved, "inflates past the 7 bytes");
    // Bytes in front shift the directory: calamine reads it, the guard
    // would check other bytes.
    let shifted = [b"PK\x03\x04junk".as_slice(), &honest].concat();
    refused(&shifted, "does not end at its end record");
    // One entry more or fewer than stated.
    for (d, why) in [
        (1_i32, "bad zip directory"),
        (-1, "more entries than it states"),
    ] {
        let mut b = honest.clone();
        let count = i32::try_from(word(&b, eocd + 8) & 0xFFFF).unwrap() + d;
        let count = u16::try_from(count).unwrap().to_le_bytes();
        b[eocd + 8..eocd + 10].copy_from_slice(&count);
        b[eocd + 10..eocd + 12].copy_from_slice(&count);
        refused(&b, why);
    }
}

/// A directory that names one part many times would have it inflated as
/// often.
#[test]
fn entries_that_share_bytes_are_refused() {
    let honest = small("Honest");
    let eocd = end_record(&honest);
    let start = word(&honest, eocd + 16) as usize;
    let lengths = word(&honest, start + 28);
    let comment = word(&honest, start + 32) & 0xFFFF;
    let first = 46 + (lengths & 0xFFFF) + (lengths >> 16) + comment;
    let header = &honest[start..start + first as usize];
    let copies = 1000;
    let mut b = [
        &honest[..eocd],
        header.repeat(copies).as_slice(),
        &honest[eocd..],
    ]
    .concat();
    let end = end_record(&b);
    let count = (word(&honest, eocd + 8) & 0xFFFF) as usize + copies;
    let count = u16::try_from(count).unwrap().to_le_bytes();
    b[end + 8..end + 10].copy_from_slice(&count);
    b[end + 10..end + 12].copy_from_slice(&count);
    set_word(&mut b, end + 12, end - start);
    refused(&b, "share bytes");
}

/// Two whole archives in one file, the second in the first one's comment.
#[test]
fn two_end_records_have_one_reading() {
    let a = small("First");
    let b = small("Second");
    let mut two = a.clone();
    let end = end_record(&two);
    two[end + 20..end + 22].copy_from_slice(&u16::try_from(b.len()).unwrap().to_le_bytes());
    two.extend_from_slice(&b);
    // The last record states offsets from its own start.
    refused(&two, "does not end at its end record");
    // Corrected, the last record is the one both read.
    let shift = a.len();
    let end = end_record(&two);
    let start = word(&two, end + 16) as usize + shift;
    set_word(&mut two, end + 16, start);
    let mut at = start;
    while word(&two, at) == 0x0201_4b50 {
        let local = word(&two, at + 42) as usize + shift;
        set_word(&mut two, at + 42, local);
        at += 46 + (word(&two, at + 28) & 0xFFFF) as usize;
    }
    assert_eq!(at, end);
    zip_guard::check(&two).unwrap();
    assert_eq!(calamine_names(&two), Some(vec!["Second".to_owned()]));
    // The last record is broken: the zip crate falls back to the first
    // archive, so the guard refuses the file instead of checking either.
    let mut broken = two.clone();
    broken[end + 20..end + 22].copy_from_slice(&9_u16.to_le_bytes());
    assert_eq!(calamine_names(&broken), Some(vec!["First".to_owned()]));
    refused(&broken, "comment past the end");
    let mut split = two.clone();
    split[end + 8..end + 10].copy_from_slice(&1_u16.to_le_bytes());
    refused(&split, "split over several files");
}

/// `b` with its end record in the ZIP64 form.
fn zip64(b: &[u8]) -> Vec<u8> {
    let eocd = end_record(b);
    let count = u64::from(word(b, eocd + 8) & 0xFFFF);
    let mut out = b[..eocd].to_vec();
    le32(&mut out, &[0x0606_4b50]);
    out.extend_from_slice(&44_u64.to_le_bytes());
    le16(&mut out, &[45, 45]);
    le32(&mut out, &[0, 0]);
    for v in [
        count,
        count,
        word(b, eocd + 12).into(),
        word(b, eocd + 16).into(),
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    le32(&mut out, &[0x0706_4b50, 0]);
    out.extend_from_slice(&(eocd as u64).to_le_bytes());
    le32(&mut out, &[1, 0x0605_4b50]);
    le16(&mut out, &[0, 0, 0xFFFF, 0xFFFF]);
    le32(&mut out, &[u32::MAX, u32::MAX]);
    le16(&mut out, &[0]);
    out
}

#[test]
fn zip64_records_and_their_limits() {
    let b = zip64(&small("Big"));
    zip_guard::check(&b).unwrap();
    assert_eq!(calamine_names(&b), Some(vec!["Big".to_owned()]));
    let locator = b.len() - 22 - 20;
    let record = locator - 56;
    // Every 64-bit field at its largest: an error, never an overflow.
    for at in [
        locator + 8,
        record + 4,
        record + 24,
        record + 32,
        record + 40,
        record + 48,
    ] {
        let mut b = b.clone();
        b[at..at + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(
            matches!(zip_guard::check(&b), Err(FormatError::CorruptFooter(_))),
            "{at}"
        );
    }
    // An entry's own ZIP64 sizes.
    let plain = small("S");
    let eocd = end_record(&plain);
    let start = word(&plain, eocd + 16) as usize;
    let name = (word(&plain, start + 28) & 0xFFFF) as usize;
    for (field, saturated) in [(24, 0), (20, 1), (42, 2)] {
        let mut b = plain[..start + 46 + name].to_vec();
        set_word(&mut b, start + field, u32::MAX as usize);
        b[start + 30..start + 32].copy_from_slice(&12_u16.to_le_bytes());
        le16(&mut b, &[1, 8]);
        b.extend_from_slice(&u64::MAX.to_le_bytes());
        b.extend_from_slice(&plain[start + 46 + name..]);
        let end = end_record(&b);
        set_word(&mut b, end + 12, word(&plain, eocd + 12) as usize + 12);
        let got = zip_guard::check(&b);
        if saturated == 0 {
            // Holding less than declared is no harm: the count is used.
            got.unwrap();
        } else {
            assert!(matches!(got, Err(FormatError::CorruptFooter(_))), "{field}");
        }
    }
}

/// Parts calamine reads whole count as held wherever they lie.
#[test]
fn whole_parts_under_worksheets_count() {
    let strings: Vec<String> = (0..20_000).map(|i| format!("text {i}")).collect();
    let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
    let parts = workbook_parts(&[("S", &row(1, &[shared("A1", 7)]))], &strings);
    let usual = zip_guard::check(&zip(&parts)).unwrap();
    // The main part moves to `xl/worksheets/`, and the parts beside it.
    let hide = |target: &str| {
        let mut parts = workbook_parts(&[("S", &row(1, &[shared("A1", 7)]))], &strings);
        for p in &mut parts {
            let text = String::from_utf8(p.data.clone()).unwrap();
            if p.name == "_rels/.rels" {
                p.data = text.replace("xl/workbook.xml", target).into_bytes();
            } else if let Some(rest) = p.name.strip_prefix("xl/")
                && !rest.starts_with("worksheets/")
            {
                p.name = format!("xl/worksheets/{rest}");
            }
            if p.name.ends_with("workbook.xml.rels") {
                p.data = text.replace("worksheets/sheet1", "sheet1").into_bytes();
            }
        }
        zip(&parts)
    };
    for target in [
        "xl/worksheets/workbook.xml",
        "xl/WorkSheets/workbook.xml",
        "xl/work&#115;heets/workbook.xml",
    ] {
        let b = hide(target);
        assert_eq!(calamine_names(&b), Some(vec!["S".to_owned()]), "{target}");
        let got = zip_guard::check(&b).unwrap();
        assert!(got.opened >= usual.opened, "{target}: {got:?} {usual:?}");
    }
    // A large worksheet beside them is streamed, not counted whole.
    let body: String = (1..20_000)
        .map(|r| row(r, &[num(&format!("A{r}"), "1")]))
        .collect();
    let sheet = zip_guard::check(&xlsx(&[("S", &body)], &[])).unwrap();
    assert!(sheet.opened < 1 << 20, "{sheet:?}");
    assert!(sheet.longest_cell < 1 << 10, "{sheet:?}");
}

/// Cells without a position count on from the last one; past the sheet's
/// edges the file is corrupt.
#[test]
fn cells_outside_a_sheet_are_refused() {
    let env = Env::new();
    let cell = "<c><v>1</v></c>";
    let wide = format!(r#"<row r="1"><c r="XFC1"><v>1</v></c>{cell}{{}}</row>"#);
    let tall = format!(r#"<row r="1048576">{cell}</row>{{}}"#);
    let next_row = format!("<row>{cell}</row>");
    for (body, extra) in [(wide, cell), (tall, next_row.as_str())] {
        let inside = env.put("in.xlsx", xlsx(&[("S", &body.replace("{}", ""))], &[]));
        env.infer(std::slice::from_ref(&inside), &options(&[]))
            .unwrap();
        let outside = env.put("out.xlsx", xlsx(&[("S", &body.replace("{}", extra))], &[]));
        // A range elsewhere does not hide it.
        for o in [options(&[]), options(&[("dataAddress", "A1:B2")])] {
            for e in [
                env.infer(std::slice::from_ref(&outside), &o).unwrap_err(),
                env.scan(&outside, &ScanRequest::all(strings_schema(1)), &o)
                    .unwrap_err(),
            ] {
                // The reason ("outside the 1048576 rows and 16384 columns") is logged, never
                // shown: the class is all the reader sees, as for any corrupt footer. The same
                // sheet without the cell reads, so the cell is what is refused.
                assert_eq!(
                    e.error_class().name(),
                    "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
                    "{e}"
                );
            }
        }
    }
}

#[test]
fn wide_sheets_come_in_small_batches() {
    let env = Env::new();
    let body = [row(1, &[num("A1", "1")]), row(40, &[num("XFD40", "9")])].concat();
    let file = env.put("wide.xlsx", xlsx(&[("S", &body)], &[]));
    let schema = env
        .infer(std::slice::from_ref(&file), &options(&[]))
        .unwrap();
    assert_eq!(schema.fields().len(), 16_384);
    let got = env
        .scan(&file, &ScanRequest::all(schema), &options(&[]))
        .unwrap();
    let sizes: Vec<usize> = got.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [16, 16, 8]);
    assert_eq!(text(got[2].column(16_383), 7), s("9"));
}

/// One long shared string shown in many rows: copied into each batch, so
/// the batches end by their text.
#[test]
fn repeated_long_text_comes_in_small_batches() {
    let env = Env::new();
    let long = "x".repeat(30_000);
    let body: String = (1..=600)
        .map(|r| row(r, &[shared(&format!("A{r}"), 0)]))
        .collect();
    let file = env.put("long.xlsx", xlsx(&[("S", &body)], &[&long]));
    let got = env
        .scan(&file, &ScanRequest::all(strings_schema(1)), &options(&[]))
        .unwrap();
    let sizes: Vec<usize> = got.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [280, 280, 40]);
}

/// Two cells at opposite corners: the full read stops with an error that
/// names the option, instead of returning 2^34 NULLs.
#[test]
fn a_frame_far_larger_than_its_cells_is_refused() {
    let env = Env::new();
    let body = [
        row(1, &[num("A1", "1")]),
        row(1_048_576, &[num("XFD1048576", "9")]),
    ]
    .concat();
    let file = env.put("corners.xlsx", xlsx(&[("S", &body)], &[]));
    for e in [
        env.infer(std::slice::from_ref(&file), &options(&[]))
            .unwrap_err(),
        env.scan(&file, &ScanRequest::all(strings_schema(2)), &options(&[]))
            .unwrap_err(),
    ] {
        let e = e.to_string();
        assert!(e.contains("krishiv.excel.maxCells"), "{e}");
        assert!(e.contains("17179869184 cells"), "{e}");
    }
    // Just inside the limit (100 cells for each one allowed).
    let body = [row(1, &[num("A1", "1")]), row(100, &[num("B100", "9")])].concat();
    let file = env.put("near.xlsx", xlsx(&[("S", &body)], &[]));
    let (_, got) = env.read(&file, &options(&[("krishiv.excel.maxCells", "2")]));
    assert_eq!(got.len(), 100);
    assert_eq!(got[99], [None, s("9")]);
}

/// A compound file holding an encrypted package is what Excel writes for a
/// password-protected .xlsx.
#[test]
fn an_encrypted_package_is_unsupported() {
    let env = Env::new();
    let locked = env.put("locked.xlsx", compound("EncryptedPackage", &[7; 5000]));
    let e = env
        .infer(std::slice::from_ref(&locked), &options(&[]))
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("password"), "{e}");
    // Any other compound file (a .doc) is no workbook.
    let doc = env.put("a.doc", compound("WordDocument", &[7; 5000]));
    let e = env
        .infer(std::slice::from_ref(&doc), &options(&[]))
        .unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
        "{e}"
    );
}

/// The .xls limit counts the rectangle of every sheet, empty cells too.
#[test]
fn the_xls_limit_counts_every_sheets_rectangle() {
    let env = Env::new();
    let table = sst(&["a", "b"]);
    let apart = [label_sst(0, 0, 0), label_sst(99, 9, 1)].concat();
    let file = env.put("two.xls", xls(&table, &[label_sst(0, 0, 1), apart]));
    let (_, got) = env.read(&file, &options(&[("krishiv.excel.maxCells", "1001")]));
    assert_eq!(got, [[s("b")]]);
    let e = env
        .infer(
            std::slice::from_ref(&file),
            &options(&[("krishiv.excel.maxCells", "1000")]),
        )
        .unwrap_err();
    assert!(e.to_string().contains("krishiv.excel.maxCells"), "{e}");
}
