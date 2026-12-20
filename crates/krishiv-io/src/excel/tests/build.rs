// SPDX-License-Identifier: Apache-2.0
//! Builds `.xlsx` packages and `.xls` files for the Excel reader's tests,
//! valid and crafted. Also part of `tests/excel_memory.rs`.

use std::io::Write as _;

/// One zip entry.
pub(super) struct Part {
    pub name: String,
    pub data: Vec<u8>,
    pub deflate: bool,
    /// A declared inflated size other than the real one.
    pub declared: Option<u32>,
    pub encrypted: bool,
    /// Stored under this name, with an Info-ZIP Unicode Path extra field
    /// (0x7075) carrying `name`: in both headers, or only in the local one.
    pub unicode_path: Option<(String, bool)>,
}

pub(super) fn part(name: &str, data: impl Into<Vec<u8>>) -> Part {
    Part {
        name: name.to_owned(),
        data: data.into(),
        deflate: false,
        declared: None,
        encrypted: false,
        unicode_path: None,
    }
}

pub(super) fn le16(out: &mut Vec<u8>, values: &[u16]) {
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

pub(super) fn le32(out: &mut Vec<u8>, values: &[u32]) {
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

/// A zip archive of `parts`.
pub(super) fn zip(parts: &[Part]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for p in parts {
        let mut crc = flate2::Crc::new();
        crc.update(&p.data);
        let body = if p.deflate {
            let mut e = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::best());
            e.write_all(&p.data).unwrap();
            e.finish().unwrap()
        } else {
            p.data.clone()
        };
        let method: u16 = if p.deflate { 8 } else { 0 };
        let flags = u16::from(p.encrypted);
        let inflated = p
            .declared
            .unwrap_or_else(|| u32::try_from(p.data.len()).unwrap());
        let compressed = u32::try_from(body.len()).unwrap();
        let offset = u32::try_from(out.len()).unwrap();
        let (name, local_extra, central_extra) = match &p.unicode_path {
            Some((stored, local_only)) => {
                let mut c = flate2::Crc::new();
                c.update(stored.as_bytes());
                let mut x = Vec::new();
                le16(&mut x, &[0x7075, u16::try_from(5 + p.name.len()).unwrap()]);
                x.push(1);
                le32(&mut x, &[c.sum()]);
                x.extend_from_slice(p.name.as_bytes());
                let central = if *local_only { Vec::new() } else { x.clone() };
                (stored.as_bytes(), x, central)
            }
            None => (p.name.as_bytes(), Vec::new(), Vec::new()),
        };
        let name_len = u16::try_from(name.len()).unwrap();
        let local_len = u16::try_from(local_extra.len()).unwrap();
        let central_len = u16::try_from(central_extra.len()).unwrap();
        le32(&mut out, &[0x0403_4b50]);
        le16(&mut out, &[20, flags, method, 0, 0]);
        le32(&mut out, &[crc.sum(), compressed, inflated]);
        le16(&mut out, &[name_len, local_len]);
        out.extend_from_slice(name);
        out.extend_from_slice(&local_extra);
        out.extend_from_slice(&body);
        le32(&mut central, &[0x0201_4b50]);
        le16(&mut central, &[20, 20, flags, method, 0, 0]);
        le32(&mut central, &[crc.sum(), compressed, inflated]);
        le16(&mut central, &[name_len, central_len, 0, 0, 0]);
        le32(&mut central, &[0, offset]);
        central.extend_from_slice(name);
        central.extend_from_slice(&central_extra);
    }
    let cd_offset = u32::try_from(out.len()).unwrap();
    let count = u16::try_from(parts.len()).unwrap();
    out.extend_from_slice(&central);
    le32(&mut out, &[0x0605_4b50]);
    le16(&mut out, &[0, 0, count, count]);
    le32(
        &mut out,
        &[u32::try_from(central.len()).unwrap(), cd_offset],
    );
    le16(&mut out, &[0]);
    out
}

pub(super) const MAIN_NS: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
pub(super) const REL_NS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
pub(super) const DOC_REL: &str =
    "http://schemas.openxmlformats.org/officeDocument/2006/relationships";

/// The parts of a workbook with `sheets` (name, `sheetData` rows) and
/// `strings` shared. Style 1 is a date, style 2 a date-time.
pub(super) fn workbook_parts(sheets: &[(&str, &str)], strings: &[&str]) -> Vec<Part> {
    let mut parts = vec![
        part(
            "[Content_Types].xml",
            r#"<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/></Types>"#,
        ),
        part(
            "_rels/.rels",
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="{REL_NS}"><Relationship Id="rId1" Type="{DOC_REL}/officeDocument" Target="xl/workbook.xml"/></Relationships>"#
            ),
        ),
        part(
            "xl/styles.xml",
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><styleSheet xmlns="{MAIN_NS}"><cellXfs count="3"><xf numFmtId="0"/><xf numFmtId="14" applyNumberFormat="1"/><xf numFmtId="22" applyNumberFormat="1"/></cellXfs></styleSheet>"#
            ),
        ),
    ];
    let mut book = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="{MAIN_NS}" xmlns:r="{DOC_REL}"><sheets>"#
    );
    let mut rels =
        format!(r#"<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="{REL_NS}">"#);
    for (i, (name, rows)) in sheets.iter().enumerate() {
        let n = i + 1;
        book.push_str(&format!(
            r#"<sheet name="{name}" sheetId="{n}" r:id="rId{n}"/>"#
        ));
        rels.push_str(&format!(
            r#"<Relationship Id="rId{n}" Type="{DOC_REL}/worksheet" Target="worksheets/sheet{n}.xml"/>"#
        ));
        parts.push(part(
            &format!("xl/worksheets/sheet{n}.xml"),
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="{MAIN_NS}"><sheetData>{rows}</sheetData></worksheet>"#
            ),
        ));
    }
    book.push_str("</sheets></workbook>");
    let k = sheets.len() + 1;
    rels.push_str(&format!(
        r#"<Relationship Id="rId{k}" Type="{DOC_REL}/sharedStrings" Target="sharedStrings.xml"/><Relationship Id="rId{}" Type="{DOC_REL}/styles" Target="styles.xml"/></Relationships>"#,
        k + 1
    ));
    parts.push(part("xl/workbook.xml", book));
    parts.push(part("xl/_rels/workbook.xml.rels", rels));
    let mut sst = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><sst xmlns="{MAIN_NS}" count="{0}" uniqueCount="{0}">"#,
        strings.len()
    );
    for t in strings {
        sst.push_str(&format!("<si><t>{t}</t></si>"));
    }
    sst.push_str("</sst>");
    parts.push(part("xl/sharedStrings.xml", sst));
    parts
}

pub(super) fn xlsx(sheets: &[(&str, &str)], strings: &[&str]) -> Vec<u8> {
    zip(&workbook_parts(sheets, strings))
}

/// Row `r` (1-based) of `cells`.
pub(super) fn row(r: u32, cells: &[String]) -> String {
    format!(r#"<row r="{r}">{}</row>"#, cells.concat())
}

pub(super) fn num(at: &str, v: &str) -> String {
    format!(r#"<c r="{at}"><v>{v}</v></c>"#)
}

pub(super) fn shared(at: &str, i: usize) -> String {
    format!(r#"<c r="{at}" t="s"><v>{i}</v></c>"#)
}

pub(super) fn inline(at: &str, t: &str) -> String {
    format!(r#"<c r="{at}" t="inlineStr"><is><t>{t}</t></is></c>"#)
}

pub(super) fn boolean(at: &str, b: bool) -> String {
    format!(r#"<c r="{at}" t="b"><v>{}</v></c>"#, u8::from(b))
}

pub(super) fn error(at: &str, e: &str) -> String {
    format!(r#"<c r="{at}" t="e"><v>{e}</v></c>"#)
}

pub(super) fn styled(at: &str, style: u8, v: &str) -> String {
    format!(r#"<c r="{at}" s="{style}"><v>{v}</v></c>"#)
}

// --- .xls files ----------------------------------------------------------------

/// One BIFF record; what does not fit goes into `Continue` records.
pub(super) fn record(kind: u16, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut chunks = data.chunks(8224);
    let mut one = |kind: u16, d: &[u8]| {
        le16(&mut out, &[kind, u16::try_from(d.len()).unwrap()]);
        out.extend_from_slice(d);
    };
    one(kind, chunks.next().unwrap_or_default());
    for c in chunks {
        one(0x003C, c);
    }
    out
}

/// A `LabelSst` record: the cell shows shared string `i`.
pub(super) fn label_sst(row: u16, col: u16, i: u32) -> Vec<u8> {
    let mut d = Vec::new();
    le16(&mut d, &[row, col, 0]);
    le32(&mut d, &[i]);
    record(0x00FD, &d)
}

/// The shared string table of `strings` (ASCII, each within one record).
pub(super) fn sst(strings: &[&str]) -> Vec<u8> {
    let n = u32::try_from(strings.len()).unwrap();
    let mut out = Vec::new();
    let mut data = Vec::new();
    le32(&mut data, &[n, n]);
    let mut kind = 0x00FC;
    for s in strings {
        if data.len() + 3 + s.len() > 8224 {
            out.extend(record(kind, &data));
            data.clear();
            kind = 0x003C;
        }
        le16(&mut data, &[u16::try_from(s.len()).unwrap()]);
        data.push(0);
        data.extend_from_slice(s.as_bytes());
    }
    out.extend(record(kind, &data));
    out
}

/// A workbook stream: `table` (of [`sst`]) and sheets `S0`, `S1`, ... of
/// the given records.
pub(super) fn workbook_stream(table: &[u8], sheets: &[Vec<u8>]) -> Vec<u8> {
    let bof = |kind: u16| {
        let mut d = Vec::new();
        le16(&mut d, &[0x0600, kind, 0, 0, 0, 0, 0, 0]);
        record(0x0809, &d)
    };
    let eof = record(0x000A, &[]);
    let bound = |i: usize, at: usize| {
        let mut d = Vec::new();
        le32(&mut d, &[u32::try_from(at).unwrap()]);
        d.extend_from_slice(&[0, 0, 2, 0, b'S', b'0' + u8::try_from(i).unwrap()]);
        record(0x0085, &d)
    };
    let mut at = bof(5).len() + sheets.len() * bound(0, 0).len() + table.len() + eof.len();
    let mut out = bof(5);
    let mut body = Vec::new();
    for (i, s) in sheets.iter().enumerate() {
        let sheet = [bof(0x10), s.clone(), eof.clone()].concat();
        out.extend(bound(i, at));
        at += sheet.len();
        body.extend(sheet);
    }
    out.extend_from_slice(table);
    out.extend(eof);
    out.extend(body);
    out
}

/// A compound file with one stream, `name`, holding `stream`.
pub(super) fn compound(name: &str, stream: &[u8]) -> Vec<u8> {
    let mut file = cfb::CompoundFile::create(std::io::Cursor::new(Vec::new())).unwrap();
    file.create_stream(name).unwrap().write_all(stream).unwrap();
    file.flush().unwrap();
    file.into_inner().into_inner()
}

pub(super) fn xls(table: &[u8], sheets: &[Vec<u8>]) -> Vec<u8> {
    compound("Workbook", &workbook_stream(table, sheets))
}
