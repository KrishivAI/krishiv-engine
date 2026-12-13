// SPDX-License-Identifier: Apache-2.0
//! The Excel format's tests: workbooks written by xlwt (`.xls`) and openpyxl
//! (`.xlsx`) under `tests/fixtures/excel/` (`gen_excel_fixtures.py`), and
//! small packages built here for the edge cases: error cells, inline and
//! shared strings, empty rows, sparse sheets, crafted and corrupt files.
//!
//! No Spark oracle applies: `spark.read.excel` is a Databricks Runtime API,
//! not Apache Spark's; the option names and forms follow its documentation.

use std::io::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::KrishivError;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::ExcelFormat;
use super::options::ExcelOptions;
use super::workbook::{Outcome, Prepared, read_sheet};
use crate::error::FormatError;
use crate::format::FileFormat;
use crate::io::{ByteRange, FileRef, IoConfig, IoContext, IoScheduler, StoreId};
use crate::options::FormatOptions;
use crate::request::{ColumnPath, ScanRequest};
use crate::{ScanOptions, ScanStream};

const STORE: &str = "memory://excel";

struct Env {
    rt: tokio::runtime::Runtime,
    io: IoContext,
    store: Arc<InMemory>,
}

impl Env {
    fn new() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self {
            rt,
            io: sched.context(),
            store,
        }
    }

    fn put(&self, name: &str, bytes: Vec<u8>) -> FileRef {
        self.rt.block_on(async {
            let path = Path::from(name);
            object_store::ObjectStoreExt::put(self.store.as_ref(), &path, bytes.into())
                .await
                .unwrap();
            let meta = object_store::ObjectStoreExt::head(self.store.as_ref(), &path)
                .await
                .unwrap();
            FileRef::from_meta(StoreId::new(STORE), &meta)
        })
    }

    fn fixture(&self, name: &str) -> FileRef {
        self.put(name, fixture_bytes(name))
    }

    fn infer(&self, files: &[FileRef], o: &FormatOptions) -> Result<SchemaRef, KrishivError> {
        self.rt
            .block_on(ExcelFormat.infer_schema(&self.io, files, o))
            .map_err(|e| e.into_error("test"))
    }

    fn scan(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.scan_limited(file, req, o, None)
    }

    fn scan_limited(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
        limit: Option<usize>,
    ) -> Result<Vec<RecordBatch>, KrishivError> {
        self.rt.block_on(async {
            let config = krishiv_memory::MemoryConfig {
                limit,
                ..krishiv_memory::MemoryConfig::default()
            };
            let pool: Arc<dyn krishiv_memory::MemoryPool> = krishiv_memory::TreePool::new(&config);
            let id = pool.register("scan", None);
            let mut s = ScanStream::open(
                &self.io,
                &ExcelFormat,
                file.clone(),
                ByteRange::whole(file.size),
                req,
                o,
                krishiv_memory::Reservation::new(pool, id),
                ScanOptions::default(),
            )
            .await?;
            let mut out = Vec::new();
            while let Some(b) = s.next_batch().await? {
                out.push(b);
            }
            Ok(out)
        })
    }

    /// Infers, then reads every column.
    fn read(&self, file: &FileRef, o: &FormatOptions) -> (SchemaRef, Vec<Vec<Option<String>>>) {
        let schema = self.infer(std::slice::from_ref(file), o).unwrap();
        let batches = self
            .scan(file, &ScanRequest::all(Arc::clone(&schema)), o)
            .unwrap();
        (schema, rows(&batches))
    }
}

fn fixture_bytes(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/excel")
            .join(name),
    )
    .unwrap()
}

fn user_options(
    kv: &[(&str, &str)],
) -> std::collections::BTreeMap<String, krishiv_common::secret::OptionValue> {
    kv.iter()
        .map(|(k, v)| {
            (
                (*k).to_owned(),
                krishiv_common::secret::OptionValue::from_user(k, (*v).to_owned()),
            )
        })
        .collect()
}

fn options(kv: &[(&str, &str)]) -> FormatOptions {
    ExcelFormat
        .options()
        .parse(&user_options(kv), &krishiv_common::config::Config::new())
        .unwrap()
        .0
}

fn option_error(kv: &[(&str, &str)]) -> KrishivError {
    match ExcelFormat
        .options()
        .parse(&user_options(kv), &krishiv_common::config::Config::new())
    {
        Err(e) => e,
        Ok((o, _)) => ExcelOptions::new(&o).unwrap_err(),
    }
}

/// One value as text: numbers plainly, dates as `d<days>`, timestamps as
/// `t<micros>`, decimals as `u<unscaled>`.
fn text(a: &ArrayRef, i: usize) -> Option<String> {
    if a.is_null(i) {
        return None;
    }
    Some(match a.data_type() {
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::Float64 => a.as_primitive::<Float64Type>().value(i).to_string(),
        DataType::Boolean => a.as_boolean().value(i).to_string(),
        DataType::Utf8View => a.as_string_view().value(i).to_owned(),
        DataType::Date32 => format!("d{}", a.as_primitive::<Date32Type>().value(i)),
        DataType::Timestamp(..) => {
            format!("t{}", a.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        DataType::Decimal128(..) => {
            format!("u{}", a.as_primitive::<Decimal128Type>().value(i))
        }
        other => panic!("no text for {other}"),
    })
}

fn rows(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| text(c, i)).collect());
        }
    }
    out
}

fn s(v: &str) -> Option<String> {
    Some(v.to_owned())
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

fn types(schema: &Schema) -> Vec<DataType> {
    schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect()
}

const NTZ: DataType = DataType::Timestamp(TimeUnit::Microsecond, None);

/// Days since 1970-01-01.
fn day(y: i32, m: u32, d: u32) -> i64 {
    let date = chrono::NaiveDate::from_ymd_opt(y, m, d).unwrap();
    (date - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days()
}

/// Microseconds since 1970-01-01 00:00.
fn micros(y: i32, mo: u32, d: u32, h: i64, mi: i64, sec: i64) -> i64 {
    day(y, mo, d) * 86_400_000_000 + (h * 3600 + mi * 60 + sec) * 1_000_000
}

fn d(y: i32, m: u32, dd: u32) -> Option<String> {
    s(&format!("d{}", day(y, m, dd)))
}

fn t(y: i32, mo: u32, dd: u32, h: i64, mi: i64, sec: i64) -> Option<String> {
    s(&format!("t{}", micros(y, mo, dd, h, mi, sec)))
}

// --- building packages -------------------------------------------------------

/// One zip entry.
struct Part {
    name: String,
    data: Vec<u8>,
    deflate: bool,
    /// A declared inflated size other than the real one.
    declared: Option<u32>,
    encrypted: bool,
}

fn part(name: &str, data: impl Into<Vec<u8>>) -> Part {
    Part {
        name: name.to_owned(),
        data: data.into(),
        deflate: false,
        declared: None,
        encrypted: false,
    }
}

fn le16(out: &mut Vec<u8>, values: &[u16]) {
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

fn le32(out: &mut Vec<u8>, values: &[u32]) {
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

/// A zip archive of `parts`.
fn zip(parts: &[Part]) -> Vec<u8> {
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
        let name = p.name.as_bytes();
        let name_len = u16::try_from(name.len()).unwrap();
        le32(&mut out, &[0x0403_4b50]);
        le16(&mut out, &[20, flags, method, 0, 0]);
        le32(&mut out, &[crc.sum(), compressed, inflated]);
        le16(&mut out, &[name_len, 0]);
        out.extend_from_slice(name);
        out.extend_from_slice(&body);
        le32(&mut central, &[0x0201_4b50]);
        le16(&mut central, &[20, 20, flags, method, 0, 0]);
        le32(&mut central, &[crc.sum(), compressed, inflated]);
        le16(&mut central, &[name_len, 0, 0, 0, 0]);
        le32(&mut central, &[0, offset]);
        central.extend_from_slice(name);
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

const MAIN_NS: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const REL_NS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const DOC_REL: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";

/// The parts of a workbook with `sheets` (name, `sheetData` rows) and
/// `strings` shared. Style 1 is a date, style 2 a date-time.
fn workbook_parts(sheets: &[(&str, &str)], strings: &[&str]) -> Vec<Part> {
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

fn xlsx(sheets: &[(&str, &str)], strings: &[&str]) -> Vec<u8> {
    zip(&workbook_parts(sheets, strings))
}

/// Row `r` (1-based) of `cells`.
fn row(r: u32, cells: &[String]) -> String {
    format!(r#"<row r="{r}">{}</row>"#, cells.concat())
}

fn num(at: &str, v: &str) -> String {
    format!(r#"<c r="{at}"><v>{v}</v></c>"#)
}

fn shared(at: &str, i: usize) -> String {
    format!(r#"<c r="{at}" t="s"><v>{i}</v></c>"#)
}

fn inline(at: &str, t: &str) -> String {
    format!(r#"<c r="{at}" t="inlineStr"><is><t>{t}</t></is></c>"#)
}

fn boolean(at: &str, b: bool) -> String {
    format!(r#"<c r="{at}" t="b"><v>{}</v></c>"#, u8::from(b))
}

fn error(at: &str, e: &str) -> String {
    format!(r#"<c r="{at}" t="e"><v>{e}</v></c>"#)
}

fn styled(at: &str, style: u8, v: &str) -> String {
    format!(r#"<c r="{at}" s="{style}"><v>{v}</v></c>"#)
}

// --- reading -------------------------------------------------------------------

fn people_rows() -> Vec<Vec<Option<String>>> {
    vec![
        vec![
            s("1"),
            s("ada"),
            s("1.5"),
            d(2024, 1, 2),
            t(2024, 1, 2, 3, 4, 5),
            s("true"),
            s("007"),
        ],
        vec![
            s("2"),
            None,
            s("2.25"),
            d(1999, 12, 31),
            t(1999, 12, 31, 23, 59, 59),
            s("false"),
            s("042"),
        ],
        vec![s("3"), s("grace"), None, None, None, None, None],
        vec![
            s("4"),
            s("lin"),
            s("-7"),
            d(1900, 3, 1),
            t(2000, 2, 29, 12, 0, 0),
            s("true"),
            s("x1"),
        ],
    ]
}

#[test]
fn reads_a_header_row_with_inferred_types() {
    let env = Env::new();
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        let (schema, got) = env.read(&file, &options(&[("headerRows", "1")]));
        assert_eq!(
            names(&schema),
            ["id", "name", "amount", "day", "at", "ok", "code"],
            "{name}"
        );
        assert_eq!(
            types(&schema),
            [
                DataType::Int32,
                DataType::Utf8View,
                DataType::Float64,
                DataType::Date32,
                NTZ,
                DataType::Boolean,
                // Numbers stored as text stay text.
                DataType::Utf8View,
            ],
            "{name}"
        );
        assert_eq!(got, people_rows(), "{name}");
    }
}

#[test]
fn without_a_header_columns_are_numbered_from_one() {
    let env = Env::new();
    let file = env.fixture("people.xlsx");
    let (schema, got) = env.read(&file, &options(&[]));
    assert_eq!(
        names(&schema),
        ["_c1", "_c2", "_c3", "_c4", "_c5", "_c6", "_c7"]
    );
    // The header's text makes every column a string.
    assert!(types(&schema).iter().all(|t| *t == DataType::Utf8View));
    assert_eq!(got.len(), 5);
    assert_eq!(got[0][0], s("id"));
    assert_eq!(got[1][0], s("1"));
    assert_eq!(got[1][2], s("1.5"));
    assert_eq!(got[1][3], s("2024-01-02"));
    assert_eq!(got[1][4], s("2024-01-02 03:04:05"));
}

#[test]
fn a_named_sheet_with_two_header_rows_and_a_range() {
    let env = Env::new();
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        for o in [
            options(&[("dataAddress", "Totals!B3:D6"), ("headerRows", "2")]),
            options(&[("dataAddress", "Totals"), ("headerRows", "2")]),
            options(&[("dataAddress", "'Totals'"), ("headerRows", "2")]),
            options(&[("sheetIndex", "1"), ("headerRows", "2")]),
        ] {
            let (schema, got) = env.read(&file, &o);
            assert_eq!(
                names(&schema),
                ["Q1_sales", "Q1_cost", "Q2_sales"],
                "{name}"
            );
            assert_eq!(types(&schema), vec![DataType::Int32; 3], "{name}");
            assert_eq!(
                got,
                [[s("10"), s("4"), s("12")], [s("20"), s("8"), s("24")]],
                "{name}"
            );
        }
        // One header row: `Q1` repeats, so each gets its column number.
        let (schema, got) = env.read(
            &file,
            &options(&[("dataAddress", "Totals!B3:D6"), ("headerRows", "1")]),
        );
        assert_eq!(names(&schema), ["Q11", "Q12", "Q2"], "{name}");
        assert_eq!(types(&schema), vec![DataType::Utf8View; 3], "{name}");
        assert_eq!(got.len(), 3, "{name}");
    }
}

#[test]
fn a_range_of_the_first_sheet() {
    let env = Env::new();
    let file = env.fixture("people.xls");
    let (schema, got) = env.read(
        &file,
        &options(&[("dataAddress", "B1:C3"), ("headerRows", "1")]),
    );
    assert_eq!(names(&schema), ["name", "amount"]);
    assert_eq!(got, [[s("ada"), s("1.5")], [None, s("2.25")]]);
    // A range past the used cells keeps its columns; its rows end at the
    // last value in it.
    let (schema, got) = env.read(&file, &options(&[("dataAddress", "People!F4:J9")]));
    assert_eq!(names(&schema), ["_c1", "_c2", "_c3", "_c4", "_c5"]);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0], [None, None, None, None, None]);
    assert_eq!(got[1], [s("true"), s("x1"), None, None, None]);
}

#[test]
fn a_given_schema_converts_by_position() {
    let env = Env::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Decimal128(10, 2), true),
        Field::new("day", DataType::Utf8View, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("ok", DataType::Utf8View, true),
        Field::new("code", DataType::Int32, true),
        // Past the sheet's columns: NULL.
        Field::new("extra", DataType::Float64, true),
    ]));
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        let got = rows(
            &env.scan(
                &file,
                &ScanRequest::all(Arc::clone(&schema)),
                &options(&[("headerRows", "1"), ("timeZone", "UTC")]),
            )
            .unwrap(),
        );
        assert_eq!(
            got[0],
            [
                s("1"),
                s("ada"),
                s("u150"),
                s("2024-01-02"),
                t(2024, 1, 2, 3, 4, 5),
                s("true"),
                // A number stored as text reads into a number column.
                s("7"),
                None,
            ],
            "{name}"
        );
        assert_eq!(got[1][6], s("42"), "{name}");
        assert_eq!(got[3][2], s("u-700"), "{name}");
        // Text that is no number reads NULL.
        assert_eq!(got[3][6], None, "{name}");
    }
}

#[test]
fn a_schema_narrower_than_the_sheet_reads_its_columns() {
    let env = Env::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8View, true),
    ]));
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        let got = rows(
            &env.scan(
                &file,
                &ScanRequest::all(Arc::clone(&schema)),
                &options(&[("headerRows", "1")]),
            )
            .unwrap(),
        );
        assert_eq!(got.len(), 4, "{name}");
        assert_eq!(got[0], [s("1"), s("ada")], "{name}");
    }
}

#[test]
fn projections_and_counts() {
    let env = Env::new();
    let file = env.fixture("people.xlsx");
    let o = options(&[("headerRows", "1")]);
    let schema = env.infer(std::slice::from_ref(&file), &o).unwrap();
    let req = ScanRequest::new(
        Arc::clone(&schema),
        vec![ColumnPath::new("code"), ColumnPath::new("id")],
    );
    let got = rows(&env.scan(&file, &req, &o).unwrap());
    assert_eq!(got[0], [s("007"), s("1")]);
    let count = env
        .scan(&file, &ScanRequest::new(schema, Vec::new()), &o)
        .unwrap();
    assert_eq!(count.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
}

#[test]
fn list_sheets() {
    let env = Env::new();
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        let (schema, got) = env.read(&file, &options(&[("operation", "listSheets")]));
        assert_eq!(names(&schema), ["sheetIndex", "sheetName"]);
        assert_eq!(
            got,
            [[s("0"), s("People")], [s("1"), s("Totals")]],
            "{name}"
        );
    }
}

#[test]
fn missing_sheets() {
    let env = Env::new();
    let file = env.fixture("people.xlsx");
    for o in [
        options(&[("dataAddress", "Nope")]),
        options(&[("sheetIndex", "7")]),
    ] {
        let e = env.infer(std::slice::from_ref(&file), &o).unwrap_err();
        assert!(e.to_string().contains("no such sheet"), "{e}");
        let user = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8View, true)]));
        let e = env.scan(&file, &ScanRequest::all(user), &o).unwrap_err();
        assert!(e.to_string().contains("no such sheet"), "{e}");
    }
    let o = options(&[
        ("dataAddress", "Nope!A1:B2"),
        ("ignoreMissingSheet", "true"),
    ]);
    let schema = env.infer(std::slice::from_ref(&file), &o).unwrap();
    assert!(schema.fields().is_empty());
    let user = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8View, true)]));
    let got = env.scan(&file, &ScanRequest::all(user), &o).unwrap();
    assert_eq!(got.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[test]
fn inference_widens_across_files() {
    let env = Env::new();
    let a = env.put(
        "a.xlsx",
        xlsx(
            &[(
                "S",
                &[
                    row(1, &[shared("A1", 0), shared("B1", 1)]),
                    row(2, &[num("A2", "1"), num("B2", "3")]),
                ]
                .concat(),
            )],
            &["n", "m"],
        ),
    );
    let b = env.put(
        "b.xlsx",
        xlsx(
            &[(
                "S",
                &[
                    row(1, &[shared("A1", 0), shared("B1", 1), shared("C1", 2)]),
                    row(2, &[num("A2", "1.5"), shared("B2", 3), num("C2", "1")]),
                ]
                .concat(),
            )],
            &["n", "m", "k", "text"],
        ),
    );
    let schema = env
        .infer(&[a, b], &options(&[("headerRows", "1")]))
        .unwrap();
    assert_eq!(names(&schema), ["n", "m", "k"]);
    assert_eq!(
        types(&schema),
        [DataType::Float64, DataType::Utf8View, DataType::Int32]
    );
}

#[test]
fn cell_kinds_of_a_built_package() {
    let env = Env::new();
    let sheet = [
        row(
            1,
            &[
                shared("A1", 0),
                inline("B1", "b"),
                shared("C1", 0),
                inline("D1", "d"),
            ],
        ),
        row(
            2,
            &[
                num("A2", "1"),
                error("B2", "#DIV/0!"),
                styled("C2", 1, "45293"),
                boolean("D2", true),
            ],
        ),
        // Row 3 is empty: a row of NULLs.
        row(
            4,
            &[
                num("A4", "3000000000"),
                inline("B4", "x"),
                styled("C4", 2, "45293.5"),
                boolean("D4", false),
            ],
        ),
    ]
    .concat();
    let file = env.put("kinds.xlsx", xlsx(&[("Kinds", &sheet)], &["a"]));
    let (schema, got) = env.read(&file, &options(&[("headerRows", "1")]));
    // `a` twice: numbered.
    assert_eq!(names(&schema), ["a1", "b", "a3", "d"]);
    assert_eq!(
        types(&schema),
        [DataType::Int64, DataType::Utf8View, NTZ, DataType::Boolean]
    );
    assert_eq!(
        got,
        [
            vec![s("1"), None, t(2024, 1, 2, 0, 0, 0), s("true")],
            vec![None, None, None, None],
            vec![s("3000000000"), s("x"), t(2024, 1, 2, 12, 0, 0), s("false")],
        ]
    );
    // As dates; a plain number is a serial date.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Date32, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("c", DataType::Date32, true),
        Field::new("d", DataType::Int32, true),
    ]));
    let got = rows(
        &env.scan(
            &file,
            &ScanRequest::all(schema),
            &options(&[("headerRows", "1")]),
        )
        .unwrap(),
    );
    assert_eq!(got[0][0], d(1900, 1, 1));
    assert_eq!(got[0][2], d(2024, 1, 2));
    assert_eq!(got[2][2], d(2024, 1, 2));
    // Booleans and errors convert to neither numbers nor booleans.
    assert_eq!(got[0][3], None);
    assert_eq!(got[0][1], None);
}

#[test]
fn text_dates_follow_the_patterns() {
    let env = Env::new();
    let sheet = [
        row(
            1,
            &[inline("A1", "02/01/2024"), inline("B1", "2024-01-02 03:04")],
        ),
        row(2, &[inline("A2", "2024-01-02"), inline("B2", "nope")]),
    ]
    .concat();
    let file = env.put("dates.xlsx", xlsx(&[("D", &sheet)], &[]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Date32, true),
        Field::new("b", NTZ, true),
    ]));
    let got = rows(
        &env.scan(
            &file,
            &ScanRequest::all(Arc::clone(&schema)),
            &options(&[
                ("dateFormat", "dd/MM/yyyy"),
                ("timestampNTZFormat", "yyyy-MM-dd HH:mm"),
            ]),
        )
        .unwrap(),
    );
    assert_eq!(got[0], [d(2024, 1, 2), t(2024, 1, 2, 3, 4, 0)]);
    assert_eq!(got[1], [None, None]);
}

#[test]
fn a_sparse_sheet_reads_without_a_dense_grid() {
    let env = Env::new();
    let sheet = [
        row(1, &[num("A1", "1"), num("B1", "2")]),
        row(1_048_576, &[num("XFD1048576", "9")]),
    ]
    .concat();
    let bytes = xlsx(&[("Wide", &sheet)], &[]);
    // A dense range would hold 2^34 cells; the reader holds three.
    let o = ExcelOptions::new(&options(&[])).unwrap();
    let p = Prepared::of(&bytes).unwrap();
    let Outcome::Sheet(grid) = read_sheet(&bytes, &p, &o, p.first_budget()).unwrap() else {
        panic!("not read")
    };
    assert_eq!(grid.cells.len(), 3);
    assert!(grid.bytes < 4096, "{}", grid.bytes);
    let file = env.put("wide.xlsx", bytes);
    let (_, got) = env.read(&file, &options(&[("dataAddress", "A1:B4")]));
    assert_eq!(got, [[s("1"), s("2")]]);
}

#[test]
fn the_cell_limit_fails_the_read() {
    let env = Env::new();
    for name in ["people.xlsx", "people.xls"] {
        let file = env.fixture(name);
        let e = env
            .infer(
                std::slice::from_ref(&file),
                &options(&[("krishiv.excel.maxCells", "5")]),
            )
            .unwrap_err();
        assert!(
            e.to_string().contains("krishiv.excel.maxCells"),
            "{name}: {e}"
        );
        // A range under the limit reads (an .xls counts all its sheets).
        let (_, got) = env.read(
            &file,
            &options(&[
                ("krishiv.excel.maxCells", "60"),
                ("dataAddress", "Totals!B3:D6"),
            ]),
        );
        assert_eq!(got.len(), 4, "{name}");
    }
}

#[test]
fn reads_retry_with_more_memory() {
    for name in ["people.xlsx", "people.xls"] {
        let bytes = fixture_bytes(name);
        let o = ExcelOptions::new(&options(&[])).unwrap();
        let p = Prepared::of(&bytes).unwrap();
        let Outcome::NeedMemory(need) = read_sheet(&bytes, &p, &o, 10).unwrap() else {
            panic!("{name} read within 10 bytes")
        };
        assert_eq!(need, p.first_budget(), "{name}");
        assert!(
            matches!(read_sheet(&bytes, &p, &o, need).unwrap(), Outcome::Sheet(_)),
            "{name}"
        );
    }
}

#[test]
fn a_small_memory_limit_fails_the_scan() {
    let env = Env::new();
    let file = env.fixture("people.xlsx");
    let o = options(&[("headerRows", "1")]);
    let schema = env.infer(std::slice::from_ref(&file), &o).unwrap();
    let e = env
        .scan_limited(&file, &ScanRequest::all(schema), &o, Some(64 << 10))
        .unwrap_err();
    assert!(e.to_string().to_lowercase().contains("memory"), "{e}");
}

#[test]
fn corrupt_files_fail_with_an_error() {
    let env = Env::new();
    let xlsx_bytes = fixture_bytes("people.xlsx");
    let xls_bytes = fixture_bytes("people.xls");
    let mut flipped = xlsx_bytes.clone();
    for b in &mut flipped[200..1200] {
        *b ^= 0x5a;
    }
    let mut flipped_xls = xls_bytes.clone();
    for b in &mut flipped_xls[600..2000] {
        *b ^= 0x5a;
    }
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("text.xlsx", b"id,name\n1,a\n".to_vec()),
        ("empty.xlsx", Vec::new()),
        ("half.xlsx", xlsx_bytes[..xlsx_bytes.len() / 2].to_vec()),
        ("flipped.xlsx", flipped),
        ("half.xls", xls_bytes[..xls_bytes.len() / 2].to_vec()),
        ("tail.xls", xls_bytes[..520].to_vec()),
        ("flipped.xls", flipped_xls),
        ("no-workbook.xlsx", zip(&[part("a.txt", "x")])),
    ];
    let user = Arc::new(Schema::new(vec![Field::new("a", DataType::Utf8View, true)]));
    for (name, bytes) in cases {
        let file = env.put(name, bytes);
        let e = env
            .infer(std::slice::from_ref(&file), &options(&[]))
            .unwrap_err();
        assert!(e.to_string().contains(name), "{name}: {e}");
        let e = env
            .scan(&file, &ScanRequest::all(Arc::clone(&user)), &options(&[]))
            .unwrap_err();
        assert!(e.to_string().contains(name), "{name}: {e}");
    }
}

#[test]
fn a_part_larger_than_declared_is_refused() {
    let env = Env::new();
    let mut parts = workbook_parts(&[("S", &row(1, &[shared("A1", 0)]))], &["a"]);
    // The shared strings inflate to 10 MiB but declare 100 bytes.
    let big = format!(
        r#"<sst xmlns="{MAIN_NS}"><si><t>{}</t></si></sst>"#,
        "a".repeat(10 << 20)
    );
    let sst = parts
        .iter_mut()
        .find(|p| p.name == "xl/sharedStrings.xml")
        .unwrap();
    sst.data = big.into_bytes();
    sst.deflate = true;
    sst.declared = Some(100);
    let bytes = zip(&parts);
    assert!(bytes.len() < 64 << 10);
    let Err(FormatError::CorruptFooter(why)) = super::zip_guard::check(&bytes) else {
        panic!("the guard let the part through")
    };
    assert!(
        why.contains("sharedStrings.xml inflates past the 100 bytes"),
        "{why}"
    );
    let file = env.put("bomb.xlsx", bytes);
    let e = env
        .infer(std::slice::from_ref(&file), &options(&[]))
        .unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
        "{e}"
    );
    assert!(e.to_string().contains("bomb.xlsx"), "{e}");
    // Declared honestly, deflated parts read.
    let mut parts = workbook_parts(&[("S", &row(1, &[shared("A1", 0)]))], &["a"]);
    for p in &mut parts {
        p.deflate = true;
    }
    let file = env.put("honest.xlsx", zip(&parts));
    let (_, got) = env.read(&file, &options(&[]));
    assert_eq!(got, [[s("a")]]);
}

#[test]
fn encrypted_parts_are_unsupported() {
    let env = Env::new();
    let mut parts = workbook_parts(&[("S", &row(1, &[num("A1", "1")]))], &[]);
    parts[0].encrypted = true;
    let file = env.put("locked.xlsx", zip(&parts));
    let e = env
        .infer(std::slice::from_ref(&file), &options(&[]))
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
    assert!(e.to_string().contains("password"), "{e}");
}

#[test]
fn option_errors() {
    for (kv, needle) in [
        (vec![("dataAddress", "Sheet1!A1")], "dataAddress"),
        (
            vec![("dataAddress", "S!A1:B2"), ("sheetIndex", "1")],
            "sheetIndex",
        ),
        (vec![("includePhoneticRuns", "true")], "includePhoneticRuns"),
        (vec![("headerRows", "-1")], "headerRows"),
        (vec![("operation", "writeSheet")], "operation"),
        (vec![("krishiv.excel.maxCells", "0")], "maxCells"),
    ] {
        let e = option_error(&kv);
        assert!(e.to_string().contains(needle), "{kv:?}: {e}");
    }
}

#[test]
fn writing_is_unsupported() {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    let e = ExcelFormat
        .check_write(&schema, &options(&[]))
        .unwrap_err()
        .into_error("t");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    let env = Env::new();
    let Err(e) = env
        .rt
        .block_on(ExcelFormat.writer(&env.io, schema, &options(&[])))
    else {
        panic!("an Excel writer")
    };
    assert_eq!(
        e.into_error("t").error_class().name(),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(ExcelFormat.file_suffix(&options(&[])), ".xlsx");
}

#[test]
fn unsupported_column_types_are_refused() {
    let env = Env::new();
    let file = env.fixture("people.xlsx");
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Binary, true)]));
    let e = env
        .scan(&file, &ScanRequest::all(schema), &options(&[]))
        .unwrap_err();
    assert!(e.to_string().to_lowercase().contains("binary"), "{e}");
}
