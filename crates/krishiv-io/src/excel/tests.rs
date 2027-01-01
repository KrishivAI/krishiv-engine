// SPDX-License-Identifier: Apache-2.0
//! The Excel format's tests: workbooks written by xlwt (`.xls`) and openpyxl
//! (`.xlsx`) under `tests/fixtures/excel/` (`gen_excel_fixtures.py`), and
//! small packages built here for the edge cases: error cells, inline and
//! shared strings, empty rows, sparse sheets, crafted and corrupt files.
//!
//! No Spark oracle applies: `spark.read.excel` is a Databricks Runtime API,
//! not Apache Spark's; the option names and forms follow its documentation.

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

mod bounds;
mod build;

use build::*;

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

    /// Scans as the engine does: the units' memory is a [`crate::ScanGate`]
    /// share, and the context reserves from the query's pool. Returns the
    /// pool's peak too.
    fn scan_gated(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        o: &FormatOptions,
        limit: Option<usize>,
    ) -> (Result<Vec<RecordBatch>, KrishivError>, usize) {
        let config = krishiv_memory::MemoryConfig {
            limit,
            ..krishiv_memory::MemoryConfig::default()
        };
        let pool: Arc<dyn krishiv_memory::MemoryPool> = krishiv_memory::TreePool::new(&config);
        let io = self.io.clone().with_memory(Arc::clone(&pool));
        let got = self.rt.block_on(async {
            let gate = Arc::new(crate::ScanGate::new(&pool, 64 << 20));
            let id = pool.register("scan", None);
            let mut s = ScanStream::open(
                &io,
                &ExcelFormat,
                file.clone(),
                ByteRange::whole(file.size),
                req,
                o,
                krishiv_memory::Reservation::new(Arc::clone(&pool), id),
                ScanOptions::default(),
            )
            .await?
            .with_gate(gate);
            let mut out = Vec::new();
            while let Some(b) = s.next_batch().await? {
                out.push(b);
            }
            Ok(out)
        });
        assert_eq!(pool.reserved(), 0, "everything is released");
        (got, pool.peak_reserved())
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

/// Without a gate: the failure is the stream's own reservation
/// (`ScanStream::gather` grows `mem` for a step without ranges), so this says
/// nothing about the engine's scans. `bounds.rs` has the same with a gate.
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

// --- writing -------------------------------------------------------------------

impl Env {
    /// Writes `batch` as one workbook and stores it as `name`.
    fn write(&self, name: &str, batch: &RecordBatch, o: &FormatOptions) -> FileRef {
        let mut encoder = self
            .rt
            .block_on(ExcelFormat.writer(&self.io, batch.schema(), o))
            .map_err(|e| e.into_error("test"))
            .unwrap();
        encoder.write(batch).unwrap();
        assert!(encoder.take_bytes().is_none(), "one piece, at the end");
        let written = encoder.finish().unwrap();
        self.put(name, written.tail.to_vec())
    }
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

#[test]
fn every_written_type_reads_back() {
    use arrow_array::{
        BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Array, Int64Array, StringViewArray, TimestampMicrosecondArray,
    };
    let day32 = |y, m, d| i32::try_from(day(y, m, d)).unwrap();
    let decimals = |v: Vec<Option<i128>>, p, s| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(v)
                .with_precision_and_scale(p, s)
                .unwrap(),
        )
    };
    let noon = micros(2024, 3, 1, 12, 30, 15);
    let times = vec![Some(noon), Some(1), None];
    let wrote = batch(vec![
        (
            "b",
            Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef,
        ),
        (
            "i8",
            Arc::new(Int8Array::from(vec![Some(1), Some(i8::MIN), None])),
        ),
        (
            "i16",
            Arc::new(Int16Array::from(vec![Some(2), Some(i16::MAX), None])),
        ),
        (
            "i32",
            Arc::new(Int32Array::from(vec![Some(3), Some(i32::MIN), None])),
        ),
        (
            "i64",
            Arc::new(Int64Array::from(vec![Some(4), Some(i64::MAX), None])),
        ),
        (
            "f32",
            Arc::new(Float32Array::from(vec![Some(0.1), Some(f32::NAN), None])),
        ),
        (
            "f64",
            Arc::new(Float64Array::from(vec![
                Some(-2.5),
                Some(f64::NEG_INFINITY),
                None,
            ])),
        ),
        ("dec", decimals(vec![Some(150), Some(-1), None], 10, 2)),
        (
            "wide",
            decimals(vec![Some(7), Some(12_345_678_901_234_567_890), None], 20, 0),
        ),
        (
            "s",
            Arc::new(StringViewArray::from(vec![
                Some("a <&> \" b\nc"),
                Some("=1+1"),
                Some(""),
            ])),
        ),
        (
            "d",
            Arc::new(Date32Array::from(vec![
                Some(day32(2024, 3, 1)),
                Some(day32(1800, 1, 1)),
                None,
            ])),
        ),
        (
            "ntz",
            Arc::new(TimestampMicrosecondArray::from(times.clone())),
        ),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")),
        ),
    ]);
    let o = options(&[("headerRows", "1"), ("timeZone", "Asia/Kolkata")]);
    let env = Env::new();
    let file = env.write("types.xlsx", &wrote, &o);
    let got = env
        .scan(&file, &ScanRequest::all(wrote.schema()), &o)
        .unwrap();
    let got = arrow_select::concat::concat_batches(&wrote.schema(), &got).unwrap();
    // The empty string has no cell, so it reads back as null.
    let mut columns = wrote.columns().to_vec();
    columns[9] = Arc::new(StringViewArray::from(vec![
        Some("a <&> \" b\nc"),
        Some("=1+1"),
        None,
    ]));
    for ((field, want), got) in wrote
        .schema()
        .fields()
        .iter()
        .zip(&columns)
        .zip(got.columns())
    {
        assert_eq!(got.to_data(), want.to_data(), "{}", field.name());
    }
}

#[test]
fn a_write_names_its_sheet() {
    let wrote = batch(vec![(
        "n",
        Arc::new(arrow_array::Int32Array::from(vec![1, 2])) as ArrayRef,
    )]);
    let env = Env::new();
    let file = env.write(
        "named.xlsx",
        &wrote,
        &options(&[("dataAddress", "people"), ("headerRows", "1")]),
    );
    let (schema, got) = env.read(
        &file,
        &options(&[("dataAddress", "people"), ("headerRows", "1")]),
    );
    assert_eq!(names(&schema), ["n"]);
    assert_eq!(got, [[s("1")], [s("2")]]);
    let (_, sheets) = env.read(&file, &options(&[("operation", "listSheets")]));
    assert_eq!(sheets, [[s("0"), s("people")]]);
}

#[test]
fn a_write_refuses_what_only_a_read_takes() {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    for (key, value) in [
        ("dataAddress", "A1:B2"),
        ("dataAddress", "a[b"),
        ("sheetIndex", "0"),
        ("headerRows", "2"),
        ("operation", "listSheets"),
    ] {
        let e = ExcelFormat
            .check_write(&schema, &options(&[(key, value)]))
            .unwrap_err()
            .into_error("t");
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
            "{key}={value}"
        );
        for (name, expected) in [("option", key), ("value", value)] {
            assert!(
                e.message_parameters()
                    .iter()
                    .any(|(n, v)| *n == name && v.contains(expected)),
                "{key}={value}: {e}"
            );
        }
    }
    let binary = Arc::new(Schema::new(vec![Field::new("a", DataType::Binary, true)]));
    let e = ExcelFormat
        .check_write(&binary, &options(&[]))
        .unwrap_err()
        .into_error("t");
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"
    );
    assert_eq!(ExcelFormat.file_suffix(&options(&[])), ".xlsx");
}

#[test]
fn a_write_refuses_a_negative_decimal_scale() {
    for amount in [DataType::Decimal64(10, -2), DataType::Decimal128(10, -2)] {
        let schema = Arc::new(Schema::new(vec![Field::new("amount", amount, true)]));
        let e = ExcelFormat.check_write(&schema, &options(&[])).unwrap_err();
        assert!(e.to_string().contains("amount"), "{e}");
    }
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

#[test]
fn a_write_refuses_nulls_that_a_read_would_lose() {
    use arrow_array::Int32Array;
    let env = Env::new();
    let finishes = |a: [Option<i32>; 2], b: [Option<i32>; 2], header: &str| {
        let rows = batch(vec![
            ("a", Arc::new(Int32Array::from(a.to_vec())) as ArrayRef),
            ("b", Arc::new(Int32Array::from(b.to_vec()))),
        ]);
        let o = options(&[("headerRows", header)]);
        let mut encoder = env
            .rt
            .block_on(ExcelFormat.writer(&env.io, rows.schema(), &o))
            .map_err(|e| e.into_error("test"))
            .unwrap();
        encoder.write(&rows).unwrap();
        encoder
            .finish()
            .map(drop)
            .map_err(|e| e.into_error("test").error_class().name().to_owned())
    };
    let refused = Err("KRISHIV_UNSUPPORTED_FEATURE".to_owned());
    // The last row is all NULL, with a header or without.
    for header in ["0", "1"] {
        assert_eq!(finishes([Some(1), None], [Some(2), None], header), refused);
    }
    // The first row, or the first column, is all NULL.
    assert_eq!(finishes([None, Some(1)], [None, Some(2)], "0"), refused);
    assert_eq!(finishes([None, None], [Some(1), Some(2)], "0"), refused);
    // A header keeps both, and so does a value elsewhere in the row or column.
    assert_eq!(finishes([None, None], [Some(1), Some(2)], "1"), Ok(()));
    assert_eq!(finishes([None, Some(1)], [Some(2), None], "0"), Ok(()));
    // A header cell of an empty name holds nothing, so its column needs a value.
    let named = |names: [&str; 2], a: [Option<i32>; 2]| {
        let rows = batch(vec![
            (names[0], Arc::new(Int32Array::from(a.to_vec())) as ArrayRef),
            (names[1], Arc::new(Int32Array::from(vec![1, 2]))),
        ]);
        let o = options(&[("headerRows", "1")]);
        let mut encoder = env
            .rt
            .block_on(ExcelFormat.writer(&env.io, rows.schema(), &o))
            .map_err(|e| e.into_error("test"))
            .unwrap();
        encoder.write(&rows).unwrap();
        encoder
            .finish()
            .map(drop)
            .map_err(|e| e.into_error("test").error_class().name().to_owned())
    };
    assert_eq!(named(["", "b"], [None, None]), refused);
    assert_eq!(named(["b", ""], [None, None]), Ok(()));
    assert_eq!(named(["", "b"], [None, Some(1)]), Ok(()));
}
