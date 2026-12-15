// SPDX-License-Identifier: Apache-2.0
//! The Excel reader reserves what it holds: for workbooks that become far
//! larger in memory than on disk, the heap's peak stays within the pool's.
//! One test, since the counters cover the whole process.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::alloc::System;
use std::sync::Arc;

use krishiv_alloc::heap::{self, Counting};
use krishiv_io::{ExcelFormat, FileFormat, FileRef, IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::memory::InMemory;
use object_store::path::Path;

#[path = "../src/excel/tests/build.rs"]
#[expect(dead_code, reason = "builders only the unit tests use")]
mod build;
use build::*;

/// A `MulRk` record of `n` whole numbers from column 0.
fn mul_rk(row: u16, n: u16) -> Vec<u8> {
    let mut d = Vec::new();
    le16(&mut d, &[row, 0]);
    for i in 0..n {
        le16(&mut d, &[0]);
        le32(&mut d, &[(u32::from(i) << 2) | 2]);
    }
    le16(&mut d, &[n - 1]);
    record(0x00BD, &d)
}

#[global_allocator]
static HEAP: Counting<System> = Counting(System);

/// `template` with its parts deflated after `change`.
fn package(rows: &str, strings: &[&str], change: impl Fn(&mut Part)) -> Vec<u8> {
    let mut parts = workbook_parts(&[("S", rows)], strings);
    for p in &mut parts {
        change(p);
        p.deflate = true;
    }
    zip(&parts)
}

/// `head`, `n` copies of `one`, `tail`.
fn repeated(head: &str, one: &str, n: usize, tail: &str) -> Vec<u8> {
    format!("{head}{}{tail}", one.repeat(n)).into_bytes()
}

fn files() -> Vec<(&'static str, Vec<u8>)> {
    let one = row(1, &[num("A1", "1")]);
    let unchanged = |_: &mut Part| {};
    let long = "x".repeat(8000);
    let cells =
        |n: u16, per_row: u16| -> Vec<u8> { (0..n).flat_map(|r| mul_rk(r, per_row)).collect() };
    let labels = |n: u16| -> Vec<u8> { (0..n).flat_map(|r| label_sst(r, 0, 0)).collect() };
    let same_cell = label_sst(0, 0, 0).repeat(20_000);
    vec![
        (
            "plain cells",
            package(
                &(1..40_000)
                    .map(|r| row(r, &[num(&format!("A{r}"), "1"), num(&format!("B{r}"), "2")]))
                    .collect::<String>(),
                &[],
                unchanged,
            ),
        ),
        (
            "empty shared strings",
            package(&one, &[], |p| {
                if p.name.ends_with("sharedStrings.xml") {
                    p.data = repeated(
                        &format!(r#"<sst xmlns="{MAIN_NS}">"#),
                        "<si/>",
                        400_000,
                        "</sst>",
                    );
                }
            }),
        ),
        (
            "styles",
            package(&one, &[], |p| {
                if p.name.ends_with("styles.xml") {
                    p.data = repeated(
                        &format!(
                            r#"<styleSheet xmlns="{MAIN_NS}"><fonts><font><name val="{}"/></font></fonts><cellXfs>"#,
                            "f".repeat(500)
                        ),
                        r#"<xf fontId="0"/>"#,
                        30_000,
                        "</cellXfs></styleSheet>",
                    );
                }
            }),
        ),
        (
            "one long cell",
            package(
                &row(1, &[inline("A1", &"y".repeat(8 << 20))]),
                &[],
                unchanged,
            ),
        ),
        (
            "one cell in runs",
            package(
                &format!(
                    r#"<row r="1"><c r="A1" t="inlineStr"><is>{}</is></c></row>"#,
                    "<r><t>abcdefghijklmnop</t></r>".repeat(300_000)
                ),
                &[],
                unchanged,
            ),
        ),
        ("MulRk .xls", xls(&sst(&[]), &[cells(8000, 250)])),
        ("repeated text .xls", xls(&sst(&[&long]), &[labels(8000)])),
        (
            "one cell over and over .xls",
            xls(&sst(&[&long]), &[same_cell]),
        ),
        (
            "empty strings .xls",
            xls(&sst(&vec![""; 1_000_000]), &[labels(1)]),
        ),
        (
            "three sheets .xls",
            xls(
                &sst(&[&long]),
                &[cells(2000, 200), labels(3000), cells(2000, 200)],
            ),
        ),
    ]
}

#[test]
#[expect(clippy::print_stdout, reason = "the measured sizes")]
fn the_heap_stays_within_the_reservation() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let store = Arc::new(InMemory::new());
    let id = StoreId::new("memory://excel");
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(
        id.clone(),
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
    );
    let options = ExcelFormat
        .options()
        .parse(
            &std::collections::BTreeMap::new(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0;
    let mut wrong = Vec::new();
    for (name, bytes) in files() {
        let size = bytes.len();
        let file = rt.block_on(async {
            let path = Path::from("f");
            object_store::ObjectStoreExt::put(store.as_ref(), &path, bytes.into())
                .await
                .unwrap();
            let meta = object_store::ObjectStoreExt::head(store.as_ref(), &path)
                .await
                .unwrap();
            FileRef::from_meta(id.clone(), &meta)
        });
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        let io = sched.context().with_memory(Arc::clone(&pool));
        let base = heap::live();
        heap::reset_peak();
        let schema = rt
            .block_on(ExcelFormat.infer_schema(&io, std::slice::from_ref(&file), &options))
            .map_err(|e| format!("{name}: {}", e.into_error("f")))
            .unwrap();
        let held = heap::peak().saturating_sub(base);
        let reserved = pool.peak_reserved();
        assert!(!schema.fields().is_empty(), "{name}");
        println!("{name}: file {size}, heap {held}, reserved {reserved}");
        // The runtime and the store take a little that is no reader's.
        if held > reserved + (1 << 20) {
            wrong.push(format!("{name}: {held} held, {reserved} reserved"));
        }
        // And the estimate is no excuse to refuse: within eight times.
        if reserved > 8 * held + (8 << 20) {
            wrong.push(format!("{name}: {reserved} reserved for {held}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
