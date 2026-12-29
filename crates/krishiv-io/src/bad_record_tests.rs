// SPDX-License-Identifier: Apache-2.0
//! `onBadRecord` over the text formats: what each value returns, what it
//! counts, and what is refused. Avro's cases are in `avro/tests/part2.rs`.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_types::bad_record::BadRecord;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::csv::CsvFormat;
use crate::format::{FileFormat, ScanUnitMetrics};
use crate::io::{ByteRange, FileRef, IoConfig, IoScheduler, StoreId};
use crate::json::JsonFormat;
use crate::options::FormatOptions;
use crate::request::ScanRequest;
use crate::scan::{ScanOptions, ScanStream};
use crate::xml_format::XmlFormat;

type Pairs<'a> = &'a [(&'a str, &'a str)];
/// Column `a`, the scan's counts and the records it kept.
type Scanned = (Vec<Option<i32>>, ScanUnitMetrics, Vec<BadRecord>);

/// Per format: a file of rows 1, 2 and 3 with bad records between them, how
/// many are bad, and the options the format needs.
fn cases() -> [(&'static dyn FileFormat, &'static str, u64, Pairs<'static>); 3] {
    [
        (&CsvFormat, "1,x\nbad,y\n2,z\nworse,w\n3,v\n", 2, &[]),
        (
            &JsonFormat,
            "{\"a\":1}\n{\"a\":\n{\"a\":2}\n{\"a\":\"no\"}\n{\"a\":3}\n",
            2,
            &[],
        ),
        (
            &XmlFormat,
            "<r><i><a>1</a></i><i><a>no</a></i><i><a>2</a></i><i><a>3</a></i></r>",
            1,
            &[("rowTag", "i")],
        ),
    ]
}

fn parse(
    format: &dyn FileFormat,
    base: Pairs<'_>,
    more: Pairs<'_>,
) -> Result<FormatOptions, KrishivError> {
    let user = base
        .iter()
        .chain(more)
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, (*v).to_owned())))
        .collect();
    Ok(format.options().parse(&user, &Config::new())?.0)
}

/// Column `a` of the whole file, and the scan's counts.
fn scan(
    format: &dyn FileFormat,
    text: &'static str,
    o: &FormatOptions,
) -> Result<(Vec<Option<i32>>, ScanUnitMetrics), KrishivError> {
    scan_kept(format, text, o).map(|(rows, m, _)| (rows, m))
}

/// [`scan`], and the records the scan kept for a dead-letter table.
#[expect(
    clippy::unwrap_in_result,
    reason = "test helper: the error under test is the scan's"
)]
fn scan_kept(
    format: &dyn FileFormat,
    text: &'static str,
    o: &FormatOptions,
) -> Result<Scanned, KrishivError> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let store = Arc::new(InMemory::new());
        let id = StoreId::new("memory://bad");
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let path = Path::from("t");
        store
            .put(&path, text.as_bytes().to_vec().into())
            .await
            .expect("put");
        let file = FileRef::from_meta(id, &store.head(&path).await.expect("head"));
        let split = ByteRange::whole(file.size);
        let pool: Arc<dyn krishiv_memory::MemoryPool> =
            krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default());
        let consumer = pool.register("scan", None);
        // `b` is the CSV file's second column: with `a` alone every row would
        // have a token too many, which Spark also calls malformed.
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let mut s = ScanStream::open(
            &sched.context(),
            format,
            file,
            split,
            &ScanRequest::all(schema),
            o,
            krishiv_memory::Reservation::new(pool, consumer),
            ScanOptions::default(),
        )
        .await?;
        let mut out = Vec::new();
        let mut kept = Vec::new();
        while let Some(b) = s.next_batch().await? {
            out.extend(values(&b));
            kept.extend(s.take_bad_records());
        }
        kept.extend(s.take_bad_records());
        assert!(s.take_bad_records().is_empty(), "taken twice");
        Ok((out, s.metrics(), kept))
    })
}

fn values(b: &RecordBatch) -> Vec<Option<i32>> {
    b.column(0).as_primitive::<Int32Type>().iter().collect()
}

#[test]
fn skip_drops_and_counts_each_bad_record() {
    for (format, text, bad, base) in cases() {
        for value in ["skip", "SKIP"] {
            let o = parse(format, base, &[("onBadRecord", value)]).expect("options");
            let (rows, m) = scan(format, text, &o).expect("scan");
            assert_eq!(rows, [Some(1), Some(2), Some(3)], "{text}");
            assert_eq!(m.bad_records, bad, "{text}");
        }
        // Spark's own name for it counts the same.
        let o = parse(format, base, &[("mode", "DROPMALFORMED")]).expect("options");
        assert_eq!(scan(format, text, &o).expect("scan").1.bad_records, bad);
    }
}

/// `dead_letter` reads and counts as `skip` does, and keeps each bad record
/// as it stands in the file, with a reason.
#[test]
fn dead_letter_keeps_exactly_the_bad_records() {
    let want: [&[&str]; 3] = [
        &["bad,y", "worse,w"],
        &["{\"a\":", "{\"a\":\"no\"}"],
        &["<i><a>no</a></i>"],
    ];
    for ((format, text, bad, base), want) in cases().into_iter().zip(want) {
        let o = parse(format, base, &[("onBadRecord", "dead_letter")]).expect("options");
        let (rows, m, kept) = scan_kept(format, text, &o).expect("scan");
        assert_eq!(rows, [Some(1), Some(2), Some(3)], "{text}");
        assert_eq!(m.bad_records, bad, "{text}");
        let raw: Vec<_> = kept
            .iter()
            .map(|r| std::str::from_utf8(&r.record).expect("text"))
            .collect();
        assert_eq!(raw, want, "{text}");
        for r in &kept {
            assert!(!r.error_class.is_empty() && !r.error_message.is_empty());
            assert_eq!(r.operator, None, "{text}");
        }
        let o = parse(format, base, &[("onBadRecord", "skip")]).expect("options");
        assert!(scan_kept(format, text, &o).expect("scan").2.is_empty());
    }
}

#[test]
fn fail_stops_as_failfast_does() {
    for (format, text, _, base) in cases() {
        let fail = parse(format, base, &[("onBadRecord", "fail")]).expect("options");
        let fast = parse(format, base, &[("mode", "FAILFAST")]).expect("options");
        let e = scan(format, text, &fail).expect_err("a bad record");
        let want = scan(format, text, &fast).expect_err("a bad record");
        assert_eq!(e.error_class(), want.error_class(), "{text}");
        assert_eq!(e.to_string(), want.to_string(), "{text}");
    }
}

/// Unset, Spark's default stays: a bad record is a row of nulls, not a loss.
#[test]
fn unset_keeps_sparks_permissive_read() {
    for (format, text, bad, base) in cases() {
        let o = parse(format, base, &[]).expect("options");
        let (rows, m) = scan(format, text, &o).expect("scan");
        assert_eq!(rows.len() as u64, 3 + bad, "{text}");
        assert_eq!(rows.iter().filter(|v| v.is_none()).count() as u64, bad);
        assert_eq!(m.bad_records, 0, "{text}");
    }
}

#[test]
fn a_mode_beside_it_and_an_unknown_value_are_refused() {
    for (format, _, _, base) in cases() {
        // Also when the two agree, and in any case of the names.
        for more in [
            [("onBadRecord", "skip"), ("mode", "DROPMALFORMED")],
            [("onbadrecord", "fail"), ("MODE", "PERMISSIVE")],
        ] {
            let e = parse(format, base, &more)
                .expect_err("two answers")
                .to_string();
            assert!(e.contains("onBadRecord") && e.contains("mode"), "{e}");
        }
        let e = parse(format, base, &[("onBadRecord", "ignore")]).expect_err("unknown");
        assert!(e.to_string().contains("onBadRecord"), "{e}");
    }
}
