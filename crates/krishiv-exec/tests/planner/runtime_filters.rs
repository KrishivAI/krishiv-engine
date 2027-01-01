// SPDX-License-Identifier: Apache-2.0
//! Runtime filters (design P2-T163) never change results: TPC-H with
//! filters off, on and forced (a Bloom filter for every key, an exact set
//! for every key, no adaptive switch-off, or a switch-off after the first
//! batch), and randomized joins
//! over Parquet files whose key types differ from the join's (`int` against
//! `bigint`, decimal widths, `float` against `double`, signed zeros and NaN,
//! strings, NULLs), with scans below aggregates and unions; and the
//! filters do prune: rows, row groups and whole splits.

use std::path::Path;
use std::sync::Arc;

use super::Runnable;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{FileFormat as _, FormatOptions};
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
use proptest::prelude::*;

use super::tpch::{Tpch, answers, expected_rows, parquet_files, parquet_tables, rows, sql};

/// Configurations compared: off, the defaults, and forced forms.
const MODES: [(&str, &[(&str, &str)]); 9] = [
    ("off", &[("krishiv.runtimeFilter.enabled", "false")]),
    ("default", &[]),
    (
        "bloom",
        &[
            ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
            ("krishiv.runtimeFilter.inList.maxValues", "0"),
            ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        ],
    ),
    (
        "exact",
        &[
            ("krishiv.runtimeFilter.exactSet.maxValues", "1000000"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        ],
    ),
    (
        "values",
        &[
            ("krishiv.runtimeFilter.inList.maxValues", "3"),
            ("krishiv.runtimeFilter.exactSet.maxValues", "3"),
            ("spark.sql.optimizer.runtime.bloomFilter.enabled", "false"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        ],
    ),
    (
        "no-equated",
        &[("krishiv.runtimeFilter.equatedSites", "false")],
    ),
    (
        "adaptive-off",
        &[
            ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
            ("krishiv.runtimeFilter.adaptive.minRows", "1"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "0"),
        ],
    ),
    (
        "transfer",
        &[("krishiv.runtimeFilter.predicateTransfer", "true")],
    ),
    (
        "transfer-bloom",
        &[
            ("krishiv.runtimeFilter.predicateTransfer", "true"),
            ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
            ("krishiv.runtimeFilter.inList.maxValues", "0"),
            ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
            ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        ],
    ),
];

pub(super) fn configured(tpch: &mut Tpch, mode: &[(&str, &str)]) {
    let mut config = krishiv_common::config::Config::new();
    config.set("spark.sql.ansi.enabled", "true").unwrap();
    for (k, v) in mode {
        config.set(k, v).unwrap();
    }
    tpch.config = Arc::new(config);
}

/// Rows and the runtime filter counters of one run.
pub(super) fn run(plan: &Runnable) -> (Vec<RecordBatch>, Counters) {
    let root = TreePool::new(&limited(1 << 30));
    let (out, query) = super::run_in(plan, &root);
    let out = out.unwrap_or_else(|e| panic!("{e}\n{plan}"));
    let mut c = Counters::default();
    for entry in query.metrics().operators.values() {
        for (name, v) in &entry.extra {
            let v = v.value().unwrap_or(0);
            match name.as_ref() {
                "runtime_filter_rows_dropped" => c.rows_dropped += v,
                "runtime_filter_units_pruned" => c.units_pruned += v,
                "runtime_filter_splits_skipped" => c.splits_skipped += v,
                _ => {}
            }
        }
    }
    (out, c)
}

/// A memory configuration with an engine limit of `bytes`.
fn limited(bytes: usize) -> MemoryConfig {
    MemoryConfig {
        limit: Some(bytes),
        ..MemoryConfig::default()
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Counters {
    pub(super) rows_dropped: u64,
    pub(super) units_pruned: u64,
    pub(super) splits_skipped: u64,
}

/// All 22 TPC-H queries return Spark's answers in every mode.
#[test]
fn tpch_results_do_not_depend_on_runtime_filters() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tpch-sf0.01-parquet");
    let mut tpch = parquet_tables(&dir, &rt);
    let answers = answers(&dir.join("spark-answers.json"));
    let mut failed = Vec::new();
    let mut dropped = [0u64; MODES.len()];
    let mut blooms = 0;
    for q in 1..=22 {
        let want = expected_rows(&answers, &format!("q{q:02}"));
        for (m, (name, mode)) in MODES.iter().enumerate() {
            configured(&mut tpch, mode);
            let plan = tpch.plan_sql(&sql(q)).unwrap();
            let planned = plan.to_string().matches("(bloom)").count();
            // `spark.sql.optimizer.runtime.bloomFilter.enabled=false` is
            // honoured; off plans no filter at all.
            assert!(!(*name == "values" && planned > 0), "q{q:02}: {plan}");
            assert!(
                !(*name == "off" && plan.to_string().contains("RuntimeFilter")),
                "q{q:02}: {plan}"
            );
            blooms += planned;
            let (got, c) = run(&plan);
            dropped[m] += c.rows_dropped;
            if rows(&got) != want {
                failed.push(format!("q{q:02} ({name}) differs\n{plan}"));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
    assert_eq!(dropped[0], 0, "no filters when off");
    assert!(
        dropped[1] > 0 && dropped[2] > 0 && dropped[3] > 0 && dropped[4] > 0,
        "{dropped:?}"
    );
    assert!(blooms >= 20, "{blooms} Bloom filters planned");
}

/// One table of the randomized joins: every key type, NULLs, and runs of
/// equal keys in row groups of 64 rows.
pub(super) fn table(rng: &mut u64, rows: usize, domain: i32, nulls: u32) -> RecordBatch {
    let mut next = || {
        *rng ^= *rng << 13;
        *rng ^= *rng >> 7;
        *rng ^= *rng << 17;
        *rng
    };
    let mut keys: Vec<Option<i32>> = (0..rows)
        .map(|_| {
            let r = next();
            let k = i32::try_from(r % u64::from(domain.unsigned_abs())).unwrap() - domain / 2;
            (r % 100 >= u64::from(nulls)).then_some(k)
        })
        .collect();
    // Clustered keys make row groups prunable.
    if next() % 2 == 0 {
        keys.sort_unstable();
    }
    let f = |k: i32| match k % 7 {
        0 => -0.0,
        3 => f64::NAN,
        _ => f64::from(k) / 4.0,
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(keys.iter().copied().collect::<Int32Array>()),
        Arc::new(
            keys.iter()
                .map(|k| k.map(i64::from))
                .collect::<Int64Array>(),
        ),
        Arc::new(
            keys.iter()
                .map(|k| k.map(|k| i128::from(k) * 10))
                .collect::<Decimal128Array>()
                .with_precision_and_scale(5, 1)
                .unwrap(),
        ),
        Arc::new(
            keys.iter()
                .map(|k| k.map(|k| i128::from(k) * 100))
                .collect::<Decimal128Array>()
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(
            keys.iter()
                .map(|k| k.map(|k| narrow(f(k))))
                .collect::<Float32Array>(),
        ),
        Arc::new(keys.iter().map(|k| k.map(f)).collect::<Float64Array>()),
        Arc::new(
            keys.iter()
                .map(|k| {
                    k.map(|k| {
                        format!(
                            "key-{k}-{}",
                            "x".repeat(usize::try_from(k.rem_euclid(3)).unwrap() * 8)
                        )
                    })
                })
                .collect::<StringViewArray>(),
        ),
        Arc::new(
            (0..rows)
                .map(|i| i32::try_from(i).unwrap())
                .collect::<Int32Array>(),
        ),
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k32", DataType::Int32, true),
        Field::new("k64", DataType::Int64, true),
        Field::new("d51", DataType::Decimal128(5, 1), true),
        Field::new("d102", DataType::Decimal128(10, 2), true),
        Field::new("f", DataType::Float32, true),
        Field::new("x", DataType::Float64, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("v", DataType::Int32, false),
    ]));
    RecordBatch::try_new(schema, columns).unwrap()
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "test values: quarters, NaN and zero, exact in float"
)]
fn narrow(x: f64) -> f32 {
    x as f32
}

pub(super) fn write(dir: &Path, name: &str, batch: &RecordBatch) {
    let o = FormatOptions::defaults(ParquetFormat.options());
    let mut enc = ParquetFormat::encoder_with(&batch.schema(), &o, |p| {
        p.set_max_row_group_row_count(Some(64))
    })
    .unwrap();
    let mut bytes = Vec::new();
    enc.write(batch).unwrap();
    while let Some(b) = enc.take_bytes() {
        bytes.extend_from_slice(&b);
    }
    bytes.extend_from_slice(&enc.finish().unwrap().tail);
    std::fs::write(dir.join(name), bytes).unwrap();
}

/// Joins of every key pairing and join type, a scan below an aggregate and
/// a union on the probe side, a widening cast in a projection, several
/// keys, null-safe keys.
const JOINS: [&str; 14] = [
    "SELECT b.v, s.v FROM big b JOIN small s ON b.k32 = s.k64",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.k64 = s.k32",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.d51 = s.d102",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.x = s.x",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.f = s.x",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.s = s.s",
    "SELECT b.v FROM big b LEFT SEMI JOIN small s ON b.k32 = s.k32",
    "SELECT b.v FROM big b LEFT ANTI JOIN small s ON b.k32 = s.k32",
    "SELECT b.v, s.v FROM big b LEFT JOIN small s ON b.k64 = s.k64",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.k32 <=> s.k32",
    "SELECT x.k, x.c, s.v FROM (SELECT k32 AS k, count(*) AS c FROM big GROUP BY k32) x \
     JOIN small s ON x.k = s.k32",
    "SELECT u.k, s.v FROM (SELECT k32 AS k FROM big UNION ALL SELECT k32 FROM big WHERE v < 100) u \
     JOIN small s ON u.k = s.k32",
    "SELECT b.v, s.v FROM (SELECT CAST(k32 AS BIGINT) AS kk, v FROM big) b \
     JOIN small s ON b.kk = s.k64",
    "SELECT b.v, s.v FROM big b JOIN small s ON b.k32 = s.k32 AND b.s = s.s",
];

pub(super) fn sorted(batches: &[RecordBatch]) -> Vec<String> {
    let mut r = rows(batches);
    r.sort_unstable();
    r
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]
    /// Every join returns the same rows with runtime filters off and in
    /// every forced mode; across the cases, filters drop rows, prune row
    /// groups, and skip splits of empty builds.
    #[test]
    fn randomized_joins_do_not_depend_on_runtime_filters(
        seed in 1u64..u64::MAX,
        domain in prop_oneof![Just(4i32), Just(40), Just(400)],
        nulls in 0u32..30,
        small_rows in prop_oneof![Just(0usize), Just(5), Just(40)],
        // A scan under an aggregate runs while the build does and adopts
        // the filter late (or never): results must not change either way.
        big_rows in prop_oneof![Just(100usize), Just(1500)],
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut rng = seed;
        write(dir.path(), "big.parquet", &table(&mut rng, big_rows, domain, nulls));
        write(dir.path(), "small.parquet", &table(&mut rng, small_rows, domain, nulls));
        let sources = [
            ("big", vec!["big.parquet".to_owned()]),
            ("small", vec!["small.parquet".to_owned()]),
        ];
        let mut t = parquet_files(dir.path(), &sources, true, &rt);
        let mut total = Counters::default();
        for q in JOINS {
            configured(&mut t, MODES[0].1);
            let off = sorted(&run(&t.plan_sql(q).unwrap()).0);
            for (name, mode) in &MODES[1..] {
                configured(&mut t, mode);
                let plan = t.plan_sql(q).unwrap();
                let (got, c) = run(&plan);
                total.rows_dropped += c.rows_dropped + c.units_pruned;
                total.splits_skipped += c.splits_skipped;
                prop_assert_eq!(&sorted(&got), &off, "{} ({}):\n{}", q, name, plan);
            }
        }
        // Not vacuous: an empty build skips the probe side unread; a few
        // build keys out of many drop probe rows.
        if small_rows == 0 {
            prop_assert!(total.splits_skipped > 0, "{:?}", total);
        }
        if small_rows == 5 && domain >= 40 {
            prop_assert!(total.rows_dropped > 0, "{:?}", total);
        }
    }
}

/// Filters prune at every stage they reach: an empty build skips the probe
/// side's splits unopened; a selective build prunes row groups of a
/// clustered key and drops rows of the others; a scan below an aggregate
/// starts after the build, so its filter applies from the first row, and
/// its join still returns the right rows.
#[test]
fn filters_prune_splits_row_groups_and_rows() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 7;
    let mut big = table(&mut rng, 4000, 4000, 0);
    // Sorted keys: row groups hold disjoint ranges.
    let mut keys: Vec<i32> = big
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec();
    keys.sort_unstable();
    let mut cols = big.columns().to_vec();
    cols[0] = Arc::new(Int32Array::from(keys));
    big = RecordBatch::try_new(big.schema(), cols).unwrap();
    write(dir.path(), "big.parquet", &big);
    write(dir.path(), "small.parquet", &table(&mut rng, 3, 4000, 0));
    write(dir.path(), "none.parquet", &table(&mut rng, 0, 10, 0));
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
        ("none", vec!["none.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    configured(&mut t, &[]);
    let q = "SELECT b.v FROM big b JOIN small s ON b.k32 = s.k32";
    let (_, c) = run(&t.plan_sql(q).unwrap());
    assert!(c.units_pruned >= 55, "{c:?}");
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 + 0 = s.k64 AND b.k32 = s.k32";
    let (_, c) = run(&t.plan_sql(q).unwrap());
    assert!(c.units_pruned >= 55, "{c:?}");
    let q = "SELECT b.v FROM big b JOIN none n ON b.k32 = n.k32";
    let (got, c) = run(&t.plan_sql(q).unwrap());
    assert!(got.iter().all(|b| b.num_rows() == 0));
    assert!(c.splits_skipped >= 1, "{c:?}");
    let q = "SELECT x.k, s.v FROM (SELECT k32 AS k, count(*) AS c FROM big GROUP BY k32) x \
             JOIN small s ON x.k = s.k32";
    let plan = t.plan_sql(q).unwrap();
    assert!(plan.to_string().contains("RuntimeFilter #"), "{plan}");
    configured(&mut t, MODES[0].1);
    let off = sorted(&run(&t.plan_sql(q).unwrap()).0);
    configured(&mut t, &[]);
    assert_eq!(sorted(&run(&plan).0), off);
    // Every scan a key reaches gets a filter: both branches of a union.
    let q = "SELECT u.k, s.v FROM (SELECT k32 AS k FROM big UNION ALL SELECT k32 FROM big) u \
             JOIN small s ON u.k = s.k32";
    let plan = t.plan_sql(q).unwrap();
    assert_eq!(
        plan.to_string().matches("RuntimeFilter #").count(),
        2,
        "{plan}"
    );
    configured(&mut t, MODES[0].1);
    let off = sorted(&run(&t.plan_sql(q).unwrap()).0);
    configured(&mut t, &[]);
    assert_eq!(sorted(&run(&plan).0), off);
    // Unclustered keys: rows are dropped at the row stage.
    let q = "SELECT b.v FROM big b JOIN small s ON b.s = s.s";
    let (_, c) = run(&t.plan_sql(q).unwrap());
    assert!(c.rows_dropped > 0, "{c:?}");
    // Below an aggregate the scan does not depend on the build, but its
    // pipeline starts after it: nearly every row meets the filter.
    let q = "SELECT x.k, t.v FROM (SELECT s AS k, count(*) AS c FROM big GROUP BY s) x \
             JOIN small t ON x.k = t.s";
    let plan = t.plan_sql(q).unwrap();
    configured(&mut t, MODES[0].1);
    let off = sorted(&run(&t.plan_sql(q).unwrap()).0);
    configured(&mut t, &[]);
    let (got, c) = run(&plan);
    assert_eq!(sorted(&got), off);
    assert!(c.rows_dropped >= 3_600, "{c:?}");
}

/// Runtime filters on and off over a TPC-H or TPC-DS data set
/// (`KRISHIV_RF_BENCH_DIR`, one `<table>.parquet` per table;
/// `KRISHIV_RF_BENCH_SUITE` = `tpch` or `tpcds`): per query, the results
/// must agree, and it prints the median time of each mode over
/// interleaved off-on-on-off blocks and what the filters pruned. Run with
/// `cargo test --release -p krishiv-exec --test planner runtime_filter_bench -- --ignored --nocapture`.
#[test]
#[ignore = "needs a benchmark data set"]
fn runtime_filter_bench() {
    let dir = std::env::var("KRISHIV_RF_BENCH_DIR").expect("KRISHIV_RF_BENCH_DIR");
    let suite = std::env::var("KRISHIV_RF_BENCH_SUITE").unwrap_or_else(|_| "tpch".to_owned());
    let reps: usize = std::env::var("KRISHIV_RF_BENCH_REPS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(2);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.ok()?.path();
            (p.extension()? == "parquet").then(|| p.file_stem()?.to_str().map(str::to_owned))?
        })
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut t = super::tpch::parquet_dir(Path::new(&dir), &names, true, &rt);
    let queries = super::tpch::root().join(format!("bench/queries/{suite}"));
    let mut files: Vec<_> = std::fs::read_dir(&queries)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "sql"))
        .collect();
    files.sort();
    if let Ok(only) = std::env::var("KRISHIV_RF_BENCH_QUERIES") {
        files.retain(|f| {
            only.split(',')
                .any(|q| f.file_stem().is_some_and(|s| s == q))
        });
    }
    println!("query|off ms|on ms|on/off|rows dropped|row groups pruned|MiB pruned|splits skipped");
    let (mut log_sum, mut n) = (0.0, 0);
    let mut mismatched = Vec::new();
    for f in files {
        let q = f.file_stem().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&f).unwrap();
        // A plan runs once: each run plans anew (not timed).
        let mut plan = |on: bool| {
            configured(&mut t, MODES[usize::from(on)].1);
            t.plan_sql(&text)
        };
        if std::env::var_os("KRISHIV_RF_BENCH_EXPLAIN").is_some()
            && let Ok(p) = plan(true)
        {
            println!("{p}");
        }
        if let Err(e) = plan(true) {
            println!(
                "{q}|unsupported: {}",
                e.to_string().lines().next().unwrap_or("")
            );
            continue;
        }
        // An explicit engine budget: a plan that needs more fails instead
        // of exhausting the machine (`KRISHIV_RF_BENCH_MEMORY_MIB`).
        let mib: usize = std::env::var("KRISHIV_RF_BENCH_MEMORY_MIB")
            .ok()
            .and_then(|m| m.parse().ok())
            .unwrap_or(8192);
        let root = TreePool::new(&limited(mib << 20));
        let mut timed = |on: bool| {
            let plan = plan(on).unwrap();
            let start = std::time::Instant::now();
            let (out, query) = super::run_in(&plan, &root);
            (out, query, start.elapsed().as_secs_f64())
        };
        let (base, _, _) = timed(false);
        let Ok(base) = base else {
            println!("{q}|failed");
            continue;
        };
        let (mut t_off, mut t_on) = (Vec::new(), Vec::new());
        let mut c = Counters::default();
        let mut bytes = 0;
        for _ in 0..reps {
            for on_first in [false, true, true, false] {
                let (out, query, secs) = timed(on_first);
                let Ok(out) = out else {
                    println!("{q}|failed in a timed run");
                    break;
                };
                if on_first {
                    t_on.push(secs);
                    if sorted(&out) != sorted(&base) {
                        mismatched.push(q.clone());
                    }
                    c = Counters::default();
                    bytes = 0;
                    for entry in query.metrics().operators.values() {
                        for (name, v) in &entry.extra {
                            let v = v.value().unwrap_or(0);
                            match name.as_ref() {
                                "runtime_filter_rows_dropped" => c.rows_dropped += v,
                                "runtime_filter_units_pruned" => c.units_pruned += v,
                                "runtime_filter_splits_skipped" => c.splits_skipped += v,
                                "runtime_filter_bytes_pruned" => bytes += v,
                                _ => {}
                            }
                        }
                    }
                } else {
                    t_off.push(secs);
                }
            }
        }
        if t_on.len() != 2 * reps || t_off.len() != 2 * reps {
            continue;
        }
        let median = |v: &mut Vec<f64>| {
            v.sort_by(f64::total_cmp);
            v[v.len() / 2]
        };
        let (a, b) = (median(&mut t_off), median(&mut t_on));
        log_sum += (b / a).ln();
        n += 1;
        #[expect(clippy::cast_precision_loss, reason = "a report")]
        let mib = bytes as f64 / f64::from(1 << 20);
        println!(
            "{q}|{:.1}|{:.1}|{:.3}|{}|{}|{mib:.1}|{}",
            a * 1e3,
            b * 1e3,
            b / a,
            c.rows_dropped,
            c.units_pruned,
            c.splits_skipped
        );
    }
    let geomean = (log_sum / f64::from(n.max(1))).exp();
    println!("geomean on/off over {n} queries: {geomean:.3}");
    assert!(mismatched.is_empty(), "results differ: {mismatched:?}");
}

/// The Bloom filter settings: the Krishiv key of Spark's switch, the item
/// cap and the byte cap each keep a Bloom filter out of the plan or out
/// of the build (a 32-byte filter is too inaccurate to publish), and
/// results never change.
#[test]
fn bloom_settings_are_honoured() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 11;
    // Build keys spread over a wide domain: the range keeps almost every
    // probe row, a Bloom filter most of them out; 600 keys overfill a
    // 32-byte filter.
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 40_000, 0));
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 600, 40_000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64";
    configured(&mut t, MODES[0].1);
    let want = sorted(&run(&t.plan_sql(q).unwrap()).0);
    let forced = ("krishiv.runtimeFilter.bloom.minApplicationRows", "0");
    let no_values = ("krishiv.runtimeFilter.inList.maxValues", "0");
    // 600 keys would otherwise be an exact set, not a Bloom filter.
    let no_exact = ("krishiv.runtimeFilter.exactSet.maxValues", "0");
    // The row stage never switches off, so its drops are deterministic.
    let always = ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100");
    let spark_off = ("krishiv.sql.optimizer.runtime.bloomFilter.enabled", "false");
    let no_items = ("krishiv.runtimeFilter.bloom.maxItems", "0");
    let tiny = ("krishiv.runtimeFilter.bloom.maxBytes", "32");
    let cases: [(&[(&str, &str)], bool); 5] = [
        (&[forced, no_values, no_exact, always], true),
        (&[forced, no_values, no_exact, always, spark_off], false),
        (&[forced, no_values, no_exact, always, no_items], false),
        (&[forced, no_values, no_exact, always, tiny], true),
        // The exact set: planned as a Bloom, published exact.
        (&[forced, no_values, always], true),
    ];
    let mut dropped = Vec::new();
    for (mode, planned) in cases {
        configured(&mut t, mode);
        let plan = t.plan_sql(q).unwrap();
        assert_eq!(
            plan.to_string().contains("(bloom)"),
            planned,
            "{mode:?}\n{plan}"
        );
        let (got, c) = run(&plan);
        assert_eq!(sorted(&got), want, "{mode:?}");
        dropped.push(c.rows_dropped);
    }
    // Without a Bloom filter only the range drops rows; the 32-byte one
    // was planned but not published, so it drops exactly as many.
    assert!(dropped[0] > dropped[1], "{dropped:?}");
    assert_eq!(dropped[2], dropped[1], "{dropped:?}");
    assert_eq!(dropped[3], dropped[1], "{dropped:?}");
    // An exact set passes no false positive: it drops at least as many.
    assert!(dropped[4] >= dropped[0], "{dropped:?}");
}

/// TPC-H q18's shape: an `IN` subquery whose build is an aggregate cut by
/// `HAVING`. The build is estimated far above `bloom.maxItems` but holds
/// few keys, more than an exact set takes. The filter's form comes from
/// the keys the build actually holds, not from the estimate, so the probe
/// scan still drops the rows a min/max range would keep (design
/// `P2-q18-runtime-filter-actual-keys`). Limits are scaled down: ~100 keys,
/// an exact set of 16, a Bloom filter of at most 150 keys.
#[test]
fn a_selective_build_estimated_large_still_filters_by_its_keys() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 23;
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 40_000, 0));
    // `v` is the row number: `sum(v) < 100` keeps (about) the keys of the
    // first 100 rows, spread over the whole domain, out of ~15,000 groups.
    // Like q18's `sum(l_quantity) > 300`, no statistic bounds a sum, so its
    // estimate is a guess (a `max(v)` is estimated from the footer's range).
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 20_000, 40_000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let q = "SELECT b.v FROM big b WHERE b.k64 IN \
             (SELECT k64 FROM small GROUP BY k64 HAVING sum(v) < 100)";
    configured(&mut t, MODES[0].1);
    let want = sorted(&run(&t.plan_sql(q).unwrap()).0);
    let scaled: &[(&str, &str)] = &[
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "16"),
        ("krishiv.runtimeFilter.bloom.maxItems", "150"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
    ];
    configured(&mut t, scaled);
    let plan = t.plan_sql(q).unwrap();
    // The estimate (thousands of groups) is over the 150-key cap, but it
    // is a guess: the Bloom form is planned.
    assert!(plan.to_string().contains("(bloom)"), "{plan}");
    let (got, c) = run(&plan);
    assert_eq!(sorted(&got), want);
    // ~100 of 40,000 key values: a range over them keeps nearly every row
    // of `big`, the keys themselves keep ~1%.
    assert!(c.rows_dropped >= 3_000, "{c:?}\n{plan}");
    // A build estimated from its table, not guessed, keeps the estimate's
    // decision: 20,000 rows are over the cap, so no Bloom is planned.
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64";
    let plan = t.plan_sql(q).unwrap();
    assert!(plan.to_string().contains("RuntimeFilter #"), "{plan}");
    assert!(!plan.to_string().contains("(bloom)"), "{plan}");
}

/// TPC-H q18's shape: a fact table joined to a dimension, and the
/// dimension's key cut by a `HAVING` subquery. The subquery's filter on the
/// dimension key also reaches the fact table's scan through the inner
/// join's `b.k64 = m.k64` (`krishiv.runtimeFilter.equatedSites`), so the
/// fact rows of keys the subquery drops never reach the join; results do
/// not change, and with the key off the fact scan gets only the
/// dimension build's own filter. `v` is the row number: the subquery
/// keeps about the keys of `small`'s first 400 rows, a few dozen of them
/// in `big`'s and `mid`'s domain.
#[test]
fn a_filter_reaches_scans_through_join_key_equalities() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 29;
    write(
        dir.path(),
        "big.parquet",
        &table(&mut rng, 60_000, 4_000, 0),
    );
    write(dir.path(), "mid.parquet", &table(&mut rng, 3_000, 4_000, 0));
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 20_000, 40_000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("mid", vec!["mid.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let q = "SELECT b.v, m.v FROM big b JOIN mid m ON b.k64 = m.k64 WHERE m.k64 IN \
             (SELECT k64 FROM small GROUP BY k64 HAVING sum(v) < 400)";
    configured(&mut t, MODES[0].1);
    let want = sorted(&run(&t.plan_sql(q).unwrap()).0);
    // As in `a_selective_build_estimated_large_still_filters_by_its_keys`:
    // no IN list or exact set, and a Bloom filter of at most 1,000 keys, so
    // `mid`'s build (3,000 rows, estimated from its table) publishes a
    // range only and the subquery's build (a `HAVING` guess, ~400 keys)
    // its Bloom filter.
    let base: &[(&str, &str)] = &[
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
        ("krishiv.runtimeFilter.bloom.maxItems", "1000"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
    ];
    let mut counts = Vec::new();
    for on in ["true", "false"] {
        let mut mode = base.to_vec();
        mode.push(("krishiv.runtimeFilter.equatedSites", on));
        configured(&mut t, &mode);
        let plan = t.plan_sql(q).unwrap();
        let (got, c) = run(&plan);
        assert_eq!(sorted(&got), want, "equatedSites={on}\n{plan}");
        let text = plan.to_string();
        let to_big = text.matches(".default.big.k64").count();
        counts.push((to_big, c.rows_dropped));
    }
    let ((on_big, on_dropped), (off_big, off_dropped)) = (counts[0], counts[1]);
    // The subquery's filter is one more filter on the fact scan.
    assert_eq!(on_big, off_big + 1, "{counts:?}");
    assert!(on_dropped > off_dropped, "{counts:?}");
}

/// Predicate transfer (`krishiv.runtimeFilter.predicateTransfer`, F-39): a
/// predicate on `small` reaches `big` through `mid`, and the keys `mid` has
/// come back to `small`, before any join runs. The plan carries the steps
/// only with the key on, more rows are dropped at the scans, no result
/// changes, and the pool is empty at the end. A plan without its steps, as
/// one sent to another process is, gives the same rows.
#[test]
fn predicate_transfer_drops_more_rows_and_changes_no_result() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 31;
    for (file, rows, domain) in [
        ("big.parquet", 30_000, 4_000),
        ("mid.parquet", 3_000, 4_000),
        // The keys of the others: a sorted table's first rows (`v < 400`) must
        // still join.
        ("small.parquet", 2_000, 4_000),
    ] {
        write(dir.path(), file, &table(&mut rng, rows, domain, 5));
    }
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("mid", vec!["mid.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let on: &[(&str, &str)] = &[("krishiv.runtimeFilter.predicateTransfer", "true")];
    // The query, and whether its joins give a tree of steps.
    let queries = [
        (
            "SELECT b.v, m.v, s.v FROM big b JOIN mid m ON b.k64 = m.k64 \
             JOIN small s ON m.k32 = s.k32 WHERE s.v < 400",
            true,
        ),
        // Two scans below a union apply the filter; neither is a source.
        (
            "SELECT u.k, m.v, s.v FROM (SELECT k64 AS k FROM big UNION ALL SELECT k64 FROM big \
             WHERE v < 900) u JOIN mid m ON u.k = m.k64 JOIN small s ON m.k32 = s.k32 \
             WHERE s.v < 400",
            true,
        ),
        // Rows a filter dropped below the outer join would come back padded.
        (
            "SELECT b.v, m.v, s.v FROM big b LEFT JOIN mid m ON b.k64 = m.k64 \
             LEFT JOIN small s ON m.k32 = s.k32 AND s.v < 400",
            false,
        ),
        // A filter below the LIMIT would let other rows into it.
        (
            "SELECT b.v, m.v FROM (SELECT v, k64 FROM big WHERE k64 IS NOT NULL \
             ORDER BY v LIMIT 500) b JOIN mid m ON b.k64 = m.k64 WHERE m.v < 400",
            false,
        ),
    ];
    for (q, steps) in queries {
        configured(&mut t, &[]);
        let plan = t.plan_sql(q).unwrap();
        assert!(plan.plan.transfers().is_empty(), "{q}\n{plan}");
        let (want, off) = run(&plan);
        let want = sorted(&want);
        assert!(!want.is_empty(), "{q}");

        configured(&mut t, on);
        let mut plan = t.plan_sql(q).unwrap();
        assert_eq!(!plan.plan.transfers().is_empty(), steps, "{q}\n{plan}");
        let (got, with) = run(&plan);
        assert_eq!(sorted(&got), want, "{q}\n{plan}");
        if steps {
            assert!(
                with.rows_dropped > off.rows_dropped,
                "{} rows dropped with the steps, {} without: {q}\n{plan}",
                with.rows_dropped,
                off.rows_dropped
            );
        }
        let root = TreePool::new(&limited(1 << 30));
        let (out, query) = super::run_in(&plan, &root);
        assert_eq!(sorted(&out.unwrap()), want, "{q}");
        drop(query);
        assert_eq!(root.reserved(), 0, "{q}: the pool is empty at the end");

        plan.plan = plan.plan.without_transfers();
        assert_eq!(sorted(&run(&plan).0), want, "{q}: without its steps");
    }
}

/// TPC-H q20's shape: a build cut by a `LIKE` the estimator does not model
/// (it guesses a fifth of the rows) is estimated past `bloom.maxItems`
/// while it holds few keys. Its Bloom form is planned and the build's
/// actual keys decide; the same join cut by a modelled predicate with a
/// large estimate plans none. Limits are scaled down: a Bloom filter of at
/// most 400 keys, a probe of 4,000 rows, a build of 10,000 rows, keys in
/// `-2000..2000`.
#[test]
fn a_build_cut_by_a_guessed_predicate_plans_its_bloom() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 41;
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 4000, 0));
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 10_000, 4000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    // `key-1%7-` keeps the 111 keys 17, 107, ..., 1997 (about 280 rows),
    // estimated at 2,000 (0.2 of 10,000).
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64 WHERE s.s LIKE 'key-1%7-%'";
    configured(&mut t, MODES[0].1);
    let want = sorted(&run(&t.plan_sql(q).unwrap()).0);
    let scaled: &[(&str, &str)] = &[
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
        ("krishiv.runtimeFilter.bloom.maxItems", "400"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
    ];
    let mut no_bloom = scaled.to_vec();
    no_bloom.push(("spark.sql.optimizer.runtime.bloomFilter.enabled", "false"));
    configured(&mut t, &no_bloom);
    let (_, c_off) = run(&t.plan_sql(q).unwrap());
    configured(&mut t, scaled);
    let plan = t.plan_sql(q).unwrap();
    assert!(
        plan.to_string()
            .contains("-> spark_catalog.default.big.k64 (bloom)"),
        "{plan}"
    );
    let (got, c) = run(&plan);
    assert_eq!(sorted(&got), want);
    // The keys span [17, 1997], half the domain: min/max keeps that half
    // of `big`, the Bloom filter about 3% of it.
    assert!(
        c.rows_dropped > c_off.rows_dropped,
        "{c:?} {c_off:?}\n{plan}"
    );
    // A modelled range estimated at 3,000 rows keeps the estimate's
    // decision: over the 400-key cap, so no Bloom is planned.
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64 WHERE s.v < 3000";
    let plan = t.plan_sql(q).unwrap();
    assert!(plan.to_string().contains("RuntimeFilter #"), "{plan}");
    assert!(!plan.to_string().contains("(bloom)"), "{plan}");
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64 WHERE s.s <> 'key-1'";
    let plan = t.plan_sql(q).unwrap();
    assert!(plan.to_string().contains("RuntimeFilter #"), "{plan}");
    assert!(!plan.to_string().contains("(bloom)"), "{plan}");
}

/// The fixed Bloom size of every runtime filter a join in `node` publishes.
fn spill_bloom_sizes(node: &krishiv_exec::physical::PhysNode, out: &mut Vec<Option<u32>>) {
    if let krishiv_exec::physical::PhysNode::HashJoin(j) = node {
        out.extend(
            j.runtime_filters
                .iter()
                .map(|f| f.options.bloom_spill_bytes),
        );
    }
    for c in node.children() {
        spill_bloom_sizes(c, out);
    }
}

/// TPC-H q09's shape at SF1000, scaled down: a build cut by a `LIKE` holds
/// far more keys than `bloom.maxItems` (2,800 rows against a cap of 400).
/// Under `bloom.memoryTier` it gets a fixed Bloom sized for a quarter of the
/// scan's 40,000 rows (well under the tier, 1/64 of the memory limit) and
/// keeps the Bloom form past the cap, so it drops more probe rows than the
/// range alone does without the tier; results match.
#[test]
fn a_guessed_build_past_the_cap_keeps_a_fixed_bloom() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 43;
    write(dir.path(), "big.parquet", &table(&mut rng, 40_000, 4000, 0));
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 10_000, 4000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    // `key-1%` keeps the keys 1, 10-19, 100-199 and 1000-1999 (about 2,800
    // rows), estimated at 2,000 (0.2 of 10,000) and capped at 400.
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64 WHERE s.s LIKE 'key-1%'";
    configured(&mut t, MODES[0].1);
    let want = sorted(&run(&t.plan_sql(q).unwrap()).0);
    let scaled: Vec<(&str, &str)> = vec![
        ("krishiv.memory.limit", "256m"),
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
        ("krishiv.runtimeFilter.bloom.maxItems", "400"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
    ];
    let mut no_tier = scaled.clone();
    no_tier.push(("krishiv.runtimeFilter.bloom.memoryTier", "false"));
    configured(&mut t, &no_tier);
    let plan = t.plan_sql(q).unwrap();
    let mut sizes = Vec::new();
    spill_bloom_sizes(plan.plan.root(), &mut sizes);
    assert!(sizes.iter().all(Option::is_none), "{sizes:?}");
    let (got, c_off) = run(&plan);
    assert_eq!(sorted(&got), want);
    configured(&mut t, &scaled);
    let plan = t.plan_sql(q).unwrap();
    let mut sizes = Vec::new();
    spill_bloom_sizes(plan.plan.root(), &mut sizes);
    // 10,000 keys at 1%: about 12 KiB, not the 4 MiB tier.
    assert!(
        sizes
            .iter()
            .any(|s| s.is_some_and(|b| b > 4096 && b < 64 << 10)),
        "{sizes:?}\n{plan}"
    );
    let (got, c) = run(&plan);
    assert_eq!(sorted(&got), want);
    // The range keeps [1, 1999], half of `big`; the Bloom about 28% of it.
    assert!(
        c.rows_dropped > c_off.rows_dropped,
        "{c:?} {c_off:?}\n{plan}"
    );
    // TPC-H q09's own shape: the join is shuffled (hash partitioned on the
    // key), not broadcast. On one worker it is still one build, so it keeps
    // the fixed Bloom too; a cut plan has none (`krishiv-scheduler`
    // `tpch_stages.rs` `a_cut_plan_keeps_no_fixed_bloom`).
    let mut shuffled = scaled.clone();
    shuffled.push(("spark.sql.autoBroadcastJoinThreshold", "-1"));
    configured(&mut t, &shuffled);
    let plan = t.plan_sql(q).unwrap();
    assert!(plan.to_string().contains("hashpartitioning"), "{plan}");
    let mut sizes = Vec::new();
    spill_bloom_sizes(plan.plan.root(), &mut sizes);
    assert!(
        sizes
            .iter()
            .any(|s| s.is_some_and(|b| b > 4096 && b < 64 << 10)),
        "a shuffled guessed build plans no fixed Bloom: {sizes:?}\n{plan}"
    );
    let (got, c) = run(&plan);
    assert_eq!(sorted(&got), want);
    assert!(
        c.rows_dropped > c_off.rows_dropped,
        "{c:?} {c_off:?}\n{plan}"
    );
}

/// The `scan_waits` of every runtime filter a join in `node` publishes.
fn scan_waits(node: &krishiv_exec::physical::PhysNode, out: &mut Vec<bool>) {
    if let krishiv_exec::physical::PhysNode::HashJoin(j) = node {
        out.extend(j.runtime_filters.iter().map(|f| f.options.scan_waits));
    }
    for c in node.children() {
        scan_waits(c, out);
    }
}

/// A scan waits for a filter built from another table, and not for one built
/// from its own: both sides of the self-join start together.
#[test]
fn a_scan_waits_only_for_a_filter_from_another_table() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 13;
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 4000, 0));
    write(dir.path(), "small.parquet", &table(&mut rng, 600, 4000, 0));
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let t = parquet_files(dir.path(), &sources, true, &rt);
    let waits = |q: &str| {
        let mut out = Vec::new();
        scan_waits(t.plan_sql(q).unwrap().plan.root(), &mut out);
        out
    };
    assert_eq!(
        waits("SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64"),
        [true]
    );
    assert_eq!(
        waits("SELECT a.v FROM big a JOIN big b ON a.k64 = b.k64"),
        [false]
    );
}

/// `ORDER BY ... LIMIT` queries whose rows have one right answer: `v` breaks
/// every tie. The first key is what a top-N bounds: NULLs on either side,
/// NaN and signed zeros, decimals, strings, an `OFFSET`, a filter, and more
/// rows than the table has; and a first key that is not selected, which puts
/// a column-only projection between the top-N and the scan (ClickBench q27).
const TOP_N: [&str; 14] = [
    "SELECT k32, v FROM big ORDER BY k32, v LIMIT 5",
    "SELECT k32, v FROM big ORDER BY k32 NULLS LAST, v LIMIT 5",
    "SELECT k32, v FROM big ORDER BY k32 DESC, v LIMIT 5",
    "SELECT k32, v FROM big ORDER BY k32 DESC NULLS FIRST, v LIMIT 5",
    "SELECT x, v FROM big ORDER BY x, v LIMIT 7",
    "SELECT x, v FROM big ORDER BY x DESC, v LIMIT 7",
    "SELECT f, v FROM big ORDER BY f DESC NULLS FIRST, v LIMIT 7",
    "SELECT d51, v FROM big ORDER BY d51, v LIMIT 5",
    "SELECT s, v FROM big ORDER BY s DESC, v LIMIT 5",
    "SELECT k64, v FROM big ORDER BY k64, v LIMIT 5 OFFSET 3",
    "SELECT k64, v FROM big WHERE v > 10 ORDER BY k64 DESC, v LIMIT 5",
    "SELECT k32, v FROM big ORDER BY k32, v LIMIT 5000",
    "SELECT v FROM big ORDER BY k32 DESC, v LIMIT 5",
    "SELECT s FROM big WHERE v > 10 ORDER BY k64, s, v LIMIT 7",
];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]
    /// A top-N's bound drops only rows it would drop itself.
    #[test]
    fn top_n_results_do_not_depend_on_its_bound(
        seed in 1u64..u64::MAX,
        domain in prop_oneof![Just(4i32), Just(400)],
        nulls in 0u32..30,
        rows_in in prop_oneof![Just(100usize), Just(1500)],
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut rng = seed;
        write(dir.path(), "big.parquet", &table(&mut rng, rows_in, domain, nulls));
        let sources = [("big", vec!["big.parquet".to_owned()])];
        let mut t = parquet_files(dir.path(), &sources, true, &rt);
        for q in TOP_N {
            configured(&mut t, MODES[0].1);
            let off = rows(&run(&t.plan_sql(q).unwrap()).0);
            configured(&mut t, MODES[1].1);
            let plan = t.plan_sql(q).unwrap();
            prop_assert!(plan.to_string().contains("bound #"), "{}:\n{}", q, plan);
            prop_assert_eq!(&rows(&run(&plan).0), &off, "{}:\n{}", q, plan);
        }
    }
}

/// A bound on a boolean, date or timestamp key drops only rows the top-N
/// would drop itself, NULLs on either side included.
#[test]
fn a_top_n_bound_on_booleans_dates_and_timestamps_changes_no_result() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let rows_in = 1500_i32;
    let key = |i: i32| ((i * 37) % 11 != 0).then_some((i * 37) % 200);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(
            (0..rows_in)
                .map(|i| key(i).map(|k| k % 3 == 0))
                .collect::<BooleanArray>(),
        ),
        Arc::new((0..rows_in).map(key).collect::<Date32Array>()),
        Arc::new(
            (0..rows_in)
                .map(|i| key(i).map(|k| i64::from(k) * 1_000_000))
                .collect::<TimestampMicrosecondArray>()
                .with_timezone("UTC"),
        ),
        Arc::new((0..rows_in).collect::<Int32Array>()),
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("d", DataType::Date32, true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("v", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    write(dir.path(), "big.parquet", &batch);
    let sources = [("big", vec!["big.parquet".to_owned()])];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    for column in ["b", "d", "ts"] {
        for order in ["", " NULLS LAST", " DESC", " DESC NULLS FIRST"] {
            let q = format!("SELECT {column}, v FROM big ORDER BY {column}{order}, v LIMIT 5");
            configured(&mut t, MODES[0].1);
            let off = rows(&run(&t.plan_sql(&q).unwrap()).0);
            configured(&mut t, MODES[1].1);
            let plan = t.plan_sql(&q).unwrap();
            assert!(plan.to_string().contains("bound #"), "{q}:\n{plan}");
            assert_eq!(rows(&run(&plan).0), off, "{q}:\n{plan}");
        }
    }
}

/// The bound prunes a clustered key's row groups, and isn't planned where it
/// could change a result.
#[test]
fn a_top_n_bound_prunes_and_stays_away_from_what_it_could_change() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 7;
    let big = table(&mut rng, 4000, 4000, 0);
    let mut keys: Vec<i32> = big
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec();
    keys.sort_unstable();
    let mut cols = big.columns().to_vec();
    cols[0] = Arc::new(Int32Array::from(keys));
    let big = RecordBatch::try_new(big.schema(), cols).unwrap();
    write(dir.path(), "big.parquet", &big);
    let sources = [("big", vec!["big.parquet".to_owned()])];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    configured(&mut t, &[]);
    let plan = t
        .plan_sql("SELECT k32, v FROM big ORDER BY k32 NULLS LAST LIMIT 3")
        .unwrap();
    let (_, c) = run(&plan);
    assert!(c.units_pruned + c.rows_dropped > 0, "{c:?}\n{plan}");
    // The key not selected: a column-only projection sits below the top-N.
    let plan = t
        .plan_sql("SELECT v FROM big ORDER BY k32 NULLS LAST LIMIT 3")
        .unwrap();
    assert!(plan.to_string().contains("bound #"), "{plan}");
    let (_, c) = run(&plan);
    assert!(c.units_pruned + c.rows_dropped > 0, "{c:?}\n{plan}");
    for q in [
        // ANSI division may raise: the filter must see every row.
        "SELECT k32, v FROM big WHERE 100 / v > 0 ORDER BY k32 LIMIT 3",
        // Dropped rows would move what `rand()` returns for later ones.
        "SELECT k32, v FROM big WHERE rand() < 2 ORDER BY k32 LIMIT 3",
        // The key is computed.
        "SELECT k32, v FROM big ORDER BY k32 + 1 LIMIT 3",
        "SELECT k32, v FROM big ORDER BY k32 LIMIT 0",
    ] {
        let plan = t.plan_sql(q).unwrap();
        assert!(!plan.to_string().contains("bound #"), "{q}:\n{plan}");
    }
    configured(&mut t, MODES[0].1);
    let plan = t
        .plan_sql("SELECT k32, v FROM big ORDER BY k32 LIMIT 3")
        .unwrap();
    assert!(!plan.to_string().contains("bound #"), "{plan}");
}

/// Bytes the scans read with runtime filters on and off, per query of a data
/// set (the variables of [`runtime_filter_bench`], one run of each mode): the
/// results must agree, and the queries in `KRISHIV_RF_BENCH_FEWER` must read
/// fewer bytes with filters on (P2-T058's acceptance). Run with
/// `cargo test --release -p krishiv-exec --test planner runtime_filter_bytes -- --ignored --nocapture`.
#[test]
#[ignore = "needs a benchmark data set"]
fn runtime_filter_bytes() {
    let dir = std::env::var("KRISHIV_RF_BENCH_DIR").expect("KRISHIV_RF_BENCH_DIR");
    let suite = std::env::var("KRISHIV_RF_BENCH_SUITE").unwrap_or_else(|_| "tpcds".to_owned());
    let fewer = std::env::var("KRISHIV_RF_BENCH_FEWER").unwrap_or_default();
    let fewer: Vec<&str> = fewer.split(',').filter(|q| !q.is_empty()).collect();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.ok()?.path();
            (p.extension()? == "parquet").then(|| p.file_stem()?.to_str().map(str::to_owned))?
        })
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut t = super::tpch::parquet_dir(Path::new(&dir), &names, true, &rt);
    let queries = super::tpch::root().join(format!("bench/queries/{suite}"));
    let mut files: Vec<_> = std::fs::read_dir(&queries)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "sql"))
        .collect();
    files.sort();
    if let Ok(only) = std::env::var("KRISHIV_RF_BENCH_QUERIES") {
        files.retain(|f| {
            only.split(',')
                .any(|q| f.file_stem().is_some_and(|s| s == q))
        });
    }
    let mib: usize = std::env::var("KRISHIV_RF_BENCH_MEMORY_MIB")
        .ok()
        .and_then(|m| m.parse().ok())
        .unwrap_or(8192);
    let root = TreePool::new(&limited(mib << 20));
    let (mut mismatched, mut not_fewer) = (Vec::new(), Vec::new());
    println!("query|off MiB|on MiB|on/off");
    for f in files {
        let q = f.file_stem().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&f).unwrap();
        let mut run_mode = |on: bool| {
            configured(&mut t, MODES[usize::from(on)].1);
            let plan = t.plan_sql(&text).map_err(|e| e.to_string())?;
            let (out, query) = super::run_in(&plan, &root);
            let bytes: u64 = query
                .metrics()
                .operators
                .values()
                .flat_map(|e| &e.extra)
                .filter(|(name, _)| name.as_ref() == "scan_bytes")
                .map(|(_, v)| v.value().unwrap_or(0))
                .sum();
            Ok::<_, String>((sorted(&out.map_err(|e| e.to_string())?), bytes))
        };
        let (off, off_bytes, on, on_bytes) = match (run_mode(false), run_mode(true)) {
            (Ok((off, a)), Ok((on, b))) => (off, a, on, b),
            (Err(e), _) | (_, Err(e)) => {
                println!("{q}|not run: {}", e.lines().next().unwrap_or(""));
                continue;
            }
        };
        if on != off {
            mismatched.push(q.clone());
        }
        if fewer.contains(&q.as_str()) && on_bytes >= off_bytes {
            not_fewer.push(q.clone());
        }
        #[expect(clippy::cast_precision_loss, reason = "a report")]
        let (a, b) = (off_bytes as f64, on_bytes as f64);
        let m = f64::from(1 << 20);
        println!("{q}|{:.1}|{:.1}|{:.3}", a / m, b / m, b / a.max(1.0));
    }
    assert!(mismatched.is_empty(), "results differ: {mismatched:?}");
    assert!(not_fewer.is_empty(), "no fewer bytes: {not_fewer:?}");
}

/// The planned Bloom size of every runtime filter a join in `node`
/// publishes, with whether the join is partitioned.
fn bloom_sizes(node: &krishiv_exec::physical::PhysNode, out: &mut Vec<(bool, Option<u32>)>) {
    if let krishiv_exec::physical::PhysNode::HashJoin(j) = node {
        let partitioned = j.distribution == krishiv_exec::physical::JoinDistribution::Partitioned;
        out.extend(
            j.runtime_filters
                .iter()
                .map(|f| (partitioned, f.options.bloom_bytes)),
        );
    }
    for c in node.children() {
        bloom_sizes(c, out);
    }
}

/// A partitioned build's Bloom size is fixed at planning, so that its
/// partitions' filters merge (design P2-T177 §2.4); a broadcast build's
/// is not. On one worker the build sizes it for its keys, so results and
/// drops match the broadcast plan's.
#[test]
fn a_partitioned_build_plans_its_bloom_size() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 13;
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 40_000, 0));
    write(
        dir.path(),
        "small.parquet",
        &table(&mut rng, 600, 40_000, 0),
    );
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("small", vec!["small.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let q = "SELECT b.v FROM big b JOIN small s ON b.k64 = s.k64";
    let bloom = [
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
    ];
    let mut results = Vec::new();
    for (threshold, partitioned) in [("10m", false), ("-1", true)] {
        let mut mode = bloom.to_vec();
        mode.push(("spark.sql.autoBroadcastJoinThreshold", threshold));
        configured(&mut t, &mode);
        let plan = t.plan_sql(q).unwrap();
        let mut sizes = Vec::new();
        bloom_sizes(plan.plan.root(), &mut sizes);
        assert!(!sizes.is_empty(), "{plan}");
        for (p, size) in sizes {
            assert_eq!(p, partitioned, "{plan}");
            match size {
                // Sized for the build's estimate at a 1% false-positive rate.
                Some(bytes) => assert!(partitioned && bytes >= 32, "{bytes}\n{plan}"),
                None => assert!(!partitioned, "{plan}"),
            }
        }
        let (got, c) = run(&plan);
        results.push((sorted(&got), c.rows_dropped));
    }
    assert_eq!(results[0], results[1]);
}

/// `krishiv.runtimeFilter.bloom.atScale` (gap ledger §4 item 13):
/// a scan estimated at least 20x the build plans its Bloom filter past a
/// lower `bloom.maxItems`; a scan below that ratio keeps the cap; results
/// never change; left on by default, an explicitly set cap still binds.
/// Caps are scaled down: a 100-key cap, builds of 150 (probe 4,000 rows:
/// 26x) and 600 rows (6.7x).
#[test]
fn bloom_at_scale_raises_the_cap_only_for_a_large_probe() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut rng = 31;
    write(dir.path(), "big.parquet", &table(&mut rng, 4000, 40_000, 0));
    write(dir.path(), "few.parquet", &table(&mut rng, 150, 40_000, 0));
    write(dir.path(), "many.parquet", &table(&mut rng, 600, 40_000, 0));
    let sources = [
        ("big", vec!["big.parquet".to_owned()]),
        ("few", vec!["few.parquet".to_owned()]),
        ("many", vec!["many.parquet".to_owned()]),
    ];
    let mut t = parquet_files(dir.path(), &sources, true, &rt);
    let base: &[(&str, &str)] = &[
        ("krishiv.runtimeFilter.bloom.minApplicationRows", "0"),
        ("krishiv.runtimeFilter.inList.maxValues", "0"),
        ("krishiv.runtimeFilter.exactSet.maxValues", "0"),
        ("krishiv.runtimeFilter.bloom.maxItems", "100"),
        ("krishiv.runtimeFilter.adaptive.maxPassPercent", "100"),
        // On by default; the "off" plans turn it off.
        ("krishiv.runtimeFilter.bloom.atScale", "false"),
    ];
    let on = ("krishiv.runtimeFilter.bloom.atScale", "true");
    for (build, at_scale) in [("few", true), ("many", false)] {
        let q = format!("SELECT b.v FROM big b JOIN {build} s ON b.k64 = s.k64");
        configured(&mut t, MODES[0].1);
        let want = sorted(&run(&t.plan_sql(&q).unwrap()).0);
        configured(&mut t, base);
        let off = t.plan_sql(&q).unwrap();
        assert!(!off.to_string().contains("(bloom)"), "{off}");
        let mut mode = base.to_vec();
        mode.push(on);
        configured(&mut t, &mode);
        let plan = t.plan_sql(&q).unwrap();
        assert_eq!(
            plan.to_string().contains("(bloom)"),
            at_scale,
            "{build}\n{plan}"
        );
        let (got, c) = run(&plan);
        assert_eq!(sorted(&got), want, "{build}");
        if at_scale {
            // The Bloom filter holds the build's keys: it drops rows the
            // range keeps.
            let (_, c_off) = run(&off);
            assert!(c.rows_dropped > c_off.rows_dropped, "{c:?} {c_off:?}");
        }
    }
    // On by default (not set): the explicitly set 100-key cap still binds.
    let defaulted: Vec<_> = base.iter().copied().filter(|(k, _)| *k != on.0).collect();
    configured(&mut t, &defaulted);
    let q = "SELECT b.v FROM big b JOIN few s ON b.k64 = s.k64";
    let plan = t.plan_sql(q).unwrap();
    assert!(!plan.to_string().contains("(bloom)"), "{plan}");
}
