// SPDX-License-Identifier: Apache-2.0

//! E14, shuffle part: the codec of the shuffle frames, on several networks (queries) and by column type (frames).

use std::hint::black_box;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use krishiv_shuffle::codec::{self, Codec};
use krishiv_shuffle::frame;

use super::*;

const CODECS: [&str; 3] = ["none", "lz4", "zstd:1"];

/// The CPU seconds a process has used.
fn cpu_seconds(process: &Process) -> f64 {
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", process.child.id())).unwrap();
    // The name, in brackets, may have spaces; user and system time are fields 14 and 15.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    let ticks: f64 = fields[11..13]
        .iter()
        .map(|t| t.parse::<f64>().unwrap())
        .sum();
    // USER_HZ is 100 on every Linux this runs on.
    ticks / 100.0
}

/// The sum of a number over events.
fn total(events: &[serde_json::Value], field: &str) -> u64 {
    events.iter().map(|e| e[field].as_u64().unwrap()).sum()
}

/// Four queries for each codec on each network.
#[test]
#[ignore = "larger data: experiment.sh e14"]
fn exp_e14_queries() {
    let mut run = Run::new("e14");
    let networks = std::env::var("KRISHIV_PROTO_TEST_NETWORKS")
        .unwrap_or_else(|_| "free,10,25,1.25,store".into());
    let store = std::env::var("KRISHIV_PROTO_TEST_STORE");
    let queries = ["q03", "q05", "q18", "q21"];
    let mut answers: Vec<Vec<String>> = Vec::new();
    for repetition in 0..repeats() {
        // The arms take turns, so a change of the machine meets all of them.
        for network in networks.split(',') {
            for turn in 0..CODECS.len() {
                let codec = CODECS[(turn + repetition) % CODECS.len()];
                let mut options = vec!["--shuffle-codec", codec];
                let mut leader_options = Vec::new();
                match network {
                    "free" => {}
                    "store" => {
                        let store = store.as_deref().expect("KRISHIV_PROTO_TEST_STORE");
                        options.extend(["--shuffle-store", store]);
                        leader_options = vec!["--shuffle-store", store];
                    }
                    gbit => options.extend(["--link-gbit", gbit]),
                }
                let root = tempfile::tempdir().unwrap();
                let (leader, address) = leader(root.path(), "leader", &leader_options);
                let mut cluster =
                    Cluster::with_leader(root, leader, address, WORKERS, &[], &options);
                if answers.is_empty() {
                    answers = queries.map(|q| answer(&cluster.client, q).0).to_vec();
                }
                let arm = format!("{network}, {codec}");
                for (name, want) in queries.iter().zip(&answers) {
                    let before: f64 = cluster.workers.iter().map(cpu_seconds).sum();
                    let seconds = timed(&mut run, &arm, &mut cluster, name, want);
                    let released: Vec<_> = cluster
                        .workers
                        .iter_mut()
                        .map(|w| w.event("released"))
                        .collect();
                    let after: f64 = cluster.workers.iter().map(cpu_seconds).sum();
                    let [raw, stored, gets] = ["shuffle_raw", "shuffle_stored", "gets"]
                        .map(|field| total(&released, field));
                    run.measured(serde_json::json!({
                        "network": network, "codec": codec, "query": name, "repetition": repetition,
                        "seconds": seconds, "cpu_seconds": after - before, "shuffle_raw": raw,
                        "shuffle_stored": stored, "frames": total(&released, "frames"),
                        "frames_kept_raw": total(&released, "frames_kept_raw"),
                        "sent": total(&released, "sent"), "received": total(&released, "received"),
                        "gets": gets,
                    }));
                    if codec != "none" {
                        run.happened(&format!("{arm}, {name}: smaller"), stored < raw, stored);
                    }
                    if network == "store" {
                        let direct: usize = cluster
                            .workers
                            .iter()
                            .map(|w| count(w, "read_without_object"))
                            .sum();
                        run.happened(
                            &format!("{arm}, {name}: read from objects"),
                            gets > 0 && direct == 0,
                            serde_json::json!({ "gets": gets, "direct": direct }),
                        );
                    }
                }
            }
        }
    }
    run.end();
}

/// The first rows of a table as one batch.
fn first_rows(table: &str, rows: usize) -> RecordBatch {
    let dir = PathBuf::from(std::env::var_os("KRISHIV_PROTO_DATA").unwrap());
    let file = std::fs::File::open(dir.join(format!("{table}.parquet"))).unwrap();
    let batches: Vec<_> =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .with_batch_size(1 << 16)
            .with_limit(rows)
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect();
    arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// The frame bodies of these columns, as a map task that deals `batch` to `partitions` cuts them.
fn bodies(batch: &RecordBatch, partitions: usize) -> Vec<Vec<u8>> {
    let mut dealt = vec![Vec::new(); partitions];
    for row in 0..u32::try_from(batch.num_rows()).unwrap() {
        // Rows of one order follow each other in the file; a shuffle by another key scatters them.
        let hash = u64::from(row).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        dealt[usize::try_from(hash).unwrap() % partitions].push(row);
    }
    // A frame has 8,192 rows or 1 MiB, whichever is less.
    let width = (batch.get_array_memory_size() / batch.num_rows()).max(1);
    let rows = (1_usize << 20).div_ceil(width).min(8192);
    let mut out = Vec::new();
    for rows in dealt.iter().flat_map(|part| part.chunks(rows)) {
        let rows = UInt32Array::from(rows.to_vec());
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|c| arrow_select::take::take(c, &rows, None).unwrap())
            .collect();
        let frame = RecordBatch::try_new(batch.schema(), columns).unwrap();
        out.push(frame::batch_body(&frame).unwrap());
    }
    out
}

/// The shortest time of three runs of `f` over all of `items`, and what the last run gave.
fn fastest<T, R>(items: &[T], f: impl Fn(&T) -> R) -> (f64, Vec<R>) {
    let mut best = f64::INFINITY;
    let mut out = Vec::new();
    for _ in 0..3 {
        out.clear();
        let start = Instant::now();
        out.extend(items.iter().map(|item| black_box(f(item))));
        best = best.min(start.elapsed().as_secs_f64());
    }
    (best, out)
}

/// Sizes and speeds of the codecs by column type, and what each limit for keeping a frame raw would do.
#[test]
#[ignore = "larger data: experiment.sh e14-codecs"]
fn exp_e14_codecs() {
    let mut run = Run::new("e14-codecs");
    let lineitem = first_rows("lineitem", 2_000_000);
    let orders = first_rows("orders", 2_000_000);
    let sets: [(&str, &RecordBatch, &[&str]); 8] = [
        ("integer key", &lineitem, &["l_orderkey"]),
        ("integer key without order", &lineitem, &["l_partkey"]),
        ("decimal", &lineitem, &["l_extendedprice", "l_discount"]),
        ("date", &lineitem, &["l_shipdate"]),
        ("short string", &lineitem, &["l_returnflag", "l_shipmode"]),
        ("text", &lineitem, &["l_comment"]),
        (
            "join input",
            &lineitem,
            &["l_orderkey", "l_suppkey", "l_extendedprice", "l_discount"],
        ),
        (
            "orders",
            &orders,
            &["o_orderkey", "o_custkey", "o_orderdate", "o_shippriority"],
        ),
    ];
    for (set, table, columns) in sets {
        let indices: Vec<usize> = columns
            .iter()
            .map(|c| table.schema().index_of(c).unwrap())
            .collect();
        let batch = table.project(&indices).unwrap();
        for partitions in [32, 200] {
            let bodies = bodies(&batch, partitions);
            let raw: usize = bodies.iter().map(Vec::len).sum();
            for name in &CODECS[1..] {
                let codec: Codec = name.parse().unwrap();
                let (pack, packed) = fastest(&bodies, |b| codec::pack(codec, b).unwrap().unwrap());
                let (unpack, back) = fastest(&packed, |p| codec::unpack(codec.code(), p).unwrap());
                run.check(
                    &format!("{set}, {partitions}, {name}: same"),
                    back == bodies,
                    raw,
                );
                let limits: Vec<_> = [0, 5, 10, 20]
                    .map(|percent| {
                        let kept = |(b, p): &(&Vec<u8>, &Vec<u8>)| {
                            p.len() * 100 > b.len() * (100 - percent)
                        };
                        let pairs = || bodies.iter().zip(&packed);
                        let stored: usize = pairs()
                            .map(|pair| {
                                if kept(&pair) {
                                    pair.0.len()
                                } else {
                                    pair.1.len()
                                }
                            })
                            .sum();
                        serde_json::json!({
                            "save_percent": percent, "stored": stored,
                            "kept_raw": pairs().filter(kept).count(),
                        })
                    })
                    .to_vec();
                #[expect(clippy::cast_precision_loss, reason = "sizes under 2^52")]
                let (size, stored) = (
                    raw as f64,
                    packed.iter().map(Vec::len).sum::<usize>() as f64,
                );
                run.measured(serde_json::json!({
                    "set": set, "partitions": partitions, "codec": name, "frames": bodies.len(),
                    "raw": raw, "ratio": size / stored, "pack_mb_per_second": size / pack / 1e6,
                    "unpack_mb_per_second": size / unpack / 1e6, "limits": limits,
                }));
            }
        }
    }
    run.end();
}
