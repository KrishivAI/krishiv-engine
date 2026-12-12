// SPDX-License-Identifier: Apache-2.0
//! RACE-1 harness: one process = one Spark-job-like write or read of a directory.
//!
//! `race_writer write PATH RUN ROWS SLEEP_MS MODE PROTOCOL` writes `ROWS` rows `(run, id)` with
//! `df.write.mode(MODE).parquet(PATH)`; a UDF sleeps `SLEEP_MS` once while the write is in flight.
//! `race_writer read PATH` prints `run=count` for what Krishiv reads.
//! S3: set `KR_S3_ENDPOINT` (and `KR_S3_KEY`/`KR_S3_SECRET`) and use an `s3a://` path.
#![expect(clippy::unwrap_used, clippy::print_stdout, reason = "test harness")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array};
use futures::executor::block_on;
use krishiv_session::{
    ArgField, InvokeContext, ReturnField, ScalarUdf, Session, Signature, UdfArg, UdfError,
    UdfInputType,
};
use krishiv_types::DataType;

#[derive(Debug)]
struct Slow {
    ms: u64,
    done: AtomicBool,
}

impl ScalarUdf for Slow {
    fn name(&self) -> &str {
        "slow"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &Signature {
        use std::sync::OnceLock;
        static SIG: OnceLock<Signature> = OnceLock::new();
        SIG.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Long)]))
    }
    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Long,
            nullable: false,
        })
    }
    fn invoke(&self, _: &[UdfArg<'_>], n: usize, _: &InvokeContext) -> Result<ArrayRef, UdfError> {
        if !self.done.swap(true, Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(self.ms));
        }
        Ok(Arc::new(Int64Array::from(vec![0_i64; n])) as ArrayRef)
    }
}

fn session(protocol: &str) -> Session {
    let mut b = Session::builder().config("krishiv.sql.files.commitProtocol", protocol);
    if let Ok(ep) = std::env::var("KR_S3_ENDPOINT") {
        b = b
            .config("fs.s3a.endpoint", ep)
            .config("fs.s3a.region", "us-east-1")
            .config("fs.s3a.path.style.access", "true")
            .config("fs.s3a.access.key", std::env::var("KR_S3_KEY").unwrap())
            .config("fs.s3a.secret.key", std::env::var("KR_S3_SECRET").unwrap());
    }
    b.build().unwrap()
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "write" => {
            let (path, run, rows, ms, mode, protocol) = (&a[2], &a[3], &a[4], &a[5], &a[6], &a[7]);
            let s = session(protocol);
            s.register_udf(Slow {
                ms: ms.parse().unwrap(),
                done: AtomicBool::new(false),
            })
            .unwrap();
            let df = block_on(s.sql(&format!(
                "SELECT {run} AS run, id + slow(id) AS id FROM range({rows})"
            )))
            .unwrap();
            let r = block_on(df.write().mode(mode).parquet(path));
            match r {
                Ok(_) => println!("WRITE run={run} ok"),
                Err(e) => println!("WRITE run={run} err {e}"),
            }
        }
        "read" => {
            let s = session("AUTO");
            let df = block_on(s.sql(&format!(
                "SELECT run, count(*) AS n, count(DISTINCT id) AS d FROM parquet.`{}` GROUP BY run ORDER BY run",
                a[2]
            )));
            match df.and_then(|df| block_on(df.collect())) {
                Ok(bs) => {
                    let mut out = Vec::new();
                    for b in bs {
                        for i in 0..b.num_rows() {
                            let g = |c: usize| {
                                arrow_cast::display::array_value_to_string(b.column(c), i).unwrap()
                            };
                            out.push(format!("run{}={}rows/{}distinct", g(0), g(1), g(2)));
                        }
                    }
                    println!("READ {}", if out.is_empty() { "empty".into() } else { out.join(" ") });
                }
                Err(e) => println!("READ err {e}"),
            }
        }
        _ => panic!("usage"),
    }
}
