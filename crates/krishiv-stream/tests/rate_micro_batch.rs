// SPDX-License-Identifier: Apache-2.0
//! `rate-micro-batch` against the Spark 4.2.0 goldens in `tests/spark-golden/streaming/rate/` (S10b, P4-T022).

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use arrow_array::{Array, Int64Array, TimestampMicrosecondArray};
use krishiv_stream::sources::rate::RateMicroBatchSource;
use krishiv_stream::{ReadLimit, ReadUnit, SplitEvent, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde_json::Value;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

const GOLDEN: &str = include_str!("../../../tests/spark-golden/streaming/rate/spark-4.2.0.json");

/// The source never waits on I/O, so every future is ready when polled.
fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(out) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return out;
        }
    }
}

fn observed(id: &str) -> TestResult<Value> {
    let golden: Value = serde_json::from_str(GOLDEN)?;
    let cases = golden["cases"].as_array().ok_or("no cases")?;
    let case = cases.iter().find(|c| c["id"] == id).ok_or("no such case")?;
    Ok(case["observed"].clone())
}

fn source(options: &[(&str, &str)]) -> krishiv_exec::Result<RateMicroBatchSource> {
    let options: BTreeMap<String, String> = options
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    RateMicroBatchSource::try_new(SourceId(0), &options)
}

fn start(source: &RateMicroBatchSource) -> TestResult<Offsets> {
    let mut offsets = Offsets::new();
    for split in now(source.splits())? {
        let offset = now(source.initial_offset(split.clone(), true))?;
        offsets.insert(split, offset);
    }
    Ok(offsets)
}

fn units(source: &RateMicroBatchSource, from: &Offsets, to: &Offsets) -> TestResult<Vec<ReadUnit>> {
    let mut units = Vec::new();
    for (split, offset) in from {
        let end = to.get(split).cloned();
        units.extend(now(source.read_units(split.clone(), offset.clone(), end))?);
    }
    Ok(units)
}

/// `[timestamp in ms, value]` of every row of the units, sorted as the golden is.
fn rows(source: &RateMicroBatchSource, units: &[ReadUnit]) -> TestResult<Vec<[i64; 2]>> {
    let mut rows = Vec::new();
    for unit in units {
        let mut reader = now(source.reader(unit.clone()))?;
        loop {
            match now(reader.next())? {
                SplitEvent::Data(batch) => {
                    let data = batch.data();
                    let ts = data
                        .column(0)
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>();
                    let value = data.column(1).as_any().downcast_ref::<Int64Array>();
                    let (ts, value) = (ts.ok_or("timestamp column")?, value.ok_or("value column")?);
                    for i in 0..data.num_rows() {
                        rows.push([ts.value(i) / 1000, value.value(i)]);
                    }
                }
                SplitEvent::End => break,
                SplitEvent::Watermark(_) | SplitEvent::Idle => {}
            }
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

fn matches_golden(id: &str, options: &[(&str, &str)]) -> TestResult {
    let golden = observed(id)?;
    let source = source(options)?;
    let mut from = start(&source)?;
    for call in golden["calls"].as_array().ok_or("no calls")? {
        let to = now(source.latest_offset(&from, &ReadLimit::All))?;
        let got = rows(&source, &units(&source, &from, &to)?)?;
        let want: Vec<[i64; 2]> = serde_json::from_value(call["rows"].clone())?;
        assert_eq!(got, want, "{id}, batch {}", call["batchId"]);
        from = to;
    }
    Ok(())
}

fn fails_like_golden(id: &str, options: &[(&str, &str)]) -> TestResult {
    let golden = observed(id)?;
    let want = golden["error"]["message"].as_str().ok_or("no message")?;
    let error = source(options).err().ok_or("the options were accepted")?;
    assert!(
        error.to_string().contains(want),
        "{id}: {error} does not contain {want}"
    );
    Ok(())
}

#[test]
fn defaults() -> TestResult {
    matches_golden(
        "micro-batch-defaults",
        &[("rowsPerBatch", "3"), ("numPartitions", "1")],
    )
}

#[test]
fn start_and_advance() -> TestResult {
    matches_golden(
        "micro-batch-start-and-advance",
        &[
            ("rowsPerBatch", "4"),
            ("numPartitions", "1"),
            ("startTimestamp", "5000"),
            ("advanceMillisPerBatch", "250"),
        ],
    )
}

#[test]
fn two_partitions() -> TestResult {
    matches_golden(
        "micro-batch-partitions",
        &[("rowsPerBatch", "5"), ("numPartitions", "2")],
    )
}

#[test]
fn advance_zero() -> TestResult {
    matches_golden(
        "micro-batch-advance-zero",
        &[("rowsPerBatch", "1"), ("advanceMillisPerBatch", "0")],
    )
}

#[test]
fn rows_per_batch_is_required() -> TestResult {
    fails_like_golden("micro-batch-missing-rows-per-batch", &[])
}

#[test]
fn rows_per_batch_zero() -> TestResult {
    fails_like_golden("micro-batch-rows-per-batch-zero", &[("rowsPerBatch", "0")])
}

#[test]
fn partitions_zero() -> TestResult {
    fails_like_golden(
        "micro-batch-partitions-zero",
        &[("rowsPerBatch", "1"), ("numPartitions", "0")],
    )
}

#[test]
fn start_negative() -> TestResult {
    fails_like_golden(
        "micro-batch-start-negative",
        &[("rowsPerBatch", "1"), ("startTimestamp", "-1")],
    )
}

#[test]
fn a_replay_reads_the_same_units_and_rows() -> TestResult {
    let source = source(&[("rowsPerBatch", "5"), ("numPartitions", "2")])?;
    let from = start(&source)?;
    let to = now(source.latest_offset(&from, &ReadLimit::All))?;
    let first = units(&source, &from, &to)?;
    let first_rows = rows(&source, &first)?;
    now(source.latest_offset(&to, &ReadLimit::All))?;
    let again = units(&source, &from, &to)?;
    assert_eq!(again, first);
    assert_eq!(rows(&source, &again)?, first_rows);
    Ok(())
}

#[test]
fn is_replayable_and_commits_nothing_destructive() -> TestResult {
    let source = source(&[("rowsPerBatch", "1")])?;
    assert!(source.replayable());
    assert!(!source.committed_is_destructive());
    let names: Vec<String> = source
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["timestamp", "value"]);
    Ok(())
}

#[test]
fn the_largest_partition_count_makes_no_more_units_than_rows() -> TestResult {
    let source = source(&[("rowsPerBatch", "10"), ("numPartitions", "10000")])?;
    let from = start(&source)?;
    let to = now(source.latest_offset(&from, &ReadLimit::All))?;
    let units = units(&source, &from, &to)?;
    assert_eq!(units.len(), 10);
    assert_eq!(rows(&source, &units)?.len(), 10);
    Ok(())
}

#[test]
fn num_partitions_above_the_planner_limit_is_refused() {
    assert!(
        source(&[
            ("rowsPerBatch", "3000000000"),
            ("numPartitions", "20000000")
        ])
        .is_err()
    );
    assert!(
        source(&[
            ("rowsPerBatch", "9223372036854775807"),
            ("numPartitions", "2147483647")
        ])
        .is_err()
    );
    assert!(source(&[("rowsPerBatch", "10"), ("numPartitions", "10000")]).is_ok());
}
