// SPDX-License-Identifier: Apache-2.0
//! The `rate` source: Spark's refusals from the goldens, its ramp-up counts and row times, and replay.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_stream::sources::rate_per_second::RateSource;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

const GOLDEN: &str = include_str!("../../../tests/spark-golden/streaming/rate/spark-4.2.0.json");
const CREATED: i64 = 1_000_000;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

thread_local!(static NOW: Cell<i64> = const { Cell::new(CREATED) });

fn clock() -> i64 {
    NOW.with(Cell::get)
}

fn at(millis_after_creation: i64) {
    NOW.with(|now| now.set(CREATED + millis_after_creation));
}

fn now<T>(future: impl Future<Output = T>) -> T {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
    }
}

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn source(pairs: &[(&str, &str)]) -> TestResult<RateSource> {
    Ok(RateSource::try_new(SourceId(0), &options(pairs))?.with_clock(clock))
}

fn start(source: &RateSource) -> TestResult<Offsets> {
    at(0);
    let split = now(source.splits())?.pop().ok_or("no split")?;
    let offset = now(source.initial_offset(split.clone(), true))?;
    Ok(BTreeMap::from([(split, offset)]))
}

fn cut(source: &RateSource, from: &Offsets, millis: i64) -> TestResult<Offsets> {
    at(millis);
    Ok(now(source.latest_offset(from, &ReadLimit::All))?)
}

/// The epoch's `(value, micros after creation)` rows, sorted by value.
fn rows(source: &RateSource, from: &Offsets, to: &Offsets) -> TestResult<Vec<(i64, i64)>> {
    let mut rows = Vec::new();
    for (split, offset) in from {
        let units = now(source.read_units(split.clone(), offset.clone(), to.get(split).cloned()))?;
        for unit in units {
            let mut reader = now(source.reader(unit))?;
            while let SplitEvent::Data(batch) = now(reader.next())? {
                let data = batch.data();
                let times = data.column(0).as_primitive::<TimestampMicrosecondType>();
                let values = data.column(1).as_primitive::<Int64Type>();
                for row in 0..data.num_rows() {
                    rows.push((values.value(row), times.value(row) - CREATED * 1000));
                }
            }
            assert_eq!(&reader.position(), &to[split]);
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

#[test]
fn refusals_are_sparks() -> TestResult {
    let golden: serde_json::Value = serde_json::from_str(GOLDEN)?;
    for (id, pairs) in [
        ("rate-rows-per-second-zero", ("rowsPerSecond", "0")),
        ("rate-rows-per-second-text", ("rowsPerSecond", "abc")),
        ("rate-partitions-zero", ("numPartitions", "0")),
        ("rate-ramp-up-text", ("rampUpTime", "abc")),
    ] {
        let case = golden["cases"]
            .as_array()
            .ok_or("no cases")?
            .iter()
            .find(|c| c["id"] == id)
            .ok_or("no such golden case")?;
        let message = case["expected"]["error"]["message"]
            .as_str()
            .ok_or("no message")?;
        let error = RateSource::try_new(SourceId(0), &options(&[pairs]))
            .err()
            .ok_or("not refused")?
            .to_string();
        assert!(error.contains(message), "{id}: {error} lacks {message}");
    }
    assert!(RateSource::try_new(SourceId(0), &options(&[("rampUpTime", "-1s")])).is_err());
    let huge = options(&[
        ("rowsPerSecond", "9223372036854775807"),
        ("rampUpTime", "2s"),
    ]);
    let error = RateSource::try_new(SourceId(0), &huge)
        .err()
        .ok_or("not refused")?;
    assert!(
        error.to_string().contains("INCORRECT_RAMP_UP_RATE"),
        "{error}"
    );
    Ok(())
}

#[test]
fn each_second_holds_rows_per_second_spread_over_it() -> TestResult {
    let source = source(&[("ROWSPERSECOND", "4"), ("numPartitions", "3")])?;
    let zero = start(&source)?;
    assert!(rows(&source, &zero, &cut(&source, &zero, 999)?)?.is_empty());
    let two = cut(&source, &zero, 2_500)?;
    let expected: Vec<(i64, i64)> = (0..8).map(|v| (v, v * 250_000)).collect();
    assert_eq!(rows(&source, &zero, &two)?, expected);
    let three = cut(&source, &two, 3_000)?;
    let expected: Vec<(i64, i64)> = (8..12).map(|v| (v, v * 250_000)).collect();
    assert_eq!(rows(&source, &two, &three)?, expected);
    // A clock that went back holds the offset, and a replay reads the same rows.
    assert_eq!(cut(&source, &three, 1_000)?, three);
    assert_eq!(rows(&source, &two, &three)?, expected);
    Ok(())
}

/// Spark's own example: `rampUpTime = 4`, `rowsPerSecond = 10` counts 0 2 6 12 20 30 40.
#[test]
fn ramp_up_counts_are_sparks() -> TestResult {
    let source = source(&[("rowsPerSecond", "10"), ("rampUpTime", "4000ms")])?;
    let mut from = start(&source)?;
    let mut total = 0;
    for (second, end) in [(1, 2), (2, 6), (3, 12), (4, 20), (5, 30), (6, 40)] {
        let to = cut(&source, &from, second * 1000)?;
        total += rows(&source, &from, &to)?.len();
        assert_eq!(total, end, "second {second}");
        from = to;
    }
    Ok(())
}
