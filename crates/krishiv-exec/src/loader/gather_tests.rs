// SPDX-License-Identifier: Apache-2.0
//! Tests of a rank's loader over units held in memory.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringViewArray};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use krishiv_common::error::ErrorClass;
use krishiv_io::{StoreId, UnitCost, VersionToken};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;
use crate::error::{Result, internal};
use crate::executor::{ExecutorConfig, TokioExecutor};
use crate::physical::SplitFileRef;

/// Rows of the units: uneven, and one unit the filter left empty.
const UNIT_ROWS: [u64; 24] = [
    40, 7, 90, 33, 0, 61, 12, 55, 28, 40, 3, 77, 40, 19, 64, 31, 50, 8, 45, 22, 70, 16, 39, 58,
];

/// Row `r` of unit `u` is `u * 1000 + r`, given in batches of up to 13 rows
/// after a delay that differs from unit to unit.
#[derive(Debug, Clone, Copy, Default)]
struct FakeReader {
    /// This unit gives one row too many.
    long: Option<u32>,
    /// This unit gives one row too few.
    short: Option<u32>,
    /// This unit fails.
    broken: Option<u32>,
}

impl UnitReader for FakeReader {
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        let id = unit.group;
        if self.broken == Some(id) {
            return stream::once(async { Err(internal("broken unit".to_owned())) }).boxed();
        }
        let rows =
            unit.size.rows + u64::from(self.long == Some(id)) - u64::from(self.short == Some(id));
        let first = i64::from(id) * 1000;
        let values: Vec<i64> = (0..rows)
            .map(|r| first + i64::try_from(r).unwrap())
            .collect();
        let batches: Vec<Result<RecordBatch>> =
            values.chunks(13).map(|c| Ok(batch_of(c))).collect();
        let wait = std::time::Duration::from_micros(u64::from(id * 7 % 5) * 200);
        stream::once(async move {
            tokio::time::sleep(wait).await;
            stream::iter(batches)
        })
        .flatten()
        .boxed()
    }
}

fn batch_of(ids: &[i64]) -> RecordBatch {
    let text: StringViewArray = ids
        .iter()
        .map(|id| Some(format!("the text of row {id}")))
        .collect();
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids.to_vec())) as _),
        ("text", Arc::new(text) as _),
    ])
    .unwrap()
}

fn units() -> Arc<[LoaderUnit]> {
    (0_u32..)
        .zip(UNIT_ROWS)
        .map(|(group, rows)| LoaderUnit {
            kind: UnitKind::ParquetRowGroup,
            file: SplitFileRef {
                store: StoreId::new("file://"),
                path: "t/a.parquet".into(),
                size: 1,
                version: VersionToken::Immutable,
                modified_micros: None,
            },
            group,
            bytes: 0..1,
            group_rows: rows,
            size: UnitSize {
                rows,
                bytes: rows * 8,
                decoded_bytes: rows * 8,
            },
        })
        .collect()
}

fn settings(shuffle: bool, epoch_end: EpochEnd) -> OrderSettings {
    OrderSettings {
        global_batch: 32,
        lanes: 4,
        window_units: 2,
        seed: 42,
        shuffle,
        epoch_end,
    }
}

fn order(shuffle: bool, epoch_end: EpochEnd) -> Arc<EpochOrder> {
    Arc::new(EpochOrder::new(&UNIT_ROWS, &settings(shuffle, epoch_end), 1).unwrap())
}

/// The ids `lanes` give to `step`, from the order alone.
fn expected(order: &EpochOrder, lanes: impl Iterator<Item = u32>, step: u64) -> Vec<i64> {
    let mut out = Vec::new();
    for lane in lanes {
        for slice in order.lane_step(lane, step) {
            let rows: Vec<i64> = order.windows(lane)[slice.window]
                .units
                .iter()
                .flat_map(|&u| {
                    (0..UNIT_ROWS[u as usize])
                        .map(move |r| i64::from(u) * 1000 + i64::try_from(r).unwrap())
                })
                .collect();
            let places = order.row_order(lane, slice.window).unwrap();
            out.extend(
                slice
                    .places
                    .map(|p| rows[places.as_ref().map_or(p, |o| o[p as usize]) as usize]),
            );
        }
    }
    out
}

fn pool(limit: Option<usize>) -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit,
        spill_scratch_reserve: 0,
        resident_guard: false,
        quantum: 1,
        ..MemoryConfig::default()
    })
}

fn loader(
    reader: FakeReader,
    (rank, ranks): (u32, u32),
    threads: u32,
    pool: &Arc<dyn MemoryPool>,
) -> Result<RankLoader> {
    let executor = TokioExecutor::new(&ExecutorConfig {
        compute_threads: threads as usize,
        ..ExecutorConfig::default()
    })?;
    RankLoader::new(
        units(),
        4,
        rank,
        RankShape {
            ranks,
            decode_threads: threads,
            prefetch_batches: 2,
        },
        Arc::new(reader),
        executor,
        Arc::clone(pool),
    )
}

async fn ids(steps: &mut Steps) -> Result<Vec<(u64, Vec<i64>)>> {
    let mut out = Vec::new();
    while let Some(step) = steps.next().await? {
        let ids = step.batch.column(0).as_primitive::<Int64Type>();
        let text = step.batch.column(1).as_string_view();
        for (id, text) in ids.values().iter().zip(text) {
            assert_eq!(text.unwrap(), format!("the text of row {id}"));
        }
        assert!(step.reservation.size() > 0);
        out.push((step.step, ids.values().to_vec()));
    }
    Ok(out)
}

/// Tasks are aborted, not joined: their memory comes back shortly after.
async fn emptied(pool: &Arc<dyn MemoryPool>) {
    for _ in 0..500 {
        if pool.reserved() == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{} bytes are still reserved", pool.reserved());
}

#[tokio::test]
async fn every_rank_count_and_thread_count_gives_the_order() {
    for (shuffle, end) in [
        (true, EpochEnd::Drop),
        (false, EpochEnd::Drop),
        (true, EpochEnd::Pad),
    ] {
        let order = order(shuffle, end);
        assert!(order.steps() > 10);
        for ranks in [1, 2, 4] {
            for threads in [1, 4, 24] {
                for rank in 0..ranks {
                    let pool = pool(None);
                    let loader = loader(FakeReader::default(), (rank, ranks), threads, &pool);
                    let mut steps = loader.unwrap().steps(Arc::clone(&order), 0);
                    let got = ids(&mut steps).await.unwrap();
                    let want: Vec<_> = (0..order.steps())
                        .map(|s| {
                            let lanes = (0..4).filter(|l| l % ranks == rank);
                            (s, expected(&order, lanes, s))
                        })
                        .collect();
                    assert_eq!(got, want, "rank {rank} of {ranks}, {threads} threads");
                    drop(steps);
                    emptied(&pool).await;
                }
            }
        }
    }
}

/// The rows of a rank never take more than the bound a user is told before the
/// run. The sizes are counted as a plan counts them.
#[tokio::test]
async fn an_epoch_stays_within_the_memory_bound() {
    let mut units = units().to_vec();
    let costs = vec![UnitCost::default(); units.len()];
    let reader = FakeReader::default();
    count_rows(&reader, &mut units, true, 4, pool(None))
        .await
        .unwrap();
    measure_units(&reader, &mut units, &costs, true, 4, pool(None))
        .await
        .unwrap();
    let sizes: Vec<UnitSize> = units.iter().map(|u| u.size).collect();
    let order = order(true, EpochEnd::Drop);
    for (ranks, threads) in [(1, 1), (1, 24), (2, 4), (4, 1), (4, 24)] {
        let shape = RankShape {
            ranks,
            decode_threads: threads,
            prefetch_batches: 2,
        };
        let bound = MemoryBound::new(&sizes, &settings(true, EpochEnd::Drop), &shape).unwrap();
        for rank in 0..ranks {
            let pool = pool(None);
            let loader = loader(FakeReader::default(), (rank, ranks), threads, &pool).unwrap();
            let steps = ids(&mut loader.steps(Arc::clone(&order), 0)).await.unwrap();
            assert_eq!(steps.len() as u64, order.steps());
            let peak = pool.peak_reserved() as u64;
            assert!(
                peak > 0 && peak <= bound.total(),
                "rank {rank} of {ranks}, {threads} threads: {peak} bytes, {bound:?}"
            );
        }
    }
}

/// Units of one flag a row, each given as one batch.
#[derive(Debug)]
struct FlagReader;

impl UnitReader for FlagReader {
    fn read(&self, unit: &LoaderUnit) -> BoxStream<'static, Result<RecordBatch>> {
        let flags: BooleanArray = (0..unit.size.rows).map(|r| Some(r % 3 == 0)).collect();
        let batch = RecordBatch::try_from_iter([("flag", Arc::new(flags) as _)]).unwrap();
        stream::iter([Ok(batch)]).boxed()
    }
}

/// Of rows narrower than the 16 bytes that say where a row is, the list of
/// places is the larger part.
#[tokio::test]
async fn narrow_rows_stay_within_the_memory_bound() {
    const ROWS: u64 = 8_192;
    let mut units = units()[..8].to_vec();
    for unit in &mut units {
        unit.group_rows = ROWS;
        unit.size.rows = ROWS;
    }
    let costs = vec![UnitCost::default(); units.len()];
    count_rows(&FlagReader, &mut units, true, 1, pool(None))
        .await
        .unwrap();
    measure_units(&FlagReader, &mut units, &costs, true, 1, pool(None))
        .await
        .unwrap();
    let sizes: Vec<UnitSize> = units.iter().map(|u| u.size).collect();
    let settings = OrderSettings {
        global_batch: ROWS,
        lanes: 1,
        window_units: 1,
        seed: 42,
        shuffle: false,
        epoch_end: EpochEnd::Drop,
    };
    let shape = RankShape {
        ranks: 1,
        decode_threads: 1,
        prefetch_batches: 1,
    };
    let bound = MemoryBound::new(&sizes, &settings, &shape).unwrap();
    let order = Arc::new(EpochOrder::new(&[ROWS; 8], &settings, 1).unwrap());
    let pool = pool(None);
    let executor = TokioExecutor::new(&ExecutorConfig {
        compute_threads: 1,
        ..ExecutorConfig::default()
    })
    .unwrap();
    let loader = RankLoader::new(
        units.into(),
        1,
        0,
        shape,
        Arc::new(FlagReader),
        executor,
        Arc::clone(&pool),
    )
    .unwrap();
    let mut steps = loader.steps(Arc::clone(&order), 0);
    let mut rows = 0;
    while let Some(step) = steps.next().await.unwrap() {
        rows += step.batch.num_rows() as u64;
    }
    assert_eq!(rows, 8 * ROWS);
    let peak = pool.peak_reserved() as u64;
    assert!(
        peak > bound.total() - bound.places && peak <= bound.total(),
        "{peak} bytes, {bound:?}"
    );
}

#[tokio::test]
async fn it_resumes_at_every_step() {
    let order = order(true, EpochEnd::Drop);
    let pool = pool(None);
    let loader = loader(FakeReader::default(), (1, 2), 4, &pool).unwrap();
    let all = ids(&mut loader.steps(Arc::clone(&order), 0)).await.unwrap();
    for first in 0..=order.steps() {
        let rest = ids(&mut loader.steps(Arc::clone(&order), first)).await;
        assert_eq!(rest.unwrap(), all[usize::try_from(first).unwrap()..]);
    }
}

#[tokio::test]
async fn it_resumes_on_another_rank_count() {
    let order = order(true, EpochEnd::Drop);
    let pool = pool(None);
    let first = order.steps() / 2;
    for ranks in [1, 2, 4] {
        for rank in 0..ranks {
            let loader = loader(FakeReader::default(), (rank, ranks), 4, &pool).unwrap();
            let rest = ids(&mut loader.steps(Arc::clone(&order), first)).await;
            let want: Vec<_> = (first..order.steps())
                .map(|s| {
                    let lanes = (0..4).filter(|l| l % ranks == rank);
                    (s, expected(&order, lanes, s))
                })
                .collect();
            assert_eq!(rest.unwrap(), want, "rank {rank} of {ranks}");
        }
    }
}

#[tokio::test]
async fn a_unit_with_other_rows_than_planned_is_an_error() {
    let order = order(true, EpochEnd::Drop);
    for reader in [
        FakeReader {
            long: Some(2),
            ..FakeReader::default()
        },
        FakeReader {
            short: Some(2),
            ..FakeReader::default()
        },
    ] {
        let pool = pool(None);
        let loader = loader(reader, (0, 1), 4, &pool).unwrap();
        let mut steps = loader.steps(Arc::clone(&order), 0);
        let error = ids(&mut steps).await.unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivMlLoaderUnitChanged,
            "{error}"
        );
        assert!(error.to_string().contains("row group 2"), "{error}");
        // It ended with the error.
        assert!(steps.next().await.unwrap().is_none());
        drop(steps);
        emptied(&pool).await;
    }
}

#[tokio::test]
async fn a_failed_read_and_a_full_pool_stop_the_loader() {
    let order = order(true, EpochEnd::Drop);
    let broken = FakeReader {
        broken: Some(11),
        ..FakeReader::default()
    };
    let unlimited = pool(None);
    let mut steps = loader(broken, (0, 1), 4, &unlimited)
        .unwrap()
        .steps(Arc::clone(&order), 0);
    let error = ids(&mut steps).await.unwrap_err();
    assert!(error.to_string().contains("broken unit"), "{error}");
    drop(steps);
    emptied(&unlimited).await;

    let small = pool(Some(2048));
    let mut steps = loader(FakeReader::default(), (0, 1), 4, &small)
        .unwrap()
        .steps(order, 0);
    ids(&mut steps).await.unwrap_err();
    drop(steps);
    emptied(&small).await;
}

#[tokio::test]
async fn dropping_the_steps_midway_gives_the_memory_back() {
    let pool = pool(None);
    let loader = loader(FakeReader::default(), (0, 1), 4, &pool).unwrap();
    let mut steps = loader.steps(order(true, EpochEnd::Drop), 0);
    let first = steps.next().await.unwrap().unwrap();
    assert_eq!(first.step, 0);
    drop((first, steps));
    emptied(&pool).await;
}

#[test]
fn a_rank_outside_the_shape_is_refused() {
    let error = loader(FakeReader::default(), (2, 2), 1, &pool(None)).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivMlLoaderInvalidArgument
    );
}
