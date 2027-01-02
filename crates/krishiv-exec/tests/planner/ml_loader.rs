// SPDX-License-Identifier: Apache-2.0
//! The ML data loader (ADR 0081) over real Parquet files: row groups of
//! different sizes, a filter that empties some of them, and the rows of every
//! step compared with the order computed from a plain read of the table.

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::loader::{
    EpochEnd, EpochOrder, LoaderUnit, MemoryBound, OrderSettings, PlanUnitReader, QueryContexts,
    RankLoader, RankShape, UnitReader, UnitSize, bind_units, count_rows, list_costs, list_units,
    measure_units,
};
use krishiv_exec::physical::{PhysNode, PhysicalPlan, SplitFileRef, WorkerContext};
use krishiv_exec::planner::{DefaultPlanner, PhysicalPlanner as _, PlanningContext};
use krishiv_exec::{
    ExecConfig, Executor, ExecutorConfig, QueryContext, QueryId, TokioExecutor, WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{FileFormat as _, FileRef, FormatOptions, IoConfig, IoContext, StoreId, UnitCost};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::ObjectStoreExt as _;
use object_store::local::LocalFileSystem;

use super::tpch::{Order, Tpch, parquet_files_io};

/// Files as `(name, first id, rows, rows per row group)`.
const FILES: [(&str, i64, i64, usize); 4] = [
    ("a.parquet", 0, 1_000, 90),
    ("b.parquet", 1_000, 700, 37),
    ("c.parquet", 1_700, 5, 1_000),
    ("d.parquet", 1_705, 1_200, 400),
];

/// Drops every row of ids 90 to 269 (two whole row groups of `a.parquet`),
/// and one row in seven elsewhere.
const FILTERED: &str =
    "SELECT id, id * 2 AS twice, s FROM t WHERE (id < 90 OR id >= 270) AND id % 7 <> 3";

fn kept(id: i64) -> bool {
    !(90..270).contains(&id) && id % 7 != 3
}

fn write_file(dir: &Path, (name, first, rows, group): (&str, i64, i64, usize)) {
    let ids: Vec<i64> = (first..first + rows).collect();
    let text: Vec<String> = ids.iter().map(|id| format!("row number {id}")).collect();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as _),
        ("s", Arc::new(StringArray::from(text)) as _),
    ])
    .unwrap();
    write_batch(&dir.join(name), &batch, group, None);
}

/// Writes `batch` in row groups of `group` rows, and with `page` in plain
/// pages of as many rows.
fn write_batch(path: &Path, batch: &RecordBatch, group: usize, page: Option<usize>) {
    let options = FormatOptions::defaults(ParquetFormat.options());
    let mut encoder = ParquetFormat::encoder_with(&batch.schema(), &options, |p| {
        let p = p.set_max_row_group_row_count(Some(group));
        match page {
            None => p,
            Some(rows) => p
                .set_dictionary_enabled(false)
                .set_write_batch_size(rows)
                .set_data_page_row_count_limit(rows),
        }
    })
    .unwrap();
    encoder.write(batch).unwrap();
    let mut bytes = Vec::new();
    while let Some(b) = encoder.take_bytes() {
        bytes.extend_from_slice(&b);
    }
    bytes.extend_from_slice(&encoder.finish().unwrap().tail);
    std::fs::write(path, bytes).unwrap();
}

struct Table {
    dir: tempfile::TempDir,
    rt: tokio::runtime::Runtime,
    tables: Tpch,
    io: IoContext,
}

impl Table {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for file in FILES {
            write_file(dir.path(), file);
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        let names = FILES.iter().map(|f| f.0.to_owned()).collect();
        let sources = [("t", names)];
        let (tables, io) =
            parquet_files_io(dir.path(), &sources, true, &[], IoConfig::default(), &rt);
        Self {
            dir,
            rt,
            tables,
            io,
        }
    }

    /// The files as listed now, last name first.
    fn files(&self) -> Vec<SplitFileRef> {
        let store = LocalFileSystem::new_with_prefix(self.dir.path()).unwrap();
        FILES
            .iter()
            .rev()
            .map(|f| {
                let meta = self.rt.block_on(store.head(&f.0.into())).unwrap();
                SplitFileRef::from_file_ref(&FileRef::from_meta(StoreId::new("file://"), &meta))
            })
            .collect()
    }

    fn units(&self) -> Vec<LoaderUnit> {
        let options = FormatOptions::defaults(ParquetFormat.options());
        self.rt
            .block_on(list_units(&self.io, &ParquetFormat, &options, self.files()))
            .unwrap()
    }

    /// What the scan of `reader` holds for each of `units`.
    fn costs(&self, units: &[LoaderUnit], reader: &PlanUnitReader) -> Vec<UnitCost> {
        let options = FormatOptions::defaults(ParquetFormat.options());
        let request = reader.file_request().unwrap();
        self.rt
            .block_on(list_costs(
                &self.io,
                &ParquetFormat,
                &options,
                units,
                &request,
            ))
            .unwrap()
    }

    /// Counts and measures `units` as a plan does.
    fn size(
        &self,
        units: &mut [LoaderUnit],
        reader: &PlanUnitReader,
        filtered: bool,
        at_once: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<(), KrishivError> {
        let count = count_rows(reader, units, filtered, at_once, Arc::clone(pool));
        self.rt.block_on(count)?;
        let costs = self.costs(units, reader);
        let measure = measure_units(reader, units, &costs, filtered, at_once, Arc::clone(pool));
        self.rt.block_on(measure)
    }

    fn reader(
        &self,
        sql: &str,
        executor: &Arc<dyn Executor>,
        pool: &Arc<dyn MemoryPool>,
        ordered: bool,
    ) -> PlanUnitReader {
        let plan = self.tables.optimized(sql, Order::Statistics).unwrap();
        let cx = PlanningContext::new(
            Arc::clone(&self.tables.tables) as _,
            Arc::clone(&self.tables.config),
        );
        let plan: PhysicalPlan = DefaultPlanner.plan(&plan, &cx).unwrap();
        let mut scans = Vec::new();
        let mut stack = vec![plan.root()];
        while let Some(node) = stack.pop() {
            if let PhysNode::Scan(scan) = node {
                scans.push(scan.id);
            }
            stack.extend(node.children());
        }
        assert_eq!(scans.len(), 1);
        let mut config = Config::new();
        if ordered {
            config.set("krishiv.deterministicOrder", "true").unwrap();
        }
        let config = ExecConfig::from_config(&config);
        let pool = Arc::clone(pool);
        let contexts: QueryContexts = Arc::new(move || {
            Ok(QueryContext::new(
                QueryId(1),
                WorkloadClass::Batch,
                config.clone(),
                pool.child("unit", None),
            ))
        });
        let worker = WorkerContext::new(Arc::clone(&self.tables.tables) as _);
        PlanUnitReader::new(
            Arc::new(plan),
            scans[0],
            worker,
            Arc::clone(executor),
            contexts,
        )
    }
}

fn executor(threads: usize) -> Arc<dyn Executor> {
    TokioExecutor::new(&ExecutorConfig {
        compute_threads: threads,
        ..ExecutorConfig::default()
    })
    .unwrap()
}

fn pool() -> Arc<dyn MemoryPool> {
    // Exact accounting: the default quantum of 1 MiB would hide the loader's own sizes.
    TreePool::new(&MemoryConfig {
        quantum: 1,
        ..MemoryConfig::default()
    })
}

/// Every row group's ids, in plan order.
fn groups() -> Vec<Vec<i64>> {
    let mut out = Vec::new();
    for (_, first, rows, group) in FILES {
        let ids: Vec<i64> = (first..first + rows).collect();
        out.extend(ids.chunks(group).map(<[i64]>::to_vec));
    }
    out
}

const SETTINGS: OrderSettings = OrderSettings {
    global_batch: 64,
    lanes: 4,
    window_units: 3,
    seed: 7,
    shuffle: true,
    epoch_end: EpochEnd::Drop,
};

/// The ids of `rank`'s steps, as the order alone gives them.
fn expected(order: &EpochOrder, units: &[Vec<i64>], (rank, ranks): (u32, u32)) -> Vec<Vec<i64>> {
    (0..order.steps())
        .map(|step| {
            let mut out = Vec::new();
            // Rank `r` of `N` serves the lanes `l` with `l mod N = r`.
            for lane in (0..SETTINGS.lanes).filter(|l| l % ranks == rank) {
                for slice in order.lane_step(lane, step) {
                    let window = &order.windows(lane)[slice.window];
                    let rows: Vec<i64> = window
                        .units
                        .iter()
                        .flat_map(|&u| units[u as usize].iter().copied())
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
        })
        .collect()
}

#[test]
fn units_are_the_row_groups_in_path_order() {
    let table = Table::new();
    let units = table.units();
    let rows: Vec<u64> = units.iter().map(|u| u.group_rows).collect();
    let want: Vec<u64> = groups().iter().map(|g| g.len() as u64).collect();
    assert_eq!(rows, want);
    assert!(
        units
            .windows(2)
            .all(|w| (w[0].file.path.as_ref(), w[0].group) < (w[1].file.path.as_ref(), w[1].group))
    );
}

#[test]
fn every_rank_count_and_thread_count_gives_the_planned_rows() {
    let table = Table::new();
    let pool = pool();
    let one = executor(1);
    let mut units = table.units();
    let reader = table.reader(FILTERED, &one, &pool, true);
    table.size(&mut units, &reader, true, 4, &pool).unwrap();
    let want: Vec<Vec<i64>> = groups()
        .into_iter()
        .map(|g| g.into_iter().filter(|&id| kept(id)).collect())
        .collect();
    let rows: Vec<u64> = units.iter().map(|u| u.size.rows).collect();
    assert_eq!(
        rows,
        want.iter().map(|g| g.len() as u64).collect::<Vec<_>>()
    );
    assert_eq!(rows.iter().filter(|&&r| r == 0).count(), 2);
    // A row group the filter empties is never read again and costs nothing.
    assert!(
        units
            .iter()
            .all(|u| (u.size.rows > 0) == (u.size.decoded_bytes > 0))
    );

    let units: Arc<[LoaderUnit]> = units.into();
    let order = Arc::new(EpochOrder::new(&rows, &SETTINGS, 2).unwrap());
    assert!(order.steps() > 10);
    for threads in [1_u32, 4, 24] {
        let executor = executor(threads as usize);
        let reader: Arc<dyn UnitReader> = Arc::new(table.reader(FILTERED, &executor, &pool, true));
        for ranks in [1, 2, 4] {
            for rank in 0..ranks {
                let loader = RankLoader::new(
                    Arc::clone(&units),
                    SETTINGS.lanes,
                    rank,
                    RankShape {
                        ranks,
                        decode_threads: threads,
                        prefetch_batches: 2,
                    },
                    Arc::clone(&reader),
                    Arc::clone(&executor),
                    Arc::clone(&pool),
                )
                .unwrap();
                let got = table.rt.block_on(async {
                    let mut steps = loader.steps(Arc::clone(&order), 0);
                    let mut got = Vec::new();
                    while let Some(step) = steps.next().await.unwrap() {
                        let ids = step.batch.column(0).as_primitive::<Int64Type>();
                        let twice = step.batch.column(1).as_primitive::<Int64Type>();
                        assert!(
                            ids.values()
                                .iter()
                                .zip(twice.values())
                                .all(|(a, b)| a * 2 == *b)
                        );
                        got.push(ids.values().to_vec());
                    }
                    got
                });
                assert_eq!(
                    got,
                    expected(&order, &want, (rank, ranks)),
                    "rank {rank} of {ranks}, {threads} threads"
                );
            }
        }
    }
}

/// The bound a user is told before the run covers everything one rank holds in
/// its pool: its windows, its batches and the queries that read its row groups.
#[test]
fn a_rank_stays_within_the_memory_bound() {
    let table = Table::new();
    let mut units = table.units();
    let reader = table.reader(FILTERED, &executor(1), &pool(), true);
    table.size(&mut units, &reader, true, 4, &pool()).unwrap();
    let sizes: Vec<UnitSize> = units.iter().map(|u| u.size).collect();
    let rows: Vec<u64> = sizes.iter().map(|s| s.rows).collect();
    let units: Arc<[LoaderUnit]> = units.into();
    let order = Arc::new(EpochOrder::new(&rows, &SETTINGS, 2).unwrap());
    for threads in [1_u32, 4] {
        let executor = executor(threads as usize);
        for ranks in [1, 2, 4] {
            let shape = RankShape {
                ranks,
                decode_threads: threads,
                prefetch_batches: 2,
            };
            let bound = MemoryBound::new(&sizes, &SETTINGS, &shape).unwrap();
            for rank in 0..ranks {
                // A pool of its own, so the peak is this rank's.
                let pool = pool();
                let loader = RankLoader::new(
                    Arc::clone(&units),
                    SETTINGS.lanes,
                    rank,
                    shape,
                    Arc::new(table.reader(FILTERED, &executor, &pool, true)),
                    Arc::clone(&executor),
                    Arc::clone(&pool),
                )
                .unwrap();
                table.rt.block_on(async {
                    let mut steps = loader.steps(Arc::clone(&order), 0);
                    while steps.next().await.unwrap().is_some() {}
                });
                let peak = pool.peak_reserved() as u64;
                assert!(
                    peak > 0 && peak <= bound.total(),
                    "rank {rank} of {ranks}, {threads} threads: {peak} bytes, {bound:?}"
                );
            }
        }
    }
}

#[test]
fn an_unfiltered_plan_takes_its_counts_from_the_footers() {
    let table = Table::new();
    let mut units = table.units();
    let reader = table.reader("SELECT id FROM t", &executor(2), &pool(), true);
    table.size(&mut units, &reader, false, 4, &pool()).unwrap();
    assert!(units.iter().all(|u| u.size.rows == u.group_rows));
    // Eight bytes a row at least; a unit's estimate follows its rows.
    assert!(units.iter().all(|u| u.size.bytes >= u.group_rows * 8));
}

#[test]
fn decoded_bytes_cover_the_columns_a_query_only_reads() {
    let table = Table::new();
    // Long enough to be more than a small batch of numbers is allocated for.
    for (name, first, rows, group) in FILES {
        let text = (first..first + rows).map(|id| format!("row number {id}").repeat(100));
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(first..first + rows)) as _,
            ),
            ("s", Arc::new(StringArray::from_iter_values(text)) as _),
        ])
        .unwrap();
        write_batch(&table.dir.path().join(name), &batch, group, None);
    }
    let executor = executor(2);
    let decoded = |sql: &str, filtered: bool| -> Vec<UnitSize> {
        let mut units = table.units();
        let reader = table.reader(sql, &executor, &pool(), true);
        table
            .size(&mut units, &reader, filtered, 4, &pool())
            .unwrap();
        units.iter().map(|u| u.size).collect()
    };
    let covers = |sql: &str, filtered: bool, inputs: &[UnitSize]| {
        let got = decoded(sql, filtered);
        let kept: Vec<_> = got.iter().zip(inputs).filter(|(u, _)| u.rows > 0).collect();
        // A unit the filter leaves empty is never read again, so it is not measured.
        assert!(kept.len() > inputs.len() / 2, "{sql}: {got:?}");
        assert!(
            kept.iter()
                .all(|(u, want)| u.decoded_bytes >= want.decoded_bytes),
            "{sql}: {got:?} is less than its columns take, {inputs:?}"
        );
    };
    let text = decoded("SELECT s FROM t", false);
    let id = decoded("SELECT id FROM t", false);
    // The text is the larger column, or the cases below show nothing.
    assert!(
        text.iter()
            .zip(&id)
            .all(|(text, id)| text.decoded_bytes > id.decoded_bytes),
        "{text:?} {id:?}"
    );
    // Read by an expression only, and by a filter only.
    covers("SELECT length(s) AS n FROM t", false, &text);
    covers("SELECT id FROM t WHERE s LIKE '%7'", true, &text);
}

/// One row group whose filter needs one small page of its 12 MiB of text. The
/// pages it skips are not read to measure it, but the scan reserves memory for
/// the row group as its footer has it, and a plan counts that.
#[test]
fn a_unit_covers_its_scan_when_the_filter_skips_pages() {
    let table = Table::new();
    let text: Vec<String> = (0..300)
        .map(|id| format!("{id} {}", "x".repeat(if id < 100 { 4 } else { 64 << 10 })))
        .collect();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(0..300)) as _),
        ("s", Arc::new(StringArray::from(text)) as _),
    ])
    .unwrap();
    write_batch(&table.dir.path().join("a.parquet"), &batch, 300, Some(50));
    let mut units = table.units();
    units.retain(|u| u.file.path.as_ref() == "a.parquet");
    assert_eq!(units.len(), 1);
    let sql = "SELECT id, s FROM t WHERE id < 50";
    let reader = table.reader(sql, &executor(2), &pool(), true);
    let inputs: Vec<RecordBatch> = table
        .rt
        .block_on(reader.read_inputs(&units[0]).try_collect())
        .unwrap();
    // The first page, which the writer ends at about 50 rows.
    let scanned: usize = inputs.iter().map(RecordBatch::num_rows).sum();
    assert!((50..100).contains(&scanned), "{scanned}");

    table.size(&mut units, &reader, true, 1, &pool()).unwrap();
    let size = units[0].size;
    assert_eq!(size.rows, 50);
    assert!(size.bytes < 1 << 20, "{size:?}");
    assert!(size.decoded_bytes > 12 << 20, "{size:?}");

    // Only the columns the query reads count.
    let costs = table.costs(&units, &reader);
    let ids = table.reader("SELECT id FROM t", &executor(2), &pool(), true);
    let ids = table.costs(&units, &ids);
    assert!((1..64 << 10).contains(&ids[0].reserved(false)), "{ids:?}");
    assert!(ids[0].stored < costs[0].stored, "{ids:?} {costs:?}");

    // What the plan counts is what a scan of the row group reserves.
    let pool = pool();
    let reader = table.reader(sql, &executor(1), &pool, true);
    let rows: Vec<RecordBatch> = table
        .rt
        .block_on(reader.read(&units[0]).try_collect())
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 50);
    let peak = pool.peak_reserved() as u64;
    assert!(peak > 12 << 20, "{peak}");
    // The filter above the scan also holds the rows of the one small page.
    let above = 64 << 10;
    assert!(peak <= size.decoded_bytes + above, "{peak} {size:?}");
}

/// To skip pages, the scan of one row group keeps a copy of the whole footer.
/// Here that is the larger part: 3,000 row groups of ten rows. The text of the
/// first is long enough for the scan to look up its pages.
#[test]
fn a_unit_covers_the_footer_its_scan_copies() {
    let table = Table::new();
    let text: Vec<String> = (0..30_000)
        .map(|id| "x".repeat(if id < 10 { 4 << 10 } else { 1 }))
        .collect();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(0..30_000)) as _),
        ("s", Arc::new(StringArray::from(text)) as _),
    ])
    .unwrap();
    write_batch(&table.dir.path().join("a.parquet"), &batch, 10, Some(5));
    let mut units = table.units();
    units.truncate(1);
    let sql = "SELECT id, s FROM t WHERE id < 5";
    let reader = table.reader(sql, &executor(2), &pool(), true);
    table.size(&mut units, &reader, true, 1, &pool()).unwrap();
    let size = units[0].size;
    assert_eq!(size.rows, 5);

    let pool = pool();
    let reader = table.reader(sql, &executor(1), &pool, true);
    let rows: Vec<RecordBatch> = table
        .rt
        .block_on(reader.read(&units[0]).try_collect())
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
    let peak = pool.peak_reserved() as u64;
    assert!(peak > 1 << 20, "{peak}");
    assert!(peak <= size.decoded_bytes, "{peak} {size:?}");
}

#[test]
fn a_reader_without_a_fixed_order_is_refused() {
    let table = Table::new();
    let mut units = table.units();
    let reader = table.reader("SELECT id FROM t", &executor(2), &pool(), false);
    let error = table
        .size(&mut units, &reader, true, 4, &pool())
        .unwrap_err();
    assert!(error.to_string().contains("krishiv.deterministicOrder"));
}

#[test]
fn a_changed_or_missing_file_is_named_and_a_new_one_is_counted() {
    let table = Table::new();
    let units = table.units();
    let mut now = table.files();
    assert_eq!(bind_units(&units, &now).unwrap().1, 0);

    let mut added = now[0].clone();
    added.path = "e.parquet".into();
    now.push(added);
    assert_eq!(bind_units(&units, &now).unwrap().1, 1);

    write_file(table.dir.path(), ("b.parquet", 0, 701, 37));
    let error = bind_units(&units, &table.files()).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivMlLoaderUnitChanged);
    assert!(error.to_string().contains("b.parquet"), "{error}");

    now.retain(|f| f.path.as_ref() != "c.parquet");
    let error = bind_units(&units, &now).unwrap_err();
    assert!(error.to_string().contains("c.parquet"), "{error}");
}
