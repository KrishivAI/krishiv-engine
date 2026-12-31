// SPDX-License-Identifier: Apache-2.0
//! The rows of a snapshot's changes (P4-T025): [`snapshot_source`] reads every [`FileChange`]
//! through the provider's delete-aware scan, restricted to that file, under the schema of the
//! range's end snapshot. An added file's rows have weight +1, a removed file's -1. A file whose
//! deletes changed is read on both sides by row position: what is live before and not after is
//! retracted, what is live after and not before inserted, whichever kind of delete it was.

use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{
    GlobalState, LocalState, ROW_POSITION_COLUMN, ScanPushdown, ScanPushdowns, Source, TaskContext,
};
use krishiv_io::ColumnPath;
use krishiv_memory::{ConsumerHandle, Reservation};
use krishiv_types::batch::{Batch, Weights};
use roaring::RoaringTreemap;

use super::{FileChange, SnapshotChanges};
use crate::iceberg_v0::provider::IcebergTableProvider;
use crate::iceberg_v0::table::IcebergTable;
use crate::plan::{TableSnapshot, VersionSpec};

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// One scan and the weight of its rows: of all the files a snapshot added, of all it removed, or
/// of one file whose deletes changed.
struct Part {
    rows: Arc<dyn Source>,
    /// The same file under the other side's deletes: its live positions are left out of `rows`.
    except: Option<Arc<dyn Source>>,
    weight: i64,
}

/// The rows `changes` inserted and retracted, under the table's current schema whichever snapshot
/// made them, as Spark's changelog scan reads them.
///
/// # Errors
/// An unknown snapshot or parent; the errors of opening the two snapshots and of building the scans.
pub(in crate::iceberg_v0) async fn snapshot_source(
    table: &IcebergTable,
    changes: &SnapshotChanges,
    config: &Config,
) -> krishiv_exec::Result<Arc<dyn Source>> {
    let read = table.snapshot(&VersionSpec::Current)?;
    snapshot_source_as(table, changes, read, config).await
}

/// [`snapshot_source`] with the rows in the schema of `read`.
///
/// # Errors
/// As [`snapshot_source`].
pub(super) async fn snapshot_source_as(
    table: &IcebergTable,
    changes: &SnapshotChanges,
    read: TableSnapshot,
    config: &Config,
) -> krishiv_exec::Result<Arc<dyn Source>> {
    Ok(Arc::new(source_of(table, changes, read, config).await?))
}

/// Whether the rows of `change` are a data file's, with no delete applied.
pub(super) fn is_bare(change: &FileChange) -> bool {
    match change {
        FileChange::Added { deletes, .. } | FileChange::Removed { deletes, .. } => {
            deletes.is_empty()
        }
        FileChange::DeletesChanged { .. } => false,
    }
}

async fn source_of(
    table: &IcebergTable,
    changes: &SnapshotChanges,
    read: TableSnapshot,
    config: &Config,
) -> krishiv_exec::Result<ChangelogSource> {
    if changes.changes.iter().all(is_bare) {
        return whole_files(table, &changes.changes, read, config);
    }
    let parent = table
        .table
        .metadata()
        .snapshot_by_id(changes.snapshot_id)
        .and_then(|s| s.parent_snapshot_id());
    let open = |id: i64| open_under(table, id, &read, config);
    let needs_before = changes
        .changes
        .iter()
        .any(|c| !matches!(c, FileChange::Added { .. }));
    let needs_after = changes
        .changes
        .iter()
        .any(|c| !matches!(c, FileChange::Removed { .. }));
    let before = match parent {
        Some(id) if needs_before => Some(open(id).await?),
        _ => None,
    };
    let after = if needs_after {
        Some(open(changes.snapshot_id).await?)
    } else {
        None
    };
    let side = |p: &Option<IcebergTableProvider>, path: &str| {
        p.as_ref()
            .ok_or_else(|| internal(format!("no snapshot to read {path} from")))?
            .file_scan_of(path)
    };
    let columns: Vec<ColumnPath> = read
        .schema
        .fields()
        .iter()
        .map(|f| ColumnPath::new(f.name()))
        .collect();
    let whole = |scan: &Arc<dyn ScanPushdown>, row_id: bool| {
        scan.build(ScanPushdowns {
            projection: Some(columns.clone()),
            row_id,
            ..ScanPushdowns::default()
        })
    };
    let (mut added, mut removed) = (Vec::new(), Vec::new());
    for change in &changes.changes {
        match change {
            FileChange::Added { file, .. } => added.push(file.file.path.as_str()),
            FileChange::Removed { file, .. } => removed.push(file.file.path.as_str()),
            FileChange::DeletesChanged { .. } => {}
        }
    }
    // One scan per side, not per file: a scan costs memory and time to build.
    let mut parts = Vec::new();
    for (provider, paths, weight) in [(&before, removed, -1), (&after, added, 1)] {
        if let Some(first) = paths.first() {
            let scan = provider
                .as_ref()
                .ok_or_else(|| internal(format!("no snapshot to read {first} from")))?
                .files_scan_of(&paths)?;
            parts.push(Part {
                rows: whole(&scan, false)?,
                except: None,
                weight,
            });
        }
    }
    for change in &changes.changes {
        match change {
            FileChange::Added { .. } | FileChange::Removed { .. } => {}
            FileChange::DeletesChanged { file, .. } => {
                let old = side(&before, &file.file.path)?;
                let new = side(&after, &file.file.path)?;
                parts.push(Part {
                    rows: whole(&old, true)?,
                    except: Some(whole(&new, true)?),
                    weight: -1,
                });
                parts.push(Part {
                    rows: whole(&new, true)?,
                    except: Some(whole(&old, true)?),
                    weight: 1,
                });
            }
        }
    }
    let schema = match parts.first() {
        Some(p) if p.except.is_none() => p.rows.schema(),
        Some(p) => Arc::new(
            p.rows
                .schema()
                .project(&(0..columns.len()).collect::<Vec<_>>())
                .map_err(|e| internal(format!("a changelog schema: {e}")))?,
        ),
        None => open(changes.snapshot_id).await?.scan()?.table_schema(),
    };
    Ok(ChangelogSource {
        schema,
        columns: columns.len(),
        parts,
    })
}

/// The source of files read whole, from their manifest entries alone: neither the snapshot nor its
/// parent (which may have expired) is planned.
fn whole_files(
    table: &IcebergTable,
    changes: &[FileChange],
    read: TableSnapshot,
    config: &Config,
) -> krishiv_exec::Result<ChangelogSource> {
    let columns: Vec<ColumnPath> = read
        .schema
        .fields()
        .iter()
        .map(|f| ColumnPath::new(f.name()))
        .collect();
    let (mut added, mut removed) = (Vec::new(), Vec::new());
    for change in changes {
        match change {
            FileChange::Added { file, .. } => added.push(Arc::clone(file)),
            FileChange::Removed { file, .. } => removed.push(Arc::clone(file)),
            FileChange::DeletesChanged { .. } => {}
        }
    }
    let mut parts = Vec::new();
    for (files, weight) in [(removed, -1), (added, 1)] {
        if files.is_empty() {
            continue;
        }
        let provider = IcebergTableProvider::of_files(table, read.clone(), files, config)?;
        parts.push(Part {
            rows: provider.scan()?.build(ScanPushdowns {
                projection: Some(columns.clone()),
                ..ScanPushdowns::default()
            })?,
            except: None,
            weight,
        });
    }
    let schema = match parts.first() {
        Some(p) => p.rows.schema(),
        None => IcebergTableProvider::of_files(table, read, Vec::new(), config)?
            .scan()?
            .table_schema(),
    };
    Ok(ChangelogSource {
        schema,
        columns: columns.len(),
        parts,
    })
}

pub(in crate::iceberg_v0) async fn open_under(
    table: &IcebergTable,
    id: i64,
    read: &TableSnapshot,
    config: &Config,
) -> Result<IcebergTableProvider, KrishivError> {
    let own = table.snapshot(&VersionSpec::Id(id))?;
    let snapshot = TableSnapshot {
        schema_id: read.schema_id,
        schema: read.schema.clone(),
        fields: read.fields.clone(),
        partition_specs: read.partition_specs.clone(),
        ..own
    };
    IcebergTableProvider::open_snapshot(table, snapshot, config).await
}

struct ChangelogSource {
    schema: SchemaRef,
    /// How many data columns a part's batches start with; a row id follows them in a diffed part.
    columns: usize,
    parts: Vec<Part>,
}

impl fmt::Debug for ChangelogSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChangelogSource")
            .field("parts", &self.parts.len())
            .finish_non_exhaustive()
    }
}

/// The inner states of one part.
struct PartGlobal {
    rows: GlobalState,
    except: Option<GlobalState>,
}

struct Running {
    rows: LocalState,
    except: Option<LocalState>,
    /// The positions left out, once `except` is read, and what pays for them.
    skip: Option<RoaringTreemap>,
    /// The positions read from `except` so far. Kept here, not in the future that reads them:
    /// that future may be dropped between two batches and polled again as a new one.
    live: RoaringTreemap,
    charge: Reservation,
}

struct Local {
    /// The part being read.
    at: usize,
    parts: Vec<Running>,
}

fn positions(batch: &RecordBatch) -> Result<&arrow_array::Int64Array, KrishivError> {
    batch
        .column_by_name(ROW_POSITION_COLUMN)
        .and_then(|c| c.as_primitive_opt::<Int64Type>())
        .ok_or_else(|| internal("a changelog scan without row positions".to_owned()))
}

fn position(p: i64) -> Result<u64, KrishivError> {
    u64::try_from(p).map_err(|_| internal(format!("a negative row position {p}")))
}

impl ChangelogSource {
    fn globals<'a>(&self, global: &'a GlobalState) -> krishiv_exec::Result<&'a Vec<PartGlobal>> {
        global
            .downcast_ref::<Vec<PartGlobal>>()
            .ok_or_else(|| internal("a changelog source's global state".to_owned()))
    }

    /// The next batch of one part, or `None` when it is read out.
    async fn next(
        &self,
        part: &Part,
        global: &PartGlobal,
        run: &mut Running,
    ) -> krishiv_exec::Result<Option<Batch>> {
        let other = part.except.as_ref().zip(global.except.as_ref());
        if let (Some((source, state)), Some(local), None) = (other, run.except.as_mut(), &run.skip)
        {
            loop {
                let size = run.live.serialized_size();
                let charged = run.charge.size();
                if size > charged {
                    run.charge
                        .grow(size - charged)
                        .await
                        .map_err(KrishivError::from)?;
                }
                let Some(batch) = source.get_data(local, state).await? else {
                    break;
                };
                for p in positions(batch.data())?.values() {
                    run.live.insert(position(*p)?);
                }
            }
            // The loop charges before each read; the last batch's positions are charged here.
            let (size, charged) = (run.live.serialized_size(), run.charge.size());
            if size > charged {
                run.charge
                    .grow(size - charged)
                    .await
                    .map_err(KrishivError::from)?;
            }
            run.skip = Some(std::mem::take(&mut run.live));
            run.except = None;
        }
        loop {
            let Some(batch) = part.rows.get_data(&mut run.rows, &global.rows).await? else {
                run.skip = None;
                let held = run.charge.size();
                run.charge.shrink(held);
                return Ok(None);
            };
            let data = match &run.skip {
                None => batch.into_parts().0,
                Some(skip) => {
                    let mut keep = Vec::with_capacity(batch.num_rows());
                    for p in positions(batch.data())?.values() {
                        keep.push(!skip.contains(position(*p)?));
                    }
                    arrow_select::filter::filter_record_batch(
                        batch.data(),
                        &BooleanArray::from(keep),
                    )
                    .and_then(|b| b.project(&(0..self.columns).collect::<Vec<_>>()))
                    .map_err(|e| internal(format!("a changelog batch: {e}")))?
                }
            };
            if data.num_rows() > 0 {
                return Ok(Some(Batch::with_weights(
                    data,
                    Weights::Const(part.weight),
                )?));
            }
        }
    }
}

impl Source for ChangelogSource {
    fn name(&self) -> &'static str {
        "IcebergChangelog"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        let states = self
            .parts
            .iter()
            .map(|p| {
                Ok(PartGlobal {
                    rows: p.rows.global_state(ctx)?,
                    except: p.except.as_ref().map(|s| s.global_state(ctx)).transpose()?,
                })
            })
            .collect::<krishiv_exec::Result<Vec<_>>>()?;
        Ok(Arc::new(states))
    }

    /// One driver: the parts are read one after the other.
    fn max_parallelism(&self, _: &GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let mem =
            ConsumerHandle::register(Arc::clone(ctx.query().pool()), "iceberg changelog", None);
        let parts = self
            .parts
            .iter()
            .zip(self.globals(global)?)
            .map(|(p, g)| {
                Ok(Running {
                    rows: p.rows.local_state(ctx, &g.rows)?,
                    except: match p.except.as_ref().zip(g.except.as_ref()) {
                        Some((s, g)) => Some(s.local_state(ctx, g)?),
                        None => None,
                    },
                    skip: None,
                    live: RoaringTreemap::new(),
                    charge: mem.reservation(),
                })
            })
            .collect::<krishiv_exec::Result<Vec<_>>>()?;
        Ok(Box::new(Local { at: 0, parts }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let globals = self.globals(global)?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a changelog source's local state".to_owned()))?;
            while let Some(part) = self.parts.get(local.at) {
                let run = &mut local.parts[local.at];
                if let Some(batch) = self.next(part, &globals[local.at], run).await? {
                    return Ok(Some(batch));
                }
                local.at += 1;
            }
            Ok(None)
        })
    }
}

#[cfg(test)]
#[cfg(unix)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use futures::StreamExt;
    use futures::future::BoxFuture;
    use krishiv_common::config::Config;
    use krishiv_exec::testing::{Batches, Scan};
    use krishiv_exec::{
        ExecConfig, ExecutorConfig, GlobalState, LocalState, QueryContext, QueryId, QueryRunner,
        ROW_POSITION_COLUMN, Source, TaskContext, TokioExecutor, WorkloadClass,
    };
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    use krishiv_types::batch::{Batch, Weights};

    use super::super::file_changes;
    use super::{ChangelogSource, Part, snapshot_source, source_of};
    use crate::iceberg_v0::oracle_tests::{expected, open_table};
    use crate::iceberg_v0::provider::IcebergTableProvider;
    use crate::iceberg_v0::provider_tests::{cell, provider_session};
    use crate::iceberg_v0::table::IcebergTable;
    use crate::plan::VersionSpec;

    /// Each row with the sum of its weights; rows that cancelled are absent.
    pub(in crate::iceberg_v0::changelog) type Rows = BTreeMap<String, i64>;

    pub(in crate::iceberg_v0::changelog) fn read(
        rt: &tokio::runtime::Runtime,
        source: Arc<dyn Source>,
        into: &mut Rows,
    ) {
        let root = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            root.child("q", None),
        );
        let runner = QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default()).unwrap());
        rt.block_on(async {
            let node = Arc::new(Scan(source));
            let mut stream = runner.execute(node, Arc::clone(&query)).await.unwrap();
            while let Some(b) = stream.next().await {
                let (data, weights) = b.unwrap().into_parts();
                let Weights::Const(w) = weights else {
                    assert_eq!(data.num_rows(), 0, "a changelog batch has one weight");
                    continue;
                };
                add(into, &data, w);
            }
            query.finished().await;
        });
    }

    fn add(into: &mut Rows, data: &arrow_array::RecordBatch, weight: i64) {
        for row in 0..data.num_rows() {
            let cells: Vec<String> = data.columns().iter().map(|c| text(c, row)).collect();
            let key = cells.join("|");
            let sum = into.entry(key.clone()).or_default();
            *sum += weight;
            if *sum == 0 {
                into.remove(&key);
            }
        }
    }

    /// A value as text: [`cell`] for strings and longs (a scan and a query may differ in the
    /// string layout), Arrow's own rendering of the one value otherwise.
    fn text(column: &arrow_array::ArrayRef, row: usize) -> String {
        use arrow_schema::DataType as A;
        match column.data_type() {
            A::Int32 | A::Int64 | A::Utf8 | A::Utf8View => cell(column, row),
            _ => format!("{:?}", column.slice(row, 1)),
        }
    }

    pub(in crate::iceberg_v0::changelog) fn table_at(
        rt: &tokio::runtime::Runtime,
        table: &IcebergTable,
        id: i64,
    ) -> Rows {
        let p = rt
            .block_on(IcebergTableProvider::open(
                table,
                &VersionSpec::Id(id),
                &Config::new(),
                1,
            ))
            .unwrap();
        let mut rows = Rows::new();
        for b in provider_session(p).run("SELECT * FROM t").unwrap() {
            add(&mut rows, &b, 1);
        }
        rows
    }

    /// The changes of `(from, to]` summed.
    pub(in crate::iceberg_v0::changelog) fn delta(
        rt: &tokio::runtime::Runtime,
        table: &IcebergTable,
        from: Option<i64>,
        to: i64,
    ) -> Rows {
        let mut rows = Rows::new();
        let snapshots = rt.block_on(file_changes(table, from, to)).unwrap();
        for s in &snapshots {
            let source = rt
                .block_on(snapshot_source(table, s, &Config::new()))
                .unwrap();
            read(rt, source, &mut rows);
        }
        rows
    }

    fn ids(name: &str) -> Vec<i64> {
        let exp = expected();
        let ids = exp[name]["snapshots"].as_array().unwrap();
        ids.iter().map(|id| id.as_i64().unwrap()).collect()
    }

    /// From the empty table, the changes up to each snapshot add up to that snapshot.
    fn adds_up(name: &str) {
        let o = open_table(name, &expected());
        for id in ids(name) {
            let want = table_at(&o.rt, &o.table, id);
            assert!(!want.is_empty() || name != "basic");
            assert_eq!(delta(&o.rt, &o.table, None, id), want, "{name} at {id}");
        }
    }

    #[test]
    fn appends_add_up() {
        adds_up("basic");
    }

    #[test]
    fn position_deletes_add_up() {
        adds_up("pos_deletes");
    }

    #[test]
    fn deletion_vectors_add_up() {
        adds_up("dvs");
    }

    #[test]
    fn a_partitioned_table_adds_up() {
        adds_up("partitioned");
    }

    #[test]
    fn nested_columns_add_up() {
        adds_up("nested");
    }

    #[test]
    fn a_table_whose_schema_changed_adds_up() {
        // Changes are read under the current schema, which is the last snapshot's here.
        let o = open_table("evolved", &expected());
        let last = *ids("evolved").last().unwrap();
        assert_eq!(
            delta(&o.rt, &o.table, None, last),
            table_at(&o.rt, &o.table, last)
        );
    }

    #[test]
    fn a_delete_commit_retracts_exactly_the_rows_it_deleted() {
        for name in ["pos_deletes", "dvs"] {
            let o = open_table(name, &expected());
            let ids = ids(name);
            let (before, after) = (
                table_at(&o.rt, &o.table, ids[1]),
                table_at(&o.rt, &o.table, ids[2]),
            );
            let changes = delta(&o.rt, &o.table, Some(ids[1]), ids[2]);
            let mut want = after.clone();
            for (row, n) in &before {
                *want.entry(row.clone()).or_default() -= n;
            }
            want.retain(|_, n| *n != 0);
            assert!(want.values().any(|n| *n < 0), "{name} deletes rows");
            assert_eq!(changes, want, "{name}");
        }
    }

    /// An equality delete committed over a file retracts the rows whose key it holds: the row
    /// positions of the diff come through the equality filter's projection.
    #[test]
    fn an_equality_delete_retracts_the_rows_it_holds() {
        use crate::iceberg_v0::delete_tests::{build, data, equality};
        use krishiv_exec::{ScanPushdown, ScanPushdowns};
        use krishiv_io::ColumnPath;

        let a = data("a.parquet", 0, 1, 0, 6);
        let old = build(std::slice::from_ref(&a), false);
        let new = build(
            &[a, equality("e.parquet", 0, 2, &[Some(1), Some(4)])],
            false,
        );
        let scan = |t: &crate::iceberg_v0::delete_tests::Table| {
            let p = t.env.provider(&t.table, &VersionSpec::Current).unwrap();
            let scan: Arc<dyn ScanPushdown> = p.file_scan_of(&t.env.at("a.parquet")).unwrap();
            scan.build(ScanPushdowns {
                projection: Some(vec![ColumnPath::new("id")]),
                row_id: true,
                ..ScanPushdowns::default()
            })
            .unwrap()
        };
        let part = |rows, except, weight| Part {
            rows,
            except: Some(except),
            weight,
        };
        let rows = scan(&old);
        let source = Arc::new(ChangelogSource {
            schema: Arc::new(rows.schema().project(&[0]).unwrap()),
            columns: 1,
            parts: vec![part(rows, scan(&new), -1), part(scan(&new), scan(&old), 1)],
        });
        let o = open_table("basic", &expected());
        let mut changes = Rows::new();
        read(&o.rt, source, &mut changes);
        assert_eq!(
            changes,
            Rows::from([("1".to_owned(), -1), ("4".to_owned(), -1)])
        );
    }

    #[test]
    fn a_scan_of_a_file_the_snapshot_does_not_hold_is_refused() {
        use crate::iceberg_v0::delete_tests::{build, data};

        let t = build(&[data("a.parquet", 0, 1, 0, 6)], false);
        let p = t.env.provider(&t.table, &VersionSpec::Current).unwrap();
        let held = t.env.at("a.parquet");
        let missing = t.env.at("b.parquet");
        let Err(e) = p.files_scan_of(&[held.as_str(), missing.as_str()]) else {
            panic!("a scan of a file the snapshot does not hold");
        };
        assert!(
            e.to_string().contains("the snapshot holds no data file"),
            "{e}"
        );
    }

    /// A source of position batches that is pending once before each batch.
    #[derive(Debug)]
    struct Slow(Arc<Batches>);

    impl Source for Slow {
        fn schema(&self) -> SchemaRef {
            self.0.schema()
        }
        fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
            self.0.global_state(ctx)
        }
        fn max_parallelism(&self, _: &GlobalState) -> usize {
            1
        }
        fn local_state(
            &self,
            _: &TaskContext,
            _: &GlobalState,
        ) -> krishiv_exec::Result<LocalState> {
            Ok(Box::new(false))
        }
        fn get_data<'a>(
            &'a self,
            local: &'a mut LocalState,
            global: &'a GlobalState,
        ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
            Box::pin(async move {
                let waited = local.downcast_mut::<bool>().unwrap();
                if !*waited {
                    *waited = true;
                    tokio::task::yield_now().await;
                }
                *waited = false;
                self.0
                    .get_data(&mut (Box::new(()) as LocalState), global)
                    .await
            })
        }
    }

    /// Drops the inner source's future whenever it is pending and asks again.
    #[derive(Debug)]
    struct Impatient(Arc<ChangelogSource>, std::sync::atomic::AtomicUsize);

    impl Source for Impatient {
        fn schema(&self) -> SchemaRef {
            self.0.schema()
        }
        fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
            self.0.global_state(ctx)
        }
        fn max_parallelism(&self, _: &GlobalState) -> usize {
            1
        }
        fn local_state(
            &self,
            ctx: &TaskContext,
            global: &GlobalState,
        ) -> krishiv_exec::Result<LocalState> {
            self.0.local_state(ctx, global)
        }
        fn get_data<'a>(
            &'a self,
            local: &'a mut LocalState,
            global: &'a GlobalState,
        ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
            Box::pin(async move {
                loop {
                    let polled = {
                        let mut next = self.0.get_data(local, global);
                        futures::poll!(&mut next)
                    };
                    if let std::task::Poll::Ready(out) = polled {
                        return out;
                    }
                    self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            })
        }
    }

    #[test]
    fn a_dropped_read_of_the_other_side_keeps_the_positions_it_read() {
        let batch = |positions: Vec<i64>| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("v", DataType::Int64, false),
                Field::new(ROW_POSITION_COLUMN, DataType::Int64, false),
            ]));
            let column = Arc::new(Int64Array::from(positions));
            let data =
                RecordBatch::try_new(schema, vec![Arc::clone(&column) as _, column]).unwrap();
            Batch::with_weights(data, Weights::Const(1)).unwrap()
        };
        let all = batch((0..6).collect());
        let schema = all.data().schema();
        let live = vec![batch(vec![0, 2]), batch(vec![3]), batch(vec![5])];
        let source = Arc::new(ChangelogSource {
            schema: Arc::new(schema.project(&[0]).unwrap()),
            columns: 1,
            parts: vec![Part {
                rows: Batches::new(Arc::clone(&schema), vec![all]),
                except: Some(Arc::new(Slow(Batches::new(schema, live)))),
                weight: -1,
            }],
        });
        let impatient = Arc::new(Impatient(source, 0.into()));
        let o = open_table("basic", &expected());
        let mut changes = Rows::new();
        read(
            &o.rt,
            Arc::clone(&impatient) as Arc<dyn Source>,
            &mut changes,
        );
        assert!(impatient.1.load(std::sync::atomic::Ordering::Relaxed) >= 3);
        assert_eq!(
            changes,
            Rows::from([("1".to_owned(), -1), ("4".to_owned(), -1)])
        );
    }

    #[test]
    fn the_files_of_one_side_are_one_scan() {
        let o = open_table("basic", &expected());
        let last = *ids("basic").last().unwrap();
        let mut all = o.rt.block_on(file_changes(&o.table, None, last)).unwrap();
        let mut s = all.pop().unwrap();
        let first = all.pop().unwrap();
        s.changes.extend(first.changes);
        assert!(s.changes.len() > 1);
        let now = o.table.snapshot(&VersionSpec::Current).unwrap();
        let source =
            o.rt.block_on(source_of(&o.table, &s, now, &Config::new()))
                .unwrap();
        assert_eq!(source.parts.len(), 1);
        let mut rows = Rows::new();
        read(&o.rt, Arc::new(source), &mut rows);
        assert_eq!(rows, table_at(&o.rt, &o.table, last));
    }

    #[test]
    fn an_empty_range_has_no_changes() {
        let o = open_table("basic", &expected());
        let id = ids("basic")[1];
        assert!(delta(&o.rt, &o.table, Some(id), id).is_empty());
    }
}
