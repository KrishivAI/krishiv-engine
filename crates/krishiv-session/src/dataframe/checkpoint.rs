// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::checkpoint` and `local_checkpoint` (design P3-T083 §3.3): a snapshot of the rows that
//! cuts the lineage. The result reads a hidden table (the one a script result uses: held by the
//! frame and every frame derived from it), so a write to a source, `CLEAR CACHE`, `REFRESH` and
//! `unpersist` never reach it and `is_cached` is false. With `eager = false` the rows are taken
//! when the result is first analyzed (its first action, or the first call that needs its schema):
//! `LazyCheckpoint` stands in for the snapshot until then.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::config::CHECKPOINT_DIR;
use krishiv_common::error::{InternalError, KrishivError, LegacyErrorTemp3016};
use krishiv_memory::{ConsumerId, MemoryPool, Reservation, SpillConfig, SpillFile, SpillManager};
use krishiv_plan::analyzer::Privilege;
use krishiv_plan::{LogicalPlan, Origin, PlanId, PlanNode, ReadSource};
use krishiv_sql::StatementClass;
use krishiv_types::batch::Batch;

use super::{DataFrame, StorageLevel};
use crate::cache::{CacheDisk, batch_bytes};
use crate::session::Session;
use crate::table_commands::CheckedDir;

/// The table name of the leaf that stands for a lazy checkpoint until its rows are taken; it is
/// replaced before any analysis, so it is never looked up. It starts with the reserved cache prefix: no
/// table of a user's can have its name.
const LAZY_LEAF: &str = "__krishiv_cache_lazy_checkpoint";

/// A checkpoint whose rows are not taken yet: `marker` is the plan id of the node standing in for
/// the snapshot in the result's plan, `source` the frame that produces the rows.
#[derive(Debug)]
pub(super) struct LazyCheckpoint {
    /// Released once the rows are taken: the snapshot stands on its own then.
    source: Mutex<Option<DataFrame>>,
    dir: Option<PathBuf>,
    marker: PlanId,
    taken: futures::lock::Mutex<Option<DataFrame>>,
    /// Set while some task takes the rows (it holds `taken`): a drain inside a chain taking rows
    /// defers a registration standing on it (see [`stands_on_materializing_checkpoint`]).
    materializing: std::sync::atomic::AtomicBool,
}

/// Clears `materializing` when the rows are taken, fail or the future is dropped.
struct Materializing<'a>(&'a std::sync::atomic::AtomicBool);

impl Drop for Materializing<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

tokio::task_local! {
    /// The lazy checkpoints the calling task chain is taking the rows of (their addresses), carried
    /// into the tasks it starts (`session/ran.rs` `in_running_command`).
    static MATERIALIZING: Arc<[usize]>;
}

/// `work` with the checkpoints the calling task chain is taking the rows of, for a task it starts.
pub(crate) fn carried<F: std::future::Future>(
    work: F,
) -> impl std::future::Future<Output = F::Output> {
    match MATERIALIZING.try_with(Arc::clone) {
        Ok(set) => futures::future::Either::Left(MATERIALIZING.scope(set, work)),
        Err(_) => futures::future::Either::Right(work),
    }
}

/// Whether a drain in the calling task must defer a registration standing on `keep`. Only a drain
/// inside a chain taking a checkpoint's rows defers: one of `keep`'s lazy checkpoints is taken by
/// that chain (registering would wait for the `taken` lock the chain holds), or is being taken by
/// any task (two chains each waiting for the other's checkpoint would never end). A drain outside
/// every such chain defers nothing: it waits for the rows.
pub(crate) fn stands_on_materializing_checkpoint(
    keep: &[Arc<dyn std::any::Any + Send + Sync>],
) -> bool {
    MATERIALIZING
        .try_with(|set| {
            keep.iter().any(|k| {
                k.downcast_ref::<LazyCheckpoint>().is_some_and(|c| {
                    set.contains(&c.address())
                        || c.materializing.load(std::sync::atomic::Ordering::SeqCst)
                })
            })
        })
        .unwrap_or(false)
}

/// The file a reliable checkpoint wrote; it and its directory go when the snapshot drops.
#[derive(Debug)]
struct CheckpointFile {
    _file: SpillFile,
    _spill: Arc<Mutex<Option<SpillManager>>>,
    /// Last: the spill directory is named through this descriptor until the files are gone.
    _anchor: crate::cache::Held,
}

impl LazyCheckpoint {
    /// Its identity in [`MATERIALIZING`].
    fn address(&self) -> usize {
        std::ptr::from_ref(self).addr()
    }

    /// The snapshot frame, taking the rows on the first call; later calls (and a concurrent one,
    /// which waits) read the same rows.
    async fn frame(&self) -> Result<DataFrame, KrishivError> {
        let mut taken = self.taken.lock().await;
        if let Some(frame) = &*taken {
            return Ok(frame.clone());
        }
        self.materializing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let _flag = Materializing(&self.materializing);
        let set: Arc<[usize]> = MATERIALIZING
            .try_with(|set| set.iter().copied().chain([self.address()]).collect())
            .unwrap_or_else(|_| Arc::from([self.address()]));
        let source = self
            .source
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                KrishivError::from(InternalError {
                    message: "a lazy checkpoint lost its source before taking its rows".to_owned(),
                })
            })?;
        // The files are written now, maybe long after the call: the policy is asked again, about what
        // the directory resolves to now, and the files are written there.
        let dir = match &self.dir {
            Some(dir) => Some(source.session.authorize_checkpoint_dir(dir).await?),
            None => None,
        };
        let frame = MATERIALIZING.scope(set, source.take_snapshot(dir)).await?;
        *taken = Some(frame.clone());
        self.source
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Ok(frame)
    }
}

impl DataFrame {
    /// A reliable checkpoint (Spark's `checkpoint`): the rows are written under the checkpoint
    /// directory (`spark.checkpoint.dir`) as well as held, and the result does not see later
    /// changes to this frame's sources. `eager = false` takes the rows at the result's first
    /// action. The files are deleted when the result and every frame derived from it are gone.
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_3016` when no checkpoint directory is set (for `eager = false` too);
    /// analysis and execution errors, and an unwritable directory.
    pub async fn checkpoint(&self, eager: bool) -> Result<DataFrame, KrishivError> {
        let dir = self
            .session
            .state
            .conf
            .snapshot()
            .get(&CHECKPOINT_DIR)
            .and_then(|v| v.as_str())
            .map(PathBuf::from);
        let Some(dir) = dir else {
            return Err(LegacyErrorTemp3016 {}.into());
        };
        // The files are written there: the policy is asked as for any write by path, and the
        // canonical directory it was asked about is the one written to. The ask runs on the
        // session's executor: a policy may need its runtime, not the caller's.
        let written = self.session.absolute_dir(dir);
        let session = self.session.clone();
        let ask = written.clone();
        let checked = self
            .session
            .on_executor(async move { session.authorize_checkpoint_dir(&ask).await })
            .await?;
        self.checkpoint_to(eager, Some(checked), Some(written))
            .await
    }

    /// A local checkpoint (Spark's `localCheckpoint`): the rows are held by the session, no
    /// directory is needed. `level` is accepted as Spark's overload takes it; the rows are held in
    /// the session's relation store whatever it is.
    ///
    /// # Errors
    /// Analysis and execution errors.
    pub async fn local_checkpoint(
        &self,
        eager: bool,
        level: Option<StorageLevel>,
    ) -> Result<DataFrame, KrishivError> {
        let _ = level;
        self.checkpoint_to(eager, None, None).await
    }

    async fn checkpoint_to(
        &self,
        eager: bool,
        dir: Option<CheckedDir>,
        written: Option<PathBuf>,
    ) -> Result<DataFrame, KrishivError> {
        if let Some(error) = &self.invalid {
            return Err(error.clone());
        }
        if eager {
            return self.take_snapshot(dir).await;
        }
        // Analyzed now, as Spark's `checkpoint` does: an invalid plan fails here.
        // On the session's executor: listing files needs its runtime, not the caller's.
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analysis = df.analysis().await?;
                Ok(krishiv_plan::analyzer::check_batch(
                    analysis.analyzed.plan.root(),
                )?)
            })
            .await?;
        let marker = self.session.next_plan_id();
        // A leaf, not the source's plan: the lineage stays with `LazyCheckpoint::source` until the
        // rows are taken, so frames built on this one (a loop of joins) do not carry it along.
        let plan = LogicalPlan::new(PlanNode::Read(ReadSource::Table {
            time_travel: None,
            name: vec![LAZY_LEAF.to_owned()],
            options: std::collections::BTreeMap::new(),
        }))
        .with_origin(Origin::plan(marker));
        let mut out = Self {
            plan: Arc::new(plan),
            analysis: Arc::default(),
            trace: None,
            ..self.clone()
        };
        // The result outlives the request: it is not the request's any more.
        out.session.platform_tags = crate::auth::PlatformTags::default();
        // The source's own `keep` stays with `LazyCheckpoint::source`: carried here too it would
        // double at every join of a frame with one derived from it.
        out.keep.clear();
        out.keep.push(Arc::new(LazyCheckpoint {
            source: Mutex::new(Some(self.clone())),
            // As configured, before links resolve: the ask at the first action names it, not
            // the directory a link led to.
            dir: written,
            marker,
            taken: futures::lock::Mutex::new(None),
            materializing: std::sync::atomic::AtomicBool::new(false),
        }));
        Ok(out)
    }

    /// Runs this frame and holds its rows: the frame a checkpoint returns.
    async fn take_snapshot(&self, dir: Option<CheckedDir>) -> Result<DataFrame, KrishivError> {
        if dir.is_some() {
            // Rows read through a row filter or mask go to no file (E14). A local checkpoint
            // stays in the session, as collected rows do.
            let df = self.clone();
            let a = self
                .session
                .on_executor(async move { df.analysis().await })
                .await?;
            crate::access::refuse_guarded_write(&self.session, &a.analyzed)?;
        }
        let schema = self.schema().await?;
        let batches: Vec<RecordBatch> = self.clone().internal().collect().await?;
        // The analysed schema can name a type (`Utf8View`) the result batches carry as another
        // (`Utf8`, a table registered by a client); the snapshot's table takes the batches' types.
        let schema = match batches.first() {
            Some(first) => {
                let fields: Vec<_> = schema
                    .fields()
                    .iter()
                    .zip(first.schema().fields())
                    .map(|(f, b)| {
                        Arc::new(f.as_ref().clone().with_data_type(b.data_type().clone()))
                    })
                    .collect();
                Arc::new(arrow_schema::Schema::new_with_metadata(
                    fields,
                    schema.metadata().clone(),
                ))
            }
            None => schema,
        };
        let state = &self.session.state;
        let memory_bytes: usize = batches.iter().map(batch_bytes).sum();
        let file = match dir {
            Some(dir) => {
                // Once more right before the write: the directory still resolves to the one the
                // policy allowed.
                self.session.recheck_checkpoint_dir(&dir)?;
                Some(write_file(&self.session, &dir, &schema, &batches).await?)
            }
            None => None,
        };
        let disk_bytes = file.as_ref().map_or(0, |(f, _, _)| f.bytes());
        let mut frame = self.session.script_result(schema, batches).await?;
        // The run was the request's; the rows it leaves behind outlive it.
        frame.session.platform_tags = crate::auth::PlatformTags::default();
        frame.keep.push(Arc::new(
            state
                .cache
                .checkpoints
                .add(u64::try_from(memory_bytes).unwrap_or(u64::MAX), disk_bytes),
        ));
        if let Some((file, spill, anchor)) = file {
            frame.keep.push(Arc::new(CheckpointFile {
                _file: file,
                _spill: spill,
                _anchor: anchor,
            }));
        }
        Ok(frame)
    }

    /// This frame's plan with each checkpoint it stands on that was not taken yet taken: the node
    /// that marks it is replaced by a scan of the snapshot.
    pub(crate) fn plan_with_checkpoints(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Arc<LogicalPlan>, KrishivError>> {
        // Boxed: taking a snapshot analyzes (and runs) frames, which can be checkpoints themselves.
        Box::pin(async move {
            let lazy: Vec<Arc<LazyCheckpoint>> = self
                .keep
                .iter()
                .filter_map(|k| Arc::clone(k).downcast::<LazyCheckpoint>().ok())
                .collect();
            let mut plan = Arc::clone(&self.plan);
            for checkpoint in lazy {
                let snapshot = checkpoint.frame().await?;
                let next = Arc::clone(&plan).transform_down(&mut |node| {
                    Ok::<_, std::convert::Infallible>(
                        if node.origin.plan_id == Some(checkpoint.marker) {
                            Arc::new(LogicalPlan::clone(&snapshot.plan).with_origin(node.origin))
                        } else {
                            node
                        },
                    )
                });
                plan = next.unwrap_or(plan);
            }
            Ok(plan)
        })
    }
}

impl Session {
    /// Refuses (42501, as a policy denial) a checkpoint directory that no longer resolves to
    /// `allowed.path`, the canonical path the policy was asked about. The denial names
    /// `allowed.shown`, the text the ask was made with, never the directory a link leads to.
    fn recheck_checkpoint_dir(&self, allowed: &CheckedDir) -> Result<(), KrishivError> {
        let at = crate::access::lexical_dir(&allowed.path)
            .inspect_err(|e| crate::access::log_denial(&self.state, StatementClass::Write, e))?;
        let checked = crate::access::Checked {
            at,
            shown: allowed.shown.clone(),
        };
        crate::access::still_physical(self, &checked, Privilege::Modify, StatementClass::Write)
    }

    /// Asks the policy about writing checkpoint files under `dir`: the canonical directory it was
    /// asked about, the one to write to.
    async fn authorize_checkpoint_dir(&self, dir: &Path) -> Result<CheckedDir, KrishivError> {
        self.refuse_app(StatementClass::Write, "a checkpoint to a directory")?;
        self.authorize_path(
            dir,
            &[Privilege::Modify, Privilege::Create],
            StatementClass::Write,
        )
        .await
    }
}

/// Unregisters a memory consumer when dropped.
struct Unregister {
    memory: Arc<dyn MemoryPool>,
    consumer: ConsumerId,
}

impl Drop for Unregister {
    fn drop(&mut self) {
        self.memory.unregister(self.consumer);
    }
}

/// A failure to make the checkpoint directory, naming it as configured.
fn spill_io_error(shown: &str, reason: &str) -> KrishivError {
    krishiv_common::error::KrishivSpillIoError {
        operation: "create".to_owned(),
        path: shown.to_owned(),
        reason: format!("{reason}; set `spark.checkpoint.dir` to a writable local directory"),
    }
    .into()
}

/// Writes `batches` to a spill-format file in a directory of its own under `dir`.
async fn write_file(
    session: &Session,
    dir: &CheckedDir,
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<
    (
        SpillFile,
        Arc<Mutex<Option<SpillManager>>>,
        crate::cache::Held,
    ),
    KrishivError,
> {
    // The directory is opened once, link by link, and the files are made through that descriptor:
    // a link put at the path after the check leads nowhere (Linux; elsewhere the re-check before
    // the write is all there is).
    #[cfg(target_os = "linux")]
    let (dir, held): (PathBuf, crate::cache::Held) = match krishiv_io::AnchoredDir::open(&dir.path)
    {
        Ok(anchored) => (anchored.path(), Some(Arc::new(anchored))),
        Err(krishiv_io::AnchorError::Swapped(_)) => {
            // The audited denial only when the path now resolves elsewhere; a file where a
            // directory was checked is a storage error, as for an ordinary write.
            session.recheck_checkpoint_dir(dir)?;
            return Err(spill_io_error(
                &dir.shown,
                "a component of the path is not a directory",
            ));
        }
        Err(e) => return Err(spill_io_error(&dir.shown, &e.to_string())),
    };
    #[cfg(not(target_os = "linux"))]
    let (dir, held): (PathBuf, crate::cache::Held) = (dir.path.clone(), None);
    let state = &session.state;
    let canonical = crate::carrier::canonical_schema(Arc::clone(schema));
    let batches = batches
        .iter()
        .map(|b| {
            let b = RecordBatch::try_new_with_options(
                Arc::clone(schema),
                b.columns().to_vec(),
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
            )
            .map_err(|e| crate::session::internal(e.to_string()))?;
            crate::carrier::recarried(&b, &canonical).map(Batch::new)
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    let spill: Arc<Mutex<Option<SpillManager>>> = Arc::default();
    let disk = CacheDisk {
        executor: Arc::clone(&state.runtime.executor),
        spill: Arc::clone(&spill),
        config: SpillConfig {
            dir,
            ..SpillConfig::from_config(&state.runtime.config)
        },
        held: held.clone(),
    };
    let consumer = state.memory.register("checkpoint", None);
    // Unregisters on every exit path, a dropped (cancelled) future included.
    let _registered = Unregister {
        memory: Arc::clone(&state.memory),
        consumer,
    };
    let scratch = Reservation::new(Arc::clone(&state.memory), consumer);
    let file = disk.write(canonical, batches, scratch).await;
    // Poisoned or not, the manager stays with the file.
    drop(spill.lock().unwrap_or_else(PoisonError::into_inner));
    Ok((file?, spill, held))
}
