// SPDX-License-Identifier: Apache-2.0
//! The one task that writes a server's durable pipeline catalog (design `0.4-C0-durable-pipeline-catalog.md` §3, §4).
//!
//! A change is applied to a copy of the catalog, written, and only then shown to readers, so that nobody sees a state
//! a crash can take back. The changes that arrive while a head is written go into the next head together. A caller that
//! waits is told of a failed write and nothing changed; what a caller cannot wait for is owed and tried again.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::future::{Either, select};
use krishiv_common::config::{Config, PIPELINE_CATALOG_LOCATION};
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivPipelineCatalogUnavailable, KrishivPipelineRunAbandoned,
};
use krishiv_exec::files::{ObjectPaths, PathLocator as _};
use krishiv_exec::{Executor, TaskHandle, TokioClock};
use krishiv_io::{IoScheduler, StoreId, StoreRegistry};
use krishiv_memory::Clock as _;
use tokio::sync::{mpsc, oneshot};

use super::catalog_file::clean::{self, Listing};
use super::catalog_file::files::Files;
use super::catalog_file::{CatalogFile, Tenure, newest_head};
use super::run_record::{RunError, RunRecord};
use super::storage::{catalog_location, located};
use super::store::PipelineCatalog;
use super::store::image::PipelineImage;
use crate::access::pipeline_catalog::CatalogPlace;
use crate::store::InMemoryCatalogStore;

/// How long owed changes wait for the store before they are tried again without another change.
const OWED_RETRY: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 5_000 });

/// How often a server looks whether another one took its catalog over. Without a change of its own it would not notice.
const PLACE_CHECK: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 10_000 });

const CLEANING_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// What a change did, to be told once it is written or could not be.
struct Applied {
    /// Whether cached plans are stale once it shows.
    deployed: bool,
    tell: Box<dyn FnOnce(Result<(), KrishivError>) + Send>,
}

type Change = Box<dyn FnOnce(&mut PipelineCatalog) -> Applied + Send>;

/// A change nobody waits for, which must not be lost when the store is down.
struct Owed {
    /// Made again to the newest state after a failed write.
    change: Box<dyn Fn(&mut PipelineCatalog) + Send>,
    /// Called once the change is written and shown.
    done: Box<dyn FnOnce() + Send>,
}

enum Message {
    Change(Change),
    Owed(Owed),
    /// Asks which files of a listing can go.
    Stale(Listing, oneshot::Sender<Vec<String>>),
    /// The number of the newest head in the store.
    Newest(u64),
}

/// The way to the writer task, which ends when this is dropped and everything sent before is written.
#[derive(Debug, Clone)]
pub(crate) struct Writer {
    messages: mpsc::UnboundedSender<Message>,
}

/// The answer to one change.
pub(crate) struct Answer<R>(oneshot::Receiver<Result<R, KrishivError>>);

impl Writer {
    /// Hands `change` over at once; it is made whether or not the answer is awaited. `deployed` tells from its result
    /// whether plans can depend on it.
    pub(crate) fn send<R: Send + 'static>(
        &self,
        change: impl FnOnce(&mut PipelineCatalog) -> R + Send + 'static,
        deployed: impl FnOnce(&R) -> bool + Send + 'static,
    ) -> Answer<R> {
        let (sender, answer) = oneshot::channel();
        let change: Change = Box::new(move |catalog| {
            let result = change(catalog);
            Applied {
                deployed: deployed(&result),
                tell: Box::new(move |written| {
                    // Nobody may be waiting any more.
                    let _ = sender.send(written.map(|()| result));
                }),
            }
        });
        // After the writer ended, the answer's channel is closed, which `wait` reports.
        let _ = self.messages.send(Message::Change(change));
        Answer(answer)
    }

    /// Hands over a change that is tried until it is written or another server takes the catalog over. It is made
    /// before every change sent later. A server that ends first leaves it to the next one, which closes its runs.
    pub(crate) fn owe(
        &self,
        change: impl Fn(&mut PipelineCatalog) + Send + 'static,
        done: impl FnOnce() + Send + 'static,
    ) {
        let owed = Owed {
            change: Box::new(change),
            done: Box::new(done),
        };
        let _ = self.messages.send(Message::Owed(owed));
    }
}

impl<R> Answer<R> {
    /// The result of the change, once it is written.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store failed and `KRISHIV_PIPELINE_CATALOG_REPLACED` when
    /// another server took the catalog over: no reader ever saw the change.
    pub(crate) async fn wait(self) -> Result<R, KrishivError> {
        self.0.await.unwrap_or_else(|_| {
            Err(KrishivPipelineCatalogUnavailable {
                reason: "this server no longer writes it".to_owned(),
            }
            .into())
        })
    }
}

/// A catalog this server took over and has not begun to change.
pub(crate) struct Opened {
    file: CatalogFile,
    files: Files,
    catalog: PipelineCatalog,
    tenure: Tenure,
    /// Holds the credentials of the catalog's store, which leaves the scheduler with it.
    stores: Arc<StoreRegistry>,
}

/// Where the pipeline catalog of `config` is, if it has one. The folder need not exist yet.
///
/// # Errors
/// Those of [`catalog_location`]; `KRISHIV_INVALID_CONFIG_VALUE` for a local folder on a system where sessions cannot be
/// kept out of it; `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` for a local folder whose links cannot be followed.
pub(crate) fn place(config: &Config) -> Result<Option<CatalogPlace>, KrishivError> {
    // The store that follows no link into the folder exists on Unix only.
    place_where(config, cfg!(unix))
}

/// [`place`] on a system whose local file store `keeps_out` of the folder, or does not.
pub(super) fn place_where(
    config: &Config,
    keeps_out: bool,
) -> Result<Option<CatalogPlace>, KrishivError> {
    let Some(location) = catalog_location(config)? else {
        return Ok(None);
    };
    if !keeps_out && located(&location).starts_with("file:") {
        return Err(crate::egress::invalid(
            PIPELINE_CATALOG_LOCATION.key,
            "(redacted)",
            "a local folder is supported on Unix only; use an object store, such as s3://bucket/pipelines",
        ));
    }
    let place = CatalogPlace::of(&location).ok_or_else(|| KrishivPipelineCatalogUnavailable {
        reason: "its folder cannot be resolved".to_owned(),
    })?;
    Ok(Some(place))
}

/// Opens the catalog at `krishiv.pipeline.catalogLocation` for the server `instance` and fails the runs that the
/// servers before it left open. `None` when the setting is unset. Blocks the calling thread, which may be one of an
/// async runtime.
///
/// # Errors
/// The errors of [`CatalogFile::open`] and of the setting: the server does not start.
pub(crate) fn open(
    config: &Arc<Config>,
    io: &Arc<IoScheduler>,
    executor: &dyn Executor,
    instance: &str,
) -> Result<Option<Opened>, KrishivError> {
    let Some(location) = catalog_location(config)? else {
        return Ok(None);
    };
    // The server's own `fs.*` settings, never those of a session.
    let stores = Arc::new(krishiv_io::query_registry(Arc::clone(config), io));
    let files = files_at(&location, io, &stores)?;
    let handle = executor.io_handle();
    let server = Arc::clone(config);
    let opening = open_files(files, instance.to_owned(), server);
    // `block_on` panics on a thread that runs async code, which the caller's may.
    let opened = std::thread::scope(|scope| scope.spawn(|| handle.block_on(opening)).join());
    let (file, files, catalog, tenure) = opened.unwrap_or_else(|_| {
        Err(KrishivPipelineCatalogUnavailable {
            reason: "opening it ended without a result".to_owned(),
        }
        .into())
    })?;
    Ok(Some(Opened {
        file,
        files,
        catalog,
        tenure,
        stores,
    }))
}

fn files_at(
    location: &str,
    io: &Arc<IoScheduler>,
    stores: &Arc<StoreRegistry>,
) -> Result<Files, KrishivError> {
    let place = located(location);
    if let Some(path) = place.strip_prefix("file://") {
        return Ok(Files::local(PathBuf::from(path)));
    }
    let paths = ObjectPaths::new(
        StoreId::new(crate::session::LOCAL_STORE),
        "/",
        Arc::clone(io),
        Arc::clone(stores),
    );
    let at = paths.locate(&place)?;
    Ok(Files::remote(io.context(), at.store, at.path))
}

async fn open_files(
    files: Files,
    instance: String,
    config: Arc<Config>,
) -> Result<(CatalogFile, Files, PipelineCatalog, Tenure), KrishivError> {
    let (mut file, loaded) = CatalogFile::open(files.clone(), instance.clone()).await?;
    let tenure = file.tenure();
    let mut catalog = loaded.clone();
    let now = crate::table_commands::now_ms();
    let reached = |pipeline: &PipelineImage, run: &RunRecord| {
        super::run::may_have_refreshed(&config, pipeline, run)
    };
    let gone: BTreeSet<String> = catalog.instances_at_work();
    for other in gone.iter().filter(|other| **other != instance) {
        let runs = catalog.abandon_runs(other, abandoned, reached, now);
        tracing::warn!("{runs} pipeline runs of a server that is gone were closed as failed");
    }
    file.commit(&catalog.changed_since(&loaded)).await?;
    Ok((file, files, catalog, tenure))
}

pub(super) fn abandoned(pipeline: &PipelineImage, run: &RunRecord) -> RunError {
    let name = pipeline.name.as_ref().or(pipeline.aliases.first());
    let error = KrishivError::from(KrishivPipelineRunAbandoned {
        run_id: run.run_id.clone(),
        pipeline: name.unwrap_or(&pipeline.id).clone(),
    });
    let class = error.error_class();
    RunError {
        class: class.name().to_owned(),
        sqlstate: class.sql_state().map(str::to_owned),
    }
}

impl Opened {
    /// The catalog as it was loaded.
    pub(crate) fn catalog(&self) -> &PipelineCatalog {
        &self.catalog
    }

    /// The files, whose creates a test can make fail.
    #[cfg(test)]
    pub(crate) fn files(&self) -> Files {
        self.files.clone()
    }

    /// The id of the catalog, which it keeps for good.
    pub(crate) fn catalog_id(&self) -> &str {
        self.file.catalog_id()
    }

    /// This server's hold on the catalog.
    pub(crate) fn tenure(&self) -> Tenure {
        self.tenure.clone()
    }

    /// Starts the writer, which shows each written state in `store`.
    pub(crate) fn start(
        self,
        store: Weak<InMemoryCatalogStore>,
        executor: &dyn Executor,
    ) -> Writer {
        let (messages, waiting) = mpsc::unbounded_channel();
        let io = executor.io_handle();
        let cleaning = clean_daily(self.files.clone(), messages.downgrade());
        let watching = watch_place(self.files.clone(), messages.downgrade());
        let chores = [
            AbortOnDrop(TaskHandle::new(io.spawn(cleaning))),
            AbortOnDrop(TaskHandle::new(io.spawn(watching))),
        ];
        // Dropping the handle detaches the task: it ends with the last sender.
        drop(io.spawn(self.write(waiting, store, chores)));
        Writer { messages }
    }

    async fn write(
        self,
        mut messages: mpsc::UnboundedReceiver<Message>,
        store: Weak<InMemoryCatalogStore>,
        chores: [AbortOnDrop; 2],
    ) {
        let Self {
            mut file,
            catalog: mut current,
            stores,
            files: _,
            tenure: _,
        } = self;
        let mut chores = Some(chores);
        let mut owed: Vec<Owed> = Vec::new();
        let mut ended = false;
        while !ended {
            let first = next_message(&mut messages, !owed.is_empty()).await;
            ended = matches!(first, Waited::Ended);
            let mut next = current.clone();
            for owed in &owed {
                (owed.change)(&mut next);
            }
            let mut answers = Vec::new();
            let mut deployed = false;
            let mut newest = 0;
            let mut message = match first {
                Waited::Message(message) => Some(message),
                Waited::Retry | Waited::Ended => None,
            };
            while let Some(now) = message {
                match now {
                    Message::Change(change) => {
                        let applied = change(&mut next);
                        deployed |= applied.deployed;
                        answers.push(applied.tell);
                    }
                    Message::Owed(new) => {
                        (new.change)(&mut next);
                        owed.push(new);
                    }
                    Message::Stale(listing, answer) => {
                        let _ = answer.send(file.stale(listing));
                    }
                    Message::Newest(number) => newest = newest.max(number),
                }
                message = messages.try_recv().ok();
            }
            let taken = file.taken_over(newest).await;
            if answers.is_empty() && owed.is_empty() && !taken {
                continue;
            }
            // Fails for a server that was replaced also when nothing changed.
            let written = file.commit(&next.changed_since(&current)).await;
            match &written {
                Ok(()) => {
                    current = next;
                    if let Some(store) = store.upgrade() {
                        store.show_pipelines(current.clone(), deployed);
                    }
                    for owed in owed.drain(..) {
                        (owed.done)();
                    }
                }
                Err(e) if e.error_class() == ErrorClass::KrishivPipelineCatalogReplaced => {
                    // For good: this server's runs end at their next member, and it takes no pipeline call.
                    current.stop_runs();
                    owed.clear();
                    // Nothing is left to clean or to look for.
                    chores = None;
                    if let Some(store) = store.upgrade() {
                        store.lose_pipelines(current.clone(), e.clone());
                    }
                }
                Err(_) => {}
            }
            for tell in answers {
                tell(written.clone());
            }
        }
        drop((chores, stores));
    }
}

enum Waited {
    Message(Message),
    /// The owed changes are due again.
    Retry,
    /// Every sender is gone.
    Ended,
}

async fn next_message(messages: &mut mpsc::UnboundedReceiver<Message>, owed: bool) -> Waited {
    let next = async {
        let message = messages.recv().await;
        message.map_or(Waited::Ended, Waited::Message)
    };
    if !owed {
        return next.await;
    }
    let Ok(sleep) = TokioClock.sleep_until(TokioClock.now() + OWED_RETRY) else {
        return next.await;
    };
    match select(pin!(next), sleep).await {
        Either::Left((next, _)) => next,
        Either::Right(((), _)) => Waited::Retry,
    }
}

struct AbortOnDrop(TaskHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Tells the writer which head is the newest one, again and again. A failure shows nothing; the next look comes soon.
async fn watch_place(files: Files, writer: mpsc::WeakUnboundedSender<Message>) {
    loop {
        let Ok(sleep) = TokioClock.sleep_until(TokioClock.now() + PLACE_CHECK) else {
            return;
        };
        sleep.await;
        if let Ok(Some(newest)) = newest_head(&files).await {
            let Some(writer) = writer.upgrade() else {
                return;
            };
            let _ = writer.send(Message::Newest(newest));
        }
    }
}

/// Cleans now and once a day. A failure is in the log already, and the next cleaning finds what is left.
async fn clean_daily(files: Files, writer: mpsc::WeakUnboundedSender<Message>) {
    loop {
        let _ = clean_once(&files, &writer).await;
        let Ok(sleep) = TokioClock.sleep_until(TokioClock.now() + CLEANING_INTERVAL) else {
            return;
        };
        sleep.await;
    }
}

async fn clean_once(
    files: &Files,
    writer: &mpsc::WeakUnboundedSender<Message>,
) -> Result<(), KrishivError> {
    let listing = clean::list(files, crate::table_commands::now_ms()).await?;
    let (sender, stale) = oneshot::channel();
    if let Some(writer) = writer.upgrade() {
        let _ = writer.send(Message::Stale(listing, sender));
    }
    match stale.await {
        Ok(stale) => clean::delete(files, &stale).await,
        // The writer ended.
        Err(_) => Ok(()),
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
pub(super) mod tests;
