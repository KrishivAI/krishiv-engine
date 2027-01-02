// SPDX-License-Identifier: Apache-2.0
//! The pipeline catalog on a disk or in an object store, so that a restarted server knows its pipelines, their
//! versions and their runs (design `0.4-C0-durable-pipeline-catalog.md`).
//!
//! ```text
//! heads/<number, 20 digits>.json          the commit point: the head with the highest number is the catalog
//! pipelines/<pipeline id>/<uuid>.json     one state of one pipeline
//! deployments/<pipeline id>/<version>-<uuid>.json
//! runs/<pipeline id>/<uuid>.json          closed runs, RUNS_PER_FILE each
//! ```
//!
//! No file is ever replaced. A commit writes new files and then creates the next head; a crash before that changes
//! nothing. Creating a head is also the fence between two servers: the one that finds its number taken by another has
//! been replaced, and writes nothing from then on.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};

use futures::stream::{StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivPipelineCatalogReplaced};
use sha2::Digest as _;

use super::record::{PipelineDeployment, Sha256};
use super::run_record::RunRecord;
use super::store::PipelineCatalog;
use super::store::image::PipelineImage;
use crate::session::job_uuid;
use files::Files;
use format::{FileRef, Head, KeptRuns, NumberedRun, PipelineRecord, RunFile, unreadable};

pub(crate) mod clean;
pub(crate) mod files;
mod format;

const HEADS: &str = "heads";
const PIPELINES: &str = "pipelines";
const DEPLOYMENTS: &str = "deployments";
const RUNS: &str = "runs";

/// How many requests of one step are under way at a time.
const PARALLEL: usize = 32;

/// How many closed runs fill a file. Until then they are in the pipeline's record, which every change writes again.
const RUNS_PER_FILE: usize = 20;

/// How often a start reads the catalog again because another server wrote a head meanwhile.
const MAX_START_ATTEMPTS: u32 = 20;

/// Where a run is kept.
#[derive(Debug, Clone)]
struct PlacedRun {
    /// Its place in the order of acceptance.
    seq: u64,
    /// The file it is in; `None` for one in the pipeline's record.
    file: Option<FileRef>,
}

/// The files of one pipeline that the newest head names.
#[derive(Debug, Clone, Default)]
struct Written {
    deployments: BTreeMap<u64, FileRef>,
    runs: BTreeMap<String, PlacedRun>,
}

/// A file to write before a head.
struct Upload {
    path: String,
    bytes: Vec<u8>,
}

/// The one writer of a durable pipeline catalog.
pub(crate) struct CatalogFile {
    files: Files,
    /// The number of the newest head known to be of this server.
    number: u64,
    /// The last head whose commit succeeded.
    head: Head,
    /// What `head` names.
    written: BTreeMap<String, Written>,
    /// The newest stored head can be another one than `head`: of a commit that was reported as failed. Until the next
    /// head is written, nothing tells which files the stored one names.
    unsettled: bool,
    /// Set once another server took the catalog over, and never cleared.
    replaced: bool,
}

/// This server's hold on the catalog, for what it writes elsewhere.
///
/// The catalog itself is safe from a server that was replaced, whose next head is refused. A dataset's table is not:
/// it knows neither server, only the epochs of their commits.
#[derive(Clone)]
pub(crate) struct Tenure {
    files: Files,
    instance: String,
    term: u64,
}

impl Tenure {
    /// The number of the head this server took the catalog over with: larger for every later server.
    pub(crate) fn term(&self) -> u64 {
        self.term
    }

    /// Asks the store whether this server still writes the catalog.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_CATALOG_REPLACED` when another server wrote the newest head, and
    /// `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store does not tell.
    pub(crate) async fn check(&self) -> Result<(), KrishivError> {
        for _ in 0..MAX_START_ATTEMPTS {
            // The newest head is never deleted, so an older one than ours is of a catalog put in the place of this one.
            let newest = newest_head(&self.files).await?;
            let Some(newest) = newest.filter(|newest| *newest >= self.term) else {
                return Err(replaced());
            };
            let path = head_path(newest);
            // Gone again: a newer head was written meanwhile, and the cleaning deleted this one.
            let Some(bytes) = self.files.read(&path).await? else {
                continue;
            };
            return if wrote(&path, &bytes, &self.instance) {
                Ok(())
            } else {
                Err(replaced())
            };
        }
        Err(files::busy())
    }
}

/// Without the location, which can be private.
impl std::fmt::Debug for Tenure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tenure")
            .field("term", &self.term)
            .finish_non_exhaustive()
    }
}

/// What creating a head told.
enum HeadWrite {
    /// The head is the newest one.
    Ours,
    /// The number holds a head of this server whose answer was lost, and which was reported as failed.
    OlderOfOurs,
    /// Another server wrote a head after the ones of this server.
    Theirs,
}

impl CatalogFile {
    /// Reads the catalog in `files` and takes it over from the server that wrote it last, whose next commit fails.
    /// A directory without any file is a new catalog.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_RECORD_UNREADABLE`, naming the file, when one is missing, damaged or newer than this build:
    /// the older server then stays the writer. `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store fails, and
    /// `KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE` for a store that cannot keep two writers apart.
    pub(crate) async fn open(
        files: Files,
        instance: String,
    ) -> Result<(Self, PipelineCatalog), KrishivError> {
        files.require_exclusive_create().await?;
        for _ in 0..MAX_START_ATTEMPTS {
            let newest = newest_head(&files).await?;
            let loaded = load(&files, newest).await;
            let (catalog_id, pipelines, written, catalog) = match loaded {
                Ok(loaded) => loaded,
                // The older server went on meanwhile, and its cleaning can have deleted what this head names.
                Err(_) if newest_head(&files).await? != newest => continue,
                Err(e) => return Err(e),
            };
            let mut this = Self {
                files: files.clone(),
                number: newest.unwrap_or(0),
                head: Head {
                    catalog_id,
                    instance: instance.clone(),
                    commit: job_uuid(),
                    pipelines,
                },
                written,
                unsettled: false,
                replaced: false,
            };
            let next = after(this.number)?;
            if matches!(this.create_head(next, &this.head).await?, HeadWrite::Ours) {
                this.number = next;
                return Ok((this, catalog));
            }
        }
        Err(files::busy())
    }

    /// The hold this server has on the catalog. Asked before the first [`commit`](Self::commit), whose heads are newer
    /// than the one [`open`](Self::open) wrote.
    pub(crate) fn tenure(&self) -> Tenure {
        Tenure {
            files: self.files.clone(),
            instance: self.head.instance.clone(),
            term: self.number,
        }
    }

    /// The id of the catalog, which it keeps for good.
    pub(crate) fn catalog_id(&self) -> &str {
        &self.head.catalog_id
    }

    /// Makes `images` the state of their pipelines, all in one step, and leaves the others as they are. Writes nothing
    /// when nothing changed, unless the commit before this one failed and may have left its head behind.
    ///
    /// After an error the catalog on disk is the old one, or rarely the new one, when only the answer was lost; the
    /// next commit that succeeds writes what this server then holds in either case. Stopping to poll the future is
    /// such an error.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_CATALOG_REPLACED` once another server took the catalog over: every later commit fails too.
    /// `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store fails.
    pub(crate) async fn commit<I>(&mut self, images: &[I]) -> Result<(), KrishivError>
    where
        I: Borrow<PipelineImage> + Sync,
    {
        if self.replaced {
            return Err(replaced());
        }
        let mut head = self.head.clone();
        let mut uploads = Vec::new();
        let mut written = Vec::new();
        for image in images {
            let image = image.borrow();
            let old = self.written.get(&image.id).cloned().unwrap_or_default();
            let (record, now, mut own) = plan(image, &old)?;
            let bytes = format::encode(&record)?;
            let sha256 = digest(&bytes);
            if head
                .pipelines
                .get(&image.id)
                .is_some_and(|last| last.sha256 == sha256)
            {
                continue;
            }
            let file = FileRef {
                name: format!("{}.json", job_uuid()),
                sha256,
            };
            own.push(Upload {
                path: format!("{PIPELINES}/{}/{}", image.id, file.name),
                bytes,
            });
            uploads.append(&mut own);
            head.pipelines.insert(image.id.clone(), file);
            written.push((image.id.clone(), now));
        }
        if written.is_empty() && !self.unsettled {
            return Ok(());
        }
        futures::stream::iter(uploads)
            .map(|upload| self.upload(upload))
            .buffer_unordered(PARALLEL)
            .try_collect::<()>()
            .await?;
        head.commit = job_uuid();
        // Before the first request, so that it also holds when this future is dropped while one is under way.
        self.unsettled = true;
        loop {
            let next = after(self.number)?;
            match self.create_head(next, &head).await? {
                HeadWrite::Ours => {
                    self.number = next;
                    self.head = head;
                    self.written.extend(written);
                    self.unsettled = false;
                    return Ok(());
                }
                // Its change was reported as failed; the head after it takes it back.
                HeadWrite::OlderOfOurs => self.number = next,
                HeadWrite::Theirs => {
                    self.replaced = true;
                    return Err(replaced());
                }
            }
        }
    }

    /// Whether the head `newest`, seen in the store, shows that another server took the catalog over; every later
    /// commit then fails. A head that cannot be read for a failure of the store shows nothing yet.
    pub(crate) async fn taken_over(&mut self, newest: u64) -> bool {
        if self.replaced || newest <= self.number {
            return false;
        }
        let path = head_path(newest);
        let Ok(found) = self.files.read(&path).await else {
            return false;
        };
        // This server deletes no head above its own.
        let own = found.is_some_and(|bytes| wrote(&path, &bytes, &self.head.instance));
        self.replaced = !own;
        !own
    }

    async fn upload(&self, upload: Upload) -> Result<(), KrishivError> {
        let Upload { path, bytes } = upload;
        if self.files.create(&path, bytes).await? {
            Ok(())
        } else {
            Err(unreadable(format!("the new file {path} already exists")))
        }
    }

    async fn create_head(&self, number: u64, head: &Head) -> Result<HeadWrite, KrishivError> {
        let path = head_path(number);
        if !self.files.create(&path, format::encode(head)?).await? {
            // Gone again: the cleaning of a server that is many heads ahead deleted it.
            let Some(bytes) = self.files.read(&path).await? else {
                return Ok(HeadWrite::Theirs);
            };
            // One this build cannot read is of a newer build, so not of this server.
            let Ok(found) = format::decode::<Head>(&path, &bytes) else {
                return Ok(HeadWrite::Theirs);
            };
            if found.instance != head.instance {
                return Ok(HeadWrite::Theirs);
            }
            if found.commit != head.commit {
                return Ok(HeadWrite::OlderOfOurs);
            }
        }
        // The number can have been free because the head that took it was deleted since. The newest head never is.
        Ok(if newest_head(&self.files).await? == Some(number) {
            HeadWrite::Ours
        } else {
            HeadWrite::Theirs
        })
    }
}

/// Whether the server `instance` wrote the head `bytes` at `path`. One this build cannot read is of a newer build, so not
/// of this server.
fn wrote(path: &str, bytes: &[u8], instance: &str) -> bool {
    format::decode::<Head>(path, bytes).is_ok_and(|head| head.instance == instance)
}

fn replaced() -> KrishivError {
    KrishivPipelineCatalogReplaced {}.into()
}

fn after(number: u64) -> Result<u64, KrishivError> {
    number
        .checked_add(1)
        .ok_or_else(|| unreadable(format!("no head can follow {}", head_path(number))))
}

fn head_path(number: u64) -> String {
    format!("{HEADS}/{number:020}.json")
}

/// The number of the head at `path`; `None` for any other file.
fn head_number(path: &str) -> Option<u64> {
    let number = path
        .strip_prefix(HEADS)?
        .strip_prefix('/')?
        .strip_suffix(".json")?;
    (number.len() == 20 && number.bytes().all(|b| b.is_ascii_digit()))
        .then(|| number.parse().ok())
        .flatten()
}

/// The number of the newest stored head.
pub(crate) async fn newest_head(files: &Files) -> Result<Option<u64>, KrishivError> {
    let heads = files.list(HEADS).await?;
    Ok(heads
        .iter()
        .filter_map(|file| head_number(&file.path))
        .max())
}

fn digest(bytes: &[u8]) -> Sha256 {
    Sha256(sha2::Sha256::digest(bytes).into())
}

/// Refuses an id or a file name that is more than one plain part of a path.
fn plain<'a>(name: &'a str, path: &str) -> Result<&'a str, KrishivError> {
    let ok = !name.is_empty()
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(name)
    } else {
        Err(unreadable(format!(
            "{path} names a file that cannot be one of its own"
        )))
    }
}

/// The record of `image`, what is written once it is committed, and the deployments and runs to write before it.
fn plan(
    image: &PipelineImage,
    old: &Written,
) -> Result<(PipelineRecord, Written, Vec<Upload>), KrishivError> {
    let id = plain(&image.id, "a pipeline")?;
    let mut uploads = Vec::new();
    let mut deployments = BTreeMap::new();
    for (version, deployment) in &image.deployments {
        // A version never changes, so its file stays.
        let file = if let Some(file) = old.deployments.get(version) {
            file.clone()
        } else {
            let bytes = deployment.encode()?;
            let file = FileRef {
                name: format!("{version}-{}.json", job_uuid()),
                sha256: digest(&bytes),
            };
            uploads.push(Upload {
                path: format!("{DEPLOYMENTS}/{id}/{}", file.name),
                bytes,
            });
            file
        };
        deployments.insert(*version, file);
    }

    let mut next = old.runs.values().map(|run| run.seq + 1).max().unwrap_or(0);
    let mut runs = BTreeMap::new();
    let mut loose = Vec::new();
    for run in &image.runs {
        let placed = old.runs.get(&run.run_id).cloned().unwrap_or_else(|| {
            let seq = next;
            next += 1;
            PlacedRun { seq, file: None }
        });
        if placed.file.is_none() {
            loose.push((placed.seq, run));
        }
        runs.insert(run.run_id.clone(), placed);
    }
    loop {
        let closed: Vec<_> = loose
            .iter()
            .filter(|(_, run)| !run.is_open())
            .take(RUNS_PER_FILE)
            .copied()
            .collect();
        if closed.len() < RUNS_PER_FILE {
            break;
        }
        let bytes = format::encode(&RunFile {
            pipeline_id: id.to_owned(),
            runs: closed.iter().map(numbered).collect(),
        })?;
        let file = FileRef {
            name: format!("{}.json", job_uuid()),
            sha256: digest(&bytes),
        };
        uploads.push(Upload {
            path: format!("{RUNS}/{id}/{}", file.name),
            bytes,
        });
        let filed: BTreeSet<u64> = closed.iter().map(|(seq, _)| *seq).collect();
        loose.retain(|(seq, _)| !filed.contains(seq));
        for placed in runs.values_mut().filter(|run| filed.contains(&run.seq)) {
            placed.file = Some(file.clone());
        }
    }
    // A file goes with the last run in it that the catalog keeps. Until then the record tells which of its runs those
    // are, so that a restart does not bring the others back.
    let mut kept: BTreeMap<FileRef, BTreeSet<u64>> = BTreeMap::new();
    for run in runs.values() {
        if let Some(file) = &run.file {
            kept.entry(file.clone()).or_default().insert(run.seq);
        }
    }
    let record = PipelineRecord::new(
        image,
        deployments.clone(),
        loose.iter().map(numbered).collect(),
        kept.into_iter()
            .map(|(file, seqs)| KeptRuns { file, seqs })
            .collect(),
    );
    Ok((record, Written { deployments, runs }, uploads))
}

fn numbered((seq, run): &(u64, &RunRecord)) -> NumberedRun {
    NumberedRun {
        seq: *seq,
        run: (*run).clone(),
    }
}

type Loaded = (
    String,
    BTreeMap<String, FileRef>,
    BTreeMap<String, Written>,
    PipelineCatalog,
);

/// The catalog the head `newest` names, or a new one when there is no file at all.
async fn load(files: &Files, newest: Option<u64>) -> Result<Loaded, KrishivError> {
    let Some(number) = newest else {
        // Pipelines without a head are a catalog that lost its heads. Starting an empty one over it would give every
        // pipeline a new id.
        for dir in [PIPELINES, DEPLOYMENTS, RUNS] {
            if !files.list(dir).await?.is_empty() {
                return Err(unreadable(format!(
                    "there are files in {dir}/ but no head in {HEADS}/"
                )));
            }
        }
        return Ok((
            job_uuid(),
            BTreeMap::new(),
            BTreeMap::new(),
            PipelineCatalog::default(),
        ));
    };
    let path = head_path(number);
    let head: Head = format::decode(&path, &read(files, &path).await?)?;
    // Made outside the stream, whose closure would keep this future from being `Send`.
    let loading: Vec<_> = head
        .pipelines
        .iter()
        .map(|(id, file)| load_pipeline(files, &path, id, file))
        .collect();
    let pipelines: Vec<(PipelineImage, Written)> = futures::stream::iter(loading)
        .buffer_unordered(PARALLEL)
        .try_collect()
        .await?;
    let mut written = BTreeMap::new();
    let mut images = Vec::with_capacity(pipelines.len());
    for (image, files) in pipelines {
        written.insert(image.id.clone(), files);
        images.push(image);
    }
    let catalog = PipelineCatalog::from_images(images).map_err(|conflict| {
        let [one, other] = conflict.pipeline_ids;
        unreadable(format!(
            "the pipelines {one} and {other} have the same {}",
            conflict.what
        ))
    })?;
    Ok((head.catalog_id, head.pipelines, written, catalog))
}

async fn load_pipeline(
    files: &Files,
    head: &str,
    id: &str,
    file: &FileRef,
) -> Result<(PipelineImage, Written), KrishivError> {
    let path = format!(
        "{PIPELINES}/{}/{}",
        plain(id, head)?,
        plain(&file.name, head)?
    );
    let mut record: PipelineRecord =
        format::decode(&path, &read_checked(files, &path, file).await?)?;
    if record.pipeline_id != id {
        return Err(unreadable(format!(
            "the file {path} is of another pipeline"
        )));
    }
    let mut written = Written {
        deployments: std::mem::take(&mut record.deployments),
        runs: BTreeMap::new(),
    };
    let mut runs: BTreeMap<u64, RunRecord> = BTreeMap::new();
    let mut place = |numbered: Vec<NumberedRun>, file: Option<&FileRef>, path: &str| {
        for NumberedRun { seq, run } in numbered {
            let placed = PlacedRun {
                seq,
                file: file.cloned(),
            };
            if written.runs.insert(run.run_id.clone(), placed).is_some()
                || runs.insert(seq, run).is_some()
            {
                return Err(unreadable(format!("the file {path} holds a run twice")));
            }
        }
        Ok(())
    };
    place(std::mem::take(&mut record.runs), None, &path)?;
    for KeptRuns { file, seqs } in std::mem::take(&mut record.run_files) {
        let path = format!("{RUNS}/{id}/{}", plain(&file.name, &path)?);
        let mut found: RunFile = format::decode(&path, &read_checked(files, &path, &file).await?)?;
        if found.pipeline_id != id {
            return Err(unreadable(format!(
                "the file {path} is of another pipeline"
            )));
        }
        found.runs.retain(|run| seqs.contains(&run.seq));
        if found.runs.len() != seqs.len() {
            return Err(unreadable(format!(
                "the file {path} does not hold the runs it is named for"
            )));
        }
        place(found.runs, Some(&file), &path)?;
    }
    let mut image = record.into_image();
    image.runs = runs.into_values().collect();
    for (version, file) in &written.deployments {
        let path = format!("{DEPLOYMENTS}/{id}/{}", plain(&file.name, &path)?);
        let bytes = read_checked(files, &path, file).await?;
        let deployment = PipelineDeployment::decode(&bytes).map_err(|e| {
            tracing::warn!("the deployment in {path} of the pipeline catalog: {e}");
            unreadable(format!(
                "this build cannot read the deployment in the file {path}"
            ))
        })?;
        if deployment.pipeline_id != id || deployment.version != *version {
            return Err(unreadable(format!(
                "the file {path} is of another deployment"
            )));
        }
        image.deployments.insert(*version, deployment.into());
    }
    if !image.deployments.contains_key(&image.row.current_version) {
        return Err(unreadable(format!(
            "the file {path} does not name the deployment of its current version"
        )));
    }
    Ok((image, written))
}

async fn read(files: &Files, path: &str) -> Result<Vec<u8>, KrishivError> {
    files
        .read(path)
        .await?
        .ok_or_else(|| unreadable(format!("the file {path} is missing")))
}

/// The content of `path`, which must be the one its name was recorded with.
async fn read_checked(files: &Files, path: &str, file: &FileRef) -> Result<Vec<u8>, KrishivError> {
    let bytes = read(files, path).await?;
    if digest(&bytes) == file.sha256 {
        Ok(bytes)
    } else {
        Err(unreadable(format!(
            "the file {path} does not have the content that was written"
        )))
    }
}

#[cfg(test)]
#[path = "catalog_file_tests.rs"]
pub(super) mod tests;
