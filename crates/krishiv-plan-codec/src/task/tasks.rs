// SPDX-License-Identifier: Apache-2.0
//! A batch of tasks of one stage.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_exec::physical::{
    ExchangeId, ExchangeInput, MarksId, ScanId, ScanSplits, SplitFileRef, TaskSpec,
};
use krishiv_exec::values::BuildMarks;
use krishiv_io::split::{FilePartition, FileSplit};
use krishiv_io::{ByteRange, FilterId, KeyFilter, StoreId, VersionToken};
use krishiv_types::stream::QueryId;
use object_store::path::Path;

use super::parts::{narrow, read_query, require, some, unique, write_query};
use super::secret::{OpaqueBytes, Token};
use super::{TaskError, proto};

/// Whether a second read of a scan gives the same rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Repeatability {
    /// It does.
    Pinned,
    /// It does if the files did not change; the worker checks that on the
    /// read that returns the rows.
    IfUnchanged,
    /// It may not.
    NotRepeatable,
}

/// Kind 4: tasks of one stage.
#[derive(Debug, Clone)]
pub struct RunTasks {
    /// The query.
    pub query: QueryId,
    /// The stage; the same as in each task.
    pub stage: u32,
    /// The revision of the stage's plan that the tasks need.
    pub plan_revision: u32,
    /// The tasks; never empty.
    pub tasks: Vec<TaskOrder>,
    /// The cache fills that the tasks write or read.
    pub cache_fills: Vec<CacheFill>,
    /// What the tasks share of each connector scan.
    pub connector_scans: Vec<ConnectorScan>,
    /// The same for each Python data source.
    pub python_scans: Vec<ConnectorScan>,
    /// What the tasks share of a connector's write.
    pub connector_write: Option<OpaqueBytes>,
}

/// One task: what the executor needs, and what the worker needs besides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOrder {
    /// What the executor needs. Its filters are the ones that have keys.
    pub spec: TaskSpec,
    /// Per scan of `spec`; one that is not here is
    /// [`Repeatability::NotRepeatable`].
    pub repeatable: BTreeMap<ScanId, Repeatability>,
    /// Per exchange of `spec`; one that is not here is
    /// [`InputDetail::default`].
    pub inputs: BTreeMap<ExchangeId, InputDetail>,
    /// The filters whose producer failed: they drop nothing.
    pub disabled_filters: BTreeSet<FilterId>,
    /// Per build bitmap of `spec`: the content number of the build stage
    /// whose rows it counts. Every bitmap has one.
    pub marks_content: BTreeMap<MarksId, u64>,
    /// The splits of each connector and Python scan of the batch, per
    /// partition.
    pub connector_splits: BTreeMap<ScanId, Vec<OpaqueBytes>>,
}

impl TaskOrder {
    /// The order of a task that needs nothing besides its spec.
    #[must_use]
    pub fn new(spec: TaskSpec) -> Self {
        Self {
            spec,
            repeatable: BTreeMap::new(),
            inputs: BTreeMap::new(),
            disabled_filters: BTreeSet::new(),
            marks_content: BTreeMap::new(),
            connector_splits: BTreeMap::new(),
        }
    }
}

/// Where a task finds the parts of one input.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InputDetail {
    /// The revision of `StageInputs` that the rest belongs to; 0 without one.
    pub revision: u64,
    /// The parts.
    pub extents: Vec<Extent>,
    /// Only this piece of the one reduce partition.
    pub slice: Option<Slice>,
    /// Another reduce range for single maps.
    pub map_ranges: Vec<MapRange>,
}

/// A part of an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    /// The location, as `StageInputs` names it.
    pub location: u32,
    /// Its first byte.
    pub offset: u64,
    /// Its bytes.
    pub length: u64,
    /// Its rows.
    pub rows: u64,
}

/// A place between two batches of a reduce partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cut {
    /// The map task.
    pub map: u32,
    /// The batch of that map task.
    pub sequence: u32,
}

/// A piece of a reduce partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slice {
    /// Its start.
    pub from: Cut,
    /// Its end, which is not part of it; `None` for the partition's end.
    pub to: Option<Cut>,
}

/// The reduce partitions that a task reads of one map.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapRange {
    /// The map task.
    pub map: u32,
    /// The first reduce partition.
    pub start: u32,
    /// The end, which is not part of it.
    pub end: u32,
}

/// A cached result that tasks fill or read.
#[derive(Debug, Clone)]
pub struct CacheFill {
    /// The cached result.
    pub cache_id: Vec<u8>,
    /// This filling of it.
    pub fill_id: Vec<u8>,
    /// What a worker shows to write or read blocks.
    pub token: Token,
}

/// What the tasks of a batch share of a connector's scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorScan {
    /// The scan.
    pub scan: ScanId,
    /// What the connector does with the plan's filter.
    pub filter: Option<ConnectorFilter>,
    /// The connector's state.
    pub state: OpaqueBytes,
    /// What its splits share.
    pub shared: OpaqueBytes,
    /// Whether the connector applies the limit.
    pub limit_ok: bool,
}

/// What a connector does with the plan's filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorFilter {
    /// Per conjunct: whether the connector applies it.
    pub pushed: Vec<bool>,
    /// The hash of the plan's filter; never empty.
    pub hash: Vec<u8>,
}

fn checkable(file: &proto::File) -> bool {
    use proto::file::Version;
    file.modified_micros.is_some()
        || match &file.version {
            Some(Version::Etag(tag)) => !tag.is_empty(),
            Some(Version::Modified(_)) => true,
            Some(Version::Immutable(_)) | None => false,
        }
}

fn write_repeatable(value: Repeatability, files: &[SplitFileRef]) -> proto::Repeatable {
    match value {
        Repeatability::Pinned => proto::Repeatable::Pinned,
        // Files that never change need no check.
        Repeatability::IfUnchanged
            if files
                .iter()
                .all(|f| matches!(f.version, VersionToken::Immutable)) =>
        {
            proto::Repeatable::Pinned
        }
        Repeatability::IfUnchanged => proto::Repeatable::IfUnchanged,
        Repeatability::NotRepeatable => proto::Repeatable::NotRepeatable,
    }
}

fn read_repeatable(value: i32) -> Result<Repeatability, TaskError> {
    match proto::Repeatable::try_from(value) {
        Ok(proto::Repeatable::Pinned) => Ok(Repeatability::Pinned),
        Ok(proto::Repeatable::IfUnchanged) => Ok(Repeatability::IfUnchanged),
        Ok(proto::Repeatable::NotRepeatable) => Ok(Repeatability::NotRepeatable),
        Ok(proto::Repeatable::Unspecified) | Err(_) => Err(TaskError::corrupt(format!(
            "a scan is repeatable in the unknown way {value}"
        ))),
    }
}

fn wide(value: usize) -> Result<u64, TaskError> {
    u64::try_from(value).map_err(|_| TaskError::Invalid(format!("the number {value} is too large")))
}

fn write_scan(
    id: ScanId,
    splits: &ScanSplits,
    repeatable: Repeatability,
) -> Result<proto::Scan, TaskError> {
    use proto::file::Version;
    let ScanSplits::Files { files, partitions } = splits else {
        return Err(TaskError::Invalid(format!(
            "scan {} reads batches of the planning process",
            id.0
        )));
    };
    Ok(proto::Scan {
        scan: id.0,
        repeatable: write_repeatable(repeatable, files).into(),
        files: files
            .iter()
            .map(|f| proto::File {
                store: f.store.key().to_owned(),
                path: f.path.to_string(),
                size: f.size,
                version: Some(match &f.version {
                    VersionToken::ETag(tag) => Version::Etag(tag.to_string()),
                    VersionToken::Modified(at) => Version::Modified(*at),
                    VersionToken::Immutable => Version::Immutable(true),
                }),
                modified_micros: f.modified_micros,
            })
            .collect(),
        partitions: partitions
            .iter()
            .map(|p| {
                Ok(proto::FilePartition {
                    index: wide(p.index)?,
                    splits: p
                        .splits
                        .iter()
                        .map(|s| {
                            Ok(proto::Split {
                                file: wide(s.file)?,
                                start: s.range.start,
                                end: s.range.end,
                            })
                        })
                        .collect::<Result<_, TaskError>>()?,
                })
            })
            .collect::<Result<_, TaskError>>()?,
    })
}

fn check_scan(scan: &proto::Scan) -> Result<(), TaskError> {
    use proto::file::Version;
    let id = scan.scan;
    let repeatable = read_repeatable(scan.repeatable)?;
    for file in &scan.files {
        match &file.version {
            None => {
                return Err(TaskError::corrupt(format!(
                    "a file of scan {id} has no version"
                )));
            }
            Some(Version::Immutable(false)) => {
                return Err(TaskError::corrupt(format!(
                    "a file of scan {id} has the version \"not immutable\""
                )));
            }
            Some(_) => {}
        }
        if repeatable == Repeatability::IfUnchanged && !checkable(file) {
            return Err(TaskError::corrupt(format!(
                "scan {id} is repeatable if its files did not change, and the file {} has neither \
                 an ETag nor a change time",
                file.path
            )));
        }
    }
    let files = scan.files.len();
    for split in scan.partitions.iter().flat_map(|p| &p.splits) {
        if usize::try_from(split.file).map_or(true, |file| file >= files) || split.start > split.end
        {
            return Err(TaskError::corrupt(format!(
                "scan {id} has a split of file {} of {files}, bytes {} to {}",
                split.file, split.start, split.end
            )));
        }
    }
    Ok(())
}

fn read_scan(scan: proto::Scan) -> Result<ScanSplits, TaskError> {
    use proto::file::Version;
    let files: Vec<SplitFileRef> = scan
        .files
        .into_iter()
        .map(|f| {
            Ok(SplitFileRef {
                store: StoreId::new(&f.store),
                path: Path::from(f.path),
                size: f.size,
                version: match some(f.version, "the version of a file")? {
                    Version::Etag(tag) => VersionToken::ETag(tag.into()),
                    Version::Modified(at) => VersionToken::Modified(at),
                    Version::Immutable(_) => VersionToken::Immutable,
                },
                modified_micros: f.modified_micros,
            })
        })
        .collect::<Result<_, TaskError>>()?;
    let partitions = scan
        .partitions
        .into_iter()
        .map(|p| {
            Ok(FilePartition {
                index: narrow(p.index, "the index of a partition")?,
                splits: p
                    .splits
                    .into_iter()
                    .map(|s| {
                        Ok(FileSplit {
                            file: narrow(s.file, "the file of a split")?,
                            range: ByteRange {
                                start: s.start,
                                end: s.end,
                            },
                        })
                    })
                    .collect::<Result<_, TaskError>>()?,
            })
        })
        .collect::<Result<_, TaskError>>()?;
    Ok(ScanSplits::Files {
        files: Arc::from(files),
        partitions,
    })
}

fn write_cut(cut: Cut) -> proto::Cut {
    proto::Cut {
        map: cut.map,
        sequence: cut.sequence,
    }
}

fn read_cut(cut: proto::Cut) -> Cut {
    Cut {
        map: cut.map,
        sequence: cut.sequence,
    }
}

fn write_input(id: ExchangeId, input: &ExchangeInput, detail: &InputDetail) -> proto::Input {
    proto::Input {
        exchange: id.0,
        stage_attempt: input.stage_attempt,
        maps: input.maps,
        reduce: input.reduce.clone(),
        revision: detail.revision,
        extents: detail
            .extents
            .iter()
            .map(|e| proto::Extent {
                location: e.location,
                offset: e.offset,
                length: e.length,
                rows: e.rows,
            })
            .collect(),
        slice: detail.slice.map(|slice| proto::Slice {
            from: Some(write_cut(slice.from)),
            to: slice.to.map(write_cut),
        }),
        map_ranges: detail
            .map_ranges
            .iter()
            .map(|r| proto::MapRange {
                map: r.map,
                start: r.start,
                end: r.end,
            })
            .collect(),
    }
}

fn check_input(input: &proto::Input) -> Result<(), TaskError> {
    let id = input.exchange;
    let bad = |what: &str| Err(TaskError::corrupt(format!("the input {id} {what}")));
    if input.revision == 0 && !input.extents.is_empty() {
        return bad("has parts and no revision");
    }
    if input
        .extents
        .iter()
        .any(|e| e.offset.checked_add(e.length).is_none())
    {
        return bad("has a part without an end");
    }
    if let Some(slice) = &input.slice {
        let Some(from) = slice.from else {
            return bad("has a slice without a start");
        };
        if slice.to.is_some_and(|to| read_cut(to) <= read_cut(from)) {
            return bad("has a slice that ends before it starts");
        }
        if input.reduce.len() != 1 || !input.map_ranges.is_empty() {
            return bad("has a slice of more than one partition");
        }
    }
    unique(
        input.map_ranges.iter().map(|r| r.map),
        "a range of the map task",
    )?;
    if input
        .map_ranges
        .iter()
        .any(|r| r.map >= input.maps || r.start >= r.end)
    {
        return bad("has a map range that is empty or of an unknown map task");
    }
    Ok(())
}

fn read_input(input: proto::Input) -> Result<(ExchangeInput, InputDetail), TaskError> {
    Ok((
        ExchangeInput {
            stage_attempt: input.stage_attempt,
            maps: input.maps,
            reduce: input.reduce,
        },
        InputDetail {
            revision: input.revision,
            extents: input
                .extents
                .into_iter()
                .map(|e| Extent {
                    location: e.location,
                    offset: e.offset,
                    length: e.length,
                    rows: e.rows,
                })
                .collect(),
            slice: input
                .slice
                .map(|slice| {
                    Ok::<_, TaskError>(Slice {
                        from: read_cut(some(slice.from, "the start of a slice")?),
                        to: slice.to.map(read_cut),
                    })
                })
                .transpose()?,
            map_ranges: input
                .map_ranges
                .into_iter()
                .map(|r| MapRange {
                    map: r.map,
                    start: r.start,
                    end: r.end,
                })
                .collect(),
        },
    ))
}

/// Refuses the ids of `named` that `spec` does not have: they would be lost.
fn known<K: Ord + Copy, V, W>(
    named: &BTreeMap<K, V>,
    spec: &BTreeMap<K, W>,
    number: impl Fn(K) -> u64,
    what: &str,
) -> Result<(), TaskError> {
    match named.keys().find(|id| !spec.contains_key(id)) {
        Some(id) => Err(TaskError::Invalid(format!(
            "the task has no {what} {}",
            number(*id)
        ))),
        None => Ok(()),
    }
}

fn write_task(order: &TaskOrder, stage: u32) -> Result<proto::Task, TaskError> {
    // Exhaustive: a new field does not compile here until it travels.
    let TaskSpec {
        stage: own_stage,
        stage_attempt,
        partition,
        partitions,
        attempt,
        scans,
        exchanges,
        output,
        filters,
        marks,
    } = &order.spec;
    if *own_stage != stage {
        return Err(TaskError::Invalid(format!(
            "a task of stage {own_stage} is in a batch of stage {stage}"
        )));
    }
    known(&order.repeatable, scans, |id| id.0, "scan")?;
    known(&order.inputs, exchanges, |id| id.0, "input")?;
    known(&order.marks_content, marks, |id| id.0, "build bitmap")?;
    let detail = InputDetail::default();
    Ok(proto::Task {
        partition: *partition,
        partitions: *partitions,
        attempt: u64::from(*attempt),
        stage_attempt: *stage_attempt,
        output: *output,
        exchanges: exchanges
            .iter()
            .map(|(id, input)| write_input(*id, input, order.inputs.get(id).unwrap_or(&detail)))
            .collect(),
        scans: scans
            .iter()
            .map(|(id, splits)| {
                let repeatable = order.repeatable.get(id).copied();
                write_scan(
                    *id,
                    splits,
                    repeatable.unwrap_or(Repeatability::NotRepeatable),
                )
            })
            .collect::<Result<_, _>>()?,
        filters: filters
            .iter()
            .map(|(id, keys)| proto::FilterValue {
                id: id.0,
                keys: Some(keys.clone()),
            })
            .chain(order.disabled_filters.iter().map(|id| proto::FilterValue {
                id: id.0,
                keys: None,
            }))
            .collect(),
        marks: marks
            .iter()
            .map(|(id, bits)| {
                let content = order.marks_content.get(id).ok_or_else(|| {
                    TaskError::Invalid(format!("the build bitmap {} has no content number", id.0))
                })?;
                Ok(proto::MarksValue {
                    id: id.0,
                    bits: bits.clone(),
                    content: *content,
                })
            })
            .collect::<Result<_, TaskError>>()?,
        connector_splits: order
            .connector_splits
            .iter()
            .map(|(id, partitions)| proto::TaskSplits {
                scan: id.0,
                partitions: partitions.iter().map(|p| p.0.clone()).collect(),
            })
            .collect(),
    })
}

pub(super) fn check_filters(filters: &[proto::FilterValue]) -> Result<(), TaskError> {
    unique(filters.iter().map(|f| f.id), "the filter")?;
    for filter in filters {
        if let Some(keys) = &filter.keys {
            KeyFilter::decode(keys)
                .map_err(|e| TaskError::corrupt(format!("the filter {}: {e}", filter.id)))?;
        }
    }
    Ok(())
}

pub(super) fn check_marks(marks: &[proto::MarksValue]) -> Result<(), TaskError> {
    unique(marks.iter().map(|m| m.id), "the build bitmap")?;
    for value in marks {
        read_marks(value)?;
    }
    Ok(())
}

pub(super) fn read_marks(value: &proto::MarksValue) -> Result<BuildMarks, TaskError> {
    BuildMarks::decode(&value.bits)
        .map_err(|e| TaskError::corrupt(format!("the build bitmap {}: {}", value.id, e.message())))
}

/// Refuses a message that lacks a build bitmap that the plan names. Unlike a
/// filter, a bitmap cannot be left out: rows would be wrong.
///
/// # Errors
/// [`TaskError::Corrupt`] with the id that is missing.
pub fn require_marks<V>(
    named: impl IntoIterator<Item = MarksId>,
    has: &BTreeMap<MarksId, V>,
) -> Result<(), TaskError> {
    match named.into_iter().find(|id| !has.contains_key(id)) {
        Some(id) => Err(TaskError::corrupt(format!(
            "the build bitmap {} that the plan names is absent",
            id.0
        ))),
        None => Ok(()),
    }
}

fn check_task(task: &proto::Task, connector_scans: &BTreeSet<u64>) -> Result<(), TaskError> {
    if task.partition >= task.partitions {
        return Err(TaskError::corrupt(format!(
            "the task has partition {} of {}",
            task.partition, task.partitions
        )));
    }
    if u32::try_from(task.attempt).is_err() {
        return Err(TaskError::corrupt(format!(
            "the attempt {} of a task is too large",
            task.attempt
        )));
    }
    unique(task.exchanges.iter().map(|i| i.exchange), "the input")?;
    task.exchanges.iter().try_for_each(check_input)?;
    unique(task.scans.iter().map(|s| s.scan), "the scan")?;
    task.scans.iter().try_for_each(check_scan)?;
    check_filters(&task.filters)?;
    check_marks(&task.marks)?;
    unique(
        task.connector_splits.iter().map(|s| s.scan),
        "the connector scan",
    )?;
    let own: BTreeSet<u64> = task.connector_splits.iter().map(|s| s.scan).collect();
    match own.symmetric_difference(connector_scans).next() {
        None => Ok(()),
        Some(id) if own.contains(id) => Err(TaskError::corrupt(format!(
            "a task has splits of the connector scan {id}, which its batch does not have"
        ))),
        Some(id) => Err(TaskError::corrupt(format!(
            "a task has no splits of the connector scan {id}"
        ))),
    }
}

fn read_task(task: proto::Task, stage: u32) -> Result<TaskOrder, TaskError> {
    let mut order = TaskOrder::new(TaskSpec {
        stage,
        stage_attempt: task.stage_attempt,
        partition: task.partition,
        partitions: task.partitions,
        attempt: u32::try_from(task.attempt)
            .map_err(|_| TaskError::corrupt("the attempt of a task is too large"))?,
        scans: BTreeMap::new(),
        exchanges: BTreeMap::new(),
        output: task.output,
        filters: BTreeMap::new(),
        marks: BTreeMap::new(),
    });
    for scan in task.scans {
        let id = ScanId(scan.scan);
        order
            .repeatable
            .insert(id, read_repeatable(scan.repeatable)?);
        order.spec.scans.insert(id, read_scan(scan)?);
    }
    for input in task.exchanges {
        let id = ExchangeId(input.exchange);
        let (input, detail) = read_input(input)?;
        order.spec.exchanges.insert(id, input);
        order.inputs.insert(id, detail);
    }
    for filter in task.filters {
        let id = FilterId(filter.id);
        match filter.keys {
            Some(keys) => {
                order.spec.filters.insert(id, keys);
            }
            None => {
                order.disabled_filters.insert(id);
            }
        }
    }
    for value in task.marks {
        let id = MarksId(value.id);
        order.marks_content.insert(id, value.content);
        order.spec.marks.insert(id, value.bits);
    }
    order.connector_splits = task
        .connector_splits
        .into_iter()
        .map(|s| {
            let partitions = s.partitions.into_iter().map(OpaqueBytes).collect();
            (ScanId(s.scan), partitions)
        })
        .collect();
    Ok(order)
}

fn write_connector_scans(scans: &[ConnectorScan]) -> Vec<proto::ConnectorScan> {
    scans
        .iter()
        .map(|scan| proto::ConnectorScan {
            scan: scan.scan.0,
            filter: scan.filter.as_ref().map(|filter| proto::ConnectorFilter {
                pushed: filter.pushed.clone(),
                hash: filter.hash.clone(),
            }),
            state: scan.state.0.clone(),
            shared: scan.shared.0.clone(),
            limit_ok: scan.limit_ok,
        })
        .collect()
}

fn read_connector_scans(scans: Vec<proto::ConnectorScan>) -> Vec<ConnectorScan> {
    scans
        .into_iter()
        .map(|scan| ConnectorScan {
            scan: ScanId(scan.scan),
            filter: scan.filter.map(|filter| ConnectorFilter {
                pushed: filter.pushed,
                hash: filter.hash,
            }),
            state: OpaqueBytes(scan.state),
            shared: OpaqueBytes(scan.shared),
            limit_ok: scan.limit_ok,
        })
        .collect()
}

pub(super) fn write(run: &RunTasks) -> Result<proto::RunTasks, TaskError> {
    Ok(proto::RunTasks {
        query_id: write_query(run.query),
        stage: run.stage,
        plan_revision: run.plan_revision,
        tasks: run
            .tasks
            .iter()
            .map(|order| write_task(order, run.stage))
            .collect::<Result<_, _>>()?,
        cache_fills: run
            .cache_fills
            .iter()
            .map(|fill| proto::CacheFill {
                cache_id: fill.cache_id.clone(),
                fill_id: fill.fill_id.clone(),
                token: fill.token.write(),
            })
            .collect(),
        connector_scans: write_connector_scans(&run.connector_scans),
        python_scans: write_connector_scans(&run.python_scans),
        connector_write: run
            .connector_write
            .as_ref()
            .map(|handle| proto::ConnectorWrite {
                handle: handle.0.clone(),
            }),
    })
}

pub(super) fn check(run: &proto::RunTasks) -> Result<(), TaskError> {
    read_query(&run.query_id)?;
    require(!run.tasks.is_empty(), "the batch has no task")?;
    let mut keys = BTreeSet::new();
    for task in &run.tasks {
        require(
            keys.insert((task.partition, task.stage_attempt, task.attempt)),
            "one attempt of a task is in the batch twice",
        )?;
    }
    for fill in &run.cache_fills {
        require(
            !fill.cache_id.is_empty() && !fill.fill_id.is_empty(),
            "a cache fill has no id",
        )?;
        Token::read(&fill.token, "the token of a cache fill")?;
    }
    let connector_scans = || run.connector_scans.iter().chain(&run.python_scans);
    unique(connector_scans().map(|s| s.scan), "the connector scan")?;
    require(
        connector_scans()
            .filter_map(|s| s.filter.as_ref())
            .all(|f| !f.hash.is_empty()),
        "the filter of a connector scan has no hash",
    )?;
    let ids: BTreeSet<u64> = connector_scans().map(|s| s.scan).collect();
    run.tasks.iter().try_for_each(|task| check_task(task, &ids))
}

pub(super) fn read(run: proto::RunTasks) -> Result<RunTasks, TaskError> {
    let stage = run.stage;
    Ok(RunTasks {
        query: read_query(&run.query_id)?,
        stage,
        plan_revision: run.plan_revision,
        tasks: run
            .tasks
            .into_iter()
            .map(|task| read_task(task, stage))
            .collect::<Result<_, _>>()?,
        cache_fills: run
            .cache_fills
            .into_iter()
            .map(|fill| {
                Ok(CacheFill {
                    token: Token::read(&fill.token, "the token of a cache fill")?,
                    cache_id: fill.cache_id,
                    fill_id: fill.fill_id,
                })
            })
            .collect::<Result<_, TaskError>>()?,
        connector_scans: read_connector_scans(run.connector_scans),
        python_scans: read_connector_scans(run.python_scans),
        connector_write: run.connector_write.map(|write| OpaqueBytes(write.handle)),
    })
}
