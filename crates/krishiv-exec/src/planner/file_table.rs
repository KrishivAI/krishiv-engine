// SPDX-License-Identifier: Apache-2.0
//! [`FileTable`]: a table of listed files of one format, with statistics
//! from their footers.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use arrow_schema::SchemaRef;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, FailedReadFileNoHint, KrishivError};
use krishiv_io::split::SplitConfig;
use krishiv_io::{
    FileFormat, FileRef, FileStatistics, FormatOptions, IoContext, MetadataNeeds, MetadataPins,
    ScalarValue, ScanOptions,
};
use krishiv_optimizer::{ColumnStats, StatSource, TableStats};
use krishiv_plan::Literal;
use krishiv_types::DecimalType;

use super::footer_summary::FooterSummary;
use super::metadata_answer::{
    AnswerMode, MetadataAggregate, MetadataAnswer, MetadataQuestion, PartitionFold,
};
use super::table::TableProvider;
use crate::error::Result;
use crate::operators::{FileScan, PathRoots, ScanPushdown};
use crate::ordered::in_order;

/// The footers a table was opened with: its own until [`FileTable::take_footers`], then only
/// found while a scan or the one that took them holds them.
#[derive(Debug, Default)]
struct Footers {
    own: Option<Arc<MetadataPins>>,
    shared: Weak<MetadataPins>,
}

impl Footers {
    fn new(pins: MetadataPins) -> Self {
        let own = (!pins.is_empty()).then(|| Arc::new(pins));
        Self {
            shared: own.as_ref().map_or_else(Weak::new, Arc::downgrade),
            own,
        }
    }
}

/// A table of `files` read by one [`FileFormat`] (spec 13 §7): the file
/// scan with Spark's split planning, and the row counts, null counts and
/// min/max values of the files' footers as the optimizer's statistics.
#[derive(Debug, Clone)]
pub struct FileTable {
    scan: FileScan,
    statistics: Option<TableStats>,
    units: Option<u64>,
    /// Per column, the mean unit's `max - min` over the table's own `max - min`
    /// ([`TableProvider::unit_spread`]).
    spread: HashMap<String, f64>,
    /// The I/O the table reads through (footers, samples).
    io: IoContext,
    /// The table's columns as the analyzer resolved them.
    table: SchemaRef,
    /// Each file's row count from its footer, in listing order.
    file_rows: Vec<Option<u64>>,
    /// The exact counts and bounds of its data columns, when it was opened under
    /// `krishiv.optimizer.metadataAnswers = all`.
    summary: Option<Arc<FooterSummary>>,
    /// The names of the columns read from the directories, not the files.
    partition_columns: Vec<String>,
    /// The session's scan settings, for the samples' reads.
    scan_options: ScanOptions,
    /// Distinct counts estimated from samples (P2-T164 U6), by column name;
    /// shared by the clones of the table.
    sampled: Arc<Mutex<HashMap<String, Option<u64>>>>,
    /// What each [`sample_distinct`](Self::sample_distinct) call did, in
    /// order; shared by the clones of the table.
    outcomes: Arc<Mutex<Vec<super::ndv_sample::SampleOutcome>>>,
    /// Column sets a key count proved unique (design P2b A5 (d)); shared by
    /// the clones of the table.
    keys: Arc<Mutex<Vec<Vec<String>>>>,
    /// Column sets the optimizer asked to have counted, not yet taken.
    wanted: Arc<Mutex<Vec<Vec<String>>>>,
    /// What each [`discover_unique`](Self::discover_unique) call did.
    key_outcomes: Arc<Mutex<Vec<super::key_count::KeyOutcome>>>,
    /// The footers [`Self::open`] read.
    footers: Arc<Mutex<Footers>>,
    /// The files it was opened over, those its scan leaves out too.
    listed: Arc<[ListedFile]>,
}

/// A file of a table's listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// The file as it was last seen.
    pub file: FileRef,
    /// Whether it was deleted since, in a table whose reads skip such files.
    pub gone: bool,
}

impl FileTable {
    /// Opens a table of `files` as `table` (the schema the analyzer
    /// resolved, in Arrow form; files map to it by column name), reading
    /// every file's metadata for the statistics. Splits follow `config`
    /// (`spark.sql.files.maxPartitionBytes`, ...) over `worker_slots`
    /// drivers.
    ///
    /// A file whose metadata read fails with an error the read's scan
    /// settings skip (`ignoreCorruptFiles` for a footer that cannot be read,
    /// `ignoreMissingFiles` for a file deleted after the listing; the read's
    /// own option, else `spark.sql.files.*`, [`ScanOptions::for_read`]) is
    /// left out of the table, as Spark's scan skips it.
    ///
    /// # Errors
    /// Errors reading a file's metadata that the scan settings do not skip.
    pub async fn open(
        format: Arc<dyn FileFormat>,
        io: IoContext,
        table: SchemaRef,
        files: Vec<FileRef>,
        options: FormatOptions,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self> {
        // The footers are read concurrently, up to the stores' request
        // limit (the scheduler bounds requests per store too); `buffered`
        // keeps file order, so the merged statistics do not depend on
        // which read finishes first. Files go in chunks of
        // a few times that limit, so a table of many files holds
        // a bounded number of pending reads, not one per file.
        // The read futures of a chunk are built before its stream: a
        // closure that borrows into `stream::iter` makes the future of
        // `open` lose `Send` (the borrow's lifetime is not provably
        // general enough), so it could not run on a multi-threaded
        // runtime's task.
        let width = io.config().max_concurrent_requests.max(1);
        let scan_options = ScanOptions::for_read(config, &options);
        let mut stats: Option<FileStatistics> = None;
        let mut known = true;
        let mut units = Some(0_u64);
        let mut file_rows = Vec::with_capacity(files.len());
        let mut kept = Vec::with_capacity(files.len());
        let mut summary = (format.name() == "parquet"
            && AnswerMode::of(config) == Some(AnswerMode::All))
        .then(|| FooterSummary::new(&table));
        // The scan reads the same footers: keep them for it, or a table
        // whose footers outgrow the metadata cache reads them twice.
        let mut pins = io.metadata_pins();
        in_order(&files, width, |f| {
            // Each read is a task of its own: this future is one task, and
            // decoding every footer in it holds the reads to one thread.
            // The task starts at the first poll, not here, where a whole
            // chunk's would start at once.
            let (io, format, options) = (&io, &format, &options);
            let path = f.display_path();
            async move {
                let read = io
                    .prefetch_metadata(
                        Arc::clone(format),
                        f.clone(),
                        MetadataNeeds::default(),
                        options.clone(),
                    )
                    .await;
                match read {
                    Ok(meta) => Ok(Some(meta)),
                    Err(e) if scan_options.skips(&e) => {
                        tracing::warn!(path, error = %e, "skipped a file whose metadata cannot be read");
                        Ok(None)
                    }
                    Err(e) => Err(scan_failure(e)),
                }
            }
        }, |meta| {
            kept.push(meta.is_some());
            let Some(meta) = meta else { return };
            pins.pin(&meta);
            if let Some(summary) = &mut summary {
                summary.file(&table, meta.as_ref());
            }
            let s = meta.statistics();
            known &= s.rows.exact().is_some();
            file_rows.push(s.rows.exact().copied());
            units = units
                .zip(meta.unit_count())
                .map(|(a, b)| a.saturating_add(b));
            stats = Some(match stats.take() {
                None => s,
                Some(acc) => merge(acc, &s),
            });
        })
        .await?;
        let spread = stats
            .as_ref()
            .zip(units)
            .map(|(s, u)| unit_spread(s, u, &table))
            .unwrap_or_default();
        let statistics = known
            .then(|| stats.map(|s| table_stats(&s, &table)))
            .flatten();
        let listed = (files.iter().cloned())
            .map(|file| ListedFile { file, gone: false })
            .collect();
        let files = if kept.iter().all(|k| *k) {
            files
        } else {
            files
                .into_iter()
                .zip(kept)
                .filter_map(|(f, k)| k.then_some(f))
                .collect()
        };
        let scan = FileScan::new(
            format,
            io.clone(),
            Arc::clone(&table),
            files,
            options,
            scan_options,
            SplitConfig::from_config(config, worker_slots),
        )
        .with_case_sensitive(
            config
                .get_unregistered("spark.sql.caseSensitive")
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
        );
        Ok(Self {
            scan,
            statistics,
            units,
            spread,
            io,
            table,
            file_rows,
            summary: summary.map(Arc::new),
            partition_columns: Vec::new(),
            scan_options,
            sampled: Arc::default(),
            outcomes: Arc::default(),
            keys: Arc::default(),
            wanted: Arc::default(),
            key_outcomes: Arc::default(),
            footers: Arc::new(Mutex::new(Footers::new(pins))),
            listed,
        })
    }
}

impl TableProvider for FileTable {
    fn on_bad_record(&self) -> Option<&str> {
        self.scan.format_options().str(krishiv_io::ON_BAD_RECORD)
    }

    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        let footers = self
            .footers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shared
            .upgrade();
        Ok(Arc::new(self.scan.clone().with_metadata_pins(footers)))
    }

    fn statistics(&self) -> Option<TableStats> {
        let mut stats = self.statistics.clone()?;
        let sampled = self.sampled.lock().unwrap_or_else(PoisonError::into_inner);
        for (name, distinct) in sampled.iter() {
            let Some(distinct) = distinct else { continue };
            let c = stats.columns.entry(name.clone()).or_default();
            if c.distinct.is_none() {
                c.distinct = Some(*distinct);
                c.source = StatSource::Sampled;
            }
        }
        Some(stats)
    }

    /// Parquet only: the footers' row counts and the directories' partition values; with `all` and
    /// without a filter, the data columns' counts and bounds too.
    fn answer(&self, question: &MetadataQuestion) -> Option<MetadataAnswer> {
        if self.scan.format().name() != "parquet"
            || self.scan_options.ignore_corrupt_files
            || self.scan_options.ignore_missing_files
            || self.file_rows.len() != self.files().len()
            || !question.filters_files(|c| self.is_partition_column(c))
        {
            return None;
        }
        // It covers every file, so under a filter data columns have no answer.
        let summary = match (question.mode, &question.filter) {
            (AnswerMode::All, None) => self.summary.as_deref(),
            _ => None,
        };
        // The values of data columns, from the summary; the other aggregates are folded below.
        let mut values = Vec::with_capacity(question.aggregates.len());
        let mut folded = Vec::new();
        for a in &question.aggregates {
            if a.column().is_none_or(|c| self.is_partition_column(c)) {
                folded.push(a.clone());
                values.push(None);
                continue;
            }
            values.push(Some(match a {
                MetadataAggregate::Rows => return None,
                MetadataAggregate::Count(c) => summary?.count(c)?,
                MetadataAggregate::Min(c, t) => summary?.bounds(c, t)?.0,
                MetadataAggregate::Max(c, t) => summary?.bounds(c, t)?.1,
            }));
        }
        let mut fold = PartitionFold::new(&folded);
        for (file, rows) in self.files().iter().zip(&self.file_rows) {
            let texts = krishiv_io::file_values(&file.path, self.partition_columns.len()).ok()?;
            let value = |name: &str| {
                let at = self.partition_columns.iter().position(|c| c == name)?;
                let field = self.table.field_with_name(name).ok()?;
                krishiv_io::constant_column(field, texts.get(at)?.as_deref(), 1).ok()
            };
            if question.keeps(value)? {
                fold.file((*rows)?, value)?;
            }
        }
        fold.finish().complete(values)
    }

    fn scan_units(&self) -> Option<u64> {
        self.units
    }

    fn unit_spread(&self, column: &str) -> Option<f64> {
        self.spread.get(column).copied()
    }

    fn unique_keys(&self) -> Vec<Vec<String>> {
        self.keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn want_unique(&self, columns: &[String]) {
        let mut wanted = self.wanted.lock().unwrap_or_else(PoisonError::into_inner);
        if !wanted.iter().any(|w| w.as_slice() == columns) {
            wanted.push(columns.to_vec());
        }
    }

    /// Parquet files declare each row group's row count, so a scan that
    /// reads no column still returns every row; the `image` source is one row a file, whose
    /// bytes it opens only for a query that reads the image (or drops invalid files).
    fn reads_rows_without_columns(&self) -> bool {
        matches!(self.scan.format().name(), "parquet" | "image")
    }

    /// The format says whether its decoder reads variant extractions
    /// (Parquet's does).
    fn reads_variant_requests(&self) -> bool {
        crate::operators::ScanPushdown::supports_variant_requests(&self.scan)
    }
}

impl FileTable {
    /// The same table with the mean value bytes of `widths`' columns (by name; `ANALYZE ... FOR
    /// COLUMNS`' `avgLen`) where the footers left a column's width unknown (a dictionary-encoded
    /// chunk without size statistics). Footer widths are kept: they count decoded bytes, `avgLen`
    /// characters. Only columns the table's statistics list are given one; a table without
    /// statistics stays without (design `0.4-MEM-EST` 4.5).
    #[must_use]
    pub fn with_column_widths(mut self, widths: impl IntoIterator<Item = (String, f64)>) -> Self {
        if let Some(stats) = &mut self.statistics {
            fill_widths(stats, widths);
        }
        self
    }

    /// The same table with `columns` (the last columns of its schema) read
    /// as partition columns: their values come from the `name=value`
    /// directories above each file.
    #[must_use]
    pub fn with_partition_columns(mut self, columns: Vec<arrow_schema::FieldRef>) -> Self {
        self.partition_columns = columns.iter().map(|f| f.name().clone()).collect();
        self.scan = self.scan.with_partition_columns(columns);
        self
    }

    /// The files the table was opened over, in listing order: unlike [`Self::files`], also those its reads skip.
    #[must_use]
    pub fn listed(&self) -> &[ListedFile] {
        &self.listed
    }

    /// The same table over `listed`, opened again without the files that are gone: the footers of the others are read,
    /// and their statistics replace this table's.
    /// Samples and proven keys are not kept, as they describe the old files. The caller gives the column widths again
    /// ([`Self::with_column_widths`]).
    ///
    /// # Errors
    /// Those of [`Self::open`].
    pub async fn reopened(
        &self,
        listed: Vec<ListedFile>,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self> {
        let there = listed.iter().filter(|l| !l.gone);
        let files = there.map(|l| l.file.clone()).collect();
        let mut opened = Self::open(
            self.format(),
            self.io.clone(),
            Arc::clone(&self.table),
            files,
            self.options(),
            config,
            worker_slots,
        )
        .await?;
        opened.listed = listed.into();
        Ok(opened
            .with_partition_columns(self.scan.partition_fields().to_vec())
            .with_path_roots(self.scan.path_roots().clone()))
    }

    /// Takes the footers [`Self::open`] read. From now on the table does not keep them: its scans,
    /// those built later too, share them for as long as the caller or another scan holds them.
    /// A planner that keeps its tables (a session keeps them with a frame's analysis) gives the
    /// footers to the one who runs the plan, whose scans are built only then.
    #[must_use]
    pub fn take_footers(&self) -> Option<Arc<MetadataPins>> {
        let mut footers = self.footers.lock().unwrap_or_else(PoisonError::into_inner);
        footers.own.take().or_else(|| footers.shared.upgrade())
    }

    /// The URI of each listed file, in listing order, as Spark's `Dataset.inputFiles` prints it:
    /// `file:///dir/f` for a local file, the path quoted as `java.net.URI` quotes it.
    pub fn file_uris(&self) -> impl Iterator<Item = String> + '_ {
        self.scan.file_uris()
    }

    /// The same table printing its files' `_metadata.file_path` under `roots` (see
    /// [`FileScan::with_path_roots`]).
    #[must_use]
    pub fn with_path_roots(mut self, roots: PathRoots) -> Self {
        self.scan = self.scan.with_path_roots(roots);
        self
    }

    /// The listed files, in listing order (split file indexes refer to
    /// them).
    #[must_use]
    pub fn files(&self) -> &[FileRef] {
        self.scan.files()
    }

    /// Whether its reads skip a file that is gone (`ignoreMissingFiles`).
    #[must_use]
    pub fn ignores_missing_files(&self) -> bool {
        self.scan_options.ignore_missing_files
    }

    /// The format the files are read with.
    #[must_use]
    pub fn format(&self) -> Arc<dyn FileFormat> {
        Arc::clone(self.scan.format())
    }

    /// The parsed read options.
    #[must_use]
    pub fn options(&self) -> FormatOptions {
        self.scan.format_options().clone()
    }

    /// The I/O the table reads through.
    pub(super) fn io(&self) -> &IoContext {
        &self.io
    }

    /// The table's columns as the analyzer resolved them.
    pub(super) fn table_schema(&self) -> &SchemaRef {
        &self.table
    }

    /// Offers the ranges a planning read fetched to the table's next scan
    /// ([`FileScan::offer_held`]).
    pub(super) fn offer_held(&self, held: Arc<krishiv_io::HeldReads>) {
        self.scan.offer_held(held);
    }

    /// The session's scan settings.
    pub(super) fn scan_options(&self) -> ScanOptions {
        self.scan_options
    }

    /// Each file's footer row count, in listing order.
    pub(super) fn file_rows(&self) -> &[Option<u64>] {
        &self.file_rows
    }

    /// The footer statistics, before any sample.
    pub(super) fn base_statistics(&self) -> Option<&TableStats> {
        self.statistics.as_ref()
    }

    /// Whether `name` is read from the directories.
    pub(super) fn is_partition_column(&self, name: &str) -> bool {
        self.partition_columns.iter().any(|c| c == name)
    }

    /// Whether `name` was sampled already.
    pub(super) fn has_sample(&self, name: &str) -> bool {
        self.sampled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(name)
    }

    /// What the table's samples did (P2-T164 U6), in order: which columns'
    /// estimates come from a sample and which stayed the defaults.
    #[must_use]
    pub fn sample_outcomes(&self) -> Vec<super::ndv_sample::SampleOutcome> {
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn note_sample(&self, outcome: super::ndv_sample::SampleOutcome) {
        self.outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(outcome);
    }

    /// The column sets the optimizer asked to have counted since the last
    /// call ([`TableProvider::want_unique`]), in the order asked.
    #[must_use]
    pub fn take_wanted(&self) -> Vec<Vec<String>> {
        std::mem::take(&mut *self.wanted.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// What the table's key counts did (design P2b A5 (d)), in order.
    #[must_use]
    pub fn key_outcomes(&self) -> Vec<super::key_count::KeyOutcome> {
        self.key_outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Keeps `outcome` for [`Self::key_outcomes`] and returns it.
    pub(super) fn keep_outcome(
        &self,
        outcome: super::key_count::KeyOutcome,
    ) -> super::key_count::KeyOutcome {
        self.key_outcomes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(outcome.clone());
        outcome
    }

    /// Keeps `columns` (sorted) as a proven key.
    pub(super) fn keep_key(&self, columns: &[String]) {
        let mut keys = self.keys.lock().unwrap_or_else(PoisonError::into_inner);
        if !keys.iter().any(|k| k.as_slice() == columns) {
            keys.push(columns.to_vec());
        }
    }

    /// Keeps the distinct count `sample` gives `name` in a table of `rows`.
    pub(super) fn keep_sample(&self, name: &str, sample: &krishiv_io::DistinctSample, rows: u64) {
        let distinct = super::ndv_sample::estimate(sample, rows);
        self.sampled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), distinct);
    }
}

/// A metadata read error as the scan reports it. Schema inference read the
/// first file (every file under `mergeSchema`) before the table opens, so a
/// footer that fails here is one Spark meets only in its scan, which wraps
/// it as `FAILED_READ_FILE.NO_HINT` with the footer error as its cause.
fn scan_failure(e: KrishivError) -> KrishivError {
    if e.error_class() != ErrorClass::FailedReadFileCannotReadFileFooter {
        return e;
    }
    let Some((_, path)) = e.message_parameters().iter().find(|(k, _)| *k == "path") else {
        return e;
    };
    let path = krishiv_io::scan_path(path).into_owned();
    KrishivError::from(FailedReadFileNoHint { path }).with_cause(e)
}

/// The statistics of two files together.
fn merge(mut acc: FileStatistics, s: &FileStatistics) -> FileStatistics {
    use krishiv_io::Precision;
    let add = |a: &Precision<u64>, b: &Precision<u64>| match (a.exact(), b.exact()) {
        (Some(x), Some(y)) => Precision::Exact(x.saturating_add(*y)),
        _ => Precision::Absent,
    };
    acc.rows = add(&acc.rows, &s.rows);
    acc.bytes = add(&acc.bytes, &s.bytes);
    acc.columns.retain_mut(|c| {
        let Some(o) = s.columns.iter().find(|o| o.path == c.path) else {
            return false;
        };
        c.null_count = add(&c.null_count, &o.null_count);
        c.unit_width_sum = c.unit_width_sum.zip(o.unit_width_sum).map(|(a, b)| a + b);
        c.value_bytes = c.value_bytes.zip(o.value_bytes).map(|(a, b)| a.add(b));
        c.min = pick(&c.min, &o.min, Ordering::Less);
        c.max = pick(&c.max, &o.max, Ordering::Greater);
        true
    });
    acc
}

/// Per top-level integer or date column, the mean unit's `max - min` over the
/// table's `max - min` (`units` units in all): near 0 for a column written in
/// order, near 1 for one spread over every unit. Columns of one value are left out.
fn unit_spread(s: &FileStatistics, units: u64, table: &SchemaRef) -> HashMap<String, f64> {
    let mut out = HashMap::new();
    if units == 0 {
        return out;
    }
    for c in &s.columns {
        let [name] = c.path.0.as_slice() else {
            continue;
        };
        // Only a column of the table, as `table_stats` reads them.
        if !table.fields().iter().any(|f| f.name() == name) {
            continue;
        }
        let range = c
            .min
            .exact()
            .and_then(integral)
            .zip(c.max.exact().and_then(integral))
            .map(|(lo, hi)| hi.saturating_sub(lo));
        if let (Some(sum), Some(range)) = (c.unit_width_sum, range)
            && range > 0
        {
            #[expect(clippy::cast_precision_loss, reason = "a costing statistic")]
            let (units, range) = (units as f64, range as f64);
            out.insert(name.clone(), (sum / units / range).clamp(0.0, 1.0));
        }
    }
    out
}

/// The smaller (`Less`) or larger of two exact bounds.
fn pick(
    a: &krishiv_io::Precision<ScalarValue>,
    b: &krishiv_io::Precision<ScalarValue>,
    want: Ordering,
) -> krishiv_io::Precision<ScalarValue> {
    use krishiv_io::Precision;
    match (a.exact(), b.exact()) {
        (Some(x), Some(y)) => match compare(x, y) {
            Some(o) if o == want || o == Ordering::Equal => Precision::Exact(x.clone()),
            Some(_) => Precision::Exact(y.clone()),
            None => Precision::Absent,
        },
        _ => Precision::Absent,
    }
}

fn compare(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    use ScalarValue as S;
    Some(match (a, b) {
        (S::Int8(x), S::Int8(y)) => x.cmp(y),
        (S::Int16(x), S::Int16(y)) => x.cmp(y),
        (S::Int32(x), S::Int32(y)) | (S::Date32(x), S::Date32(y)) => x.cmp(y),
        (S::Int64(x), S::Int64(y)) | (S::TimestampMicros(x), S::TimestampMicros(y)) => x.cmp(y),
        (
            S::Decimal128 {
                unscaled: x,
                scale: sx,
                ..
            },
            S::Decimal128 {
                unscaled: y,
                scale: sy,
                ..
            },
        ) if sx == sy => x.cmp(y),
        (S::Utf8(x), S::Utf8(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => return None,
    })
}

/// The optimizer's statistics of the table columns.
fn table_stats(s: &FileStatistics, table: &SchemaRef) -> TableStats {
    let mut out = TableStats {
        rows: s.rows.exact().copied().unwrap_or_default(),
        ..TableStats::default()
    };
    for c in &s.columns {
        let [name] = c.path.0.as_slice() else {
            continue;
        };
        let Some(field) = table.fields().iter().find(|f| f.name() == name) else {
            continue;
        };
        let literal = |v: &krishiv_io::Precision<ScalarValue>| {
            v.exact().and_then(|v| literal(v, field.data_type()))
        };
        let nulls = c.null_count.exact().copied();
        // Footers carry no distinct counts; an integral range bounds them
        // (`c_nationkey` in 0..=24 has at most 25 values).
        let range = match (c.min.exact(), c.max.exact()) {
            (Some(lo), Some(hi)) => integral(lo).zip(integral(hi)).and_then(|(lo, hi)| {
                let span = u64::try_from(hi.checked_sub(lo)?).ok()?.checked_add(1)?;
                let values = out.rows.saturating_sub(nulls.unwrap_or(0));
                Some(span.min(values))
            }),
            _ => None,
        };
        out.columns.insert(
            name.clone(),
            ColumnStats {
                source: StatSource::IntegralRange,
                distinct: range,
                nulls,
                min: literal(&c.min),
                max: literal(&c.max),
                avg_width: c.value_bytes.and_then(krishiv_io::ValueBytes::mean),
            },
        );
    }
    out
}

/// Each listed column of `stats` without a width takes its width from `widths` (by name), when it
/// is a length.
fn fill_widths(stats: &mut TableStats, widths: impl IntoIterator<Item = (String, f64)>) {
    for (name, width) in widths {
        if let Some(c) = stats.columns.get_mut(&name)
            && c.avg_width.is_none()
            && width.is_finite()
            && width >= 0.0
        {
            c.avg_width = Some(width);
        }
    }
}

/// An integral or date bound as an integer.
fn integral(v: &ScalarValue) -> Option<i128> {
    Some(match v {
        ScalarValue::Int8(x) => i128::from(*x),
        ScalarValue::Int16(x) => i128::from(*x),
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => i128::from(*x),
        ScalarValue::Int64(x) => i128::from(*x),
        _ => return None,
    })
}

/// A bound as a literal of the table column's type (only where the file
/// value has that type: bounds of a mapped column are left out).
fn literal(v: &ScalarValue, t: &arrow_schema::DataType) -> Option<Literal> {
    use ScalarValue as S;
    use arrow_schema::DataType as A;
    Some(match (v, t) {
        (S::Int8(x), A::Int8) => Literal::Byte(*x),
        (S::Int16(x), A::Int16) => Literal::Short(*x),
        (S::Int32(x), A::Int32) => Literal::Integer(*x),
        (S::Int64(x), A::Int64) => Literal::Long(*x),
        (S::Float32(x), A::Float32) => Literal::Float(*x),
        (S::Float64(x), A::Float64) => Literal::Double(*x),
        (S::Date32(x), A::Date32) => Literal::Date(*x),
        (S::Utf8(x), A::Utf8View | A::Utf8) => Literal::String(x.clone()),
        (
            S::Decimal128 {
                unscaled,
                precision,
                scale,
            },
            A::Decimal64(p, s) | A::Decimal128(p, s),
        ) if precision == p && scale == s => Literal::Decimal {
            unscaled: *unscaled,
            data_type: DecimalType::try_new(u32::from(*p), u32::try_from(*s).ok()?).ok()?,
        },
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `FileTable::open`'s future is `Send`, so a multi-threaded runtime
    /// can run it as a task: this function only compiles if it is.
    fn open_on_any_thread(
        format: Arc<dyn FileFormat>,
        io: IoContext,
        table: SchemaRef,
        files: Vec<FileRef>,
        options: FormatOptions,
        config: &Config,
    ) -> impl Future<Output = Result<FileTable>> + Send + '_ {
        FileTable::open(format, io, table, files, options, config, 1)
    }

    /// A column's spread is its mean unit width over its range, summed over files by `merge`;
    /// a column without unit widths, of one value or not integral has none.
    #[test]
    fn unit_spread_is_the_mean_unit_width_over_the_range() {
        use krishiv_io::{ColumnPath, ColumnStatistics, Precision};
        let file = |lo: i64, hi: i64, width: Option<f64>| {
            let mut s = FileStatistics::with_rows(Precision::Exact(100));
            let col = |name: &str, lo: ScalarValue, hi: ScalarValue| {
                let mut c = ColumnStatistics::new(ColumnPath::new(name));
                c.min = Precision::Exact(lo);
                c.max = Precision::Exact(hi);
                c.unit_width_sum = width;
                c
            };
            s.columns = vec![
                col("k", ScalarValue::Int64(lo), ScalarValue::Int64(hi)),
                col("one", ScalarValue::Int64(7), ScalarValue::Int64(7)),
                col("f", ScalarValue::Float64(0.0), ScalarValue::Float64(1.0)),
            ];
            s
        };
        // Two files of 5 units each, 0..=999 and 1000..=1999, each unit 20 wide.
        let both = merge(file(0, 999, Some(100.0)), &file(1000, 1999, Some(100.0)));
        let schema = |names: &[&str]| -> SchemaRef {
            let fields: Vec<arrow_schema::Field> = names
                .iter()
                .map(|n| arrow_schema::Field::new(*n, arrow_schema::DataType::Int64, true))
                .collect();
            Arc::new(arrow_schema::Schema::new(fields))
        };
        let table = schema(&["k", "one", "f"]);
        let spread = unit_spread(&both, 10, &table);
        assert!((spread["k"] - 20.0 / 1999.0).abs() < 1e-12, "{spread:?}");
        assert!(!spread.contains_key("one") && !spread.contains_key("f"));
        assert!(unit_spread(&both, 0, &table).is_empty());
        // A file column the table does not have has none.
        assert!(unit_spread(&both, 10, &schema(&["one"])).is_empty());
        let unknown = merge(file(0, 999, Some(100.0)), &file(1000, 1999, None));
        assert!(unit_spread(&unknown, 10, &table).is_empty());
    }

    /// A string column's width is its files' decoded value bytes over their values (summed by
    /// `merge`, unknown when a file's are); `ANALYZE`'s widths fill only columns left without one.
    #[test]
    fn widths_come_from_value_bytes_then_analyzed_lengths() {
        use krishiv_io::{ColumnPath, ColumnStatistics, Precision, ValueBytes};
        let file = |s_bytes: Option<ValueBytes>| {
            let mut f = FileStatistics::with_rows(Precision::Exact(100));
            let mut s = ColumnStatistics::new(ColumnPath::new("s"));
            s.value_bytes = s_bytes;
            f.columns = vec![s, ColumnStatistics::new(ColumnPath::new("t"))];
            f
        };
        let vb = |bytes, values| Some(ValueBytes { bytes, values });
        let table: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("s", arrow_schema::DataType::Utf8View, true),
            arrow_schema::Field::new("t", arrow_schema::DataType::Utf8View, true),
        ]));
        let both = merge(file(vb(1_000, 100)), &file(vb(3_000, 100)));
        let mut stats = table_stats(&both, &table);
        assert_eq!(stats.columns["s"].avg_width, Some(20.0));
        assert_eq!(stats.columns["t"].avg_width, None);
        let unknown = merge(file(vb(1_000, 100)), &file(None));
        assert_eq!(table_stats(&unknown, &table).columns["s"].avg_width, None);
        fill_widths(
            &mut stats,
            [
                ("s".to_owned(), 99.0),
                ("t".to_owned(), 7.5),
                ("absent".to_owned(), 1.0),
            ],
        );
        assert_eq!(
            stats.columns["s"].avg_width,
            Some(20.0),
            "the footer's kept"
        );
        assert_eq!(stats.columns["t"].avg_width, Some(7.5));
        assert!(!stats.columns.contains_key("absent"));
        let mut bad = table_stats(&both, &table);
        fill_widths(
            &mut bad,
            [("t".to_owned(), f64::NAN), ("t".to_owned(), -1.0)],
        );
        assert_eq!(bad.columns["t"].avg_width, None);
    }

    #[test]
    fn open_future_is_send() {
        // A compile-time check: naming the function type-checks its
        // `Send` bound; nothing runs.
        let _ = open_on_any_thread;
    }
}
