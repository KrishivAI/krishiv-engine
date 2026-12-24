// SPDX-License-Identifier: Apache-2.0
//! Which files `OPTIMIZE` and `REORG … APPLY (PURGE)` rewrite, and in which bins: delta-spark
//! 4.4.1's `OptimizeExecutor`, `OptimizeTableStrategy`, `ZCube` and `BinPackingUtils`, without
//! the table (no IO here, so each rule is tested on its own).
//!
//! A partition is planned in the order its first file is listed. Spark's order is that of a
//! Scala map, which it does not define.

/// The cube a clustered file was written in (`ZCUBE_ID` and `ZCUBE_ZORDER_BY`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cube {
    /// The cube's id.
    pub(crate) id: String,
    /// The logical names of the columns it is clustered by.
    pub(crate) columns: Vec<String>,
}

/// One live file the statement considers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Candidate {
    /// The file's index in the table's scan units.
    pub(crate) unit: usize,
    /// The number of its partition, by typed partition values.
    pub(crate) partition: usize,
    /// Its size in bytes.
    pub(crate) size: u64,
    /// Its rows before its deletion vector, when its statistics have them.
    pub(crate) records: Option<u64>,
    /// The rows its deletion vector deletes; `None` without one.
    pub(crate) deleted: Option<u64>,
    /// Its cube, when it was clustered.
    pub(crate) cube: Option<Cube>,
    /// Whether its `clusteringProvider` is one other than Delta's liquid clustering.
    pub(crate) foreign_provider: bool,
}

impl Candidate {
    /// The share of its rows that its deletion vector deletes; `None` without `numRecords`.
    fn deleted_ratio(&self) -> Option<f64> {
        let records = self.records?;
        let live = records.saturating_sub(self.deleted.unwrap_or(0));
        Some(1.0 - ratio(live, records))
    }

    /// Its size without the deleted rows, or its size when the rows are not known.
    fn logical_size(&self) -> u64 {
        let Some(records) = self.records else {
            return self.size;
        };
        let live = u128::from(records.saturating_sub(self.deleted.unwrap_or(0)));
        // A file of no rows has the logical size 0, as Spark's NaN becomes 0.
        (u128::from(self.size) * live)
            .checked_div(u128::from(records))
            .map_or(0, |size| u64::try_from(size).unwrap_or(self.size))
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a ratio of row counts, compared with a threshold as Spark's doubles are"
)]
fn ratio(part: u64, whole: u64) -> f64 {
    part as f64 / whole as f64
}

/// How the rows of a bin are laid out.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Mode {
    /// Small files, and files with many deleted rows, are merged.
    Compaction {
        /// `optimize.minFileSize`: smaller files are rewritten.
        min_file_size: u64,
        /// `optimize.maxDeletedRowsRatio`.
        max_deleted_ratio: f64,
    },
    /// `REORG … APPLY (PURGE)`: files with deleted rows, or with dropped columns.
    Purge {
        /// The units whose Parquet schema has columns the table no longer has.
        extra_columns: Vec<usize>,
    },
    /// `ZORDER BY`: every file of a partition, in one bin.
    ZOrder,
    /// Liquid clustering: files outside large cubes.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "liquid clustered tables are refused for now")
    )]
    Clustering {
        /// The table's clustering columns, by logical name.
        columns: Vec<String>,
        /// `OPTIMIZE … FULL`.
        full: bool,
        /// `minCubeSize.threshold`: a cube at least this large is left alone.
        min_cube_size: u64,
        /// `minCubeSize.targetCubeSize`.
        target_cube_size: u64,
    },
}

impl Mode {
    fn multi_dimensional(&self) -> bool {
        matches!(self, Self::ZOrder | Self::Clustering { .. })
    }

    fn max_bin_size(&self, max_file_size: u64) -> u64 {
        match self {
            Self::Compaction { .. } | Self::Purge { .. } => max_file_size,
            Self::ZOrder => u64::MAX,
            Self::Clustering {
                min_cube_size,
                target_cube_size,
                ..
            } => *target_cube_size.max(min_cube_size),
        }
    }
}

/// Files of one partition that are rewritten together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Bin {
    /// The partition's number.
    pub(crate) partition: usize,
    /// The files; empty for a bin Spark counts but writes nothing for.
    pub(crate) files: Vec<Candidate>,
}

impl Bin {
    /// The bytes of its files.
    pub(crate) fn bytes(&self) -> u64 {
        self.files.iter().fold(0, |n, f| n.saturating_add(f.size))
    }
}

/// Files and bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Count {
    pub(crate) files: u64,
    pub(crate) bytes: u64,
}

impl Count {
    fn add(&mut self, size: u64) {
        self.files += 1;
        self.bytes = self.bytes.saturating_add(size);
    }
}

/// What the clustering planner saw or chose (`ZCubeFileStatsCollector`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CubeCounts {
    /// Files in a cube of the table's clustering columns (of any columns under `FULL`).
    pub(crate) in_cubes: Count,
    /// The other files.
    pub(crate) others: Count,
    /// The cubes seen.
    pub(crate) cubes: u64,
    last: Option<String>,
}

impl CubeCounts {
    fn add(&mut self, file: &Candidate, columns: &[String], full: bool) {
        match &file.cube {
            Some(cube) if full || cube.columns == columns => {
                if self.last.as_deref() != Some(cube.id.as_str()) {
                    self.last = Some(cube.id.clone());
                    self.cubes += 1;
                }
                self.in_cubes.add(file.size);
            }
            _ => self.others.add(file.size),
        }
    }
}

/// The rewrite of one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OptimizePlan {
    /// The bins, partition by partition.
    pub(crate) bins: Vec<Bin>,
    /// The files clustering looked at, and those it kept.
    pub(crate) cubes: Option<(CubeCounts, CubeCounts)>,
}

/// Plans the rewrite of `files`, the live files the statement's predicate selects.
pub(crate) fn plan(mode: &Mode, files: Vec<Candidate>, max_file_size: u64) -> OptimizePlan {
    let max_bin_size = mode.max_bin_size(max_file_size);
    let mut cubes = match mode {
        Mode::Clustering { .. } => Some((CubeCounts::default(), CubeCounts::default())),
        _ => None,
    };
    let mut bins = Vec::new();
    for (partition, mut files) in by_partition(select(mode, files)) {
        if let (
            Mode::Clustering {
                columns,
                full,
                min_cube_size,
                ..
            },
            Some((input, output)),
        ) = (mode, &mut cubes)
        {
            // Files outside cubes come first, as Spark sorts a missing tag.
            files.sort_by(|a, b| cube_id(a).cmp(&cube_id(b)));
            for f in &files {
                input.add(f, columns, *full);
            }
            files = outside_large_cubes(files, columns, *full, *min_cube_size);
            for f in &files {
                output.add(f, columns, *full);
            }
        } else {
            files.sort_by_key(|f| f.size);
        }
        bins.extend(
            pack(files, max_bin_size)
                .into_iter()
                .filter(|files| {
                    files.len() > 1
                        || mode.multi_dimensional()
                        || (files.len() == 1 && matches!(mode, Mode::Purge { .. }))
                })
                .map(|files| Bin { partition, files }),
        );
    }
    OptimizePlan { bins, cubes }
}

fn select(mode: &Mode, files: Vec<Candidate>) -> Vec<Candidate> {
    match mode {
        Mode::ZOrder | Mode::Clustering { .. } => files,
        Mode::Compaction {
            min_file_size,
            max_deleted_ratio,
        } => files
            .into_iter()
            .filter(|f| {
                f.size < *min_file_size
                    || (f.deleted.is_some() && f.records.is_none())
                    || f.deleted_ratio().is_some_and(|r| r > *max_deleted_ratio)
            })
            .collect(),
        Mode::Purge { extra_columns } => {
            let (mut first, rest): (Vec<_>, Vec<_>) = files
                .into_iter()
                .partition(|f| extra_columns.contains(&f.unit));
            first.extend(rest.into_iter().filter(|f| {
                f.deleted
                    .is_some_and(|deleted| deleted > 0 || f.records.is_none())
            }));
            first
        }
    }
}

fn by_partition(files: Vec<Candidate>) -> Vec<(usize, Vec<Candidate>)> {
    let mut at = std::collections::HashMap::new();
    let mut partitions: Vec<(usize, Vec<Candidate>)> = Vec::new();
    for f in files {
        let i = *at.entry(f.partition).or_insert(partitions.len());
        match partitions.get_mut(i) {
            Some((_, files)) => files.push(f),
            None => partitions.push((f.partition, vec![f])),
        }
    }
    partitions
}

/// Bins of at most `max` bytes, in the order of `files`. As in Spark, a first file larger than
/// `max` leaves an empty bin before it.
fn pack(files: Vec<Candidate>, max: u64) -> Vec<Vec<Candidate>> {
    let mut bins = Vec::new();
    let mut bin = Vec::new();
    let mut size = 0u64;
    for f in files {
        if f.size.saturating_add(size) > max {
            bins.push(std::mem::take(&mut bin));
            size = 0;
        }
        size = size.saturating_add(f.size);
        bin.push(f);
    }
    if !bin.is_empty() {
        bins.push(bin);
    }
    bins
}

fn cube_id(f: &Candidate) -> Option<&str> {
    f.cube.as_ref().map(|c| c.id.as_str())
}

/// The files clustering rewrites, of `files` sorted by cube (`applyMinZCube`).
fn outside_large_cubes(
    files: Vec<Candidate>,
    columns: &[String],
    full: bool,
    min_cube_size: u64,
) -> Vec<Candidate> {
    let (ours, others): (Vec<_>, Vec<_>) = files
        .into_iter()
        .partition(|f| !f.foreign_provider && f.cube.as_ref().is_none_or(|c| c.columns == columns));
    let small = ours
        .chunk_by(same_cube)
        .filter(|run| {
            let size = run
                .iter()
                .fold(0u64, |n, f| n.saturating_add(f.logical_size()));
            run.iter().all(|f| f.cube.is_none()) || size < min_cube_size
        })
        .flatten()
        .cloned()
        .collect();
    let mut kept = last_cube_first(small);
    if full && !others.is_empty() {
        kept.extend(others);
        return kept;
    }
    // Files that are already one cube, and nothing else, stay as they are.
    let one_cube = kept
        .first()
        .is_some_and(|first| kept.iter().all(|f| same_cube(first, f)));
    if one_cube {
        Vec::new()
    } else {
        last_cube_first(kept)
    }
}

/// Whether both files are in one cube; files outside cubes are not.
fn same_cube(a: &Candidate, b: &Candidate) -> bool {
    a.cube.is_some() && cube_id(a) == cube_id(b)
}

/// Spark's cube filters emit a cube when they see the next one, and at the last file the cube
/// still open before the one just closed: a last cube of one file comes before the cube
/// preceding it.
fn last_cube_first(mut files: Vec<Candidate>) -> Vec<Candidate> {
    let mut runs = files.chunk_by(same_cube).rev();
    if let (Some([last]), Some(previous)) = (runs.next(), runs.next())
        && last.cube.is_some()
        && previous.iter().all(|f| f.cube.is_some())
    {
        let moved = previous.len() + 1;
        let at = files.len() - moved;
        if let Some(tail) = files.get_mut(at..) {
            tail.rotate_right(1);
        }
    }
    files
}

/// The bins each commit holds: all in one without `batch_size`, else batches of at most
/// `batch_size` bytes, the smallest bins first.
pub(crate) fn batches(mut bins: Vec<Bin>, batch_size: Option<u64>) -> Vec<Vec<Bin>> {
    let Some(max) = batch_size else {
        return vec![bins];
    };
    bins.sort_by_key(Bin::bytes);
    let mut batches = Vec::new();
    let mut batch: Vec<Bin> = Vec::new();
    let mut size = 0u64;
    for bin in bins {
        let bytes = bin.bytes();
        if size >= max || bytes.saturating_add(size) > max {
            if !batch.is_empty() {
                batches.push(std::mem::take(&mut batch));
            }
            size = 0;
        }
        size = size.saturating_add(bytes);
        batch.push(bin);
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    batches
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
