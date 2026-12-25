// SPDX-License-Identifier: Apache-2.0
//! Scan planning and reading types.

/// Table statistics a connector may report.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Statistics {
    /// Estimated row count.
    pub row_count: Option<u64>,
    /// Estimated size in bytes.
    pub size_bytes: Option<u64>,
}

/// What the engine asks of a scan.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ScanRequest {
    /// Columns to return (paths); `None` = all. A connector may return more; the adapter projects.
    pub projection: Option<Vec<Vec<String>>>,
    /// A row limit hint, set only when no filter is kept above the scan.
    pub limit: Option<u64>,
    /// The state returned by `push_filters`.
    pub pushdown_state: Vec<u8>,
}

impl ScanRequest {
    /// A request with a projection, limit and pushdown state.
    #[must_use]
    pub fn new(
        projection: Option<Vec<Vec<String>>>,
        limit: Option<u64>,
        pushdown_state: Vec<u8>,
    ) -> Self {
        Self {
            projection,
            limit,
            pushdown_state,
        }
    }
}

/// One unit of parallel work, opaque to the engine.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Partition {
    /// Connector-defined bytes.
    pub bytes: Vec<u8>,
    /// Hosts that read this partition cheaply (a hint; local mode ignores it).
    pub preferred_hosts: Vec<String>,
    /// Estimated rows.
    pub estimated_rows: Option<u64>,
}

impl Partition {
    /// A partition from its bytes.
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            ..Self::default()
        }
    }

    /// Set the row estimate.
    #[must_use]
    pub fn with_estimated_rows(mut self, rows: u64) -> Self {
        self.estimated_rows = Some(rows);
        self
    }
}

/// How to read a table: shared bytes plus partitions.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ScanPlan {
    /// Bytes every partition read receives.
    pub shared: Vec<u8>,
    /// The partitions; zero is a valid empty scan.
    pub partitions: Vec<Partition>,
    /// Whether re-reading a partition yields the same rows (the engine may retry a failed read task).
    pub deterministic: bool,
}

impl ScanPlan {
    /// A plan from partitions.
    #[must_use]
    pub fn new(partitions: Vec<Partition>, deterministic: bool) -> Self {
        Self {
            shared: Vec::new(),
            partitions,
            deterministic,
        }
    }

    /// Set the shared bytes.
    #[must_use]
    pub fn with_shared(mut self, shared: Vec<u8>) -> Self {
        self.shared = shared;
        self
    }
}

/// One read task: the request, the plan's shared bytes and one partition.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct ReadTask<'a> {
    /// The scan request.
    pub request: &'a ScanRequest,
    /// The plan's shared bytes.
    pub shared: &'a [u8],
    /// The partition to read.
    pub partition: &'a Partition,
}

impl<'a> ReadTask<'a> {
    /// A task for one partition.
    #[must_use]
    pub fn new(request: &'a ScanRequest, shared: &'a [u8], partition: &'a Partition) -> Self {
        Self {
            request,
            shared,
            partition,
        }
    }
}
