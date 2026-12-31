// SPDX-License-Identifier: Apache-2.0
//! Fields that hold a secret, or bytes that nobody here can read and that
//! may hold one. `Debug` prints their length and nothing else.

use std::fmt;

use super::{TaskError, proto};

/// A token: 16 random bytes.
#[derive(Clone, Copy)]
pub struct Token([u8; 16]);

impl Token {
    /// A token of these bytes.
    #[must_use]
    pub const fn new(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The bytes, to send them.
    #[must_use]
    pub const fn reveal(&self) -> &[u8; 16] {
        &self.0
    }

    /// Whether `other` is the same token. The time does not depend on where
    /// they differ.
    #[must_use]
    pub fn matches(&self, other: &Self) -> bool {
        let differ = self
            .0
            .iter()
            .zip(&other.0)
            .fold(0u8, |differ, (a, b)| differ | (a ^ b));
        std::hint::black_box(differ) == 0
    }

    pub(super) fn read(bytes: &[u8], what: &str) -> Result<Self, TaskError> {
        let bytes: [u8; 16] = bytes
            .try_into()
            .map_err(|_| TaskError::corrupt(format!("{what} is not 16 bytes long")))?;
        if bytes == [0; 16] {
            return Err(TaskError::corrupt(format!("{what} is zero")));
        }
        Ok(Self(bytes))
    }

    pub(super) fn write(&self) -> Vec<u8> {
        self.0.to_vec()
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(16 bytes)")
    }
}

/// Bytes that the engine passes on and does not read: a connector's state, a
/// row block, user code.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OpaqueBytes(pub Vec<u8>);

impl fmt::Debug for OpaqueBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OpaqueBytes({} bytes)", self.0.len())
    }
}

/// Shows a byte field by its length.
struct Length(usize);

impl fmt::Debug for Length {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.0)
    }
}

// The generated messages below hold a secret or opaque bytes, so the
// generator gives them no `Debug` (`tools/plan-protogen`). A new field does
// not compile here until it is named.

impl fmt::Debug for proto::Envelope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            protocol,
            kind,
            required_features,
            term,
            traceparent,
            body,
        } = self;
        f.debug_struct("Envelope")
            .field("protocol", protocol)
            .field("kind", kind)
            .field("required_features", required_features)
            .field("term", term)
            .field("traceparent", traceparent)
            .field("body", &Length(body.len()))
            .finish()
    }
}

impl fmt::Debug for proto::RunStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            query_id,
            tenant,
            stage,
            plan_revision,
            plan,
            settings,
            udfs,
            fetch_token,
            filters,
            inline_budget_bytes,
        } = self;
        f.debug_struct("RunStage")
            .field("query_id", query_id)
            .field("tenant", tenant)
            .field("stage", stage)
            .field("plan_revision", plan_revision)
            .field("plan", &Length(plan.len()))
            .field("settings", settings)
            .field("udfs", udfs)
            .field("fetch_token", &Length(fetch_token.len()))
            .field("filters", filters)
            .field("inline_budget_bytes", inline_budget_bytes)
            .finish()
    }
}

impl fmt::Debug for proto::FetchUdf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            query_id,
            digest,
            offset,
            fetch_token,
        } = self;
        f.debug_struct("FetchUdf")
            .field("query_id", query_id)
            .field("digest", digest)
            .field("offset", offset)
            .field("fetch_token", &Length(fetch_token.len()))
            .finish()
    }
}

impl fmt::Debug for proto::CacheFill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            cache_id,
            fill_id,
            token,
        } = self;
        f.debug_struct("CacheFill")
            .field("cache_id", cache_id)
            .field("fill_id", fill_id)
            .field("token", &Length(token.len()))
            .finish()
    }
}

impl fmt::Debug for proto::ConnectorScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            scan,
            filter,
            state,
            shared,
            limit_ok,
        } = self;
        f.debug_struct("ConnectorScan")
            .field("scan", scan)
            .field("filter", filter)
            .field("state", &Length(state.len()))
            .field("shared", &Length(shared.len()))
            .field("limit_ok", limit_ok)
            .finish()
    }
}

impl fmt::Debug for proto::ConnectorWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { handle } = self;
        f.debug_struct("ConnectorWrite")
            .field("handle", &Length(handle.len()))
            .finish()
    }
}

impl fmt::Debug for proto::TaskSplits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { scan, partitions } = self;
        f.debug_struct("TaskSplits")
            .field("scan", scan)
            .field("partitions", &partitions.len())
            .field(
                "partition_bytes",
                &Length(partitions.iter().map(Vec::len).sum()),
            )
            .finish()
    }
}

impl fmt::Debug for proto::Done {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            bytes_read,
            filters,
            marks,
            output,
            map_stats,
            observed_metrics,
            connector_commit,
        } = self;
        f.debug_struct("Done")
            .field("bytes_read", bytes_read)
            .field("filters", &filters.len())
            .field("marks", &marks.len())
            .field("has_output", &output.is_some())
            .field("has_map_stats", &map_stats.is_some())
            .field("observed_metrics", &observed_metrics.len())
            .field(
                "connector_commit",
                &connector_commit.as_ref().map(|bytes| Length(bytes.len())),
            )
            .finish()
    }
}
