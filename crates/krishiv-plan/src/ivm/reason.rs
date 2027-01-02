// SPDX-License-Identifier: Apache-2.0
//! Why a materialized-view refresh recomputed fully, and how each `INCREMENTAL` mode treats that cause.
//!
//! One definition (ADR 0018 update 2026-12-07 item 3, design `0.4-M1-incrementalization.md` §5) shared by
//! `EXPLAIN INCREMENTAL`, refresh history, `mv_freshness`, the UI and the refresh metrics.
//!
//! - [`RefreshReason`] is a refresh-level cause; [`RefreshReason::action`] is the ADR's mode table and
//!   [`RefreshReason::precedence`] its order when several causes hold at once.
//! - [`RefreshReasons`] is one refresh's list, primary first; [`RefreshReasons::encode`] is the persisted form
//!   (ADR 0018 update item 7): every value is stored by its stable name, so a value this build does not know
//!   decodes as [`RefreshReason::Unknown`] and is shown raw.
//! - [`OperatorAnnotation`] is the operator level (`recompute_touched_groups(..)`): an operator that stays
//!   incremental, never a fallback.

mod text;

pub use text::OTHER_OPERATORS;

use std::borrow::Cow;
use std::fmt;

use krishiv_common::error::{
    KrishivError, KrishivMvIncrementalRefreshFailed, KrishivMvNotIncrementalizable,
};

/// The `INCREMENTAL` clause of a materialized view (`AUTO` when it is left out).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum IncrementalMode {
    /// Incremental where it can be; recomputes otherwise and never errors (owner 2026-12-05 20:12 #6).
    #[default]
    Auto,
    /// Incremental or an error (at `CREATE` or at the refresh, by the reason).
    Always,
    /// Recomputes on every refresh and keeps no operator state.
    Never,
}

impl IncrementalMode {
    /// The SQL keyword (`AUTO`, `ALWAYS`, `NEVER`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "AUTO",
            Self::Always => "ALWAYS",
            Self::Never => "NEVER",
        }
    }
}

impl fmt::Display for IncrementalMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a mode does when a reason holds: one cell of ADR 0018 update item 3's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ModeAction {
    /// The refresh recomputes fully and records the reason.
    Full,
    /// `CREATE MATERIALIZED VIEW` fails (`KRISHIV_MV_NOT_INCREMENTALIZABLE`).
    ErrorAtCreate,
    /// The refresh fails (`KRISHIV_MV_INCREMENTAL_REFRESH_FAILED`); `REFRESH ... FULL` recovers.
    ErrorAtRefresh,
    /// The reason is never recorded under this mode ("—" in the table).
    NotApplicable,
}

/// An operator with no incremental rule (`non_incremental_operator(<op>)`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NonIncrementalOp {
    /// A filter on the current time (`ts > now() - INTERVAL ..`) outside a declared retention.
    TemporalFilter,
    /// A correlated scalar subquery that raises on a second row (`JoinKind::Single`).
    OuterJoin,
    /// An `IN`/`EXISTS` subquery left in an expression.
    SemiJoin,
    /// A `NOT IN`/`NOT EXISTS` subquery left in an expression.
    AntiJoin,
    /// A join with no equality key.
    NonEquiJoin,
    /// `CROSS JOIN`.
    CrossJoin,
    /// An aggregate with no incremental or recompute rule.
    NonLinearAggregate,
    /// An aggregate with several distinct argument sets, or a `DISTINCT` call with `FILTER` (the analyzer's
    /// `Expand` rewrite); one distinct argument set is incremental.
    MultiDistinctAggregate,
    /// `LIMIT` with no order.
    Limit,
    /// `ORDER BY .. LIMIT` (top-N).
    SortLimit,
    /// A window function.
    Window,
    /// `ASOF JOIN`.
    AsOfJoin,
    /// `NEAREST BY` join.
    NearestByJoin,
    /// A recursive CTE with a limit, or whose recursive term reads the previous round other than
    /// row by row and through inner or cross joins.
    RecursiveCte,
    /// A Python table function.
    PythonUdtf,
    /// A stateful operator (DISTINCT over whole rows, a group key, a join arrangement key) whose routing key holds
    /// a type the routing hash `H_kg` v1 does not route (struct, array, map, `time`, calendar interval): the stream
    /// exchange in front of it could not route the rows (design 0.4-M1 §2 r8 F2).
    UnroutableKeyType,
    /// Any other operator, by its stable name (also an operator name this build does not know, from history).
    Other(String),
}

impl NonIncrementalOp {
    const NAMED: [Self; 16] = [
        Self::TemporalFilter,
        Self::OuterJoin,
        Self::SemiJoin,
        Self::AntiJoin,
        Self::NonEquiJoin,
        Self::CrossJoin,
        Self::NonLinearAggregate,
        Self::MultiDistinctAggregate,
        Self::Limit,
        Self::SortLimit,
        Self::Window,
        Self::AsOfJoin,
        Self::NearestByJoin,
        Self::RecursiveCte,
        Self::PythonUdtf,
        Self::UnroutableKeyType,
    ];

    /// The stable snake_case name (persisted; never renamed).
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::TemporalFilter => "temporal_filter",
            Self::OuterJoin => "outer_join",
            Self::SemiJoin => "semi_join",
            Self::AntiJoin => "anti_join",
            Self::NonEquiJoin => "non_equi_join",
            Self::CrossJoin => "cross_join",
            Self::NonLinearAggregate => "non_linear_aggregate",
            Self::MultiDistinctAggregate => "multi_distinct_aggregate",
            Self::Limit => "limit",
            Self::SortLimit => "sort_limit",
            Self::Window => "window",
            Self::AsOfJoin => "asof_join",
            Self::NearestByJoin => "nearest_by_join",
            Self::RecursiveCte => "recursive_cte",
            Self::PythonUdtf => "python_udtf",
            Self::UnroutableKeyType => "unroutable_key_type",
            Self::Other(name) => name,
        }
    }

    /// The operator named `name`; a name this build does not know is [`NonIncrementalOp::Other`].
    #[must_use]
    pub fn from_name(name: &str) -> Self {
        Self::NAMED
            .into_iter()
            .find(|op| op.as_str() == name)
            .unwrap_or_else(|| Self::Other(name.to_owned()))
    }
}

/// A refresh-level reason: the refresh recomputes the whole MV, or is not incremental by request.
///
/// Persisted as [`RefreshReason::as_str`]; new values are additive and a removed value still decodes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RefreshReason {
    /// The first refresh (backfill, epoch 0). Not a fallback.
    InitialRefresh,
    /// `REFRESH MATERIALIZED VIEW .. FULL`.
    FullRequested,
    /// The MV is `INCREMENTAL NEVER`.
    IncrementalNever,
    /// The plan has an operator with no incremental rule.
    NonIncrementalOperator(NonIncrementalOp),
    /// A non-deterministic expression without a deterministic `PRIMARY KEY` (spec ch. 06 §6.7).
    NonDeterministicExpression,
    /// `now()` and similar in a projection (spec ch. 06 §6.7).
    TimeDependentProjection,
    /// The cost model (P4-T041) chose to recompute (`AUTO` only).
    CostModelFull,
    /// Building the incremental plan failed, before the refresh wrote anything (ADR 0018 update 2026-12-30).
    /// Never a cancellation, a permission error, a memory limit, a missing source or an I/O error, and never an
    /// error of a refresh that already runs: those fail the refresh under every mode. Under `ALWAYS` the refresh
    /// fails with the planning error itself.
    IncrementalPlanFailed,
    /// A recorded source version can no longer be read (P4-T048).
    ExpiredSourceSnapshot,
    /// A source's versions can be read, but what changed between them cannot be told.
    SourceChangesUnavailable,
    /// A source column the MV reads was retyped and the definition still analyses.
    SourceSchemaChanged,
    /// `krishiv.ivm.lateRetraction = full_refresh` fired (ADR 0017 contract-split item 1).
    LateRetractionFullRefresh,
    /// The MV's operator state is missing or unreadable (ADR 0018 update item 5).
    MissingOperatorState,
    /// A data-changing commit on the MV table that is not this MV's own (item 6).
    MvTableModifiedExternally,
    /// Commits after the recorded MV table version can no longer be read (item 6).
    MvTableHistoryExpired,
    /// A changed definition deployed with decision `full_refresh` (P4-T052).
    DefinitionChanged,
    /// A persisted value this build does not know, kept as written and shown raw. It only comes from history,
    /// never from `classify`: [`RefreshReason::from_name`] is the only way to build one, so a known name never
    /// becomes `Unknown`.
    Unknown(UnknownReason),
}

/// The raw text of a [`RefreshReason::Unknown`]: a reason name this build does not know. Only
/// [`RefreshReason::from_name`] (and so the history decoder) builds one, and only from a name that is
/// not a known reason, so an `Unknown` never prints like a known value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnknownReason(String);

impl UnknownReason {
    /// The name as it was persisted.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The precedence order of ADR 0018 update item 3, highest first.
const PRECEDENCE: [&str; 16] = [
    "initial_refresh",
    "full_requested",
    "incremental_never",
    "non_incremental_operator",
    "non_deterministic_expression",
    "time_dependent_projection",
    "definition_changed",
    "missing_operator_state",
    "mv_table_history_expired",
    "mv_table_modified_externally",
    "source_schema_changed",
    "expired_source_snapshot",
    "source_changes_unavailable",
    "late_retraction_full_refresh",
    "incremental_plan_failed",
    "cost_model_full",
];

impl RefreshReason {
    /// The stable name without the operator (`non_incremental_operator` for every operator).
    #[must_use]
    pub fn kind(&self) -> &str {
        match self {
            Self::InitialRefresh => "initial_refresh",
            Self::FullRequested => "full_requested",
            Self::IncrementalNever => "incremental_never",
            Self::NonIncrementalOperator(_) => "non_incremental_operator",
            Self::NonDeterministicExpression => "non_deterministic_expression",
            Self::TimeDependentProjection => "time_dependent_projection",
            Self::CostModelFull => "cost_model_full",
            Self::IncrementalPlanFailed => "incremental_plan_failed",
            Self::ExpiredSourceSnapshot => "expired_source_snapshot",
            Self::SourceChangesUnavailable => "source_changes_unavailable",
            Self::SourceSchemaChanged => "source_schema_changed",
            Self::LateRetractionFullRefresh => "late_retraction_full_refresh",
            Self::MissingOperatorState => "missing_operator_state",
            Self::MvTableModifiedExternally => "mv_table_modified_externally",
            Self::MvTableHistoryExpired => "mv_table_history_expired",
            Self::DefinitionChanged => "definition_changed",
            Self::Unknown(raw) => raw.as_str(),
        }
    }

    /// The persisted name: [`RefreshReason::kind`], with the operator in parentheses for
    /// `non_incremental_operator(<op>)`.
    #[must_use]
    pub fn as_str(&self) -> Cow<'_, str> {
        match self {
            Self::NonIncrementalOperator(op) => {
                Cow::Owned(format!("non_incremental_operator({})", op.as_str()))
            }
            other => Cow::Borrowed(other.kind()),
        }
    }

    /// The reason named `name` (the inverse of [`RefreshReason::as_str`]); a name this build does not know is
    /// [`RefreshReason::Unknown`].
    #[must_use]
    pub fn from_name(name: &str) -> Self {
        if let Some(op) = name
            .strip_prefix("non_incremental_operator(")
            .and_then(|rest| rest.strip_suffix(')'))
        {
            return Self::NonIncrementalOperator(NonIncrementalOp::from_name(op));
        }
        match name {
            "initial_refresh" => Self::InitialRefresh,
            "full_requested" => Self::FullRequested,
            "incremental_never" => Self::IncrementalNever,
            "non_deterministic_expression" => Self::NonDeterministicExpression,
            "time_dependent_projection" => Self::TimeDependentProjection,
            "cost_model_full" => Self::CostModelFull,
            "incremental_plan_failed" => Self::IncrementalPlanFailed,
            "expired_source_snapshot" => Self::ExpiredSourceSnapshot,
            "source_changes_unavailable" => Self::SourceChangesUnavailable,
            "source_schema_changed" => Self::SourceSchemaChanged,
            "late_retraction_full_refresh" => Self::LateRetractionFullRefresh,
            "missing_operator_state" => Self::MissingOperatorState,
            "mv_table_modified_externally" => Self::MvTableModifiedExternally,
            "mv_table_history_expired" => Self::MvTableHistoryExpired,
            "definition_changed" => Self::DefinitionChanged,
            other => Self::Unknown(UnknownReason(other.to_owned())),
        }
    }

    /// What `mode` does when this reason is the primary one (ADR 0018 update item 3's table).
    ///
    /// A [`RefreshReason::Unknown`] value only comes from history written by a newer build; it is
    /// [`ModeAction::Full`], the one action that never refuses a refresh.
    #[must_use]
    pub fn action(&self, mode: IncrementalMode) -> ModeAction {
        use IncrementalMode::{Always, Auto, Never};
        use ModeAction::{ErrorAtCreate, ErrorAtRefresh, Full, NotApplicable};
        match (self, mode) {
            (Self::InitialRefresh | Self::FullRequested | Self::Unknown(_), _)
            | (Self::IncrementalNever, Never)
            | (
                Self::NonIncrementalOperator(_)
                | Self::NonDeterministicExpression
                | Self::TimeDependentProjection,
                Auto | Never,
            )
            | (
                Self::CostModelFull
                | Self::IncrementalPlanFailed
                | Self::ExpiredSourceSnapshot
                | Self::SourceChangesUnavailable
                | Self::SourceSchemaChanged
                | Self::MissingOperatorState
                | Self::MvTableModifiedExternally
                | Self::MvTableHistoryExpired,
                Auto,
            )
            | (Self::LateRetractionFullRefresh | Self::DefinitionChanged, Auto | Always) => Full,
            (
                Self::NonIncrementalOperator(_)
                | Self::NonDeterministicExpression
                | Self::TimeDependentProjection,
                Always,
            ) => ErrorAtCreate,
            (
                Self::IncrementalPlanFailed
                | Self::ExpiredSourceSnapshot
                | Self::SourceChangesUnavailable
                | Self::SourceSchemaChanged
                | Self::MissingOperatorState
                | Self::MvTableModifiedExternally
                | Self::MvTableHistoryExpired,
                Always,
            ) => ErrorAtRefresh,
            (Self::IncrementalNever, Auto | Always)
            | (Self::CostModelFull, Always | Never)
            | (
                Self::IncrementalPlanFailed
                | Self::ExpiredSourceSnapshot
                | Self::SourceChangesUnavailable
                | Self::SourceSchemaChanged
                | Self::LateRetractionFullRefresh
                | Self::MissingOperatorState
                | Self::MvTableModifiedExternally
                | Self::MvTableHistoryExpired
                | Self::DefinitionChanged,
                Never,
            ) => NotApplicable,
        }
    }

    /// The rank in ADR 0018 update item 3's precedence: 0 is the highest. An [`RefreshReason::Unknown`] value ranks last.
    #[must_use]
    pub fn precedence(&self) -> u8 {
        PRECEDENCE
            .iter()
            .position(|kind| *kind == self.kind())
            .and_then(|rank| u8::try_from(rank).ok())
            .unwrap_or(u8::MAX)
    }
}

impl fmt::Display for RefreshReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_str())
    }
}

/// Why an operator that stays incremental recomputes only its touched groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecomputeCause {
    /// A floating-point aggregate (ADR 0017 FP update item 1).
    FloatAggregate,
    /// An aggregate whose result depends on input order.
    OrderDependentAggregate,
    /// An aggregate with no retractable accumulator.
    NonLinearAggregate,
    /// A window function: a changed row can move the value of every row of its partition.
    WindowPartition,
}

impl RecomputeCause {
    /// The stable snake_case name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FloatAggregate => "float_aggregate",
            Self::OrderDependentAggregate => "order_dependent_aggregate",
            Self::NonLinearAggregate => "non_linear_aggregate",
            Self::WindowPartition => "window_partition",
        }
    }
}

/// An operator-level annotation: shown in `EXPLAIN INCREMENTAL` and the metrics, never a refresh's reason, and
/// accepted by `INCREMENTAL ALWAYS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperatorAnnotation {
    /// `recompute_touched_groups(<cause>)`.
    RecomputeTouchedGroups(RecomputeCause),
}

impl fmt::Display for OperatorAnnotation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RecomputeTouchedGroups(cause) => {
                write!(f, "recompute_touched_groups({})", cause.as_str())
            }
        }
    }
}

/// How long the state of an incremental plan is kept.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Retention {
    /// Kept for the MV's life (lake sources, ADR 0017 contract-split class (b)).
    Unbounded,
    /// Freed as the watermark on `column` passes, after `lateness_us` microseconds.
    Watermark {
        /// The event-time column.
        column: String,
        /// The allowed lateness in microseconds.
        lateness_us: i64,
    },
    /// Bounded by a temporal filter, printed as written.
    TemporalFilter(String),
}

impl fmt::Display for Retention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unbounded => f.write_str("unbounded"),
            Self::Watermark {
                column,
                lateness_us,
            } => write!(f, "watermark({column}, {lateness_us}us)"),
            Self::TemporalFilter(filter) => write!(f, "temporal_filter({filter})"),
        }
    }
}

/// The persisted-form version written by [`RefreshReasons::encode`].
pub const REASONS_CODEC_VERSION: u8 = 1;

/// A reason list that does not decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReasonsDecodeError {
    /// The input ended inside a value.
    #[error("refresh reasons end after {0} bytes")]
    Truncated(usize),
    /// The leading version byte is not one this build reads.
    #[error(
        "refresh reasons have codec version {0}, this build reads up to {REASONS_CODEC_VERSION}"
    )]
    UnknownVersion(u8),
    /// A name is not UTF-8.
    #[error("refresh reason {0} is not UTF-8")]
    NotUtf8(usize),
    /// Bytes follow the last value.
    #[error("refresh reasons have {0} trailing bytes")]
    Trailing(usize),
}

/// A reason list too large for the `u16` counts of the v1 form (never written truncated).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReasonsEncodeError {
    /// More reasons than a `u16` counts.
    #[error("a refresh records at most 65535 reasons, got {0}")]
    TooMany(usize),
    /// A reason name longer than a `u16` length.
    #[error("a refresh reason name is at most 65535 bytes, got {0}")]
    NameTooLong(usize),
}

/// One refresh's reasons, primary first (ADR 0018 update item 3); the mode action is the primary's.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct RefreshReasons(Vec<RefreshReason>);

impl RefreshReasons {
    /// The reasons in precedence order (stable for equal ranks), with duplicates removed.
    #[must_use]
    pub fn new(reasons: impl IntoIterator<Item = RefreshReason>) -> Self {
        let mut list: Vec<RefreshReason> = Vec::new();
        for reason in reasons {
            if !list.contains(&reason) {
                list.push(reason);
            }
        }
        list.sort_by_key(RefreshReason::precedence);
        Self(list)
    }

    /// The primary reason; `None` for an incremental refresh.
    #[must_use]
    pub fn primary(&self) -> Option<&RefreshReason> {
        self.0.first()
    }

    /// Every reason, primary first.
    #[must_use]
    pub fn as_slice(&self) -> &[RefreshReason] {
        &self.0
    }

    /// No reason holds: the refresh runs incrementally.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The primary reason's action under `mode`; `None` when no reason holds.
    #[must_use]
    pub fn action(&self, mode: IncrementalMode) -> Option<ModeAction> {
        self.primary().map(|reason| reason.action(mode))
    }

    /// The error `mode` raises for these reasons on the MV `mv_name`, or `None` when it does not refuse.
    #[must_use]
    pub fn mode_error(&self, mv_name: &str, mode: IncrementalMode) -> Option<KrishivError> {
        let primary = self.primary()?;
        let reason = primary.as_str().into_owned();
        match primary.action(mode) {
            ModeAction::ErrorAtCreate => Some(
                KrishivMvNotIncrementalizable {
                    mv_name: mv_name.to_owned(),
                    reason,
                }
                .into(),
            ),
            ModeAction::ErrorAtRefresh => Some(
                KrishivMvIncrementalRefreshFailed {
                    mv_name: mv_name.to_owned(),
                    reason,
                }
                .into(),
            ),
            ModeAction::Full | ModeAction::NotApplicable => None,
        }
    }

    /// The persisted form: version byte, `u16` LE count, then per reason a `u16` LE length and its
    /// [`RefreshReason::as_str`] in UTF-8, in list order.
    ///
    /// # Errors
    /// [`ReasonsEncodeError`] when the list has more than 65,535 reasons or a name is longer than 65,535 bytes; the
    /// form is never truncated (a cut name could split a UTF-8 character that `decode` then refuses).
    pub fn encode(&self) -> Result<Vec<u8>, ReasonsEncodeError> {
        let mut out = vec![REASONS_CODEC_VERSION];
        let count =
            u16::try_from(self.0.len()).map_err(|_| ReasonsEncodeError::TooMany(self.0.len()))?;
        out.extend_from_slice(&count.to_le_bytes());
        for reason in &self.0 {
            let name = reason.as_str();
            let len = u16::try_from(name.len())
                .map_err(|_| ReasonsEncodeError::NameTooLong(name.len()))?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(name.as_bytes());
        }
        Ok(out)
    }

    /// Reads [`RefreshReasons::encode`]'s form, keeping the stored order (a newer build's order is kept as written).
    ///
    /// # Errors
    /// [`ReasonsDecodeError`] when the bytes are truncated, of an unknown version, not UTF-8, or followed by more.
    pub fn decode(bytes: &[u8]) -> Result<Self, ReasonsDecodeError> {
        let mut at = 0;
        let version = *bytes.first().ok_or(ReasonsDecodeError::Truncated(0))?;
        if version == 0 || version > REASONS_CODEC_VERSION {
            return Err(ReasonsDecodeError::UnknownVersion(version));
        }
        at += 1;
        let count = read_u16(bytes, &mut at)?;
        let mut list = Vec::with_capacity(usize::from(count));
        for index in 0..usize::from(count) {
            let len = usize::from(read_u16(bytes, &mut at)?);
            let end = at + len;
            let raw = bytes
                .get(at..end)
                .ok_or(ReasonsDecodeError::Truncated(bytes.len()))?;
            let name = std::str::from_utf8(raw).map_err(|_| ReasonsDecodeError::NotUtf8(index))?;
            list.push(RefreshReason::from_name(name));
            at = end;
        }
        if at != bytes.len() {
            return Err(ReasonsDecodeError::Trailing(bytes.len() - at));
        }
        Ok(Self(list))
    }
}

fn read_u16(bytes: &[u8], at: &mut usize) -> Result<u16, ReasonsDecodeError> {
    let raw = bytes
        .get(*at..*at + 2)
        .ok_or(ReasonsDecodeError::Truncated(bytes.len()))?;
    *at += 2;
    Ok(u16::from_le_bytes([raw[0], raw[1]]))
}

impl fmt::Display for RefreshReasons {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, reason) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{reason}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
