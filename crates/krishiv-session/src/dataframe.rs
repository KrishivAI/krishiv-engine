// SPDX-License-Identifier: Apache-2.0
//! [`DataFrame`], [`GroupedData`] and [`DataFrameReader`].
//!
//! Transformations build the unresolved logical plan and never fail; the
//! plan is analyzed at the first action (Spark Connect's behaviour; `sql`
//! analyzes at once, as Spark does). An analysis is reused while the
//! configuration and the temporary tables stay the same, except for plans
//! that read files, which list them again at every action.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use futures::StreamExt;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::AnalyzedPlan;
use krishiv_plan::{
    Expr, Grouping, JoinCondition, JoinKind, LogicalPlan, Origin, PlanId, PlanNode, ReadSource,
    SetOperation,
};

use crate::cache::SnapshotLease;
use crate::cache::Substituted;
use crate::column::Column;
use crate::run_site::DF_SOURCE;
use crate::session::{
    QueryEnv, RecordBatchStream, Session, WholeRefusal, WriteTarget, read_files, typed_paths,
};

pub(crate) mod checkpoint;
mod fill_stream;
mod generators;
mod geo_gate;
mod observe;
mod python_relations;
mod refreshing;
pub use observe::ObservedSink;
pub(crate) use observe::{Observers, PendingObservations, deliver};
mod boxed;
mod count;
mod metadata;
mod methods;
mod pivot;
mod relist;
pub(crate) mod show;
mod stat;
mod summary;
mod temp_view;
mod traced;

pub(crate) use fill_stream::{CacheFill, FillKind};

/// A storage level for [`DataFrame::persist`], as PySpark's
/// `StorageLevel`. Memory levels keep the snapshot as Arrow batches under the
/// `relation_cache` pool and drop it under memory pressure (the next use
/// refills it); `MEMORY_AND_DISK` moves it to a spill file instead, and so
/// does a snapshot over `krishiv.cache.maxBytes`; `DISK_ONLY` writes it to a
/// spill file when it fills. Off-heap and replication are accepted and
/// reported as asked: one copy is kept, in the engine's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageLevel {
    /// Keep entries on disk (when they do not fit in memory, or always
    /// without `use_memory`).
    pub use_disk: bool,
    /// Keep entries in memory.
    pub use_memory: bool,
    /// Keep entries off-heap (accepted; stored in memory for now).
    pub use_off_heap: bool,
    /// Keep entries deserialized.
    pub deserialized: bool,
    /// How many copies to keep (accepted; one copy is kept for now).
    pub replication: i32,
}

impl StorageLevel {
    /// `NONE`: what an uncached frame reports; persisting at it registers nothing.
    pub const NONE: Self = Self {
        use_disk: false,
        use_memory: false,
        use_off_heap: false,
        deserialized: false,
        replication: 1,
    };
    /// `MEMORY_ONLY`: one in-memory copy.
    pub const MEMORY_ONLY: Self = Self {
        use_disk: false,
        use_memory: true,
        use_off_heap: false,
        deserialized: true,
        replication: 1,
    };
    /// `MEMORY_ONLY_2`: accepted as `MEMORY_ONLY`.
    pub const MEMORY_ONLY_2: Self = Self {
        replication: 2,
        ..Self::MEMORY_ONLY
    };
    /// `MEMORY_AND_DISK`: in memory, moved to disk under pressure (`cache`'s level).
    pub const MEMORY_AND_DISK: Self = Self {
        use_disk: true,
        ..Self::MEMORY_ONLY
    };
    /// `MEMORY_AND_DISK_2`: accepted as `MEMORY_AND_DISK`.
    pub const MEMORY_AND_DISK_2: Self = Self {
        use_disk: true,
        ..Self::MEMORY_ONLY_2
    };
    /// `DISK_ONLY`: written to a spill file when it fills.
    pub const DISK_ONLY: Self = Self {
        use_disk: true,
        use_memory: false,
        deserialized: false,
        ..Self::MEMORY_ONLY
    };
    /// `DISK_ONLY_2`: accepted as `DISK_ONLY`.
    pub const DISK_ONLY_2: Self = Self {
        replication: 2,
        ..Self::DISK_ONLY
    };
    /// `OFF_HEAP`: Spark's disk, memory and off-heap level, serialized; accepted as
    /// `MEMORY_AND_DISK`.
    pub const OFF_HEAP: Self = Self {
        use_off_heap: true,
        deserialized: false,
        ..Self::MEMORY_AND_DISK
    };
}

/// How [`DataFrame::join`] combines rows (Spark's `how`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinType {
    /// `inner`.
    Inner,
    /// `left` / `left_outer`.
    LeftOuter,
    /// `right` / `right_outer`.
    RightOuter,
    /// `full` / `full_outer`.
    FullOuter,
    /// `left_semi`.
    LeftSemi,
    /// `left_anti`.
    LeftAnti,
}

impl JoinType {
    fn kind(self) -> JoinKind {
        match self {
            Self::Inner => JoinKind::Inner,
            Self::LeftOuter => JoinKind::LeftOuter,
            Self::RightOuter => JoinKind::RightOuter,
            Self::FullOuter => JoinKind::FullOuter,
            Self::LeftSemi => JoinKind::LeftSemi,
            Self::LeftAnti => JoinKind::LeftAnti,
        }
    }
}

/// What [`DataFrame::explain`] prints (Spark's modes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExplainMode {
    /// The physical plan.
    Simple,
    /// The parsed, analyzed, optimized and physical plans.
    Extended,
    /// The physical plan outline, then each node's details.
    Formatted,
    /// The optimized plan with statistics, then the physical plan.
    Cost,
    /// The physical plan's generated-code subtrees (none: operators are
    /// vectorized, see ADR 0023).
    Codegen,
}

/// An analysis and the query inputs it was made with.
pub(crate) struct Analysis {
    pub(crate) env: Arc<QueryEnv>,
    pub(crate) analyzed: Arc<AnalyzedPlan>,
    /// The policy version read in the analysis' own stage after its last check
    /// ([`Session::analyze_in_keyed`]); a later action reuses the analysis only when the version
    /// it reads equals this one too.
    pub(crate) policy_version: u64,
    /// No run has used this analysis yet. The first run of a frame may use an analysis that
    /// listed files (made moments before by `sql` or the frame's last change), so a statement
    /// lists each path once; every later run analyzes again, listing them again.
    pub(crate) unrun: AtomicBool,
    /// The warnings of the physical plan a run of this analysis was planned into, for
    /// [`DataFrame::warnings`]: unset until a run was planned.
    ran: Arc<OnceLock<Vec<String>>>,
}

impl Analysis {
    /// Whether `env`, a new one, has the versions this analysis was made with. Says nothing about
    /// the files it read: those are listed again by every run.
    fn is_current(&self, env: &QueryEnv) -> bool {
        self.env.conf_version == env.conf_version
            && self.env.catalog_epoch == env.catalog_epoch
            && self.env.variables_version == env.variables_version
            && self.env.cache_generation == env.cache_generation
            && self.env.functions_version == env.functions_version
            // Both policy comparisons are needed: the first is the version before the analysis,
            // the second the one its own stage gave after the last check. A stale answer that was
            // the analysis' last call leaves them unequal, so no single later version matches both.
            && self.env.policy_version == env.policy_version
            && self.policy_version == env.policy_version
            && env.catalogs_at(&self.analyzed.context.catalog_epochs)
    }
}

/// The schema a client sees of `analyzed`'s output: names, Arrow types and nullability.
fn client_schema_of(analyzed: &AnalyzedPlan) -> SchemaRef {
    let fields: Vec<_> = analyzed
        .output
        .iter()
        .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
        .collect();
    crate::carrier::client_schema(&Schema::new(fields))
}

/// A lazy query: its rows are computed by actions (`collect`,
/// `execute_stream`, ...). Cheap to clone.
///
/// ```
/// use krishiv_session::Session;
/// use krishiv_session::functions::{col, lit};
///
/// let session = Session::new()?;
/// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
/// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
/// #     arrow_schema::Field::new("b", arrow_schema::DataType::Utf8, true),
/// # ]));
/// # session.register_batches("t", schema, vec![])?;
/// let df = futures::executor::block_on(session.sql("SELECT a, b FROM t"))?
///     .select([col("b"), col("a").alias("first")]);
/// let schema = futures::executor::block_on(df.schema())?;
/// assert_eq!(schema.field(1).name(), "first");
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
#[derive(Clone)]
pub struct DataFrame {
    pub(crate) session: Session,
    pub(crate) plan: Arc<LogicalPlan>,
    analysis: Arc<Mutex<Option<Arc<Analysis>>>>,
    /// An error found while building the frame (an invalid table name),
    /// raised by its first action, as Spark Connect raises it.
    invalid: Option<KrishivError>,
    /// What the frame's actions say on their `krishiv.query` span: set for
    /// a frame `Session::sql` returned, absent for one a transformation
    /// built.
    trace: Option<Arc<crate::telemetry::QueryTrace>>,
    /// The statement this frame runs as when it has no analysis of its own yet: the first
    /// statement the frame came from (a frame derived from a `Session::sql` frame, whatever its
    /// inputs), so its analysis keeps the statement's text, class, `system.queries` row and
    /// sample salt.
    statement: Option<Arc<QueryEnv>>,
    /// Whether this frame's analysis errors render SQL spans against `statement`'s text: only
    /// the `count(*)` frame [`Self::count`] builds, which adds no expression of its own. A frame
    /// derived by any other call has its own expressions, whose errors carry a DataFrame context.
    statement_spans: bool,
    /// Owns what the plan reads by a name no SQL spells (a script result's table), as long as it lives.
    pub(crate) keep: Vec<Arc<dyn std::any::Any + Send + Sync>>,
    /// Whether the engine runs this frame for itself (a cache fill, a checkpoint's snapshot, a
    /// row-level command's find query, a script's intermediate result): its rows never reach a
    /// caller, so a resource group's result caps do not apply ([`Self::internal`]).
    internal: bool,
    /// Where the runs of a table write's frame leave their `system.queries` row id ([`count::WriteRow`]).
    write_row: Option<count::RowSlot>,
    /// Whether the frame recomputes a materialized view ([`Self::refreshing`]).
    refreshing: bool,
}

impl fmt::Debug for DataFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataFrame")
            .field("plan", &self.plan.to_string())
            .finish_non_exhaustive()
    }
}

impl DataFrame {
    /// A DataFrame of `plan`; its root gets a plan id of its own, so that
    /// [`Self::col`] names its columns.
    pub(crate) fn new(session: Session, plan: Arc<LogicalPlan>) -> Self {
        let plan = if plan.origin.plan_id.is_some() {
            plan
        } else {
            let mut origin = plan.origin;
            origin.plan_id = Some(session.next_plan_id());
            Arc::new(LogicalPlan::clone(&plan).with_origin(origin))
        };
        Self {
            session,
            plan,
            analysis: Arc::default(),
            invalid: None,
            trace: None,
            statement: None,
            statement_spans: false,
            keep: Vec::new(),
            internal: false,
            write_row: None,
            refreshing: false,
        }
    }

    /// This frame as a query the engine runs for itself: its rows are consumed by the engine
    /// (a cache fill, a checkpoint, a command's find query, a script's intermediate result),
    /// never delivered to a caller, so a resource group's result-row and result-byte caps
    /// (`perQueryResultRowsLimit`, `perQueryResultBytesLimit`) do not stop it. Every other limit
    /// holds. Frames derived from this one stay internal.
    pub(crate) fn internal(mut self) -> Self {
        self.internal = true;
        self
    }

    /// Whether [`Self::internal`] was called on this frame or the one it derives from.
    pub(crate) fn is_internal(&self) -> bool {
        self.internal
    }

    /// A frame over `plan`, which keeps its plan id, owning `keep`: the frame a registration's
    /// fill runs.
    pub(crate) fn over_plan(
        session: Session,
        plan: Arc<LogicalPlan>,
        keep: Vec<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        Self {
            keep,
            ..Self::new(session, plan)
        }
    }

    /// A DataFrame that fails with `error` at its first action; `plan`
    /// stands in for the plan it could not build.
    pub(crate) fn invalid(session: Session, plan: Arc<LogicalPlan>, error: KrishivError) -> Self {
        Self {
            invalid: Some(error),
            ..Self::new(session, plan)
        }
    }

    fn id(&self) -> Option<PlanId> {
        self.plan.origin.plan_id
    }

    /// A new DataFrame of `node` over this one's session.
    fn derive(&self, node: PlanNode) -> Self {
        let id = self.session.next_plan_id();
        let plan = LogicalPlan::new(node).with_origin(Origin::plan(id));
        Self {
            session: self.session.clone(),
            plan: Arc::new(plan),
            analysis: Arc::default(),
            invalid: self.invalid.clone(),
            trace: None,
            statement: self.statement_for_derived(),
            statement_spans: false,
            keep: self.keep.clone(),
            internal: self.internal,
            write_row: None,
            refreshing: self.refreshing,
        }
    }

    /// The column `name` of this DataFrame (PySpark's `df["a"]`): it
    /// resolves among this DataFrame's columns even where another relation
    /// has a column of the same name, as in a self-join.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// #     arrow_schema::Field::new("b", arrow_schema::DataType::Utf8, true),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.sql("SELECT a FROM t"))?;
    /// let left = df.clone().alias("l");
    /// let c = df.col("a");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn col(&self, name: &str) -> Column {
        Column::named(name, self.id())
    }

    /// `SELECT cols` (PySpark's `select`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").select([col("a"), col("b").alias("c")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn select(&self, cols: impl IntoIterator<Item = impl Into<Column>>) -> Self {
        self.select_lifting_generators(exprs(cols))
    }

    /// `SELECT` of SQL expression strings (PySpark's `selectExpr`): each
    /// string holds one expression with an optional alias
    /// (`expr [[AS] alias]`), so `*` and aliases work as they do in a
    /// `SELECT` list. The strings parse with this session's parser options.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").select_expr(["a", "b AS second"]).unwrap();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's parse errors (`PARSE_SYNTAX_ERROR`, ...); lowering errors
    /// for constructs the IR lacks.
    pub fn select_expr(
        &self,
        exprs: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self, KrishivError> {
        self.select_expr_substituting(exprs, true)
    }

    /// [`Self::select_expr`] for expression text the host generated (Connect's `show` builds
    /// field references from the data's own names): `${name}` in it is not substituted, so a
    /// field named `${x}` stays that field whatever the session's settings say.
    ///
    /// # Errors
    /// As [`Self::select_expr`].
    #[cfg(feature = "unstable-ir")]
    pub fn select_generated_expr(
        &self,
        exprs: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self, KrishivError> {
        self.select_expr_substituting(exprs, false)
    }

    pub(crate) fn select_expr_substituting(
        &self,
        exprs: impl IntoIterator<Item = impl AsRef<str>>,
        substitute: bool,
    ) -> Result<Self, KrishivError> {
        let options = self.session.parser_options();
        // One configuration snapshot for the whole list.
        let substitute_with = substitute.then(|| self.session.snapshot_substituter());
        let mut lowered = Vec::new();
        for text in exprs {
            let text = if let Some(with) = &substitute_with {
                std::borrow::Cow::Owned(with(text.as_ref())?)
            } else {
                std::borrow::Cow::Borrowed(text.as_ref())
            };
            lowered.push(
                krishiv_sql::parse_and_lower_named_expression(&text, &options, DF_SOURCE)
                    .map_err(|e| e.error)?,
            );
        }
        Ok(self.select_lifting_generators(lowered))
    }

    /// Rows where `condition` is true (PySpark's `filter`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, lit};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").filter(col("a").gt(lit(1)));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn filter(&self, condition: Column) -> Self {
        self.derive(PlanNode::Filter {
            input: Arc::clone(&self.plan),
            predicate: Arc::new(condition.expr),
        })
    }

    /// The same as [`Self::filter`] (PySpark's `where`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, lit};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").where_(col("a").is_not_null());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn where_(&self, condition: Column) -> Self {
        self.filter(condition)
    }

    /// Rows where the SQL expression `condition` is true (PySpark's
    /// `filter(str)` and `where(str)`). The string parses with this
    /// session's parser options.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").filter_expr("a IS NOT NULL").unwrap();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's parse errors (`PARSE_SYNTAX_ERROR`, ...); lowering errors
    /// for constructs the IR lacks.
    pub fn filter_expr(&self, condition: &str) -> Result<Self, KrishivError> {
        let predicate = krishiv_sql::parse_and_lower_named_expression(
            &self.session.substituted(condition)?,
            &self.session.parser_options(),
            DF_SOURCE,
        )
        .map_err(|e| e.error)?;
        Ok(self.derive(PlanNode::Filter {
            input: Arc::clone(&self.plan),
            predicate,
        }))
    }

    /// This DataFrame with the column `name` added, or replaced
    /// (PySpark's `withColumn`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_column("doubled", col("a") * 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn with_column(&self, name: &str, value: Column) -> Self {
        if let Some(generated) = self.with_column_generator(name, &Arc::new(value.expr.clone())) {
            return generated;
        }
        self.derive(PlanNode::WithColumns {
            input: Arc::clone(&self.plan),
            columns: vec![(name.to_owned(), Arc::new(value.expr))],
        })
    }

    /// Groups rows by `keys`, for [`GroupedData::agg`] (PySpark's
    /// `groupBy`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, sum};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").group_by([col("k")]).agg([sum(col("v")).alias("total")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn group_by(&self, keys: impl IntoIterator<Item = impl Into<Column>>) -> GroupedData {
        self.grouped(keys, Sets::GroupBy)
    }

    /// Groups rows by `keys` and by each prefix of them, down to the grand
    /// total, for [`GroupedData::agg`] (PySpark's `rollup`): a key a row is
    /// rolled up over reads `NULL`.
    ///
    /// ```
    /// # use krishiv_session::functions::{col, sum};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").rollup([col("a"), col("b")]).agg([sum(col("v"))]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn rollup(&self, keys: impl IntoIterator<Item = impl Into<Column>>) -> GroupedData {
        self.grouped(keys, Sets::Rollup)
    }

    /// Groups rows by every subset of `keys`, for [`GroupedData::agg`]
    /// (PySpark's `cube`): a key a row is rolled up over reads `NULL`.
    ///
    /// ```
    /// # use krishiv_session::functions::{col, sum};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").cube([col("a"), col("b")]).agg([sum(col("v"))]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn cube(&self, keys: impl IntoIterator<Item = impl Into<Column>>) -> GroupedData {
        self.grouped(keys, Sets::Cube)
    }

    /// Groups rows by each of `sets` (grouping expressions among `keys`),
    /// for [`GroupedData::agg`] (PySpark's `groupingSets`): the output has
    /// the columns of `keys`, `NULL` where a set does not group by them.
    ///
    /// ```
    /// # use krishiv_session::functions::{col, sum};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s
    ///     .table("t")
    ///     .grouping_sets([vec![col("a")], vec![col("b")], vec![]], [col("a"), col("b")])
    ///     .agg([sum(col("v"))]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn grouping_sets(
        &self,
        sets: impl IntoIterator<Item = impl IntoIterator<Item = Column>>,
        keys: impl IntoIterator<Item = impl Into<Column>>,
    ) -> GroupedData {
        let sets = sets
            .into_iter()
            .map(|set| set.into_iter().map(|c| c.expr).collect())
            .collect();
        self.grouped(keys, Sets::Explicit(sets))
    }

    fn grouped(
        &self,
        keys: impl IntoIterator<Item = impl Into<Column>>,
        sets: Sets,
    ) -> GroupedData {
        GroupedData {
            df: self.clone(),
            keys: keys.into_iter().map(|k| k.into().expr).collect(),
            sets,
            pivot: None,
        }
    }

    /// Aggregates over all rows (PySpark's `agg`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, max};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").agg([max(col("v"))]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn agg(&self, aggregates: impl IntoIterator<Item = Column>) -> Self {
        self.group_by(Vec::<Column>::new()).agg(aggregates)
    }

    /// Joins with `right` on `condition` (PySpark's `join(other, on, how)`
    /// with a column expression).
    ///
    /// ```
    /// # use krishiv_session::JoinType;
    /// # let s = krishiv_session::Session::new()?;
    /// let (l, r) = (s.table("l"), s.table("r"));
    /// let df = l.join(&r, l.col("id").eq(r.col("id")), JoinType::Inner);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn join(&self, right: &Self, condition: Column, how: JoinType) -> Self {
        self.join_with(
            right,
            how.kind(),
            JoinCondition::On(Arc::new(condition.expr)),
        )
    }

    /// Joins with `right` on equal values of the columns `using`, which
    /// appear once in the result (PySpark's `join(other, ["id"], how)`).
    ///
    /// ```
    /// # use krishiv_session::JoinType;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("l").join_using(&s.table("r"), ["id"], JoinType::LeftOuter);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn join_using<'a>(
        &self,
        right: &Self,
        using: impl IntoIterator<Item = &'a str>,
        how: JoinType,
    ) -> Self {
        let using = using.into_iter().map(str::to_owned).collect();
        self.join_with(right, how.kind(), JoinCondition::Using(using))
    }

    /// Every pair of rows (PySpark's `crossJoin`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("l").cross_join(&s.table("r"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn cross_join(&self, right: &Self) -> Self {
        self.join_with(right, JoinKind::Cross, JoinCondition::None)
    }

    fn join_with(&self, right: &Self, kind: JoinKind, condition: JoinCondition) -> Self {
        self.pair(
            right,
            PlanNode::Join {
                left: Arc::clone(&self.plan),
                right: Arc::clone(&right.plan),
                kind,
                condition,
            },
        )
    }

    /// A new DataFrame of `node` over this frame and `other` (as
    /// [`Self::join_with`]): either frame's deferred error fails the new
    /// frame's first action.
    fn pair(&self, other: &Self, node: PlanNode) -> Self {
        let mut out = self.derive(node);
        if out.invalid.is_none() {
            out.invalid.clone_from(&other.invalid);
        }
        // A handle both frames hold (a join of a frame with one derived from it) is kept once.
        for k in &other.keep {
            if !out.keep.iter().any(|have| Arc::ptr_eq(have, k)) {
                out.keep.push(Arc::clone(k));
            }
        }
        out
    }

    /// [`Self::intersect`], [`Self::intersect_all`],
    /// [`Self::subtract`] and [`Self::except_all`].
    fn set_op(&self, other: &Self, op: SetOperation, all: bool) -> Self {
        self.pair(
            other,
            PlanNode::SetOp {
                left: Arc::clone(&self.plan),
                right: Arc::clone(&other.plan),
                op,
                all,
            },
        )
    }

    /// Rows sorted by `keys`, ascending unless a key says
    /// [`Column::desc`] (PySpark's `orderBy`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").order_by([col("a").desc(), col("b")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn order_by(&self, keys: impl IntoIterator<Item = impl Into<Column>>) -> Self {
        self.derive(PlanNode::Sort {
            input: Arc::clone(&self.plan),
            order: keys.into_iter().map(|k| k.into().sort_order()).collect(),
            global: true,
        })
    }

    /// A sample of the rows (PySpark's `sample`). The engine has no sample plan node, so this
    /// frame fails its first action with `KRISHIV_UNSUPPORTED_FEATURE`; the Python layer builds
    /// sampling from `rand(seed)` (a filter on the draw) and does not call this.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").sample(false, 0.5, 3);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE`: there is no sample plan node.
    #[must_use]
    pub fn sample(&self, _with_replacement: bool, _fraction: f64, _seed: i64) -> Self {
        Self::invalid(
            self.session.clone(),
            Arc::clone(&self.plan),
            self.invalid.clone().unwrap_or_else(|| {
                KrishivUnsupportedFeature {
                    feature: "DataFrame.sample".to_owned(),
                }
                .into()
            }),
        )
    }

    /// The wide frame unpivoted to long rows (PySpark's `unpivot`):
    /// one row per value column per input row, with the identifier
    /// columns `ids`, the value's label in `variable` and the value in
    /// `value`. `values` holds `(label, column)` pairs: the label is the
    /// variable a value column unpivots under (Spark uses the column
    /// name, or the given alias). Value columns widen to a common type,
    /// as in `union`; NULL values are kept, as in Spark's DataFrame API
    /// (SQL's `UNPIVOT` drops them unless told otherwise). An empty
    /// `values` fails the first action with
    /// `KRISHIV_UNSUPPORTED_FEATURE`, as Spark leaves the plan
    /// unresolved.
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").unpivot(
    ///     [col("id")],
    ///     [("int".to_owned(), col("int")), ("double".to_owned(), col("double"))],
    ///     "var",
    ///     "val",
    /// );
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE`: with no value columns.
    #[must_use]
    pub fn unpivot(
        &self,
        ids: impl IntoIterator<Item = Column>,
        values: impl IntoIterator<Item = (String, Column)>,
        variable: &str,
        value: &str,
    ) -> Self {
        let ids: Vec<Column> = ids.into_iter().collect();
        let mut values = values.into_iter();
        let Some((label, column)) = values.next() else {
            return Self::invalid(
                self.session.clone(),
                Arc::clone(&self.plan),
                self.invalid.clone().unwrap_or_else(|| {
                    KrishivUnsupportedFeature {
                        feature: "UNPIVOT without value columns".to_owned(),
                    }
                    .into()
                }),
            );
        };
        // One union over every branch: the common type is computed once
        // and each branch is cast to it directly.
        let first = self.branch(&ids, label, column, variable, value);
        let rest: Vec<Self> = values
            .map(|(label, column)| self.branch(&ids, label, column, variable, value))
            .collect();
        if rest.is_empty() {
            return first;
        }
        let inputs = std::iter::once(&first)
            .chain(&rest)
            .map(|b| Arc::clone(&b.plan))
            .collect();
        self.derive(PlanNode::Union {
            inputs,
            by_name: false,
            allow_missing_columns: false,
        })
    }

    /// One unpivot branch: the identifiers, the `label` in `variable`
    /// and the `column` in `value`.
    fn branch(
        &self,
        ids: &[Column],
        label: String,
        column: Column,
        variable: &str,
        value: &str,
    ) -> Self {
        let mut exprs = ids.to_vec();
        exprs.push(crate::functions::lit(label).alias(variable));
        exprs.push(column.alias(value));
        self.select(exprs)
    }

    /// This DataFrame under the name `alias`, for qualified column names
    /// (PySpark's `alias`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").alias("x").select([col("x.a")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn alias(&self, alias: &str) -> Self {
        self.derive(PlanNode::SubqueryAlias {
            input: Arc::clone(&self.plan),
            alias: alias.to_owned(),
            columns: Vec::new(),
        })
    }

    /// The unresolved logical plan.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let plan = s.table("t").limit(1).plan();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[cfg(feature = "unstable-ir")]
    #[must_use]
    pub fn plan(&self) -> &Arc<LogicalPlan> {
        &self.plan
    }

    /// The analysis of this DataFrame's plan.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// #     arrow_schema::Field::new("b", arrow_schema::DataType::Utf8, true),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.sql("SELECT a FROM t"))?;
    /// let analyzed = futures::executor::block_on(df.analyzed())?;
    /// assert_eq!(analyzed.output[0].name, "a");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// The plan holds the inlined queries of the `SQL SECURITY DEFINER` views it reads, so it is
    /// shown as `EXPLAIN` shows one: only to a principal that may read, as invoker, what those
    /// views read (ADR 0048 A1 §3; P3-T062 review r3 X2).
    ///
    /// # Errors
    /// Spark's analysis errors; `KRISHIV_INSUFFICIENT_PERMISSIONS`, redacted, when a definer
    /// view's reads are not the principal's.
    #[cfg(feature = "unstable-ir")]
    pub async fn analyzed(&self) -> Result<Arc<AnalyzedPlan>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analyzed = Arc::clone(&df.analysis().await?.analyzed);
                df.session.authorize_shown_definer_reads(&analyzed).await?;
                Ok(analyzed)
            })
            .await
    }

    /// The analysis to run with: the cached one while the configuration, the
    /// temporary tables and the session's functions are unchanged, no cache
    /// invalidation ran since, no files are read (by path or through a file view) and it listed no
    /// table's files (`QueryCatalog::has_listed_files`), else a fresh one,
    /// which lists them again. A run ([`Self::action_analysis`]) also takes, once, an analysis
    /// that read files but has not run yet.
    pub(crate) async fn analysis(&self) -> Result<Arc<Analysis>, KrishivError> {
        self.analysis_with(false, false, None).await
    }

    /// [`Self::analysis`] whose read denials write no audit record (P3 PR-14d): the
    /// caller answers a denial with an analysis of its own, which is audited. A success is
    /// the frame's ordinary analysis and is kept as one.
    pub(crate) async fn trial_analysis(&self) -> Result<Arc<Analysis>, KrishivError> {
        self.analysis_with(true, false, None).await
    }

    /// [`Self::trial_analysis`], whose failure in a definer view comes with the whole error the
    /// reader is not shown, for the caller that writes the refusal's audit record.
    pub(crate) async fn trial_analysis_for_record(
        &self,
    ) -> Result<Arc<Analysis>, Box<(KrishivError, Option<KrishivError>)>> {
        let slot = WholeRefusal::default();
        let trial = self.analysis_with(true, false, Some(&slot)).await;
        trial.map_err(|shown| {
            let whole = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
            // Only the error the analysis failed with: one it went on after is another refusal's.
            let whole = whole.filter(|w| {
                w.clone().redacted().without_pending_site().to_string() == shown.to_string()
            });
            Box::new((shown, whole))
        })
    }

    /// `run`: the analysis is for a run of the query, which may take an unrun analysis that
    /// read files ([`Analysis::unrun`]). `whole`: where a trial leaves a definer view's failure.
    async fn analysis_with(
        &self,
        quiet_denials: bool,
        run: bool,
        whole: Option<&WholeRefusal>,
    ) -> Result<Arc<Analysis>, KrishivError> {
        let cached = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut env = self.session.query_env();
        // A fresh analysis is still the same statement: keep what
        // `system.queries` shows of it.
        if let Some(statement) = cached.as_ref().map(|a| &a.env).or(self.statement.as_ref()) {
            env.copy_text_from(statement);
            env.statement_class = statement.statement_class;
            env.command_rows = statement.command_rows;
            env.row = Arc::clone(&statement.row);
            // Its reads are this analysis' own (SN3 review finding 1); the write targets stay.
            env.used = Arc::new(statement.used.carrying_writes());
            env.sample_salt = statement.sample_salt;
        }
        if let Some(row) = &self.write_row {
            env.row = Arc::clone(row);
        }
        // A first analysis as another frame's statement: its errors carry
        // that statement's SQL span.
        let text = match (&cached, &self.statement) {
            (None, Some(statement)) if self.statement_spans => statement.redacted.clone(),
            _ => None,
        };
        if let Some(a) = cached
            && !a.env.catalog.has_bound_scans()
            && !a.env.catalog.has_listed_files()
            && a.is_current(&env)
            // Files are listed again by every run but the first (taken last, so only a reuse
            // spends it).
            && ((!a.analyzed.reads_files && !a.env.catalog.loaded_file_views())
                || (run && a.unrun.swap(false, Ordering::AcqRel)))
        {
            return Ok(a);
        }
        env.set_quiet_denials(quiet_denials, &self.session.state.policy);
        if let Some(slot) = whole {
            env.leave_refusal_in(slot);
        }
        // A fresh analysis of a SQL statement's frame (an action after `sql`) asks the policy
        // for that statement: its class and query id reach a provider's questions (ADR 0049).
        let context = match (
            env.statement_class,
            crate::access::StatementContext::current(),
        ) {
            (Some(class), None) => Some(crate::access::StatementContext::new(
                class,
                self.session.operation_id().map(crate::QueryId::as_str),
                Arc::clone(&env.row),
            )),
            _ => None,
        };
        match context {
            Some(context) => {
                Box::pin(context.scope(self.analyzed_in_for(env, text.as_deref(), run))).await
            }
            None => self.analyzed_in_for(env, text.as_deref(), run).await,
        }
    }

    /// [`Self::analysis`] for an action that runs the query: a re-analysis
    /// that fails (the catalog or the configuration changed since the frame
    /// analyzed) is a row of `system.queries`, with the statement's text and
    /// class. A first analysis that fails is left to the caller, as before:
    /// inside `sql` its refusal handler records it.
    pub(crate) async fn action_analysis(&self) -> Result<Arc<Analysis>, KrishivError> {
        let error = match self.analysis_with(false, true, None).await {
            Ok(a) => return Ok(a),
            Err(error) => error,
        };
        let cached = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(statement) = cached
            .map(|a| Arc::clone(&a.env))
            .or_else(|| self.statement.clone())
        {
            let id = self.session.record_refused(
                statement.text.as_deref(),
                statement.statement_class,
                &error,
            );
            // Shared with the statement's marker, so `sql` adds no second row.
            *statement.row.lock().unwrap_or_else(PoisonError::into_inner) = Some(id);
        }
        Err(error)
    }

    /// Analyzes the plan in `env` and keeps the result.
    pub(crate) async fn analyzed_in(&self, env: QueryEnv) -> Result<Arc<Analysis>, KrishivError> {
        self.analyzed_in_with_text(env, None).await
    }

    /// As [`Self::analyzed_in`], with `text` the redacted query the plan
    /// came from, so an analysis error carries its SQL span as context.
    pub(crate) async fn analyzed_in_with_text(
        &self,
        env: QueryEnv,
        text: Option<&krishiv_common::redact::RedactedSql>,
    ) -> Result<Arc<Analysis>, KrishivError> {
        self.analyzed_in_for(env, text, false).await
    }

    /// As [`Self::analyzed_in_with_text`]. With `run` the analysis is made for a run and is that
    /// run's alone: it is kept as already spent, so no other run, not even one that starts at
    /// once, takes its file listing.
    async fn analyzed_in_for(
        &self,
        env: QueryEnv,
        text: Option<&krishiv_common::redact::RedactedSql>,
        run: bool,
    ) -> Result<Arc<Analysis>, KrishivError> {
        if let Some(e) = &self.invalid {
            return Err(e.clone());
        }
        // A checkpoint the plan runs first is execution, not planning: the clock starts after it.
        let plan = self.plan_with_checkpoints().await?;
        let plan = self.plan_over_frozen_reads(&plan, &env)?;
        let began = std::time::Instant::now();
        let (analyzed, through_views, policy_version) =
            self.session.analyze_in_keyed(&plan, &env, text).await?;
        env.used.note_reads(&analyzed.securables);
        // Analysis-only paths (DESCRIBE QUERY, `schema`) never reach `open_files`: refuse a
        // time-travel clause they would otherwise describe as the current table.
        env.catalog.check_reference_options(analyzed.plan.root())?;
        let mut env = env;
        // A trial's analysis is kept as an ordinary one: later checks are audited and told to
        // the policy.
        env.set_quiet_denials(false, &self.session.state.policy);
        debug_assert!(env.asks_policy(&self.session.state.policy));
        if let Some(t) = text {
            env.set_text(t);
        }
        env.observers = Arc::new(self.observers_through(through_views));
        env.planning.analysis_done(began);
        let analysis = Arc::new(Analysis {
            env: Arc::new(env),
            analyzed: Arc::new(analyzed),
            policy_version,
            unrun: AtomicBool::new(!run),
            ran: Arc::default(),
        });
        *self.analysis.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&analysis));
        Ok(analysis)
    }

    /// This frame's own statement, for the text and class its first analysis lists in
    /// `system.queries` (a `spark.sql` relation a Spark Connect client sends back).
    #[cfg(feature = "unstable-ir")]
    pub(crate) fn with_first_statement(mut self, env: QueryEnv) -> Self {
        self.statement = Some(Arc::new(env));
        self
    }

    /// Lets the errors of this frame's first analysis show the spans of that statement's text.
    #[cfg(feature = "unstable-ir")]
    pub(crate) fn with_statement_spans(mut self) -> Self {
        self.statement_spans = true;
        self
    }

    /// Makes the statement `text` of class `class` the one this frame's executions show in
    /// `system.queries`, when its analysis has none yet (a frame a command made).
    pub(crate) fn with_statement(
        &self,
        text: &krishiv_common::redact::RedactedSql,
        class: &'static str,
        command_rows: bool,
    ) {
        let mut cached = self.analysis.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(a) = cached.as_ref()
            && a.env.text.is_none()
        {
            let mut env = QueryEnv::clone(&a.env);
            env.set_text(text);
            env.statement_class = Some(class);
            env.command_rows = command_rows;
            *cached = Some(Arc::new(Analysis {
                env: Arc::new(env),
                analyzed: Arc::clone(&a.analyzed),
                policy_version: a.policy_version,
                unrun: AtomicBool::new(a.unrun.load(Ordering::Acquire)),
                ran: Arc::clone(&a.ran),
            }));
        }
    }

    /// [`Self::with_statement`] for the result of a command that committed outside any query: the frame's
    /// executions also report the writes and the commit of `used`.
    pub(crate) fn with_commit(
        &self,
        text: &krishiv_common::redact::RedactedSql,
        class: &'static str,
        used: &crate::events::StatementUses,
    ) {
        let mut cached = self.analysis.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(a) = cached.as_ref() {
            let mut env = QueryEnv::clone(&a.env);
            env.set_text(text);
            env.statement_class = Some(class);
            env.used = Arc::new(used.carrying_writes());
            *cached = Some(Arc::new(Analysis {
                env: Arc::new(env),
                analyzed: Arc::clone(&a.analyzed),
                policy_version: a.policy_version,
                unrun: AtomicBool::new(a.unrun.load(Ordering::Acquire)),
                ran: Arc::clone(&a.ran),
            }));
        }
    }

    /// The result's schema: names, Arrow types and nullability.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// #     arrow_schema::Field::new("b", arrow_schema::DataType::Utf8, true),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.sql("SELECT a, b FROM t"))?;
    /// let schema = futures::executor::block_on(df.schema())?;
    /// assert_eq!(schema.fields().len(), 2);
    /// assert!(!schema.field(0).is_nullable());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors.
    pub async fn schema(&self) -> Result<SchemaRef, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.schema_here().await })
            .await
    }

    async fn schema_here(&self) -> Result<SchemaRef, KrishivError> {
        Ok(client_schema_of(&self.analysis().await?.analyzed))
    }

    /// The result's schema from the analysis this frame already holds, without revalidating it:
    /// no fresh analysis even when the plan reads files (which [`Self::schema`] analyzes again
    /// every call), so a catalog, configuration or file change since that analysis is not seen.
    /// Only for a caller that analyzed the frame a moment ago in the same request, as Arrow
    /// Flight SQL does right after [`crate::Session::sql_query_with`] (MODES-4 F1). A frame that
    /// holds no analysis yet gets [`Self::schema`]. Not covered by semver.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// use krishiv_session::{QueryOptions, SqlQuery};
    /// let q = futures::executor::block_on(s.sql_query_with("SELECT 1 AS a", QueryOptions::default()))?;
    /// let SqlQuery::Query(df) = q else { unreachable!() };
    /// let schema = futures::executor::block_on(df.held_schema())?;
    /// assert_eq!(schema.field(0).name(), "a");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::schema`], when the frame holds no analysis.
    #[cfg(feature = "unstable-ir")]
    pub async fn held_schema(&self) -> Result<SchemaRef, KrishivError> {
        let held = self
            .analysis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        match held {
            Some(a) => Ok(client_schema_of(&a.analyzed)),
            None => self.schema().await,
        }
    }

    /// Runs the query; its result rows, in batches. Dropping the stream
    /// cancels the query.
    ///
    /// ```
    /// use futures::StreamExt;
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// let mut stream = futures::executor::block_on(s.table("t").execute_stream())?;
    /// let first = futures::executor::block_on(stream.next()).unwrap()?;
    /// assert_eq!(first.num_rows(), 3);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors; execution errors arrive on the
    /// stream.
    pub async fn execute_stream(&self) -> Result<RecordBatchStream, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.execute_stream_here(true).await })
            .await
    }

    /// The result batches on the engine's own carriers, before the session edge converts them (a calendar
    /// interval as its struct of microseconds, which holds values `Interval(MonthDayNano)` cannot): for
    /// harnesses that render rows as Spark's SQL tests do, without Arrow. Not covered by semver.
    ///
    /// # Errors
    /// As [`Self::collect`].
    #[cfg(feature = "unstable-ir")]
    pub async fn collect_engine(&self) -> Result<Vec<RecordBatch>, KrishivError> {
        let df = self.clone();
        let mut stream = self
            .session
            .on_executor(async move { df.execute_stream_here(false).await })
            .await?;
        let mut out = Vec::new();
        while let Some(batch) = stream.next().await {
            out.push(batch?);
        }
        Ok(out)
    }

    /// The analyzed plan with cached subplans replaced by scans of their
    /// snapshots (the plan that is planned and run), or `None` when no
    /// subplan is cached, and the snapshots it reads, held by the action.
    pub(crate) fn cache_substituted(
        &self,
        a: &Arc<Analysis>,
    ) -> Result<(Option<AnalyzedPlan>, SnapshotLease), KrishivError> {
        // A cached subplan may hold other versions of its tables than the pinned ones.
        if crate::cache::reads_pinned() {
            return self.pin_substituted(a, &a.analyzed, None);
        }
        let sub = self.session.state.cache.substitute(&a.analyzed);
        self.pin_substituted(a, &a.analyzed, sub)
    }

    /// [`cache_substituted`](Self::cache_substituted) as `EXPLAIN` shows it, the registered
    /// caches without data included. The plan is not for execution.
    pub(crate) fn cache_shown(
        &self,
        a: &Arc<Analysis>,
    ) -> Result<(Option<AnalyzedPlan>, SnapshotLease), KrishivError> {
        let stats = krishiv_exec::planner::ProviderStatistics(
            Arc::clone(&a.env.catalog) as Arc<dyn krishiv_exec::planner::TableProviderResolver>
        );
        let sub = self
            .session
            .state
            .cache
            .substitute_shown(&a.analyzed, &stats);
        self.pin_substituted(a, &a.analyzed, sub)
    }

    /// [`cache_substituted`](Self::cache_substituted) of the nodes below the root of `analyzed`,
    /// a subplan of `a`'s: what a cached plan itself reads from the cache.
    pub(crate) fn cache_substituted_below(
        &self,
        a: &Analysis,
        analyzed: &AnalyzedPlan,
    ) -> Result<(Option<AnalyzedPlan>, SnapshotLease), KrishivError> {
        let sub = self.session.state.cache.substitute_below(analyzed);
        self.pin_substituted(a, analyzed, sub)
    }

    fn pin_substituted(
        &self,
        a: &Analysis,
        analyzed: &AnalyzedPlan,
        sub: Option<Substituted>,
    ) -> Result<(Option<AnalyzedPlan>, SnapshotLease), KrishivError> {
        let cache = &self.session.state.cache;
        let Some(sub) = sub else {
            return Ok((None, SnapshotLease::default()));
        };
        // The query keeps its snapshots: clearing the cache before it is
        // planned must not fail it, nor free memory it still reads.
        let mut lease = SnapshotLease::pin(&a.env.catalog, cache, sub.tables);
        lease.scans = sub.scans;
        let plan = AnalyzedPlan {
            plan: krishiv_plan::Plan::try_new(sub.plan)?,
            ..analyzed.clone()
        };
        Ok((Some(plan), lease))
    }

    /// The physical plan with every cached (sub)plan substituted, and what
    /// to fill into the cache when the stream completes: the key and the
    /// snapshot shape when the whole plan is registered but holds no data
    /// yet, else nothing. A registered proper subtree without data is run
    /// first, as a query of its own, so the plan reads its snapshot.
    ///
    /// `reads` says the rows go to a reader, not into a write ([`Session::physical_read`]).
    pub(crate) async fn physical_cached(
        &self,
        a: &Arc<Analysis>,
        reads: bool,
    ) -> Result<(crate::session::Planned, CacheFill), KrishivError> {
        if !self.refreshing {
            self.session.register_pending_caches().await;
            self.session.fill_registered_subtrees(&a.analyzed).await;
        }
        let key = crate::cache::key_of(a.analyzed.plan.root(), &a.analyzed);
        let hit = self.session.state.cache.lookup(&key).is_some();
        let mut lease = SnapshotLease::default();
        let substituted = (!self.refreshing).then(|| self.cache_substituted(a));
        let planned = match substituted {
            None => self.session.physical_refresh(&a.analyzed, &a.env).await,
            Some(Ok((owned, held))) => {
                lease = held;
                let analyzed = owned.as_ref().unwrap_or(&a.analyzed);
                let planned = if reads {
                    self.session.physical_read(analyzed, &a.env).await
                } else {
                    self.session.physical(analyzed, &a.env).await
                };
                // Planning a substituted plan records its shape; the query's shape is the one
                // as analyzed, so a cached and an uncached run fall in one group.
                if owned.is_some() && !a.env.command_rows {
                    a.env
                        .planning
                        .set_shape(krishiv_plan::plan_shape_hash(&a.analyzed.plan));
                }
                planned
            }
            Some(Err(error)) => Err(error),
        };
        let physical = match planned {
            Ok((_, physical)) => physical,
            Err(error) => {
                // The query analyzed but never ran: an action's planning failure is a row of
                // `system.queries` too (no execution began, so it has no other row).
                let id = self.session.record_refused(
                    a.env.text.as_deref(),
                    a.env.statement_class,
                    &error,
                );
                *a.env.row.lock().unwrap_or_else(PoisonError::into_inner) = Some(id);
                return Err(error);
            }
        };
        // A second run of the analysis plans into the same warnings: the first ones stay.
        let _ = a.ran.set(physical.warnings().to_vec());
        let claim = if hit || self.refreshing || crate::cache::reads_pinned() {
            None
        } else {
            self.session.state.cache.claim_fill(&key)
        };
        let kind = match claim {
            None => FillKind::No,
            Some(claim) => {
                let fields: Vec<_> = a
                    .analyzed
                    .output
                    .iter()
                    .map(|c| c.data_type.to_arrow_field(c.name.clone(), c.nullable))
                    .collect();
                let disk = self
                    .session
                    .state
                    .cache
                    .level_of(&key)
                    .is_some_and(|l| l.use_disk);
                FillKind::Fill {
                    disk,
                    key,
                    fallback: Arc::new(Schema::new(fields)),
                    reads_files: a.analyzed.reads_files,
                    generation: a.env.cache_generation,
                    cap: a.env.cache_cap,
                    claim,
                    // Planned above: what its scans read.
                    reads: a.env.used.identities().into(),
                    tables: {
                        let cased = a.env.analysis.conf.case_sensitive;
                        let mut tables = crate::cache::read_tables(a.analyzed.plan.root(), cased);
                        tables.extend(crate::cache::unresolved_tables(&self.plan, cased));
                        tables.sort();
                        tables.dedup();
                        tables
                    },
                }
            }
        };
        Ok((physical, CacheFill { kind, lease }))
    }

    /// Runs the query and returns its rows. Dropping the future cancels
    /// the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![3, 1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// let rows = futures::executor::block_on(s.table("t").order_by(["a"]).limit(2).collect())?;
    /// assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis, planning and execution errors.
    pub async fn collect(&self) -> Result<Vec<RecordBatch>, KrishivError> {
        let mut stream = self.execute_stream().await?;
        let mut out = Vec::new();
        while let Some(batch) = stream.next().await {
            out.push(batch?);
        }
        Ok(out)
    }

    /// Caches this frame's rows (PySpark's `cache`, at
    /// `spark.sql.defaultCacheStorageLevel`, `MEMORY_AND_DISK` unless set): the plan is registered at once
    /// ([`Self::is_cached`] is true from this call on), and the first action
    /// of any frame that uses it materializes it into the session's relation
    /// cache; later actions read the snapshot instead of recomputing it.
    /// Materialization is lazy and all-or-nothing; when the snapshot would
    /// exceed `krishiv.cache.maxBytes` the query runs uncached.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = s.table("t").cache();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn cache(&self) -> Self {
        self.persist(StorageLevel::default_of(
            &self.session.state.conf.snapshot(),
        ))
    }

    /// Caches this frame's rows at `level` (PySpark's `persist`; where each
    /// level keeps them: [`StorageLevel`]). Persisting a plan
    /// that is already cached keeps the first level (Spark logs a warning),
    /// and [`StorageLevel::NONE`] does nothing.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = s.table("t").persist(krishiv_session::StorageLevel::DISK_ONLY);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn persist(&self, level: StorageLevel) -> Self {
        self.persist_as(level, None)
    }

    /// [`persist`](Self::persist) under the name `CACHE TABLE` or `catalog.cacheTable` was given.
    pub(crate) fn persist_as(&self, level: StorageLevel, label: Option<&str>) -> Self {
        if self.invalid.is_none() {
            let case_sensitive = self.session.query_env().analysis.conf.case_sensitive;
            self.session.state.cache.request(
                Arc::clone(&self.plan),
                self.keep.clone(),
                level,
                case_sensitive,
                label.map(Arc::from),
            );
        }
        self.clone()
    }

    /// Drops this frame's cached snapshot and its registration, if any
    /// (PySpark's `unpersist`), returning the pool memory to baseline.
    /// Frames derived from this one are unaffected: they read the cache only
    /// while an entry matches. Unpersisting an uncached frame does nothing.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.table("t").cache().unpersist())?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors.
    pub async fn unpersist(&self) -> Result<Self, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                df.session.register_pending_caches().await;
                let a = df.analysis().await?;
                df.session
                    .state
                    .cache
                    .remove(&crate::cache::key_of(a.analyzed.plan.root(), &a.analyzed));
                Ok(df)
            })
            .await
    }

    /// Whether this frame's plan is cached: registered by `cache()` or
    /// `persist()` (whether or not it holds data yet), under this principal
    /// and policy version.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// assert!(!futures::executor::block_on(s.table("t").is_cached())?);
    /// assert!(futures::executor::block_on(s.table("t").cache().is_cached())?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors.
    pub async fn is_cached(&self) -> Result<bool, KrishivError> {
        Ok(self.storage_level().await? != StorageLevel::NONE)
    }

    /// The level this frame's plan is cached at (PySpark's `storageLevel`):
    /// the level of the first `persist`, or [`StorageLevel::NONE`] when it is
    /// not cached.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let level = futures::executor::block_on(s.table("t").persist(krishiv_session::StorageLevel::DISK_ONLY).storage_level())?;
    /// assert_eq!(level, krishiv_session::StorageLevel::DISK_ONLY);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors.
    pub async fn storage_level(&self) -> Result<StorageLevel, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                df.session.register_pending_caches().await;
                let a = df.analysis().await?;
                Ok(df
                    .session
                    .state
                    .cache
                    .level_of(&crate::cache::key_of(a.analyzed.plan.root(), &a.analyzed))
                    .unwrap_or(StorageLevel::NONE))
            })
            .await
    }

    /// The warnings analysing and planning the query raise: hints Spark
    /// ignores (an unknown hint, a hint naming no relation, a join hint
    /// the join cannot follow), analysis first. Planning logs them too,
    /// at `WARN` (target `krishiv::session`), as Spark logs them.
    /// After a run these are the run's own, without planning the query
    /// again, unless the configuration or the catalog changed since.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.sql("SELECT /*+ NOPE */ a FROM t"))?;
    /// let warnings = futures::executor::block_on(df.warnings())?;
    /// assert!(warnings[0].starts_with("Unrecognized hint: NOPE"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors.
    pub async fn warnings(&self) -> Result<Vec<String>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let last = df
                    .analysis
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                if let Some(a) = last
                    && let Some(planned) = a.ran.get()
                    && a.is_current(&df.session.query_env())
                {
                    return Ok(a.analyzed.warnings.iter().chain(planned).cloned().collect());
                }
                let a = df.analysis().await?;
                let (_, physical) = df
                    .session
                    .physical_counted(&a.analyzed, &a.env, true)
                    .await?;
                let mut all = a.analyzed.warnings.clone();
                all.extend(physical.warnings().iter().cloned());
                Ok(all)
            })
            .await
    }

    /// The tables the query reads, in first-use order, as written
    /// (dotted, e.g. `tpch.lineitem`). Reads by path contribute no names.
    /// Pure and sync: walks the unresolved plan, subqueries included.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # for v in ["t", "u"] {
    /// #     futures::executor::block_on(s.sql(&format!("CREATE TEMPORARY VIEW {v} AS SELECT 1 AS a")))?;
    /// # }
    /// let df = futures::executor::block_on(s.sql("SELECT t.a FROM t JOIN u ON t.a = u.a"))?;
    /// assert_eq!(df.input_tables(), vec!["t".to_owned(), "u".to_owned()]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn input_tables(&self) -> Vec<String> {
        use std::collections::HashSet;

        use krishiv_plan::ExprNode;

        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let mut visited: HashSet<*const ()> = HashSet::new();
        let mut plans = vec![Arc::clone(&self.plan)];
        while let Some(plan) = plans.pop() {
            let key = Arc::as_ptr(&plan).cast::<()>();
            if !visited.insert(key) {
                continue;
            }
            if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node {
                let dotted = name.join(".");
                if seen.insert(dotted.clone()) {
                    out.push(dotted);
                }
            }
            // Children visit left-to-right: the stack pops the last push
            // first, so collected children go on reversed.
            let mut kids = Vec::new();
            plan.for_each_child(&mut |c| kids.push(Arc::clone(c)));
            kids.reverse();
            plans.extend(kids);
            let mut exprs = Vec::new();
            plan.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
            exprs.reverse();
            let mut estack = exprs;
            while let Some(expr) = estack.pop() {
                if let ExprNode::Subquery { plan, .. } = &expr.node {
                    plans.push(Arc::clone(plan));
                }
                expr.for_each_child(&mut |c| estack.push(Arc::clone(c)));
            }
        }
        out
    }

    /// The query's plans as text (PySpark's `explain(mode)`).
    ///
    /// ```
    /// use krishiv_session::ExplainMode;
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let text = futures::executor::block_on(s.table("t").limit(1).explain(ExplainMode::Extended))?;
    /// assert!(text.starts_with("== Parsed Logical Plan =="));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors.
    pub async fn explain(&self, mode: ExplainMode) -> Result<String, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.explain_text(mode, false).await })
            .await
    }

    /// Writes this DataFrame's rows to files (PySpark's `df.write`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let out = dir.path().join("out");
    /// # let out = out.to_str().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// futures::executor::block_on(s.table("t").write().mode("overwrite").parquet(out))?;
    /// assert_eq!(futures::executor::block_on(s.read().parquet([out]).count())?, 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn write(&self) -> DataFrameWriter {
        DataFrameWriter {
            df: self.clone(),
            format: "parquet".to_owned(),
            mode: "error".to_owned(),
            options: BTreeMap::new(),
            table_options: BTreeMap::new(),
            partition_by: Vec::new(),
            bucket_by: None,
            sort_by: None,
            bucket_table: false,
            skip_duplicate_check: false,
            format_set: false,
            replace_under: None,
            overwrite_dynamic: None,
            bad_records: None,
            table: None,
        }
    }

    /// Writes this DataFrame's rows to the table `table` (PySpark's
    /// `df.writeTo`): a [`DataFrameWriterV2`] collecting the request; the
    /// table's schema is this DataFrame's.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").using("parquet");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn write_to_table(&self, table: &str) -> DataFrameWriterV2 {
        DataFrameWriterV2 {
            df: self.clone(),
            table: table.to_owned(),
            provider: None,
            options: BTreeMap::new(),
            properties: BTreeMap::new(),
            partitioned_by: Vec::new(),
            cluster_by: Vec::new(),
        }
    }

    /// Runs a collected `writeTo` request in one call (the Python facade):
    /// the builder state plus the terminal `mode` (`create`, `replace`,
    /// `createOrReplace`, `append`, `overwrite`, `overwritePartitions`) and
    /// the overwrite `condition`, if given. The mapping from the facade's
    /// collected writer state to [`DataFrameWriterV2`] lives here, in
    /// `krishiv-session`, not in the facade.
    ///
    /// # Errors
    /// As the terminal action reports.
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call site carrying the whole collected writer state"
    )]
    pub async fn write_to_table_with(
        &self,
        table: &str,
        provider: Option<String>,
        options: Vec<(String, String)>,
        properties: Vec<(String, String)>,
        partitioned_by: Vec<String>,
        cluster_by: Vec<String>,
        mode: &str,
        condition: Option<String>,
    ) -> Result<(), KrishivError> {
        let mut writer = self.write_to_table(table);
        if let Some(provider) = provider.as_deref() {
            writer = writer.using(provider);
        }
        for (key, value) in &options {
            writer = writer.option(key, value);
        }
        for (key, value) in &properties {
            writer = writer.table_property(key, value);
        }
        if !partitioned_by.is_empty() {
            writer = writer.partitioned_by(partitioned_by.iter().map(String::as_str));
        }
        if !cluster_by.is_empty() {
            writer = writer.cluster_by(cluster_by.iter().map(String::as_str));
        }
        match mode {
            "create" => writer.create().await,
            "replace" => writer.replace().await,
            "createOrReplace" => writer.create_or_replace().await,
            "append" => writer.append().await,
            "overwrite" => writer.overwrite(condition.as_deref().unwrap_or("")).await,
            "overwritePartitions" => writer.overwrite_partitions().await,
            _ => Err(crate::session::internal(format!(
                "unknown writer v2 mode {mode}"
            ))),
        }
    }

    /// Writes this DataFrame's rows to the directory `path` in `format`
    /// with `mode` (PySpark's `DataFrameWriter.save` collected as one
    /// call): `options` pairs and the `partition_by` columns. The engine
    /// futures run is the same as [`DataFrameWriter::save`].
    ///
    /// # Errors
    /// As [`DataFrameWriter::save`].
    pub async fn write_to(
        &self,
        format: &str,
        mode: &str,
        path: &str,
        options: Vec<(String, String)>,
        partition_by: Vec<String>,
    ) -> Result<(), KrishivError> {
        self.write_to_with(format, mode, path, options, partition_by, None, None)
            .await
    }

    /// [`Self::write_to`] with the `bucket_by` (count and columns) and
    /// `sort_by` state of the writer, which `save` refuses as Spark does.
    ///
    /// # Errors
    /// As [`DataFrameWriter::save`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call carrying the whole writer state"
    )]
    pub async fn write_to_with(
        &self,
        format: &str,
        mode: &str,
        path: &str,
        options: Vec<(String, String)>,
        partition_by: Vec<String>,
        bucket_by: Option<(i32, Vec<String>)>,
        sort_by: Option<Vec<String>>,
    ) -> Result<(), KrishivError> {
        let mut writer = self.write().format(format).mode(mode);
        for (key, value) in &options {
            writer = writer.option(key, value);
        }
        if !partition_by.is_empty() {
            writer = writer.partition_by(partition_by.iter().map(String::as_str));
        }
        if let Some((buckets, cols)) = bucket_by {
            writer = writer.bucket_by(buckets, cols);
        }
        if let Some(cols) = sort_by {
            writer = writer.sort_by(cols);
        }
        writer.save(path).await
    }

    /// Writes this DataFrame's rows to the table `table` (PySpark's
    /// `DataFrameWriter.saveAsTable`, or `insertInto` when `insert_into` is
    /// set, collected as one call): `format`, `mode`, `options` pairs and the
    /// `partition_by`, `bucket_by` (count and columns) and `sort_by` state.
    ///
    /// # Errors
    /// As [`DataFrameWriter::save_as_table`] or [`DataFrameWriter::insert_into`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one bridge call carrying the whole writer state"
    )]
    pub async fn write_table_with(
        &self,
        insert_into: bool,
        table: &str,
        format: Option<&str>,
        mode: &str,
        options: Vec<(String, String)>,
        partition_by: Vec<String>,
        bucket_by: Option<(i32, Vec<String>)>,
        sort_by: Option<Vec<String>>,
    ) -> Result<(), KrishivError> {
        let mut writer = self.write().mode(mode);
        if let Some(format) = format {
            writer = writer.format(format);
        }
        for (key, value) in &options {
            writer = writer.option(key, value);
        }
        if !partition_by.is_empty() {
            writer = writer.partition_by(partition_by.iter().map(String::as_str));
        }
        if let Some((buckets, cols)) = bucket_by {
            writer = writer.bucket_by(buckets, cols);
        }
        if let Some(cols) = sort_by {
            writer = writer.sort_by(cols);
        }
        if insert_into {
            Box::pin(writer.insert_into(table)).await
        } else {
            writer.save_as_table(table).await
        }
    }
}

/// Which groups of its keys a [`GroupedData`] aggregates.
#[derive(Debug, Clone)]
enum Sets {
    /// All the keys together.
    GroupBy,
    /// Each prefix of the keys.
    Rollup,
    /// Each subset of the keys.
    Cube,
    /// These sets.
    Explicit(Vec<Vec<Expr>>),
}

/// Rows grouped by keys ([`DataFrame::group_by`], [`DataFrame::rollup`],
/// [`DataFrame::cube`], [`DataFrame::grouping_sets`]).
#[derive(Debug, Clone)]
pub struct GroupedData {
    df: DataFrame,
    keys: Vec<Expr>,
    sets: Sets,
    /// Set by [`GroupedData::pivot`].
    pivot: Option<pivot::Pivoting>,
}

impl GroupedData {
    /// One row per group: the keys, then `aggregates` (PySpark's
    /// `groupBy(...).agg(...)`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, count_star};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").group_by(["k"]).agg([count_star().alias("n")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn agg(&self, aggregates: impl IntoIterator<Item = Column>) -> DataFrame {
        use krishiv_plan::ExprNode;
        if let Some(p) = &self.pivot {
            return self.pivot_agg(p, aggregates.into_iter().collect());
        }
        // The output keeps `expr AS name`; the grouping expressions are the bare
        // `expr`, as `GROUP BY expr` in SQL: an alias is not an input column.
        let mut output: Vec<Arc<Expr>> = self.keys.iter().cloned().map(Arc::new).collect();
        let bare = |k: &Expr| match &k.node {
            ExprNode::Alias { expr, .. } => Arc::clone(expr),
            _ => Arc::new(k.clone()),
        };
        let keys: Vec<Arc<Expr>> = self.keys.iter().map(bare).collect();
        output.extend(aggregates.into_iter().map(|c| Arc::new(c.expr)));
        let grouping = match &self.sets {
            Sets::GroupBy => Grouping::GroupBy(keys),
            Sets::Rollup => Grouping::Rollup(keys),
            Sets::Cube => Grouping::Cube(keys),
            Sets::Explicit(sets) => Grouping::GroupingSets {
                exprs: keys,
                sets: sets
                    .iter()
                    .map(|set| set.iter().map(bare).collect())
                    .collect(),
            },
        };
        self.df.derive(PlanNode::Aggregate {
            input: Arc::clone(&self.df.plan),
            grouping,
            aggregates: output,
            unsorted_map_keys_from: None,
        })
    }
}

/// The expressions of `cols`.
fn exprs(cols: impl IntoIterator<Item = impl Into<Column>>) -> Vec<Arc<Expr>> {
    cols.into_iter().map(|c| Arc::new(c.into().expr)).collect()
}

mod reader;
pub use reader::DataFrameReader;
pub(crate) use reader::parse_schema_ddl;
mod writer;
pub use writer::{DataFrameWriter, DataFrameWriterV2};
