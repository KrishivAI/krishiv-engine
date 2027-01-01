// SPDX-License-Identifier: Apache-2.0
//! Metadata analysis (ADR 0046 §3b, P3 PR-14c): the analysis of a frame whose plan is never run, for
//! Connect `AnalyzePlan` (schema, tree string, `is_local`, semantic hash, same semantics). Its catalog
//! table and view reads ask `Browse` instead of `Select` (`AnalysisMode::Metadata`), so a viewer sees
//! the stored schema of what it may not read. Reads by path keep `Select`: a path has no stored schema,
//! and inference reads file contents (CSV `header=true` names are the file's first line).
//!
//! No reuse across privileges: a metadata analysis is never kept in the frame (`DataFrame::analysis`,
//! which every action reads, holds only `Select`-checked analyses), and its context fingerprint carries
//! the mode, so the session's prefix cache never serves its resolution to a run (nor the reverse).
//! Bind asks the policy on every analysis either way. A lazy checkpoint the frame holds is taken as
//! for any analysis: that runs its query through the ordinary, `Select`-checked path.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AnalysisMode, AnalyzedPlan};
use krishiv_plan::{Expr, ExprNode, PlanNode};
use krishiv_types::Metadata;
use krishiv_types::arrow::SPARK_METADATA_KEY;

use super::{Analysis, DataFrame, ExplainMode};

/// [`super::client_schema_of`] with each column's Spark metadata (a table column's comment,
/// `withMetadata`, `alias(metadata=)`) as JSON under [`SPARK_METADATA_KEY`]. Only for callers
/// that show a schema: a batch's schema never carries it.
fn schema_with_metadata_of(analyzed: &AnalyzedPlan) -> SchemaRef {
    let schema = super::client_schema_of(analyzed);
    if analyzed.output_metadata.iter().all(Metadata::is_empty) {
        return schema;
    }
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .zip(&analyzed.output_metadata)
        .map(|(field, metadata)| {
            if metadata.is_empty() {
                return Arc::clone(field);
            }
            let mut entries = field.metadata().clone();
            entries.insert(SPARK_METADATA_KEY.to_owned(), metadata.json());
            Arc::new(field.as_ref().clone().with_metadata(entries))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

impl DataFrame {
    /// The frame with column `name`'s metadata replaced by `metadata` (PySpark's
    /// `withMetadata`). The column keeps its values and type; the metadata it had, a comment
    /// included, is gone.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let metadata = krishiv_types::parse_metadata(r#"{"unit":"m"}"#)?;
    /// let df = s.table("t").with_metadata("a", metadata);
    /// let schema = futures::executor::block_on(df.schema_with_metadata())?;
    /// let json = &schema.field(0).metadata()[krishiv_types::arrow::SPARK_METADATA_KEY];
    /// assert_eq!(json, r#"{"unit":"m"}"#);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn with_metadata(&self, name: &str, metadata: Metadata) -> Self {
        let value = ExprNode::WithMetadata {
            expr: Arc::new(crate::functions::col(name).expr),
            metadata,
        };
        self.derive(PlanNode::WithColumns {
            input: Arc::clone(&self.plan),
            columns: vec![(name.to_owned(), Arc::new(Expr::new(value)))],
        })
    }

    /// The result's schema, as [`Self::schema`], where a column with Spark metadata carries it as
    /// JSON under the Arrow field-metadata key [`SPARK_METADATA_KEY`]. The batches of
    /// [`Self::collect`] have [`Self::schema`]'s fields, without it.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let schema = futures::executor::block_on(s.table("t").schema_with_metadata())?;
    /// assert!(schema.field(0).metadata().is_empty());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors.
    pub async fn schema_with_metadata(&self) -> Result<SchemaRef, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { Ok(schema_with_metadata_of(&df.analysis().await?.analyzed)) })
            .await
    }

    /// The result's schema, as [`Self::schema_with_metadata`], for a caller that only shows it: every catalog table
    /// and view the plan reads needs `Browse` (metadata), not `Select` (ADR 0046 §3b); a read by path
    /// still needs `Select` (its schema is inferred from file contents). The analysis is
    /// not kept, so a later action analyzes again and asks `Select`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let schema = futures::executor::block_on(s.table("t").schema_for_metadata())?;
    /// assert_eq!(schema.field(0).name(), "a");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Spark's analysis errors; `KRISHIV_INSUFFICIENT_PERMISSIONS` without `Browse` on a read.
    pub async fn schema_for_metadata(&self) -> Result<SchemaRef, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analyzed = df.metadata_analysis_here().await?;
                Ok(schema_with_metadata_of(&analyzed))
            })
            .await
    }

    /// The query's plans as text, as [`Self::explain`], for a caller that only shows them (Connect
    /// `AnalyzePlan.explain`; ADR 0046 §3b). A principal whose reads pass the ordinary `Select`
    /// check gets [`Self::explain`]'s text. One that holds only `Browse` on the catalog tables gets
    /// the plan chosen with no table statistics, no distinct-value samples and no result-cache note,
    /// ending in a `== Note ==` section that says so. Reads by path and permanent views still
    /// need `Select` (their contents or text are shown), and so does [`ExplainMode::Cost`]; a
    /// SQL function's body is shown, as Spark's `DESCRIBE FUNCTION EXTENDED` shows it.
    ///
    /// ```
    /// use krishiv_session::ExplainMode;
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
    /// #     arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false),
    /// # ]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = s.table("t").limit(1);
    /// let text = futures::executor::block_on(df.explain_for_metadata(ExplainMode::Simple))?;
    /// assert_eq!(text, futures::executor::block_on(df.explain(ExplainMode::Simple))?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors; `KRISHIV_INSUFFICIENT_PERMISSIONS` without `Browse` on a
    /// table, or without `Select` on what the withheld plan still needs it for.
    pub async fn explain_for_metadata(&self, mode: ExplainMode) -> Result<String, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.explain_for_metadata_text(mode, false).await })
            .await
    }

    /// The analysis of this DataFrame's plan, as [`Self::analyzed`], for a caller that never runs it
    /// (see [`Self::schema_for_metadata`]): reads need `Browse`, and the result is not kept. A plan
    /// holding a definer view's inlined query is shown only as [`Self::analyzed`] shows it (review
    /// r3 X2); a caller that only validates the plan asks [`Self::schema_for_metadata`].
    ///
    /// # Errors
    /// As [`Self::schema_for_metadata`]; `KRISHIV_INSUFFICIENT_PERMISSIONS`, redacted, as
    /// [`Self::analyzed`].
    #[cfg(feature = "unstable-ir")]
    pub async fn analyzed_for_metadata(&self) -> Result<Arc<AnalyzedPlan>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analyzed = df.metadata_analysis_here().await?;
                df.session.authorize_shown_definer_reads(&analyzed).await?;
                Ok(analyzed)
            })
            .await
    }

    /// A fresh metadata analysis, never stored in the frame.
    async fn metadata_analysis_here(&self) -> Result<Arc<AnalyzedPlan>, KrishivError> {
        Ok(Arc::clone(&self.metadata_analysis().await?.analyzed))
    }

    /// A fresh metadata analysis with the environment it ran in (a withheld explain plans in
    /// it), never stored in the frame.
    pub(crate) async fn metadata_analysis(&self) -> Result<Arc<Analysis>, KrishivError> {
        if let Some(e) = &self.invalid {
            return Err(e.clone());
        }
        let began = std::time::Instant::now();
        let mut env = self.session.query_env();
        env.analysis.mode = AnalysisMode::Metadata;
        let plan = self.plan_with_checkpoints().await?;
        // A metadata analysis runs nothing: no observation to complete.
        let (analyzed, _keeps, policy_version) =
            self.session.analyze_in_keyed(&plan, &env, None).await?;
        env.catalog.check_reference_options(analyzed.plan.root())?;
        Ok(Arc::new(Analysis {
            env: Arc::new(env),
            analyzed: Arc::new(analyzed),
            policy_version,
            began,
            // Never kept in the frame, so never run.
            unrun: std::sync::atomic::AtomicBool::new(false),
            ran: Arc::default(),
        }))
    }
}
