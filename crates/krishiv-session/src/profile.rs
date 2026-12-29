// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN ANALYZE` and `EXPLAIN VERBOSE`, Krishiv extensions (Spark has
//! neither; ADR 0023): a query's profile, and the logical plan after each
//! optimizer rule that changed it.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::StreamExt as _;
use krishiv_common::error::{KrishivError, KrishivInvalidProfileDocument};
use krishiv_exec::planner::{
    ExplainNode, MemoryBasis, MemoryEstimate, MemoryTarget, operator_total,
};
use krishiv_exec::profile::QueryProfile;
use serde_json::{Value, json};

use crate::agent::format_gib;
use crate::dataframe::DataFrame;
use crate::explain_graph::{
    GraphFormat, dot_of_plan, dot_of_profile, mermaid_of_plan, mermaid_of_profile,
};

/// The `format` member of an [`ExplainVerbose`] document.
pub const VERBOSE_FORMAT: &str = "krishiv.explain-verbose";
/// Its version.
pub const VERBOSE_VERSION: u64 = 1;

/// One optimizer rule application that changed the logical plan, or a
/// decision a step states without changing it (`rule: decision`; the
/// distinct-value samples taken before the optimizer are such steps,
/// batch `Statistics`, one per table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizerStep {
    /// The rule batch (`Rewrite`, `JoinOrder`, ...).
    pub batch: String,
    /// The round of the batch, from 1.
    pub round: u64,
    /// The rule.
    pub rule: String,
    /// The logical plan after the rule.
    pub plan: String,
    /// The lines the rule removed (`- `) and added (`+ `).
    pub diff: String,
}

/// What `EXPLAIN VERBOSE` prints: the plan at every stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainVerbose {
    /// The parsed (unresolved) plan.
    pub parsed: String,
    /// The analyzed plan.
    pub analyzed: String,
    /// The optimizer's steps that changed the plan, and the decisions of the
    /// rules that state them (`rule: decision`), in order; first the
    /// distinct-value samples' `Statistics` steps, if any table was sampled.
    pub steps: Vec<OptimizerStep>,
    /// The optimized plan.
    pub optimized: String,
    /// The physical plan.
    pub physical: String,
}

impl ExplainVerbose {
    /// The text `EXPLAIN VERBOSE` prints.
    #[must_use]
    pub fn to_text(&self) -> String {
        let mut out = format!(
            "== Parsed Logical Plan ==\n{}\n== Analyzed Logical Plan ==\n{}\n",
            self.parsed, self.analyzed
        );
        for s in &self.steps {
            let _ = write!(
                out,
                "== Optimizer: {} round {}, {} ==\n{}\n",
                s.batch, s.round, s.rule, s.diff
            );
        }
        let _ = write!(
            out,
            "== Optimized Logical Plan ==\n{}\n== Physical Plan ==\n{}",
            self.optimized, self.physical
        );
        out
    }

    /// The `planning` member of a profile document: the stages without
    /// `format` and `version`.
    #[must_use]
    pub fn planning_value(&self) -> Value {
        let mut v: Value = serde_json::from_str(&self.to_json()).unwrap_or_default();
        if let Some(o) = v.as_object_mut() {
            o.remove("format");
            o.remove("version");
        }
        v
    }

    /// The JSON document (format [`VERBOSE_FORMAT`], version
    /// [`VERBOSE_VERSION`]; experimental: may change before 1.0).
    #[must_use]
    pub fn to_json(&self) -> String {
        json!({
            "format": VERBOSE_FORMAT,
            "version": VERBOSE_VERSION,
            "parsed": self.parsed,
            "analyzed": self.analyzed,
            "steps": self.steps.iter().map(|s| json!({
                "batch": s.batch,
                "round": s.round,
                "rule": s.rule,
                "plan": s.plan,
                "diff": s.diff,
            })).collect::<Vec<_>>(),
            "optimized": self.optimized,
            "physical": self.physical,
        })
        .to_string()
    }

    /// Reads a document [`to_json`](Self::to_json) wrote.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_PROFILE_DOCUMENT` naming the problem: malformed JSON, another format
    /// or version, a missing or mistyped member.
    pub fn from_json(text: &str) -> Result<Self, KrishivError> {
        let bad = |m: &str| -> KrishivError {
            KrishivInvalidProfileDocument {
                document: VERBOSE_FORMAT.to_owned(),
                reason: m.to_owned(),
            }
            .into()
        };
        let v: Value = serde_json::from_str(text).map_err(|e| bad(&e.to_string()))?;
        let s = |v: &Value, k: &str| {
            v.get(k)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| bad(&format!("{k} is not a string")))
        };
        let n = |v: &Value, k: &str| {
            v.get(k)
                .and_then(Value::as_u64)
                .ok_or_else(|| bad(&format!("{k} is not an unsigned integer")))
        };
        if s(&v, "format")? != VERBOSE_FORMAT {
            return Err(bad("unknown format"));
        }
        if n(&v, "version")? != VERBOSE_VERSION {
            return Err(bad("unsupported version"));
        }
        let steps = v
            .get("steps")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("steps is not an array"))?
            .iter()
            .map(|st| {
                Ok(OptimizerStep {
                    batch: s(st, "batch")?,
                    round: n(st, "round")?,
                    rule: s(st, "rule")?,
                    plan: s(st, "plan")?,
                    diff: s(st, "diff")?,
                })
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(Self {
            parsed: s(&v, "parsed")?,
            analyzed: s(&v, "analyzed")?,
            steps,
            optimized: s(&v, "optimized")?,
            physical: s(&v, "physical")?,
        })
    }
}

/// The memory section of `EXPLAIN VERBOSE`: one line per node that holds memory and the
/// query total for `target`; empty when no node has an estimate. An estimate made from
/// default row counts prints `est unknown`, one with a term of unknown size `>=`.
pub(crate) fn memory_section(tree: &ExplainNode, target: MemoryTarget) -> String {
    fn figures(m: MemoryEstimate) -> String {
        if m.basis != MemoryBasis::Statistics {
            return "est unknown".to_owned();
        }
        let at_least = if m.lower_bound { ">= " } else { "" };
        format!(
            "est mem {at_least}{}, min {at_least}{} (statistics)",
            format_gib(m.peak_bytes),
            format_gib(m.min_bytes)
        )
    }
    let Some(total) = operator_total(tree, target) else {
        return String::new();
    };
    let mut out = "\n== Memory Estimate ==\n".to_owned();
    let mut stack = vec![tree];
    while let Some(node) = stack.pop() {
        if let Some(m) = node.facts.as_ref().and_then(|f| f.memory) {
            let _ = writeln!(out, "{} {}", node.name, figures(m));
        }
        stack.extend(node.children.iter().rev());
    }
    let _ = writeln!(out, "total {}", figures(total));
    out
}

/// Plans with more lines than this are diffed as all-removed, all-added
/// rather than line by line (the diff is quadratic).
const DIFF_MAX_LINES: usize = 2000;

/// The lines of `before` that `after` drops (`- `) and adds (`+ `), in
/// order: a longest-common-subsequence line diff.
pub(crate) fn line_diff(before: &str, after: &str) -> String {
    let a: Vec<&str> = before.lines().collect();
    let b: Vec<&str> = after.lines().collect();
    let mut out = String::new();
    if a.len() > DIFF_MAX_LINES || b.len() > DIFF_MAX_LINES {
        for l in &a {
            let _ = writeln!(out, "- {l}");
        }
        for l in &b {
            let _ = writeln!(out, "+ {l}");
        }
        return out;
    }
    // Shared leading and trailing lines are never in the diff: only the
    // window between them needs the table.
    let pre = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let suf = a[pre..]
        .iter()
        .rev()
        .zip(b[pre..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let (a, b) = (&a[pre..a.len() - suf], &b[pre..b.len() - suf]);
    // lcs[i][j]: the common subsequence of a[i..] and b[j..].
    let mut lcs = vec![vec![0_u32; b.len() + 1]; a.len() + 1];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            lcs[i][j] = if a[i] == b[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            i += 1;
            j += 1;
        } else if i < a.len() && (j == b.len() || lcs[i + 1][j] >= lcs[i][j + 1]) {
            let _ = writeln!(out, "- {}", a[i]);
            i += 1;
        } else {
            let _ = writeln!(out, "+ {}", b[j]);
            j += 1;
        }
    }
    out
}

impl DataFrame {
    /// Runs the query and returns its profile (`EXPLAIN ANALYZE`): the
    /// physical plan with each operator's rows, batches, compute and I/O
    /// time (summed over drivers, with the largest driver's share), peak
    /// memory, spills, runtime filters and hash-table statistics, and each
    /// pipeline's drivers, threads and wall time. The rows are counted and
    /// dropped. Probe lengths are collected too, which costs a little.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![3, 1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// let profile = futures::executor::block_on(s.table("t").explain_analyze())?;
    /// assert!(profile.to_text(Default::default()).starts_with("== Physical Plan (analyzed) =="));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis, planning and execution errors.
    pub async fn explain_analyze(&self) -> Result<QueryProfile, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.profiled(false).await.map(|(_, p)| p) })
            .await
    }

    /// As [`Self::explain_analyze`], returning the profile in `format`:
    /// [`GraphFormat::Json`] is the versioned JSON document,
    /// [`GraphFormat::Mermaid`] and [`GraphFormat::Dot`] graph the profile
    /// DAG (the plan tree with each node's operators and their counters).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![3, 1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// use krishiv_session::GraphFormat;
    /// let text = futures::executor::block_on(
    ///     s.table("t").explain_analyze_with(GraphFormat::Mermaid),
    /// )?;
    /// assert!(text.starts_with("flowchart TD\n"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis, planning and execution errors.
    pub async fn explain_analyze_with(&self, format: GraphFormat) -> Result<String, KrishivError> {
        let frame = self.clone();
        self.session
            .on_executor(async move {
                let (_, profile) = frame.profiled(false).await?;
                Ok(match format {
                    GraphFormat::Json => profile.to_json(),
                    GraphFormat::Mermaid => mermaid_of_profile(&profile),
                    GraphFormat::Dot => dot_of_profile(&profile),
                })
            })
            .await
    }

    /// As [`Self::explain_analyze`], with the plan at every planning stage
    /// ([`Self::explain_verbose`]) in the profile's `planning` member.
    ///
    /// # Errors
    /// Analysis, planning and execution errors.
    pub async fn explain_analyze_verbose(&self) -> Result<QueryProfile, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                // One plan for the trace and the run: the one with cached
                // subplans substituted, which is what executes.
                let a = df.action_analysis().await?;
                let (substituted, _lease) = df.cache_substituted(&a)?;
                let analyzed = substituted.as_ref().unwrap_or(&a.analyzed);
                let (verbose, physical) = df.verbose_of(&a, analyzed).await?;
                // A trace planning records no shape; the run's is the query's as analyzed.
                if !a.env.command_rows {
                    a.env
                        .planning
                        .set_shape(krishiv_plan::plan_shape_hash(&a.analyzed.plan));
                }
                let (_, mut profile) = df.run_profiled_plan(&a, &physical, false).await?;
                profile.planning = Some(verbose.planning_value());
                Ok(profile)
            })
            .await
    }

    /// As [`Self::explain_analyze`], also returning the rows.
    ///
    /// # Errors
    /// As [`Self::explain_analyze`].
    pub async fn collect_with_profile(
        &self,
    ) -> Result<(Vec<RecordBatch>, QueryProfile), KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.profiled(true).await })
            .await
    }

    /// Runs the query with detailed metrics; keeps its rows if `keep`.
    pub(crate) async fn profiled(
        &self,
        keep: bool,
    ) -> Result<(Vec<RecordBatch>, QueryProfile), KrishivError> {
        let a = self.action_analysis().await?;
        // A profile shows the queries of its definer views: SQL `EXPLAIN ANALYZE` and every
        // DataFrame profile ask here (P3-T062 §2.4, review r2 R3).
        self.session
            .authorize_shown_definer_reads(&a.analyzed)
            .await?;
        let (physical, fill) = self.physical_cached(&a, true).await?;
        let _lease = fill.into_lease();
        self.run_profiled_plan(&a, &physical, keep).await
    }

    /// Runs `physical` (the plan of `a`) with detailed metrics.
    async fn run_profiled_plan(
        &self,
        a: &Arc<crate::dataframe::Analysis>,
        physical: &krishiv_exec::planner::PhysicalPlan,
        keep: bool,
    ) -> Result<(Vec<RecordBatch>, QueryProfile), KrishivError> {
        // Snapshot who runs the query now: `set_trace_context` and `set_tag` apply to the
        // queries started after them, not to this one.
        let who = crate::telemetry::Who::of(&self.session);
        let mut trace = serde_json::json!({ "session_id": who.session_id });
        if let (Some(t), Some(o)) = (&who.trace_id, trace.as_object_mut()) {
            o.insert("trace_id".to_owned(), t.clone().into());
        }
        let identity = krishiv_exec::profile::ProfileIdentity {
            principal: self.session.state.principal.name.clone(),
            tags: self.session.state.queries.tags().into_iter().collect(),
            ..krishiv_exec::profile::ProfileIdentity::default()
        };
        let (mut stream, query, log_id) = self.session.run_profiled(physical, &a.env).await?;
        let mut out = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if keep {
                out.push(crate::carrier::client_batch(&batch)?);
            }
        }
        drop(stream);
        // Every driver has merged its counters once the query finished.
        query.finished().await;
        let mut profile = QueryProfile::new(physical, query.metrics(), true);
        profile.trace = Some(trace);
        profile.identity = Some(identity);
        profile.planning_ns = self.session.state.queries.row_planning_ns(&log_id);
        // The same plan, metrics and thresholds the query's `system.queries` row was computed from.
        profile.memory_estimate =
            operator_total(&physical.explain_all(), self.session.memory_target(&a.env));
        let profile = profile.with_hints(&krishiv_exec::profile::HintSettings::from_config(
            &a.env.config,
        ));
        Ok((out, profile))
    }

    /// The plan at every stage (`EXPLAIN VERBOSE`): parsed, analyzed, after
    /// each optimizer rule that changed it (with the lines it changed),
    /// optimized and physical.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let df = futures::executor::block_on(s.sql("SELECT a FROM (SELECT a FROM t) WHERE a > 1"))?;
    /// let v = futures::executor::block_on(df.explain_verbose())?;
    /// assert!(v.steps.iter().any(|s| s.rule == "PushDownFilter"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors.
    pub async fn explain_verbose(&self) -> Result<ExplainVerbose, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.verbose().await })
            .await
    }

    /// As [`Self::explain_verbose`], returning the plans in `format`:
    /// [`GraphFormat::Json`] is the versioned JSON document (all stages,
    /// including every optimizer step).
    ///
    /// > **Warning:** [`GraphFormat::Mermaid`] and [`GraphFormat::Dot`] graph
    /// > only the physical plan and drop the optimizer's steps and rules.
    /// > What `--explain-verbose` prints as `== Optimizer: ... ==` sections in
    /// > text is absent from those graphs by design; use text or JSON to
    /// > inspect the optimizer.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// use krishiv_session::GraphFormat;
    /// let df = futures::executor::block_on(s.sql("SELECT a FROM t WHERE a > 1"))?;
    /// let text = futures::executor::block_on(df.explain_verbose_with(GraphFormat::Dot))?;
    /// assert!(text.starts_with("digraph {\n"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors.
    pub async fn explain_verbose_with(&self, format: GraphFormat) -> Result<String, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let (verbose, physical) = df.verbose_full().await?;
                Ok(match format {
                    GraphFormat::Json => verbose.to_json(),
                    GraphFormat::Mermaid => mermaid_of_plan(&physical),
                    GraphFormat::Dot => dot_of_plan(&physical),
                })
            })
            .await
    }

    pub(crate) async fn verbose(&self) -> Result<ExplainVerbose, KrishivError> {
        self.verbose_full().await.map(|(verbose, _)| verbose)
    }

    /// As [`Self::verbose`], also returning the physical plan tree
    /// ([`GraphFormat::Mermaid`] and [`GraphFormat::Dot`] graph it).
    pub(crate) async fn verbose_full(&self) -> Result<(ExplainVerbose, ExplainNode), KrishivError> {
        let a = self.analysis().await?;
        self.verbose_of(&a, &a.analyzed)
            .await
            .map(|(verbose, physical)| (verbose, physical.explain_all()))
    }

    /// The stages of planning `analyzed` (the analyzed plan of `a`, or that
    /// plan with cached subplans substituted), with the physical plan.
    async fn verbose_of(
        &self,
        a: &Arc<crate::dataframe::Analysis>,
        analyzed: &krishiv_plan::analyzer::AnalyzedPlan,
    ) -> Result<(ExplainVerbose, crate::session::Planned), KrishivError> {
        let parsed = self.plan.to_string();
        let analyzed_text = analyzed.plan.root().to_string();
        let (optimized, physical, rules) =
            self.session.physical_traced(analyzed, &a.env, true).await?;
        let mut before = analyzed_text.clone();
        // The distinct-value samples taken before the optimizer ran: one
        // step per table, with no plan change (the rule's decision is the note).
        let mut steps: Vec<OptimizerStep> = a
            .env
            .catalog
            .sample_notes(true)
            .into_iter()
            .map(|note| OptimizerStep {
                batch: "Statistics".to_owned(),
                round: 1,
                rule: format!("ndvSampling: {note}"),
                plan: analyzed_text.clone(),
                diff: String::new(),
            })
            .collect();
        // The key counts taken before the last optimization (design P2b A5
        // (d)): one step per count, with no plan change.
        steps.extend(
            a.env
                .catalog
                .key_notes(true)
                .into_iter()
                .map(|note| OptimizerStep {
                    batch: "Statistics".to_owned(),
                    round: 1,
                    rule: format!("discoverKeys: {note}"),
                    plan: analyzed_text.clone(),
                    diff: String::new(),
                }),
        );
        // Counts and estimates of a table read through a policy count the rows it hides (E14).
        let guarded = analyzed.plan.root().reads_through_barrier();
        if guarded {
            steps.clear();
        }
        for mut r in rules {
            if guarded {
                r.note.clear();
            }
            let plan = r.plan.to_string();
            if plan == before && r.note.is_empty() {
                continue;
            }
            steps.push(OptimizerStep {
                batch: r.batch.to_owned(),
                round: r.round as u64,
                rule: if r.note.is_empty() {
                    r.rule.to_owned()
                } else {
                    format!("{}: {}", r.rule, r.note)
                },
                diff: line_diff(&before, &plan),
                plan: plan.clone(),
            });
            before = plan;
        }
        let node = physical.explain_all();
        Ok((
            ExplainVerbose {
                parsed,
                analyzed: analyzed_text,
                steps,
                optimized: optimized.root().to_string(),
                physical: node.to_string(),
            },
            physical,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The writer's members are exactly the schema's `explainVerbose` root.
    #[test]
    fn verbose_document_matches_the_schema() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/reference/query-profile-v1.schema.json"
        );
        let schema: Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap_or_default())
                .unwrap_or_default();
        let root = &schema["$defs"]["explainVerbose"];
        let v = ExplainVerbose {
            parsed: "p".into(),
            analyzed: "a".into(),
            steps: vec![OptimizerStep {
                batch: "Rewrite".into(),
                round: 1,
                rule: "r".into(),
                plan: "x".into(),
                diff: "- y\n".into(),
            }],
            optimized: "o".into(),
            physical: "ph".into(),
        };
        let doc: Value = serde_json::from_str(&v.to_json()).unwrap_or_default();
        let keys = |v: &Value| {
            let mut k: Vec<String> = v
                .as_object()
                .map_or_else(Vec::new, |o| o.keys().cloned().collect());
            k.sort();
            k
        };
        assert_eq!(keys(&root["properties"]), keys(&doc));
        let planning = &schema["$defs"]["planning"];
        assert_eq!(keys(&planning["properties"]), keys(&v.planning_value()));
        assert_eq!(
            keys(&planning["properties"]["steps"]["items"]["properties"]),
            keys(&doc["steps"][0])
        );
        assert_eq!(root["properties"]["format"]["const"], VERBOSE_FORMAT);
        // A later minor adds members; the reader ignores them.
        let mut later = doc;
        later["minor"] = 3.into();
        later["extra"] = serde_json::json!([1]);
        assert_eq!(ExplainVerbose::from_json(&later.to_string()).ok(), Some(v));
    }

    #[test]
    fn line_diffs() {
        assert_eq!(line_diff("a\nb\nc", "a\nc"), "- b\n");
        assert_eq!(line_diff("a\nc", "a\nb\nc"), "+ b\n");
        assert_eq!(line_diff("x\ny", "x\nz"), "- y\n+ z\n");
        assert_eq!(line_diff("same", "same"), "");
        assert_eq!(line_diff("h\na\nt", "h\nb\nt"), "- a\n+ b\n");
        assert_eq!(line_diff("h\nt", "h\nx\nt"), "+ x\n");
        let big: String = (0..=DIFF_MAX_LINES).map(|i| format!("{i}\n")).collect();
        let d = line_diff(&big, "0");
        assert!(d.starts_with("- 0\n- 1\n") && d.ends_with("+ 0\n"));
    }

    #[test]
    fn verbose_json_round_trips_and_rejects_bad_input() {
        let v = ExplainVerbose {
            parsed: "p".into(),
            analyzed: "a".into(),
            steps: vec![OptimizerStep {
                batch: "Rewrite".into(),
                round: 1,
                rule: "PushDownFilter".into(),
                plan: "b".into(),
                diff: "- a\n+ b\n".into(),
            }],
            optimized: "b".into(),
            physical: "P".into(),
        };
        let back = ExplainVerbose::from_json(&v.to_json()).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(back, v);
        let text = v.to_text();
        assert!(text.contains("== Optimizer: Rewrite round 1, PushDownFilter ==\n- a\n+ b\n"));
        for (bad, want) in [
            ("{", "The krishiv.explain-verbose document is invalid"),
            (r#"{"format":"x","version":1}"#, "unknown format"),
            (
                r#"{"format":"krishiv.explain-verbose","version":9}"#,
                "unsupported version",
            ),
            (
                r#"{"format":"krishiv.explain-verbose","version":1,"steps":{}}"#,
                "steps is not an array",
            ),
            (
                r#"{"format":"krishiv.explain-verbose","version":1,"steps":[{"batch":1}]}"#,
                "batch is not a string",
            ),
        ] {
            let e = ExplainVerbose::from_json(bad).err();
            assert!(e.as_ref().is_some_and(|e| e.error_class()
                == krishiv_common::error::ErrorClass::KrishivInvalidProfileDocument));
            let e = e.map(|e| e.to_string());
            assert!(
                e.as_deref().is_some_and(|e| e.contains(want)),
                "{bad}: {e:?}"
            );
        }
    }
}
