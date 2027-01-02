// SPDX-License-Identifier: Apache-2.0
//! `CALL cat.system.rewrite_data_files(table => ..)` on an Iceberg table (design
//! `P3-T027-36e-maintenance.md` §4.3): the table plans its file groups
//! ([`RowLevelTable::plan_rewrite`]) and each group is a row-level rewrite of the group's files,
//! rows unchanged, through the table's
//! [`group_rewriter`](RowLevelTable::group_rewriter) at the group's output size ceiling.
//!
//! Every group reads the snapshot the plan was made on and stages its files in the table's
//! [`RewriteBatch`]; [`run_rewrite`] decides when they are
//! committed: all at once, or in parts with `partial-progress.enabled`.
//!
//! A group whose rows have an order ([`RowLevelTable::rewrite_order`]: the `sort` strategy, or
//! bin-packing on a table that declares a sort order) is read through a global sort, the engine's
//! spilling one, whose single ordered stream one sink writes: its files are sorted and their key
//! ranges do not overlap. `where` picks whole files by partition and metrics and never drops a
//! row ([`Session::rewrite_filter`]).
//!
//! Not here yet: `branch` (refused by name).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_common::error::{
    KrishivError, KrishivIcebergProcedureArgument, KrishivUnsupportedFeature,
};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{
    REWRITE_GROUP_OPTION, REWRITE_SORT_ORDER_OPTION, REWRITE_STARTING_SEQUENCE_OPTION,
    REWRITE_WRITE_MAX_OPTION, RewriteBatch, RewriteGroup, RewriteKey, RewriteOrder,
    RewriteOrderRequest, RewriteOutcome, RowLevelOperation, RowLevelTable, RowLevelWrite,
    TableProviderResolver as _, exact_pushdown, run_rewrite,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_io::PushdownExpr;
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::{LogicalPlan, PlanNode};
use krishiv_types::DataType;

use super::rewrite_scan::{GroupTable, GroupTarget, KeyColumn, key_name};
use super::{first_scan, ident};
use crate::session::{Session, internal};

/// The arguments of the call, as the procedure's parameters hold them.
#[derive(Debug, Default)]
pub(crate) struct RewriteArgs {
    pub(crate) strategy: Option<String>,
    pub(crate) sort_order: Option<String>,
    pub(crate) options: BTreeMap<String, String>,
    pub(crate) filter: Option<String>,
    pub(crate) branch: Option<String>,
}

/// A planned rewrite of a table's data files, ready to run ([`Session::run_planned`]).
pub(crate) struct PlannedRewrite<'a> {
    pub(crate) table: Arc<dyn RowLevelTable>,
    /// Stages and commits the groups.
    pub(crate) batch: Arc<dyn RewriteBatch>,
    pub(crate) groups: &'a [RewriteGroup],
    /// The table's columns, as [`Session::rewrite_target`] tells them.
    pub(crate) columns: &'a [TableColumn],
    pub(crate) order: &'a RewriteOrder,
    pub(crate) options: &'a BTreeMap<String, String>,
    /// Whether a group is read by one task, whatever its output files.
    pub(crate) one_task: bool,
}

/// What the call does not run yet, refused before any file is read.
fn refuse_unsupported(args: &RewriteArgs) -> Result<(), KrishivError> {
    let unsupported = |what: &str| -> Result<(), KrishivError> {
        Err(KrishivUnsupportedFeature {
            feature: format!("rewrite_data_files with {what}"),
        }
        .into())
    };
    if args.branch.is_some() {
        return unsupported("branch");
    }
    Ok(())
}

/// A result of `names` and their values, one row.
fn result_row(values: [i64; 5]) -> Result<RecordBatch, KrishivError> {
    let names = [
        "rewritten_data_files_count",
        "added_data_files_count",
        "rewritten_bytes_count",
        "failed_data_files_count",
        "removed_delete_files_count",
    ];
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .map(|n| Field::new(*n, ArrowType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<ArrayRef> = values
        .iter()
        .map(|v| Arc::new(Int64Array::from(vec![*v])) as ArrayRef)
        .collect();
    RecordBatch::try_new(schema, columns)
        .map_err(|e| internal(format!("the rewrite_data_files result: {e}")))
}

/// The filters above the one table a `where` reads; `None` for a plan of any other shape (a
/// subquery).
fn filters_of<'a>(plan: &'a LogicalPlan, out: &mut Vec<&'a krishiv_plan::Expr>) -> Option<()> {
    match &plan.node {
        PlanNode::Scan(_) => Some(()),
        PlanNode::Project { input, .. } => filters_of(input, out),
        PlanNode::Filter { input, predicate } => {
            out.push(predicate);
            filters_of(input, out)
        }
        _ => None,
    }
}

/// Whether `plan` reads a table.
fn reads_a_table(plan: &LogicalPlan) -> bool {
    let mut found = matches!(plan.node, PlanNode::Scan(_));
    plan.for_each_child(&mut |c| found = found || reads_a_table(c));
    found
}

/// The sort key `i`, `key`, over the column that holds its values.
fn sort_column(i: usize, key: &RewriteKey) -> Result<crate::column::Column, KrishivError> {
    let c = crate::functions::expr(&ident(&key_name(i)))?;
    Ok(match (key.descending, key.nulls_first) {
        (false, true) => c.asc(),
        (false, false) => c.asc_nulls_last(),
        (true, true) => c.desc_nulls_first(),
        (true, false) => c.desc(),
    })
}

impl Session {
    /// The `where` argument over the table `quoted` as the predicate its files are picked by,
    /// analyzed and folded as a query's filter is (Iceberg's
    /// `SparkExpressionConverter.collectResolvedSparkExpression`).
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for text that does not parse or resolve and for a
    /// filter with a part no file metadata answers (a function, a UDF, arithmetic);
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a subquery.
    async fn rewrite_filter(
        &self,
        quoted: &str,
        procedure: &str,
        text: &str,
    ) -> Result<PushdownExpr, KrishivError> {
        let bad = |message: String| -> KrishivError {
            KrishivIcebergProcedureArgument { message }.into()
        };
        let unparsed = || bad(format!("Cannot parse predicates in where option: {text}"));
        // Alone first: text that closes the parenthesis below is no expression.
        crate::functions::expr(text).map_err(|_| unparsed())?;
        let plain = self.for_rewrite();
        let analysis = plain
            .analyze_variable_query(&format!("SELECT * FROM {quoted} WHERE (\n{text}\n)"))
            .await
            .map_err(|_| unparsed())?;
        let subquery = || -> KrishivError {
            KrishivUnsupportedFeature {
                feature: format!("{procedure} with a subquery in where"),
            }
            .into()
        };
        // Before planning: planning opens every table the text reads, and a vended one with a write key.
        if crate::catalog::scans_more_than_once(analysis.analyzed.plan.root()) {
            return Err(subquery());
        }
        let (optimized, _) = plain
            .physical_probe(&analysis.analyzed, &analysis.env)
            .await?;
        let root = optimized.root();
        // A filter folded to false leaves no read.
        if !reads_a_table(root) {
            return Ok(PushdownExpr::Constant(false));
        }
        let mut filters = Vec::new();
        filters_of(root, &mut filters).ok_or_else(subquery)?;
        let parts = filters
            .into_iter()
            .map(|f| {
                exact_pushdown(f).ok_or_else(|| {
                    bad(format!(
                        "Cannot convert Spark filter: {f} to Iceberg expression"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let filter = if parts.is_empty() {
            PushdownExpr::Constant(true)
        } else {
            PushdownExpr::And(parts)
        };
        // Columns resolve case-insensitively (`ID` is `id`): name them as the table does.
        let table_names: Vec<String> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| c.name.clone())
            .collect();
        Ok(filter.map_columns(&|path| {
            let mut path = path.clone();
            if let Some((first, n)) = path.0.first_mut().and_then(|first| {
                // An exact name wins: with `spark.sql.caseSensitive` a table may hold `id` and `ID`.
                let n = table_names
                    .iter()
                    .find(|n| n.as_str() == first.as_str())
                    .or_else(|| table_names.iter().find(|n| n.eq_ignore_ascii_case(first)))?;
                Some((first, n))
            }) {
                first.clone_from(n);
            }
            path
        }))
    }

    /// The row-level table of `quoted` and its columns, read at the table's current snapshot, for
    /// the procedure `procedure`.
    pub(crate) async fn rewrite_target(
        &self,
        quoted: &str,
        procedure: &str,
    ) -> Result<(Arc<dyn RowLevelTable>, Vec<TableColumn>), KrishivError> {
        let plain = self.for_rewrite();
        let probe = plain
            .analyze_variable_query(&format!("SELECT * FROM {quoted}"))
            .await?;
        let (_, physical) = plain.physical_probe(&probe.analyzed, &probe.env).await?;
        let scan = first_scan(physical.root())
            .ok_or_else(|| internal("a rewritten table that reads no table".to_owned()))?;
        let provider = probe.env.catalog.provider(&scan)?;
        let table = provider
            .row_level(RowLevelOperation::Delete)
            .ok_or_else(|| KrishivUnsupportedFeature {
                feature: format!("{procedure} on a table that is not an Iceberg table"),
            })?;
        super::note_target_read(&*provider);
        let columns = probe
            .analyzed
            .output
            .iter()
            .zip(&probe.analyzed.output_declared)
            .map(|(c, declared)| TableColumn {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                char_varchar: declared.clone(),
            })
            .collect();
        Ok((table, columns))
    }

    /// The `where` of the Iceberg procedure `procedure` on the table `quoted`, for a procedure that
    /// runs in the connector. A table that cannot be read is its own error, not one of the text.
    pub(crate) async fn procedure_filter(
        &self,
        quoted: &str,
        procedure: &str,
        text: &str,
    ) -> Result<PushdownExpr, KrishivError> {
        self.for_rewrite()
            .analyze_variable_query(&format!("SELECT * FROM {quoted}"))
            .await?;
        self.rewrite_filter(quoted, procedure, text).await
    }

    /// Runs the call on the table `quoted` (`name` in messages): plans the groups once, then
    /// commits them as the table's batch says ([`run_rewrite`]). The arguments are checked in
    /// Java's order: strategy, `sort_order`, `where`, options.
    pub(crate) async fn run_rewrite_data_files(
        &self,
        quoted: &str,
        name: &str,
        args: &RewriteArgs,
    ) -> Result<RecordBatch, KrishivError> {
        refuse_unsupported(args)?;
        let (table, columns) = self.rewrite_target(quoted, "rewrite_data_files").await?;
        let order = table.rewrite_order(&RewriteOrderRequest {
            table: name,
            strategy: args.strategy.as_deref(),
            sort_order: args.sort_order.as_deref(),
            options: &args.options,
            case_sensitive: self.query_env().analysis.conf.case_sensitive,
        })?;
        let filter = match &args.filter {
            Some(text) => Some(
                self.rewrite_filter(quoted, "rewrite_data_files", text)
                    .await?,
            ),
            None => None,
        };
        let groups = table.plan_rewrite(&args.options, &order, filter.as_ref())?;
        let batch = table.rewrite_batch(&args.options)?;
        let check = || crate::action::current_error().map_or(Ok(()), Err);
        let outcome = self
            .run_planned(
                quoted,
                &PlannedRewrite {
                    table,
                    batch,
                    groups: &groups,
                    columns: &columns,
                    order: &order,
                    options: &args.options,
                    one_task: false,
                },
                check,
            )
            .await?;
        let count = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        result_row([
            count(outcome.rewritten_files),
            count(outcome.added_files),
            outcome.rewritten_bytes,
            count(outcome.failed_files),
            count(outcome.removed_delete_files),
        ])
    }

    /// Runs the groups of `plan` on the table `quoted` and commits them as its batch says, notes
    /// the commit for the statement's events and drops what the session cached of the files.
    /// `check` is asked before every group and commit.
    pub(crate) async fn run_planned(
        &self,
        quoted: &str,
        plan: &PlannedRewrite<'_>,
        check: impl Fn() -> Result<(), KrishivError>,
    ) -> Result<RewriteOutcome, KrishivError> {
        // Every group reads the snapshot the plan was made on.
        let run = |i: usize| -> BoxFuture<'_, Result<(), KrishivError>> {
            let target: Arc<dyn RowLevelTable> = Arc::new(GroupTable {
                table: Arc::clone(&plan.table),
                batch: Arc::clone(&plan.batch),
                group: i,
            });
            Box::pin(async move {
                let group = plan
                    .groups
                    .get(i)
                    .ok_or_else(|| internal(format!("rewrite group {i} was not planned")))?;
                self.rewrite_group(&target, quoted, plan, group).await
            })
        };
        let outcome = run_rewrite(plan.batch.as_ref(), plan.groups, run, check).await;
        // A failed call may have committed some of its groups.
        if let Some(committed) = plan.batch.committed_outcome()
            && let Some(used) = crate::session::command_uses()
        {
            used.note_committed(crate::events::Written {
                target: crate::events::Wrote::of_request(quoted),
                outcome: committed,
                table_uuid: None,
                location: None,
            });
        }
        self.refresh_files();
        outcome
    }

    /// One group: its files read as they are, written at the group's size ceiling and staged in
    /// the batch.
    async fn rewrite_group(
        &self,
        table: &Arc<dyn RowLevelTable>,
        quoted: &str,
        plan: &PlannedRewrite<'_>,
        group: &RewriteGroup,
    ) -> Result<(), KrishivError> {
        let &PlannedRewrite {
            columns,
            order,
            options,
            one_task,
            ..
        } = plan;
        let mut written = columns.to_vec();
        written.extend(table.carried_columns().into_iter().map(|name| TableColumn {
            name,
            data_type: DataType::Long,
            nullable: true,
            char_varchar: None,
        }));
        let columns = &written;
        let mut with_row_id = written.clone();
        with_row_id.push(TableColumn {
            name: ROW_FILE_COLUMN.to_owned(),
            data_type: DataType::Binary,
            nullable: false,
            char_varchar: None,
        });
        with_row_id.push(TableColumn {
            name: ROW_POSITION_COLUMN.to_owned(),
            data_type: DataType::Long,
            nullable: false,
            char_varchar: None,
        });
        let keys: Vec<&RewriteKey> = if order.keys.is_empty() {
            Vec::new()
        } else {
            group.cluster.iter().chain(&order.keys).collect()
        };
        if let Some(clash) =
            (0..keys.len()).find(|i| columns.iter().any(|c| c.name == key_name(*i)))
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "rewrite_data_files with a sort order on a table that has a column named {}",
                    key_name(clash)
                ),
            }
            .into());
        }
        let mut computed = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            if let Some(transform) = &key.transform {
                with_row_id.push(TableColumn {
                    name: key_name(i),
                    data_type: transform.data_type(),
                    nullable: true,
                    char_varchar: None,
                });
                computed.push(KeyColumn {
                    name: key_name(i),
                    sources: key
                        .columns
                        .iter()
                        .filter_map(|c| c.first().cloned())
                        .collect(),
                    transform: Arc::clone(transform),
                });
            }
        }
        let (part, entry) = self.state.catalog.put_hidden_provider(
            with_row_id.clone(),
            Arc::new(GroupTarget {
                table: Arc::clone(table),
                files: group.files.clone(),
                // One sink writes a sorted group whatever its readers.
                tasks: match (one_task, keys.is_empty()) {
                    (true, _) => 1,
                    (false, true) => group.expected_output_files,
                    (false, false) => usize::MAX,
                },
                keys: computed,
            }),
        );
        let named = |path: &[String], name: &str| {
            let path: Vec<String> = path.iter().map(|p| ident(p)).collect();
            crate::functions::expr(&path.join(".")).map(|e| e.alias(name))
        };
        let of_t = |name: &str| vec!["t".to_owned(), name.to_owned()];
        let mut select = columns
            .iter()
            .map(|c| named(&of_t(&c.name), &c.name))
            .collect::<Result<Vec<_>, _>>()?;
        for (i, key) in keys.iter().enumerate() {
            let mut path = of_t(&key_name(i));
            if key.transform.is_none() {
                path.truncate(1);
                path.extend(key.columns.iter().flatten().cloned());
            }
            select.push(named(&path, &key_name(i))?);
        }
        let mut frame = self
            .hidden_frame(&part, entry, &with_row_id)
            .alias("t")
            .select(select);
        if !keys.is_empty() {
            let by = keys
                .iter()
                .enumerate()
                .map(|(i, key)| sort_column(i, key))
                .collect::<Result<Vec<_>, _>>()?;
            let columns = columns
                .iter()
                .map(|c| named(std::slice::from_ref(&c.name), &c.name))
                .collect::<Result<Vec<_>, _>>()?;
            frame = frame.order_by(by).select(columns);
        }
        let analysis = frame.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let target = first_scan(physical.root())
            .ok_or_else(|| internal("a rewrite group that reads no table".to_owned()))?;
        let mut request = RowLevelWrite::new(
            RowLevelOperation::Delete,
            quoted,
            Arc::clone(physical.schema()),
            group.files.clone(),
            None,
        );
        request.write_id = Some(crate::session::job_uuid());
        request
            .options
            .insert(REWRITE_GROUP_OPTION.to_owned(), String::new());
        request.options.insert(
            REWRITE_WRITE_MAX_OPTION.to_owned(),
            group.write_max_file_size.to_string(),
        );
        if order.sort_order_id != 0 {
            request.options.insert(
                REWRITE_SORT_ORDER_OPTION.to_owned(),
                order.sort_order_id.to_string(),
            );
        }
        if let Some(v) = options.get("use-starting-sequence-number") {
            request
                .options
                .insert(REWRITE_STARTING_SEQUENCE_OPTION.to_owned(), v.clone());
        }
        let plan =
            physical.map(|p| p.into_table_write(target, TableWriteRequest::RowLevel(request)));
        let mut stream = self.run_internal(&plan, &analysis.env).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        Ok(())
    }
}
