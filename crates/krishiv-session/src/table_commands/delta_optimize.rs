// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE` and `REORG TABLE .. APPLY (PURGE)` on a Delta table (D3).
//!
//! The connector plans the bins and commits ([`krishiv_connectors_delta::optimize`]); each bin
//! is one query here, a copy of the bin's files by one driver into one file. `ZORDER BY` reads
//! the ordering columns of a bin that becomes several files once before, for the ranges of the
//! curve, and the copy holds all of its files open. The oracle is
//! `tests/fixtures/delta-4.4.1/OPTIMIZE.json`.
//!
//! A liquid clustered table is clustered by its own columns, `FULL` rewriting every file.

use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use krishiv_common::error::{DeltaMissingDeltaTable, DeltaOnlyOperation, ErrorClass};
use krishiv_connectors_delta::optimize::{BinWrite, Optimize as Run, OptimizeSpec};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_memory::Reservation;
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::{Expr, ExprNode, Literal, TypedLiteralKind};
use krishiv_sql::ast::{DdlName, Optimize, Reorg};

use super::row_level::rewrite_scan::CappedScan;
use super::row_level::{USER_METADATA_CONF, first_scan, ident};
use super::*;

/// The bins copied at once at most: delta-spark's default `optimize.maxThreads`.
const MAX_BINS_AT_ONCE: usize = 15;

/// The hidden table a bin is copied through: reads the bin's files with one driver (so the rows
/// reach one writer) and writes into its sink.
struct BinTable {
    scan: Arc<dyn ScanPushdown>,
    sink: Arc<dyn Sink>,
}

impl std::fmt::Debug for BinTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinTable").finish_non_exhaustive()
    }
}

impl TableProvider for BinTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(CappedScan {
            inner: Arc::clone(&self.scan),
            tasks: 1,
        }))
    }

    fn writer(&self, _request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        Ok(Arc::clone(&self.sink))
    }
}

impl Session {
    /// `OPTIMIZE table [FULL] [WHERE predicate] [ZORDER BY (..)]`.
    pub(crate) async fn exec_optimize(
        &self,
        o: &Optimize,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let spec = OptimizeSpec {
            full: o.full,
            z_order: o
                .zorder_by
                .iter()
                .map(|c| c.parts.iter().map(|p| p.value.clone()).collect())
                .collect(),
            ..OptimizeSpec::default()
        };
        self.rewrite_delta_files(
            &o.table,
            o.where_clause.as_ref(),
            "OPTIMIZE",
            spec,
            original,
        )
        .await
    }

    /// `REORG TABLE table [WHERE predicate] APPLY (PURGE)`.
    pub(crate) async fn exec_reorg(
        &self,
        r: &Reorg,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let spec = OptimizeSpec {
            purge: true,
            ..OptimizeSpec::default()
        };
        self.rewrite_delta_files(&r.table, r.where_clause.as_ref(), "REORG", spec, original)
            .await
    }

    async fn rewrite_delta_files(
        &self,
        written: &DdlName,
        filter: Option<&krishiv_sql::ast::Expr>,
        operation: &str,
        mut spec: OptimizeSpec,
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let name = self.table_name(written, &env)?;
        let by_path = self
            .delta_path_table(written, &name, &env)
            .await
            .map_err(|e| missing_path(e, &name.name))?;
        let (table, label) = match by_path {
            Some((table, shown)) => (table, shown),
            None => {
                let table = self.table_for_write(&name, operation, &env)?;
                if !is_delta_table(&table) {
                    return Err(DeltaOnlyOperation {
                        operation: operation.to_owned(),
                    }
                    .into());
                }
                let label = format!("{}.{}", table.namespace, table.name);
                (table, label)
            }
        };
        if let Some(e) = filter {
            let text = original.get(e.span.start..e.span.end).unwrap_or_default();
            let lowered = crate::functions::expr_with(text, &env.parser)?.expr;
            spec.predicate_text = Some(predicate_text(&lowered));
            spec.raw_predicate = Some(text.to_owned());
            spec.predicate = Some(plain_dates(lowered));
        }
        spec.user_metadata = crate::conf::get(&env.config, USER_METADATA_CONF);
        spec.case_sensitive = env.analysis.conf.case_sensitive;

        let source = crate::catalog::table_source(&table);
        let columns: Vec<TableColumn> = env
            .catalog
            .delta
            .columns(&source, Some(label.clone()))
            .await?
            .into_iter()
            // The stored bytes are copied: no `CHAR` padding on read.
            .map(|c| TableColumn {
                char_varchar: None,
                ..c
            })
            .collect();
        let opened = env.catalog.delta.open(&source, Some(label.clone())).await?;
        let mut run = Run::plan((*opened).clone(), spec, &env.config).await?;
        let at_once = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .min(MAX_BINS_AT_ONCE);
        let outcome = self.run_batches(&mut run, &columns, &label, at_once).await;
        // An earlier batch may have committed when a later one failed.
        self.refresh_files();
        self.forget_cached(&name);
        self.forget_column_stats(&name);
        outcome?;
        let row = run.finish(at_once as u64)?;
        self.script_result(row.schema(), vec![row]).await
    }

    /// Copies and commits the batches in order; the bins of a batch run side by side.
    async fn run_batches(
        &self,
        run: &mut Run,
        columns: &[TableColumn],
        label: &str,
        at_once: usize,
    ) -> Result<(), KrishivError> {
        while let Some(batch) = run.next_batch()? {
            // Boxed: the compiler cannot prove the stream of unboxed copies `Send`.
            let mut copies: Vec<BoxFuture<'_, Result<Option<Reservation>, KrishivError>>> =
                Vec::new();
            for bin in &batch.bins {
                copies.push(self.copy_bin(bin, columns, label, &[]).boxed());
            }
            let copied = stream::iter(copies)
                .buffer_unordered(at_once)
                .try_collect::<Vec<_>>()
                .await;
            // The z-order ranges of each bin live as long as the batch.
            let held = match copied {
                Ok(held) => held,
                Err(e) => {
                    run.abort(batch).await;
                    return Err(e);
                }
            };
            run.commit(batch).await?;
            drop(held);
        }
        Ok(())
    }

    /// One bin: its live rows, unchanged, into its sink, in the order of the columns `sort` when
    /// there are any. Returns the reservation of what a z-ordered bin keeps in memory.
    pub(crate) async fn copy_bin(
        &self,
        bin: &BinWrite,
        columns: &[TableColumn],
        label: &str,
        sort: &[String],
    ) -> Result<Option<Reservation>, KrishivError> {
        let (part, entry) = self.state.catalog.put_hidden_provider(
            columns.to_vec(),
            Arc::new(BinTable {
                scan: Arc::clone(&bin.scan),
                sink: Arc::clone(&bin.sink),
            }),
        );
        let select = |names: &mut dyn Iterator<Item = &str>| {
            names
                .map(|name| {
                    crate::functions::expr(&format!("`t`.{}", ident(name))).map(|e| e.alias(name))
                })
                .collect::<Result<Vec<_>, _>>()
        };
        let mut ranges = None;
        if let Some(mut sampler) = bin.sampler() {
            let frame = self
                .hidden_frame(&part, Arc::clone(&entry), columns)
                .alias("t")
                .select(select(&mut sampler.columns())?);
            let analysis = frame.action_analysis().await?;
            let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
            let pool = self.state.memory.child("zorder_sample", None);
            let consumer = pool.register("zorder_sample", None);
            let mut held = Reservation::new(Arc::clone(&pool), consumer);
            let mut reserved = 0;
            let mut stream = self.run_internal(&physical, &analysis.env).await?;
            while let Some(batch) = stream.next().await {
                sampler.add(&batch?)?;
                let bytes = sampler.held_bytes();
                if bytes > reserved {
                    held.try_grow(bytes - reserved)
                        .map_err(KrishivError::from)?;
                    reserved = bytes;
                }
            }
            let kept = sampler.finish()?;
            if kept > reserved {
                held.try_grow(kept - reserved).map_err(KrishivError::from)?;
            } else {
                held.shrink(reserved - kept);
            }
            ranges = Some(held);
        }
        let select = select(&mut columns.iter().map(|c| c.name.as_str()))?;
        let mut frame = self.hidden_frame(&part, entry, columns).alias("t");
        if !sort.is_empty() {
            let keys = sort
                .iter()
                .map(|name| crate::functions::expr(&format!("`t`.{}", ident(name))))
                .collect::<Result<Vec<_>, _>>()?;
            // One driver reads the bin, so its one partition is the whole of it.
            frame = frame.sort_within_partitions(keys);
        }
        let frame = frame.select(select);
        let analysis = frame.action_analysis().await?;
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let target = first_scan(physical.root()).ok_or_else(|| {
            crate::session::internal("an OPTIMIZE bin that reads no table".to_owned())
        })?;
        let mut request =
            WriteRequest::new(WriteMode::Append, label, Arc::clone(physical.schema()));
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(target, TableWriteRequest::Write(request)));
        let mut stream = self.run_internal(&plan, &analysis.env).await?;
        while let Some(batch) = stream.next().await {
            let _: RecordBatch = batch?;
        }
        Ok(ranges)
    }
}

/// `error` of a path without a Delta table as these statements report it.
fn missing_path(error: KrishivError, path: &str) -> KrishivError {
    if matches!(
        error.error_class(),
        ErrorClass::PathNotFound | ErrorClass::DeltaTableNotFound
    ) {
        return DeltaMissingDeltaTable {
            table_name: format!("`{path}`"),
        }
        .into();
    }
    error
}

/// `DATE '..'` literals as strings, which the connector reads as the partition column's type.
fn plain_dates(mut e: Expr) -> Expr {
    match &mut e.node {
        ExprNode::TypedLiteral {
            kind: TypedLiteralKind::Date,
            value,
        } => {
            let text = std::mem::take(value);
            e.node = ExprNode::Literal(Literal::String(text));
        }
        ExprNode::Function(f) => {
            f.args = f
                .args
                .iter()
                .map(|a| Arc::new(plain_dates((**a).clone())))
                .collect();
        }
        _ => {}
    }
    e
}

/// The condition as Spark's unresolved `Expression.toString` prints it, which delta-spark logs:
/// `('v = a)`. Only the forms the connector translates matter: any other never commits.
fn predicate_text(e: &Expr) -> String {
    match &e.node {
        ExprNode::Column(c) => format!("'{}", c.name.join(".")),
        ExprNode::TypedLiteral { value, .. } => value.clone(),
        ExprNode::Literal(l) => match l {
            Literal::Null(_) => "null".to_owned(),
            Literal::Byte(v) => v.to_string(),
            Literal::Short(v) => v.to_string(),
            Literal::Integer(v) => v.to_string(),
            Literal::Long(v) => v.to_string(),
            Literal::String(v) => v.clone(),
            other => other.to_string(),
        },
        ExprNode::Function(f) => {
            let args: Vec<String> = f.args.iter().map(|a| predicate_text(a)).collect();
            match (f.name.to_ascii_lowercase().as_str(), args.as_slice()) {
                ("and", [l, r]) => format!("({l} AND {r})"),
                ("or", [l, r]) => format!("({l} OR {r})"),
                ("not" | "!", [x]) => format!("NOT {x}"),
                ("!=" | "<>", [l, r]) => format!("NOT ({l} = {r})"),
                ("==", [l, r]) => format!("({l} = {r})"),
                (op @ ("=" | "<=>" | "<" | "<=" | ">" | ">="), [l, r]) => {
                    format!("({l} {op} {r})")
                }
                ("in", [x, list @ ..]) => format!("{x} IN ({})", list.join(",")),
                (name, _) => format!("{name}({})", args.join(", ")),
            }
        }
        _ => e.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(sql: &str) -> String {
        predicate_text(&crate::functions::expr(sql).unwrap().expr)
    }

    /// All but the last two are `operationParameters.predicate` as delta-spark 4.4.1 wrote it.
    #[test]
    fn a_condition_prints_as_spark_logs_it() {
        for (sql, shown) in [
            ("v = 'a'", "('v = a)"),
            (
                "v IN ('b', 'c') OR v IS NULL",
                "('v IN (b,c) OR isnull('v))",
            ),
            ("true", "true"),
            ("v != 'z'", "NOT ('v = z)"),
            ("v <> 'z'", "NOT ('v = z)"),
            ("v IS NOT NULL", "isnotnull('v)"),
            ("NOT v = 'z'", "NOT ('v = z)"),
            ("v >= 'a' AND v < 'z'", "(('v >= a) AND ('v < z))"),
            ("v <=> 'a'", "('v <=> a)"),
            ("v IN ('a')", "'v IN (a)"),
            ("v NOT IN ('z')", "NOT 'v IN (z)"),
            ("p >= 3 AND q < 4L", "(('p >= 3) AND ('q < 4))"),
            ("d = DATE '2024-01-01'", "('d = 2024-01-01)"),
        ] {
            assert_eq!(text(sql), shown, "{sql}");
        }
    }

    #[test]
    fn a_date_literal_becomes_its_text() {
        let e = plain_dates(
            crate::functions::expr("NOT (d = DATE '2024-01-01')")
                .unwrap()
                .expr,
        );
        assert!(!format!("{e:?}").contains("TypedLiteral"), "{e:?}");
    }
}
