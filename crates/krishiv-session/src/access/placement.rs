// SPDX-License-Identifier: Apache-2.0
//! Where the checks of a statement place a two-part `global_temp.x` while a declared catalog is
//! current: the statements that look in the declared catalog first change that catalog's own
//! schema, every other one means the shared global temporary views.

use krishiv_plan::analyzer::Privilege;
use krishiv_sql::ast::{AlterTableAction, AlterViewAction, DdlName, ExplainMode, Statement};
use krishiv_sql::{ParserOptions, Target, TargetObject, script_statements, statement_targets};

use super::{GLOBAL_TEMP, ddl_parts};
use crate::session::{QueryEnv, Session};

/// What `statement` writes, creates or drops and reads without a query (`statement_targets`), plus
/// `Manage` on the cluster for every `ADMIN` statement (ADR 0046 §4), whatever else it names: what the
/// session checks before it runs, and what `statement_info` lists. `options` read the text of an
/// `EXECUTE IMMEDIATE`. Each target comes with the statement that names it: one inside a script, else
/// `statement` itself.
///
/// Dynamic SQL (`EXECUTE IMMEDIATE` of text that cannot be placed, reported `ADMIN`) adds no `Manage`
/// wherever it stands, in a script or under `EXPLAIN ANALYZE` too (`krishiv_sql::needs_cluster_manage`):
/// the statement it runs is authorized under its own class when it runs (`execute_immediate.rs`).
pub(super) fn required_targets<'s>(
    statement: &'s Statement,
    options: &ParserOptions,
) -> Vec<(&'s Statement, Target<'s>)> {
    let named_by = |s: &'s Statement| statement_targets(s).into_iter().map(move |t| (s, t));
    let mut targets: Vec<_> = match statement {
        Statement::Script(c) => script_statements(c)
            .into_iter()
            .flat_map(named_by)
            .collect(),
        _ => named_by(statement).collect(),
    };
    if krishiv_sql::needs_cluster_manage(statement, options)
        && !targets
            .iter()
            .any(|(_, t)| t.object == TargetObject::Cluster && t.privilege == Privilege::Manage)
    {
        targets.push((
            statement,
            Target {
                object: TargetObject::Cluster,
                privilege: Privilege::Manage,
            },
        ));
    }
    targets
}

/// Whether `name` is written `global_temp.x`, whatever it names.
pub(crate) fn is_global_temp_name(name: &DdlName, env: &QueryEnv) -> bool {
    matches!(
        ddl_parts(name, env).as_deref(),
        Ok([namespace, _]) if namespace.eq_ignore_ascii_case(GLOBAL_TEMP)
    )
}

impl Session {
    /// Whether `statement` looks for the name it asks `privilege` on in the current declared catalog
    /// before the shared `global_temp` views, as its run does (`declared_write_parts`). A statement
    /// not listed takes the shared views first, which is also the stricter answer.
    pub(crate) fn declared_first(
        &self,
        statement: &Statement,
        privilege: Privilege,
        env: &QueryEnv,
    ) -> bool {
        // Reads are placed by the analyzer, which finds the shared views first.
        if matches!(privilege, Privilege::Select | Privilege::Browse) {
            return false;
        }
        match statement {
            Statement::Explain(e) if e.mode == ExplainMode::Analyze => {
                self.declared_first(&e.statement, privilege, env)
            }
            Statement::CreatePermanentView(v) => !v.temporary && !v.global,
            // Several clauses are first tried as writes of the session catalog.
            Statement::Insert(i) => i.clauses.len() == 1,
            Statement::CreateTable(_)
            | Statement::CreateMetricView(_)
            | Statement::DropTable(_)
            | Statement::Truncate(_)
            | Statement::Delete(_)
            | Statement::Update(_)
            | Statement::Merge(_) => true,
            Statement::AlterTable(a) => match &a.action {
                // A rename looks for a temporary view first, local or global.
                AlterTableAction::RenameTo { .. } => {
                    !self.names_global_view(&a.table, env)
                        && matches!(self.declared_write_parts(&a.table, env), Ok(Some(_)))
                }
                _ => true,
            },
            // A view of the declared catalog is renamed in that catalog.
            Statement::AlterView(a) => {
                matches!(a.action, AlterViewAction::RenameTo { .. })
                    && !is_global_temp_name(&a.name, env)
                    && matches!(self.declared_write_parts(&a.name, env), Ok(Some(_)))
            }
            _ => false,
        }
    }

    /// Whether `name` is written `global_temp.view` and that shared view exists.
    fn names_global_view(&self, name: &DdlName, env: &QueryEnv) -> bool {
        matches!(
            ddl_parts(name, env).as_deref(),
            Ok([namespace, view]) if namespace.eq_ignore_ascii_case(GLOBAL_TEMP)
                && self.state.catalog.exists(
                    &crate::catalog::global_key(view),
                    env.analysis.conf.case_sensitive,
                )
        )
    }
}
