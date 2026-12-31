// SPDX-License-Identifier: Apache-2.0
//! The policy questions of Bind: who may read a table, a view or a secret scope, and under which name.

use std::sync::Arc;

use crate::Origin;
use crate::analyzer::{AnalysisContext, AnalysisError, Privilege, Securable, TableIdent};

use super::Bindings;

/// The name a table is authorized under. A catalog names a temporary table that shadows a stored
/// one in the [`crate::SHADOWING_TEMPORARY_NAMESPACE`] to tell their scans apart; rules are
/// written for the name a user knows, in the session catalog's `default` namespace.
pub(in crate::analyzer) fn securable_ident(ident: &TableIdent) -> TableIdent {
    let mut ident = ident.clone();
    if ident.catalog == "spark_catalog" && ident.namespace == [crate::SHADOWING_TEMPORARY_NAMESPACE]
    {
        ident.namespace = vec!["default".to_owned()];
    }
    ident
}

/// `ident` as a catalog resolving case-insensitively sees it.
pub(super) fn fold(ident: &TableIdent, case_sensitive: bool) -> TableIdent {
    if case_sensitive {
        return ident.clone();
    }
    TableIdent {
        catalog: ident.catalog.clone(),
        namespace: ident
            .namespace
            .iter()
            .map(|s| krishiv_types::fold_name(s))
            .collect(),
        name: krishiv_types::fold_name(&ident.name),
    }
}

/// Asks the policy about the read of `securable` (a catalog table or view) once per query, as the
/// analysis' [`AnalysisMode::read_privilege`](crate::analyzer::AnalysisMode::read_privilege) (`Select`, or
/// `Browse` for a metadata analysis; paths always ask `Select`, see `bind_files`); a denial or
/// any policy error fails closed, without the policy's reason or error text, and row filters and
/// column masks on a `Select` are rejected until they can be applied.
pub(super) async fn authorize(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    securable: Securable,
    origin: Origin,
) -> Result<usize, AnalysisError> {
    authorize_as(
        ctx,
        b,
        checked,
        securable,
        ctx.mode.read_privilege(),
        origin,
    )
    .await
}

/// Whether [`authorize`] would let `securable` be read, under a row filter or column mask too, asked without telling
/// the policy of a refusal.
pub(super) async fn reads(ctx: &AnalysisContext, b: &Bindings, securable: &Securable) -> bool {
    let asked = asked_privilege(ctx, securable, ctx.mode.read_privilege());
    b.under_definer
        || crate::analyzer::access::may_read(&*ctx.policy, &ctx.principal, securable, asked).await
}

/// [`reads`] of the table `ident`, as written and folded.
pub(super) async fn reads_table(ctx: &AnalysisContext, b: &Bindings, ident: &TableIdent) -> bool {
    let folded = fold(ident, ctx.conf.case_sensitive);
    reads(ctx, b, &Securable::Table(securable_ident(ident))).await
        && reads(ctx, b, &Securable::Table(securable_ident(&folded))).await
}

/// Refuses the read of `securable` unless the policy answered the same row filter and column masks for it and for each
/// of `spellings`, the other names it was asked under (E14).
pub(super) fn same_guard(
    ctx: &AnalysisContext,
    b: &Bindings,
    spellings: &[usize],
    securable: usize,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let guarded = b.policies.get(&securable);
    if spellings.iter().all(|i| b.policies.get(i) == guarded) {
        return Ok(());
    }
    let (refused, privilege) = &b.securables[securable];
    Err(AnalysisError::new(
        crate::analyzer::access::insufficient_permissions(&ctx.principal, refused, *privilege),
        origin,
    ))
}

/// `USAGE` on each secret scope in `scopes` (E12).
pub(super) async fn authorize_usage(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    scopes: &[String],
    origin: Origin,
) -> Result<(), AnalysisError> {
    for scope in scopes {
        let securable = Securable::Secret {
            scope: scope.clone(),
        };
        authorize_as(ctx, b, checked, securable, Privilege::Usage, origin).await?;
    }
    Ok(())
}

/// [`authorize`] for `privilege`.
pub(super) async fn authorize_as(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    checked: &mut Vec<(Securable, usize)>,
    securable: Securable,
    privilege: Privilege,
    origin: Origin,
) -> Result<usize, AnalysisError> {
    if let Some((_, i)) = checked
        .iter()
        .find(|(s, i)| *s == securable && b.securables[*i].1 == privilege)
    {
        return Ok(*i);
    }
    // A catalog table or view read under a definer view's text was asked of the view's owner
    // (paths, secret scopes and store options are still the principal's).
    if b.under_definer
        && matches!(securable, Securable::Table(_) | Securable::View(_))
        && matches!(privilege, Privilege::Select | Privilege::Browse)
    {
        b.securables.push((securable.clone(), privilege));
        let i = b.securables.len() - 1;
        b.definer_only.insert(i);
        checked.push((securable, i));
        return Ok(i);
    }
    // A policy that decides columns is asked only whether the schema may be seen here; the rows
    // are asked per referenced column once the query is resolved (`authorize_columns`).
    let asked = asked_privilege(ctx, &securable, privilege);
    let policy = crate::analyzer::access::authorize_read(
        &*ctx.policy,
        &ctx.principal,
        &securable,
        asked,
        privilege,
    )
    .await
    .map_err(|e| AnalysisError::new(e, origin))?;
    b.securables.push((securable.clone(), privilege));
    let i = b.securables.len() - 1;
    if let Some(policy) = policy {
        b.policies.insert(i, Arc::new(policy));
    }
    checked.push((securable, i));
    Ok(i)
}

/// The privilege [`authorize_as`] asks for `privilege` on `securable`: `Browse` for a table or
/// view read under a policy that decides columns.
pub(super) fn asked_privilege(
    ctx: &AnalysisContext,
    securable: &Securable,
    privilege: Privilege,
) -> Privilege {
    if privilege == Privilege::Select
        && matches!(securable, Securable::Table(_) | Securable::View(_))
        && ctx.policy.column_level()
    {
        Privilege::Browse
    } else {
        privilege
    }
}
