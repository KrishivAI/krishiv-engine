// SPDX-License-Identifier: Apache-2.0
//! The policy questions of Bind: who may read a table, a view or a secret scope, and under which name.

use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};

use crate::analyzer::{
    AnalysisContext, AnalysisError, Catalog, NameForm, Privilege, Securable, TableIdent, TableMeta,
};
use crate::{Origin, TableRead};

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

/// Whether `base` can be what `ident` names only through one of its metadata tables, as `t` for `t.files.branch_x`.
fn only_derived(ident: &TableIdent, base: &TableIdent) -> bool {
    base.namespace.len() + 1 < ident.namespace.len()
}

/// Whether the metadata tables of `base` may be read: [`reads_table`], and the whole table without a row filter or a
/// column mask, which Resolve and a policy that decides columns refuse only later, in the words of `base`.
async fn reads_derived(ctx: &AnalysisContext, b: &Bindings, base: &TableIdent) -> bool {
    if !reads_table(ctx, b, base).await {
        return false;
    }
    if b.under_definer {
        return true;
    }
    let select = ctx.mode.read_privilege() == Privilege::Select;
    for ident in [base.clone(), fold(base, ctx.conf.case_sensitive)] {
        let table = Securable::Table(securable_ident(&ident));
        let whole = crate::analyzer::access::authorize_quietly(
            &*ctx.policy,
            &ctx.principal,
            &table,
            Privilege::Select,
        );
        // A filter or a mask is `KRISHIV_UNSUPPORTED_FEATURE` there. A metadata analysis needs no `Select`.
        if let Err(e) = whole.await
            && (select || e.error_class() == ErrorClass::KrishivUnsupportedFeature)
        {
            return false;
        }
    }
    true
}

/// Whether `ident` may be read as a version or a metadata table of `base`, as far as its spelling tells which.
pub(super) async fn reads_as(
    ctx: &AnalysisContext,
    b: &Bindings,
    ident: &TableIdent,
    base: &TableIdent,
) -> bool {
    if only_derived(ident, base) {
        reads_derived(ctx, b, base).await
    } else {
        reads_table(ctx, b, base).await
    }
}

/// Refuses `ident` when it names a metadata table of `base` (`derived`: the catalog said so) that may not be read: in
/// the words of `refused`, the name as written when the policy refuses it, so that a table of that name is refused
/// alike.
pub(super) async fn refuse_derived(
    ctx: &AnalysisContext,
    b: &Bindings,
    (ident, derived): (&TableIdent, bool),
    base: &TableIdent,
    refused: Option<&Securable>,
    origin: Origin,
) -> Result<(), AnalysisError> {
    // A `base` that is refused itself is left to `authorize`.
    if !(derived || only_derived(ident, base))
        || reads_derived(ctx, b, base).await
        || (refused.is_none() && !reads_table(ctx, b, base).await)
    {
        return Ok(());
    }
    let table = Securable::Table(securable_ident(base));
    let (table, privilege) = (refused.unwrap_or(&table), ctx.mode.read_privilege());
    ctx.policy.denied(&ctx.principal, table, privilege);
    Err(AnalysisError::new(
        crate::analyzer::access::insufficient_permissions(&ctx.principal, table, privilege),
        origin,
    ))
}

/// What a catalog's answer for a name tells of.
pub(super) struct Told {
    /// A table the name is a version or a metadata table of, not a table of that name.
    pub(super) of_base: bool,
    /// A metadata table.
    pub(super) derived: bool,
}

/// What `loaded`, `catalog`'s answer for `ident`, tells of. `refused`: the policy refuses the name as written or folded,
/// so an answer without a table, or without the version `read` asks for, must not tell that a table of that name
/// exists: the current version of both names is looked for.
pub(super) async fn told(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    loaded: &Result<Option<TableMeta>, KrishivError>,
    read: &TableRead,
    form: NameForm,
    refused: bool,
) -> Told {
    // `None` when neither a table nor a failure answers.
    let tells = |loaded: &Result<Option<TableMeta>, KrishivError>| match loaded {
        Ok(Some(m)) => Some(Told {
            of_base: m.ident.namespace.len() < ident.namespace.len(),
            derived: m.canonical.metadata_table().is_some(),
        }),
        Ok(None) => None,
        // Names what the table lacks: only for who may read the table.
        Err(e) if e.error_class() == ErrorClass::KrishivTimeTravelNotFound => None,
        Err(_) => Some(Told {
            of_base: false,
            derived: false,
        }),
    };
    if let Some(told) = tells(loaded) {
        return told;
    }
    if refused {
        let folded = fold(ident, form.case_sensitive);
        let names = [
            (ident, *read != TableRead::Current),
            (&folded, folded != *ident),
        ];
        for (name, _) in names.into_iter().filter(|(_, other)| *other) {
            let current = catalog.load_table(name, TableRead::Current, form).await;
            if let Some(told) = tells(&current) {
                return told;
            }
        }
    }
    // The table told of is asked about, and refused in the words of a version it has.
    Told {
        of_base: true,
        derived: false,
    }
}

/// Refuses the read of `securable` unless the policy answered the same row filter and column masks for it and for each
/// of `spellings`, the other names it was asked under (E14). The refusal names `refused`, the name as written when the
/// policy refuses it, else `securable`.
pub(super) fn same_guard(
    ctx: &AnalysisContext,
    b: &Bindings,
    spellings: &[usize],
    securable: usize,
    refused: Option<&Securable>,
    origin: Origin,
) -> Result<(), AnalysisError> {
    let guarded = b.policies.get(&securable);
    if spellings.iter().all(|i| b.policies.get(i) == guarded) {
        return Ok(());
    }
    let (table, privilege) = &b.securables[securable];
    let table = refused.unwrap_or(table);
    Err(AnalysisError::new(
        crate::analyzer::access::insufficient_permissions(&ctx.principal, table, *privilege),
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
