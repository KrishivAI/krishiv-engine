// SPDX-License-Identifier: Apache-2.0
//! Iceberg tables opened by their path: a `DataFrame` read `spark.read.format("iceberg").load(path)`
//! is, before Bind, the read of the table named by the qualified path in the internal catalog
//! [`PATH_CATALOG`], so it is bound, authorized (`Select` on the path) and planned as any other
//! catalog table is. A read written in SQL (``iceberg.`path` ``) stays as it is, for the refusal
//! that names it.
//!
//! The internal name is nobody's to write: a read of it that this pass did not make is refused.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivUnsupportedFeature,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource};

use crate::catalog_registry::PATH_CATALOG;

/// The format whose path reads this module rewrites.
const ICEBERG: &str = "iceberg";

/// Gives a path as written its qualified form (`file:/a/b`, `s3://bucket/a`).
pub(crate) type QualifyPath<'a> = dyn Fn(&str) -> Result<String, KrishivError> + 'a;

/// Whether `path` is a qualified table path, as [`QualifyPath`] writes it: `file:/a/b` or an
/// object store's URL, with no empty, `.` or `..` segment and no `#`.
pub(crate) fn is_qualified(path: &str) -> bool {
    let rest = if let Some(rest) = path.strip_prefix("file:/") {
        rest
    } else if let Some((scheme, rest)) = path.split_once("://") {
        if scheme.is_empty() || scheme.eq_ignore_ascii_case("file") {
            return false;
        }
        rest
    } else {
        return false;
    };
    !path.contains('#')
        && rest
            .trim_end_matches('/')
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
        && !rest.ends_with("//")
}

fn unsupported(feature: impl Into<String>) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}

/// `plan` with its `DataFrame` reads of Iceberg paths as reads of [`PATH_CATALOG`] tables. A plan
/// this function returned comes back unchanged.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a user schema, a `#` selector, a table name in place of a
/// path, several paths, and a read of [`PATH_CATALOG`] the query wrote itself;
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when no path is set; what `qualify` says.
pub(crate) fn rewrite(
    plan: &Arc<LogicalPlan>,
    qualify: &QualifyPath<'_>,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !needs_rewrite(plan) {
        return Ok(Arc::clone(plan));
    }
    rewrite_in(Arc::clone(plan), qualify)
}

/// Whether `p` is a read [`rewrite_in`] replaces or refuses.
fn concerns(p: &LogicalPlan) -> bool {
    match &p.node {
        PlanNode::Read(ReadSource::Files { format, .. }) => {
            names_internal(format)
                || (p.origin.sql.is_none() && format.eq_ignore_ascii_case(ICEBERG))
        }
        PlanNode::Read(ReadSource::Table { name, .. }) => names_path_catalog(name),
        _ => false,
    }
}

/// Whether SQL's run-on-files form (``format.`path` ``) names the internal catalog.
fn names_internal(format: &str) -> bool {
    format.eq_ignore_ascii_case(PATH_CATALOG)
}

fn names_path_catalog(name: &[String]) -> bool {
    name.len() > 1
        && name
            .first()
            .is_some_and(|c| c.eq_ignore_ascii_case(PATH_CATALOG))
}

fn rewrite_in(
    plan: Arc<LogicalPlan>,
    qualify: &QualifyPath<'_>,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.transform_down(&mut |p: Arc<LogicalPlan>| {
        let p = match &p.node {
            PlanNode::Read(ReadSource::Files { format, .. }) if names_internal(format) => {
                return Err(internal_name());
            }
            PlanNode::Read(ReadSource::Files {
                paths,
                options,
                schema,
                time_travel,
                ..
            }) if concerns(&p) => {
                if schema.is_some() {
                    return Err(unsupported(
                        "a user-specified schema for the iceberg data source",
                    ));
                }
                let (path, options) = table_path(paths, options)?;
                let source = ReadSource::Table {
                    name: vec![PATH_CATALOG.to_owned(), qualified(&path, qualify)?],
                    options,
                    time_travel: time_travel.clone(),
                };
                Arc::new(LogicalPlan::new(PlanNode::Read(source)).with_origin(p.origin))
            }
            PlanNode::Read(ReadSource::Table { name, .. })
                if names_path_catalog(name) && !is_own(&p, name) =>
            {
                return Err(internal_name());
            }
            _ => p,
        };
        p.map_expressions(|e| in_expr(e, qualify))
    })
}

fn internal_name() -> KrishivError {
    unsupported(format!(
        "a table name in the internal catalog {PATH_CATALOG}: read the path with \
         format(\"iceberg\").load(path)"
    ))
}

/// Whether a read of [`PATH_CATALOG`] has the form this pass gives it.
fn is_own(p: &LogicalPlan, name: &[String]) -> bool {
    p.origin.sql.is_none()
        && matches!(name, [catalog, path] if catalog == PATH_CATALOG && is_qualified(path))
}

/// How Iceberg names the table at the qualified path `path` (`PathIdentifier`): the parent directory,
/// without the `file:` of a local path, and the directory's own name.
pub(crate) fn relation(path: &str) -> [String; 2] {
    let shown = path.strip_prefix("file:").unwrap_or(path);
    let (parent, name) = shown.rsplit_once('/').unwrap_or(("", shown));
    [parent.to_owned(), name.to_owned()]
}

/// The one path of a read, and the read's options without it: the argument of `load`, or else the
/// `path` option.
fn table_path(
    paths: &[OptionValue],
    options: &BTreeMap<String, OptionValue>,
) -> Result<(String, BTreeMap<String, OptionValue>), KrishivError> {
    let mut options = options.clone();
    let key = options
        .keys()
        .find(|k| k.eq_ignore_ascii_case("path"))
        .cloned();
    let option = key.and_then(|k| options.remove(&k));
    let path = match paths {
        [] => option.as_ref(),
        [one] => Some(one),
        _ => return Err(unsupported("several paths in one iceberg read")),
    };
    let Some(path) = path else {
        return Err(no_path());
    };
    let Some(text) = path.as_plain() else {
        return Err(unsupported("an iceberg table path that holds a credential"));
    };
    if text.is_empty() {
        return Err(no_path());
    }
    Ok((text.to_owned(), options))
}

/// The error of an Iceberg read or write without a path: Iceberg's `Cannot open table: path is not set`
/// (`IcebergSource`, an `IllegalArgumentException`).
pub(crate) fn no_path() -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: String::new(),
        option: "path".to_owned(),
        format: ICEBERG.to_owned(),
        reason: "Cannot open table: path is not set".to_owned(),
    }
    .into()
}

/// Whether a URL that is not local has a segment that could name another place than it reads as.
pub(crate) fn has_way_out(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, rest)| {
        !scheme.eq_ignore_ascii_case("file")
            && rest
                .trim_end_matches('/')
                .split('/')
                .any(|segment| matches!(segment, "" | "." | "..") || segment.contains('%'))
    })
}

/// The name a table opened by `path` has in [`PATH_CATALOG`]: its qualified path, with no slash at the end.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a `#` selector, a table name in place of a path and a path that is not in
/// normal form once qualified; `qualify`'s errors.
pub(crate) fn qualified(path: &str, qualify: &QualifyPath<'_>) -> Result<String, KrishivError> {
    if path.contains('#') {
        return Err(unsupported(
            "a selector after # in the path of an iceberg table",
        ));
    }
    // Iceberg reads a text without a slash as a table name.
    if !path.contains('/') {
        return Err(unsupported(
            "a table name as the path of an iceberg table: use the table by its name",
        ));
    }
    // Qualifying a URL folds `..` and `//` away, so a URL with a way out goes to the catalog as
    // written, which refuses it.
    if has_way_out(path) {
        return Ok(path.trim_end_matches('/').to_owned());
    }
    let qualified = qualify(path)?;
    let trimmed = qualified.trim_end_matches('/');
    if !is_qualified(trimmed) {
        return Err(unsupported("this form of path for an iceberg table"));
    }
    Ok(trimmed.to_owned())
}

fn in_expr(e: Arc<Expr>, qualify: &QualifyPath<'_>) -> Result<Arc<Expr>, KrishivError> {
    // A node that several parents share is rewritten once.
    e.transform_up(&mut |e| {
        let ExprNode::Subquery { kind, plan } = &e.node else {
            return Ok(e);
        };
        let replaced = rewrite_in(Arc::clone(plan), qualify)?;
        if Arc::ptr_eq(&replaced, plan) {
            return Ok(e);
        }
        Ok(Arc::new(Expr {
            node: ExprNode::Subquery {
                kind: kind.clone(),
                plan: replaced,
            },
            origin: e.origin,
        }))
    })
}

/// Whether `plan` (subqueries included) holds a read this module changes: a cheap check before a
/// rebuild, which looks at each shared node once.
fn needs_rewrite(plan: &Arc<LogicalPlan>) -> bool {
    any_plan(plan, concerns)
}

/// Refuses a read of an Iceberg path when a declared catalog has the name [`PATH_CATALOG`], so there is no
/// path catalog: a path is never looked up in the user's catalog.
pub(crate) fn refuse_taken(plan: &Arc<LogicalPlan>) -> Result<(), KrishivError> {
    let reads_path = |p: &LogicalPlan| {
        p.origin.sql.is_none()
            && matches!(&p.node, PlanNode::Read(ReadSource::Files { format, .. })
                if format.eq_ignore_ascii_case(ICEBERG))
    };
    if any_plan(plan, reads_path) {
        return Err(unsupported(format!(
            "an iceberg table path while a declared catalog has the name {PATH_CATALOG}"
        )));
    }
    Ok(())
}

/// Whether `wanted` holds for `plan` or any plan under it.
fn any_plan(plan: &Arc<LogicalPlan>, wanted: impl Fn(&LogicalPlan) -> bool) -> bool {
    let mut plans = vec![Arc::clone(plan)];
    let mut seen_plans = HashSet::new();
    let mut seen_exprs = HashSet::new();
    while let Some(p) = plans.pop() {
        if !seen_plans.insert(Arc::as_ptr(&p)) {
            continue;
        }
        if wanted(&p) {
            return true;
        }
        if let PlanNode::WithCte { ctes, .. } = &p.node {
            plans.extend(ctes.iter().map(|c| Arc::clone(&c.plan)));
        }
        let mut exprs = Vec::new();
        p.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
        while let Some(e) = exprs.pop() {
            if !seen_exprs.insert(Arc::as_ptr(&e)) {
                continue;
            }
            if let ExprNode::Subquery { plan, .. } = &e.node {
                plans.push(Arc::clone(plan));
            }
            e.for_each_child(&mut |c| exprs.push(Arc::clone(c)));
        }
        p.for_each_child(&mut |c| plans.push(Arc::clone(c)));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(path: &[&str], options: &[(&str, &str)]) -> Arc<LogicalPlan> {
        let paths = path.iter().map(|p| OptionValue::from_user("path", *p));
        let options = options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)));
        Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::files(
            "ICEBERG",
            paths.collect(),
            options.collect(),
        ))))
    }

    fn run(plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
        rewrite(plan, &|p| Ok(format!("file:{p}")))
    }

    fn name(plan: &LogicalPlan) -> (Vec<String>, usize) {
        match &plan.node {
            PlanNode::Read(ReadSource::Table { name, options, .. }) => {
                (name.clone(), options.len())
            }
            other => panic!("not a table read: {other:?}"),
        }
    }

    #[test]
    fn a_path_read_becomes_a_read_of_the_path_catalog() {
        let want = vec![PATH_CATALOG.to_owned(), "file:/w/t".to_owned()];
        let loaded = run(&read(&["/w/t/"], &[("split-size", "1")])).unwrap();
        assert_eq!(name(&loaded), (want.clone(), 1));
        // The option is the path of a `load()` without one, in any letter case, and goes.
        let option = run(&read(&[], &[("PATH", "/w/t")])).unwrap();
        assert_eq!(name(&option), (want, 0));
        // A plan that was rewritten stays.
        assert!(
            Arc::ptr_eq(&run(&loaded).unwrap(), &loaded) || name(&run(&loaded).unwrap()).1 == 1
        );
    }

    #[test]
    fn what_is_no_plain_path_is_refused() {
        for (paths, class) in [
            (vec![], "KRISHIV_INVALID_FORMAT_OPTION_VALUE"),
            (vec![""], "KRISHIV_INVALID_FORMAT_OPTION_VALUE"),
            (vec!["/a/t", "/b/t"], "KRISHIV_UNSUPPORTED_FEATURE"),
            (vec!["/a/t#snapshots"], "KRISHIV_UNSUPPORTED_FEATURE"),
            (vec!["db.t"], "KRISHIV_UNSUPPORTED_FEATURE"),
            (vec!["/a/../t"], "KRISHIV_UNSUPPORTED_FEATURE"),
        ] {
            let e = run(&read(&paths, &[])).unwrap_err();
            assert_eq!(e.error_class().name(), class, "{paths:?}");
        }
    }

    #[test]
    fn the_internal_name_is_not_the_users_to_write() {
        for parts in [
            vec!["default_iceberg", "db", "t"],
            vec!["Default_Iceberg", "file:/w/t"],
            vec!["default_iceberg", "file:/w/../t"],
        ] {
            let parts = parts.into_iter().map(str::to_owned).collect();
            let plan = Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::table(
                parts,
                BTreeMap::new(),
            ))));
            let e = run(&plan).unwrap_err();
            assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        }
    }

    #[test]
    fn a_qualified_path_has_whole_segments_only() {
        for good in ["file:/a/b", "s3://bucket/a/b", "abfss://c@a.host/t"] {
            assert!(is_qualified(good), "{good}");
        }
        for bad in [
            "/a/b",
            "a",
            "file:///a/b",
            "file:/a//b",
            "file:/a/./b",
            "file:/a/..",
            "s3:///a",
            "s3://b/../c",
            "file:/a#files",
            "file:/",
        ] {
            assert!(!is_qualified(bad), "{bad}");
        }
    }
}
