// SPDX-License-Identifier: Apache-2.0
//! `INSERT` into a file-backed temporary view (`CREATE TEMPORARY VIEW v USING parquet OPTIONS
//! (path 'p')`, and a view of a plain file read made by a `DataFrame`): the view stands for its folder,
//! so the rows are written there, as Spark's `InsertIntoHadoopFsRelationCommand` does for a
//! `LogicalRelation` without a catalog table.
//!
//! What Spark does with each statement is recorded in
//! `tests/fixtures/spark-<version>/insert-temp-view.json`. Its errors name such a target
//! `` `unknown` `` ([`UNKNOWN`]), a view of a query stays `EXPECT_TABLE_NOT_VIEW`, a view with no or
//! several paths is `UNSUPPORTED_INSERT.MULTI_PATH`, and a static overwrite of the folder the query
//! reads is `UNSUPPORTED_OVERWRITE.PATH`.

use krishiv_plan::{AttrId, ExprNode, Literal, LogicalPlan, PlanNode, ReadSource, ResolvedExpr};
use krishiv_types::{StructField, StructType};

use super::*;
use crate::catalog::TempTable;

/// The name Spark's errors give a write target that has no catalog table.
pub(super) const UNKNOWN: &str = "`unknown`";

/// The formats a temporary view can be written through; any other keeps the refusal of a view.
const WRITABLE: [&str; 5] = ["parquet", "csv", "json", "orc", "text"];

/// What an `INSERT` writes: a table, or the folder of a file-backed temporary view.
pub(super) struct Target {
    /// The table, or for a view the table its folder stands for (no namespace, in no catalog).
    pub(super) table: Arc<CatalogTable>,
    /// The name delta-spark's errors give a Delta table by path.
    pub(super) delta_name: Option<String>,
    /// Set when the target is a file-backed temporary view.
    pub(super) view: Option<FileView>,
    /// The declared catalogs' tables that earlier clauses of a multi-table insert write, each by its
    /// full name; set for the check of a clause only.
    pub(super) written_before: Vec<Vec<String>>,
}

/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a target that has no catalog table.
pub(super) fn unknown_operation(operation: &str) -> KrishivError {
    krishiv_common::error::UnsupportedFeatureTableOperation {
        table_name: UNKNOWN.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

/// The one source `plan` returns unchanged, with its output attributes: a scan below only aliases,
/// `WHERE true` and projections of every column in order. Spark's optimizer drops those before it looks
/// for the table of a row-level statement, so a view of anything else has no table.
///
/// A stored view casts each column to the type it was created with; a cast to the type the column has is
/// dropped as well.
fn bare_table(plan: &LogicalPlan) -> Option<(&ReadSource, Vec<AttrId>)> {
    match &plan.node {
        PlanNode::Scan(scan) => Some((&scan.source, scan.output.iter().map(|c| c.id).collect())),
        PlanNode::SubqueryAlias { input, columns, .. } if columns.is_empty() => bare_table(input),
        PlanNode::Filter { input, predicate } => {
            matches!(predicate.node, ExprNode::Literal(Literal::Boolean(true)))
                .then(|| bare_table(input))
                .flatten()
        }
        PlanNode::Project { input, exprs } => {
            let (source, ids) = bare_table(input)?;
            if exprs.len() != ids.len() {
                return None;
            }
            let output = exprs
                .iter()
                .zip(ids)
                .map(|(expr, id)| match uncast(&expr.node) {
                    ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == id => Some(id),
                    // `id AS id` is dropped too; a new name is kept.
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                        match uncast(&expr.node) {
                            ExprNode::Resolved(ResolvedExpr::Column(c))
                                if c.id == id && c.name == output.name =>
                            {
                                Some(output.id)
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            Some((source, output))
        }
        _ => None,
    }
}

/// The catalog key of the datasource view `name`, and how "already exists" names it.
pub(super) fn datasource_view_key(
    name: &str,
    global: bool,
    case_sensitive: bool,
) -> (String, String) {
    if global {
        (
            crate::catalog::global_key(name),
            crate::catalog::taken_global_name(name, case_sensitive),
        )
    } else {
        (name.to_owned(), format!("`{name}`"))
    }
}

/// `CREATE GLOBAL TEMPORARY VIEW .. USING`: a view over the read of its files.
pub(super) fn global_files_view(source: ReadSource, columns: Vec<TableColumn>) -> TempTable {
    TempTable::sql_view(
        Arc::new(LogicalPlan::new(PlanNode::Read(source))),
        columns,
        None,
        krishiv_types::Collation::UTF8_BINARY,
    )
}

/// `node` without a cast of a column to its own type.
fn uncast(node: &ExprNode) -> &ExprNode {
    match node {
        ExprNode::Cast { expr, to, .. } => match &expr.node {
            inner @ ExprNode::Resolved(ResolvedExpr::Column(c)) if c.data_type == *to => inner,
            _ => node,
        },
        _ => node,
    }
}

impl Target {
    /// A table of the catalog.
    pub(super) fn table(table: Arc<CatalogTable>) -> Self {
        Self {
            table,
            delta_name: None,
            view: None,
            written_before: Vec::new(),
        }
    }
}

/// The folders of a file-backed temporary view.
pub(super) struct FileView {
    /// The qualified root paths, each glob replaced by the paths it matches.
    roots: Vec<String>,
}

impl FileView {
    /// `UNSUPPORTED_INSERT.MULTI_PATH` unless the view has exactly one path.
    pub(super) fn single_root(&self) -> Result<&str, KrishivError> {
        match self.roots.as_slice() {
            [root] => Ok(root),
            roots => Err(krishiv_common::error::UnsupportedInsertMultiPath {
                paths: format!("[{}]", roots.join(",")),
            }
            .into()),
        }
    }
}

impl Session {
    /// The session's temporary or global temporary view `name`.
    fn temp_view(&self, name: &TableName, env: &QueryEnv) -> Option<Arc<TempTable>> {
        let key = if self.temp_entry_of(name, env) {
            name.name.clone()
        } else if self.global_entry_of(name, env) {
            crate::catalog::global_key(&name.name)
        } else {
            return None;
        };
        self.state
            .catalog
            .get(&key, env.analysis.conf.case_sensitive)
    }

    /// The files the temporary view `name` stands for and its columns: a view `USING` a file format, or
    /// over a DataFrame that only reads files.
    pub(super) fn file_view_entry(
        &self,
        name: &TableName,
        env: &QueryEnv,
    ) -> Option<(ReadSource, Vec<TableColumn>)> {
        let entry = self.temp_view(name, env)?;
        let (source, columns) = match entry.as_ref() {
            TempTable::Files {
                source,
                columns,
                permanent: false,
                ..
            } => (source, columns),
            // A global view over a frame keeps the frame's plan.
            TempTable::View {
                plan,
                columns,
                binding: None,
                ..
            } => match &plan.node {
                PlanNode::Read(source) => (source, columns),
                // `createGlobalTempView` keeps the analyzed plan.
                PlanNode::Scan(scan) => (&scan.source, columns),
                _ => return None,
            },
            _ => return None,
        };
        let ReadSource::Files { format, .. } = source else {
            return None;
        };
        WRITABLE
            .iter()
            .any(|f| format.eq_ignore_ascii_case(f))
            .then(|| (source.clone(), columns.clone()))
    }

    /// Whether `name` is a temporary view over a DataFrame: Spark meets the frame's plan in place of a
    /// view, so writes are refused for what the plan is, not for being a view.
    pub(super) fn frame_view_entry(&self, name: &TableName, env: &QueryEnv) -> bool {
        self.temp_view(name, env)
            .is_some_and(|entry| matches!(entry.as_ref(), TempTable::View { binding: None, .. }))
    }

    /// Spark's refusal of a row-level `operation` on the view `name`: it names the table when the
    /// view is one whole table ([`bare_table`]), else no table. `None` for a target that is no view, and
    /// for a `DELETE` from any other view (Spark fails there with an internal error; the caller's own
    /// refusal stands).
    pub(super) async fn row_level_view_refusal(
        &self,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Option<KrishivError>, KrishivError> {
        let temporary = self.temp_view(name, env).is_some();
        let stored_view = !temporary
            && !name.session_view
            && self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .and_then(|t| t.view.clone())
                .is_some_and(|v| !v.is_metric());
        if !temporary && !stored_view {
            return Ok(None);
        }
        let shown = if temporary {
            name.written.clone()
        } else {
            name.quoted()
        };
        let frame = self.table(&shown);
        let analysis = Box::pin(frame.analysis()).await?;
        // A definer's view does not tell its reader which tables it reads.
        let hidden = self
            .authorize_shown_definer_reads(&analysis.analyzed)
            .await
            .is_err();
        let table =
            bare_table(analysis.analyzed.plan.root()).and_then(|(source, _)| match source {
                ReadSource::Table { name, .. } => match name.as_slice() {
                    [.., namespace, table] => self
                        .state
                        .catalog
                        .store
                        .table(namespace, table)
                        .map(|t| crate::partitions::table_sql_id(&t)),
                    _ => None,
                },
                _ => None,
            });
        Ok(match table {
            Some(_) if hidden => None,
            Some(table_name) => Some(
                krishiv_common::error::UnsupportedFeatureTableOperation {
                    table_name,
                    operation: operation.to_owned(),
                }
                .into(),
            ),
            None if operation == "DELETE" => None,
            None => Some(unknown_operation(operation)),
        })
    }

    /// The write target `name` stands for when it is a file-backed temporary view. `Modify` on
    /// every folder is asked here, before anything about them is reported.
    pub(super) async fn file_view_target(
        &self,
        name: &TableName,
        env: &QueryEnv,
    ) -> Result<Option<Target>, KrishivError> {
        let Some(entry) = self.file_view_entry(name, env) else {
            return Ok(None);
        };
        let (
            ReadSource::Files {
                format,
                paths,
                options,
                schema,
                ..
            },
            columns,
        ) = &entry
        else {
            return Ok(None);
        };
        let mut plain = BTreeMap::new();
        for (key, value) in options {
            let Some(value) = value.as_plain() else {
                return Err(unsupported(
                    "INSERT into a temporary view with a secret option",
                ));
            };
            if !key.eq_ignore_ascii_case("path") {
                plain.insert(key.clone(), value.to_owned());
            }
        }
        // Nothing is inferred: an empty folder is written like any other.
        let schema = schema.clone().unwrap_or_else(|| {
            StructType::new(
                columns
                    .iter()
                    .map(|c| StructField::new(c.name.clone(), c.data_type.clone(), c.nullable)),
            )
        });
        let mut roots = Vec::new();
        for path in paths {
            let Some(text) = path.as_plain() else {
                return Err(unsupported(
                    "INSERT into a temporary view with a secret path",
                ));
            };
            let found = if krishiv_io::partition::glob::has_glob(text) {
                match self
                    .glob_roots(format, path, options, Some(&schema), env)
                    .await
                {
                    Ok(found) => found,
                    Err(e) => {
                        // What the listing found out is told only to who may write there.
                        let (prefix, _) = split_glob(text);
                        let prefix = self.qualify_path(prefix)?;
                        self.authorize_view_root(&prefix).await?;
                        return Err(e);
                    }
                }
            } else {
                vec![trimmed(self.qualify_path(text)?)]
            };
            for root in found {
                self.authorize_view_root(&root).await?;
                if !roots.contains(&root) {
                    roots.push(root);
                }
            }
        }
        let partition_columns = if roots.is_empty() {
            Vec::new()
        } else {
            let listing = env
                .catalog
                .view_listing(format, paths, options, Some(&schema))
                .await?;
            listing
                .partition_columns
                .iter()
                .filter_map(|p| {
                    columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(p.name()))
                        .map(|c| c.name.clone())
                })
                .collect()
        };
        let location = match roots.as_slice() {
            [root] => match root.strip_prefix("file:") {
                Some(local) => krishiv_exec::files::native_path(local),
                None => PathBuf::from(root),
            },
            _ => PathBuf::new(),
        };
        let table = CatalogTable {
            namespace: String::new(),
            name: "unknown".to_owned(),
            managed: false,
            provider: format.to_ascii_lowercase(),
            provider_written: format.clone(),
            location,
            columns: columns
                .iter()
                .map(|c| {
                    let mut column =
                        StoreColumn::plain(c.name.clone(), c.data_type.clone(), c.nullable);
                    column.char_varchar.clone_from(&c.char_varchar);
                    column
                })
                .collect(),
            options: plain,
            properties: BTreeMap::new(),
            comment: None,
            created_ms: 0,
            root: PathBuf::new(),
            view: None,
            layout: TableLayout {
                partition_columns,
                ..TableLayout::default()
            },
            column_stats: BTreeMap::new(),
            collation: None,
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        Ok(Some(Target {
            table: Arc::new(table),
            delta_name: None,
            view: Some(FileView { roots }),
            written_before: Vec::new(),
        }))
    }

    async fn authorize_view_root(&self, root: &str) -> Result<(), KrishivError> {
        self.authorize_qualified_root(root, &[Privilege::Modify], StatementClass::Write)
            .await
    }

    /// Asks `privileges` on the already qualified root `qualified` of a table or view: a `file:`
    /// root through [`Self::authorize_path`] (links resolved), an object-store root as its
    /// qualified path.
    pub(super) async fn authorize_qualified_root(
        &self,
        qualified: &str,
        privileges: &[Privilege],
        class: StatementClass,
    ) -> Result<(), KrishivError> {
        match qualified.strip_prefix("file:") {
            Some(local) => {
                self.authorize_path(&krishiv_exec::files::native_path(local), privileges, class)
                    .await?;
            }
            None => {
                let securable =
                    Securable::Path(OptionValue::from_user("path", qualified.to_owned()));
                self.authorize_securable(&securable, privileges, class)
                    .await?;
            }
        }
        Ok(())
    }

    /// The qualified paths the glob `path` matches, in the listing's order.
    async fn glob_roots(
        &self,
        format: &str,
        path: &OptionValue,
        options: &BTreeMap<String, OptionValue>,
        schema: Option<&StructType>,
        env: &QueryEnv,
    ) -> Result<Vec<String>, KrishivError> {
        let text = path.as_plain().unwrap_or_default();
        let (prefix, rest) = split_glob(text);
        let glob = krishiv_io::partition::glob::Glob::parse(rest)
            .map_err(|e| unsupported(&format!("the glob pattern {text}: {e}")))?;
        let prefix = trimmed(self.qualify_path(prefix)?);
        let depth = key_depth(&prefix);
        let listing = env
            .catalog
            .view_listing(format, std::slice::from_ref(path), options, schema)
            .await?;
        let mut roots: Vec<String> = Vec::new();
        for file in listing.files.iter() {
            let parts: Vec<String> = file
                .path
                .parts()
                .skip(depth)
                .map(|p| p.as_ref().to_owned())
                .collect();
            let names: Vec<&str> = parts.iter().map(String::as_str).collect();
            let Some(n) = (1..=names.len()).find(|n| glob.matches(&names[..*n])) else {
                continue;
            };
            let root = format!("{}/{}", prefix.trim_end_matches('/'), names[..n].join("/"));
            if !roots.contains(&root) {
                roots.push(root);
            }
        }
        Ok(roots)
    }

    /// `UNSUPPORTED_OVERWRITE.PATH` when the analyzed `plan` reads the folder `root`, by path or
    /// through a view or table (Spark's `verifyNotReadPath`: the root paths of the relations are
    /// compared, so a read of a folder below or above it is none).
    pub(super) async fn refuse_overwrite_of_read_path(
        &self,
        plan: &krishiv_plan::LogicalPlan,
        root: &str,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        for source in crate::catalog::scan_sources(plan) {
            if self
                .source_roots(source, env)
                .await?
                .iter()
                .any(|r| r == root)
            {
                return Err(krishiv_common::error::UnsupportedOverwritePath {
                    path: root.to_owned(),
                }
                .into());
            }
        }
        Ok(())
    }

    /// The qualified root paths `source` reads: none for what is not files.
    async fn source_roots(
        &self,
        source: &ReadSource,
        env: &QueryEnv,
    ) -> Result<Vec<String>, KrishivError> {
        let entry;
        let source = match source {
            ReadSource::Table { name: parts, .. } => {
                let (key, stored) = match parts.as_slice() {
                    [name] => (Some(name.clone()), Some((crate::catalog::NAMESPACE, name))),
                    [.., ns, name] if ns.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) => {
                        (Some(crate::catalog::global_key(name)), None)
                    }
                    [ns, name] if ns.eq_ignore_ascii_case("session") => {
                        (Some(name.clone()), Some((ns.as_str(), name)))
                    }
                    // How the analyzer names a temporary table over files: marked, or as a table of
                    // the default namespace that no stored table has.
                    [.., ns, name]
                        if ns == krishiv_plan::SHADOWING_TEMPORARY_NAMESPACE
                            || ns == krishiv_plan::TEMPORARY_TABLE_PART
                            || (ns == crate::catalog::NAMESPACE
                                && self.state.catalog.store.table(ns, name).is_none()) =>
                    {
                        (Some(name.clone()), None)
                    }
                    [.., ns, name] => (None, Some((ns.as_str(), name))),
                    [] => return Ok(Vec::new()),
                };
                let found = key.and_then(|key| {
                    self.state
                        .catalog
                        .get(&key, env.analysis.conf.case_sensitive)
                });
                match (found, stored) {
                    (Some(found), _) => {
                        entry = found;
                        match entry.as_ref() {
                            TempTable::Files { source, .. } => source,
                            _ => return Ok(Vec::new()),
                        }
                    }
                    (None, Some((ns, name))) => {
                        return match self.state.catalog.store.table(ns, name) {
                            Some(t) if t.view.is_none() => {
                                let location = t.location.display().to_string();
                                Ok(vec![trimmed(self.qualify_path(&location)?)])
                            }
                            _ => Ok(Vec::new()),
                        };
                    }
                    (None, None) => return Ok(Vec::new()),
                }
            }
            other => other,
        };
        let ReadSource::Files {
            format,
            paths,
            options,
            schema,
            ..
        } = source
        else {
            return Ok(Vec::new());
        };
        let mut roots = Vec::new();
        for path in paths {
            match path.as_plain() {
                Some(text) if krishiv_io::partition::glob::has_glob(text) => {
                    roots.extend(
                        self.glob_roots(format, path, options, schema.as_ref(), env)
                            .await?,
                    );
                }
                Some(text) => roots.push(trimmed(self.qualify_path(text)?)),
                None => {}
            }
        }
        Ok(roots)
    }
}

/// `text` without its trailing separators.
fn trimmed(text: String) -> String {
    let end = text.trim_end_matches('/').len();
    if end == 0 || text[..end].ends_with(':') {
        return text;
    }
    text[..end].to_owned()
}

/// The folder a glob is under (up to its last separator before the first pattern character), and the pattern.
fn split_glob(text: &str) -> (&str, &str) {
    let first = text.find(['*', '?', '[', '{']).unwrap_or(text.len());
    text.split_at(text[..first].rfind('/').map_or(0, |i| i + 1))
}

/// How many parts of a listed file's store key the qualified path `prefix` covers: every part of a
/// `file:` path, those after the bucket of any other.
fn key_depth(prefix: &str) -> usize {
    let (path, bucket) = match prefix.split_once("://") {
        Some((_, rest)) => (rest, 1),
        None => (prefix.strip_prefix("file:").unwrap_or(prefix), 0),
    };
    path.split('/')
        .filter(|p| !p.is_empty())
        .count()
        .saturating_sub(bucket)
}

#[cfg(test)]
mod tests {
    use super::{key_depth, split_glob, trimmed};

    #[test]
    fn a_glob_splits_at_its_last_plain_folder() {
        assert_eq!(split_glob("/a/b*/c"), ("/a/", "b*/c"));
        assert_eq!(split_glob("s3://k/{a,b}"), ("s3://k/", "{a,b}"));
        assert_eq!(split_glob("*"), ("", "*"));
    }

    #[test]
    fn a_store_key_starts_after_the_bucket() {
        assert_eq!(key_depth("file:/a/b"), 2);
        assert_eq!(key_depth("file:/"), 0);
        assert_eq!(key_depth("s3://bucket/a/b"), 2);
        assert_eq!(key_depth("s3://bucket"), 0);
    }

    #[test]
    fn a_root_keeps_its_own_separator() {
        assert_eq!(trimmed("file:/a/".to_owned()), "file:/a");
        assert_eq!(trimmed("file:/".to_owned()), "file:/");
    }
}
