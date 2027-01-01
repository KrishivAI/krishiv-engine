// SPDX-License-Identifier: Apache-2.0
//! `INSERT INTO|OVERWRITE` into a declared catalog's table (W1 step 2, design
//! `0.4-commit-protocol` §12.2). The name resolves as a read of it does: a first part naming a
//! declared catalog the session sees, or a name under a declared current catalog (`USE cat.ns`).
//! The rows are matched to the table's columns as for any table ([`Session::insert_rows`]), then
//! one query writes them into the table's own writer: the target is loaded in that query's
//! analysis, so the worker's resolver finds the provider opened for it, as a scan's.
//!
//! Spark's `TableCapabilityCheck` decides before anything runs: an append needs `BATCH_WRITE`,
//! an overwrite `TRUNCATE` or `OVERWRITE_BY_FILTER` (`UNSUPPORTED_FEATURE.TABLE_OPERATION`).
//! The DataFrame writers that stand for an `INSERT` take the same path: `insertInto` (by
//! position), `writeTo(..).append()` and an append `saveAsTable` (by name, Spark's
//! `AppendData.byName`), `writeTo(..).overwritePartitions()` and `.overwrite(condition)` (by
//! name). An overwrite is dynamic ([`WriteMode::OverwriteDynamic`]) when the configuration says
//! so, partitioned table or not, and `overwritePartitions()` always is; a provider that does not
//! tell its partitioning is refused. A static overwrite replaces all rows, or those of its static
//! `PARTITION` values ([`static_condition`]), `REPLACE WHERE` and `overwrite` those of their
//! condition ([`WriteMode::OverwriteByFilter`]). Not here yet: `REPLACE ON|USING`, a multi-table
//! insert, a writer's create (an append `saveAsTable` of a missing table included),
//! replace or overwrite `saveAsTable`.
//!
//! A table without the capability is refused with Spark's error; a WARN line on
//! `krishiv::catalog` names the catalog's `option.write` (design `0.4-commit-protocol` §12.2).

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::config::Config;
use krishiv_common::error::{
    IncompatibleTableChangeAfterAnalysisColumnsMismatch, KrishivError,
    KrishivMvTableMetadataUnsupported, TableOrViewNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::mv_table::MvTarget;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_plan::analyzer::{
    NameForm, Privilege, Securable, TableColumn, TableIdent, TableMeta, authorize,
};
use krishiv_plan::{
    BoundColumn, Canonical, ReadSource, Scan, TableRead, TimeTravel, WriteBranchRequest,
};
use krishiv_sql::ast::DdlName;
use krishiv_types::{DataType, StructField};

use super::{TableName, unsupported};
use crate::access::{WriteTargetPolicy, audit};
use crate::catalog::CATALOG;
use crate::catalog_registry::DeclaredKey;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// What a write does with the rows a declared table has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeclaredMode<'a> {
    /// Keeps them.
    Append,
    /// `INSERT OVERWRITE`: replaces all of them, or the partitions the new rows reach when
    /// `spark.sql.sources.partitionOverwriteMode` is `dynamic`.
    Overwrite,
    /// `writeTo(..).overwritePartitions()`: replaces the partitions the new rows reach.
    OverwritePartitions,
    /// `INSERT .. REPLACE WHERE` and `writeTo(..).overwrite(condition)`: replaces the rows this
    /// condition selects, whatever the configuration says. The new rows need not match it.
    Replace(&'a str),
}

/// The condition `INSERT OVERWRITE .. PARTITION (k = v, ..)` replaces the rows of, as SQL text.
/// Each value is a literal of its column's type: a cast in the filter would not translate to the
/// table's own. With `escaped_strings` (`spark.sql.parser.escapedStringLiterals`) a literal is
/// read as written, so a value is not escaped, and one that cannot be quoted so is refused.
fn static_condition(
    columns: &[TableColumn],
    statics: &[(String, String)],
    escaped_strings: bool,
) -> Result<String, KrishivError> {
    let mut parts = Vec::with_capacity(statics.len());
    for (key, value) in statics {
        let name = format!("`{}`", key.replace('`', "``"));
        let Some(value) = crate::partitions::static_value(value) else {
            parts.push(format!("{name} IS NULL"));
            continue;
        };
        let text = || {
            if !escaped_strings {
                let value = value.replace('\\', "\\\\").replace('\'', "\\'");
                return Ok(format!("'{value}'"));
            }
            if value.contains('\'') || value.ends_with('\\') {
                return Err(unsupported(
                    "a value holding a quote or backslash under \
                     spark.sql.parser.escapedStringLiterals",
                ));
            }
            Ok(format!("'{value}'"))
        };
        let data_type = columns
            .iter()
            .find(|c| c.name == *key)
            .map(|c| &c.data_type);
        let literal = match data_type {
            Some(DataType::String) => text()?,
            Some(DataType::Boolean | DataType::Integer) => value.to_owned(),
            Some(DataType::Byte) => format!("{value}Y"),
            Some(DataType::Short) => format!("{value}S"),
            Some(DataType::Long) => format!("{value}L"),
            Some(DataType::Decimal(_)) => format!("{value}BD"),
            Some(DataType::Date) => format!("DATE {}", text()?),
            Some(DataType::Timestamp) => format!("TIMESTAMP {}", text()?),
            Some(DataType::TimestampNtz) => format!("TIMESTAMP_NTZ {}", text()?),
            _ => {
                return Err(unsupported(
                    "INSERT OVERWRITE ... PARTITION with a static value of this column type",
                ));
            }
        };
        parts.push(format!("{name} = {literal}"));
    }
    Ok(parts.join(" AND "))
}

/// Iceberg's write option that names the branch a write goes to.
const BRANCH_OPTION: &str = "branch";
/// Iceberg's session setting for the branch of a write-audit-publish write.
const WAP_BRANCH_CONF: &str = "spark.wap.branch";
/// Iceberg's session setting for the id of a staged write.
const WAP_ID_CONF: &str = "spark.wap.id";

/// The branch the session reads and writes in place of `main` (`spark.wap.branch`), on the tables
/// that enable it.
pub(crate) fn wap_branch(conf: &Config) -> Option<Arc<str>> {
    crate::conf::get(conf, WAP_BRANCH_CONF).map(Arc::from)
}

/// The branch settings of a write: the option [`BRANCH_OPTION`] (any letter case), taken out of
/// `options`, and the session's write-audit-publish settings, which only a table with
/// `write.wap.enabled` follows.
pub(super) fn write_branch(
    options: &mut BTreeMap<String, String>,
    conf: &Config,
) -> WriteBranchRequest {
    let key = options
        .keys()
        .find(|k| k.eq_ignore_ascii_case(BRANCH_OPTION))
        .cloned();
    WriteBranchRequest {
        option: key.and_then(|k| options.remove(&k)),
        wap_branch: crate::conf::get(conf, WAP_BRANCH_CONF),
        wap_id: crate::conf::get(conf, WAP_ID_CONF),
    }
}

/// Refuses a write whose name selects a fixed version (`t.tag_x`, `t.snapshot_id_1`): only the
/// table's current state and a branch take one.
fn refuse_version_target(meta: &TableMeta) -> Result<(), KrishivError> {
    match meta.canonical {
        Canonical::Snapshot(_) => Err(unsupported(&format!(
            "a write to {} at a fixed version (Cannot write to table with time travel)",
            krishiv_common::names::quote_parts(&meta.ident.parts())
        ))),
        _ => Ok(()),
    }
}

/// A declared catalog's table an `INSERT` names: its parts (catalog, namespace, name) and the
/// columns its catalog reports.
#[derive(Debug, Clone)]
pub(crate) struct DeclaredTarget {
    /// The table's own name, without a version selector.
    pub(crate) parts: Vec<String>,
    /// The name as the statement wrote it: `t.branch_b` names a branch of `t`.
    pub(crate) written: Vec<String>,
    /// The read that found the table; a later load of the same target asks for it again.
    pub(crate) read: TableRead,
    pub(crate) meta: TableMeta,
}

/// `column` (a `SET` or `INSERT` column) without its qualifier: the longest ending of `target`, the
/// parts of the target's name as written, that it starts with (any case). A branch qualifies a column by
/// `branch_b` or `t.branch_b`, never by `t`, as its reads do.
pub(super) fn unqualified<'a, 'c>(column: &'a [&'c str], target: &[String]) -> &'a [&'c str] {
    (0..target.len())
        .map(|from| &target[from..])
        .find(|q| {
            column.len() > q.len() && q.iter().zip(column).all(|(a, b)| a.eq_ignore_ascii_case(b))
        })
        .map_or(column, |q| &column[q.len()..])
}

impl DeclaredTarget {
    /// The table as Spark names it in errors: every part quoted.
    pub(crate) fn quoted(&self) -> String {
        krishiv_common::names::quote_parts(&self.parts)
    }

    /// A catalog entry standing for the table while its rows are matched to its columns
    /// (never stored), and the name the session's checks give it.
    pub(crate) fn entry(&self) -> (TableName, Arc<crate::store::CatalogTable>) {
        let namespace = self.meta.ident.namespace.join(".");
        let name = TableName {
            namespace: namespace.clone(),
            name: self.meta.ident.name.clone(),
            written: self.quoted(),
            bare: false,
            session_view: false,
        };
        let table = crate::store::CatalogTable {
            namespace,
            name: self.meta.ident.name.clone(),
            managed: false,
            provider: String::new(),
            provider_written: String::new(),
            location: std::path::PathBuf::new(),
            columns: self
                .meta
                .columns
                .iter()
                .map(|c| {
                    crate::store::StoreColumn::plain(
                        c.name.clone(),
                        c.data_type.clone(),
                        c.nullable,
                    )
                })
                .collect(),
            options: BTreeMap::new(),
            properties: BTreeMap::new(),
            comment: None,
            created_ms: 0,
            root: std::path::PathBuf::new(),
            view: None,
            layout: crate::store::TableLayout::default(),
            column_stats: BTreeMap::new(),
            collation: None,
            created_with_path: None,
            incarnation: 0,
            data_version: 0,
            stamp: 0,
        };
        (name, Arc::new(table))
    }
}

/// The table `parts` (catalog first) as its catalog knows it; `None` for a name with no
/// namespace (`t` under `USE cat`), which names no table, as in Spark.
fn ident(parts: &[String]) -> Option<TableIdent> {
    match parts {
        [catalog, namespace @ .., name] if !namespace.is_empty() => Some(TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        }),
        _ => None,
    }
}

/// `INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH` when the table's columns now
/// (`current`) are not the ones the rows were matched to (`matched`): Spark 4.3.0's
/// `V2Reference.validateNoChanges` (`SchemaUtils.validateSchemaCompatibility` with
/// `PROHIBIT_CHANGES`), one line per change. Columns match by name (`case_sensitive` as the
/// session's resolver): type and nested nullability changes, then removed, then added columns.
/// Divergence: the rows go to the table by position, so a reorder of the same columns, which
/// Spark accepts, is refused here with a further line naming both orders.
pub(super) fn refuse_changed_columns(
    quoted: &str,
    matched: &[TableColumn],
    current: &[TableColumn],
    case_sensitive: bool,
) -> Result<(), KrishivError> {
    let fields = |cs: &[TableColumn]| {
        cs.iter()
            .map(|c| StructField::new(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect::<Vec<_>>()
    };
    let (before, after) = (fields(matched), fields(current));
    let mut errors = Vec::new();
    compare_fields(&before, &after, &[], case_sensitive, &mut errors);
    if errors.is_empty() {
        let key = |f: &StructField| fold(f.name(), case_sensitive);
        if before.iter().map(key).ne(after.iter().map(key)) {
            let names = |fs: &[StructField]| {
                fs.iter()
                    .map(|f| quoted_path(&[], f.name()))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            errors.push(format!(
                "column order has changed from ({}) to ({})",
                names(&before),
                names(&after)
            ));
        }
    }
    if errors.is_empty() {
        return Ok(());
    }
    Err(IncompatibleTableChangeAfterAnalysisColumnsMismatch {
        table_name: quoted.to_owned(),
        errors: format!("- {}", errors.join("\n- ")),
    }
    .into())
}

/// A column name as the resolver compares it (`SchemaUtils.index`).
fn fold(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_owned()
    } else {
        name.to_lowercase()
    }
}

/// `path :+ name` as Spark's `fullyQuoted`: every part quoted.
fn quoted_path(path: &[String], name: &str) -> String {
    path.iter()
        .map(String::as_str)
        .chain(std::iter::once(name))
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

/// `SchemaUtils.formatField`: the quoted path, the SQL type and `NOT NULL` when not nullable.
fn format_field(path: &[String], field: &StructField) -> String {
    let name = quoted_path(path, field.name());
    let sql = field.data_type().sql();
    if field.nullable() {
        format!("{name} {sql}")
    } else {
        format!("{name} {sql} NOT NULL")
    }
}

/// The struct arm of `SchemaUtils.validateTypeCompatibility`: each field of `before` in order
/// (changed or removed), then each field only `after` has (added). Spark walks a Scala `Map`, which
/// keeps the declared order only up to four fields; with more, its lines can come in another order.
fn compare_fields(
    before: &[StructField],
    after: &[StructField],
    path: &[String],
    case_sensitive: bool,
    errors: &mut Vec<String>,
) {
    let find = |fs: &[StructField], name: &str| {
        let key = fold(name, case_sensitive);
        fs.iter()
            .find(|f| fold(f.name(), case_sensitive) == key)
            .cloned()
    };
    for field in before {
        match find(after, field.name()) {
            Some(other) => {
                let mut nested = path.to_vec();
                nested.push(field.name().to_owned());
                compare_types(
                    field.data_type(),
                    other.data_type(),
                    (field.nullable(), other.nullable()),
                    &nested,
                    case_sensitive,
                    errors,
                );
            }
            None => errors.push(format!("{} has been removed", format_field(path, field))),
        }
    }
    for other in after {
        if find(before, other.name()).is_none() {
            errors.push(format!("{} has been added", format_field(path, other)));
        }
    }
}

/// `SchemaUtils.validateTypeCompatibility` for one value at `path`: its nullability, then its
/// type, into structs, array elements and map keys and values.
fn compare_types(
    before: &DataType,
    after: &DataType,
    (nullable, other_nullable): (bool, bool),
    path: &[String],
    case_sensitive: bool,
    errors: &mut Vec<String>,
) {
    let shown = || {
        path.split_last()
            .map(|(last, parent)| quoted_path(parent, last))
            .unwrap_or_default()
    };
    if nullable && !other_nullable {
        errors.push(format!("{} is no longer nullable", shown()));
    } else if !nullable && other_nullable {
        errors.push(format!("{} is nullable now", shown()));
    }
    let child = |part: &str| {
        let mut p = path.to_vec();
        p.push(part.to_owned());
        p
    };
    match (before, after) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            compare_fields(a.fields(), b.fields(), path, case_sensitive, errors);
        }
        (DataType::Array(a), DataType::Array(b)) => compare_types(
            a.element_type(),
            b.element_type(),
            (a.contains_null(), b.contains_null()),
            &child("element"),
            case_sensitive,
            errors,
        ),
        (DataType::Map(a), DataType::Map(b)) => {
            compare_types(
                a.key_type(),
                b.key_type(),
                (false, false),
                &child("key"),
                case_sensitive,
                errors,
            );
            compare_types(
                a.value_type(),
                b.value_type(),
                (a.value_contains_null(), b.value_contains_null()),
                &child("value"),
                case_sensitive,
                errors,
            );
        }
        _ if before != after => errors.push(format!(
            "{} type has changed from {} to {}",
            shown(),
            before.sql(),
            after.sql()
        )),
        _ => {}
    }
}

/// The bound columns of a scan reading `columns`.
fn bound(columns: &[TableColumn]) -> Vec<BoundColumn> {
    columns
        .iter()
        .zip(0_u64..)
        .map(|(c, i)| BoundColumn {
            id: krishiv_plan::AttrId(i),
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            nullable: c.nullable,
        })
        .collect()
}

/// The refusal of a write to a declared catalog that takes none.
fn no_writes(target: &DeclaredTarget) -> KrishivError {
    unsupported(&format!(
        "writing the tables of the declared catalog `{}`",
        target.meta.ident.catalog.replace('`', "``")
    ))
}

/// Checks that `provider` takes a write of `mode`; a refusal logs the setting that allows it.
fn check_mode(
    target: &DeclaredTarget,
    provider: &dyn TableProvider,
    mode: &WriteMode,
) -> Result<(), KrishivError> {
    let quoted = target.quoted();
    provider
        .capabilities()
        .check(mode, &quoted)
        .inspect_err(|_| {
            tracing::warn!(
                target: "krishiv::catalog",
                catalog = %target.meta.ident.catalog,
                "the declared catalog's table {quoted} cannot be written: set \
                 krishiv.catalog.{}.option.write = true to write its tables (error class \
                 UNSUPPORTED_FEATURE.TABLE_OPERATION)",
                target.meta.ident.catalog
            );
        })
}

impl Session {
    /// The parts (canonical catalog, namespace, name) of the declared catalog's table `name`
    /// names, or `None` when it names a session catalog table or a temporary view.
    ///
    /// # Errors
    /// An `IDENTIFIER()` name that does not evaluate.
    pub(crate) fn declared_write_parts(
        &self,
        name: &DdlName,
        env: &QueryEnv,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        let parts = crate::access::ddl_parts(name, env)?;
        Ok(self.declared_parts(parts, env))
    }

    /// [`Self::declared_write_parts`] for the parts of a name.
    pub(crate) fn declared_parts(&self, parts: Vec<String>, env: &QueryEnv) -> Option<Vec<String>> {
        let declared = self.declared_catalogs();
        match parts.as_slice() {
            [first, _, _, ..] if !first.eq_ignore_ascii_case(CATALOG) => {
                if let Some(catalog) = declared.canonical(first) {
                    return Some(
                        std::iter::once(catalog)
                            .chain(parts[1..].iter().cloned())
                            .collect(),
                    );
                }
                // `system.session.v` and any other name a catalog of its own heads is no table of
                // the current declared catalog (CodeRabbit #1267).
                if self.is_catalog_name(first) {
                    return None;
                }
            }
            [first, _, ..]
                if first.eq_ignore_ascii_case(CATALOG) || self.is_catalog_name(first) =>
            {
                return None;
            }
            [view]
                if self
                    .state
                    .catalog
                    .exists(view, env.analysis.conf.case_sensitive) =>
            {
                return None;
            }
            _ => {}
        }
        // The statement's snapshot, the one its access check read.
        let current = env.analysis.catalogs.current_catalog().to_owned();
        let namespace = env.analysis.catalogs.current_namespace().to_vec();
        if current == CATALOG
            || crate::system::is_system(&current)
            || declared.canonical(&current).is_none()
        {
            return None;
        }
        let full: Vec<String> = match parts.as_slice() {
            [table] => std::iter::once(current)
                .chain(namespace)
                .chain(std::iter::once(table.clone()))
                .collect(),
            _ => std::iter::once(current).chain(parts).collect(),
        };
        Some(full)
    }

    /// The declared table `parts` names, loaded through `env`'s catalogs (so recorded in its
    /// query's loads), or `None` when there is no such table.
    ///
    /// A written name that could also be read as a branch of another table is checked again:
    /// the statement was authorized against what it named then, and this lookup is the one the
    /// write follows.
    ///
    /// # Errors
    /// The catalog's failures; `INSUFFICIENT_PERMISSIONS` when the principal may not modify the
    /// table such a name resolves to now.
    async fn find_declared_target(
        &self,
        parts: &[String],
        read: &TableRead,
        env: &QueryEnv,
    ) -> Result<Option<DeclaredTarget>, KrishivError> {
        let Some(id) = ident(parts) else {
            return Ok(None);
        };
        let Some(catalog) = env.catalog.declared_catalog(&id.catalog) else {
            return Ok(None);
        };
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        let Some(meta) = catalog.load_table(&id, read.clone(), form).await? else {
            return Ok(None);
        };
        refuse_version_target(&meta)?;
        if catalog.base_table(&id).is_some() {
            let resolved = Securable::Table(meta.ident.clone());
            let allowed = authorize(
                &*self.state.policy,
                &self.state.principal,
                &resolved,
                Privilege::Modify,
            )
            .await;
            audit(self, krishiv_sql::StatementClass::Write, allowed)?;
        }
        Ok(Some(DeclaredTarget {
            parts: meta.ident.parts(),
            written: parts.to_vec(),
            read: read.clone(),
            meta,
        }))
    }

    /// `TABLE_OR_VIEW_NOT_FOUND` for the declared name `parts`.
    fn declared_not_found(&self, parts: &[String]) -> KrishivError {
        TableOrViewNotFound {
            relation_name: krishiv_common::names::quote_parts(parts),
            search_path: self.search_path(),
        }
        .into()
    }

    /// [`Self::find_declared_target`], a missing table being an error.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` when the catalog has no such table; the catalog's failures.
    pub(super) async fn load_declared_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        self.load_declared_as(parts, &TableRead::Current, env).await
    }

    /// [`Self::load_declared_target`] through `read`: a write names its branch there.
    ///
    /// # Errors
    /// As [`Self::load_declared_target`]; a target at a fixed version.
    pub(super) async fn load_declared_as(
        &self,
        parts: &[String],
        read: &TableRead,
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        self.find_declared_target(parts, read, env)
            .await?
            .ok_or_else(|| self.declared_not_found(parts))
    }

    /// The table a `DELETE`, `UPDATE` or `MERGE` changes. The statement reads and writes it under
    /// [`DeclaredTarget::written`], so that `t.branch_b` changes the branch and never `main`.
    ///
    /// # Errors
    /// As [`Self::load_declared_as`]; `KRISHIV_UNSUPPORTED_FEATURE` when the session's
    /// write-audit-publish settings send the statement to a branch its name does not give: a
    /// row-level statement reads and writes its target by name only, so it would change `main`.
    pub(super) async fn declared_row_level_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<DeclaredTarget, KrishivError> {
        let target = self.load_declared_target(parts, env).await?;
        let settings = write_branch(&mut BTreeMap::new(), &env.config).into_read();
        if settings != TableRead::Current {
            let audited = self.load_declared_as(parts, &settings, env).await?;
            if audited.meta.canonical != target.meta.canonical {
                return Err(unsupported(&format!(
                    "DELETE, UPDATE or MERGE on {} with {WAP_BRANCH_CONF} set (name the branch \
                     in the statement instead, as in t.branch_<name>)",
                    target.quoted()
                )));
            }
        }
        Ok(target)
    }

    /// The declared table an `INSERT` writes, for its column matching.
    ///
    /// # Errors
    /// As [`Self::load_declared_target`].
    pub(crate) async fn declared_insert_target(
        &self,
        parts: &[String],
    ) -> Result<DeclaredTarget, KrishivError> {
        self.load_declared_target(parts, &self.query_env()).await
    }

    /// The refresh sink of the declared table `parts`, whose commits replace the whole table and
    /// carry the refresh's mark.
    ///
    /// # Errors
    /// As [`Self::write_declared`]; `KRISHIV_UNSUPPORTED_FEATURE` for a table whose provider has
    /// no refresh sink; `KRISHIV_MV_TABLE_METADATA_UNSUPPORTED` for a table with a `NOT NULL`
    /// column, since a view's rows may hold nulls.
    pub(crate) async fn declared_mv_sink(
        &self,
        parts: &[String],
    ) -> Result<MvTarget, KrishivError> {
        let env = self.query_env();
        let loaded = self.load_declared_target(parts, &env).await?;
        let key = DeclaredKey::of(&loaded.meta);
        env.catalog.open_write_target(&key).await?;
        let provider = env
            .catalog
            .declared_provider(&key)
            .ok_or_else(|| no_writes(&loaded))?;
        check_mode(&loaded, provider.as_ref(), &WriteMode::Truncate)?;
        if let Some(column) = required_column(&loaded.meta.columns) {
            return Err(KrishivMvTableMetadataUnsupported {
                mv_name: loaded.quoted(),
                change: format!("NOT NULL constraint on {column}"),
            }
            .into());
        }
        provider
            .mv_sink("main", Arc::clone(&self.state.memory))?
            .ok_or_else(|| no_writes(&loaded))
    }

    /// Asks for the right to append to the declared table `parts`, as an `INSERT INTO` it does, and
    /// returns what was asked, for a streaming query to ask again while it runs.
    ///
    /// # Errors
    /// `42501` without `MODIFY`; the refusal of a read-only session.
    #[cfg(feature = "streaming")]
    pub(crate) async fn authorize_stream_insert(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<Vec<krishiv_plan::analyzer::SecurableUse>, KrishivError> {
        let text = format!(
            "INSERT INTO {} SELECT 1",
            krishiv_common::names::quote_parts(parts)
        );
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, env).await?;
        let mut uses = Vec::new();
        for target in krishiv_sql::statement_targets(&statement) {
            for securable in self.securables_of(target.object, env)? {
                uses.push(krishiv_plan::analyzer::SecurableUse {
                    securable,
                    privilege: target.privilege,
                    columns: std::collections::BTreeSet::new(),
                });
            }
        }
        Ok(uses)
    }

    /// `uses`, as [`Self::authorize_stream_insert`] gave them for the written name, for the table
    /// that name resolved to. A name that may select a branch (`t.branch_main`) was authorized on
    /// the table `t` if that is what it is, so `t` is what the running query asks for again.
    #[cfg(feature = "streaming")]
    pub(crate) fn resolved_stream_uses(
        &self,
        uses: Vec<krishiv_plan::analyzer::SecurableUse>,
        target: &DeclaredTarget,
        env: &QueryEnv,
    ) -> Vec<krishiv_plan::analyzer::SecurableUse> {
        let found = &target.meta.ident;
        let mut resolved: Vec<krishiv_plan::analyzer::SecurableUse> = Vec::new();
        for of in uses {
            let base = match &of.securable {
                // The base has a shorter namespace than a table with the selector's name.
                Securable::Table(ident) if found.namespace.len() < ident.namespace.len() => env
                    .catalog
                    .declared_catalog(&ident.catalog)
                    .and_then(|catalog| catalog.base_table(ident)),
                _ => None,
            };
            let names = match base {
                // As written, and as the catalog names it: the start asked for both.
                Some(base) => vec![Securable::Table(base), Securable::Table(found.clone())],
                None => vec![of.securable.clone()],
            };
            for securable in names {
                let asked = krishiv_plan::analyzer::SecurableUse {
                    securable,
                    privilege: of.privilege,
                    columns: of.columns.clone(),
                };
                if !resolved.contains(&asked) {
                    resolved.push(asked);
                }
            }
        }
        resolved
    }

    /// The declared table `parts` opened as the target of a streaming query that appends to it.
    /// The caller has authorized the write.
    ///
    /// # Errors
    /// As [`Self::load_declared_target`]; the table's open errors;
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a table that takes no append;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for one no streaming query can write, and for a branch, which
    /// the name or the session's write-audit-publish settings give.
    #[cfg(feature = "streaming")]
    pub(crate) async fn declared_stream_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<(DeclaredTarget, Arc<dyn crate::stream_target::StreamTarget>), KrishivError> {
        let loaded = self.load_declared_target(parts, env).await?;
        // The sink commits to `main` only. Refused here, before the start touches its checkpoint or
        // a query that runs from it.
        if let Canonical::Branch(name) = &loaded.meta.canonical
            && name != "main"
        {
            return Err(unsupported(&format!(
                "a streaming write into the branch {name} of {}",
                loaded.quoted()
            )));
        }
        // Nor does a start the settings send to a branch write there.
        let settings = write_branch(&mut BTreeMap::new(), &env.config).into_read();
        if settings != TableRead::Current {
            let audited = self.load_declared_as(parts, &settings, env).await?;
            if audited.meta.canonical != loaded.meta.canonical {
                return Err(unsupported(&format!(
                    "a streaming write into {} with {WAP_BRANCH_CONF} set",
                    loaded.quoted()
                )));
            }
        }
        let key = DeclaredKey::of(&loaded.meta);
        env.catalog.open_write_target(&key).await?;
        let provider = env
            .catalog
            .declared_provider(&key)
            .ok_or_else(|| no_writes(&loaded))?;
        check_mode(&loaded, provider.as_ref(), &WriteMode::Append)?;
        let target = env
            .catalog
            .open_stream_target(&key)
            .await?
            .ok_or_else(|| no_writes(&loaded))?;
        Ok((loaded, target))
    }

    /// Opens `target` as a write target before the statement reads anything, so a caller the
    /// catalog refuses a write credential changes and reads no file (design
    /// `0.4-commit-protocol` §12.4).
    ///
    /// # Errors
    /// As [`Self::load_declared_target`]; the table's open errors.
    pub(super) async fn ensure_declared_writable(
        &self,
        target: &DeclaredTarget,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let loaded = self
            .load_declared_as(&target.written, &target.read, env)
            .await?;
        env.catalog
            .open_write_target(&DeclaredKey::of(&loaded.meta))
            .await
    }

    /// Writes the rows of `df` (the table's columns, in its order) into the declared table
    /// `target`, as `insert` says.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the table lacks the capability the mode needs;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a dynamic overwrite of a table that does not tell its
    /// partitioning, and for a condition that is no plain filter; the table's open and write errors; analysis and
    /// execution errors.
    pub(crate) async fn write_declared(
        &self,
        target: &DeclaredTarget,
        df: &DataFrame,
        insert: DeclaredMode<'_>,
        statics: &[(String, String)],
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let mut plain: BTreeMap<String, String> = options
            .iter()
            .map(|(k, v)| {
                v.as_plain()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or_else(|| unsupported("secret write options"))
            })
            .collect::<Result<_, _>>()?;
        let quoted = target.quoted();
        // The target is loaded and opened in the analysis that is planned, so the worker's
        // resolver finds the provider in this query's loads.
        let analysis = df.action_analysis().await?;
        crate::access::refuse_guarded_write(self, &analysis.analyzed)?;
        // The mode is read from the configuration snapshot the write runs under, never from a
        // later one a concurrent `SET` could have changed.
        let dynamic = match insert {
            DeclaredMode::Append | DeclaredMode::Replace(_) => false,
            DeclaredMode::OverwritePartitions => true,
            // Spark reads the option `partitionOverwriteMode` for its own file tables only.
            DeclaredMode::Overwrite => crate::session::partition_overwrite_is_dynamic(
                &analysis.env.config,
                &BTreeMap::new(),
            )?,
        };
        let loaded = self
            .load_declared_as(
                &target.written,
                &write_branch(&mut plain, &analysis.env.config).into_read(),
                &analysis.env,
            )
            .await?;
        // The rows follow the columns of `target`; a table whose columns changed since then
        // (a concurrent schema change) would take them in another order.
        refuse_changed_columns(
            &quoted,
            &target.meta.columns,
            &loaded.meta.columns,
            analysis.env.analysis.conf.case_sensitive,
        )?;
        let key = DeclaredKey::of(&loaded.meta);
        // As written, so that a condition may qualify a column by the branch's name.
        let written = krishiv_common::names::quote_parts(&target.written);
        let catalog = &analysis.env.catalog;
        catalog.open_write_target(&key).await?;
        let provider = catalog
            .declared_provider(&key)
            .ok_or_else(|| no_writes(target))?;
        let mode = match insert {
            DeclaredMode::Append => WriteMode::Append,
            DeclaredMode::Replace(condition) => WriteMode::OverwriteByFilter(
                self.overwrite_filter(&written, &target.meta.ident, condition, &analysis.env)
                    .await?,
            ),
            _ if !dynamic && statics.is_empty() => WriteMode::Truncate,
            _ if !dynamic => {
                let escaped = analysis.env.parser.escaped_string_literals;
                let condition = static_condition(&loaded.meta.columns, statics, escaped)?;
                WriteMode::OverwriteByFilter(
                    self.overwrite_filter(&written, &target.meta.ident, &condition, &analysis.env)
                        .await?,
                )
            }
            _ => match provider.partitioning() {
                // A truncate would drop the partitions the rows do not reach.
                None => {
                    return Err(unsupported(
                        "a dynamic partition overwrite of a declared catalog's table",
                    ));
                }
                // Spark plans a dynamic overwrite of a table without partitions too, and drops
                // the static values of the `PARTITION` clause from what is replaced.
                Some(_) => WriteMode::OverwriteDynamic,
            },
        };
        check_mode(target, provider.as_ref(), &mode)?;
        let scan = Scan {
            source: ReadSource::Table {
                time_travel: (loaded.meta.canonical != Canonical::Current)
                    .then(|| TimeTravel::Resolved(loaded.meta.canonical.clone())),
                name: loaded.meta.ident.parts(),
                options: BTreeMap::new(),
            },
            output: bound(&loaded.meta.columns),
            version: loaded.meta.pin,
            variant_requests: Vec::new(),
        };
        let (_, physical) = self.physical(&analysis.analyzed, &analysis.env).await?;
        let mut request = WriteRequest::new(mode, &quoted, Arc::clone(physical.schema()));
        request.options = super::row_level::with_conf_distribution_mode(
            super::row_level::with_conf_write_options(plain, &analysis.env.config),
            &analysis.env.config,
        );
        super::row_level::apply_idempotency_key(&analysis.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        let mut stream = Box::pin(self.run(&plan, &analysis.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        // A cached relation of the table is stale now, as after the other write paths.
        self.state.cache.invalidate_table(&target.parts.join("."));
        Ok(())
    }

    /// `condition` (SQL text) over the columns of the table `quoted`, resolved in `env`: the
    /// write's own snapshot, so the text is read as it was written (`escapedStringLiterals`).
    async fn overwrite_filter(
        &self,
        quoted: &str,
        target: &TableIdent,
        condition: &str,
        env: &QueryEnv,
    ) -> Result<Arc<krishiv_plan::Expr>, KrishivError> {
        // The write is already authorized to modify `target`; binding its condition needs no
        // grant to read it.
        let mut env = env.clone();
        env.analysis.policy = Arc::new(WriteTargetPolicy::new(
            Arc::clone(&env.analysis.policy),
            target.clone(),
        ));
        // The line break ends a `--` comment the condition may close with.
        let sql = format!("SELECT * FROM {quoted} WHERE ({condition}\n) LIMIT 0");
        let analysis = self
            .with_locals(Vec::new())
            .analyze_variable_query_in(&sql, env)
            .await?;
        super::row_level::target_filter(analysis.analyzed.plan.root())
            .filter(|p| !super::row_level::has_subquery(p))
            .ok_or_else(|| unsupported("an overwrite by this condition"))
    }

    /// The parts of the declared table a `DataFrameWriter` call names (`insertInto`,
    /// `writeTo(..).append()`, `saveAsTable`), or `None` for a session catalog table or a
    /// temporary view. Nothing is loaded: the access check comes first.
    ///
    /// # Errors
    /// A name that does not parse.
    pub(crate) fn writer_declared_parts(
        &self,
        table: &str,
        env: &QueryEnv,
    ) -> Result<Option<Vec<String>>, KrishivError> {
        Ok(self.declared_parts(self.writer_parts(table)?, env))
    }

    /// A `DataFrameWriter` write of `df`, as `mode` says, into the declared table
    /// `parts` names: the access check of the `INSERT` it stands for (`MODIFY`), made before the
    /// catalog is asked, so a principal without it learns nothing of which tables exist; then
    /// the table is loaded and the rows matched to its columns (`by_name`: by name, else by
    /// position) as an `INSERT` matches them, written by the table's own writer. `false` when
    /// the catalog has no such table (nothing written).
    ///
    /// # Errors
    /// `42501` without `MODIFY`; the catalog's failures; [`Self::insert_rows`]' and
    /// [`Self::write_declared`]'s.
    pub(super) async fn writer_insert_declared(
        &self,
        parts: &[String],
        df: &DataFrame,
        by_name: bool,
        mode: DeclaredMode<'_>,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        let text = if mode == DeclaredMode::Append {
            "INSERT INTO {} SELECT 1"
        } else {
            "INSERT OVERWRITE TABLE {} SELECT 1"
        };
        let text = text.replace("{}", &krishiv_common::names::quote_parts(parts));
        let statement = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&statement);
        self.authorize_statement(&statement, class, env).await?;
        let Some(target) = self
            .find_declared_target(parts, &TableRead::Current, env)
            .await?
        else {
            return Ok(false);
        };
        let (name, table) = target.entry();
        let insert = super::InsertTarget {
            listed: &[],
            by_name,
            overwrite: mode != DeclaredMode::Append,
            overwrite_partitions: mode == DeclaredMode::OverwritePartitions,
            replace: match mode {
                DeclaredMode::Replace(condition) => Some(condition),
                _ => None,
            },
            statics: &[],
            dry: false,
            options: Some(options),
            delta_name: None,
            delta_writer_options: false,
            sql_options: &[],
            declared: Some(&target),
            view: None,
        };
        self.ensure_declared_writable(&target, env).await?;
        self.insert_rows(&name, &table, df, &insert).await?;
        Ok(true)
    }

    /// [`Self::writer_insert_declared`], a missing table being `TABLE_OR_VIEW_NOT_FOUND`
    /// (`insertInto`, `writeTo(..).append()`).
    ///
    /// # Errors
    /// As [`Self::writer_insert_declared`]; `TABLE_OR_VIEW_NOT_FOUND`.
    pub(super) async fn writer_insert_declared_existing(
        &self,
        parts: &[String],
        df: &DataFrame,
        by_name: bool,
        mode: DeclaredMode<'_>,
        options: &BTreeMap<String, OptionValue>,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        if self
            .writer_insert_declared(parts, df, by_name, mode, options, env)
            .await?
        {
            Ok(())
        } else {
            Err(self.declared_not_found(parts))
        }
    }
}

/// The quoted path of the first column or nested field that takes no nulls. A map's key never
/// does, so it does not count.
fn required_column(columns: &[TableColumn]) -> Option<String> {
    columns
        .iter()
        .find_map(|c| required_path(&c.name, &c.data_type, c.nullable))
        .map(|path| krishiv_common::names::quote_parts(&path))
}

fn required_path(name: &str, data_type: &DataType, nullable: bool) -> Option<Vec<String>> {
    if !nullable {
        return Some(vec![name.to_owned()]);
    }
    let inner = match data_type {
        DataType::Struct(fields) => fields
            .fields()
            .iter()
            .find_map(|f| required_path(f.name(), f.data_type(), f.nullable())),
        DataType::Array(a) => required_path("element", a.element_type(), a.contains_null()),
        DataType::Map(m) => required_path("key", m.key_type(), true)
            .or_else(|| required_path("value", m.value_type(), m.value_contains_null())),
        _ => None,
    }?;
    Some(std::iter::once(name.to_owned()).chain(inner).collect())
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_plan::analyzer::TableColumn;
    use krishiv_types::{ArrayType, DataType, StructField, StructType};

    use super::refuse_changed_columns;

    fn errors(matched: &[TableColumn], current: &[TableColumn], case_sensitive: bool) -> String {
        match refuse_changed_columns("`c`.`n`.`t`", matched, current, case_sensitive) {
            Ok(()) => String::new(),
            Err(e) => {
                assert_eq!(
                    e.error_class(),
                    ErrorClass::IncompatibleTableChangeAfterAnalysisColumnsMismatch,
                    "{e}"
                );
                let text = e.message().to_owned();
                let at = text
                    .find("Data columns have changed:\n")
                    .map_or(0, |i| i + 27);
                text[at..].to_owned()
            }
        }
    }

    /// The longest ending of the target's name goes; the table's own name does not qualify a branch.
    #[test]
    fn a_set_column_loses_the_qualifier_of_its_target() {
        let target = ["lake", "db", "t", "branch_b"].map(str::to_owned);
        for column in [
            &["c"][..],
            &["branch_b", "c"],
            &["T", "Branch_B", "c"],
            &["db", "t", "branch_b", "c"],
            &["lake", "db", "t", "branch_b", "c"],
        ] {
            assert_eq!(super::unqualified(column, &target), ["c"], "{column:?}");
        }
        assert_eq!(super::unqualified(&["t", "c"], &target), ["t", "c"]);
        assert_eq!(super::unqualified(&["branch_b"], &target), ["branch_b"]);
        assert_eq!(
            super::unqualified(&["branch_b", "s", "f"], &target),
            ["s", "f"]
        );
    }

    #[test]
    fn changes_are_sparks_lines_in_sparks_order() {
        let col = TableColumn::new;
        let matched = [
            col("id", DataType::Long, true),
            col("v", DataType::String, true),
        ];
        assert_eq!(errors(&matched, &matched, false), "");
        // Names match as the resolver does.
        let upper = [
            col("ID", DataType::Long, true),
            col("V", DataType::String, true),
        ];
        assert_eq!(errors(&matched, &upper, false), "");
        assert!(errors(&matched, &upper, true).contains("- `id` BIGINT has been removed"));
        // Changed, then removed (in the matched order), then added.
        let current = [
            col("id", DataType::Integer, false),
            col("w", DataType::String, true),
        ];
        assert_eq!(
            errors(&matched, &current, false),
            "- `id` is no longer nullable\n- `id` type has changed from BIGINT to INT\n\
             - `v` STRING has been removed\n- `w` STRING has been added"
        );
        // Nested fields, array elements: their paths and nullability.
        let nested = |inner: DataType, contains_null: bool| {
            DataType::Struct(StructType::new([StructField::new(
                "a",
                DataType::Array(std::sync::Arc::new(ArrayType::new(inner, contains_null))),
                true,
            )]))
        };
        assert_eq!(
            errors(
                &[col("s", nested(DataType::Integer, true), true)],
                &[col("s", nested(DataType::Long, false), true)],
                false
            ),
            "- `s`.`a`.`element` is no longer nullable\n\
             - `s`.`a`.`element` type has changed from INT to BIGINT"
        );
        // Divergence: the same columns in another order (Spark accepts it).
        let reordered = [
            col("v", DataType::String, true),
            col("id", DataType::Long, true),
        ];
        assert_eq!(
            errors(&matched, &reordered, false),
            "- column order has changed from (`id`, `v`) to (`v`, `id`)"
        );
    }
}
