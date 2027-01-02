// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("lance").mode(..).save(path)` (feature `lance`): one query whose rows end in
//! a [`PhysNode::TableWrite`](krishiv_exec::physical::PhysNode::TableWrite) into the table's
//! writer, which commits one version.
//!
//! What each save mode does is recorded from lance-spark 0.9.0 on Spark 4.2.0
//! (`tests/fixtures/lance-spark-0.9.0/WRITE.json`, `REFS.json`): only `errorifexists` and
//! `ignore` make a missing table; `append` and `overwrite` fail there. Both match columns by name
//! with Spark's store assignment, so an `overwrite` keeps the table's columns, and its older
//! versions.
//!
//! `INSERT INTO` and `INSERT OVERWRITE` of a declared table, `insertInto` and
//! `writeTo(..).append()` end here too ([`Session::insert_lance`]), with their rows already
//! matched to the table's columns.

use std::collections::BTreeMap;
#[cfg(feature = "streaming")]
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{
    KrishivConcurrentCommit, KrishivError, KrishivInvalidFormatOptionValue,
    TableOrViewAlreadyExists, TableOrViewNotFound,
};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_io::SaveMode;
use krishiv_plan::analyzer::{Privilege, TableColumn};
#[cfg(feature = "streaming")]
use krishiv_plan::{BoundColumn, ReadSource, Scan};
use krishiv_sql::StatementClass;

use super::assign::{
    Source, ansi_store_cast_by_name, assign, legacy_store_cast, overflow_in_table_insert,
};
use super::lance::is_lance_table;
use crate::dataframe::{Analysis, DataFrame};
use crate::functions::{col, lit_null};
use crate::lance::LANCE;
use crate::session::{QueryEnv, Session};
use crate::store::{CatalogTable, StoreColumn, TableLayout};

/// The read of the Lance table at the qualified `path`, with the write's options: its store may
/// need their `fs.*` settings.
fn lance_source(path: &str, options: &BTreeMap<String, OptionValue>) -> ReadSource {
    ReadSource::files(
        LANCE,
        vec![OptionValue::from_user("path", path)],
        options.clone(),
    )
}

/// Refuses the options that name a version to read: a write always goes to the newest version of
/// the main branch (`REFS.json`: "The branch option is read-only").
pub(super) fn refuse_read_only(
    options: &BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    for name in ["branch", "tag", "version"] {
        if let Some((_, value)) = options.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)) {
            return Err(KrishivInvalidFormatOptionValue {
                value: value.as_plain().unwrap_or("<redacted>").to_owned(),
                option: name.to_owned(),
                format: LANCE.to_owned(),
                reason: format!("the {name} option is read-only"),
            }
            .into());
        }
    }
    Ok(())
}

/// The options a write request carries: a secret one reaches the store through the table's
/// location, never the request. The idempotency key must be recorded, so one that cannot be
/// (a URL with credentials) is refused rather than dropped.
fn plain(
    options: &BTreeMap<String, OptionValue>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    let mut plain = BTreeMap::new();
    for (k, v) in options {
        match v.as_plain() {
            Some(text) => {
                plain.insert(k.clone(), text.to_owned());
            }
            None if k.eq_ignore_ascii_case(krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION) => {
                return Err(KrishivInvalidFormatOptionValue {
                    value: "<redacted>".to_owned(),
                    option: k.clone(),
                    format: LANCE.to_owned(),
                    reason: "an idempotency key must not be a URL with credentials".to_owned(),
                }
                .into());
            }
            None => {}
        }
    }
    Ok(plain)
}

/// Refuses a write whose rows were assigned to `table`'s columns when the table, opened again
/// for the commit, has others: an overwrite would undo the concurrent schema change.
fn same_table_columns(
    columns: &[TableColumn],
    table: &CatalogTable,
    shown: &str,
) -> Result<(), KrishivError> {
    let same = columns.len() == table.columns.len()
        && columns
            .iter()
            .zip(&table.columns)
            .all(|(now, then)| now.name == then.name && now.data_type == then.data_type);
    if same {
        return Ok(());
    }
    Err(KrishivConcurrentCommit {
        root: shown.to_owned(),
        version: "unknown".to_owned(),
    }
    .into())
}

/// The folder and the last part of the qualified `path`, as Spark names a table by path: the
/// namespace `/out/wh` and the name `path.lance` for `file:/out/wh/path.lance`.
fn path_name(path: &str) -> (String, String) {
    let path = path.strip_prefix("file:").unwrap_or(path);
    let path = path.trim_end_matches('/');
    let (folder, name) = path.rsplit_once('/').unwrap_or(("", path));
    (folder.to_owned(), name.to_owned())
}

/// `columns` as a scan's output.
fn bound(columns: &[TableColumn]) -> Vec<BoundColumn> {
    (0_u64..)
        .zip(columns)
        .map(|(i, c)| BoundColumn {
            id: krishiv_plan::AttrId(i),
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            nullable: c.nullable,
        })
        .collect()
}

/// `columns` as an Arrow schema.
fn arrow_schema(columns: &[TableColumn]) -> arrow_schema::SchemaRef {
    let fields: Vec<_> = columns
        .iter()
        .map(|c| c.data_type.to_arrow_field(&c.name, c.nullable))
        .collect();
    Arc::new(arrow_schema::Schema::new(fields))
}

/// The columns a table made from the rows of `a` declares: all nullable, as Spark's
/// `df.schema.asNullable` gives them to the source.
fn declared(a: &Analysis) -> Vec<TableColumn> {
    a.analyzed
        .output
        .iter()
        .map(|c| {
            let data_type = krishiv_plan::without_generated_marker(&c.data_type).as_nullable();
            TableColumn::new(c.name.clone(), data_type, true)
        })
        .collect()
}

/// The table at `path` as the store assignment rules take a table: never stored.
fn entry(path: &str, columns: &[TableColumn]) -> CatalogTable {
    let (namespace, name) = path_name(path);
    CatalogTable {
        namespace,
        name,
        managed: false,
        provider: LANCE.to_owned(),
        provider_written: LANCE.to_owned(),
        location: std::path::PathBuf::from(path),
        columns: columns
            .iter()
            .map(|c| StoreColumn::plain(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect(),
        options: BTreeMap::new(),
        properties: BTreeMap::new(),
        comment: None,
        created_ms: 0,
        root: std::path::PathBuf::new(),
        view: None,
        layout: TableLayout::default(),
        column_stats: BTreeMap::new(),
        collation: None,
        incarnation: 0,
        data_version: 0,
        stamp: 0,
        created_with_path: None,
    }
}

impl Session {
    /// `df.write.format("lance").mode(mode).options(options).save(path)`.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_ALREADY_EXISTS` for `errorifexists` on an existing table,
    /// `TABLE_OR_VIEW_NOT_FOUND` for `append` and `overwrite` on a missing one, Spark's column
    /// errors for rows that do not fit the table, a refused option, and whatever the query
    /// or the commit fails with.
    pub(crate) async fn save_lance(
        &self,
        df: &DataFrame,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
        partition_by: &[String],
    ) -> Result<(), KrishivError> {
        let mode = SaveMode::parse(mode)?;
        refuse_read_only(options)?;
        if !partition_by.is_empty() {
            // Lance has no partitioning; writing without it would drop what was asked for.
            return Err(crate::table_root::unsupported(
                "partitionBy on a Lance write",
            ));
        }
        // A store option names an endpoint or a key file: asked before the store is built.
        self.authorize_write_options(options, &BTreeMap::new())
            .await?;
        let qualified = self.qualify_path(path)?;
        let source = lance_source(&qualified, options);
        let env = self.query_env();
        // Chosen by the mode, not by what is at the path, and asked before the path is read: a
        // refused user does not learn whether there is a table.
        let privilege = match mode {
            SaveMode::ErrorIfExists | SaveMode::Ignore => Privilege::Create,
            SaveMode::Append | SaveMode::Overwrite => Privilege::Modify,
        };
        self.authorize_qualified_root(&qualified, &[privilege], krishiv_sql::StatementClass::Write)
            .await?;
        let (folder, name) = path_name(&qualified);
        let search_path = format!(
            "[{}]",
            crate::call::quote_all(std::slice::from_ref(&folder))
        );
        let relation = crate::call::quote_all(&[folder, name]);
        let shown = format!("`{LANCE}`.{relation}");
        let plain = plain(options)?;
        let Some(columns) = env.catalog.lance().existing_columns(&source).await? else {
            return match mode {
                SaveMode::ErrorIfExists | SaveMode::Ignore => {
                    self.create_lance(df, source, plain, &shown).await
                }
                SaveMode::Append | SaveMode::Overwrite => Err(TableOrViewNotFound {
                    relation_name: relation,
                    search_path,
                }
                .into()),
            };
        };
        // A write whose key the table already records writes nothing and succeeds, under any save
        // mode, as a Delta save does: the retry of a keyed `errorifexists` save must not fail.
        if self.already_written(&env, &source, &plain).await? {
            return Ok(());
        }
        let mode = match mode {
            SaveMode::Ignore => return Ok(()),
            SaveMode::ErrorIfExists => {
                return Err(TableOrViewAlreadyExists {
                    relation_name: relation,
                }
                .into());
            }
            SaveMode::Append => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
        };
        self.fill_lance(
            df,
            source,
            &entry(&qualified, &columns),
            mode,
            plain,
            &shown,
        )
        .await
    }

    /// Makes a table of the rows of `df` where there is none.
    async fn create_lance(
        &self,
        df: &DataFrame,
        source: ReadSource,
        options: BTreeMap<String, String>,
        shown: &str,
    ) -> Result<(), KrishivError> {
        let a = df.action_analysis().await?;
        let columns = declared(&a);
        let new = a
            .env
            .catalog
            .lance()
            .new_table(&source, arrow_schema(&columns))?;
        let (hidden, held) = self
            .state
            .catalog
            .put_hidden_provider(columns.clone(), Arc::new(new) as Arc<dyn TableProvider>);
        let scan = target_scan(
            ReadSource::Table {
                name: vec![hidden],
                options: BTreeMap::new(),
                time_travel: None,
            },
            &columns,
        );
        let mut hidden = DataFrame::new(
            self.clone(),
            Arc::new(krishiv_plan::LogicalPlan::new(
                krishiv_plan::PlanNode::Scan(scan.clone()),
            )),
        );
        hidden.keep.push(held);
        // The union brings the new table into the query's analysis; it adds no rows.
        let rows = DataFrame::new(self.clone(), Arc::clone(&df.plan)).union(&hidden.limit(0));
        let a = rows.action_analysis().await?;
        self.run_lance_write(&a, scan, WriteMode::Append, options, shown)
            .await
    }

    /// Before an insert into a Lance table reads its manifest or an idempotency key: asks
    /// `Modify` and `Create` on the table's root, which Lance reads and writes by path. Does
    /// nothing for a table of another format.
    pub(super) async fn authorize_lance_write(
        &self,
        table: &CatalogTable,
    ) -> Result<(), KrishivError> {
        if !is_lance_table(table) {
            return Ok(());
        }
        let root = self.qualify_path(&table.location.display().to_string())?;
        self.authorize_qualified_root(
            &root,
            &[Privilege::Modify, Privilege::Create],
            StatementClass::Write,
        )
        .await
    }

    /// Writes the rows of `df`, whose columns are those of the declared Lance `table`, after its
    /// rows or in their place, as one version. A write whose idempotency key the table already
    /// records writes nothing.
    ///
    /// # Errors
    /// A refused option, and whatever the query or the commit fails with.
    pub(super) async fn insert_lance(
        &self,
        table: &CatalogTable,
        df: &DataFrame,
        overwrite: bool,
        options: &BTreeMap<String, OptionValue>,
        shown: &str,
    ) -> Result<(), KrishivError> {
        refuse_read_only(options)?;
        let source = crate::catalog::table_source(table);
        let options = plain(options)?;
        let a = df.action_analysis().await?;
        if self.already_written(&a.env, &source, &options).await? {
            return Ok(());
        }
        let columns = a.env.catalog.lance().columns(&source).await?;
        same_table_columns(&columns, table, shown)?;
        let mode = if overwrite {
            WriteMode::Truncate
        } else {
            WriteMode::Append
        };
        self.run_lance_write(&a, target_scan(source, &columns), mode, options, shown)
            .await
    }

    /// Whether the table `source` reads already records the idempotency key of a write with
    /// `options` (its own, or the session's).
    async fn already_written(
        &self,
        env: &QueryEnv,
        source: &ReadSource,
        options: &BTreeMap<String, String>,
    ) -> Result<bool, KrishivError> {
        let mut keyed = options.clone();
        super::row_level::apply_idempotency_key(&env.config, &mut keyed)?;
        match krishiv_exec::planner::idempotency_key_option(&keyed) {
            Some(key) => env.catalog.lance().has_idempotency_key(source, key).await,
            None => Ok(false),
        }
    }

    /// The rows of `df` as the columns of `table`, matched by position and cast as an
    /// `INSERT INTO` casts them, with the analysed columns of `df` and where each value
    /// comes from. `a` is an analysis of `df`.
    fn stored_columns(
        &self,
        df: &DataFrame,
        a: &Analysis,
        table: &CatalogTable,
        shown: &str,
    ) -> Result<(DataFrame, Vec<TableColumn>, Vec<Source>), KrishivError> {
        let conf = &a.env.analysis.conf;
        let legacy = a
            .env
            .config
            .get(&krishiv_common::config::STORE_ASSIGNMENT_POLICY)
            .and_then(krishiv_common::config::ConfigValue::as_str)
            .is_some_and(|p| p.eq_ignore_ascii_case("LEGACY"));
        let output: Vec<TableColumn> = a
            .analyzed
            .output
            .iter()
            .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
            .collect();
        let from = assign(
            table,
            Some(shown),
            &[],
            true,
            &output,
            conf.case_sensitive,
            legacy,
            self.state.profile,
        )?;
        let renamed: Vec<String> = (0..output.len())
            .map(|i| format!("__krishiv_c{i}"))
            .collect();
        let staged: Vec<String> = (0..from.len()).map(|i| format!("__krishiv_v{i}")).collect();
        let values = from.iter().zip(&table.columns).map(|(from, column)| {
            let Source::Position(i) = from else {
                return lit_null().cast(column.data_type.clone());
            };
            let (value, given) = (col(&renamed[*i]), &output[*i].data_type);
            if *given == column.data_type {
                value
            } else if legacy {
                let names = Some(conf.case_sensitive);
                legacy_store_cast(value, given, &column.data_type, 0, names)
            } else {
                ansi_store_cast_by_name(value, given, &column.data_type, conf.case_sensitive)
            }
        });
        // Computed in one projection and checked in the next, so that a check that reads its
        // value several times evaluates it once.
        let computed = df.to_df(renamed.iter()).select(
            values
                .zip(&staged)
                .map(|(value, name)| value.alias(name))
                .collect::<Vec<_>>(),
        );
        let checked = staged
            .iter()
            .zip(&table.columns)
            .map(|(name, column)| {
                let value = crate::char_write::checked(col(name), column, conf, !legacy)?;
                Ok(value.alias(&column.name))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        Ok((computed.select(checked), output, from))
    }

    /// Writes the rows of `df` into the existing Lance table `table`, after its rows or in their
    /// place: columns by name, values with Spark's store assignment.
    async fn fill_lance(
        &self,
        df: &DataFrame,
        source: ReadSource,
        table: &CatalogTable,
        mode: WriteMode,
        options: BTreeMap<String, String>,
        shown: &str,
    ) -> Result<(), KrishivError> {
        let a = df.action_analysis().await?;
        let (stored, output, from) = self.stored_columns(df, &a, table, shown)?;
        let a = stored.action_analysis().await?;

        let columns = a.env.catalog.lance().columns(&source).await?;
        same_table_columns(&columns, table, shown)?;
        let scan = target_scan(source, &columns);
        self.run_lance_write(&a, scan, mode, options, shown)
            .await
            .map_err(|e| overflow_in_table_insert(e, table, &output, &from))
    }

    /// Runs the query `a` into the table `scan` reads, as one commit.
    async fn run_lance_write(
        &self,
        a: &Analysis,
        scan: Scan,
        mode: WriteMode,
        options: BTreeMap<String, String>,
        shown: &str,
    ) -> Result<(), KrishivError> {
        let (_, physical) = self.physical(&a.analyzed, &a.env).await?;
        let schema = Arc::clone(physical.schema());
        let mut request = WriteRequest::new(mode, shown.to_owned(), schema);
        request.options = options;
        super::row_level::apply_idempotency_key(&a.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        let mut stream = Box::pin(self.run(&plan, &a.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        drop(stream);
        self.refresh_files();
        Ok(())
    }
}

/// The scan that names a write's target.
fn target_scan(source: ReadSource, columns: &[TableColumn]) -> Scan {
    Scan {
        source,
        output: bound(columns),
        version: None,
        variant_requests: Vec::new(),
        approx_nearest: None,
    }
}

#[cfg(test)]
mod tests {
    use super::path_name;

    #[test]
    fn a_path_is_named_by_its_folder_and_last_part() {
        for (path, folder, name) in [
            ("file:/out/wh/path.lance", "/out/wh", "path.lance"),
            ("file:/out/wh/path.lance/", "/out/wh", "path.lance"),
            ("s3://lake/wh/t", "s3://lake/wh", "t"),
        ] {
            assert_eq!(path_name(path), (folder.to_owned(), name.to_owned()));
        }
    }
}
