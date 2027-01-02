// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("hudi").mode(..).options(..).save(path)` (feature `hudi`): one query whose rows end in a
//! [`PhysNode::TableWrite`](krishiv_exec::physical::PhysNode::TableWrite) into the table's writer, which
//! makes one commit.
//!
//! Every save mode makes a missing table from the rows and the options. Into a table that exists, `append`
//! runs the operation the options name (an upsert when the table has record keys), and `overwrite` replaces
//! every row. Columns match by name with Spark's store assignment; Hudi's own columns are left out on both
//! sides, since the writer makes them anew.
//!
//! A catalog table (`CREATE TABLE .. USING hudi`) is a Hudi table at its location. `primaryKey`,
//! `orderingFields` (or `preCombineField`) and `type` in its properties are Hudi's names for SQL. Its entry in
//! the catalog has Hudi's columns too, as in Spark; what writes it sees the entry without them
//! ([`written_table`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{KrishivError, PathAlreadyExists};
use krishiv_common::secret::OptionValue;
use krishiv_connectors_hudi::{HudiWriteOptions, IF_EXISTS, IF_EXISTS_IGNORE};
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_io::SaveMode;
use krishiv_plan::analyzer::{Privilege, TableColumn};
use krishiv_plan::{BoundColumn, ReadSource, Scan};

use super::assign::{
    Source, ansi_store_cast_by_name, assign, legacy_store_cast, overflow_in_table_insert,
};
use crate::dataframe::{Analysis, DataFrame};
use crate::functions::{col, lit_null};
use crate::hudi::HUDI;
use crate::session::Session;
use crate::store::{CatalogTable, StoreColumn, TableLayout};

/// The option that names the partition columns.
const PARTITIONS: &str = "hoodie.datasource.write.partitionpath.field";

/// Whether `name` is one of the five columns Hudi adds to every row.
pub(super) fn is_meta(name: &str) -> bool {
    krishiv_connectors_hudi::META
        .iter()
        .any(|meta| meta.eq_ignore_ascii_case(name))
}

/// Whether `a` and `b` name one column of the tables with the columns `tables`. Case is ignored unless a table has two
/// names that differ in nothing else.
fn same_column(a: &str, b: &str, tables: [&[String]; 2]) -> bool {
    let alike = |name: &&String| name.eq_ignore_ascii_case(a);
    a == b
        || (a.eq_ignore_ascii_case(b)
            && tables
                .iter()
                .all(|names| names.iter().filter(alike).count() <= 1))
}

/// Checks that the Hudi table `shown` still has the columns `planned`, for which the statement's values were
/// cast and checked: another writer can have changed them since. The names count with their case, as `a` and `A`
/// can be two columns. The commit checks it again under its lock.
///
/// # Errors
/// `KRISHIV_CONCURRENT_COMMIT`.
fn still_has(
    now: &[TableColumn],
    planned: &[StoreColumn],
    shown: &str,
) -> Result<(), KrishivError> {
    let now: Vec<_> = now.iter().filter(|c| !is_meta(&c.name)).collect();
    let planned: Vec<_> = planned.iter().filter(|c| !is_meta(&c.name)).collect();
    let same = now.len() == planned.len()
        && (now.iter().zip(&planned)).all(|(a, b)| a.name == b.name && a.data_type == b.data_type);
    if same {
        return Ok(());
    }
    Err(krishiv_common::error::KrishivConcurrentCommit {
        root: shown.to_owned(),
        version: "with other columns".to_owned(),
    }
    .into())
}

/// The read of the Hudi table at the qualified `path`, with the options its store needs.
fn hudi_source(path: &str, options: &BTreeMap<String, OptionValue>) -> ReadSource {
    let store = options.iter();
    let store = store.filter(|(key, _)| !key.to_ascii_lowercase().starts_with("hoodie."));
    ReadSource::files(
        HUDI,
        vec![OptionValue::from_user("path", path)],
        store.map(|(k, v)| (k.clone(), v.clone())).collect(),
    )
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

/// The scan that names a write's target.
fn target_scan(source: ReadSource, columns: &[TableColumn]) -> Scan {
    Scan {
        source,
        output: bound(columns),
        version: None,
        variant_requests: Vec::new(),
        identity: None,
    }
}

/// The columns of the rows of `a` that a table stores, all nullable as Hudi writes them.
fn stored(a: &Analysis) -> Vec<TableColumn> {
    let columns = a.analyzed.output.iter().filter(|c| !is_meta(&c.name));
    columns
        .map(|c| {
            let data_type = krishiv_plan::without_generated_marker(&c.data_type).as_nullable();
            TableColumn::new(c.name.clone(), data_type, true)
        })
        .collect()
}

/// The table at `path` as the store assignment rules take a table: never stored.
fn entry(path: &str, columns: &[TableColumn]) -> CatalogTable {
    CatalogTable {
        namespace: HUDI.to_owned(),
        name: path.to_owned(),
        managed: false,
        provider: HUDI.to_owned(),
        provider_written: HUDI.to_owned(),
        location: std::path::PathBuf::from(path),
        columns: columns
            .iter()
            .filter(|c| !is_meta(&c.name))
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

/// The columns of the table at the qualified `path` without Hudi's own, `None` when there is no table.
///
/// # Errors
/// What opening the table fails with.
pub(super) async fn path_columns(
    path: &str,
    env: &crate::session::QueryEnv,
) -> Result<Option<Vec<StoreColumn>>, KrishivError> {
    let source = hudi_source(path, &BTreeMap::new());
    let columns = env.catalog.hudi().existing_columns(&source).await?;
    Ok(columns.map(|columns| entry(path, &columns).columns))
}

/// Hudi's names for SQL, in lower case, and the options they stand for.
const SQL_NAMES: [(&str, &str); 5] = [
    ("primarykey", "hoodie.datasource.write.recordkey.field"),
    ("orderingfields", "hoodie.table.ordering.fields"),
    ("precombinefield", "hoodie.table.ordering.fields"),
    ("type", "hoodie.datasource.write.table.type"),
    // What an INSERT INTO does.
    (
        "hoodie.spark.sql.insert.into.operation",
        "hoodie.datasource.write.operation",
    ),
];

/// `properties` as write options; what is not Hudi's is left out.
fn sql_options<'a>(
    properties: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (key, value) in properties {
        let lower = key.to_ascii_lowercase();
        let known = SQL_NAMES.iter().find(|(name, _)| *name == lower);
        let value = match (lower.as_str(), value.to_ascii_lowercase().as_str()) {
            ("type", "cow") => "COPY_ON_WRITE".to_owned(),
            ("type", "mor") => "MERGE_ON_READ".to_owned(),
            _ => value.clone(),
        };
        if let Some((_, option)) = known {
            out.insert((*option).to_owned(), value);
        } else if lower.starts_with("hoodie.") {
            out.insert(lower, value);
        }
    }
    out
}

/// The entry of a Hudi catalog table as a write by `operation` takes it: without Hudi's own columns.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a change other than of rows.
pub(super) fn written_table(
    table: &CatalogTable,
    operation: &str,
) -> Result<CatalogTable, KrishivError> {
    if !matches!(
        operation,
        "INSERT" | "INSERT OVERWRITE" | "DELETE" | "UPDATE TABLE" | "MERGE INTO TABLE"
    ) {
        return Err(krishiv_common::error::UnsupportedFeatureTableOperation {
            table_name: super::quoted(&table.namespace, &table.name),
            operation: format!("{operation} on a Hudi table"),
        }
        .into());
    }
    let mut table = table.clone();
    table.columns.retain(|c| !is_meta(&c.name));
    Ok(table)
}

/// A write into a Hudi table that exists.
pub(super) struct HudiFill<'a> {
    pub(super) source: ReadSource,
    /// The table's columns, without Hudi's own.
    pub(super) table: &'a CatalogTable,
    pub(super) mode: WriteMode,
    pub(super) options: BTreeMap<String, String>,
    /// The table's name in errors.
    pub(super) shown: &'a str,
}

impl Session {
    /// `df.write.format("hudi").mode(mode).options(options).save(path)`.
    ///
    /// # Errors
    /// `PATH_ALREADY_EXISTS` for `errorifexists` on an existing table, Spark's column errors for rows that do
    /// not fit the table, a refused option, and whatever the query or the commit fails with.
    pub(crate) async fn save_hudi(
        &self,
        df: &DataFrame,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
        partition_by: &[String],
    ) -> Result<(), KrishivError> {
        let mode = SaveMode::parse(mode)?;
        refuse_key_option(options.keys())?;
        let qualified = self.qualify_path(path)?;
        let source = hudi_source(&qualified, options);
        // A secret option reaches the store through the table's location, never the request.
        let mut plain: BTreeMap<String, String> = options
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.as_plain()?.to_owned())))
            .collect();
        // As Hudi: the option wins over `partitionBy`.
        if !partition_by.is_empty() && !plain.keys().any(|k| k.eq_ignore_ascii_case(PARTITIONS)) {
            plain.insert(PARTITIONS.to_owned(), partition_by.join(","));
        }
        let parsed = HudiWriteOptions::parse(&plain)?;
        // Asked before the path is read, and the same whether there is a table: a refused user does not
        // learn that. A write may make the table, or change it.
        let privileges: &[Privilege] = match mode {
            SaveMode::ErrorIfExists | SaveMode::Ignore => &[Privilege::Create],
            SaveMode::Append | SaveMode::Overwrite => &[Privilege::Create, Privilege::Modify],
        };
        self.authorize_qualified_root(&qualified, privileges, krishiv_sql::StatementClass::Write)
            .await?;
        let env = self.query_env();
        super::row_level::refuse_idempotency_key(&env.config)?;
        let shown = format!("`{HUDI}`.`{}`", qualified.replace('`', "``"));
        let Some(columns) = env.catalog.hudi().existing_columns(&source).await? else {
            // Another write may make the table first: the mode goes with the write.
            let first = match mode {
                SaveMode::Ignore => Some(IF_EXISTS_IGNORE),
                SaveMode::ErrorIfExists => Some("error"),
                SaveMode::Append | SaveMode::Overwrite => None,
            };
            if let Some(then) = first {
                plain.insert(IF_EXISTS.to_owned(), then.to_owned());
            }
            let write = match mode {
                SaveMode::Overwrite => WriteMode::Truncate,
                _ => WriteMode::Append,
            };
            return self
                .create_hudi(df, source, parsed, write, plain, &shown)
                .await;
        };
        let mode = match mode {
            SaveMode::Ignore => return Ok(()),
            SaveMode::ErrorIfExists => {
                return Err(PathAlreadyExists {
                    output_path: qualified,
                }
                .into());
            }
            SaveMode::Append => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
        };
        let table = entry(&qualified, &columns);
        // The rows of a delete need no more than their key: the other columns count as NULL.
        let df = if parsed.deletes() {
            &self.with_missing(df, &table).await?
        } else {
            df
        };
        let fill = HudiFill {
            source,
            table: &table,
            mode,
            options: plain,
            shown: &shown,
        };
        self.fill_hudi(df, fill, &[], true).await
    }

    /// `df` with a NULL column for each column of `table` it does not have.
    async fn with_missing(
        &self,
        df: &DataFrame,
        table: &CatalogTable,
    ) -> Result<DataFrame, KrishivError> {
        let a = df.action_analysis().await?;
        let has = |name: &str| {
            let mut output = a.analyzed.output.iter();
            output.any(|c| c.name.eq_ignore_ascii_case(name))
        };
        let mut df = df.clone();
        for column in table.columns.iter().filter(|c| !has(&c.name)) {
            df = df.with_column(&column.name, lit_null().cast(column.data_type.clone()));
        }
        Ok(df)
    }

    /// Makes a table of the rows of `df` where there is none.
    pub(super) async fn create_hudi(
        &self,
        df: &DataFrame,
        source: ReadSource,
        parsed: HudiWriteOptions,
        mode: WriteMode,
        options: BTreeMap<String, String>,
        shown: &str,
    ) -> Result<(), KrishivError> {
        let a = df.action_analysis().await?;
        let columns = stored(&a);
        let fields: Vec<_> = columns
            .iter()
            .map(|c| c.data_type.to_arrow_field(&c.name, c.nullable))
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let new = a.env.catalog.hudi().new_table(&source, schema, parsed)?;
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
        let meta: Vec<&str> = krishiv_connectors_hudi::META.to_vec();
        let rows = df.drop(meta);
        // The union brings the new table into the query's analysis; it adds no rows.
        let rows = rows.union(&hidden.limit(0));
        let a = rows.action_analysis().await?;
        self.run_hudi_write(&a, scan, mode, options, shown).await
    }

    /// Writes the rows of `df` into the table `into` names: columns by name, by the list `listed` or by
    /// position, values with Spark's store assignment.
    pub(super) async fn fill_hudi(
        &self,
        df: &DataFrame,
        into: HudiFill<'_>,
        listed: &[String],
        by_name: bool,
    ) -> Result<(), KrishivError> {
        let HudiFill {
            source,
            table,
            mode,
            options,
            shown,
        } = into;
        let a = df.action_analysis().await?;
        let conf = &a.env.analysis.conf;
        let legacy = a
            .env
            .config
            .get(&krishiv_common::config::STORE_ASSIGNMENT_POLICY)
            .and_then(krishiv_common::config::ConfigValue::as_str)
            .is_some_and(|p| p.eq_ignore_ascii_case("LEGACY"));
        let renamed: Vec<String> = (0..a.analyzed.output.len())
            .map(|i| format!("__krishiv_c{i}"))
            .collect();
        // The rows of a read of a Hudi table bring Hudi's columns along.
        let (places, output): (Vec<usize>, Vec<TableColumn>) = a
            .analyzed
            .output
            .iter()
            .enumerate()
            .filter(|(_, c)| !is_meta(&c.name))
            .map(|(i, c)| {
                let column = TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable);
                (i, column)
            })
            .unzip();
        let from = assign(
            table,
            Some(shown),
            listed,
            by_name,
            &output,
            conf.case_sensitive,
            legacy,
            self.state.profile,
        )?;
        let staged: Vec<String> = (0..from.len()).map(|i| format!("__krishiv_v{i}")).collect();
        let values = from.iter().zip(&table.columns).map(|(from, column)| {
            let Source::Position(i) = from else {
                return lit_null().cast(column.data_type.clone());
            };
            let (value, given) = (col(&renamed[places[*i]]), &output[*i].data_type);
            if *given == column.data_type {
                value
            } else if legacy {
                let names = by_name.then_some(conf.case_sensitive);
                legacy_store_cast(value, given, &column.data_type, 0, names)
            } else if by_name {
                ansi_store_cast_by_name(value, given, &column.data_type, conf.case_sensitive)
            } else {
                value.cast_ansi(column.data_type.clone())
            }
        });
        // Computed in one projection and checked in the next, so that a check that reads its value several
        // times evaluates it once.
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
        let a = computed.select(checked).action_analysis().await?;
        let columns = a.env.catalog.hudi().columns(&source).await?;
        still_has(&columns, &table.columns, shown)?;
        let scan = target_scan(source, &columns);
        self.run_hudi_write(&a, scan, mode, options, shown)
            .await
            .map_err(|e| overflow_in_table_insert(e, table, &output, &from))
    }

    /// Makes the Hudi table of the new catalog entry `table` with the rows of `df` (of its columns), or takes
    /// the one at its location when there is one and `df` is `None`; then the entry's columns are the table's.
    pub(super) async fn new_hudi_entry(
        &self,
        table: &mut CatalogTable,
        df: Option<&DataFrame>,
    ) -> Result<(), KrishivError> {
        if table.layout.bucket.is_some() {
            return Err(super::unsupported("a bucketed Hudi table"));
        }
        refuse_key_option(table.options.keys().chain(table.properties.keys()))?;
        // The reader takes the store's options only: what is Hudi's is a property.
        let (hoodie, rest) = std::mem::take(&mut table.options)
            .into_iter()
            .partition(|(k, _)| {
                let lower = k.to_ascii_lowercase();
                lower.starts_with("hoodie.") || SQL_NAMES.iter().any(|(name, _)| *name == lower)
            });
        table.options = rest;
        let hoodie: BTreeMap<String, String> = hoodie;
        table.properties.extend(hoodie);
        let mut options = sql_options(&table.properties);
        let qualified = self.qualify_path(&table.location.display().to_string())?;
        let store = crate::catalog::table_source(table);
        let ReadSource::Files {
            options: store_options,
            ..
        } = &store
        else {
            return Err(crate::session::internal(
                "a Hudi table that is not at a path".to_owned(),
            ));
        };
        let source = hudi_source(&qualified, store_options);
        self.authorize_qualified_root(
            &qualified,
            &[Privilege::Create, Privilege::Modify],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        let env = self.query_env();
        if df.is_some() {
            super::row_level::refuse_idempotency_key(&env.config)?;
        }
        let shown = super::quoted(&table.namespace, &table.name);
        let existing = env.catalog.hudi().existing_columns(&source).await?;
        let written: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
        let stored: Vec<String> = match &existing {
            Some(columns) => columns.iter().map(|c| c.name.clone()).collect(),
            None => written.clone(),
        };
        let same = |a: &str, b: &str| same_column(a, b, [&written, &stored]);
        match (&existing, df) {
            (Some(_), Some(_)) => {
                return Err(PathAlreadyExists {
                    output_path: qualified,
                }
                .into());
            }
            (Some(columns), None) => {
                let found = |c: &StoreColumn| {
                    let mut stored = columns.iter();
                    stored.any(|e| same(&c.name, &e.name) && e.data_type == c.data_type)
                };
                if let Some(c) = table.columns.iter().find(|c| !found(c)) {
                    return Err(krishiv_common::error::UnsupportedFeatureTableOperation {
                        table_name: shown,
                        operation: format!(
                            "a declared column {} that the Hudi table at the location does not have",
                            c.name
                        ),
                    }
                    .into());
                }
                // Without them a dynamic overwrite would take the table for one without partitions, and
                // replace all of it.
                let own = env.catalog.hudi().partition_columns(&source).await?;
                let declared = &table.layout.partition_columns;
                let agrees = declared.len() == own.len()
                    && (declared.iter().zip(&own)).all(|(a, b)| same(a, b));
                if !declared.is_empty() && !agrees {
                    return Err(krishiv_common::error::UnsupportedFeatureTableOperation {
                        table_name: shown,
                        operation: format!(
                            "PARTITIONED BY ({}) over the Hudi table at the location, whose partition \
                             columns are ({})",
                            declared.join(", "),
                            own.join(", ")
                        ),
                    }
                    .into());
                }
                table.layout.partition_columns = own;
            }
            (None, _) => {
                if table.columns.is_empty() {
                    return Err(krishiv_common::error::UnableToInferSchema {
                        format: table.provider_written.clone(),
                    }
                    .into());
                }
                let name = table.name.clone();
                options
                    .entry("hoodie.table.name".to_owned())
                    .or_insert(name);
                if !table.layout.partition_columns.is_empty() {
                    let declared = &table.layout.partition_columns;
                    for name in [PARTITIONS, "hoodie.table.partition.fields"] {
                        let Some(named) = options.get(name) else {
                            continue;
                        };
                        let named: Vec<&str> = named.split(',').map(str::trim).collect();
                        let agrees = named.len() == declared.len()
                            && (named.iter().zip(declared)).all(|(a, b)| same(a, b));
                        if !agrees {
                            return Err(krishiv_common::error::UnsupportedFeatureTableOperation {
                                table_name: shown,
                                operation: format!(
                                    "PARTITIONED BY ({}) with {name} = {}",
                                    declared.join(", "),
                                    named.join(", ")
                                ),
                            }
                            .into());
                        }
                    }
                    options.insert(PARTITIONS.to_owned(), declared.join(","));
                }
                // As a table that Spark's SQL makes; a DataFrame write has the other default.
                options
                    .entry("hoodie.datasource.write.hive_style_partitioning".to_owned())
                    .or_insert_with(|| "true".to_owned());
                let operation = options.entry("hoodie.datasource.write.operation".to_owned());
                operation.or_insert_with(|| "insert".to_owned());
                // As above, for a table made from a query.
                if df.is_some() {
                    options.insert(IF_EXISTS.to_owned(), "error".to_owned());
                }
                let empty;
                let df = if let Some(df) = df {
                    df
                } else {
                    let nulls = table.columns.iter().map(|c| {
                        let null = lit_null().cast(c.data_type.clone());
                        null.alias(&c.name)
                    });
                    let nulls: Vec<_> = nulls.collect();
                    empty = self.range(0, 0, 1, None).select(nulls);
                    &empty
                };
                let parsed = HudiWriteOptions::parse(&options)?;
                self.create_hudi(
                    df,
                    source.clone(),
                    parsed,
                    WriteMode::Append,
                    options,
                    &shown,
                )
                .await?;
                // A property can have named them: see above.
                let catalog = self.query_env().catalog;
                table.layout.partition_columns = catalog.hudi().partition_columns(&source).await?;
            }
        }
        let columns = match existing {
            Some(columns) => columns,
            None => self.query_env().catalog.hudi().columns(&source).await?,
        };
        // The files keep no default, comment or length of a column: those stay as declared.
        let declared = std::mem::take(&mut table.columns);
        let of = |c: TableColumn| {
            let declared = declared.iter().find(|d| same(&d.name, &c.name));
            let plain = StoreColumn::plain(c.name, c.data_type, c.nullable);
            match declared {
                Some(d) => StoreColumn {
                    name: plain.name,
                    data_type: plain.data_type,
                    nullable: plain.nullable,
                    ..d.clone()
                },
                None => plain,
            }
        };
        table.columns = columns.into_iter().map(of).collect();
        Ok(())
    }

    /// The table an `INSERT` into `` hudi.`/path` `` writes, `None` when `written` is not such a
    /// name, a table or temporary view has it, or no Hudi table is at the path.
    ///
    /// # Errors
    /// The access refusal and what opening the table fails with.
    pub(super) async fn hudi_path_table(
        &self,
        written: &krishiv_sql::ast::DdlName,
        name: &super::TableName,
        env: &crate::session::QueryEnv,
    ) -> Result<Option<Arc<CatalogTable>>, KrishivError> {
        use crate::store::CatalogStore as _;
        let parts = crate::access::ddl_parts(written, env)?;
        let [format, path] = parts.as_slice() else {
            return Ok(None);
        };
        if !format.eq_ignore_ascii_case(HUDI)
            || !super::by_path::is_table_path(path)
            || self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some()
            || self.temp_entry_of(name, env)
        {
            return Ok(None);
        }
        let qualified = self.qualify_path(path)?;
        self.authorize_qualified_root(
            &qualified,
            &[Privilege::Modify],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        let Some(columns) = path_columns(&qualified, env).await? else {
            return Ok(None);
        };
        let mut table = entry(&qualified, &[]);
        path.clone_into(&mut table.name);
        table.columns = columns;
        // A dynamic overwrite replaces the partitions it writes, and no others.
        let source = hudi_source(&qualified, &BTreeMap::new());
        table.layout.partition_columns = env.catalog.hudi().partition_columns(&source).await?;
        Ok(Some(Arc::new(table)))
    }

    /// The mode and options of an `INSERT` into `table`, refusing what the write would refuse of them.
    pub(super) fn hudi_insert(
        &self,
        table: &CatalogTable,
        target: &super::InsertTarget<'_>,
        dynamic: bool,
    ) -> Result<(WriteMode, BTreeMap<String, String>), KrishivError> {
        refuse_key_option(
            (target.options.into_iter().flatten().map(|(k, _)| k))
                .chain(target.sql_options.iter().map(|(k, _)| k)),
        )?;
        let mut options = sql_options(&table.properties);
        let given: BTreeMap<String, String> = target
            .options
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| Some((k.clone(), v.as_plain()?.to_owned())))
            .chain(target.sql_options.iter().cloned())
            .collect();
        options.extend(sql_options(&given));
        let mode = if !target.overwrite {
            let operation = options.entry("hoodie.datasource.write.operation".to_owned());
            operation.or_insert_with(|| "insert".to_owned());
            WriteMode::Append
        } else if target.statics.is_empty() && !dynamic {
            WriteMode::Truncate
        } else if target.statics.is_empty()
            || target.statics.len() == table.layout.partition_columns.len()
        {
            if !target.statics.is_empty() {
                let named = krishiv_connectors_hudi::ONE_PARTITION.to_owned();
                options.insert(named, String::new());
            }
            WriteMode::OverwriteDynamic
        } else {
            return Err(super::unsupported(
                "INSERT OVERWRITE of a Hudi table with some of its partition columns given",
            ));
        };
        super::row_level::refuse_idempotency_key(&self.query_env().config)?;
        HudiWriteOptions::parse(&options)?;
        Ok((mode, options))
    }

    /// Writes the rows of `df`, which are of the columns of the catalog table `table`, into it.
    pub(super) async fn insert_hudi(
        &self,
        table: &CatalogTable,
        df: &DataFrame,
        target: &super::InsertTarget<'_>,
        dynamic: bool,
    ) -> Result<(), KrishivError> {
        let (mode, options) = self.hudi_insert(table, target, dynamic)?;
        let a = df.action_analysis().await?;
        let source = crate::catalog::table_source(table);
        let columns = a.env.catalog.hudi().columns(&source).await?;
        let shown = super::quoted(&table.namespace, &table.name);
        still_has(&columns, &table.columns, &shown)?;
        let scan = target_scan(source, &columns);
        self.run_hudi_write(&a, scan, mode, options, &shown).await
    }

    /// Runs the query `a` into the table `scan` reads, as one commit.
    async fn run_hudi_write(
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
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        // Also on a failed or dropped write: its commit may have happened.
        let _refresh = RefreshFiles(self);
        let mut stream = Box::pin(self.run(&plan, &a.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        Ok(())
    }
}

/// Refreshes the session's file reads when dropped.
struct RefreshFiles<'a>(&'a Session);

impl Drop for RefreshFiles<'_> {
    fn drop(&mut self) {
        self.0.refresh_files();
    }
}

/// A Hudi write does not deduplicate, so the per-write `krishiv.write.idempotencyKey` is refused as
/// the session setting is (E34), among the plain and the secret options alike.
fn refuse_key_option<'a>(mut keys: impl Iterator<Item = &'a String>) -> Result<(), KrishivError> {
    let named = krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION;
    if keys.any(|k| k.eq_ignore_ascii_case(named)) {
        return Err(super::unsupported(
            "krishiv.write.idempotencyKey on a Hudi write; remove the option",
        ));
    }
    Ok(())
}
