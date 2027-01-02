// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE` and `SHOW` of a declared catalog's table, and `DESCRIBE NAMESPACE` of its
//! namespaces, as Spark prints those of Iceberg's catalog
//! (`tests/fixtures/iceberg-1.12.0/rest-ddl.json`). A catalog that describes nothing keeps the
//! refusal of the statement.

use krishiv_common::error::{KrishivError, UnresolvedColumnWithoutSuggestion};
use krishiv_common::names::{NameRule, quote_if_needed, quote_parts};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{NameForm, Privilege, Securable, TableColumn, TableIdent, TableMeta};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{ColumnName, DdlName, DescribeMode, ShowKind};
use krishiv_types::DataType;

use super::{Cell, cols, keep, redact, s, sql_literal, tree_string, type_sql, unsupported};
use crate::catalog_registry::{
    PartitionField, PartitionTransform, TableDescription, schema_not_found,
};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// A declared table that can be described.
struct Described {
    meta: TableMeta,
    info: TableDescription,
}

impl Described {
    /// `catalog.namespace.table` as the commands print it.
    fn name(&self, rule: NameRule) -> String {
        self.meta
            .ident
            .parts()
            .iter()
            .map(|p| quote_if_needed(p, rule))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn comment_of(&self, column: &str) -> Option<&str> {
        self.meta.column_comments.get(column).map(String::as_str)
    }

    fn column_type(&self, column: &str) -> Option<&DataType> {
        self.meta
            .columns
            .iter()
            .find(|c| c.name == column)
            .map(|c| &c.data_type)
    }

    /// The listed properties with `option.` secrets hidden, as `[k=v,..]`.
    fn property_list(&self) -> String {
        let pairs: Vec<String> = self
            .info
            .properties
            .iter()
            .map(|(k, v)| format!("{k}={}", redact(k, v)))
            .collect();
        format!("[{}]", pairs.join(","))
    }
}

/// `bucket(4, id)` and its siblings; an identity field is its column.
fn transform_text(field: &PartitionField, rule: NameRule) -> String {
    let column = quote_if_needed(&field.column, rule);
    match field.transform {
        PartitionTransform::Identity => column.into_owned(),
        PartitionTransform::Bucket(n) => format!("bucket({n}, {column})"),
        PartitionTransform::Truncate(w) => format!("truncate({w}, {column})"),
        PartitionTransform::Years => format!("years({column})"),
        PartitionTransform::Months => format!("months({column})"),
        PartitionTransform::Days => format!("days({column})"),
        PartitionTransform::Hours => format!("hours({column})"),
    }
}

fn row3(name: &str, data_type: &str) -> Vec<Cell> {
    vec![s(name), s(data_type), s("")]
}

/// Spark's `DataType.defaultSize`, which Iceberg's size estimate multiplies by the row count.
fn default_size(ty: &DataType) -> u64 {
    match ty {
        DataType::Short => 2,
        DataType::Integer | DataType::Float | DataType::Date => 4,
        DataType::Long | DataType::Double | DataType::Timestamp | DataType::TimestampNtz => 8,
        DataType::Decimal(d) => {
            if d.precision() <= 18 {
                8
            } else {
                16
            }
        }
        DataType::String => 20,
        DataType::Binary => 100,
        DataType::Array(a) => default_size(a.element_type()),
        DataType::Map(m) => default_size(m.key_type()) + default_size(m.value_type()),
        DataType::Struct(fields) => fields
            .fields()
            .iter()
            .map(|f| default_size(f.data_type()))
            .sum(),
        // Boolean, byte and void.
        _ => 1,
    }
}

/// The `DESCRIBE` rows of the table: columns, partitioning, and with `extended` the metadata
/// columns and the table's details.
fn describe_rows(
    table: &Described,
    extended: bool,
    rule: NameRule,
) -> Result<Vec<Vec<Cell>>, KrishivError> {
    let info = &table.info;
    let mut rows: Vec<Vec<Cell>> = table
        .meta
        .columns
        .iter()
        .map(|c| {
            vec![
                s(&c.name),
                s(shown_type(c)),
                table.comment_of(&c.name).map(str::to_owned),
            ]
        })
        .collect();
    let identity = info
        .partitioning
        .iter()
        .all(|f| f.transform == PartitionTransform::Identity);
    if !info.partitioning.is_empty() {
        if identity {
            rows.push(row3("# Partition Information", ""));
            rows.push(vec![s("# col_name"), s("data_type"), s("comment")]);
            for field in &info.partitioning {
                let ty = table.column_type(&field.column).ok_or_else(|| {
                    unsupported("DESCRIBE of a table partitioned by a nested field")
                })?;
                rows.push(vec![
                    s(&field.column),
                    s(ty.catalog_string()),
                    table.comment_of(&field.column).map(str::to_owned),
                ]);
            }
        } else {
            rows.push(row3("", ""));
            rows.push(row3("# Partitioning", ""));
            rows.extend(
                info.partitioning
                    .iter()
                    .enumerate()
                    .map(|(i, f)| row3(&format!("Part {i}"), &transform_text(f, rule))),
            );
        }
    }
    if !extended {
        return Ok(rows);
    }
    let partition = partition_type(table)?;
    rows.push(row3("", ""));
    rows.push(row3("# Metadata Columns", ""));
    for (name, ty) in [
        ("_spec_id", "int"),
        ("_partition", partition.as_str()),
        ("_file", "string"),
        ("_pos", "bigint"),
        ("_deleted", "boolean"),
    ] {
        rows.push(row3(name, ty));
    }
    rows.push(row3("", ""));
    rows.push(row3("# Detailed Table Information", ""));
    rows.push(row3("Name", &table.name(rule)));
    rows.push(row3("Type", "MANAGED"));
    if let Some(comment) = &info.comment {
        rows.push(row3("Comment", comment));
    }
    rows.push(row3("Location", &info.location));
    rows.push(row3("Provider", "iceberg"));
    if let Some(owner) = &info.owner {
        rows.push(row3("Owner", owner));
    }
    rows.push(row3("Table_type", "EXTERNAL"));
    rows.push(row3("Table Properties", &table.property_list()));
    let width: u64 = table
        .meta
        .columns
        .iter()
        .map(|c| default_size(&c.data_type))
        .sum();
    let bytes = info.rows.saturating_mul(width);
    rows.push(vec![
        s("Statistics"),
        s(format!("{bytes} bytes, {} rows", info.rows)),
        None,
    ]);
    Ok(rows)
}

/// The type of Iceberg's `_partition` column.
fn partition_type(table: &Described) -> Result<String, KrishivError> {
    if table.info.evolved_partitioning {
        return Err(unsupported(
            "DESCRIBE ... EXTENDED of a table whose partitioning changed",
        ));
    }
    let mut fields = Vec::with_capacity(table.info.partitioning.len());
    for field in &table.info.partitioning {
        let ty = match field.transform {
            PartitionTransform::Identity | PartitionTransform::Truncate(_) => table
                .column_type(&field.column)
                .ok_or_else(|| unsupported("DESCRIBE of a table partitioned by a nested field"))?
                .catalog_string(),
            PartitionTransform::Days => "date".to_owned(),
            _ => "int".to_owned(),
        };
        fields.push(format!("{}:{ty}", field.name));
    }
    Ok(format!("struct<{}>", fields.join(",")))
}

/// A column's type as `DESCRIBE` prints it: a `CHAR` / `VARCHAR` column its declared one.
fn shown_type(column: &TableColumn) -> String {
    column
        .char_varchar
        .clone()
        .unwrap_or_else(|| column.data_type.catalog_string())
}

/// `SHOW CREATE TABLE`.
fn create_statement(table: &Described, rule: NameRule) -> Result<String, KrishivError> {
    let info = &table.info;
    let mut columns = Vec::with_capacity(table.meta.columns.len());
    for c in &table.meta.columns {
        let ty = match &c.char_varchar {
            Some(cv) if !cv.contains('<') => cv.to_uppercase(),
            _ => type_sql(&c.data_type)?,
        };
        let mut out = format!("  {} {ty}", quote_if_needed(&c.name, rule));
        if !c.nullable {
            out.push_str(" NOT NULL");
        }
        if let Some(comment) = table.comment_of(&c.name) {
            out.push_str(&format!(" COMMENT {}", sql_literal(comment)));
        }
        columns.push(out);
    }
    let mut out = format!(
        "CREATE TABLE {} (\n{})\nUSING iceberg\n",
        table.name(rule),
        columns.join(",\n")
    );
    let mut partitioned = Vec::new();
    let mut buckets = Vec::new();
    for field in &info.partitioning {
        match field.transform {
            PartitionTransform::Bucket(n) => buckets.push((n, &field.column)),
            _ => partitioned.push(transform_text(field, rule)),
        }
    }
    if !partitioned.is_empty() {
        out.push_str(&format!("PARTITIONED BY ({})\n", partitioned.join(", ")));
    }
    match buckets.as_slice() {
        [] => {}
        [(n, column)] => out.push_str(&format!(
            "CLUSTERED BY ({})\nINTO {n} BUCKETS\n",
            quote_if_needed(column, rule)
        )),
        _ => return Err(unsupported("SHOW CREATE TABLE with two bucket partitions")),
    }
    if let Some(comment) = &info.comment {
        out.push_str(&format!("COMMENT {}\n", sql_literal(comment)));
    }
    out.push_str(&format!("LOCATION {}\n", sql_literal(&info.location)));
    let properties: Vec<String> = info
        .properties
        .iter()
        .map(|(k, v)| format!("  {} = {}", sql_literal(k), sql_literal(redact(k, v))))
        .collect();
    out.push_str(&format!("TBLPROPERTIES (\n{})\n", properties.join(",\n")));
    Ok(out)
}

/// The `information` cell of `SHOW TABLE EXTENDED`.
fn extended_information(table: &Described) -> String {
    let info = &table.info;
    let ident = &table.meta.ident;
    let mut out = format!(
        "Catalog: {}\nNamespace: {}\nTable: {}\nType: MANAGED\n",
        ident.catalog,
        ident.namespace.join("."),
        ident.name
    );
    if let Some(comment) = &info.comment {
        out.push_str(&format!("Comment: {comment}\n"));
    }
    out.push_str(&format!("Location: {}\nProvider: iceberg\n", info.location));
    if let Some(owner) = &info.owner {
        out.push_str(&format!("Owner: {owner}\n"));
    }
    // Spark joins the characters of the property list, not its entries (the golden records it).
    let letters: Vec<String> = table.property_list().chars().map(String::from).collect();
    out.push_str(&format!(
        "Table_type: EXTERNAL\nTable Properties: [{}]\n",
        letters.join(", ")
    ));
    let fields: Vec<(&str, &DataType, bool)> = table
        .meta
        .columns
        .iter()
        .map(|c| (c.name.as_str(), &c.data_type, c.nullable))
        .collect();
    out.push_str(&format!("Schema: {}\n", tree_string(&fields)));
    out
}

impl Session {
    /// The declared table `ident`, or `None` when there is none.
    async fn load_described(
        &self,
        ident: &TableIdent,
        privilege: Privilege,
        env: &QueryEnv,
    ) -> Result<Option<Option<Described>>, KrishivError> {
        let Some(built) = self.declared_catalogs().built(&ident.catalog) else {
            return Ok(None);
        };
        let (catalog, caller) = built?;
        self.authorize_privilege(
            &Securable::Table(ident.clone()),
            privilege,
            StatementClass::Read,
        )
        .await?;
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        let Some(loaded) = catalog
            .load_declared(&caller, ident, TableRead::Current, form)
            .await?
        else {
            // A catalog that describes no table keeps the refusal for a missing one too.
            return Ok(catalog.as_describe().is_none().then_some(None));
        };
        // `t.branch_b` answers the table `t`, whose details are not the branch's, and the check above
        // was on the name as written: the refusal of the statement stays.
        if loaded.meta.ident.namespace.len() < ident.namespace.len() {
            return Ok(Some(None));
        }
        let info = loaded.table.as_ref().and_then(|t| t.description());
        Ok(Some(info.map(|info| Described {
            meta: loaded.meta,
            info,
        })))
    }

    /// `DESCRIBE NAMESPACE [EXTENDED]` of a declared catalog's namespace; `None` when the name is
    /// not one, or the catalog describes nothing: the statement goes on as before.
    ///
    /// # Errors
    /// `SCHEMA_NOT_FOUND`, also for a namespace the principal may not list; the catalog's failure.
    pub(super) async fn declared_describe_namespace(
        &self,
        name: &DdlName,
        extended: bool,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some((_, canonical, namespace)) = self.declared_namespace_target(name)? else {
            return Ok(None);
        };
        let Some(built) = self.declared_catalogs().built(&canonical) else {
            return Ok(None);
        };
        let (catalog, caller) = built?;
        let Some(describe) = catalog.as_describe() else {
            return Ok(None);
        };
        if !self.declared_namespace_listed(&canonical, &namespace).await {
            return Err(schema_not_found(&canonical, &namespace));
        }
        let Some(mut info) = describe.load_namespace(&caller, &namespace).await? else {
            return Err(schema_not_found(&canonical, &namespace));
        };
        let rule = self.state.profile.name_rule();
        let shown = namespace
            .iter()
            .map(|p| quote_if_needed(p, rule))
            .collect::<Vec<_>>()
            .join(".");
        // Spark's reserved namespace properties, in its order; the rest are `Properties`.
        let mut rows = vec![
            vec![s("Catalog Name"), s(&canonical)],
            vec![s("Namespace Name"), s(shown)],
        ];
        let reserved = [
            ("Comment", info.comment.take()),
            ("Collation", info.properties.remove("collation")),
            ("Location", info.location.take()),
            ("Owner", info.properties.remove("owner")),
        ];
        rows.extend(
            reserved
                .into_iter()
                .filter_map(|(label, value)| Some(vec![s(label), s(value?)])),
        );
        if extended {
            let properties = info
                .properties
                .iter()
                .map(|(k, v)| format!("({k},{})", redact(k, v)))
                .collect::<Vec<_>>()
                .join(", ");
            let shown = if properties.is_empty() {
                String::new()
            } else {
                format!("({properties})")
            };
            rows.push(vec![s("Properties"), s(shown)]);
        }
        self.ordered_frame(cols::DESCRIBE_NAMESPACE, &[], rows)
            .await
            .map(Some)
    }

    /// The declared table `name` names. `None` when the name is not a declared catalog's, or the
    /// catalog describes no tables: the statement goes on as before.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; the access check's and the catalog's failures.
    async fn described_table(
        &self,
        name: &DdlName,
        privilege: Privilege,
        env: &QueryEnv,
    ) -> Result<Option<Described>, KrishivError> {
        let Some(parts) = self.declared_write_parts(name, env)? else {
            return Ok(None);
        };
        let [catalog, namespace @ .., table] = parts.as_slice() else {
            return Ok(None);
        };
        let ident = TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: table.clone(),
        };
        match self.load_described(&ident, privilege, env).await? {
            Some(described) => Ok(described),
            None => Err(self.declared_not_found(&parts)),
        }
    }

    /// `DESCRIBE [EXTENDED] table [column]`.
    pub(super) async fn declared_table_describe(
        &self,
        name: &DdlName,
        mode: Option<&DescribeMode>,
        column: &[ColumnName],
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let privilege = if mode.is_some() {
            Privilege::Select
        } else {
            Privilege::Browse
        };
        let Some(table) = self.described_table(name, privilege, env).await? else {
            return Ok(None);
        };
        let rule = self.state.profile.name_rule();
        if column.is_empty() {
            let rows = describe_rows(&table, mode.is_some(), rule)?;
            return Ok(Some(
                self.ordered_frame(cols::DESCRIBE_TABLE, &[], rows).await?,
            ));
        }
        let parts: Vec<String> = column.iter().map(ColumnName::error_label).collect();
        let [wanted] = parts.as_slice() else {
            return Err(unsupported(
                "DESCRIBE of a nested column of a catalog's table",
            ));
        };
        let case_sensitive = env.analysis.conf.case_sensitive;
        let found = table.meta.columns.iter().find(|c| {
            let shown = quote_if_needed(&c.name, rule);
            [&*shown, &*c.name].iter().any(|n| {
                let wanted = wanted.trim_matches('`');
                if case_sensitive {
                    *n == wanted
                } else {
                    n.eq_ignore_ascii_case(wanted)
                }
            })
        });
        let Some(found) = found else {
            return Err(UnresolvedColumnWithoutSuggestion {
                object_name: quote_parts(&parts),
            }
            .into());
        };
        let rows = vec![
            vec![s("col_name"), s(&found.name)],
            vec![s("data_type"), s(shown_type(found))],
            vec![
                s("comment"),
                s(table.comment_of(&found.name).unwrap_or("NULL")),
            ],
        ];
        Ok(Some(
            self.ordered_frame(cols::DESCRIBE_COLUMN, &[], rows).await?,
        ))
    }

    /// `SHOW TBLPROPERTIES`, `SHOW CREATE TABLE`, `SHOW COLUMNS` and `SHOW TABLE EXTENDED` of a
    /// declared catalog's table. `None` for any other statement.
    pub(super) async fn declared_table_show(
        &self,
        kind: &ShowKind,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        let rule = self.state.profile.name_rule();
        let (columns, booleans, rows): (_, &[&str], _) = match kind {
            ShowKind::TblProperties { name, key, .. } => {
                let Some(table) = self.described_table(name, Privilege::Browse, &env).await? else {
                    return Ok(None);
                };
                let properties = &table.info.properties;
                let rows = match key {
                    None => properties
                        .iter()
                        .map(|(k, v)| vec![s(k), s(redact(k, v))])
                        .collect(),
                    Some(key) => {
                        let value = properties.get(key).map_or_else(
                            || format!("Table {} does not have property: {key}", table.name(rule)),
                            |v| redact(key, v).to_owned(),
                        );
                        vec![vec![s(key), s(value)]]
                    }
                };
                (cols::SHOW_TBLPROPERTIES, &[], rows)
            }
            ShowKind::CreateTable { name, serde, .. } => {
                let Some(table) = self.described_table(name, Privilege::Select, &env).await? else {
                    return Ok(None);
                };
                if *serde {
                    return Err(unsupported("SHOW CREATE TABLE ... AS SERDE on a table"));
                }
                let statement = create_statement(&table, rule)?;
                (cols::SHOW_CREATE_TABLE, &[], vec![vec![s(statement)]])
            }
            ShowKind::Columns {
                table,
                namespace: None,
                ..
            } => {
                let Some(table) = self.described_table(table, Privilege::Browse, &env).await?
                else {
                    return Ok(None);
                };
                let rows = table
                    .meta
                    .columns
                    .iter()
                    .map(|c| vec![s(&c.name)])
                    .collect();
                (cols::SHOW_COLUMNS, &[], rows)
            }
            ShowKind::TableExtended {
                namespace: Some(namespace),
                pattern,
                partition: None,
                as_json: false,
                ..
            } => {
                let parts = crate::access::ddl_parts(namespace, &env)?;
                let [catalog, ns @ ..] = parts.as_slice() else {
                    return Ok(None);
                };
                let Some(catalog_name) = self.declared_catalogs().canonical(catalog) else {
                    return Ok(None);
                };
                if ns.is_empty() {
                    return Ok(None);
                }
                let Some(names) = self.declared_tables(catalog, ns).await else {
                    return Ok(None);
                };
                let mut rows = Vec::new();
                for name in names?.iter().filter(|t| keep(Some(pattern), t)) {
                    let ident = TableIdent {
                        catalog: catalog_name.clone(),
                        namespace: ns.to_vec(),
                        name: name.clone(),
                    };
                    match self.load_described(&ident, Privilege::Browse, &env).await? {
                        Some(Some(table)) => rows.push(vec![
                            s(ns.join(".")),
                            s(name),
                            s("False"),
                            s(extended_information(&table)),
                        ]),
                        // Dropped since the listing.
                        None => {}
                        Some(None) => return Ok(None),
                    }
                }
                (cols::SHOW_TABLE_EXTENDED, &["isTemporary"], rows)
            }
            _ => return Ok(None),
        };
        Ok(Some(self.ordered_frame(columns, booleans, rows).await?))
    }
}

#[cfg(test)]
mod tests;
