// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE` and `SHOW` of a declared catalog's table, and `DESCRIBE NAMESPACE` of its
//! namespaces, as Spark prints those of Iceberg's catalog
//! (`tests/fixtures/iceberg-1.12.0/rest-ddl.json`). A catalog that describes nothing keeps the
//! refusal of the statement.

use krishiv_common::error::{KrishivError, UnresolvedColumnWithoutSuggestion};
use krishiv_common::names::{NameRule, quote_if_needed, quote_parts};
use krishiv_common::secret::{REDACTED, is_sensitive_key, path_has_credential};
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{
    NameForm, Privilege, Securable, TableColumn, TableIdent, TableMeta, allowed,
};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{ColumnName, DdlName, DescribeMode, ShowKind};
use krishiv_types::{DataType, equals_ignore_case};

use super::{Cell, cols, keep, redact, s, sql_literal, tree_string, type_sql, unsupported};
use crate::catalog_registry::{
    CallerCatalog, CatalogCaller, PartitionField, PartitionTransform, TableDescription,
    schema_not_found,
};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// Whether `text` is one URL: a scheme and `://`, and no list of several.
fn is_url(text: &str) -> bool {
    text.split_once("://").is_some_and(|(scheme, rest)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c))
            && !rest.contains([',', ' ', '\n', '\t'])
    })
}

/// A location as the commands print it: a URL without its user information and query. The
/// container of an Azure location (`abfss://container@account`) is part of its address and stays.
fn shown_location(location: &str) -> String {
    let location = location.trim();
    let Some((scheme, rest)) = location.split_once("://") else {
        return krishiv_common::redact::redact(location).into_owned();
    };
    let rest = rest.split('?').next().unwrap_or_default();
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let azure = ["abfs", "abfss", "wasb", "wasbs"]
        .iter()
        .any(|s| scheme.eq_ignore_ascii_case(s));
    let host = match authority.rsplit_once('@') {
        Some((container, _)) if azure && !container.contains([':', '%']) => authority,
        Some((_, host)) => host,
        None => authority,
    };
    let bare = format!("{scheme}://{host}{path}");
    // A password with a raw `/` ends the authority early.
    if path_has_credential(&bare) {
        return REDACTED.to_owned();
    }
    bare
}

/// A property's value as the commands print it: hidden under a secret's name, a URL as
/// [`shown_location`], and without the credentials found in any other text.
///
/// The classifier of secret keys knows more than the word list of the session's tables (an account
/// key, a credential), and `s3.sse.key` holds the encryption key itself for SSE-C.
fn shown_value(key: &str, value: &str) -> String {
    if is_sensitive_key(key) || key.eq_ignore_ascii_case("s3.sse.key") {
        return REDACTED.to_owned();
    }
    let shown = redact(key, value);
    if is_url(shown) {
        shown_location(shown)
    } else if shown == value {
        krishiv_common::redact::redact(value).into_owned()
    } else {
        shown.to_owned()
    }
}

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
            .map(|(k, v)| format!("{k}={}", shown_value(k, v)))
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
    rows.push(row3("Location", &shown_location(&info.location)));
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
    out.push_str(&format!(
        "LOCATION {}\n",
        sql_literal(&shown_location(&info.location))
    ));
    let properties: Vec<String> = info
        .properties
        .iter()
        .map(|(k, v)| format!("  {} = {}", sql_literal(k), sql_literal(&shown_value(k, v))))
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
    out.push_str(&format!(
        "Location: {}\nProvider: iceberg\n",
        shown_location(&info.location)
    ));
    if let Some(owner) = &info.owner {
        out.push_str(&format!("Owner: {owner}\n"));
    }
    // Spark joins the characters of the property list, not its entries (the golden records it).
    let list = table.property_list();
    out.reserve(3 * list.len());
    out.push_str("Table_type: EXTERNAL\nTable Properties: [");
    for (i, letter) in list.chars().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push(letter);
    }
    out.push_str("]\n");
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
    /// The declared table `ident` for a principal holding `privilege` on it: `None` when there is
    /// none, `Some(None)` when the refusal of the statement stays.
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
        if catalog.as_describe().is_none() {
            return Ok(Some(None));
        }
        // The name as written, then the table a `t.branch_b` belongs to, both before the catalog
        // is asked.
        for checked in std::iter::once(ident.clone()).chain(catalog.base_table(ident)) {
            self.authorize_privilege(&Securable::Table(checked), privilege, StatementClass::Read)
                .await?;
        }
        self.load_checked(&*catalog, caller, ident, env).await
    }

    /// [`Self::load_described`] after its checks.
    async fn load_checked(
        &self,
        catalog: &dyn CallerCatalog,
        caller: CatalogCaller,
        ident: &TableIdent,
        env: &QueryEnv,
    ) -> Result<Option<Option<Described>>, KrishivError> {
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        // No data is read, so no storage credential is asked for.
        let caller = caller.with_metadata_only(true);
        let Some(loaded) = catalog
            .load_declared(&caller, ident, TableRead::Current, form)
            .await?
        else {
            return Ok(None);
        };
        // `t.branch_b` answers the table `t`, whose details are not the branch's.
        if loaded.meta.ident.namespace.len() < ident.namespace.len() {
            return Ok(Some(None));
        }
        let info = loaded.table.as_ref().and_then(|t| t.description());
        Ok(Some(info.map(|info| Described {
            meta: loaded.meta,
            info,
        })))
    }

    /// The declared catalog (canonical name) and namespace `name` names, or the current ones
    /// without a name. `None` for the session catalog's, `system`, `global_temp` and a catalog
    /// without a namespace.
    fn described_namespace(
        &self,
        name: Option<&DdlName>,
        env: &QueryEnv,
    ) -> Result<Option<(String, Vec<String>)>, KrishivError> {
        let written = match name {
            Some(name) => crate::access::ddl_parts(name, env)?,
            None => Vec::new(),
        };
        let declared = self.declared_catalogs();
        match written.as_slice() {
            [first, rest @ ..] if self.is_catalog_name(first) => {
                return Ok(declared
                    .canonical(first)
                    .filter(|_| !rest.is_empty())
                    .map(|catalog| (catalog, rest.to_vec())));
            }
            [only] if only.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) => {
                return Ok(None);
            }
            _ => {}
        }
        let catalogs = &env.analysis.catalogs;
        let Some(current) = declared.canonical(catalogs.current_catalog()) else {
            return Ok(None);
        };
        let namespace = if name.is_some() {
            written
        } else {
            catalogs.current_namespace().to_vec()
        };
        Ok((!namespace.is_empty()).then_some((current, namespace)))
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
        let env = self.query_env();
        let Some((canonical, namespace)) = self.described_namespace(Some(name), &env)? else {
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
        let caller = caller.with_metadata_only(true);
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
            ("Location", info.location.take().map(|l| shown_location(&l))),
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
                .map(|(k, v)| format!("({k},{})", shown_value(k, v)))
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
            if case_sensitive {
                c.name == *wanted
            } else {
                equals_ignore_case(&c.name, wanted)
            }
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
                        .map(|(k, v)| vec![s(k), s(shown_value(k, v))])
                        .collect(),
                    Some(key) => {
                        let value = properties.get(key).map_or_else(
                            || format!("Table {} does not have property: {key}", table.name(rule)),
                            |v| shown_value(key, v),
                        );
                        vec![vec![s(key), s(value)]]
                    }
                };
                (cols::SHOW_TBLPROPERTIES, &[], rows)
            }
            ShowKind::CreateTable { name, serde, .. } => {
                let Some(table) = self.described_table(name, Privilege::Browse, &env).await? else {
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
                namespace,
                pattern,
                partition: None,
                as_json: false,
                ..
            } => {
                let Some((catalog_name, ns)) =
                    self.described_namespace(namespace.as_ref(), &env)?
                else {
                    return Ok(None);
                };
                let Some(built) = self.declared_catalogs().built(&catalog_name) else {
                    return Ok(None);
                };
                let (catalog, caller) = built?;
                if catalog.as_describe().is_none() {
                    return Ok(None);
                }
                let Some(names) = self.declared_tables(&catalog_name, &ns).await else {
                    return Ok(None);
                };
                let mut rows = Vec::new();
                for name in names?.iter().filter(|t| keep(Some(pattern), t)) {
                    let ident = TableIdent {
                        catalog: catalog_name.clone(),
                        namespace: ns.clone(),
                        name: name.clone(),
                    };
                    // A table the principal may not `Select` is left out, quietly, as a view of the
                    // session catalog is.
                    let securable = Securable::Table(ident.clone());
                    if !allowed(
                        &*self.state.policy,
                        &self.state.principal,
                        &securable,
                        Privilege::Select,
                    )
                    .await
                    {
                        continue;
                    }
                    match self
                        .load_checked(&*catalog, caller.clone(), &ident, &env)
                        .await?
                    {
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
