// SPDX-License-Identifier: Apache-2.0
//! DataFrameReader (`spark.read`): the read builder of files, with an optional user schema.

use krishiv_common::secret::SecretValue;

use super::*;

/// Reads files ([`Session::read`]; PySpark's `DataFrameReader`).
#[derive(Debug, Clone)]
#[must_use]
pub struct DataFrameReader {
    pub(super) session: Session,
    format: String,
    pub(super) options: BTreeMap<String, OptionValue>,
    pub(super) schema: Option<krishiv_types::StructType>,
}

impl DataFrameReader {
    pub(crate) fn new(session: Session) -> Self {
        Self {
            session,
            format: "parquet".to_owned(),
            options: BTreeMap::new(),
            schema: None,
        }
    }

    /// The user's schema (PySpark's `DataFrameReader.schema`): the files are
    /// read as its columns, never inferred. As in Spark, the data columns are
    /// its columns in its order, the partition columns found under the paths
    /// come last (one it names takes its type), and every column reads as
    /// nullable, whatever the schema says.
    ///
    /// ```
    /// use krishiv_types::{DataType, StructField, StructType};
    /// # let s = krishiv_session::Session::new()?;
    /// let schema = StructType::new([StructField::new("a", DataType::Integer, true)]);
    /// let df = s.read().schema(schema).format("csv").load(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn schema(mut self, schema: krishiv_types::StructType) -> Self {
        self.schema = Some(schema);
        self
    }

    /// [`Self::schema`] from a DDL string (`"a INT, b STRING"`), as Spark's
    /// `schema(String)` parses it (`StructType.fromDDL`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().schema_ddl("a INT, b STRING")?.format("json").load(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// The parser's errors (`PARSE_SYNTAX_ERROR`, ...) for a string that is
    /// no table schema, and the type errors of its columns.
    pub fn schema_ddl(self, ddl: &str) -> Result<Self, KrishivError> {
        let schema = parse_schema_ddl(ddl, &self.session.parser_options())?;
        Ok(self.schema(schema))
    }

    /// The file format (default `parquet`, as Spark's
    /// `spark.sql.sources.default`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().format("parquet").load(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn format(mut self, format: &str) -> Self {
        self.format = format.to_owned();
        self
    }

    /// A read option; values are typed as secrets where Spark redacts them.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().option("mergeSchema", "false").parquet(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn option(mut self, key: &str, value: &str) -> Self {
        self.options.retain(|k, _| !k.eq_ignore_ascii_case(key));
        self.options
            .insert(key.to_owned(), OptionValue::from_user(key, value));
        self
    }

    /// A read option whose value is the secret `key` of the scope `scope`, as `secret('scope',
    /// 'key')` names it: the plan keeps the names, and a registered connector is opened with the
    /// value. Every use needs `USAGE` on the scope. A file format, `jdbc` and [`Self::table`]
    /// refuse it. A Krishiv extension, not an Apache Spark API.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s
    ///     .read()
    ///     .format("my_connector")
    ///     .option("user", "reader")
    ///     .option_secret("password", "warehouse", "password")
    ///     .load(["orders"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn option_secret(mut self, option: &str, scope: &str, key: &str) -> Self {
        self.options.retain(|k, _| !k.eq_ignore_ascii_case(option));
        self.options
            .insert(option.to_owned(), OptionValue::reference(scope, key));
        self
    }

    /// The refusal of the first secret reference among the options, for a read of `what`, which
    /// follows none.
    fn refused_reference(&self, what: &str) -> Option<KrishivError> {
        let (option, _) = self
            .options
            .iter()
            .find(|(_, v)| matches!(v, OptionValue::Secret(SecretValue::Reference { .. })))?;
        Some(
            KrishivUnsupportedFeature {
                feature: format!("a secret reference in the option `{option}` of {what}"),
            }
            .into(),
        )
    }

    /// Reads `paths` in the format.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().load(["/data/t", "/data/u"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn load<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        // A registered connector (IE-11d) answers to its name. As in Spark its paths are the
        // `path` option (one path) or `paths` (a JSON array), so two reads of different paths
        // are different reads.
        if self.session.state.connectors.get(&self.format).is_ok() {
            let mut options = self.options;
            let paths: Vec<String> = paths.into_iter().map(|p| p.as_ref().to_owned()).collect();
            if !paths.is_empty() {
                let has = |key: &str| options.keys().any(|k| k.eq_ignore_ascii_case(key));
                // A `path` or `paths` option is never overwritten: the argument goes under the
                // other key, and the two together are refused when the connector is opened.
                let key = if has("path") || (!has("paths") && paths.len() > 1) {
                    "paths"
                } else {
                    "path"
                };
                let value = match paths.as_slice() {
                    [one, ..] if key == "path" => one.clone(),
                    many => serde_json::to_string(many).unwrap_or_default(),
                };
                options.insert(key.to_owned(), OptionValue::from_user(key, &value));
            }
            let mut source = ReadSource::connector(self.format.to_lowercase(), options);
            if let Some(schema) = self.schema {
                source = source.with_schema(schema);
            }
            let plan = LogicalPlan::new(PlanNode::Read(source));
            return DataFrame::new(self.session, Arc::new(plan));
        }
        let refused = self.refused_reference(&format!("the format `{}`", self.format));
        let mut plan = read_files(&self.format, typed_paths(paths), self.options);
        if let PlanNode::Read(ReadSource::Files { schema, .. }) = &mut plan.node {
            *schema = self.schema;
        }
        let mut df = DataFrame::new(self.session, Arc::new(plan));
        df.invalid = refused;
        df
    }

    /// Several read options at once (PySpark's `options`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().options([("header", "true"), ("sep", ";")]).csv(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn options<'a>(self, options: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        options
            .into_iter()
            .fold(self, |reader, (key, value)| reader.option(key, value))
    }

    /// Reads CSV files (PySpark's `read.csv`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().csv(["/data/t.csv"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn csv<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        self.format("csv").load(paths)
    }

    /// Reads JSON files (PySpark's `read.json`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().json(["/data/t.json"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn json<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        self.format("json").load(paths)
    }

    /// Reads text files as one string column, `value` (PySpark's `read.text`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().text(["/data/t.txt"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn text<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        self.format("text").load(paths)
    }

    /// The table or view `name` (PySpark's `read.table`), read with this reader's options: a
    /// table that cannot honour one refuses it (`versionAsOf`, `snapshot-id`, `readChangeFeed`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().table("t");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn table(self, name: &str) -> DataFrame {
        let refused = self.refused_reference("a table");
        let mut df = self.session.table_with(name, self.options);
        if refused.is_some() {
            df.invalid = refused;
        }
        // Spark's `assertNoSpecifiedSchema`: a table has its own schema.
        if self.schema.is_some() {
            df.invalid = Some(
                krishiv_common::error::LegacyErrorTemp1189 {
                    operation: "table".to_owned(),
                }
                .into(),
            );
        }
        df
    }

    /// Reads Parquet files (PySpark's `read.parquet`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().parquet(["/data/t"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn parquet<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        self.format("parquet").load(paths)
    }

    /// Reads XML files (PySpark's `read.xml`); set `rowTag` with `option`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read().option("rowTag", "row").xml(["/data/t.xml"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn xml<S: AsRef<str>>(self, paths: impl IntoIterator<Item = S>) -> DataFrame {
        self.format("xml").load(paths)
    }
}

/// A table schema string (`"a INT, b STRING NOT NULL"`) as a struct type,
/// as Spark's `StructType.fromDDL` reads it.
///
/// # Errors
/// The parser's errors and the type errors of the columns.
pub(crate) fn parse_schema_ddl(
    ddl: &str,
    options: &krishiv_sql::ParserOptions,
) -> Result<krishiv_types::StructType, KrishivError> {
    let columns = krishiv_sql::parse_table_schema(ddl, options)?;
    let nanos_types = columns.iter().any(|c| c.data_type.nanos_types);
    let spec = krishiv_sql::ast::DataTypeSpec {
        nanos_types,
        kind: krishiv_sql::ast::DataTypeKind::Struct(Some(columns)),
        collation: None,
        span: krishiv_sql::ast::Span::new(0, ddl.len()),
    };
    match spec.to_data_type()? {
        krishiv_types::DataType::Struct(s) => Ok(s),
        other => Err(krishiv_common::error::InternalError {
            message: format!("a table schema parsed as {}", other.simple_string()),
        }
        .into()),
    }
}
