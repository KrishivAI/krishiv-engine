// SPDX-License-Identifier: Apache-2.0
//! DataFrameWriter (files) and DataFrameWriterV2 (tables): the write builders of a DataFrame.

use super::*;

/// Writes a DataFrame's rows to files ([`DataFrame::write`]; PySpark's
/// `DataFrameWriter`).
#[derive(Debug, Clone)]
#[must_use]
pub struct DataFrameWriter {
    pub(super) df: DataFrame,
    pub(super) format: String,
    pub(super) mode: String,
    pub(super) options: BTreeMap<String, OptionValue>,
    /// The stored options of the table this writer writes (`table_options`).
    pub(super) table_options: BTreeMap<String, OptionValue>,
    pub(super) partition_by: Vec<String>,
    /// `bucketBy`: the bucket count and columns.
    pub(super) bucket_by: Option<(i32, Vec<String>)>,
    /// `sortBy`.
    pub(super) sort_by: Option<Vec<String>>,
    /// The write is into a bucketed table ([`Self::for_table_bucket`]): `bucket_by` and `sort_by` are the table's, and
    /// the files are laid out by them. A plain `save` or `insertInto` of a bucketed writer is still refused, as in Spark.
    pub(super) bucket_table: bool,
    /// `INSERT OVERWRITE DIRECTORY ... USING csv` writes duplicate column names (Spark's command
    /// path has no name check for csv). `df.write.csv` still refuses them here, which differs from
    /// Spark (it writes them too); the check moves onto the csv format when that is fixed.
    pub(crate) skip_duplicate_check: bool,
    /// Set by [`Self::save`]: a schema without columns is refused.
    pub(crate) refuse_empty_schema: bool,
    /// Whether [`Self::format`] was called: a table writer without one uses
    /// `spark.sql.sources.default`.
    pub(super) format_set: bool,
    /// [`WriteTarget::replace_under`](crate::session::WriteTarget).
    pub(crate) replace_under: Option<String>,
    /// [`WriteTarget::overwrite_dynamic`](crate::session::WriteTarget).
    pub(crate) overwrite_dynamic: Option<bool>,
    /// [`WriteTarget::bad_records`](crate::session::WriteTarget).
    pub(crate) bad_records: Option<crate::dead_letters::DeadLetters>,
    /// [`WriteTarget::table`](crate::session::WriteTarget).
    pub(crate) table: Option<String>,
}

impl DataFrameWriter {
    /// Writes into a table bucketed as `bucket` says: each row goes to the file of its bucket.
    pub(crate) fn for_table_bucket(mut self, bucket: &crate::store::BucketMeta) -> Self {
        self.bucket_by = Some((
            i32::try_from(bucket.num_buckets).unwrap_or(i32::MAX),
            bucket.columns.clone(),
        ));
        self.sort_by = Some(bucket.sort_columns.clone());
        self.bucket_table = true;
        self
    }

    /// Marks every option set so far as the stored options of the table written: not asked
    /// about again by the write's access check (they were when they were stored, P3-T067b).
    pub(crate) fn options_are_the_tables(mut self) -> Self {
        self.table_options = self.options.clone();
        self
    }

    /// What to do when the path exists (Spark's save modes, ASCII
    /// case-insensitive): `errorifexists` (also `error`, `default`; the
    /// default) fails with `PATH_ALREADY_EXISTS`, `ignore` writes nothing,
    /// `append` adds files, `overwrite` replaces what is there once the
    /// new files are complete. Another name fails the write with
    /// `INVALID_SAVE_MODE`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().mode("append");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn mode(mut self, mode: &str) -> Self {
        mode.clone_into(&mut self.mode);
        self
    }

    /// The file format (default `spark.sql.sources.default`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().format("parquet");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn format(mut self, format: &str) -> Self {
        format.clone_into(&mut self.format);
        self.format_set = true;
        self
    }

    /// A write option (`compression`, ...); values are typed as secrets
    /// where Spark redacts them.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().option("compression", "zstd");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn option(mut self, key: &str, value: &str) -> Self {
        self.options
            .insert(key.to_owned(), OptionValue::from_user(key, value));
        self
    }

    /// Several write options at once (PySpark's `options(**options)`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().options([("compression", "zstd")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn options(
        mut self,
        options: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
    ) -> Self {
        for (key, value) in options {
            self.options.insert(
                key.as_ref().to_owned(),
                OptionValue::from_user(key.as_ref(), value.as_ref()),
            );
        }
        self
    }

    /// Partition the output by `cols` (PySpark's `partitionBy`); each call
    /// replaces the columns of the one before, so an empty call clears them.
    /// Rows land in `<col>=<value>/` directories (Spark's Hive-style
    /// layout), ordered by the partition columns, holding only the other
    /// columns.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().partition_by(["a"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn partition_by(mut self, cols: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.partition_by = cols.into_iter().map(|c| c.as_ref().to_owned()).collect();
        self
    }

    /// Writes the rows to the directory `path` in the format. Dropping
    /// the future before the write commits cancels it and deletes its
    /// files.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let out = dir.path().join("t");
    /// futures::executor::block_on(s.table("t").write().format("parquet").save(out.to_str().unwrap()))?;
    /// assert!(out.join("_SUCCESS").exists());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors; `INVALID_SAVE_MODE` (checked before
    /// partitioning, so a bad mode wins over a partitioned write);
    /// `PATH_ALREADY_EXISTS` (`errorifexists` on an existing path, or an
    /// append to a file); `EMPTY_SCHEMA_NOT_SUPPORTED_FOR_DATASOURCE` (no
    /// columns, or a struct column without fields); the format's option errors; write failures;
    /// `PARTITION_COLUMN_NOT_FOUND_IN_SCHEMA` for a `partition_by` column
    /// the output has not; `ALL_PARTITION_COLUMNS_NOT_ALLOWED` when every
    /// output column is a partition column.
    pub async fn save(mut self, path: &str) -> Result<(), KrishivError> {
        // DP-E2: an app writes to tables, never to a path of its choice.
        self.df
            .session
            .refuse_app(krishiv_sql::StatementClass::Write, "a write to a path")?;
        #[cfg(feature = "streaming")]
        self.df.refuse_batch_write("write").await?;
        self.refuse_empty_schema = true;
        self.save_reporting(path, None).await.map(drop)
    }

    /// [`Self::save`], returning the partition directories (`col=value/...`
    /// below `path`, escaped) that hold the committed files.
    pub(crate) async fn save_reporting(
        self,
        path: &str,
        admitted: Option<crate::query_fold::Admitted>,
    ) -> Result<Vec<String>, KrishivError> {
        self.save_or_check(path, admitted, false).await
    }

    /// Every check [`Self::save_reporting`] makes before it changes anything (the rows resolve,
    /// the format and options, the path and its access check), without writing: a multi-table
    /// `INSERT` checks all its clauses before the first one writes.
    pub(crate) async fn check_save(self, path: &str) -> Result<(), KrishivError> {
        self.save_or_check(path, None, true).await.map(|_| ())
    }

    async fn save_or_check(
        self,
        path: &str,
        admitted: Option<crate::query_fold::Admitted>,
        dry: bool,
    ) -> Result<Vec<String>, KrishivError> {
        let bucket = if self.bucket_table {
            self.bucket_by
                .as_ref()
                .map(|(n, columns)| crate::session::BucketTarget {
                    buckets: u32::try_from(*n).unwrap_or(0),
                    columns: columns.clone(),
                    sort_by: self.sort_by.clone().unwrap_or_default(),
                })
        } else {
            self.assert_not_bucketed("save")?;
            None
        };
        #[cfg(feature = "delta")]
        if !dry && crate::delta::handles(&self.format) {
            self.assert_not_bucketed("save")?;
            let df = self.df;
            let session = df.session.clone();
            let (mode, options, partition_by) = (self.mode, self.options, self.partition_by);
            let path = path.to_owned();
            drop(admitted);
            return session
                .on_executor(async move {
                    df.session
                        .save_delta(&df, &path, &mode, &options, &partition_by)
                        .await
                })
                .await
                .map(|()| Vec::new());
        }
        if !dry
            && self
                .df
                .session
                .state
                .runtime
                .table_formats
                .has(&self.format)
        {
            self.assert_not_bucketed("save")?;
            let df = self.df;
            let session = df.session.clone();
            let (format, mode, options) = (self.format, self.mode, self.options);
            let path = path.to_owned();
            drop(admitted);
            return session
                .on_executor(async move {
                    df.session
                        .save_format(&df, &format, &path, &mode, &options)
                        .await
                })
                .await
                .map(|()| Vec::new());
        }
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(&self.format) {
            self.assert_not_bucketed("save")?;
            // The table is in the options: a path means nothing here, as in Spark.
            let df = self.df;
            let session = df.session.clone();
            let (mode, options, partition_by) = (self.mode, self.options, self.partition_by);
            return session
                .on_executor(async move {
                    df.session
                        .save_jdbc(&df, &mode, &options, &partition_by, admitted, dry)
                        .await
                })
                .await
                .map(|()| Vec::new());
        }
        if !dry
            && self
                .df
                .session
                .is_connector_format(&self.format.to_lowercase())
        {
            self.assert_not_bucketed("save")?;
            // The save mode is checked first, as `save`'s docs order the refusals.
            krishiv_io::SaveMode::parse(&self.mode)?;
            // The SDK's write carries no partitioning (IE-11d): refuse it rather than drop it.
            if !self.partition_by.is_empty() {
                return Err(krishiv_common::error::KrishivUnsupportedFeature {
                    feature: "partitionBy on a write into a connector".to_owned(),
                }
                .into());
            }
            let df = self.df;
            let session = df.session.clone();
            let (format, mode, options) = (self.format.to_lowercase(), self.mode, self.options);
            let mode = krishiv_io::SaveMode::parse(&mode)?;
            let paths: Vec<String> = [path]
                .into_iter()
                .filter(|p| !p.is_empty())
                .map(str::to_owned)
                .collect();
            drop(admitted);
            return session
                .on_executor(async move {
                    df.session
                        .write_connector(&df, &format, mode, &options, paths)
                        .await
                })
                .await
                .map(|()| Vec::new());
        }
        let target = WriteTarget {
            bucket,
            format: self.format,
            mode: self.mode,
            path: OptionValue::from_user("path", path),
            options: self.options,
            table_options: self.table_options,
            partition_by: self.partition_by,
            skip_duplicate_check: self.skip_duplicate_check,
            refuse_empty_schema: self.refuse_empty_schema,
            replace_under: self.replace_under,
            overwrite_dynamic: self.overwrite_dynamic,
            bad_records: self.bad_records,
            table: self.table,
        };
        let df = match &target.bucket {
            Some(b) => b
                .with_bucket_id(&self.df)
                .await?
                .with_write_row_of(&self.df),
            None => self.df,
        };
        let session = df.session.clone();
        session
            .on_executor(async move {
                let mut admitted = admitted;
                let written = async {
                    let a = df.action_analysis().await?;
                    crate::access::refuse_guarded_write(&df.session, &a.analyzed)?;
                    geo_gate::check(&a.analyzed.output, &target.format)?;
                    // A write reads the cache like any other action.
                    let (physical, fill) = df.physical_cached(&a, false).await?;
                    let _lease = fill.into_lease();
                    // `coalesce(1)` / `repartition(1)`: one task writes, so one file.
                    let physical = if a.analyzed.single_partition {
                        physical.map(krishiv_exec::planner::PhysicalPlan::gathered)
                    } else {
                        physical
                    };
                    let types: Vec<_> = a
                        .analyzed
                        .output
                        .iter()
                        .map(|c| c.data_type.clone())
                        .collect();
                    df.session
                        .write_files(physical, &a.env, target, &types, &mut admitted, dry)
                        .await
                }
                .await;
                // An admission the write did not take (it ended before its query ran) is settled
                // with that outcome; dropped with the future, it closes its row `cancelled`.
                if let Some(unrun) = admitted.take() {
                    match &written {
                        Ok(_) => unrun.finish_ok(),
                        Err(error) => unrun.fail(error),
                    }
                }
                written
            })
            .await
    }

    /// Buckets the output by `cols` into `buckets` buckets (PySpark's
    /// `bucketBy`). Only `saveAsTable` takes a bucketed layout, as in Spark:
    /// `save` and `insertInto` fail as in Spark. An append must name the
    /// table's own bucketing, or none for a table without one.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().bucket_by(4, ["a"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn bucket_by(
        mut self,
        buckets: i32,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Self {
        self.bucket_by = Some((
            buckets,
            cols.into_iter().map(|c| c.as_ref().to_owned()).collect(),
        ));
        self
    }

    /// Sorts each bucket by `cols` (PySpark's `sortBy`); needs `bucket_by`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write().bucket_by(4, ["a"]).sort_by(["b"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn sort_by(mut self, cols: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.sort_by = Some(cols.into_iter().map(|c| c.as_ref().to_owned()).collect());
        self
    }

    /// Spark's `isBucketed` and `assertNotBucketed(operation)`: `sortBy`
    /// without `bucketBy` is `SORT_BY_WITHOUT_BUCKETING`; a bucketed write
    /// through `operation` is refused.
    pub(super) fn assert_not_bucketed(&self, operation: &str) -> Result<(), KrishivError> {
        match (&self.bucket_by, &self.sort_by) {
            (None, None) => Ok(()),
            (None, Some(_)) => Err(krishiv_common::error::SortByWithoutBucketing {}.into()),
            (Some(_), None) => Err(krishiv_common::error::LegacyErrorTemp1312 {
                operation: operation.to_owned(),
            }
            .into()),
            (Some(_), Some(_)) => Err(krishiv_common::error::LegacyErrorTemp1313 {
                operation: operation.to_owned(),
            }
            .into()),
        }
    }

    /// The table request of `saveAsTable` and `insertInto`.
    pub(super) fn table_spec(
        &self,
        table: &str,
    ) -> Result<crate::table_commands::V2WriteSpec, KrishivError> {
        let bucket = match &self.bucket_by {
            Some((n, columns)) => {
                let max = self
                    .df
                    .session
                    .query_env()
                    .config
                    .get(&krishiv_common::config::BUCKETING_MAX_BUCKETS)
                    .and_then(krishiv_common::config::ConfigValue::as_int)
                    .unwrap_or(100_000);
                if *n <= 0 || i64::from(*n) > max {
                    return Err(krishiv_common::error::InvalidBucketCount {
                        bucketing_max_buckets: max.to_string(),
                        num_buckets: n.to_string(),
                    }
                    .into());
                }
                // `bucketBy` takes at least one column; checked before any overwrite drops a table.
                if columns.is_empty() {
                    return Err(KrishivUnsupportedFeature {
                        feature: "bucketBy with no bucket columns".to_owned(),
                    }
                    .into());
                }
                Some(crate::table_commands::bucket_spec(
                    u64::from(n.unsigned_abs()),
                    columns,
                    self.sort_by.as_deref().unwrap_or(&[]),
                ))
            }
            None => None,
        };
        Ok(crate::table_commands::V2WriteSpec {
            bucket,
            condition: None,
            table: table.to_owned(),
            provider: self.format_set.then(|| self.format.clone()),
            options: self.options.clone(),
            properties: BTreeMap::new(),
            partitioned_by: self.partition_by.clone(),
            cluster_by: Vec::new(),
        })
    }

    /// Saves the rows as the table `table` (PySpark's `saveAsTable`). The
    /// mode is Spark's: `errorifexists` (the default) fails with
    /// `TABLE_OR_VIEW_ALREADY_EXISTS` when the table exists, `ignore` leaves
    /// it, `append` adds the rows by column name, and `overwrite` drops an
    /// existing table and creates it again as Spark does (a query that reads
    /// the table it replaces fails with `UNSUPPORTED_OVERWRITE.TABLE`, and
    /// whatever can refuse the new table is checked before the old one is
    /// dropped). The format is [`Self::format`] (default `parquet`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// futures::executor::block_on(s.table("t").write().save_as_table("u"))?;
    /// assert_eq!(futures::executor::block_on(s.table("u").count())?, 0);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_SAVE_MODE`; `SORT_BY_WITHOUT_BUCKETING`;
    /// `_LEGACY_ERROR_TEMP_1158` to `_LEGACY_ERROR_TEMP_1164` for an append
    /// that does not match the table (view, format, schema, partitioning,
    /// bucketing);
    /// `UNSUPPORTED_OVERWRITE.TABLE`;
    /// `TABLE_OR_VIEW_ALREADY_EXISTS`; analysis and write errors.
    pub async fn save_as_table(self, table: &str) -> Result<(), KrishivError> {
        // In every mode, an append to a table that exists included: `insert_into` is the call for it.
        self.df
            .session
            .refuse_app(krishiv_sql::StatementClass::Write, "saveAsTable")?;
        #[cfg(feature = "streaming")]
        self.df.refuse_batch_write("write").await?;
        let mode = krishiv_io::SaveMode::parse(&self.mode)?;
        if let (None, Some(_)) = (&self.bucket_by, &self.sort_by) {
            return Err(krishiv_common::error::SortByWithoutBucketing {}.into());
        }
        let spec = self.table_spec(table)?;
        let df = self.df;
        let session = df.session.clone();
        session
            .on_executor(async move {
                let s = &df.session;
                let env = s.query_env();
                // A declared catalog's table is never created here, so it gets no owner: and
                // the ownership step would ask the catalog before the access check does.
                if s.writer_declared_parts(&spec.table, &env)?.is_some() {
                    return Box::pin(s.exec_save_as_table(&df, spec, mode)).await;
                }
                match s.created_table(&spec.table, &env) {
                    // A table it creates gets its creator as owner (review m5).
                    Some(change) => {
                        Box::pin(s.with_owner_change(
                            change,
                            &env,
                            Box::pin(s.exec_save_as_table(&df, spec, mode)),
                        ))
                        .await
                    }
                    None => Box::pin(s.exec_save_as_table(&df, spec, mode)).await,
                }
            })
            .await
    }

    /// Inserts the rows into the existing table `table` by position
    /// (PySpark's `insertInto`). `errorifexists`, `ignore` and `append` all
    /// append, as in Spark; `overwrite` is `INSERT OVERWRITE` by position.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// futures::executor::block_on(s.table("t").write().save_as_table("u"))?;
    /// futures::executor::block_on(s.table("t").write().insert_into("u"))?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `INVALID_SAVE_MODE`; the bucketing errors of `save`;
    /// `PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO` after `partition_by`;
    /// `TABLE_OR_VIEW_NOT_FOUND`; the arity and write errors of `INSERT INTO`.
    pub async fn insert_into(self, table: &str) -> Result<(), KrishivError> {
        self.df.session.refuse_app_schema_options(&self.options)?;
        #[cfg(feature = "streaming")]
        self.df.refuse_batch_write("write").await?;
        let mode = krishiv_io::SaveMode::parse(&self.mode)?;
        self.assert_not_bucketed("insertInto")?;
        if !self.partition_by.is_empty() {
            return Err(krishiv_common::error::PartitionByNotAllowedWithInsertInto {
                table_name: table.to_owned(),
            }
            .into());
        }
        let (df, options) = (self.df, self.options);
        let table = table.to_owned();
        let session = df.session.clone();
        session
            .on_executor(async move {
                // Boxed: the insert's future holds a whole analysis.
                Box::pin(df.session.exec_insert_into(&df, &table, mode, &options)).await
            })
            .await
    }

    /// Writes the rows as text files under `path` (PySpark's `write.text`):
    /// one string column.
    ///
    /// # Errors
    /// As [`Self::save`].
    pub async fn text(self, path: &str) -> Result<(), KrishivError> {
        self.format("text").save(path).await
    }

    /// Writes the rows as Parquet files under `path` (PySpark's
    /// `write.parquet`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let out = dir.path().join("t");
    /// futures::executor::block_on(s.table("t").write().parquet(out.to_str().unwrap()))?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::save`].
    pub async fn parquet(self, path: &str) -> Result<(), KrishivError> {
        self.format("parquet").save(path).await
    }

    /// Writes the rows as CSV files under `path` (PySpark's `write.csv`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let out = dir.path().join("t");
    /// futures::executor::block_on(s.table("t").write().csv(out.to_str().unwrap()))?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::save`].
    pub async fn csv(self, path: &str) -> Result<(), KrishivError> {
        self.format("csv").save(path).await
    }

    /// Writes the rows as JSON files under `path` (PySpark's `write.json`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let out = dir.path().join("t");
    /// futures::executor::block_on(s.table("t").write().json(out.to_str().unwrap()))?;
    /// assert!(out.is_dir());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::save`].
    pub async fn json(self, path: &str) -> Result<(), KrishivError> {
        self.format("json").save(path).await
    }

    /// Writes the rows as XML files under `path` (PySpark's `write.xml`;
    /// options `rowTag`, `rootTag`, `declaration`, `nullValue`, ...).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let dir = tempfile::tempdir().unwrap();
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let out = dir.path().join("t");
    /// futures::executor::block_on(s.table("t").write().option("rowTag", "row").xml(out.to_str().unwrap()))?;
    /// assert!(out.is_dir());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::save`].
    pub async fn xml(self, path: &str) -> Result<(), KrishivError> {
        self.format("xml").save(path).await
    }

    /// Writes the rows into `table` of the `PostgreSQL` server at `url` (PySpark's `write.jdbc`).
    /// `properties` are options and connection properties such as `user` and `password`; `url` and
    /// `table` win over a `url` or `dbtable` among them.
    ///
    /// Every partition is one transaction of its own, so a write that fails can leave the rows of some
    /// partitions in the table.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// // Only `jdbc:postgresql:` addresses are written to.
    /// let written = s.table("t").write().jdbc("jdbc:other://host/db", "t", [("user", "me")]);
    /// assert!(futures::executor::block_on(written).is_err());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A refused option, address, column type or right, before anything is written; the server's own
    /// refusals; as [`Self::save`].
    #[cfg(feature = "jdbc")]
    pub async fn jdbc(
        self,
        url: &str,
        table: &str,
        properties: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
    ) -> Result<(), KrishivError> {
        // The table is in the options; the path is not read.
        self.format(crate::jdbc_write::JDBC)
            .options(properties)
            .option("url", url)
            .option("dbtable", table)
            .save("")
            .await
    }
}

/// Writes a DataFrame's rows to a table ([`DataFrame::write_to_table`];
/// PySpark's `DataFrameWriterV2`, as `df.writeTo` returns it).
///
/// The builder only collects the request; `create`, `replace` and
/// `create_or_replace` run it through the same write and metadata path as
/// `CREATE TABLE ... AS SELECT` (`Session::exec_write_v2`),
/// so `writeTo("t").create()` and `CREATE TABLE t AS SELECT ...` run one
/// code path. The table's schema is the DataFrame's; a failed write leaves
/// no table and no files behind. `append` is `INSERT INTO .. BY NAME`;
/// `replace` and `create_or_replace` need `using("delta")` and replace a
/// Delta table in place; `overwrite_partitions` writes a declared catalog's
/// table. `overwrite(condition)` is supported for some tables and conditions
/// (see [`DataFrameWriterV2::overwrite`]). Where it is not, and for
/// `overwrite_partitions` of any other table, the write fails
/// with `KRISHIV_UNSUPPORTED_FEATURE` naming `INSERT OVERWRITE`; `cluster_by`
/// fails the same way at the write, except for `append`, which ignores it.
#[derive(Debug, Clone)]
#[must_use]
pub struct DataFrameWriterV2 {
    pub(super) df: DataFrame,
    pub(super) table: String,
    pub(super) provider: Option<String>,
    pub(super) options: BTreeMap<String, OptionValue>,
    pub(super) properties: BTreeMap<String, String>,
    pub(super) partitioned_by: Vec<String>,
    pub(super) cluster_by: Vec<String>,
}

impl DataFrameWriterV2 {
    /// The file format (`using`): `parquet`, `csv`, `json` or `text`;
    /// without it the provider is `spark.sql.sources.default`. Anything
    /// else fails the write with `DATA_SOURCE_NOT_FOUND`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").using("parquet");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn using(mut self, provider: &str) -> Self {
        self.provider = Some(provider.to_owned());
        self
    }

    /// A table option (also a read option of the table); values are typed
    /// as secrets where Spark redacts them.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").option("header", "true");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn option(mut self, key: &str, value: &str) -> Self {
        self.options
            .insert(key.to_owned(), OptionValue::from_user(key, value));
        self
    }

    /// Several table options at once.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").options([("header", "true")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn options(
        mut self,
        options: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
    ) -> Self {
        for (key, value) in options {
            self.options.insert(
                key.as_ref().to_owned(),
                OptionValue::from_user(key.as_ref(), value.as_ref()),
            );
        }
        self
    }

    /// A `TBLPROPERTY` of the table.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").table_property("k", "v");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn table_property(mut self, key: &str, value: &str) -> Self {
        self.properties.insert(key.to_owned(), value.to_owned());
        self
    }

    /// Partition the table by `cols` (each call replaces the columns of
    /// the one before, so an empty call clears them). `create` makes a
    /// partitioned table, as `CREATE TABLE ... PARTITIONED BY ... AS SELECT` does (a
    /// column the output lacks, or every column, is refused before anything is written).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").partitioned_by(["a"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn partitioned_by(mut self, cols: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.partitioned_by = cols.into_iter().map(|c| c.as_ref().to_owned()).collect();
        self
    }

    /// Cluster the table by `cols` (each call replaces the columns of the
    /// one before). A write that creates a table fails with it: on Delta
    /// with `DELTA_OPERATION_NOT_ALLOWED`, as delta-spark's does (create the
    /// table with SQL's `CLUSTER BY` instead), on another provider with
    /// `KRISHIV_UNSUPPORTED_FEATURE`. Together with `partitioned_by` every
    /// write fails, with
    /// `SPECIFY_CLUSTER_BY_WITH_PARTITIONED_BY_IS_NOT_ALLOWED`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let w = s.table("t").write_to_table("u").cluster_by(["a"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn cluster_by(mut self, cols: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.cluster_by = cols.into_iter().map(|c| c.as_ref().to_owned()).collect();
        self
    }

    /// The request as the command path runs it.
    pub(super) fn spec(&self) -> crate::table_commands::V2WriteSpec {
        crate::table_commands::V2WriteSpec {
            table: self.table.clone(),
            provider: self.provider.clone(),
            options: self.options.clone(),
            properties: self.properties.clone(),
            partitioned_by: self.partitioned_by.clone(),
            cluster_by: self.cluster_by.clone(),
            bucket: None,
            condition: None,
        }
    }

    /// Runs the request with `mode` on the session's executor.
    async fn run(self, mode: crate::table_commands::V2Mode) -> Result<(), KrishivError> {
        let spec = self.spec();
        self.run_checked(spec, mode).await
    }

    /// [`Self::run_spec`] after the refusals every mode has: what an app session may not do,
    /// and a streaming DataFrame.
    async fn run_checked(
        self,
        spec: crate::table_commands::V2WriteSpec,
        mode: crate::table_commands::V2Mode,
    ) -> Result<(), KrishivError> {
        use crate::table_commands::V2Mode;
        let refused = match mode {
            V2Mode::Create => Some("writeTo(...).create"),
            V2Mode::Replace => Some("writeTo(...).replace"),
            V2Mode::CreateOrReplace => Some("writeTo(...).createOrReplace"),
            V2Mode::Append | V2Mode::OverwritePartitions | V2Mode::Overwrite => None,
        };
        match refused {
            Some(what) => self
                .df
                .session
                .refuse_app(krishiv_sql::StatementClass::Ddl, what)?,
            None => self.df.session.refuse_app_schema_options(&self.options)?,
        }
        #[cfg(feature = "streaming")]
        self.df.refuse_batch_write("writeTo").await?;
        self.run_spec(spec, mode).await
    }

    async fn run_spec(
        self,
        spec: crate::table_commands::V2WriteSpec,
        mode: crate::table_commands::V2Mode,
    ) -> Result<(), KrishivError> {
        let df = self.df;
        let session = df.session.clone();
        session
            .on_executor(async move {
                let s = &df.session;
                let env = s.query_env();
                let creates = matches!(
                    mode,
                    crate::table_commands::V2Mode::Create
                        | crate::table_commands::V2Mode::CreateOrReplace
                );
                match s.created_table(&spec.table, &env).filter(|_| creates) {
                    // A table it creates gets its creator as owner (review m5).
                    Some(change) => {
                        Box::pin(s.with_owner_change(
                            change,
                            &env,
                            Box::pin(s.exec_write_v2(&df, spec, mode, &mut None)),
                        ))
                        .await
                    }
                    None => Box::pin(s.exec_write_v2(&df, spec, mode, &mut None)).await,
                }
            })
            .await
    }

    /// Creates the table; an existing table fails with
    /// `TABLE_OR_VIEW_ALREADY_EXISTS`. Dropping the future before the write
    /// commits cancels it and deletes its files.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// futures::executor::block_on(s.table("t").write_to_table("u").create())?;
    /// assert_eq!(futures::executor::block_on(s.table("u").count())?, 0);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis and planning errors; `TABLE_OR_VIEW_ALREADY_EXISTS`;
    /// `SCHEMA_NOT_FOUND`; `DATA_SOURCE_NOT_FOUND`; write failures;
    /// what [`Self::cluster_by`] names when clustering was requested.
    pub async fn create(self) -> Result<(), KrishivError> {
        self.run(crate::table_commands::V2Mode::Create).await
    }

    /// Replaces a Delta table in place, as `REPLACE TABLE ... USING delta AS
    /// SELECT` does. Other providers' tables cannot be replaced:
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let e = futures::executor::block_on(s.table("t").write_to_table("u").replace());
    /// assert!(e.is_err());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` without `using("delta")`;
    /// `TABLE_OR_VIEW_NOT_FOUND`; `DELTA_NOT_A_DELTA_TABLE` over another
    /// provider's table; `DELTA_CANNOT_WRITE_INTO_VIEW`; analysis,
    /// planning and write errors.
    pub async fn replace(self) -> Result<(), KrishivError> {
        self.run(crate::table_commands::V2Mode::Replace).await
    }

    /// Creates the Delta table, or replaces it as [`Self::replace`] does.
    ///
    /// # Errors
    /// Those of [`Self::replace`], but a missing table is created.
    pub async fn create_or_replace(self) -> Result<(), KrishivError> {
        self.run(crate::table_commands::V2Mode::CreateOrReplace)
            .await
    }

    /// Appends the rows to the existing table (`INSERT INTO .. BY NAME`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// futures::executor::block_on(s.table("t").write_to_table("u").create())?;
    /// futures::executor::block_on(s.table("t").write_to_table("u").append())?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; the store-assignment errors of `INSERT`.
    pub async fn append(self) -> Result<(), KrishivError> {
        self.run(crate::table_commands::V2Mode::Append).await
    }

    /// Replaces the rows `condition` (SQL text over the table's columns)
    /// selects by the rows of this DataFrame, by column name; `true` replaces
    /// them all. The new rows need not match the condition. Only a declared
    /// catalog's table that overwrites by filter (Iceberg) takes it.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND`; the errors of the condition and the
    /// store-assignment errors of `INSERT`;
    /// `KRISHIV_ICEBERG_OVERWRITE_PARTIAL_FILE` when the condition selects a
    /// part of a data file; `KRISHIV_UNSUPPORTED_FEATURE` for any other table
    /// and for a condition the table cannot evaluate exactly.
    pub async fn overwrite(self, condition: &str) -> Result<(), KrishivError> {
        let mut spec = self.spec();
        spec.condition = Some(condition.to_owned());
        self.run_checked(spec, crate::table_commands::V2Mode::Overwrite)
            .await
    }

    /// Replaces the partitions of the table that the rows reach, by column
    /// name, whatever `spark.sql.sources.partitionOverwriteMode` says; a
    /// table without partitions is replaced whole. A Delta table and a
    /// declared catalog's table that tells its partitioning (Iceberg) take it.
    ///
    /// # Errors
    /// `TABLE_OR_VIEW_NOT_FOUND` for a missing table; `_LEGACY_ERROR_TEMP_1012`
    /// for any other table of the session's catalog; else the errors of an insert.
    pub async fn overwrite_partitions(self) -> Result<(), KrishivError> {
        self.run(crate::table_commands::V2Mode::OverwritePartitions)
            .await
    }
}
