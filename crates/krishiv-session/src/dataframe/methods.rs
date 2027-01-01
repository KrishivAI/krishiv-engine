// SPDX-License-Identifier: Apache-2.0
//! PySpark's DataFrame and `GroupedData` conveniences (IE-4b): renames, drops, `na` operations
//! and the small actions. Each builds a plan node the SQL and Connect paths already use. A child
//! of `dataframe` so that it reads the frame's private fields and keeps `dataframe.rs` from growing.

use std::sync::Arc;

use arrow_array::RecordBatch;
use krishiv_common::error::{KrishivError, LegacyErrorTemp1323, UnresolvedColumnWithSuggestion};
use krishiv_common::names::parse_attribute_name;
use krishiv_plan::event_time::watermark_delay_ms;
use krishiv_plan::{ColumnNamesOp, ColumnRef, Expr, ExprNode, Literal, PlanNode};

use super::{DataFrame, GroupedData};
use crate::Session;
use crate::column::Column;

fn names(cols: impl IntoIterator<Item = impl AsRef<str>>) -> Vec<String> {
    cols.into_iter().map(|c| c.as_ref().to_owned()).collect()
}

impl DataFrame {
    /// The metadata column `name` of this DataFrame (PySpark's `metadataColumn`), such as the
    /// `_metadata` struct of a file source: never a data column, and found after a `select` that
    /// left it out. Unlike in Spark, a file with a data column `_metadata` has no metadata column.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t");
    /// let paths = df.select([df.metadata_column("_metadata").get_field("file_path")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn metadata_column(&self, name: &str) -> Column {
        Column::metadata(name, self.id())
    }

    fn column_names_op(&self, op: ColumnNamesOp) -> Self {
        self.derive(PlanNode::ColumnNames {
            input: Arc::clone(&self.plan),
            op,
        })
    }

    /// Without the columns named `cols`; a name that matches no column is ignored
    /// (PySpark's `drop` with names).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").drop(["a", "b"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn drop(&self, cols: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.column_names_op(ColumnNamesOp::Drop {
            names: names(cols),
            columns: Vec::new(),
        })
    }

    /// One row per distinct value of the columns `subset`, the other columns from the first
    /// row of each group; an empty `subset` compares whole rows (PySpark's `dropDuplicates`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").drop_duplicates(["id"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn drop_duplicates(&self, subset: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        let subset = names(subset);
        if subset.is_empty() {
            return self.distinct();
        }
        self.column_names_op(ColumnNamesOp::Deduplicate { subset })
    }

    /// [`DataFrame::drop_duplicates`] of a streaming frame, where a key is forgotten once the watermark passes the
    /// event time of its first row by the watermark's delay (PySpark's `dropDuplicatesWithinWatermark`). An empty
    /// `subset` compares whole rows. The frame needs [`DataFrame::with_watermark`]; a batch frame is refused.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_watermark("ts", "10 minutes")?.drop_duplicates_within_watermark(["id"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn drop_duplicates_within_watermark(
        &self,
        subset: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Self {
        let subset = names(subset);
        let subset = (!subset.is_empty()).then_some(subset);
        self.column_names_op(ColumnNamesOp::DeduplicateWithinWatermark { subset })
    }

    /// PySpark's `dropDuplicates([])` of a streaming frame, with `within_watermark` its
    /// `dropDuplicatesWithinWatermark([])`: no column is compared, which is not the whole row that an empty `subset`
    /// is to [`DataFrame::drop_duplicates`]. As in Spark the query starts, and ends with `STREAM_FAILED` in its first
    /// batch with rows. For the Python binding.
    #[doc(hidden)]
    #[must_use]
    pub fn drop_duplicates_by_nothing(&self, within_watermark: bool) -> Self {
        let none = Vec::new();
        self.column_names_op(if within_watermark {
            ColumnNamesOp::DeduplicateWithinWatermark { subset: Some(none) }
        } else {
            ColumnNamesOp::Deduplicate { subset: none }
        })
    }

    /// Marks `event_time` as the event-time column of a streaming frame, with a watermark that trails the greatest
    /// value seen by `delay`, an interval such as `10 minutes` (PySpark's `withWatermark`). It decides which rows
    /// are late and when state is dropped; the rows stay the same. A batch frame ignores it.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_watermark("ts", "10 minutes")?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `CANNOT_PARSE_INTERVAL` when `delay` is no interval, `KRISHIV_WATERMARK_DELAY_NEGATIVE` when it is below zero,
    /// `INVALID_ATTRIBUTE_NAME_SYNTAX` when `event_time` is no column name. The first action or the start of the
    /// query reports a column that is missing, nested or no event time.
    pub fn with_watermark(&self, event_time: &str, delay: &str) -> Result<Self, KrishivError> {
        let delay_ms = watermark_delay_ms(delay)?;
        Ok(self.derive(PlanNode::EventTimeWatermark {
            input: Arc::clone(&self.plan),
            column: Arc::new(Expr::new(ExprNode::Column(ColumnRef {
                name: parse_attribute_name(event_time)?,
                plan_id: None,
                by_identifier: false,
                metadata: false,
            }))),
            delay_ms,
        }))
    }

    /// The rows with at least `min_non_nulls` values that are neither NULL nor NaN among the
    /// columns `subset` (all columns when it is empty); `None` asks every one of them to hold a
    /// value (PySpark's `dropna`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").dropna(["a", "b"], None);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn dropna(
        &self,
        subset: impl IntoIterator<Item = impl AsRef<str>>,
        min_non_nulls: Option<u32>,
    ) -> Self {
        self.column_names_op(ColumnNamesOp::DropNa {
            subset: names(subset),
            min_non_nulls,
        })
    }

    /// NULL and NaN replaced by the literal `value` in the columns `subset` whose type it
    /// matches (all such columns when `subset` is empty), as PySpark's `fillna`.
    ///
    /// ```
    /// # use krishiv_session::functions::lit;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").fillna(lit(0), ["a"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn fillna(&self, value: Column, subset: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.column_names_op(ColumnNamesOp::FillNa {
            cols: names(subset),
            values: vec![Arc::new(value.expr)],
        })
    }

    /// Each `(old, new)` pair of literals replaced in the columns `subset` (all columns of the
    /// values' type when it is empty), as PySpark's `replace`.
    ///
    /// ```
    /// # use krishiv_session::functions::lit;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").replace([(lit("a"), lit("z"))], ["name"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn replace(
        &self,
        pairs: impl IntoIterator<Item = (Column, Column)>,
        subset: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Self {
        let pairs = pairs
            .into_iter()
            .flat_map(|(old, new)| [Arc::new(old.expr), Arc::new(new.expr)])
            .collect();
        self.column_names_op(ColumnNamesOp::Replace {
            cols: names(subset),
            pairs,
        })
    }

    /// The column `existing` under the name `new`; nothing changes when no column matches
    /// (PySpark's `withColumnRenamed`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_column_renamed("a", "b");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn with_column_renamed(&self, existing: &str, new: &str) -> Self {
        self.with_columns_renamed([(existing, new)])
    }

    /// Each `(existing, new)` pair renamed in turn (PySpark's `withColumnsRenamed`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_columns_renamed([("a", "x"), ("b", "y")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn with_columns_renamed<'a>(
        &self,
        renames: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        self.column_names_op(ColumnNamesOp::Rename(
            renames
                .into_iter()
                .map(|(from, to)| (from.to_owned(), to.to_owned()))
                .collect(),
        ))
    }

    /// Every `(name, value)` added or replaced at once: each value reads this frame's columns,
    /// never another value of the same call (PySpark's `withColumns`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").with_columns([("b", col("a") + 1), ("c", col("a") + 2)]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn with_columns<'a>(&self, columns: impl IntoIterator<Item = (&'a str, Column)>) -> Self {
        self.derive(PlanNode::WithColumns {
            input: Arc::clone(&self.plan),
            columns: columns
                .into_iter()
                .map(|(name, value)| (name.to_owned(), Arc::new(value.expr)))
                .collect(),
        })
    }

    /// The same as [`Self::union`] (PySpark's `unionAll`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("l").union_all(&s.table("r"));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn union_all(&self, other: &Self) -> Self {
        self.union(other)
    }

    /// The same as [`Self::unpivot`] (PySpark's `melt`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").melt([col("id")], [("a".to_owned(), col("a"))], "k", "v");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    #[must_use]
    pub fn melt(
        &self,
        ids: impl IntoIterator<Item = Column>,
        values: impl IntoIterator<Item = (String, Column)>,
        variable: &str,
        value: &str,
    ) -> Self {
        self.unpivot(ids, values, variable, value)
    }

    /// `f` applied to this frame, for chaining (PySpark's `transform`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").transform(|df| df.limit(3));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn transform(&self, f: impl FnOnce(&Self) -> Self) -> Self {
        f(self)
    }

    /// The schema as the tree PySpark's `printSchema` prints (`StructType.treeString`).
    /// Analyzes the frame.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 'x' AS a"))?;
    /// let tree = futures::executor::block_on(df.schema_tree_string())?;
    /// assert_eq!(tree, "root\n |-- a: string (nullable = false)\n");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::schema`], and if a column's type has no Spark form.
    pub async fn schema_tree_string(&self) -> Result<String, KrishivError> {
        let schema = self.schema().await?;
        let types = schema
            .fields()
            .iter()
            .map(|f| krishiv_types::DataType::from_arrow_field(f))
            .collect::<Result<Vec<_>, _>>()?;
        let fields: Vec<_> = schema
            .fields()
            .iter()
            .zip(&types)
            .map(|(f, t)| (f.name().as_str(), t, f.is_nullable()))
            .collect();
        Ok(crate::introspection::tree_string(&fields))
    }

    /// Prints [`Self::schema_tree_string`] and a blank line to standard output, as PySpark's
    /// `printSchema`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a"))?;
    /// futures::executor::block_on(df.print_schema())?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::schema_tree_string`]. A failed write to standard output is not reported.
    pub async fn print_schema(&self) -> Result<(), KrishivError> {
        use std::io::Write as _;
        let tree = self.schema_tree_string().await?;
        // A closed standard output (`| head`) is not an error of the frame.
        drop(writeln!(std::io::stdout(), "{tree}"));
        Ok(())
    }

    /// The session this frame belongs to (PySpark's `sparkSession`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let same = s.table("t").spark_session().clone();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn spark_session(&self) -> &Session {
        &self.session
    }

    /// The output column names (PySpark's `columns`). Analyzes the frame.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a, 2 AS b"))?;
    /// assert_eq!(futures::executor::block_on(df.columns())?, ["a", "b"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::schema`].
    pub async fn columns(&self) -> Result<Vec<String>, KrishivError> {
        let schema = self.schema().await?;
        Ok(schema.fields().iter().map(|f| f.name().clone()).collect())
    }

    /// Each output column's name and Spark type name, such as `("a", "int")` (PySpark's
    /// `dtypes`). Analyzes the frame.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a"))?;
    /// let types = futures::executor::block_on(df.dtypes())?;
    /// assert_eq!(types, [("a".to_owned(), "int".to_owned())]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::schema`].
    pub async fn dtypes(&self) -> Result<Vec<(String, String)>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analysis = df.analysis().await?;
                let output = analysis.analyzed.output.iter();
                Ok(output
                    .map(|c| (c.name.clone(), c.data_type.simple_string()))
                    .collect())
            })
            .await
    }

    /// The first `n` rows (PySpark's `take`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a"))?;
    /// let rows = futures::executor::block_on(df.take(5))?;
    /// assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn take(&self, n: i32) -> Result<Vec<RecordBatch>, KrishivError> {
        self.limit(n).collect().await
    }

    /// The same as [`Self::take`] (PySpark's `head(n)`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a"))?;
    /// let rows = futures::executor::block_on(df.head(1))?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn head(&self, n: i32) -> Result<Vec<RecordBatch>, KrishivError> {
        self.take(n).await
    }

    /// The first row as a one-row batch, or `None` for an empty result (PySpark's `first`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a WHERE false"))?;
    /// assert!(futures::executor::block_on(df.first())?.is_none());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn first(&self) -> Result<Option<RecordBatch>, KrishivError> {
        Ok(self.take(1).await?.into_iter().find(|b| b.num_rows() > 0))
    }

    /// The last `n` rows (PySpark's `tail`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT * FROM range(5)"))?;
    /// let rows = futures::executor::block_on(df.tail(2))?;
    /// assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn tail(&self, n: i32) -> Result<Vec<RecordBatch>, KrishivError> {
        self.derive(PlanNode::Tail {
            input: Arc::clone(&self.plan),
            limit: Arc::new(Expr::literal(Literal::Integer(n))),
        })
        .collect()
        .await
    }

    /// Whether the result has no rows (PySpark's `isEmpty`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a WHERE false"))?;
    /// assert!(futures::executor::block_on(df.is_empty())?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn is_empty(&self) -> Result<bool, KrishivError> {
        Ok(self.first().await?.is_none())
    }
}

impl GroupedData {
    /// `name` over each of `cols`, or over every numeric column of the input when `cols` is
    /// empty, as Spark's `aggregateNumericColumns`: a named column that is not numeric, or is missing, is refused.
    async fn aggregate_each(
        &self,
        name: &str,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        let schema = self.df.schema().await?;
        let numeric = |field: &arrow_schema::Field| field.data_type().is_numeric();
        let mut names: Vec<String> = cols.into_iter().map(|c| c.as_ref().to_owned()).collect();
        if names.is_empty() {
            names = schema
                .fields()
                .iter()
                .filter(|f| numeric(f))
                .map(|f| f.name().clone())
                .collect();
        }
        for n in &names {
            let field = schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(n));
            match field {
                Some(field) if !numeric(field) => {
                    return Err(LegacyErrorTemp1323 {
                        col_name: n.clone(),
                    }
                    .into());
                }
                Some(_) => {}
                None => {
                    // Spark resolves each name in order, so a missing one is refused here.
                    let columns: Vec<String> =
                        schema.fields().iter().map(|f| f.name().clone()).collect();
                    let proposal = krishiv_plan::analyzer::suggest_columns(n, &columns);
                    return Err(UnresolvedColumnWithSuggestion {
                        object_name: format!("`{n}`"),
                        proposal,
                    }
                    .into());
                }
            }
        }
        Ok(self.agg(
            names
                .iter()
                .map(|c| Column::function(name, vec![Column::from(c.as_str())], false)),
        ))
    }

    /// The number of rows of each group, in a column named `count` (PySpark's
    /// `GroupedData.count`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").group_by(["k"]).count();
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn count(&self) -> DataFrame {
        self.agg([crate::functions::count_star().alias("count")])
    }

    /// `sum` of each of `cols` per group (PySpark's `GroupedData.sum`); no columns means every
    /// numeric column of the input.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.table("t").group_by(["k"]).sum(["v"]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A named column that is not numeric (`_LEGACY_ERROR_TEMP_1323`); the errors of analysing the input.
    pub async fn sum(
        &self,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        self.aggregate_each("sum", cols).await
    }

    /// `avg` of each of `cols` per group (PySpark's `GroupedData.avg`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.table("t").group_by(["k"]).avg(["v"]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A named column that is not numeric (`_LEGACY_ERROR_TEMP_1323`); the errors of analysing the input.
    pub async fn avg(
        &self,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        self.aggregate_each("avg", cols).await
    }

    /// The same as [`Self::avg`] (PySpark's `GroupedData.mean`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.table("t").group_by(["k"]).mean(["v"]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A named column that is not numeric (`_LEGACY_ERROR_TEMP_1323`); the errors of analysing the input.
    pub async fn mean(
        &self,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        self.avg(cols).await
    }

    /// `min` of each of `cols` per group (PySpark's `GroupedData.min`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.table("t").group_by(["k"]).min(["v"]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A named column that is not numeric (`_LEGACY_ERROR_TEMP_1323`); the errors of analysing the input.
    pub async fn min(
        &self,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        self.aggregate_each("min", cols).await
    }

    /// `max` of each of `cols` per group (PySpark's `GroupedData.max`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.table("t").group_by(["k"]).max(["v"]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A named column that is not numeric (`_LEGACY_ERROR_TEMP_1323`); the errors of analysing the input.
    pub async fn max(
        &self,
        cols: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<DataFrame, KrishivError> {
        self.aggregate_each("max", cols).await
    }
}
