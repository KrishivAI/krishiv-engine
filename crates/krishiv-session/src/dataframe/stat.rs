// SPDX-License-Identifier: Apache-2.0
//! PySpark's `DataFrame.stat` functions in the Rust API (IE-4b), lowered as the Spark Connect
//! translator lowers `StatCov`, `StatCorr` and `StatSampleBy`, so both surfaces answer the same, but for the error class of a fraction outside `[0, 1]`.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Float64Type;
use krishiv_common::error::{
    InternalError, InvalidParameterValueString, KrishivError, KrishivUnsupportedFeature,
    LegacyErrorTemp1324,
};
use krishiv_plan::{Expr, Literal};
use krishiv_types::DataType;

use super::DataFrame;
use crate::column::Column;
use crate::functions::{col, corr, count, covar_samp, lit, rand, when};

impl DataFrame {
    /// The sample covariance of the numeric columns `col1` and `col2`, NULL read as 0.0 and 0.0
    /// below two rows (PySpark's `cov`). Runs the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let df = futures::executor::block_on(s.sql("SELECT * FROM VALUES (1, 2), (2, 4) t(a, b)"))?;
    /// let c = futures::executor::block_on(df.cov("a", "b"))?;
    /// assert!((c - 1.0).abs() < 1e-12);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// The errors of analysing and running the query: an unknown column, a value that is not a
    /// number.
    pub async fn cov(&self, col1: &str, col2: &str) -> Result<f64, KrishivError> {
        let value = covar_samp(zero_filled(col1), zero_filled(col2));
        self.double_of(or_double(value, 0.0)).await
    }

    /// The Pearson correlation of the numeric columns `col1` and `col2`, NULL read as 0.0 and NaN
    /// below two rows (PySpark's `corr`). Runs the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let df = futures::executor::block_on(s.sql("SELECT * FROM VALUES (1, 2), (2, 4) t(a, b)"))?;
    /// let c = futures::executor::block_on(df.corr("a", "b"))?;
    /// assert!((c - 1.0).abs() < 1e-12);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// The errors of analysing and running the query: an unknown column, a value that is not a
    /// number.
    pub async fn corr(&self, col1: &str, col2: &str) -> Result<f64, KrishivError> {
        let value = corr(zero_filled(col1), zero_filled(col2));
        self.double_of(or_double(value, f64::NAN)).await
    }

    /// The contingency table of two columns: one row per value of `col1`, one count column per
    /// value of `col2` (PySpark's `crosstab`). The first column is named `<col1>_<col2>`, the
    /// others by the values of `col2`, sorted as UTF-8 bytes; NULL reads as `null` and backquotes
    /// are removed from the names, as Spark does. Eager: runs a query for the values of `col2`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let df = futures::executor::block_on(s.sql("SELECT * FROM VALUES (1, 'x'), (1, 'y'), (2, 'x') t(a, b)"))?;
    /// let c = futures::executor::block_on(df.crosstab("a", "b"))?;
    /// assert_eq!(futures::executor::block_on(c.collect())?[0].num_columns(), 3);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// An unknown column; more distinct values of `col2` than `spark.sql.pivotMaxValues`; a value
    /// of `col2` that is the name of the first column.
    pub async fn crosstab(&self, col1: &str, col2: &str) -> Result<Self, KrishivError> {
        const LABEL: &str = "__krishiv_crosstab_label";
        let max = self
            .session
            .conf()
            .get("spark.sql.pivotMaxValues")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(10_000);
        let key_name = format!("{col1}_{col2}");
        let or_null = |c: Column, value: Column| when(c.is_null(), lit("null")).otherwise(value);
        let text = |name: &str| col(&quoted(name)).cast(DataType::String);
        let key = or_null(col(&quoted(col1)), text(col1))?;
        let label = or_null(
            col(&quoted(col2)),
            Column::function("regexp_replace", vec![text(col2), lit("`"), lit("")], false),
        )?;
        let pairs = self.select([key.alias(&key_name), label.alias(LABEL)]);
        let batches = pairs
            .select([col(LABEL)])
            .distinct()
            .limit(i32::try_from(max).unwrap_or(i32::MAX).saturating_add(1))
            .collect()
            .await?;
        let mut values = Vec::new();
        for batch in &batches {
            if let Some(array) = batch.columns().first() {
                let strings =
                    arrow_cast::cast(array, &arrow_schema::DataType::Utf8).map_err(|e| {
                        InternalError {
                            message: format!("a crosstab value is not text: {e}"),
                        }
                    })?;
                values.extend(
                    strings
                        .as_string::<i32>()
                        .iter()
                        .flatten()
                        .map(str::to_owned),
                );
            }
        }
        if values.len() > max {
            return Err(LegacyErrorTemp1324 {
                pivot_column: col2.to_owned(),
                max_values: max.to_string(),
                config: "spark.sql.pivotMaxValues".to_owned(),
            }
            .into());
        }
        // Spark sorts the values as their UTF-8 bytes.
        values.sort_unstable();
        if values.contains(&key_name) {
            return Err(KrishivUnsupportedFeature {
                feature: "a crosstab whose value of the second column is the name of the first \
                          column"
                    .to_owned(),
            }
            .into());
        }
        let counts: Vec<Column> = values
            .iter()
            .map(|v| count(when(col(LABEL).eq(lit(v.as_str())), lit(1))).alias(v))
            .collect();
        Ok(pairs.group_by([col(&quoted(&key_name))]).agg(counts))
    }

    async fn double_of(&self, value: Column) -> Result<f64, KrishivError> {
        let batches = self.agg([value]).collect().await?;
        for batch in &batches {
            let column = batch
                .columns()
                .first()
                .and_then(|c| c.as_primitive_opt::<Float64Type>());
            if let Some(column) = column
                && !column.is_empty()
            {
                return Ok(column.value(0));
            }
        }
        Err(InternalError {
            message: "a statistic that is not one double row".to_owned(),
        }
        .into())
    }

    /// A stratified sample without replacement: a row is kept when `rand(seed)` is below the
    /// fraction listed for its value of `column`, and never when its value is not listed
    /// (PySpark's `sampleBy`). A value listed twice keeps the last fraction.
    ///
    /// ```
    /// # use krishiv_session::functions::{col, lit};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").sample_by(&col("k"), [(lit("a"), 0.5)], Some(7))?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// A fraction outside `[0, 1]` is `INVALID_PARAMETER_VALUE.STRING` (Spark's `require` failure; Connect
    /// answers `CONNECT_INVALID_PLAN.ASSERTION_FAILURE`).
    pub fn sample_by(
        &self,
        column: &Column,
        fractions: impl IntoIterator<Item = (Column, f64)>,
        seed: Option<i64>,
    ) -> Result<Self, KrishivError> {
        let fractions: Vec<(Column, f64)> = fractions.into_iter().collect();
        if let Some((_, f)) = fractions.iter().find(|(_, f)| !(0.0..=1.0).contains(f)) {
            return Err(InvalidParameterValueString {
                parameter: "fractions".to_owned(),
                function_name: "sample_by".to_owned(),
                invalid_value: format!("Fractions must be in [0, 1], but got {f}"),
            }
            .into());
        }
        // `CASE` takes the first match, so the pairs go in backwards.
        let mut branches = fractions.into_iter().rev();
        let Some((stratum, fraction)) = branches.next() else {
            return Ok(self.filter(rand(seed).lt(lit(0.0))));
        };
        let mut case = when(column.clone().eq(stratum), lit(fraction));
        for (stratum, fraction) in branches {
            case = case.when(column.clone().eq(stratum), lit(fraction))?;
        }
        Ok(self.filter(rand(seed).lt(case.otherwise(lit(0.0))?)))
    }
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn zero_filled(name: &str) -> Column {
    or_double(col(name).cast_ansi(DataType::Double), 0.0)
}

fn or_double(value: Column, default: f64) -> Column {
    Column::new(Expr::function(
        "coalesce",
        vec![value.expr, Expr::literal(Literal::Double(default))],
    ))
}
