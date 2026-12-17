// SPDX-License-Identifier: Apache-2.0
//! PySpark's `DataFrame.stat` functions in the Rust API (IE-4b), lowered as the Spark Connect
//! translator lowers `StatCov`, `StatCorr` and `StatSampleBy`, so both surfaces answer the same.

use arrow_array::cast::AsArray as _;
use arrow_array::types::Float64Type;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_plan::{Expr, Literal};
use krishiv_types::DataType;

use super::DataFrame;
use crate::column::Column;
use crate::functions::{col, corr, covar_samp, lit, rand, when};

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
    /// A fraction outside `[0, 1]`.
    pub fn sample_by(
        &self,
        column: &Column,
        fractions: impl IntoIterator<Item = (Column, f64)>,
        seed: Option<i64>,
    ) -> Result<Self, KrishivError> {
        let fractions: Vec<(Column, f64)> = fractions.into_iter().collect();
        if fractions.iter().any(|(_, f)| !(0.0..=1.0).contains(f)) {
            return Err(KrishivUnsupportedFeature {
                feature: "sample_by with a fraction outside [0, 1]".to_owned(),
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

fn zero_filled(name: &str) -> Column {
    or_double(col(name).cast_ansi(DataType::Double), 0.0)
}

fn or_double(value: Column, default: f64) -> Column {
    Column::new(Expr::function(
        "coalesce",
        vec![value.expr, Expr::literal(Literal::Double(default))],
    ))
}
