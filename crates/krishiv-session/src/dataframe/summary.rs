// SPDX-License-Identifier: Apache-2.0
//! PySpark's `describe` and `summary` in the Rust API (IE-4b): the statistics and their text are those of
//! `df.summary` in the Python package and of the Spark Connect server, whose aggregates these are.

use arrow_array::Array as _;
use krishiv_common::error::{
    DuplicatedMapKey, InternalError, KrishivError, KrishivStatisticsPercentileOutOfRange,
    UnrecognizedStatistic,
};
use krishiv_types::DataType;

use super::DataFrame;
use crate::column::Column;
use crate::functions::{approx_count_distinct, avg, col, count, count_distinct, max, min};
use crate::functions::{percentile_approx, stddev};

const DESCRIBE: [&str; 5] = ["count", "mean", "stddev", "min", "max"];
const SUMMARY: [&str; 8] = ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"];
const NAMED: [&str; 7] = [
    "count",
    "count_distinct",
    "approx_count_distinct",
    "mean",
    "stddev",
    "min",
    "max",
];

impl DataFrame {
    /// `count`, `mean`, `stddev`, `min` and `max` of the numeric and string columns named by
    /// `cols` (all of them when empty), one string column each and a `summary` column of the
    /// statistic names (PySpark's `describe`). Runs the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let df = futures::executor::block_on(s.sql("SELECT * FROM VALUES (1), (3) t(a)"))?;
    /// let d = futures::executor::block_on(df.describe(&["a"]))?;
    /// let batches = futures::executor::block_on(d.collect())?;
    /// assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 5);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// An unknown column, or the errors of running the query.
    pub async fn describe(&self, cols: &[&str]) -> Result<DataFrame, KrishivError> {
        let input = if cols.is_empty() {
            self.clone()
        } else {
            self.select(cols.iter().map(|c| col(&quoted(c))))
        };
        input.summary_of(&DESCRIBE).await
    }

    /// The named statistics (`count`, `count_distinct`, `approx_count_distinct`, `mean`, `stddev`,
    /// `min`, `max` and percentiles such as `25%`; the eight of `summary()` when empty) of the
    /// numeric and string columns, as `describe` (PySpark's `summary`). Runs the query.
    ///
    /// # Errors
    /// `UNRECOGNIZED_STATISTIC` for a name that is none of those,
    /// `STATISTICS_PERCENTILE_OUT_OF_RANGE` for a percentile outside `[0%, 100%]` and
    /// `DUPLICATED_MAP_KEY` for a name given twice.
    pub async fn summary(&self, statistics: &[&str]) -> Result<DataFrame, KrishivError> {
        if statistics.is_empty() {
            self.summary_of(&SUMMARY).await
        } else {
            self.summary_of(statistics).await
        }
    }

    async fn summary_of(&self, statistics: &[&str]) -> Result<DataFrame, KrishivError> {
        let fractions: Vec<Option<f64>> = statistics
            .iter()
            .map(|s| percentile(s))
            .collect::<Result<_, _>>()?;
        if fractions.iter().flatten().any(|p| !(0.0..=1.0).contains(p)) {
            return Err(KrishivStatisticsPercentileOutOfRange {}.into());
        }
        let schema = self.schema().await?;
        let mut columns = Vec::new();
        for field in schema.fields() {
            let string = match DataType::from_arrow_field(field)? {
                DataType::String | DataType::CollatedString(_) => true,
                DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::Decimal(_) => false,
                _ => continue,
            };
            columns.push((field.name().clone(), string));
        }
        if !columns.is_empty() {
            for (i, s) in statistics.iter().enumerate() {
                let known = NAMED.contains(&s.to_lowercase().as_str());
                if fractions.get(i).copied().flatten().is_none() && !known {
                    return Err(unrecognized(s));
                }
                if statistics.iter().take(i).any(|t| t == s) {
                    return Err(DuplicatedMapKey {
                        key: (*s).to_owned(),
                        map_key_dedup_policy: "\"spark.sql.mapKeyDedupPolicy\"".to_owned(),
                    }
                    .into());
                }
            }
        }
        let width = columns.len();
        let mut cells: Vec<Option<String>> = vec![None; statistics.len() * width];
        // The engine takes no `approx_count_distinct` beside `DISTINCT` aggregates, so
        // `count_distinct` is aggregated on its own.
        for distinct in [false, true] {
            let mut places = Vec::new();
            let mut aggregates = Vec::new();
            for (i, s) in statistics.iter().enumerate() {
                if s.eq_ignore_ascii_case("count_distinct") != distinct {
                    continue;
                }
                for (j, (name, string)) in columns.iter().enumerate() {
                    places.push(i * width + j);
                    let place = i * width + j;
                    aggregates.push(
                        aggregate(s, fractions.get(i).copied().flatten(), name, *string)
                            .alias(&format!("c{place}")),
                    );
                }
            }
            if aggregates.is_empty() {
                continue;
            }
            let batches = self.agg(aggregates).collect().await?;
            let Some(row) = batches.iter().find(|b| b.num_rows() > 0) else {
                return Err(InternalError {
                    message: "a global aggregate returned no row".to_owned(),
                }
                .into());
            };
            for (array, place) in row.columns().iter().zip(places) {
                if let Some(cell) = cells.get_mut(place)
                    && !array.is_null(0)
                {
                    let text =
                        arrow_cast::display::array_value_to_string(array, 0).map_err(|e| {
                            InternalError {
                                message: format!("a statistic is not text: {e}"),
                            }
                        })?;
                    *cell = Some(text);
                }
            }
        }
        let names: Vec<&str> = std::iter::once("summary")
            .chain(columns.iter().map(|(n, _)| n.as_str()))
            .collect();
        let rows: Vec<String> = statistics
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let mut parts = vec![literal(Some(s))];
                parts.extend((0..width).map(|j| literal(cells[i * width + j].as_deref())));
                format!("({})", parts.join(", "))
            })
            .collect();
        let header: Vec<String> = names.iter().map(|n| quoted(n)).collect();
        let sql = if rows.is_empty() {
            let nulls: Vec<String> = header
                .iter()
                .map(|h| format!("CAST(NULL AS STRING) AS {h}"))
                .collect();
            format!("SELECT {} WHERE false", nulls.join(", "))
        } else {
            format!(
                "SELECT * FROM VALUES {} AS t({})",
                rows.join(", "),
                header.join(", ")
            )
        };
        self.session.sql(&sql).await
    }
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn literal(value: Option<&str>) -> String {
    match value {
        Some(v) => format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'")),
        None => "CAST(NULL AS STRING)".to_owned(),
    }
}

fn unrecognized(statistic: &str) -> KrishivError {
    UnrecognizedStatistic {
        stats: format!("'{statistic}'"),
    }
    .into()
}

fn percentile(statistic: &str) -> Result<Option<f64>, KrishivError> {
    let Some(number) = statistic.strip_suffix('%') else {
        return Ok(None);
    };
    number
        .trim()
        .parse::<f64>()
        .map(|p| Some(p / 100.0))
        .map_err(|_| unrecognized(statistic))
}

/// The aggregate of `statistic` over `name`, as a string; the moments and percentiles of a string
/// column read it as a double that is NULL where it is not a number.
fn aggregate(statistic: &str, fraction: Option<f64>, name: &str, string: bool) -> Column {
    let value = col(&quoted(name));
    let number = if string {
        value.clone().try_cast(DataType::Double)
    } else {
        value.clone()
    };
    let result = if let Some(fraction) = fraction {
        percentile_approx(number, fraction, None)
    } else {
        match statistic.to_lowercase().as_str() {
            "count" => count(value),
            "count_distinct" => count_distinct([value]),
            "approx_count_distinct" => {
                approx_count_distinct(value, Some(crate::functions::lit(0.05)))
            }
            "mean" => avg(number),
            "stddev" => stddev(number),
            "min" => min(value),
            _ => max(value),
        }
    };
    result.cast(DataType::String)
}
