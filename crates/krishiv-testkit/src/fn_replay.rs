// SPDX-License-Identifier: Apache-2.0
//! Replay of the recorded Spark function matrix through a Krishiv session (audit SC-07).
//!
//! `tests/fixtures/spark-<version>/function-matrix/` holds what a real Spark answered for every function case.
//! [`Replay`] runs the same statements under the same configuration and the version's own profile, reads the
//! result as the recorder `tests/scripts/gen_function_matrix.py` did (each column as text, binary as hex, rows
//! of an unordered result as a multiset), and [`compare`] names the first [`Difference`] in class, type, value,
//! column name or nullability. The typed cells of the fixtures (exact float bits, epoch micros) are not compared.
//!
//! `tests/fn_matrix_replay.rs` holds each version to its list of known differences ([`known_path`]).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_array::cast::AsArray;
use krishiv_common::error::KrishivError;
use krishiv_exec::{Executor, ExecutorConfig, TokioExecutor};
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use regex_lite::Regex;

use crate::fn_matrix::{Expected, Field, MatrixCase};

/// The most rows the recorder kept of one result (`MAX_ROWS` in `gen_function_matrix.py`).
pub const MAX_ROWS: usize = 1000;

/// The recorder's `MAX_ROWS + 1` limit, which shows whether a result was cut.
const ROW_LIMIT: i32 = 1001;

/// Time limit of one case.
const TIMEOUT: Duration = Duration::from_secs(20);

/// Memory limit of the session: no recorded case needs more.
const MEMORY_LIMIT: &str = "4g";

/// Rows as text cells, `None` for SQL `NULL`.
pub type Rows = Vec<Vec<Option<String>>>;

/// What Krishiv answered for one case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// The query ran.
    Rows {
        /// Result schema.
        schema: Vec<Field>,
        /// The first [`MAX_ROWS`] rows; empty for a case whose recorded result is nondeterministic.
        rows: Rows,
        /// The result had more rows.
        truncated: bool,
    },
    /// The query failed with this error class.
    Error(String),
    /// No answer within the time limit.
    Timeout,
}

/// How an answer differs from Spark's, the first that applies in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Difference {
    /// No answer within the time limit.
    Timeout,
    /// Both fail, with different error classes.
    ErrorClass,
    /// Spark fails, Krishiv answers.
    Accepts,
    /// Spark answers, Krishiv fails.
    Refuses,
    /// A column has another type, or the number of columns differs.
    Type,
    /// The rows are equal once decimal fractions are read as numbers.
    FloatText,
    /// The rows differ.
    Value,
    /// A column has another name.
    Name,
    /// A column has another nullability.
    Nullable,
}

impl Difference {
    /// The name in a known-differences list.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::ErrorClass => "error_class",
            Self::Accepts => "accepts",
            Self::Refuses => "refuses",
            Self::Type => "type",
            Self::FloatText => "float_text",
            Self::Value => "value",
            Self::Name => "name",
            Self::Nullable => "nullable",
        }
    }
}

/// One line of a known-differences list: `<case id> <difference>`. A case that starts to differ in another way
/// is therefore a new difference.
#[must_use]
pub fn known_key(case: &MatrixCase, difference: Difference) -> String {
    format!("{} {}", case.id, difference.key())
}

/// The committed list of known differences of a Spark version.
#[must_use]
pub fn known_path(version: &str) -> PathBuf {
    crate::tests_dir().join(format!("parity/function-matrix/{version}.json"))
}

/// The first way `got` differs from what Spark answered, `None` when they agree.
#[must_use]
pub fn compare(expected: &Expected, got: &Answer) -> Option<Difference> {
    let (schema, rows, truncated) = match got {
        Answer::Timeout => return Some(Difference::Timeout),
        Answer::Error(class) => {
            return match expected {
                // An unstable class is no API: only that the case fails counts.
                Expected::Error { error, .. } => {
                    (error.stable && error.error_class != *class).then_some(Difference::ErrorClass)
                }
                Expected::Rows { .. } | Expected::Nondeterministic { .. } => {
                    Some(Difference::Refuses)
                }
            };
        }
        Answer::Rows {
            schema,
            rows,
            truncated,
        } => (schema, rows, *truncated),
    };
    let (want, recorded) = match expected {
        Expected::Error { .. } => return Some(Difference::Accepts),
        Expected::Rows {
            schema,
            rows,
            ordered,
            truncated,
            ..
        } => (schema, Some((rows, *ordered, *truncated))),
        Expected::Nondeterministic { schema } => (schema, None),
    };
    if !same(want, schema, |f| &f.data_type) {
        return Some(Difference::Type);
    }
    if let Some((want_rows, ordered, want_truncated)) = recorded {
        if want_truncated != truncated {
            return Some(Difference::Value);
        }
        if !same_rows(want_rows, rows, ordered) {
            let number = |rows: &Rows| -> Rows {
                rows.iter()
                    .map(|r| r.iter().map(|c| c.as_deref().map(read_floats)).collect())
                    .collect()
            };
            return Some(if same_rows(&number(want_rows), &number(rows), ordered) {
                Difference::FloatText
            } else {
                Difference::Value
            });
        }
    }
    if !same(want, schema, |f| &f.name) {
        return Some(Difference::Name);
    }
    if !same(want, schema, |f| &f.nullable) {
        return Some(Difference::Nullable);
    }
    None
}

fn same<T: PartialEq>(a: &[Field], b: &[Field], part: impl Fn(&Field) -> &T) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| part(x) == part(y))
}

fn same_rows(a: &Rows, b: &Rows, ordered: bool) -> bool {
    if ordered {
        return a == b;
    }
    let sorted = |rows: &Rows| {
        let mut rows = rows.clone();
        rows.sort();
        rows
    };
    a.len() == b.len() && sorted(a) == sorted(b)
}

/// `text` with every number that has a fraction in Rust's shortest form, so `1.0E10` equals `10000000000.0`.
fn read_floats(text: &str) -> String {
    #[expect(clippy::expect_used, reason = "a constant pattern the tests compile")]
    static FLOAT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"-?\d+\.\d+(?:E-?\d+)?").expect("a valid pattern"));
    FLOAT
        .replace_all(text, |m: &regex_lite::Captures<'_>| {
            m[0].parse::<f64>()
                .map_or_else(|_| m[0].to_owned(), |f| format!("{f:?}"))
        })
        .into_owned()
}

/// The expression that gives column `c<i>` as the bytes of the recorder's text for a column of type `data_type`.
fn text_column(i: usize, data_type: &str) -> String {
    let text = if data_type == "binary" {
        format!("hex(c{i})")
    } else if data_type.starts_with("geometry") || data_type.starts_with("geography") {
        format!("hex(st_asbinary(c{i}))")
    } else {
        format!("CAST(c{i} AS STRING)")
    };
    // As bytes: a string that is not valid UTF-8 arrives as it is.
    format!("CAST({text} AS BINARY) AS t{i}")
}

/// A column's cells as the recorder wrote them: text, or upper-case hex of the bytes for the whole column when
/// one of its cells is not valid UTF-8.
fn render_column(cells: &[Option<Vec<u8>>]) -> Vec<Option<String>> {
    let text: Result<Vec<Option<String>>, _> = cells
        .iter()
        .map(|c| c.clone().map(String::from_utf8).transpose())
        .collect();
    text.unwrap_or_else(|_| {
        cells
            .iter()
            .map(|c| {
                c.as_ref()
                    .map(|b| b.iter().map(|x| format!("{x:02X}")).collect())
            })
            .collect()
    })
}

/// A session under one Spark profile that replays cases in turn.
pub struct Replay {
    profile: SparkProfile,
    runtime: tokio::runtime::Runtime,
    timeout: Duration,
    session: Session,
    /// The configuration of the last case, as set on the session.
    conf: BTreeMap<String, String>,
}

impl std::fmt::Debug for Replay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replay")
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

impl Replay {
    /// A replay under the profile of `version` (`"4.3.0"` gives 4.3).
    ///
    /// # Errors
    /// When the version has no profile, or the session or the timer runtime cannot start.
    pub fn new(version: &str) -> Result<Self, String> {
        let line = version.rsplit_once('.').map_or(version, |(line, _)| line);
        let profile = SparkProfile::from_line(line)
            .ok_or_else(|| format!("Spark {version} has no profile"))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|e| format!("timer runtime: {e}"))?;
        Ok(Self {
            profile,
            runtime,
            timeout: TIMEOUT,
            session: open(profile).map_err(|e| e.to_string())?,
            conf: BTreeMap::new(),
        })
    }

    /// Krishiv's answer to `case`.
    ///
    /// # Errors
    /// When the harness itself fails: a new session cannot start after a timeout, or a result column is not
    /// the bytes that were asked for.
    pub fn answer(&mut self, case: &MatrixCase) -> Result<Answer, String> {
        if let Err(e) = self.apply(&case.conf) {
            // A value Spark took and Krishiv refuses is Krishiv's answer to the case.
            return Ok(Answer::Error(e.error_class().name().to_owned()));
        }
        let values = matches!(
            case.expected,
            Expected::Rows { .. } | Expected::Error { .. }
        );
        let run = run(&self.session, &case.sql, values);
        let done = self
            .runtime
            .block_on(async { tokio::time::timeout(self.timeout, run).await });
        match done {
            Ok(Ok((schema, columns))) => rows_of(schema, &columns),
            Ok(Err(e)) => Ok(Answer::Error(e.error_class().name().to_owned())),
            Err(_) => {
                // The abandoned query may still hold the compute thread.
                self.session = open(self.profile).map_err(|e| e.to_string())?;
                self.conf.clear();
                Ok(Answer::Timeout)
            }
        }
    }

    /// Sets the configuration of a case: keys the last case set and this one does not are unset.
    fn apply(&mut self, want: &BTreeMap<String, String>) -> Result<(), KrishivError> {
        let conf = self.session.conf();
        let gone: Vec<String> = self
            .conf
            .keys()
            .filter(|k| !want.contains_key(*k))
            .cloned()
            .collect();
        for k in gone {
            conf.unset(&k)?;
            self.conf.remove(&k);
        }
        for (k, v) in want {
            if self.conf.get(k) != Some(v) {
                conf.set(k, v)?;
                self.conf.insert(k.clone(), v.clone());
            }
        }
        Ok(())
    }
}

/// A session with its own executor of one compute thread, so an answer does not depend on the machine.
fn open(profile: SparkProfile) -> Result<Session, KrishivError> {
    let executor: Arc<dyn Executor> = TokioExecutor::new(&ExecutorConfig {
        compute_threads: 1,
        ..ExecutorConfig::default()
    })?;
    Session::builder()
        .executor(executor)
        .profile(profile)
        .config("krishiv.memory.limit", MEMORY_LIMIT)
        .config("krishiv.exec.seed", "1")
        .build()
}

/// A column's cells, or `None` when the column is not binary.
type Column = Option<Vec<Option<Vec<u8>>>>;

/// The schema of `sql` and, with `values`, its first rows as the recorder read them.
async fn run(
    session: &Session,
    sql: &str,
    values: bool,
) -> Result<(Vec<Field>, Vec<Column>), KrishivError> {
    let df = session.sql(sql).await?;
    let analyzed = df.analyzed().await?;
    let schema: Vec<Field> = analyzed
        .output
        .iter()
        .enumerate()
        .map(|(i, c)| Field {
            name: c.name.clone(),
            data_type: match analyzed.output_declared.get(i) {
                Some(Some(declared)) => declared.clone(),
                _ => c.data_type.simple_string(),
            },
            nullable: c.nullable,
        })
        .collect();
    if !values {
        return Ok((schema, Vec::new()));
    }
    let batches = df
        .to_df((0..schema.len()).map(|i| format!("c{i}")))
        .limit(ROW_LIMIT)
        .select_expr(
            schema
                .iter()
                .enumerate()
                .map(|(i, f)| text_column(i, &f.data_type)),
        )?
        .collect_engine()
        .await?;
    let columns = (0..schema.len())
        .map(|i| {
            let mut cells = Vec::new();
            for b in &batches {
                let column = b.column(i);
                if let Some(a) = column.as_binary_view_opt() {
                    cells.extend(a.iter().map(|v| v.map(<[u8]>::to_vec)));
                } else {
                    let a = column.as_binary_opt::<i32>()?;
                    cells.extend(a.iter().map(|v| v.map(<[u8]>::to_vec)));
                }
            }
            Some(cells)
        })
        .collect();
    Ok((schema, columns))
}

fn rows_of(schema: Vec<Field>, columns: &[Column]) -> Result<Answer, String> {
    let mut rendered = Vec::with_capacity(columns.len());
    for (i, c) in columns.iter().enumerate() {
        let cells = c
            .as_ref()
            .ok_or_else(|| format!("column t{i} is not binary"))?;
        rendered.push(render_column(cells));
    }
    let count = rendered.first().map_or(0, Vec::len);
    let rows = (0..count.min(MAX_ROWS))
        .map(|r| {
            rendered
                .iter()
                .map(|c| c.get(r).cloned().flatten())
                .collect()
        })
        .collect();
    Ok(Answer::Rows {
        schema,
        rows,
        truncated: count > MAX_ROWS,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fn_matrix::{Mode, SparkError};

    type R = Result<(), Box<dyn std::error::Error>>;

    fn field(name: &str, data_type: &str, nullable: bool) -> Field {
        Field {
            name: name.to_owned(),
            data_type: data_type.to_owned(),
            nullable,
        }
    }

    fn cells(rows: &[&str]) -> Rows {
        rows.iter().map(|c| vec![Some((*c).to_owned())]).collect()
    }

    fn spark(field: Field, rows: &[&str], ordered: bool) -> Expected {
        Expected::Rows {
            schema: vec![field],
            rows: cells(rows),
            render: vec!["cast".to_owned()],
            ordered,
            truncated: false,
            typed_rows: None,
            typed_unavailable: Some("test".to_owned()),
        }
    }

    fn krishiv(field: Field, rows: &[&str]) -> Answer {
        Answer::Rows {
            schema: vec![field],
            rows: cells(rows),
            truncated: false,
        }
    }

    fn spark_error(class: &str, stable: bool) -> Expected {
        Expected::Error {
            schema: None,
            error: SparkError {
                error_class: class.to_owned(),
                sqlstate: None,
                message: String::new(),
                message_parameters: BTreeMap::new(),
                phase: "execution".to_owned(),
                stable,
            },
        }
    }

    fn case(sql: &str, expected: Expected) -> MatrixCase {
        MatrixCase {
            id: "f#1/ansi_on".to_owned(),
            base_id: "f#1".to_owned(),
            function: "f".to_owned(),
            family: "misc".to_owned(),
            kind: "seed0".to_owned(),
            mode: Mode::AnsiOn,
            sql: sql.to_owned(),
            conf: BTreeMap::from([("spark.sql.ansi.enabled".to_owned(), "true".to_owned())]),
            expected,
        }
    }

    #[test]
    fn the_first_difference_is_named() {
        let int = || field("a", "int", false);
        let want = spark(int(), &["1", "2"], false);
        assert_eq!(compare(&want, &krishiv(int(), &["2", "1"])), None);
        assert_eq!(
            compare(
                &spark(int(), &["1", "2"], true),
                &krishiv(int(), &["2", "1"])
            ),
            Some(Difference::Value)
        );
        assert_eq!(
            compare(&want, &krishiv(int(), &["1"])),
            Some(Difference::Value)
        );
        let other = |f| compare(&want, &krishiv(f, &["1", "2"]));
        assert_eq!(other(field("a", "bigint", true)), Some(Difference::Type));
        assert_eq!(other(field("b", "int", true)), Some(Difference::Name));
        assert_eq!(other(field("a", "int", true)), Some(Difference::Nullable));
        assert_eq!(compare(&want, &Answer::Timeout), Some(Difference::Timeout));
        let error = Answer::Error("DIVIDE_BY_ZERO".to_owned());
        assert_eq!(compare(&want, &error), Some(Difference::Refuses));
        assert_eq!(compare(&spark_error("DIVIDE_BY_ZERO", true), &error), None);
        assert_eq!(
            compare(&spark_error("CAST_INVALID_INPUT", true), &error),
            Some(Difference::ErrorClass)
        );
        assert_eq!(compare(&spark_error("UNCLASSIFIED.X", false), &error), None);
        assert_eq!(
            compare(&spark_error("X", false), &krishiv(int(), &[])),
            Some(Difference::Accepts)
        );
    }

    #[test]
    fn a_number_written_another_way_is_float_text() {
        let f = || field("a", "double", false);
        let want = spark(f(), &["[1.0E10]"], false);
        assert_eq!(
            compare(&want, &krishiv(f(), &["[10000000000.0]"])),
            Some(Difference::FloatText)
        );
        assert_eq!(
            compare(&want, &krishiv(f(), &["[1.1E10]"])),
            Some(Difference::Value)
        );
    }

    #[test]
    fn a_column_with_invalid_utf8_is_hex_throughout() {
        let some = |b: &[u8]| Some(b.to_vec());
        assert_eq!(
            render_column(&[some(b"a"), None]),
            [Some("a".to_owned()), None]
        );
        assert_eq!(
            render_column(&[some(b"a"), None, some(&[0xff])]),
            [Some("61".to_owned()), None, Some("FF".to_owned())]
        );
    }

    #[test]
    fn a_session_answers_as_the_recorder_reads() -> R {
        let mut replay = Replay::new("4.3.0")?;
        let want = Expected::Rows {
            schema: vec![field("a", "int", false), field("b", "binary", false)],
            rows: vec![vec![Some("1".to_owned()), Some("FF".to_owned())]],
            render: vec!["cast".to_owned(), "hex".to_owned()],
            ordered: false,
            truncated: false,
            typed_rows: None,
            typed_unavailable: Some("test".to_owned()),
        };
        let c = case("SELECT 1 AS a, X'FF' AS b", want);
        assert_eq!(compare(&c.expected, &replay.answer(&c)?), None);
        let c = case("SELECT 1 / 0", spark_error("DIVIDE_BY_ZERO", true));
        assert_eq!(compare(&c.expected, &replay.answer(&c)?), None);
        assert_eq!(known_key(&c, Difference::Accepts), "f#1/ansi_on accepts");
        Ok(())
    }

    #[test]
    fn a_version_without_a_profile_is_refused() {
        assert!(Replay::new("2.4.8").is_err());
    }
}
