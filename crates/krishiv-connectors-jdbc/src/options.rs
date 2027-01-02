// SPDX-License-Identifier: Apache-2.0
//! The options of `format("jdbc")`, checked as Spark's `JDBCOptions` checks them: in its order, so that the first
//! wrong option names the error, with its texts (design 0.3.3 §4.4). Recorded from Spark 3.5.9 to 4.3.0.

use std::collections::BTreeMap;

use crate::dialect::{self, Database, Dialect};
use crate::sql::quote;
use crate::{java, url};

const DRIVERS: [(&str, Database); 5] = [
    ("org.postgresql.Driver", Database::PostgreSql),
    ("com.mysql.cj.jdbc.Driver", Database::MySql),
    ("com.mysql.jdbc.Driver", Database::MySql),
    (
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        Database::SqlServer,
    ),
    ("oracle.jdbc.OracleDriver", Database::Oracle),
];

/// The Spark release whose behaviour the session follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Release {
    /// Spark 4.0.x.
    V4_0,
    /// Spark 4.1.x.
    V4_1,
    /// Spark 4.2.x.
    V4_2,
    /// Spark 4.3.x.
    V4_3,
}

/// What is read.
#[derive(Clone, PartialEq, Eq)]
pub enum Source {
    /// The `dbtable` option, trimmed.
    Table(String),
    /// The `query` option, which the SQL text wraps as a subquery.
    Query(String),
}

/// The column the read is partitioned by, with the bounds as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionColumn {
    /// `partitionColumn`.
    pub name: String,
    /// `lowerBound`.
    pub lower: String,
    /// `upperBound`.
    pub upper: String,
}

/// The checked options of one read. The URL may hold a password, so `Debug` leaves it out.
#[derive(Clone)]
pub struct Options {
    /// The `url` option.
    pub url: String,
    /// The table or query.
    pub source: Source,
    /// `partitionColumn` and its bounds.
    pub partition_column: Option<PartitionColumn>,
    /// `numPartitions`.
    pub num_partitions: Option<i32>,
    /// `queryTimeout` in seconds, 0 for none.
    pub query_timeout: i32,
    /// `fetchsize`. It has no effect; a negative one fails when rows are read.
    pub fetch_size: i32,
    /// `pushDownPredicate`.
    pub push_down_predicate: bool,
    /// `preferTimestampNTZ`.
    pub prefer_timestamp_ntz: bool,
    /// `preferTimestampNanos`, read from 4.3 on.
    pub prefer_timestamp_nanos: bool,
    /// `prepareQuery` and a blank, or nothing.
    pub prepare_query: String,
    /// `hint` and a blank, or nothing.
    pub hint: String,
    /// `sessionInitStatement`.
    pub session_init_statement: Option<String>,
}

/// Names the kind alone: SQL text can hold a password.
impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Table(_) => "Table(..)",
            Self::Query(_) => "Query(..)",
        })
    }
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

/// An option Spark, or Krishiv, refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OptionError {
    /// No `url`.
    #[error("requirement failed: Option 'url' is required.")]
    NoUrl,
    /// Both `dbtable` and `query`.
    #[error("Both 'dbtable' and 'query' can not be specified at the same time.")]
    TableAndQuery,
    /// Neither `dbtable` nor `query`.
    #[error("Option 'dbtable' or 'query' is required.")]
    NoTableOrQuery,
    /// An empty `dbtable` or `query`.
    #[error("Option `{0}` can not be empty.")]
    Empty(&'static str),
    /// A `driver` other than PostgreSQL's. Spark's text is the class name.
    #[error("{0}")]
    Driver(String),
    /// A URL the PostgreSQL driver does not take.
    #[error(transparent)]
    Url(#[from] url::UrlError),
    /// A number or boolean that does not parse.
    #[error("For input string: \"{0}\"")]
    Input(String),
    /// Some of the four partitioning options.
    #[error(
        "requirement failed: When reading JDBC data sources, users need to specify all or none for the following \
         options: 'partitionColumn', 'lowerBound', 'upperBound', and 'numPartitions'"
    )]
    Partitioning,
    /// `query` with `partitionColumn`.
    #[error(
        "requirement failed: \nOptions 'query' and 'partitionColumn' can not be specified together.\n\
         Please define the query using `dbtable` option instead and make sure to qualify\n\
         the partition columns using the supplied subquery alias to resolve any ambiguity.\n\
         Example :\n\
         spark.read.format(\"jdbc\")\n  \
         .option(\"url\", jdbcUrl)\n  \
         .option(\"dbtable\", \"(select c1, c2 from t1) as subq\")\n  \
         .option(\"partitionColumn\", \"c1\")\n  \
         .option(\"lowerBound\", \"1\")\n  \
         .option(\"upperBound\", \"100\")\n  \
         .option(\"numPartitions\", \"3\")\n  \
         .load()\n     "
    )]
    QueryPartitioning,
    /// A `batchsize` below one.
    #[error(
        "requirement failed: Invalid value `{0}` for parameter `batchsize`. The minimum value is 1."
    )]
    BatchSize(i32),
    /// An unknown `isolationLevel`.
    #[error(
        "Invalid value `{0}` for parameter `isolationLevel`. This can be `NONE`, `READ_UNCOMMITTED`, \
         `READ_COMMITTED`, `REPEATABLE_READ` or `SERIALIZABLE`."
    )]
    Isolation(String),
    /// A `hint` that is not one comment.
    #[error(
        "requirement failed: Invalid value `{0}` for option `hint`. It should start with `/*+ ` and end with ` */`."
    )]
    Hint(String),
    /// An option Spark takes and Krishiv does not: Kerberos, connection providers and
    /// `customSchema`.
    #[error("the JDBC option '{0}' is not supported")]
    Unsupported(&'static str),
}

/// Java's `Integer.parseInt`.
pub(crate) fn int(text: &str) -> Result<i32, OptionError> {
    let wrong = || OptionError::Input(text.to_owned());
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if digits.is_empty() {
        return Err(wrong());
    }
    let mut value: i64 = 0;
    for c in digits.chars() {
        let digit = java::digit(c).ok_or_else(wrong)?;
        value = value * 10 + i64::from(digit);
        if value > i64::from(i32::MAX) + 1 {
            return Err(wrong());
        }
    }
    i32::try_from(if negative { -value } else { value }).map_err(|_| wrong())
}

/// Scala's `toBoolean`: `true` or `false` in any case.
pub(crate) fn boolean(text: &str) -> Result<bool, OptionError> {
    let upper = || text.chars().flat_map(char::to_uppercase);
    if upper().eq("TRUE".chars()) {
        Ok(true)
    } else if upper().eq("FALSE".chars()) {
        Ok(false)
    } else {
        Err(OptionError::Input(text.to_owned()))
    }
}

/// Java's `String.trim`: every character up to the space.
fn trim(text: &str) -> &str {
    text.trim_matches(|c| c <= ' ')
}

/// `query` as 4.1 and later keep it: trimmed, without the `;`s at its end or before a last line terminator.
fn strip_semicolons(query: &str) -> String {
    let query = trim(query);
    let end = query
        .strip_suffix(['\u{85}', '\u{2028}', '\u{2029}'])
        .map_or(query.len(), str::len);
    let (body, terminator) = query.split_at(end);
    format!("{}{terminator}", body.trim_end_matches(';'))
}

impl Options {
    /// The read of one table by its exact names, with every option at its default. `url` stays
    /// empty: the caller knows the server.
    #[must_use]
    pub fn table(schema: &str, table: &str) -> Self {
        Self {
            url: String::new(),
            source: Source::Table(format!("{}.{}", quote(schema), quote(table))),
            partition_column: None,
            num_partitions: None,
            query_timeout: 0,
            fetch_size: 0,
            push_down_predicate: true,
            prefer_timestamp_ntz: false,
            prefer_timestamp_nanos: false,
            prepare_query: String::new(),
            hint: String::new(),
            session_init_statement: None,
        }
    }

    /// Checks the options of a read. Names match in any case, and of two spellings of a name the last wins.
    ///
    /// # Errors
    ///
    /// The first wrong option in Spark's order; then an option Krishiv refuses.
    pub fn parse<'a>(
        given: impl IntoIterator<Item = (&'a str, &'a str)>,
        release: Release,
    ) -> Result<Self, OptionError> {
        let given: BTreeMap<String, &str> = given
            .into_iter()
            .map(|(k, v)| (k.to_lowercase(), v))
            .collect();
        let get = |name: &str| given.get(&name.to_lowercase()).copied();
        let flag = |name: &str, default: bool| get(name).map_or(Ok(default), boolean);

        let url = get("url").ok_or(OptionError::NoUrl)?;
        let source = match (get("dbtable"), get("query")) {
            (Some(_), Some(_)) => return Err(OptionError::TableAndQuery),
            (None, None) => return Err(OptionError::NoTableOrQuery),
            (Some(""), None) => return Err(OptionError::Empty("dbtable")),
            (Some(table), None) => Source::Table(trim(table).to_owned()),
            (None, Some("")) => return Err(OptionError::Empty("query")),
            (None, Some(query)) if release >= Release::V4_1 => {
                Source::Query(strip_semicolons(query))
            }
            (None, Some(query)) => Source::Query(query.to_owned()),
        };
        let served = dialect::of(url).map(Dialect::database);
        match (get("driver"), served) {
            (Some(name), _) => {
                let Some((_, database)) = DRIVERS.iter().find(|(class, _)| *class == name) else {
                    return Err(OptionError::Driver(name.to_owned()));
                };
                // The named driver refuses another database's URL.
                if served.is_some_and(|served| served != *database) {
                    return Err(url::UrlError::NotAccepted.into());
                }
            }
            // Spark asks the registered drivers for one that takes the URL.
            (None, Some(Database::PostgreSql) | None) => {
                if let Err(e @ url::UrlError::NotAccepted) =
                    url::resolve(url, &url::Properties::default(), "")
                {
                    return Err(e.into());
                }
            }
            (None, Some(_)) => {}
        }
        let num_partitions = get("numPartitions").map(int).transpose()?;
        let query_timeout = get("queryTimeout").map_or(Ok(0), int)?;
        let partition_column = match (get("partitionColumn"), get("lowerBound"), get("upperBound"))
        {
            (None, None, None) => None,
            (Some(name), Some(lower), Some(upper)) if num_partitions.is_some() => {
                Some(PartitionColumn {
                    name: name.to_owned(),
                    lower: lower.to_owned(),
                    upper: upper.to_owned(),
                })
            }
            _ => return Err(OptionError::Partitioning),
        };
        if partition_column.is_some() && matches!(source, Source::Query(_)) {
            return Err(OptionError::QueryPartitioning);
        }
        let fetch_size = get("fetchsize").map_or(Ok(0), int)?;
        // The write options are checked on a read too.
        flag("truncate", false)?;
        flag("cascadeTruncate", false)?;
        let batch_size = get("batchsize").map_or(Ok(1000), int)?;
        if batch_size < 1 {
            return Err(OptionError::BatchSize(batch_size));
        }
        if let Some(level) = get("isolationLevel") {
            let known = [
                "NONE",
                "READ_UNCOMMITTED",
                "READ_COMMITTED",
                "REPEATABLE_READ",
                "SERIALIZABLE",
            ];
            if !known.contains(&level) {
                return Err(OptionError::Isolation(level.to_owned()));
            }
        }
        let push_down_predicate = flag("pushDownPredicate", true)?;
        for name in [
            "pushDownAggregate",
            "pushDownLimit",
            "pushDownOffset",
            "pushDownTableSample",
        ] {
            flag(name, true)?;
        }
        if release >= Release::V4_1 {
            flag("pushDownJoin", true)?;
        }
        let refresh_krb5 = flag("refreshKrb5Config", false)?;
        let prefer_timestamp_ntz = flag("preferTimestampNTZ", false)?;
        let prefer_timestamp_nanos =
            release >= Release::V4_3 && flag("preferTimestampNanos", false)?;
        let hint = match get("hint") {
            Some(hint) if hint.len() >= 7 && hint.starts_with("/*+ ") && hint.ends_with(" */") => {
                format!("{hint} ")
            }
            Some(hint) => return Err(OptionError::Hint(hint.to_owned())),
            None => String::new(),
        };
        for name in ["keytab", "principal", "connectionProvider", "customSchema"] {
            if get(name).is_some() {
                return Err(OptionError::Unsupported(name));
            }
        }
        if refresh_krb5 {
            return Err(OptionError::Unsupported("refreshKrb5Config"));
        }
        Ok(Self {
            url: url.to_owned(),
            source,
            partition_column,
            num_partitions,
            query_timeout,
            fetch_size,
            push_down_predicate,
            prefer_timestamp_ntz,
            prefer_timestamp_nanos,
            prepare_query: get("prepareQuery").map_or_else(String::new, |q| format!("{q} ")),
            hint,
            session_init_statement: get("sessionInitStatement").map(str::to_owned),
        })
    }
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;
