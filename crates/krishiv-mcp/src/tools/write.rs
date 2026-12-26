// SPDX-License-Identifier: Apache-2.0
//! `run_write`, the one tool that changes data (ADR 0025 decision 4): off unless the server turns it
//! on, `INSERT INTO` and `CREATE TABLE ... AS SELECT` only, and in two calls. The first answers with
//! the plan and a token; the second, with the same statement and that token, runs it.
//!
//! The write runs as the caller, in a session under the caller's normal access policy: this module
//! decides nothing about who may write what. Tokens are kept in memory, per caller, so after a
//! restart, or when another server answers, the caller asks for the plan again.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::{Mutex, PoisonError};

use super::*;
use crate::gate::{check_write, check_write_analysis};

/// The name of the write tool.
pub const TOOL_NAME: &str = "run_write";

/// How long a plan can be confirmed.
const CONFIRM_WITHIN: Duration = Duration::from_secs(5 * 60);

/// How many plans of one caller wait for a confirmation; the oldest goes first.
const MOST_PENDING: usize = 16;

/// The longest statement: every waiting plan keeps its text.
const MAX_SQL_BYTES: usize = 64 * 1024;

const NOT_TAKEN: &str = "run_write takes one INSERT INTO or CREATE TABLE ... AS SELECT statement \
     (no OVERWRITE, REPLACE, schema evolution, TEMPORARY, EXTERNAL or LOCATION)";

/// The tool's name, description and input schema.
#[must_use]
pub fn definition() -> (&'static str, String, Map<String, Value>) {
    let doc = format!(
        "Writes to a table: one INSERT INTO or CREATE TABLE ... AS SELECT statement. Call it with `sql` \
         alone first: nothing is written, and the answer is the plan and a `confirm_token`. Show the plan \
         to the user; when they agree, call it again with the same `sql` and the `confirm_token`, which \
         works once and for {} minutes. {DATA_FRAMING}",
        CONFIRM_WITHIN.as_secs() / 60
    );
    let props = [
        ("sql", "string", "The statement, the same in both calls."),
        (
            "confirm_token",
            "string",
            "The token of the plan the user agreed to. Without it nothing is written.",
        ),
    ];
    (TOOL_NAME, doc, schema(&props, &["sql"]))
}

/// The sessions that may write, and the plans that wait for a confirmation.
pub(super) struct Writes {
    open: SessionSource,
    pending: Mutex<VecDeque<Pending>>,
}

impl std::fmt::Debug for Writes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writes").finish_non_exhaustive()
    }
}

struct Pending {
    token: String,
    sql: String,
    until: Instant,
}

impl Writes {
    /// Keeps `sql` until it is confirmed, and gives its token.
    fn ask(&self, sql: &str, now: Instant) -> Result<String, Answer> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes)
            .map_err(|_| Answer::err("the server has no source of random numbers".to_owned()))?;
        let token = bytes.iter().fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        pending.retain(|p| now < p.until);
        if pending.len() >= MOST_PENDING {
            pending.pop_front();
        }
        pending.push_back(Pending {
            token: token.clone(),
            sql: sql.to_owned(),
            until: now + CONFIRM_WITHIN,
        });
        Ok(token)
    }

    /// Whether `token` confirms `sql` now. The token is used up, whatever the answer.
    fn confirm(&self, token: &str, sql: &str, now: Instant) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let at = pending.iter().position(|p| p.token == token);
        at.and_then(|at| pending.remove(at))
            .is_some_and(|p| p.sql == sql && now < p.until)
    }
}

/// How far a call got, for the answer when its time runs out.
enum Step {
    /// Nothing was written.
    Before,
    /// The statement was started.
    Writing,
}

fn not_run(answer: Answer) -> Answer {
    Answer {
        not_run: true,
        ..answer
    }
}

impl Tools {
    /// Adds `run_write`, whose every call runs in a session of its own from `source`. The session's
    /// policy is what the caller may read and write.
    #[must_use]
    pub fn with_writes(mut self, source: SessionSource) -> Self {
        self.writes = Some(Writes {
            open: source,
            pending: Mutex::default(),
        });
        self
    }

    pub(super) async fn run_write(
        &self,
        writes: &Writes,
        args: &Map<String, Value>,
    ) -> Result<Answer, Answer> {
        check_args(args, &["sql", "confirm_token"])?;
        let sql = str_arg(args, "sql")?.ok_or_else(|| arg_err("`sql` is required".to_owned()))?;
        let token = str_arg(args, "confirm_token")?;
        if sql.len() > MAX_SQL_BYTES {
            return Err(not_run(arg_err(format!(
                "`sql` is longer than {MAX_SQL_BYTES} bytes"
            ))));
        }
        match check_write(sql) {
            Ok(true) => {}
            Ok(false) => return Err(not_run(arg_err(NOT_TAKEN.to_owned()))),
            Err(e) => return Err(not_run(self.error_answer(&e, sql))),
        }
        let _permit = self.slot().await?;
        // After the wait: a call the full queue refused can be sent again with its token.
        if let Some(token) = token
            && !writes.confirm(token, sql, Instant::now())
        {
            return Err(not_run(arg_err(
                "`confirm_token` does not confirm this statement: it was used, it expired, or it is of \
                 another statement. Call run_write with `sql` alone for a new plan and token"
                    .to_owned(),
            )));
        }

        let id = format!("q{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let started = Instant::now();
        let step = Mutex::new(Step::Before);
        let work = self.write_or_plan(writes, sql, token.is_some(), &step);
        let result = match Duration::try_from_secs_f64(self.config.max_seconds) {
            Ok(limit) => tokio::time::timeout(limit, Box::pin(work)).await,
            Err(_) => Ok(Box::pin(work).await),
        };
        let writing = matches!(
            *step.lock().unwrap_or_else(PoisonError::into_inner),
            Step::Writing
        );
        let answer = match result {
            Ok(Ok(answer)) => answer,
            Ok(Err(e)) => {
                let source = ErrorSource {
                    text: sql,
                    first_line: 1,
                };
                Answer {
                    not_run: !writing,
                    ..Answer::err(render_error(&e, Some(&source), Some(&id)))
                }
            }
            Err(_) if writing => Answer::err(format!(
                "-- the write ran past the time limit ({}s). It may or may not have been committed: read \
                 the table before you try again\n",
                self.config.max_seconds
            )),
            Err(_) => not_run(Answer::err(format!(
                "-- the statement ran past the time limit ({}s) before the write started: nothing was \
                 written\n",
                self.config.max_seconds
            ))),
        };
        // A plan is no run: it is left out of the history.
        if token.is_some() {
            self.record(&id, started, !answer.is_error, sql);
        }
        Ok(answer)
    }

    /// Checks `sql` in a new session, then runs it when it is `confirmed`, or answers with its plan.
    async fn write_or_plan(
        &self,
        writes: &Writes,
        sql: &str,
        confirmed: bool,
        step: &Mutex<Step>,
    ) -> Result<Answer, KrishivError> {
        let session = (writes.open)()?;
        // As for a read: `${env:NAME}` would show the server's environment.
        if session.substitutes_variables() {
            session
                .conf()
                .set("spark.sql.variable.substitute", "false")?;
        }
        if !check_write_analysis(&session, sql).await? {
            return Ok(not_run(arg_err(NOT_TAKEN.to_owned())));
        }
        let max_cost = self.sessions.as_ref().and_then(|s| s.max_cost);
        let estimate = if confirmed && max_cost.is_none() {
            None
        } else {
            session.estimate_sql(sql).await?
        };
        if let Some(max) = max_cost
            && let Some(cost) = estimate.as_ref().and_then(|e| e.scan_bytes)
            && cost > max
        {
            return Err(KrishivMcpCostLimit {
                cost: cost.to_string(),
                max_cost: max.to_string(),
            }
            .into());
        }
        if confirmed {
            *step.lock().unwrap_or_else(PoisonError::into_inner) = Step::Writing;
            session.sql(sql).await?.collect().await?;
            return Ok(Answer::ok("-- the write is done\n".to_owned()));
        }

        // Only the source query has a plan: the write itself is checked when it runs.
        let Some(estimate) = estimate else {
            return Ok(not_run(arg_err(NOT_TAKEN.to_owned())));
        };
        let known = |n: Option<u64>| n.map_or_else(|| "unknown".to_owned(), |n| n.to_string());
        let plan = format!(
            "the query whose rows are written (estimated rows: {}, bytes scanned: {}):\n{}",
            known(estimate.rows),
            known(estimate.scan_bytes),
            estimate.plan.join("\n")
        );
        let token = match writes.ask(sql, Instant::now()) {
            Ok(token) => token,
            Err(answer) => return Ok(not_run(answer)),
        };
        let minutes = CONFIRM_WITHIN.as_secs() / 60;
        Ok(Answer {
            not_run: true,
            structured: Some(serde_json::json!({"confirm_token": token, "plan": plan})),
            ..Answer::ok(format!(
                "-- nothing was written. The plan:\n{plan}\n-- to run it, call run_write again with the \
                 same `sql` and confirm_token `{token}` (once, within {minutes} minutes)\n"
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writes() -> Writes {
        Writes {
            open: Arc::new(|| unreachable!("no session is opened")),
            pending: Mutex::default(),
        }
    }

    #[test]
    fn a_token_confirms_its_statement_once_and_for_a_short_time() {
        let (writes, now) = (writes(), Instant::now());
        let token = writes.ask("a", now).unwrap();
        assert_eq!(token.len(), 32);
        assert!(writes.confirm(&token, "a", now));
        assert!(!writes.confirm(&token, "a", now), "used");

        let token = writes.ask("a", now).unwrap();
        assert!(!writes.confirm(&token, "b", now), "another statement");
        assert!(
            !writes.confirm(&token, "a", now),
            "used up by the wrong call"
        );

        let token = writes.ask("a", now).unwrap();
        assert!(
            !writes.confirm(&token, "a", now + CONFIRM_WITHIN),
            "expired"
        );
        assert!(!writes.confirm("", "a", now));
    }

    #[test]
    fn the_oldest_plan_goes_first() {
        let (writes, now) = (writes(), Instant::now());
        let tokens: Vec<_> = (0..=MOST_PENDING)
            .map(|_| writes.ask("a", now).unwrap())
            .collect();
        assert!(!writes.confirm(&tokens[0], "a", now));
        assert!(writes.confirm(&tokens[1], "a", now));
        assert!(writes.confirm(&tokens[MOST_PENDING], "a", now));
    }

    #[test]
    fn only_a_plain_insert_or_a_new_table_from_a_query_is_taken() {
        for sql in [
            "INSERT INTO t SELECT 1",
            "INSERT INTO t (a) VALUES (1);",
            "WITH q AS (SELECT 1 a) INSERT INTO t SELECT a FROM q",
            "CREATE TABLE t AS SELECT 1 a",
            "CREATE TABLE IF NOT EXISTS t USING parquet AS SELECT 1 a",
        ] {
            assert!(check_write(sql).unwrap(), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "EXPLAIN ANALYZE INSERT INTO t SELECT 1",
            "INSERT OVERWRITE t SELECT 1",
            "INSERT INTO t REPLACE WHERE a = 1 SELECT 1 a",
            "FROM s INSERT INTO t SELECT a INSERT INTO u SELECT a",
            "CREATE TABLE t (a INT)",
            "CREATE OR REPLACE TABLE t AS SELECT 1 a",
            "CREATE TABLE t USING parquet LOCATION '/x' AS SELECT 1 a",
            "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
            "DELETE FROM t",
            "UPDATE t SET a = 1",
            "DROP TABLE t",
            "TRUNCATE TABLE t",
            "SET a.b = 1",
        ] {
            assert!(!check_write(sql).unwrap(), "{sql}");
        }
        assert!(check_write("INSERT INTO t SELECT 1; DROP TABLE t").is_err());
    }
}
