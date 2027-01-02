// SPDX-License-Identifier: Apache-2.0
//! The append commit loop (P3-T027, PR-36a; design note
//! `P3-T026-T027-iceberg-scan-and-commit.md` §7, Tier U): [`commit_append`]
//! sends the attempts [`prepare_attempt`](super::append::prepare_attempt) builds through a [`CommitTable`]
//! until one is known to be in the table, the retry budget runs out, or the
//! write fails.
//!
//! - **Never retried blind** (§7.2.1). A request whose outcome is unknown may
//!   still land, so it is followed by a probe (`load` with `snapshots=all`,
//!   immediately and then `commit.status-check.num-retries` more times with
//!   backoff): this write's snapshot id or `krishiv.write-id` in the table's
//!   snapshots means committed; the branch moved off the attempt's base with
//!   neither found means "not applied", final, and the write is rebased; the
//!   branch still at the base means the same attempt (same snapshot id, base
//!   and manifest list) is resent. At most one request of a write can apply:
//!   all carry one snapshot id, and each asserts its base.
//! - **Own-key search first** (§7.3 step 1). Every conflict refreshes the
//!   table and looks for this write's snapshot before rebasing, which closes
//!   "lost response, then 409" and "duplicated request, then 409". A 409 is
//!   known for its request, not for the write: until that search has run on
//!   a successful load the write is unresolved, so a refresh that keeps
//!   failing or runs into the total timeout ends
//!   `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` and deletes nothing (R:B1).
//! - **Per-request outcomes** (§7.2). A failure is "known" only as the answer
//!   to an attempt's first request; once a request of an attempt was unknown,
//!   later answers to it say nothing about that request. An attempt left
//!   behind while still unresolved (a stale answer to a resend, the branch
//!   never moved) stays unresolved until a later load shows the branch off its
//!   base.
//! - **Rebase** (§7.3 steps 4a.0, 4a.1, 4a.3): an append validates nothing; it
//!   keeps its manifests (reset to unassigned by [`prepare_attempt`](super::append::prepare_attempt)) and
//!   recomputes the list, sequence number, totals, v3 row ids and timestamp
//!   against the refreshed table. Across a v2 → v3 upgrade it takes the v3
//!   lineage fields; any other change of format version, or a replaced table
//!   (another UUID), is `KRISHIV_ICEBERG_COMMIT_CONFLICT`. A divergence
//!   toward refusal: Java reuses its manifests across any upgrade
//!   (apache-iceberg 1.12.0 `FastAppend.apply`, `SnapshotProducer.apply`),
//!   v1 → v2 and v1 → v3 included.
//! - **Validation** (§7.3 steps 2 and 3, PR-36b): [`commit_validated`] runs a
//!   [`Validation`] (`validate.rs`) on every rebase, after the own-key search
//!   and the format and UUID checks, before the next attempt is built; a check
//!   that fires is `KRISHIV_ICEBERG_COMMIT_CONFLICT` naming the intervening
//!   snapshot and the check, with §7.4's cleanup. [`commit_append`] passes
//!   [`Validation::none`] and walks nothing. A validation with an explicit
//!   [`Validation::start`] (INSERT OVERWRITE) validates from there, before the
//!   first attempt too. An overwrite whose row filter matches a data file in
//!   part (`filter.rs`) ends as a conflict (check `rows to delete`).
//! - **Budget**, Iceberg's table properties and defaults (apache-iceberg
//!   1.12.0 `TableProperties`): `COMMIT_NUM_RETRIES` (4: five requests, resends
//!   and new attempts alike), `COMMIT_MIN_RETRY_WAIT_MS` (100),
//!   `COMMIT_MAX_RETRY_WAIT_MS` (60 s), `COMMIT_TOTAL_RETRY_TIME_MS` (30 min,
//!   probe waits included), `COMMIT_NUM_STATUS_CHECKS` (3),
//!   `COMMIT_STATUS_CHECKS_MIN_WAIT_MS` (1 s), `COMMIT_STATUS_CHECKS_MAX_WAIT_MS`
//!   (60 s). Waits are Java's `Tasks.runTaskWithRetry` backoff: after the n-th
//!   failure `min(min-wait * 2^(n-1), max-wait)` plus a jitter below a tenth of
//!   it. The total time counts from the first request. Once
//!   `COMMIT_TOTAL_RETRY_TIME_MS` has passed, a probe or refresh wait ends the
//!   budget, and so does the retry wait after any request but the first: a
//!   first failure after the timeout is still retried once, as Java's
//!   `Tasks.runTaskWithRetry` (`durationMs > maxDurationMs && attempt > 1`;
//!   review N1, read in apache-iceberg 1.12.0). A property
//!   that is not a number is `KRISHIV_UNSUPPORTED_FEATURE` (Java:
//!   `NumberFormatException`), before any request.
//! - **Outcomes and cleanup** (§7.4): committed → the table's new metadata;
//!   the manifest lists (and statistics files) of every other attempt and the manifests the found
//!   snapshot does not list are deleted (this write's new manifests a listed
//!   merged manifest absorbed, and merged manifests of an attempt that did
//!   not commit, `merge.rs`), never a data file and never a base manifest. Every outcome known
//!   and none applied → everything the write produced is deleted (data files,
//!   new and merged manifests, lists) and the error is `KRISHIV_ICEBERG_COMMIT_FAILED` when
//!   the budget ran out, else the failure itself. Known, none applied, but
//!   some request of the write once had an unknown answer → the same error,
//!   and **nothing is deleted**: an attempt settled as "not applied" because
//!   the branch left its base still lands if another writer rolls the branch
//!   back to that base, so its files must exist (review-1 pass 2, P1; Java
//!   never cleans up after an unknown outcome either). The error then says
//!   the files were kept (`<files>`), except a plain failure
//!   ([`CommitOutcome::Failed`] or a local error), which is returned as is.
//!   A [`CommitOutcome::Refused`] is final (ADR 0075 A point 8): the write's
//!   key is looked for once, then the write stops with
//!   `KRISHIV_ICEBERG_COMMIT_REFUSED`, or, when any request of the write had
//!   an unknown answer, as state unknown naming the refusal.
//!   The error can still be wrong in that schedule (`FAILED`, then the rows
//!   appear): the accepted remainder. Any outcome unresolved →
//!   `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` (40003) and **nothing is deleted**:
//!   a late request would otherwise reference deleted files.
//!
//! - **Statistics** (PR-54b, `statistics_file.rs`): an attempt's
//!   `set-statistics` and its Puffin file are rebuilt with the attempt (a
//!   resend repeats them); the statistics files are cleaned up as the lists
//!   are (kept when the committed metadata names them). Any known refusal
//!   ([`CommitOutcome::Failed`] to an attempt's first request, a 403 or 404, or
//!   a refused update: one extra request on a failure that was fatal anyway)
//!   of a request carrying `set-statistics` is resent once without it, the
//!   statistics dropped for the rest of the write (counted as skipped), so a
//!   catalog that does not take the update never fails the data commit. A
//!   [`CommitOutcome::Refused`] is about the write, not the update: no resend.
//!
//! This differs from Java, which never resends and throws
//! `CommitStateUnknownException` once its status check gives up (R:B2).
//! A resend repeats the attempt exactly, `timestamp-ms` included.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Snapshot, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivIcebergCommitConflict, KrishivIcebergCommitFailed,
    KrishivIcebergCommitRefused, KrishivIcebergCommitStateUnknown,
    KrishivIcebergOverwritePartialFile, KrishivUnsupportedFeature,
};

use super::append::{
    Attempt, NewManifests, WRITE_ID_PROP, WriteIds, carries_key, check_ingest_streams,
    held_ingest_mark, prepare,
};
use super::filter::FilterError;
use super::scan::{read_manifest_files, snapshot_refs};
use super::statistics_file::skipped;
use super::storage::delete_or_warn;
use super::validate::{Validation, validate};

/// The check named by a conflict whose overwrite found a file to remove no
/// longer live (Java's `failMissingDeletePaths`).
pub(crate) const CHECK_MISSING: &str = "files to delete";
/// The check of a metadata-only DELETE whose row filter matches a file a
/// concurrent commit added only in part.
pub(crate) const CHECK_PARTIAL: &str = "files matched in part";
/// The check of a write validated from a snapshot of its ref whose ref is gone from the table: a
/// retry would create the ref again, from another lineage.
pub(crate) const CHECK_REF_DROPPED: &str = "ref dropped";
/// The check of a write that is only right for the snapshot it was derived from
/// ([`Validation::pinned_head`]).
pub(crate) const CHECK_HEAD_MOVED: &str = "current snapshot";

/// Java's `TableProperties.COMMIT_NUM_RETRIES`.
const COMMIT_NUM_RETRIES: &str = "commit.retry.num-retries";
/// Java's `TableProperties.COMMIT_MIN_RETRY_WAIT_MS`.
const COMMIT_MIN_RETRY_WAIT_MS: &str = "commit.retry.min-wait-ms";
/// Java's `TableProperties.COMMIT_MAX_RETRY_WAIT_MS`.
const COMMIT_MAX_RETRY_WAIT_MS: &str = "commit.retry.max-wait-ms";
/// Java's `TableProperties.COMMIT_TOTAL_RETRY_TIME_MS`.
const COMMIT_TOTAL_RETRY_TIME_MS: &str = "commit.retry.total-timeout-ms";
/// Java's `TableProperties.COMMIT_NUM_STATUS_CHECKS`.
const COMMIT_NUM_STATUS_CHECKS: &str = "commit.status-check.num-retries";
/// Java's `TableProperties.COMMIT_STATUS_CHECKS_MIN_WAIT_MS`.
const COMMIT_STATUS_CHECKS_MIN_WAIT_MS: &str = "commit.status-check.min-wait-ms";
/// Java's `TableProperties.COMMIT_STATUS_CHECKS_MAX_WAIT_MS`.
const COMMIT_STATUS_CHECKS_MAX_WAIT_MS: &str = "commit.status-check.max-wait-ms";

/// What one commit request came to. An implementation maps its transport's
/// answers onto these (design note §7.2, Java's `ErrorHandlers`, R:M4); for
/// REST:
///
/// | Response | Outcome |
/// |---|---|
/// | 200 | [`Committed`](Self::Committed), the response's metadata |
/// | any 4xx with a `krishiv_error_class` and another `type` than `CommitFailedException` (checked before the rows below) | [`Refused`](Self::Refused) |
/// | 409 `CommitFailedException` | [`Conflict`](Self::Conflict) `{ stale: false }` |
/// | 400 or 409 *stale* (sequence number, `first-row-id` or `timestamp-ms` behind the table) | [`Conflict`](Self::Conflict) `{ stale: true }` |
/// | 400 *duplicate snapshot id* | [`Unknown`](Self::Unknown): probably committed, never "failed" |
/// | 500, 502, 503, 504, a timeout, a reset after the body was sent | [`Unknown`](Self::Unknown) |
/// | 401, 403 (after one token refresh and resend), 404, 422, other 4xx | [`Failed`](Self::Failed) |
///
/// The loop, not the implementation, decides that a `Failed` answer to a
/// resend is still unknown (§7.2's per-request rule).
#[derive(Debug)]
pub(crate) enum CommitOutcome {
    /// Applied; the table's new metadata.
    Committed(Box<TableMetadata>),
    /// Not applied: a requirement failed.
    Conflict {
        /// The request was behind the table (a commit on another branch).
        stale: bool,
        /// The catalog's `krishiv_error_class`, for the last error's text.
        class: Option<String>,
    },
    /// It may have been applied; why the answer says nothing.
    Unknown(String),
    /// The catalog decided against this write and said why (a lost lease, a
    /// quota): final, never sent again (ADR 0075 A point 8).
    Refused {
        /// The catalog's `krishiv_error_class` as sent; it need not be in the
        /// engine's registry.
        class: String,
        /// The HTTP status.
        status: u16,
    },
    /// Refused without a class.
    Failed(KrishivError),
}

/// The error of a [`CommitOutcome::Refused`] to a commit to `table`.
pub(crate) fn refused_error(table: String, class: String, status: u16) -> KrishivError {
    KrishivIcebergCommitRefused {
        table,
        catalog_class: class,
        status: status.to_string(),
    }
    .into()
}

/// A catalog's commit endpoint for one table (design note §7.2: Krishiv's,
/// as iceberg-rust 0.11 cannot send a commit Krishiv built).
#[async_trait]
pub(crate) trait CommitTable: Send + Sync {
    /// The table's name, for messages.
    fn name(&self) -> String;

    /// Sends one request: `requirements` checked and `updates` applied
    /// atomically ([`CommitOutcome`] has the status mapping).
    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome;

    /// Loads the table's current metadata; `all_snapshots` asks for every
    /// snapshot (REST `snapshots=all`), not only those refs point at.
    ///
    /// # Errors
    /// The load's failure; the loop counts it as "still unknown" and asks again, except for
    /// `KRISHIV_UNSUPPORTED_FEATURE` and `KRISHIV_CATALOG_TABLE_UNSUPPORTED`: the table was read and may not be
    /// written, so no request follows.
    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError>;

    /// [`Self::load`] with the answer's `metadata-location`, `None` when it names none (the
    /// deleting procedures check the answer against that file, design 36e §4).
    ///
    /// # Errors
    /// As [`Self::load`].
    async fn load_located(
        &self,
        all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        Ok((self.load(all_snapshots).await?, None))
    }
}

/// Time for the loop, injected so simulations run on virtual time.
#[async_trait]
pub(crate) trait CommitClock: Send + Sync {
    /// Milliseconds since the epoch (the attempts' `timestamp-ms`, the
    /// total timeout).
    fn now_ms(&self) -> i64;

    /// Waits `wait`.
    async fn sleep(&self, wait: Duration);

    /// A uniformly random number of milliseconds in `[0, bound)`; `bound` is
    /// at least 1.
    fn jitter_ms(&self, bound: u64) -> u64;
}

/// What the loop reads and writes through.
#[derive(Clone, Copy)]
pub(crate) struct CommitContext<'a> {
    /// The table's file access (manifest lists written, files deleted).
    pub(crate) io: &'a FileIO,
    /// Time.
    pub(crate) clock: &'a dyn CommitClock,
    /// `krishiv.catalog.maxMetadataBytes`, for the manifest lists read.
    pub(crate) max_metadata_bytes: u64,
}

/// Commits the append `new` (its manifests written against `base`, the
/// table as the write pinned it, S0) to the branch `ids.branch` of `table`
/// (module docs).
///
/// # Errors
/// `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` when any request's outcome is
/// unresolved at the end (nothing deleted); otherwise, with everything the
/// write produced deleted unless some request ever had an unknown answer
/// (then nothing is deleted, module docs): `KRISHIV_ICEBERG_COMMIT_FAILED` when every request
/// was a known "not applied" and the budget ran out,
/// `KRISHIV_ICEBERG_COMMIT_CONFLICT` for a format-version change other than
/// v2 → v3 or a replaced table, `KRISHIV_UNSUPPORTED_FEATURE` for a commit
/// property that is not a number, a failure answered to an attempt's first
/// request, `KRISHIV_ICEBERG_COMMIT_REFUSED` for a refusal with a class (state
/// unknown instead once any request had an unknown answer), or [`prepare_attempt`](super::append::prepare_attempt)'s errors. A refresh after a conflict that
/// never succeeds is `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN`.
///
/// # Cancellation
/// Dropping the future once it has been polled past its first
/// [`CommitTable::commit`] call is an **unknown outcome** (R:S4): a request
/// may be in flight and still land. Nothing is deleted here, and the caller
/// must not delete the write's data files or manifests either (`sink.rs`
/// disarms its guard before calling this). Only a drop before the first
/// request says nothing was applied. A returned error other than
/// `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` says no request is in the table
/// now; one that had an unknown answer can still land later if the branch
/// returns to its base (module docs), so its files are kept.
pub(crate) async fn commit_append(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    base: &TableMetadata,
    new: &mut NewManifests,
    ids: WriteIds<'_>,
) -> Result<TableMetadata, KrishivError> {
    commit_validated(table, cx, base, new, ids, &Validation::none()).await
}

/// [`commit_append`] validating `validation` on every rebase (design note
/// §7.3 steps 2 and 3, `validate.rs`), after the own-key search and the
/// format and UUID checks, before the next attempt is built. A check that
/// fires ends the loop with `KRISHIV_ICEBERG_COMMIT_CONFLICT` naming the
/// intervening snapshot, the check and Java's message, and the §7.4 cleanup
/// of a conflict follows. [`Validation::none`] is [`commit_append`].
///
/// S0, where validation starts, is `base`'s head of the branch: `base` must
/// be the metadata the write read when it was planned, never a refreshed
/// one, or the validated window shrinks silently (review nit 7).
///
/// # Errors
/// As [`commit_append`]; a validation read that fails ends the write with
/// its error, cleaned up as any other error: the files removed when every
/// request's outcome is known, kept after an unknown answer, and
/// `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` while an attempt is unresolved.
///
/// # Cancellation
/// As [`commit_append`].
pub(crate) async fn commit_validated(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    base: &TableMetadata,
    new: &mut NewManifests,
    ids: WriteIds<'_>,
    validation: &Validation,
) -> Result<TableMetadata, KrishivError> {
    let budget = match Budget::from_properties(base.properties()) {
        Ok(b) => b,
        Err(e) => {
            delete_all(cx.io, new, &[]).await;
            return Err(e);
        }
    };
    let makes_branch = makes_branch(base, ids.branch, validation);
    let mut run = Loop {
        table,
        cx,
        ids,
        snapshot_id: new.snapshot_id,
        budget,
        start_ms: cx.clock.now_ms(),
        s0_version: base.format_version(),
        s0_uuid: base.uuid().to_string(),
        position_delete_file: new.position_delete_file.clone(),
        schema_last_column_id: new.schema_last_column_id,
        s0: validation
            .start
            .unwrap_or_else(|| write_head(base, ids.branch, makes_branch)),
        makes_branch,
        validation,
        requests: 0,
        lists: Vec::new(),
        unresolved: Vec::new(),
        searching: false,
        ever_unknown: false,
        attempt_version: base.format_version(),
        attempt_sequence: base.last_sequence_number(),
        attempt_snapshots: staged_base(&ids, base),
        last_answer: String::new(),
    };
    match run.drive(base.clone(), new).await {
        Ok(m) => {
            run.clean_committed(&m, new).await;
            Ok(m)
        }
        Err(end) => Err(run.finish(end, new).await),
    }
}

/// Whether a load failed because the table it read may not be written ([`CommitTable::load`]).
fn may_not_write(e: &KrishivError) -> bool {
    matches!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature | ErrorClass::KrishivCatalogTableUnsupported
    )
}

/// Why the loop stopped without a commit.
enum End {
    /// The catalog's final refusal ([`CommitOutcome::Refused`]).
    Refused {
        /// The catalog's class.
        class: String,
        /// The HTTP status.
        status: u16,
        /// Why the look for the write's key failed: a copy of the request may
        /// have landed, so nothing may be deleted.
        look_failed: Option<String>,
    },
    /// The budget (requests or time) ran out.
    Exhausted,
    /// A conflict with the table (§7.3), kept apart so that a run with a
    /// request still unresolved names it without the error's "files removed"
    /// text (review nit 4).
    Conflict(Box<KrishivIcebergCommitConflict>),
    /// An overwrite's row filter matches a data file in part (Java's
    /// `ValidationException` at `apply`): deterministic, so not a conflict
    /// (`KRISHIV_ICEBERG_OVERWRITE_PARTIAL_FILE`, SQLSTATE 22000, a data
    /// exception no client retries, where the conflict's 40001 is retried;
    /// review 36b2b M4).
    Partial {
        /// The filter as Java prints it.
        filter: String,
        /// The data file.
        file: String,
    },
    /// The branch's history since an attempt's base is no longer whole, and this write's
    /// snapshot is not in the rest: it may have landed and been expired since.
    HistoryGap(String),
    /// An error; its own request's outcome (if any) known.
    Error(KrishivError),
}

/// What a probe found.
enum Probe {
    /// This write's snapshot is in the table.
    Found(TableMetadata),
    /// The branch moved off the attempt's base and the snapshot is absent.
    Moved(TableMetadata),
    /// Neither: the request may still land.
    StillUnknown,
}

/// An exponential backoff as Java's `Tasks.exponentialBackoff(min, max, _, 2.0)`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    min_ms: u64,
    max_ms: u64,
}

impl Backoff {
    /// The wait after the `n`-th failure (`n` from 1): Java's
    /// `min(min * 2^(n-1), max)` plus `nextInt(max(1, delay * 0.1))`.
    pub(crate) fn wait(self, n: u32, clock: &dyn CommitClock) -> Duration {
        let factor = 1_u64 << n.saturating_sub(1).min(62);
        let delay = self.min_ms.saturating_mul(factor).min(self.max_ms);
        let jitter = clock.jitter_ms((delay / 10).max(1));
        Duration::from_millis(delay.saturating_add(jitter))
    }
}

/// The retry budget, from the table's properties (module docs).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Budget {
    pub(crate) num_retries: u32,
    pub(crate) retry: Backoff,
    pub(crate) total_ms: u64,
    status_checks: u32,
    status: Backoff,
}

impl Budget {
    pub(crate) fn from_properties(props: &HashMap<String, String>) -> Result<Self, KrishivError> {
        let num = |key: &str, default: i64| -> Result<u64, KrishivError> {
            let n = match props.get(key) {
                None => default,
                // No trim: Java's `Integer.parseInt` refuses " 4" (R:N2).
                Some(v) => v.parse::<i64>().map_err(|_| {
                    KrishivError::from(KrishivUnsupportedFeature {
                        feature: format!(
                            "committing to an Iceberg table whose {key} is {v:?}, not a number"
                        ),
                    })
                })?,
            };
            // A negative count retries never and a negative wait waits not
            // at all, as Java's `Tasks`.
            Ok(u64::try_from(n).unwrap_or(0))
        };
        let count = |key: &str, default: i64| {
            num(key, default).map(|n| u32::try_from(n).unwrap_or(u32::MAX))
        };
        Ok(Self {
            num_retries: count(COMMIT_NUM_RETRIES, 4)?,
            retry: Backoff {
                min_ms: num(COMMIT_MIN_RETRY_WAIT_MS, 100)?,
                max_ms: num(COMMIT_MAX_RETRY_WAIT_MS, 60_000)?,
            },
            total_ms: num(COMMIT_TOTAL_RETRY_TIME_MS, 30 * 60 * 1_000)?,
            status_checks: count(COMMIT_NUM_STATUS_CHECKS, 3)?,
            status: Backoff {
                min_ms: num(COMMIT_STATUS_CHECKS_MIN_WAIT_MS, 1_000)?,
                max_ms: num(COMMIT_STATUS_CHECKS_MAX_WAIT_MS, 60_000)?,
            },
        })
    }
}

/// One run of the loop.
struct Loop<'a> {
    table: &'a dyn CommitTable,
    cx: CommitContext<'a>,
    ids: WriteIds<'a>,
    snapshot_id: i64,
    budget: Budget,
    start_ms: i64,
    s0_version: FormatVersion,
    s0_uuid: String,
    /// A position delete file (not a DV) the write adds: a rebase onto a v3
    /// table is refused (a row delta, PR-36c).
    position_delete_file: Option<String>,
    /// [`NewManifests::schema_last_column_id`]: a rebase onto a base whose last column id is
    /// another is refused.
    schema_last_column_id: Option<i32>,
    /// The snapshot the write started from (S0; `None`: no snapshot): its branch's head, or the
    /// current snapshot when the write makes the branch.
    s0: Option<i64>,
    /// Whether the write makes its branch ([`makes_branch`]).
    makes_branch: bool,
    /// What every rebase validates (`validate.rs`).
    validation: &'a Validation,
    /// Requests sent.
    requests: u32,
    /// Every manifest list an attempt wrote.
    lists: Vec<String>,
    /// The bases of attempts with a request whose outcome is unresolved.
    unresolved: Vec<Option<i64>>,
    /// A conflict was answered and the own-key search has not yet run on a
    /// successful load: the write may be in the table (a duplicated request,
    /// R:B1), so it is unresolved until then.
    searching: bool,
    /// Some request of this write had an unknown answer. Never cleared: an
    /// attempt settled as "not applied" because the branch left its base can
    /// still land if another writer rolls the branch back to that base, so a
    /// write that then fails keeps its files (review-1 pass 2, P1).
    ever_unknown: bool,
    /// The format version and the last sequence number of the metadata the current attempt was
    /// built on ([`Self::check_staged`]).
    attempt_version: FormatVersion,
    attempt_sequence: i64,
    /// The snapshots of that metadata, for a staged write only.
    attempt_snapshots: HashSet<i64>,
    /// The last answer that was not a commit, for messages.
    last_answer: String,
}

impl Loop<'_> {
    async fn drive(
        &mut self,
        mut current: TableMetadata,
        new: &mut NewManifests,
    ) -> Result<TableMetadata, End> {
        // A replayed write (the same key) whose first run already landed on this base is final:
        // sending it again would publish its rows twice. Checked before validation, which has no
        // exemption for the write's own first run. No request was sent and the found snapshot is
        // another write's, so nothing this run produced can be in the table: delete it.
        if self.found(&current)?.is_some() {
            delete_all(self.cx.io, new, &[]).await;
            return Ok(current);
        }
        self.check_ingest_mark(new, &current)?;
        self.check_writer(&current)?;
        // An explicit start validates the first attempt too (Java's
        // `validate` runs on every `apply`); S0 itself has nothing between.
        if self.validation.start.is_some() {
            self.validate(&current).await?;
        }
        // A merge-on-read statement ran for as long as its rows took: its base may be old, and an
        // attempt built on it could carry delete files the table's present version refuses. The
        // same steps as after a conflict, before any request.
        if self.validation.load_first {
            let m = self.refresh().await?;
            if self.found(&m)?.is_some() {
                delete_all(self.cx.io, new, &[]).await;
                return Ok(m);
            }
            self.check_rebase(&m)?;
            self.validate(&m).await?;
            current = m;
        }
        'attempts: loop {
            self.before_request().await?;
            let mut attempt = match prepare(
                self.cx.io,
                &current,
                new,
                self.ids,
                self.cx.clock.now_ms(),
                self.cx.max_metadata_bytes,
            )
            .await
            {
                Ok(a) => a,
                // An overwrite's file is no longer live in this base
                // (`filter.rs`, Java's `failMissingDeletePaths`).
                Err(FilterError::Missing(message)) => {
                    return Err(self.conflict(&current, CHECK_MISSING, message));
                }
                // A data file the row filter matches in part (Java's
                // `ValidationException` at `apply`).
                Err(FilterError::Partial { filter, file }) => {
                    // A metadata-only DELETE proved every matching file
                    // whole at planning: only a concurrent commit adds one
                    // matched in part, so a re-run (which rewrites) succeeds
                    // (commit protocol §3).
                    if new.removals.as_ref().is_some_and(|r| r.streaming_delete) {
                        return Err(self.conflict(
                            &current,
                            CHECK_PARTIAL,
                            FilterError::partial_text(&filter, &file),
                        ));
                    }
                    return Err(End::Partial { filter, file });
                }
                Err(FilterError::Error(e)) => return Err(End::Error(e)),
            };
            // An MV commit keeps every field optional: a `SET NOT NULL` that lands between the
            // check and the catalog applying this request leaves the ref where it is, so the
            // request itself asserts the schema the rows were checked against.
            if self.validation.no_required_fields
                && !attempt
                    .requirements
                    .iter()
                    .any(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
            {
                attempt
                    .requirements
                    .push(TableRequirement::CurrentSchemaIdMatch {
                        current_schema_id: current.current_schema_id(),
                    });
            }
            self.lists.push(attempt.snapshot.manifest_list().to_owned());
            let base = attempt_base(&attempt);
            self.attempt_version = current.format_version();
            self.attempt_sequence = current.last_sequence_number();
            self.attempt_snapshots = staged_base(&self.ids, &current);
            let mut unknown = false;
            let mut first = true;
            loop {
                if !first {
                    self.before_request().await?;
                }
                first = false;
                self.requests += 1;
                let outcome = self
                    .table
                    .commit(attempt.requirements.clone(), attempt.updates.clone())
                    .await;
                match outcome {
                    CommitOutcome::Committed(m) => return Ok(*m),
                    CommitOutcome::Failed(e) if !unknown => {
                        if drop_statistics(&mut attempt) {
                            new.statistics = None;
                            skipped(&format!(
                                "the catalog refused the request that carried them ({e}); \
                                 sent again without them"
                            ));
                            // Known not applied: the same attempt, at once.
                            first = true;
                            continue;
                        }
                        return Err(End::Error(e));
                    }
                    CommitOutcome::Failed(e) => self.last_answer = e.to_string(),
                    CommitOutcome::Refused { class, status } => {
                        // One look for the key, outside the budget: a lost or
                        // duplicated request may have landed before the
                        // refusal. If the look fails, that stays unknown and
                        // the write's files must stay.
                        let look_failed = match self.table.load(true).await {
                            Ok(m) if matches!(self.found(&m), Ok(Some(_))) => return Ok(m),
                            Ok(_) => None,
                            Err(e) => Some(e.to_string()),
                        };
                        return Err(End::Refused {
                            class,
                            status,
                            look_failed,
                        });
                    }
                    CommitOutcome::Unknown(reason) => {
                        if !unknown {
                            unknown = true;
                            self.ever_unknown = true;
                            self.unresolved.push(base);
                        }
                        self.last_answer = reason;
                    }
                    CommitOutcome::Conflict { stale, class } => {
                        self.last_answer = if stale {
                            "a stale request (the table moved on another branch)".to_owned()
                        } else {
                            "a conflict (the branch moved)".to_owned()
                        };
                        if let Some(class) = class {
                            self.last_answer = format!("{}, class {class}", self.last_answer);
                        }
                        // A 409 is known for this request, not for the
                        // write: until the own-key search has run on a
                        // successful load, the write is unresolved (§7.3
                        // step 1).
                        self.searching = true;
                        let m = self.refresh().await?;
                        self.searching = false;
                        if self.found(&m)?.is_some() {
                            return Ok(m);
                        }
                        self.check_history(&m, base)?;
                        self.resolve(&m);
                        self.check_writer(&m)?;
                        self.check_rebase(&m)?;
                        self.check_ingest_mark(new, &m)?;
                        self.validate(&m).await?;
                        current = m;
                        continue 'attempts;
                    }
                }
                match self.probe(base).await? {
                    Probe::Found(m) => return Ok(m),
                    Probe::Moved(m) => {
                        self.check_rebase(&m)?;
                        self.check_ingest_mark(new, &m)?;
                        self.validate(&m).await?;
                        current = m;
                        continue 'attempts;
                    }
                    Probe::StillUnknown => {}
                }
            }
        }
    }

    /// Before every request but the first: the request count and the time
    /// left, then the retry wait. As Java's `Tasks.runTaskWithRetry`
    /// (`attempt >= maxAttempts || (durationMs > maxDurationMs && attempt >
    /// 1)`), the total timeout ends the loop only once a second request has
    /// failed: a first failure after it is still retried (review N1).
    async fn before_request(&mut self) -> Result<(), End> {
        if self.requests == 0 {
            return Ok(());
        }
        if self.requests > self.budget.num_retries {
            return Err(End::Exhausted);
        }
        if self.requests > 1 && self.timed_out() {
            return Err(End::Exhausted);
        }
        self.sleep(self.budget.retry, self.requests).await;
        Ok(())
    }

    /// Whether `COMMIT_TOTAL_RETRY_TIME_MS` has passed since the first
    /// request.
    fn timed_out(&self) -> bool {
        let elapsed = u64::try_from(self.cx.clock.now_ms() - self.start_ms).unwrap_or(0);
        elapsed > self.budget.total_ms
    }

    /// Sleeps the `n`-th wait of `backoff`.
    async fn sleep(&self, backoff: Backoff, n: u32) {
        self.cx.clock.sleep(backoff.wait(n, self.cx.clock)).await;
    }

    /// A probe's or refresh's `n`-th wait, unless the total timeout has
    /// passed.
    async fn wait(&mut self, backoff: Backoff, n: u32) -> Result<(), End> {
        if self.timed_out() {
            return Err(End::Exhausted);
        }
        self.sleep(backoff, n).await;
        Ok(())
    }

    /// The table after a conflict, retried as a probe is.
    async fn refresh(&mut self) -> Result<TableMetadata, End> {
        let mut failures = 0;
        loop {
            match self.table.load(true).await {
                Ok(m) => return Ok(m),
                Err(e) => {
                    failures += 1;
                    if may_not_write(&e) || failures > self.budget.status_checks {
                        return Err(End::Error(e));
                    }
                    self.wait(self.budget.status, failures).await?;
                }
            }
        }
    }

    /// §7.2.1 steps 1-3 for an attempt based on `base`. Without one load that was checked, nothing
    /// says a staged write is absent, and the catalog may take a second copy of it (version 1, or
    /// a snapshot without a parent): it ends as unknown instead of being sent again. A write to a
    /// branch may be: its head requirement refuses the second copy. A cherry-pick is the exception:
    /// the picked snapshot may have expired, which its head requirement does not see.
    async fn probe(&mut self, base: Option<i64>) -> Result<Probe, End> {
        let mut checked = false;
        for n in 0..=self.budget.status_checks {
            if n > 0 {
                self.wait(self.budget.status, n).await?;
            }
            let m = match self.table.load(true).await {
                Ok(m) => m,
                // A resend could commit to a table that may no longer be written.
                Err(e) if may_not_write(&e) => return Err(End::Error(e)),
                // A failed probe is "still unknown" (§7.2.1 step 1).
                Err(_) => continue,
            };
            if self.found(&m)?.is_some() {
                return Ok(Probe::Found(m));
            }
            // An expired snapshot may be this write's: never "not applied".
            self.check_history(&m, base)?;
            checked = true;
            self.resolve(&m);
            self.check_writer(&m)?;
            if matches!(self.head(&m), Some(head) if head != base) {
                return Ok(Probe::Moved(m));
            }
            // The same request may be sent again without a rebase's checks.
            if let Some(pick) = &self.validation.cherry_pick {
                pick.check_held(&m).map_err(End::Error)?;
            }
        }
        let unsafe_unread = if self.ids.staged.is_some() {
            Some("no branch would refuse a second copy of a staged write")
        } else if self.validation.cherry_pick.is_some() {
            Some("the picked snapshot may have expired, and its files been deleted")
        } else {
            None
        };
        if let (false, Some(why)) = (checked, unsafe_unread) {
            return Err(End::HistoryGap(format!(
                "the table could not be read after the request was sent, and {why}; the last \
                 answer was: {}",
                self.last_answer
            )));
        }
        Ok(Probe::StillUnknown)
    }

    /// This write's snapshot in `m` (§7.3 step 1; the snapshot list of a
    /// `snapshots=all` load holds the branch's ancestry and every other
    /// snapshot), deterministically: the snapshot of this write's id when it
    /// carries this write's key, else the lowest id carrying the key (a
    /// replayed write, R:S1); an MV sink's replay by [`Validation::replay_in`]. Nothing in a replaced table (another UUID than
    /// S0's): a replacement carrying this write's key or id is not this
    /// table, and [`Self::check_rebase`] refuses it next. An MV sink's key
    /// is its mark at its epoch or above ([`Validation::own_mark`]), and only while the sink's
    /// newest commit is of its lineage: another run's commit is no replay
    /// ([`Self::check_writer`] then refuses the write).
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` when this write's snapshot id is
    /// taken by a snapshot of another (or no) write key and the key is
    /// nowhere (R:N3): never "committed".
    fn found<'m>(&self, m: &'m TableMetadata) -> Result<Option<&'m Snapshot>, End> {
        if m.uuid().to_string() != self.s0_uuid {
            return Ok(None);
        }
        let ancestry = super::validate::ref_ancestry(m, self.ids.branch);
        let ours = |s: &Snapshot| {
            let props = &s.summary().additional_properties;
            props
                .get(WRITE_ID_PROP)
                .is_some_and(|w| w == self.ids.write_id)
                || self
                    .ids
                    .idempotency_key
                    .is_some_and(|k| carries_key(s, k, self.ids.branch))
                // An MV sink's group at its epoch or above, landed by a replay (§3.2 step 5).
                || (self.validation.is_own_at_or_above(props)
                    && ancestry.contains(&s.snapshot_id()))
        };
        let by_id = m.snapshot_by_id(self.snapshot_id).map(AsRef::as_ref);
        if let Some(s) = by_id.filter(|s| ours(s)) {
            return Ok(Some(s));
        }
        if self.check_writer(m).is_err() {
            return Ok(None);
        }
        // An MV sink's replay first (its epoch before a later one, design §3.2 step 5), else
        // the lowest id carrying this write's key.
        let by_key = self.validation.replay_in(m, self.ids.branch).or_else(|| {
            m.snapshots()
                .map(AsRef::as_ref)
                .filter(|s| ours(s))
                .min_by_key(|s| s.snapshot_id())
        });
        match (by_key, by_id) {
            (Some(s), _) => Ok(Some(s)),
            (None, None) => Ok(None),
            (None, Some(taken)) => Err(self.conflict(
                m,
                "snapshot id",
                format!(
                    "snapshot {} in the table belongs to another write ({}).",
                    self.snapshot_id,
                    taken
                        .summary()
                        .additional_properties
                        .get(WRITE_ID_PROP)
                        .map_or("no write id", String::as_str)
                ),
            )),
        }
    }

    /// The branch's head in `m` (`Some(None)`: no such branch), as
    /// [`prepare_attempt`](super::append::prepare_attempt) reads it; `None` when the refs cannot be read.
    fn head(&self, m: &TableMetadata) -> Option<Option<i64>> {
        branch_head(m, self.ids.branch)
    }

    /// §7.3 steps 2 and 3 against the refreshed table `m` (`validate.rs`).
    async fn validate(&self, m: &TableMetadata) -> Result<(), End> {
        // The write was checked against a snapshot of its ref: a ref dropped since must not be made
        // again from the table's other lineage by the next attempt.
        if !self.makes_branch && self.s0.is_some() && self.head(m) == Some(None) {
            return Err(self.conflict(
                m,
                CHECK_REF_DROPPED,
                format!(
                    "the ref {} was dropped after the write was checked against it.",
                    self.ids.branch
                ),
            ));
        }
        if !self.validation.runs() {
            return Ok(());
        }
        match validate(
            self.cx.io,
            m,
            write_head(m, self.ids.branch, self.makes_branch),
            self.s0,
            self.validation,
            self.cx.max_metadata_bytes,
        )
        .await
        {
            Ok(None) => Ok(()),
            Ok(Some(fired)) => Err(self.conflict_at(fired.snapshot_id, fired.check, fired.message)),
            Err(e) => Err(End::Error(e)),
        }
    }

    /// Settles the unresolved attempts whose base the branch has left in
    /// `m`, where this write's snapshot is absent (§7.2.1 step 3).
    fn resolve(&mut self, m: &TableMetadata) {
        if let Some(head) = self.head(m) {
            self.unresolved.retain(|base| *base == head);
        }
    }

    /// Passes when the write has no push-ingest marks or `m` holds the offset each expects. This
    /// write's own late commit was looked for before; the attempt's branch-ref requirement
    /// excludes a move between this base and the catalog applying the request, since every ingest
    /// commit adds a snapshot.
    fn check_ingest_mark(&self, new: &NewManifests, m: &TableMetadata) -> Result<(), End> {
        let mut added = 0;
        for mark in &new.ingest_marks {
            let held = held_ingest_mark(m, mark.stream()).map_err(End::Error)?;
            mark.check(held, &self.table.name()).map_err(End::Error)?;
            added += usize::from(held.is_none());
        }
        check_ingest_streams(m, added).map_err(End::Error)
    }

    /// The sink's newest commit in `m` must be of this write's lineage
    /// ([`Validation::admit_writer`]). Runs after [`Self::found`] and [`Self::resolve`]: this
    /// write's own snapshot is absent, so an attempt whose base the branch left is settled.
    fn check_writer(&self, m: &TableMetadata) -> Result<(), End> {
        if m.uuid().to_string() != self.s0_uuid {
            return Ok(());
        }
        self.validation
            .admit_writer(m, self.ids.branch, &self.table.name())
            .map_err(End::Error)
    }

    /// After a request based on `base` whose snapshot is not in `m`: "not applied" follows only
    /// from a whole history. An expiry since may have removed the snapshot, so a gap ends the
    /// write as unknown, an append too, and before any conflict check (a conflict would tell the
    /// client to run the write again). A replaced table is left to [`Self::check_rebase`]. A
    /// staged write has no history to look at: [`Self::check_staged`].
    fn check_history(&self, m: &TableMetadata, base: Option<i64>) -> Result<(), End> {
        if m.uuid().to_string() != self.s0_uuid {
            return Ok(());
        }
        self.check_staged(m, base)?;
        let Some(head) = self.head(m) else {
            return Ok(());
        };
        let parent_of = |id| m.snapshot_by_id(id).map(|s| s.parent_snapshot_id());
        if super::validate::history_complete(head, base, parent_of) {
            return Ok(());
        }
        let text = |id: Option<i64>| id.map_or_else(|| "none".to_owned(), |id| id.to_string());
        Err(End::HistoryGap(format!(
            "the history of {} between snapshot {} and its head {} is not complete: snapshots \
             were expired after the request was sent, and this write's may be one of them",
            self.ids.branch,
            text(base),
            text(head)
        )))
    }

    /// [`Self::check_history`] for a staged write (`WriteIds::staged`): no ref reaches its
    /// snapshot, so an expiry that removed it leaves no gap to see. Nor is a 409 proof: it may
    /// answer the second copy of a request whose first was applied.
    ///
    /// The sequence numbers are. From format version 2 on a snapshot with a parent is only added
    /// under a number above the table's last one, and an expiry never lowers that one. So this write
    /// was not applied when each number given out since the attempt's base is held by a snapshot that
    /// is still there, has a parent and is not this write's ([`numbers_held`]). Anything else ends
    /// the write as unknown: a number without a snapshot, version 1, which has no numbers, and a
    /// snapshot of this write without a parent, which may be added under a number already used.
    ///
    /// Another writer's snapshot without a parent is added under any number and makes it the
    /// table's last one, so later snapshots may be given this write's number again. One that was
    /// added since the attempt's base therefore ends the write as unknown too.
    ///
    /// Known limit: when such a snapshot was itself expired before the look, the metadata no longer
    /// shows it, and numbers that were given out again look whole. If this write's snapshot had been
    /// applied and expired as well, the next attempt then names files that expiry deleted.
    fn check_staged(&self, m: &TableMetadata, base: Option<i64>) -> Result<(), End> {
        if self.ids.staged.is_none() {
            return Ok(());
        }
        let numbered =
            self.attempt_version != FormatVersion::V1 && m.format_version() != FormatVersion::V1;
        let others = m
            .snapshots()
            .filter(|s| s.snapshot_id() != self.snapshot_id && s.parent_snapshot_id().is_some())
            .map(|s| s.sequence_number());
        let reset = m.snapshots().any(|s| {
            s.snapshot_id() != self.snapshot_id
                && s.parent_snapshot_id().is_none()
                && !self.attempt_snapshots.contains(&s.snapshot_id())
        });
        if numbered
            && base.is_some()
            && !reset
            && numbers_held(self.attempt_sequence, m.last_sequence_number(), others)
        {
            return Ok(());
        }
        Err(End::HistoryGap(
            "the history of the table's staged snapshots is not complete: no branch holds them, and \
             this write's may have been added and expired after the request was sent"
                .to_owned(),
        ))
    }

    /// §7.3 step 4a.0 for an append: a rebase across a v2 → v3 upgrade only.
    fn check_rebase(&self, m: &TableMetadata) -> Result<(), End> {
        let to = m.format_version();
        let from = self.s0_version;
        let problem = if m.uuid().to_string() != self.s0_uuid {
            Some((
                "table UUID",
                format!(
                    "the table was replaced: its UUID is {}, not {}.",
                    m.uuid(),
                    self.s0_uuid
                ),
            ))
        } else if let Some(path) = self.position_delete_file.as_ref().filter(|_| to as u8 >= 3) {
            // `validateDeleteFileForVersion` re-run at `apply` (notes 36c
            // §2.1; design note §7.3 step 4a.0).
            Some((
                "format version",
                format!("Must use DVs for position deletes in V{}: {path}", to as u8),
            ))
        } else if let Some(path) = self
            .validation
            .no_required_fields
            .then(|| super::types::required_field(m.current_schema()))
            .flatten()
        {
            Some((
                "required field",
                format!(
                    "the field {path} was made required after the write started; the MV table \
                     keeps every field optional."
                ),
            ))
        } else if let Some(staged) = self
            .validation
            .staged_schema_id
            .filter(|id| *id != m.current_schema_id())
        {
            Some((
                "table schema",
                format!(
                    "the table's schema changed after the write started: the rows were staged \
                     under schema {staged}, the table's is {}.",
                    m.current_schema_id()
                ),
            ))
        } else if let Some(built) = self
            .schema_last_column_id
            .filter(|built| *built != m.last_column_id())
        {
            Some((
                "last column id",
                format!(
                    "the table's last column id is {} after the write started; the schema it \
                     replaces the table's with assigned fresh field ids after {built}.",
                    m.last_column_id()
                ),
            ))
        } else if from != to
            && (self.validation.load_first
                || !(from == FormatVersion::V2 && to == FormatVersion::V3))
        {
            Some((
                "format version",
                format!(
                    "the table's format version changed from {} to {} after the write started.",
                    from as u8, to as u8
                ),
            ))
        } else if self.validation.pinned_head && self.head(m).flatten() != self.s0 {
            Some((
                CHECK_HEAD_MOVED,
                format!(
                    "the ref {} moved after the files to remove were chosen.",
                    self.ids.branch
                ),
            ))
        } else {
            None
        };
        match problem {
            None => Ok(()),
            Some((check, message)) => Err(self.conflict(m, check, message)),
        }
    }

    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` against `m`'s branch head.
    fn conflict(&self, m: &TableMetadata, check: &str, message: String) -> End {
        self.conflict_at(self.head(m).flatten(), check, message)
    }

    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` against the snapshot `at`.
    fn conflict_at(&self, at: Option<i64>, check: &str, message: String) -> End {
        End::Conflict(Box::new(KrishivIcebergCommitConflict {
            table: self.table.name(),
            snapshot_id: self.snapshot_id.to_string(),
            conflicting_snapshot_id: at.map_or_else(|| "none".to_owned(), |id| id.to_string()),
            check: check.to_owned(),
            message,
            files: REMOVED.to_owned(),
        }))
    }

    /// §7.4 committed: keep the found snapshot's list and the manifests it
    /// lists; delete every other list and manifest of this write; never a
    /// data file, never a list any snapshot of `m` names. Without the
    /// snapshot (it cannot be read back) nothing is deleted, as Java; nor
    /// when it is another id's (a replayed write) and a request of this one
    /// ever had an unknown answer, so it may still land (R:S1; settled or
    /// not, review of the P1 fix finding 1). A replay under another id with
    /// every answer known (the same key committed by a concurrent run, found
    /// after a conflict) deletes everything this write produced, data and
    /// delete files included: none of its requests is in the table, nor can
    /// one land.
    async fn clean_committed(&self, m: &TableMetadata, new: &NewManifests) {
        let Ok(Some(found)) = self.found(m) else {
            return;
        };
        if found.snapshot_id() != self.snapshot_id {
            if !self.ever_unknown {
                let named: HashSet<&str> = m.snapshots().map(|s| s.manifest_list()).collect();
                let lists: Vec<String> = self
                    .lists
                    .iter()
                    .filter(|l| !named.contains(l.as_str()))
                    .cloned()
                    .collect();
                delete_all(self.cx.io, new, &lists).await;
            }
            return;
        }
        let keep = found.manifest_list();
        let named: HashSet<&str> = m.snapshots().map(|s| s.manifest_list()).collect();
        for list in self.lists.iter().filter(|l| !named.contains(l.as_str())) {
            delete_or_warn(self.cx.io, list).await;
        }
        let stats: HashSet<&str> = m
            .statistics_iter()
            .map(|f| f.statistics_path.as_str())
            .collect();
        for path in new
            .statistics_files
            .iter()
            .filter(|p| !stats.contains(p.as_str()))
        {
            delete_or_warn(self.cx.io, path).await;
        }
        let Ok(listed) = read_manifest_files(
            self.cx.io,
            keep,
            m.format_version() as u8,
            self.cx.max_metadata_bytes,
        )
        .await
        else {
            return;
        };
        let listed: HashSet<&str> = listed.iter().map(|f| f.manifest_path.as_str()).collect();
        // The new manifests a listed merged manifest absorbed, and merged
        // manifests of an attempt that did not commit, are not listed.
        let manifests = new.manifests.iter().map(|m| &m.manifest_path);
        for path in manifests.chain(&new.merged) {
            if !listed.contains(path.as_str()) {
                delete_or_warn(self.cx.io, path).await;
            }
        }
    }

    /// The error of a run that ended without a commit, after its cleanup.
    async fn finish(&self, end: End, new: &NewManifests) -> KrishivError {
        // A refusal after any unknown answer is reported as unknown even when
        // the branch has left that attempt's base (ADR 0075 A point 4).
        // So is one whose look for the key failed.
        let refused_unknown = match &end {
            End::Refused { look_failed, .. } => self.ever_unknown || look_failed.is_some(),
            _ => false,
        };
        if !self.unresolved.is_empty()
            || self.searching
            || refused_unknown
            || matches!(end, End::HistoryGap(_))
        {
            let reason = match end {
                End::Exhausted => format!(
                    "the retry budget ran out after {} requests, the last answered with: {}",
                    self.requests, self.last_answer
                ),
                End::Conflict(c) => format!(
                    "a conflict with the table at snapshot {} ({}): {}",
                    c.conflicting_snapshot_id, c.check, c.message
                ),
                End::Partial { filter, file } => FilterError::partial_text(&filter, &file),
                End::HistoryGap(reason) => reason,
                End::Error(e) => e.to_string(),
                End::Refused {
                    class,
                    status,
                    look_failed: Some(e),
                } => format!(
                    "the catalog refused the write with {class} (HTTP {status}), and the table \
                     could not be read to see whether a copy of the request had landed: {e}"
                ),
                End::Refused { class, status, .. } => format!(
                    "an earlier request had no definite answer, and the catalog then refused \
                     the write with {class} (HTTP {status})"
                ),
            };
            return self.state_unknown(reason);
        }
        let files = if self.ever_unknown {
            KEPT.to_owned()
        } else {
            delete_all(self.cx.io, new, &self.lists).await;
            REMOVED.to_owned()
        };
        match end {
            End::Exhausted => KrishivIcebergCommitFailed {
                table: self.table.name(),
                snapshot_id: self.snapshot_id.to_string(),
                write_id: self.ids.write_id.to_owned(),
                attempts: self.requests.to_string(),
                reason: self.last_answer.clone(),
                files,
            }
            .into(),
            End::Conflict(mut c) => {
                c.files = files;
                (*c).into()
            }
            End::Partial { filter, file } => KrishivIcebergOverwritePartialFile {
                filter,
                file,
                table: self.table.name(),
                snapshot_id: self.snapshot_id.to_string(),
                files,
            }
            .into(),
            End::HistoryGap(reason) => self.state_unknown(reason),
            End::Error(e) => e,
            End::Refused { class, status, .. } => refused_error(self.table.name(), class, status),
        }
    }

    /// `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` for `reason`.
    fn state_unknown(&self, reason: String) -> KrishivError {
        KrishivIcebergCommitStateUnknown {
            table: self.table.name(),
            snapshot_id: self.snapshot_id.to_string(),
            write_id: self.ids.write_id.to_owned(),
            reason,
        }
        .into()
    }
}

/// The `<files>` text of a failed write whose files were deleted.
pub(crate) const REMOVED: &str = "the written files were removed where possible, and the write \
     can run again";

/// The `<files>` text of a failed write that once had an unknown answer.
const KEPT: &str = "the written files were kept, since an earlier request of this \
     write had no definite answer and could still land if the branch returns to its \
     base: look for the write id in the table's snapshots before running the write \
     again, or its rows may appear twice (remove_orphan_files removes the files if \
     it never lands)";

/// Removes `attempt`'s `set-statistics`; whether it had one.
fn drop_statistics(attempt: &mut Attempt) -> bool {
    let before = attempt.updates.len();
    attempt
        .updates
        .retain(|u| !matches!(u, TableUpdate::SetStatistics { .. }));
    attempt.updates.len() != before
}

/// The head of `branch` in `m` (`Some(None)`: no such branch), as
/// [`prepare_attempt`](super::append::prepare_attempt) reads it; `None` when the refs cannot be read.
fn branch_head(m: &TableMetadata, branch: &str) -> Option<Option<i64>> {
    let refs = snapshot_refs(m).ok()?;
    Some(match refs.get(branch) {
        Some(r) => Some(r.snapshot_id),
        None if branch == "main" => m.current_snapshot_id(),
        None => None,
    })
}

/// Whether a write to `branch` makes it: a statement's write to a branch that `base` does not have
/// starts from the current snapshot. An MV's sink names the head it checked itself (`None`: its ref
/// has no snapshot), so its ref's absence is never read as the table's current snapshot.
fn makes_branch(base: &TableMetadata, branch: &str, validation: &Validation) -> bool {
    validation.own_mark.is_none() && branch_head(base, branch) == Some(None)
}

/// The snapshot the next attempt on `branch` of `m` builds on: the branch's head, or the current
/// snapshot while a write that makes the branch has not made it.
fn write_head(m: &TableMetadata, branch: &str, makes_branch: bool) -> Option<i64> {
    match branch_head(m, branch) {
        Some(None) if makes_branch => m.current_snapshot_id(),
        head => head.flatten(),
    }
}

/// The snapshots of `m`, which a staged write's attempt is built on; none for another write.
fn staged_base(ids: &WriteIds<'_>, m: &TableMetadata) -> HashSet<i64> {
    if ids.staged.is_none() {
        return HashSet::new();
    }
    m.snapshots().map(|s| s.snapshot_id()).collect()
}

/// Whether `held` has every sequence number after `from` up to `last`.
fn numbers_held(from: i64, last: i64, held: impl Iterator<Item = i64>) -> bool {
    let held: HashSet<i64> = held.filter(|n| *n > from && *n <= last).collect();
    last.checked_sub(from)
        .and_then(|given| usize::try_from(given).ok())
        .is_some_and(|given| given == held.len())
}

/// The base an attempt asserts for its branch (`assert-ref-snapshot-id`).
fn attempt_base(attempt: &Attempt) -> Option<i64> {
    attempt.requirements.iter().find_map(|r| match r {
        TableRequirement::RefSnapshotIdMatch { snapshot_id, .. } => *snapshot_id,
        _ => None,
    })
}

/// §7.4 failed with every outcome known: everything the write produced.
/// Failures to delete are logged and leave orphans, never a wrong table.
async fn delete_all(io: &FileIO, new: &NewManifests, lists: &[String]) {
    let manifests = new.manifests.iter().map(|m| &m.manifest_path);
    for path in new
        .data_files
        .iter()
        .chain(&new.delete_files)
        .chain(manifests)
        .chain(&new.merged)
        .chain(&new.statistics_files)
        .chain(lists)
    {
        delete_or_warn(io, path).await;
    }
}
