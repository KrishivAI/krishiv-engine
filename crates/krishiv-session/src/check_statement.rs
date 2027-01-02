// SPDX-License-Identifier: Apache-2.0
//! `CheckStatement` (ADR 0077, design `P4-AGN6-check-statement.md`): the objects a statement needs, for a
//! caller that decides itself whether a user may run it. Nothing runs, and the answer grants nothing.
//!
//! The analysis is the one a run does, in a private session under [`CheckPolicy`]: it allows what an analysis
//! can only name (tables, views, namespaces, functions) and refuses what would open something for the caller
//! (a path, a connection, a secret, user code). A refusal is remembered by the policy, and the reason code
//! comes from that record, never from an error's text. Whatever is not known to be complete is answered
//! `complete: false`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::Principal;
use krishiv_plan::analyzer::lineage::schema::{securable_kind, securable_name};
use krishiv_plan::analyzer::views::{ReadThrough, ViewSecurity, reads_through};
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, AnalyzedPlan, PolicyVersion, Privilege, Securable, SecurableUse,
    SparkProfile,
};
use krishiv_sql::ast::{CacheKind, DdlName, MergeSource, Statement};
use krishiv_sql::{CheckRule, IncompleteReason, OwnOptions, StatementClass, check_rule};
use sha2::{Digest as _, Sha256};

use crate::Session;
use crate::access::{StatementParts, calls_secret, ddl_parts};
use crate::analyze::Analysis;
use crate::command::quoted_name;
use crate::session::{QueryEnv, sql_context};
use crate::table_commands::table_source_text;

/// The longest statement text a check takes.
const MAX_SQL_BYTES: usize = 1 << 20;

/// One statement to check, and where it would run.
#[derive(Debug, Clone, Default)]
pub struct StatementCheck {
    /// The statement.
    pub sql: String,
    /// The current catalog.
    pub catalog: String,
    /// The current namespace.
    pub namespace: String,
    /// The Spark version it runs as; the server's when not given.
    pub profile: Option<SparkProfile>,
    /// The session settings, only keys a user session may set.
    pub settings: BTreeMap<String, String>,
}

/// One object a statement needs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CheckedObject {
    /// `table`, `view`, `namespace`, `function`, `path`, `system`, as in `krishiv.analyze.v1`.
    pub kind: String,
    /// The name's parts.
    pub name: Vec<String>,
    /// The privilege a run asks.
    pub privilege: String,
    /// Whether the statement changes the object.
    pub write: bool,
    /// The views it is read through, outermost first.
    pub via: Vec<Vec<String>>,
    /// Whether it is a view that runs as its owner.
    pub definer: bool,
}

/// What a check found.
#[derive(Debug, Clone)]
pub struct StatementCheckAnswer {
    /// SHA-256 of the statement's bytes as sent, in hex.
    pub sha256: String,
    /// The current catalog the statement was checked in.
    pub catalog: String,
    /// The current namespace it was checked in.
    pub namespace: String,
    /// The Spark version it was checked as.
    pub profile: SparkProfile,
    /// The settings it was checked under.
    pub settings: BTreeMap<String, String>,
    /// The statement's class, as in `krishiv.analyze.v1`.
    pub class: &'static str,
    /// The objects; not all of them unless [`complete`](Self::complete).
    pub objects: Vec<CheckedObject>,
    /// Why the objects may not be all of them.
    pub incomplete: BTreeSet<IncompleteReason>,
    /// The warnings of the analysis, as in `krishiv.analyze.v1`.
    pub warnings: Vec<&'static str>,
}

impl StatementCheckAnswer {
    /// Whether the objects are every object a run would ask the policy about.
    #[must_use]
    pub fn complete(&self) -> bool {
        self.incomplete.is_empty()
    }
}

/// Why a check gave no answer.
#[derive(Debug)]
pub enum CheckRefused {
    /// The request itself is not one a check takes.
    Request(String),
    /// The statement does not parse or names something that does not exist, as a run would say.
    Statement(KrishivError),
}

/// The policy a check analyzes under. It is told of no refusal (`denied` keeps its default).
#[derive(Default)]
struct CheckPolicy {
    notes: Mutex<PolicyNotes>,
}

#[derive(Default, Clone)]
struct PolicyNotes {
    refused: BTreeSet<IncompleteReason>,
    /// The stored functions the analysis asked about, and what it asked.
    functions: Vec<(Securable, Privilege)>,
}

impl CheckPolicy {
    fn notes(&self) -> PolicyNotes {
        self.notes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn decide(&self, securable: &Securable, privilege: Privilege) -> AccessDecision {
        let refused = match securable {
            Securable::Table(_)
            | Securable::View(_)
            | Securable::Namespace(_)
            | Securable::Column { .. } => return AccessDecision::Allow,
            Securable::Function(_) => {
                let asked = (securable.clone(), privilege);
                let mut notes = self.notes.lock().unwrap_or_else(PoisonError::into_inner);
                if !notes.functions.contains(&asked) {
                    notes.functions.push(asked);
                }
                return AccessDecision::Allow;
            }
            Securable::System(_) if matches!(privilege, Privilege::Select | Privilege::Browse) => {
                return AccessDecision::Allow;
            }
            Securable::System(name) if name == "udf" && privilege == Privilege::Usage => {
                IncompleteReason::UserCodeAtAnalysis
            }
            Securable::Path(_) => IncompleteReason::PathRead,
            // Connections, secrets, the other system privileges and any later kind.
            _ => IncompleteReason::Other,
        };
        self.notes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refused
            .insert(refused);
        AccessDecision::Deny {
            reason: "a statement check opens nothing".to_owned(),
        }
    }
}

impl AccessPolicy for CheckPolicy {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(std::future::ready(Ok(self.decide(securable, privilege))))
    }
}

impl Session {
    /// Checks one statement for `principal`, the calling service, in a private session made from this one.
    /// Only the admin API calls it, after it has checked the caller: the answer names objects whatever the
    /// caller may see. `held` (a place among the checks that may run at once) is dropped when the analysis
    /// has ended, which can be after the returned future is dropped.
    ///
    /// # Errors
    /// [`CheckRefused`] for a request a check does not take, and for a statement a run would refuse before it
    /// asks for any access.
    #[doc(hidden)]
    pub async fn check_statement(
        &self,
        principal: Principal,
        request: StatementCheck,
        held: impl Send + 'static,
    ) -> Result<StatementCheckAnswer, CheckRefused> {
        if request.sql.len() > MAX_SQL_BYTES {
            return Err(CheckRefused::Request("`sql` is over 1 MiB".to_owned()));
        }
        for (field, value) in [
            ("sql", &request.sql),
            ("catalog", &request.catalog),
            ("namespace", &request.namespace),
        ] {
            if value.trim().is_empty() {
                return Err(CheckRefused::Request(format!("`{field}` is required")));
            }
        }
        let policy = Arc::new(CheckPolicy::default());
        let profile = request.profile.unwrap_or_else(|| self.spark_profile());
        let session =
            self.new_check_session(principal, Arc::<CheckPolicy>::clone(&policy), profile);
        let check = Check {
            session: session.clone(),
            policy,
        };
        // On the executor, as a run's analysis: dropping this future ends it.
        session
            .on_executor(async move {
                let _held = held;
                Ok(check.answer(request, profile).await)
            })
            .await
            .map_err(CheckRefused::Statement)?
    }
}

/// One check: its private session and the policy that session has.
struct Check {
    session: Session,
    policy: Arc<CheckPolicy>,
}

/// The objects found so far and what is missing.
#[derive(Default)]
struct Found {
    objects: Vec<CheckedObject>,
    incomplete: BTreeSet<IncompleteReason>,
    warnings: Vec<&'static str>,
}

impl Check {
    async fn answer(
        &self,
        request: StatementCheck,
        profile: SparkProfile,
    ) -> Result<StatementCheckAnswer, CheckRefused> {
        for (key, value) in &request.settings {
            if !user_may_set(key) {
                return Err(CheckRefused::Request(format!(
                    "a user session may not set `{key}`"
                )));
            }
            self.session
                .conf()
                .set(key, value)
                .map_err(|e| CheckRefused::Request(e.to_string()))?;
        }
        let env = self.session.query_env();
        let (class, found) = match self.read_text(&request.sql, &env).await {
            Ok(read) => {
                let class = self.session.statement_class(&read.statement, &env);
                let found = match self.enter(&request.catalog, &request.namespace).await {
                    Ok(()) => self.find(read).await,
                    Err(e) => Err(e),
                };
                (class, found)
            }
            // The class of a text that is not known: a `${env:..}` left as written may not parse.
            Err(e) => (StatementClass::Admin, Err(e)),
        };
        let found = match found {
            Ok(found) => found,
            Err(e) => Found {
                incomplete: self.failed(e).map_err(CheckRefused::Statement)?,
                ..Found::default()
            },
        };
        Ok(StatementCheckAnswer {
            sha256: Sha256::digest(request.sql.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            catalog: request.catalog,
            namespace: request.namespace,
            profile,
            settings: request.settings,
            class: class.name(),
            objects: found.objects,
            incomplete: found.incomplete,
            warnings: found.warnings,
        })
    }

    /// Makes `catalog` and `namespace` the current ones, as `USE` does.
    async fn enter(&self, catalog: &str, namespace: &str) -> Result<(), KrishivError> {
        let current = self.session.catalog();
        current.set_current_catalog(catalog).await?;
        current.set_current_database(namespace).await
    }

    /// `sql` as a run reads it: its variables are replaced, then its `IDENTIFIER(..)` names, then it is parsed.
    async fn read_text(&self, sql: &str, env: &QueryEnv) -> Result<ReadText, KrishivError> {
        let sql = self.session.substituted(sql)?;
        self.read_substituted(&sql, env).await
    }

    /// [`Self::read_text`] of a text whose variables are replaced. Only a literal name is put into the text:
    /// a check evaluates nothing.
    async fn read_substituted(&self, sql: &str, env: &QueryEnv) -> Result<ReadText, KrishivError> {
        let named = self
            .session
            .substitute_literal_clauses(sql, &env.parser)
            .await?;
        let (text, computed) = (named.text.into_owned(), named.computed);
        let redacted = krishiv_sql::redact_sql(&text);
        let statement = krishiv_sql::parse_statement(&text, &env.parser)
            .map_err(|e| sql_context(e.error, &redacted, e.span.start, e.span.end))?;
        Ok(ReadText {
            statement,
            text,
            computed,
        })
    }

    /// Whether the run of a `MERGE` reads another text than the one parsed: it replaces the variables of its
    /// target's name and of a source that is a subquery once more.
    fn merge_changes(&self, statement: &Statement, text: &str) -> Result<bool, KrishivError> {
        let Statement::Merge(m) = statement else {
            return Ok(false);
        };
        let Some(target) = text.get(m.target.span().start..m.target.span().end) else {
            return Ok(true);
        };
        if *self.session.substituted(target)? != *target {
            return Ok(true);
        }
        let MergeSource::Query { query, .. } = &m.source else {
            return Ok(false);
        };
        let Some(source) = text.get(query.span.start..query.span.end) else {
            return Ok(true);
        };
        Ok(*self.session.substituted(source)? != *source)
    }

    /// What the statement of `read` needs.
    async fn find(&self, read: ReadText) -> Result<Found, KrishivError> {
        // `EXPLAIN` asks what the statement it holds asks.
        let statement = explained(read.statement);
        let env = self.session.query_env();
        let (statement, text, computed) = match &statement {
            Statement::ExecuteImmediate(e) if e.using.is_empty() => {
                let inner = krishiv_sql::immediate_text(e)
                    .zip(krishiv_sql::immediate_statement(e, &env.parser))
                    .map(|(text, inner)| (inner, text.to_owned()));
                match inner {
                    // A run refuses these inside `EXECUTE IMMEDIATE`.
                    None | Some((Statement::ExecuteImmediate(_) | Statement::Script(_), _)) => {
                        return self.targets_only(&statement, &env, IncompleteReason::DynamicSql);
                    }
                    Some((_, text)) => {
                        let inner = self.read_substituted(&text, &env).await?;
                        (explained(inner.statement), inner.text, inner.computed)
                    }
                }
            }
            _ => (statement, read.text, read.computed),
        };
        let reason = match check_rule(&statement) {
            CheckRule::Analyze(options) => {
                asks_more(&options, &text).then_some(IncompleteReason::Other)
            }
            CheckRule::Key(key) => (!user_may_set(key)).then_some(IncompleteReason::Other),
            CheckRule::Incomplete(reason) => Some(reason),
            CheckRule::Immediate(_) => Some(IncompleteReason::DynamicSql),
            _ => Some(IncompleteReason::Other),
        };
        // Under a changed store setting a run asks about the cluster for every write.
        let changed_store = self.session.store_options_asked(std::iter::empty());
        let reason = reason.or(changed_store.then_some(IncompleteReason::Other));
        // A name to compute, or a text that is not final, is known only when the statement runs.
        let dynamic =
            computed || self.merge_changes(&statement, &text)? || self.names_environment();
        if let Some(reason) = reason.or(dynamic.then_some(IncompleteReason::DynamicSql)) {
            return self.targets_only(&statement, &env, reason);
        }
        let redacted = krishiv_sql::redact_sql(&text);
        let analyzed = self
            .session
            .parts_of_statement(statement.clone(), &text, &redacted)
            .await;
        let targets = self.session.asked_targets(&statement, &env)?;
        let analyzed = match analyzed {
            Ok(parts) => self.as_run(parts, &targets, &statement, &text, &env).await,
            Err(e) => Err(e),
        };
        let (parts, named, targets, computed) = match analyzed {
            Ok(found) => found,
            Err(e) => {
                let incomplete = self.failed(e)?;
                return Ok(Found {
                    objects: listed(&targets),
                    incomplete,
                    warnings: Vec::new(),
                });
            }
        };
        let mut incomplete = self.policy.notes().refused;
        if computed || self.names_environment() {
            incomplete.insert(IncompleteReason::DynamicSql);
        }
        if self.session.changes_delta_path(&statement, &env)? {
            incomplete.insert(IncompleteReason::PathRead);
        }
        if self.delegated() {
            incomplete.insert(IncompleteReason::CatalogIdentity);
        }
        if parts.partial {
            incomplete.insert(match &statement {
                Statement::Insert(_) | Statement::Merge(_) => IncompleteReason::SubqueryInWrite,
                _ => IncompleteReason::Other,
            });
        }
        if !incomplete.is_empty() {
            return Ok(Found {
                objects: listed(&targets),
                incomplete,
                warnings: Vec::new(),
            });
        }
        let mut objects = BTreeSet::new();
        for plan in parts.analyzed.iter().chain(&named) {
            read_objects(plan, &mut objects, &mut incomplete);
        }
        for (function, privilege) in self.policy.notes().functions {
            incomplete.insert(IncompleteReason::ViewNotExpanded);
            objects.insert(object(&function, privilege));
        }
        objects.extend(listed(&targets));
        // Whatever else the analysis lists is an object too: nothing it found is dropped.
        for used in &parts.info.securables {
            let known = |o: &CheckedObject| {
                o.kind == securable_kind(&used.securable)
                    && o.name == securable_name(&used.securable)
                    && o.privilege == used.privilege.to_string()
            };
            if !objects.iter().any(known) {
                objects.insert(object(&used.securable, used.privilege));
            }
        }
        let warnings = Analysis::of_parts(parts)?
            .warnings
            .into_iter()
            .map(crate::AnalysisWarning::code)
            .collect();
        Ok(Found {
            objects: objects.into_iter().collect(),
            incomplete,
            warnings,
        })
    }

    /// What a run asks beyond the analysis of the statement's own queries: the analysis of a relation it reads
    /// by name alone, and each write of a branch as the write of its table. The statement's spans index `text`.
    /// Last, whether that relation has a name to compute.
    async fn as_run(
        &self,
        mut parts: StatementParts,
        targets: &[SecurableUse],
        statement: &Statement,
        text: &str,
        env: &QueryEnv,
    ) -> Result<AsRun, KrishivError> {
        let mut computed = false;
        let named = match named_read(statement, text) {
            Some(NamedRead::Table(name)) => {
                let name = quoted_name(&ddl_parts(name, env)?);
                let analysis = self.session.table(&name).analysis().await?;
                vec![Arc::clone(&analysis.analyzed)]
            }
            Some(NamedRead::Query(sql)) => {
                let read = self.read_text(&sql, env).await?;
                computed = read.computed;
                if computed {
                    Vec::new()
                } else {
                    let redacted = krishiv_sql::redact_sql(&read.text);
                    let parts =
                        (self.session).parts_of_statement(read.statement, &read.text, &redacted);
                    parts.await?.analyzed
                }
            }
            None => Vec::new(),
        };
        let used = std::mem::take(&mut parts.info.securables);
        parts.info.securables = self
            .session
            .place_branch_writes(used, statement, env)
            .await?;
        let targets = self
            .session
            .place_branch_writes(targets.to_vec(), statement, env)
            .await?;
        Ok((parts, named, targets, computed))
    }

    /// The answer of a statement that is not analyzed: what its text says it changes.
    fn targets_only(
        &self,
        statement: &Statement,
        env: &QueryEnv,
        reason: IncompleteReason,
    ) -> Result<Found, KrishivError> {
        let targets = self.session.asked_targets(statement, env)?;
        Ok(Found {
            objects: listed(&targets),
            incomplete: BTreeSet::from([reason]),
            warnings: Vec::new(),
        })
    }

    /// Whether a catalog that answers for the user was named.
    fn delegated(&self) -> bool {
        self.session
            .state
            .check
            .as_ref()
            .is_some_and(|notes| notes.named_delegated())
    }

    /// Whether the statement names a variable of the process environment that its run reads: the check, which
    /// reads none, has another text.
    fn names_environment(&self) -> bool {
        self.session
            .state
            .check
            .as_ref()
            .is_some_and(|notes| notes.named_environment())
    }

    /// The reasons an analysis failed for when the check itself is the cause; otherwise the error, which a run
    /// gives too.
    fn failed(&self, error: KrishivError) -> Result<BTreeSet<IncompleteReason>, KrishivError> {
        let mut reasons = self.policy.notes().refused;
        if self.names_environment() {
            reasons.insert(IncompleteReason::DynamicSql);
        }
        // With no refusal of the check's own policy, a denial is a catalog's answer to the service.
        if self.delegated()
            || (reasons.is_empty()
                && error.error_class() == ErrorClass::KrishivInsufficientPermissions)
        {
            reasons.insert(IncompleteReason::CatalogIdentity);
        }
        if reasons.is_empty() {
            return Err(error);
        }
        Ok(reasons)
    }
}

/// A text as its run reads it.
struct ReadText {
    /// Its spans index `text`.
    statement: Statement,
    text: String,
    /// Whether an `IDENTIFIER(..)` name that must be computed stands in it.
    computed: bool,
}

/// What [`Check::as_run`] finds: the statement's parts, the analyses of what it reads by name alone, its
/// targets, and whether such a name must be computed.
type AsRun = (
    StatementParts,
    Vec<Arc<AnalyzedPlan>>,
    Vec<SecurableUse>,
    bool,
);

/// The statement that `EXPLAIN` holds, else `statement`.
fn explained(mut statement: Statement) -> Statement {
    while let Statement::Explain(e) = statement {
        statement = *e.statement;
    }
    statement
}

/// A relation that a statement reads by its name alone, as its run reads it.
enum NamedRead<'s> {
    /// Always the name of a table or view, never a file.
    Table(&'s DdlName),
    /// This query.
    Query(String),
}

/// The relation `statement` (whose spans index `text`) reads by its name alone. Its run analyzes it as a query:
/// a view there is read through to its tables, and a `MERGE` source may be a file (``csv.`/path` ``).
fn named_read<'s>(statement: &'s Statement, text: &str) -> Option<NamedRead<'s>> {
    match statement {
        Statement::Cache(c) => match &c.kind {
            CacheKind::Cache {
                name, query: None, ..
            } => Some(NamedRead::Table(name)),
            _ => None,
        },
        Statement::Merge(m) => match &m.source {
            MergeSource::Table { name, options, .. } => {
                Some(NamedRead::Query(table_source_text(name, options, text)))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Whether a user session may set `key`: neither an administrator's key nor a store key of the server's.
fn user_may_set(key: &str) -> bool {
    use krishiv_common::config::{SettableBy, lookup, resolve_alternative};
    let admin = lookup(key)
        .or_else(|| lookup(resolve_alternative(key)))
        .is_some_and(|entry| entry.settable_by == SettableBy::Admin);
    !admin && !krishiv_io::is_server_scoped_option(key)
}

/// Whether one of the statement's own options makes a run ask more than its targets: a store key, a path or a
/// secret. The options' spans index `text`.
fn asks_more(own: &[OwnOptions<'_>], text: &str) -> bool {
    own.iter().any(|own| {
        own.options.iter().any(|o| {
            let key = o
                .key
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            krishiv_io::is_server_scoped_option(&key)
                || (!own.path_is_target && key.eq_ignore_ascii_case("path"))
                || o.value.as_ref().is_some_and(|v| {
                    // A value whose text is not found counts: the check fails closed.
                    text.get(v.span.start..v.span.end).is_none_or(calls_secret)
                })
        })
    })
}

/// The object of one question.
fn object(securable: &Securable, privilege: Privilege) -> CheckedObject {
    CheckedObject {
        kind: securable_kind(securable).to_owned(),
        name: securable_name(securable),
        privilege: privilege.to_string(),
        write: privilege.changes(),
        via: Vec::new(),
        definer: false,
    }
}

fn listed(securables: &[SecurableUse]) -> Vec<CheckedObject> {
    securables
        .iter()
        .map(|s| object(&s.securable, s.privilege))
        .collect()
}

/// Adds what `plan` reads, once per chain of views.
fn read_objects(
    plan: &AnalyzedPlan,
    objects: &mut BTreeSet<CheckedObject>,
    incomplete: &mut BTreeSet<IncompleteReason>,
) {
    let definer = |name: &[String]| {
        plan.views
            .iter()
            .any(|v| v.security == ViewSecurity::Definer && v.name == name)
    };
    if plan
        .views
        .iter()
        .any(|v| v.security == ViewSecurity::Definer)
    {
        incomplete.insert(IncompleteReason::ViewNotExpanded);
    }
    let reads = reads_through(plan.plan.root(), &plan.views);
    for used in &plan.securables {
        let read = object(&used.securable, used.privilege);
        let is_view = match &used.securable {
            Securable::Table(_) => false,
            Securable::View(_) => true,
            _ => {
                objects.insert(read);
                continue;
            }
        };
        let mut found = false;
        for ReadThrough { via, .. } in reads
            .iter()
            .filter(|r| r.view == is_view && r.name == read.name)
        {
            found = true;
            if via.is_none() {
                incomplete.insert(IncompleteReason::Other);
            }
            objects.insert(CheckedObject {
                via: via.clone().unwrap_or_default(),
                definer: is_view && definer(&read.name),
                ..read.clone()
            });
        }
        if !found {
            // Which view it is read through is not known, so the list is not the whole answer.
            if !plan.views.is_empty() {
                incomplete.insert(IncompleteReason::Other);
            }
            objects.insert(read);
        }
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::secret::OptionValue;

    use super::*;

    /// What an analysis may ask of anything but a table, a view or a function is refused with its code, so a
    /// check runs no user code and opens no path or connection.
    #[test]
    fn the_policy_refuses_what_a_check_must_not_do() {
        for (securable, privilege, reason) in [
            (
                Securable::System("udf".to_owned()),
                Privilege::Usage,
                IncompleteReason::UserCodeAtAnalysis,
            ),
            (
                Securable::System("cluster".to_owned()),
                Privilege::Manage,
                IncompleteReason::Other,
            ),
            (
                Securable::Path(OptionValue::from_user("path", "file:/tmp/x")),
                Privilege::Select,
                IncompleteReason::PathRead,
            ),
        ] {
            let policy = CheckPolicy::default();
            assert!(matches!(
                policy.decide(&securable, privilege),
                AccessDecision::Deny { .. }
            ));
            assert_eq!(policy.notes().refused, BTreeSet::from([reason]));
        }
    }
}
