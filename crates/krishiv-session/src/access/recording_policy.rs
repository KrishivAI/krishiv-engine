// SPDX-License-Identifier: Apache-2.0
//! The policy of a streaming query's analysis: it decides as the session's policy does, and keeps what it allowed, for
//! the checks of the running query.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, RowColumnPolicy,
    Securable, authorize_read,
};

/// One right that an analysis had.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Allowed {
    pub(crate) principal: Principal,
    pub(crate) securable: Securable,
    pub(crate) privilege: Privilege,
    /// The row filter and column masks that the read was planned with.
    pub(crate) rows: Option<RowColumnPolicy>,
}

impl Allowed {
    /// Asks `policy` whether the right is still there, and not narrower than it was.
    ///
    /// # Errors
    /// The refusal a new analysis would give; `KRISHIV_UNSUPPORTED_FEATURE` when the rows or the columns the principal
    /// may read are others than the running query was planned with.
    pub(crate) async fn ask_again(&self, policy: &dyn AccessPolicy) -> Result<(), KrishivError> {
        let (securable, privilege) = (&self.securable, self.privilege);
        let now = authorize_read(policy, &self.principal, securable, privilege, privilege).await?;
        // Without a filter the principal may read all of it, which includes what the query reads.
        if now.is_none() || now == self.rows {
            return Ok(());
        }
        Err(crate::streaming::unsupported(format!(
            "going on with a streaming query after the row filter or the column masks on {securable} changed"
        )))
    }
}

/// Decides exactly as `inner` does, and notes each right it gave. A refusal is not noted: an analysis that goes on
/// after one does not need that right. Never a session's policy: only the analysis of a streaming query's start holds
/// it (`QueryEnv::set_quiet_denials`).
pub(crate) struct RecordingPolicy {
    inner: Arc<dyn AccessPolicy>,
    allowed: Mutex<Vec<Allowed>>,
}

impl RecordingPolicy {
    /// `inner`, with nothing noted.
    pub(crate) fn new(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            inner,
            allowed: Mutex::default(),
        }
    }

    /// Each right given until now, once, in the order they were first asked for.
    pub(crate) fn allowed(&self) -> Vec<Allowed> {
        self.allowed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn note(
        &self,
        principal: &Principal,
        securable: &Securable,
        privilege: Privilege,
        decision: &AccessDecision,
    ) {
        let (privilege, rows) = match decision {
            AccessDecision::Allow => (privilege, None),
            AccessDecision::AllowWith(rows)
                if privilege == Privilege::Select && matches!(securable, Securable::Table(_)) =>
            {
                (privilege, Some(rows.clone()))
            }
            // A filter is taken on the rows of a table only; elsewhere this answer lets the schema be seen.
            AccessDecision::AllowWith(_) => (Privilege::Browse, None),
            _ => return,
        };
        let new = Allowed {
            principal: principal.clone(),
            securable: securable.clone(),
            privilege,
            rows,
        };
        let mut allowed = self.allowed.lock().unwrap_or_else(PoisonError::into_inner);
        if !allowed.contains(&new) {
            allowed.push(new);
        }
    }
}

impl AccessPolicy for RecordingPolicy {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(async move {
            let decision = self.inner.check(principal, securable, privilege).await?;
            self.note(principal, securable, privilege, &decision);
            Ok(decision)
        })
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        self.inner.denied(principal, securable, privilege);
    }

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, items)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.inner.refusal_label()
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use krishiv_plan::analyzer::{PrincipalKind, TableIdent};

    use super::*;

    /// Gives one answer to every question.
    struct Answers(Mutex<AccessDecision>);

    impl AccessPolicy for Answers {
        fn version(&self) -> PolicyVersion {
            PolicyVersion(0)
        }

        fn check<'a>(
            &'a self,
            _: &'a Principal,
            _: &'a Securable,
            _: Privilege,
        ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
            let answer = self.0.lock().unwrap().clone();
            Box::pin(std::future::ready(Ok(answer)))
        }
    }

    fn denied() -> AccessDecision {
        AccessDecision::Deny {
            reason: "no".to_owned(),
        }
    }

    fn filtered(by: &str) -> AccessDecision {
        let filter = krishiv_sql::parse_and_lower_named_expression(
            by,
            &krishiv_sql::ParserOptions::default(),
            krishiv_plan::SourceId(0),
        );
        AccessDecision::AllowWith(RowColumnPolicy {
            row_filter: Some(filter.unwrap()),
            ..RowColumnPolicy::default()
        })
    }

    /// What is noted when `first` is the answer, and whether it still holds when `then` is.
    fn asked(first: AccessDecision, then: AccessDecision) -> (usize, bool) {
        let inner = Arc::new(Answers(Mutex::new(first)));
        let policy = RecordingPolicy::new(Arc::clone(&inner) as Arc<dyn AccessPolicy>);
        let who = Principal::new("ana", PrincipalKind::User);
        let table = Securable::Table(TableIdent {
            catalog: "c".to_owned(),
            namespace: vec!["n".to_owned()],
            name: "t".to_owned(),
        });
        for _ in 0..2 {
            block_on(policy.check(&who, &table, Privilege::Select)).unwrap();
        }
        *inner.0.lock().unwrap() = then;
        let noted = policy.allowed();
        let holds = (noted.iter()).all(|right| block_on(right.ask_again(&*inner)).is_ok());
        (noted.len(), holds)
    }

    #[test]
    fn a_right_is_noted_once_and_holds_until_it_is_narrower() {
        use AccessDecision::Allow;
        assert_eq!(asked(denied(), denied()), (0, true));
        assert_eq!(asked(Allow, Allow), (1, true));
        assert_eq!(asked(Allow, denied()), (1, false));
        assert_eq!(asked(Allow, filtered("a > 1")), (1, false));
        assert_eq!(asked(filtered("a > 1"), filtered("a > 1")), (1, true));
        assert_eq!(asked(filtered("a > 1"), filtered("a > 2")), (1, false));
        assert_eq!(asked(filtered("a > 1"), Allow), (1, true));
    }
}
