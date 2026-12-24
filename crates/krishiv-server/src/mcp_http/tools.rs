// SPDX-License-Identifier: Apache-2.0
//! The query tools over a session of the caller's own (design 0.4-mcp-http §6.1).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_mcp::tools::{Answer, SessionLimits, SessionSource, Tools};
use krishiv_session::Session;
use krishiv_session::auth::{McpCaller, McpLimits, Role};
use serde_json::{Map, Value};

use super::PrincipalTools;

/// Opens a read-only session for a principal in a role.
pub type OpenSession = dyn Fn(Principal, Role) -> Result<Session, KrishivError> + Send + Sync;

/// How long the tools of a caller that sends nothing are kept, and with them its query history.
const IDLE: Duration = Duration::from_secs(60 * 60);

/// How often idle callers are looked for.
const SWEEP: Duration = Duration::from_secs(60);

/// The most callers whose tools are kept: one more drops those of the caller longest without a call.
/// Its running calls finish, and its next call starts a new query history.
const MAX_CALLERS: usize = 1024;

/// Whose tools they are: another role or other groups are another caller, so a query history never
/// crosses a change of rights.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    principal: String,
    role: Role,
    groups: Vec<String>,
}

impl Key {
    fn of(caller: &McpCaller) -> Self {
        let mut groups = caller.groups.clone();
        groups.sort_unstable();
        groups.dedup();
        Self {
            principal: caller.principal.clone(),
            role: caller.role,
            groups,
        }
    }
}

struct Kept {
    tools: Arc<Tools>,
    used: Instant,
}

/// The callers' tools, and when idle ones were last looked for.
#[derive(Default)]
struct Callers {
    kept: HashMap<Key, Kept>,
    swept: Option<Instant>,
}

impl Callers {
    fn tools(&mut self, key: Key, now: Instant, make: impl FnOnce() -> Tools) -> Arc<Tools> {
        let due = |at: Instant| now.saturating_duration_since(at) >= SWEEP;
        if self.swept.is_none_or(due) {
            self.swept = Some(now);
            self.kept
                .retain(|_, k| now.saturating_duration_since(k.used) < IDLE);
        }
        if let Some(entry) = self.kept.get_mut(&key) {
            entry.used = now;
            return Arc::clone(&entry.tools);
        }
        if self.kept.len() >= MAX_CALLERS {
            let oldest = self.kept.iter().min_by_key(|(_, k)| k.used);
            if let Some(oldest) = oldest.map(|(key, _)| key.clone()) {
                self.kept.remove(&oldest);
            }
        }
        let tools = Arc::new(make());
        let entry = Kept {
            tools: Arc::clone(&tools),
            used: now,
        };
        self.kept.insert(key, entry);
        tools
    }
}

/// The query tools of every caller. Each call runs in a new session, opened for the token's
/// principal, that allows reads only.
pub struct SessionTools {
    sessions: Arc<OpenSession>,
    limits: SessionLimits,
    callers: Mutex<Callers>,
}

impl std::fmt::Debug for SessionTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionTools")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl SessionTools {
    /// Tools over the sessions `sessions` opens, which must refuse everything but reads.
    #[must_use]
    pub fn new(sessions: Box<OpenSession>, limits: &McpLimits) -> Self {
        let count = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        Self {
            sessions: Arc::from(sessions),
            limits: SessionLimits {
                max_rows: count(limits.max_rows),
                max_bytes: count(limits.max_bytes),
                max_seconds: limits.timeout.as_secs_f64(),
                max_cost: limits.max_cost,
                running: count(limits.concurrent),
            },
            callers: Mutex::default(),
        }
    }

    fn of(&self, caller: &McpCaller, now: Instant) -> Arc<Tools> {
        let mut callers = self.callers.lock().unwrap_or_else(PoisonError::into_inner);
        callers.tools(Key::of(caller), now, || {
            Tools::over_sessions(self.source(caller), self.limits)
        })
    }

    fn source(&self, caller: &McpCaller) -> SessionSource {
        let mut principal = Principal::new(&caller.principal, PrincipalKind::User);
        principal.groups.clone_from(&caller.groups);
        let (sessions, role) = (Arc::clone(&self.sessions), caller.role);
        Arc::new(move || sessions(principal.clone(), role))
    }
}

impl PrincipalTools for SessionTools {
    fn call<'a>(
        &'a self,
        caller: &'a McpCaller,
        name: &'a str,
        args: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer> {
        let tools = self.of(caller, Instant::now());
        Box::pin(async move { tools.call(name, args).await })
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::InternalError;

    use super::*;

    fn key(principal: &str) -> Key {
        Key {
            principal: principal.to_owned(),
            role: Role::Operator,
            groups: Vec::new(),
        }
    }

    fn tools() -> Tools {
        let limits = SessionLimits {
            max_rows: 1,
            max_bytes: 1,
            max_seconds: 1.0,
            max_cost: None,
            running: 1,
        };
        Tools::over_sessions(
            Arc::new(|| {
                Err(InternalError {
                    message: "no session".to_owned(),
                }
                .into())
            }),
            limits,
        )
    }

    #[test]
    fn a_full_map_drops_the_caller_longest_without_a_call() {
        let mut callers = Callers::default();
        let start = Instant::now();
        let first = callers.tools(key("0"), start, tools);
        for n in 1..MAX_CALLERS {
            callers.tools(key(&n.to_string()), start + Duration::from_millis(1), tools);
        }
        let later = start + Duration::from_secs(1);
        assert!(Arc::ptr_eq(&first, &callers.tools(key("0"), later, tools)));
        callers.tools(key("one more"), later, tools);
        assert_eq!(callers.kept.len(), MAX_CALLERS);
        assert!(Arc::ptr_eq(&first, &callers.tools(key("0"), later, tools)));
    }

    #[test]
    fn idle_callers_are_dropped_at_the_next_sweep() {
        let mut callers = Callers::default();
        let start = Instant::now();
        callers.tools(key("ann"), start, tools);
        callers.tools(key("bo"), start + IDLE, tools);
        assert_eq!(callers.kept.len(), 1);
        assert!(callers.kept.contains_key(&key("bo")));
    }
}
