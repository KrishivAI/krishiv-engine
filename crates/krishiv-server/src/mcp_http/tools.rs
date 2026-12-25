// SPDX-License-Identifier: Apache-2.0
//! The query tools over a session of the caller's own (design 0.4-mcp-http §6.1).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_mcp::tools::{Answer, SessionLimits, SessionSource, Tools};
use krishiv_session::auth::{McpCaller, McpLimits, Role};
use krishiv_session::{Session, StreamRegistry};
use serde_json::{Map, Value};

use super::PrincipalTools;

/// Opens a session for a principal in a role.
pub type OpenSession = dyn Fn(Principal, Role) -> Result<Session, KrishivError> + Send + Sync;

/// How long the tools of a caller that sends nothing are kept, and with them its query history.
const IDLE: Duration = Duration::from_secs(60 * 60);

/// How many callers' tools are kept. Beyond it the least recently used go first, with their query history.
const MOST_KEPT: usize = 1024;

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

impl Kept {
    /// Whether a call holds the tools now. Such tools stay: new ones would count the caller's running
    /// calls from zero.
    fn in_use(&self) -> bool {
        Arc::strong_count(&self.tools) > 1
    }
}

/// What the write tool needs.
struct Writes {
    sessions: Arc<OpenSession>,
    /// Whether only [`Role::Admin`] has the tool.
    admin_only: bool,
}

/// The query tools of every caller. Each call runs in a new session, opened for the token's
/// principal, that allows reads only; `run_write` has sessions of its own ([`Self::with_writes`]).
pub struct SessionTools {
    sessions: Arc<OpenSession>,
    writes: Option<Writes>,
    /// The streaming queries of the server's runtime.
    streams: Option<Arc<StreamRegistry>>,
    limits: SessionLimits,
    kept: Mutex<HashMap<Key, Kept>>,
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
            writes: None,
            streams: None,
            limits: SessionLimits {
                max_rows: count(limits.max_rows),
                max_bytes: count(limits.max_bytes),
                max_seconds: limits.timeout.as_secs_f64(),
                max_cost: limits.max_cost,
                running: count(limits.concurrent),
            },
            kept: Mutex::default(),
        }
    }

    /// Adds the write tool, over the sessions `sessions` opens; their policy decides what a caller may
    /// write. With `admin_only`, the callers of the other roles do not see the tool: for a server
    /// where the role alone decides who writes.
    #[must_use]
    pub fn with_writes(mut self, sessions: Box<OpenSession>, admin_only: bool) -> Self {
        self.writes = Some(Writes {
            sessions: Arc::from(sessions),
            admin_only,
        });
        self
    }

    /// Lets `stream_status` report the streaming queries in `streams`, to each caller its own.
    #[must_use]
    pub fn with_streams(mut self, streams: Arc<StreamRegistry>) -> Self {
        self.streams = Some(streams);
        self
    }

    /// The write sessions, for a caller that has the tool.
    fn writes_of(&self, caller: &McpCaller) -> Option<&Arc<OpenSession>> {
        (self.writes.as_ref())
            .filter(|w| !w.admin_only || caller.role == Role::Admin)
            .map(|w| &w.sessions)
    }

    fn open_tools(&self, caller: &McpCaller) -> Tools {
        let mut tools = Tools::over_sessions(source(&self.sessions, caller), self.limits);
        if let Some(streams) = &self.streams {
            tools = tools.with_streams(Arc::clone(streams), principal_of(caller));
        }
        match self.writes_of(caller) {
            Some(sessions) => tools.with_writes(source(sessions, caller)),
            None => tools,
        }
    }

    fn of(&self, caller: &McpCaller, now: Instant) -> Arc<Tools> {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.retain(|_, k| k.in_use() || now.saturating_duration_since(k.used) < IDLE);
        let key = Key::of(caller);
        if kept.len() >= MOST_KEPT && !kept.contains_key(&key) {
            let oldest = kept
                .iter()
                .filter(|(_, k)| !k.in_use())
                .min_by_key(|(_, k)| k.used)
                .map(|(key, _)| key.clone());
            // None when a call holds every entry: the map then grows with the running calls only.
            if let Some(oldest) = oldest {
                kept.remove(&oldest);
            }
        }
        let entry = kept.entry(key).or_insert_with(|| Kept {
            tools: Arc::new(self.open_tools(caller)),
            used: now,
        });
        entry.used = now;
        Arc::clone(&entry.tools)
    }
}

/// The principal of `caller`'s sessions, and the owner of the streams it sees.
fn principal_of(caller: &McpCaller) -> Principal {
    let mut principal = Principal::new(&caller.principal, PrincipalKind::User);
    principal.groups.clone_from(&caller.groups);
    principal
}

/// The sessions `open` gives `caller`.
fn source(open: &Arc<OpenSession>, caller: &McpCaller) -> SessionSource {
    let principal = principal_of(caller);
    let (sessions, role) = (Arc::clone(open), caller.role);
    Arc::new(move || sessions(principal.clone(), role))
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

    fn can_write(&self, caller: &McpCaller) -> bool {
        self.writes_of(caller).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krishiv_session::auth::McpIssuer;

    fn caller(principal: &str) -> McpCaller {
        McpCaller {
            principal: principal.to_owned(),
            role: Role::Viewer,
            groups: Vec::new(),
            token_id: "t".to_owned(),
            issued_at: 0.0,
            expires_at: 0,
            issuer: McpIssuer::Local,
        }
    }

    fn tools() -> SessionTools {
        SessionTools {
            sessions: Arc::new(|_, _| unreachable!("no call is made")),
            writes: None,
            streams: None,
            limits: SessionLimits {
                max_rows: 1,
                max_bytes: 1,
                max_seconds: 1.0,
                max_cost: None,
                running: 1,
            },
            kept: Mutex::default(),
        }
    }

    fn keeps(tools: &SessionTools, principal: &str) -> bool {
        let kept = tools.kept.lock().unwrap();
        kept.contains_key(&Key::of(&caller(principal)))
    }

    #[test]
    fn the_least_recently_used_tools_not_in_use_go_first() {
        let tools = tools();
        let start = Instant::now();
        let at = |ms: usize| start + Duration::from_millis(ms as u64);
        let running = tools.of(&caller("u0"), at(0));
        for i in 1..MOST_KEPT {
            tools.of(&caller(&format!("u{i}")), at(i));
        }
        // A caller already kept drops nobody, and is now the most recent.
        tools.of(&caller("u1"), at(MOST_KEPT));
        assert!(keeps(&tools, "u2"));

        tools.of(&caller("new"), at(MOST_KEPT + 1));
        assert_eq!(tools.kept.lock().unwrap().len(), MOST_KEPT);
        assert!(!keeps(&tools, "u2"));
        for principal in ["u0", "u1", "u3", "new"] {
            assert!(keeps(&tools, principal), "{principal}");
        }
        drop(running);
    }

    #[test]
    fn idle_tools_go_unless_a_call_holds_them() {
        let tools = tools();
        let start = Instant::now();
        let running = tools.of(&caller("running"), start);
        tools.of(&caller("idle"), start);
        tools.of(&caller("new"), start + IDLE);
        assert!(keeps(&tools, "running"));
        assert!(!keeps(&tools, "idle"));
        drop(running);
    }
}
