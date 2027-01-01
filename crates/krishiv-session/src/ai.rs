// SPDX-License-Identifier: Apache-2.0
//! What a session gives its AI functions: the providers, the limits, and the log of answers already received.
//!
//! [`SessionAi`] lives as long as the session. [`QueryAi`] is the [`AiRuntime`] of one query: it reads the
//! query's own settings snapshot, so a `SET` during a query does not change it.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use krishiv_ai::{AiDeclarations, HttpProvider, LOCAL, OPENAI_COMPATIBLE, ProviderDecl, Providers};
use krishiv_ai_sdk::{ModelProvider, ProviderError};
use krishiv_common::config::{
    AI_BATCH_MAX_INPUTS, AI_CACHE, AI_MAX_IN_FLIGHT_PER_SESSION, AI_MAX_IN_FLIGHT_PER_TASK,
    AI_MAX_RETRIES, AI_QUERY_MAX_COST, AI_QUERY_MAX_TOKENS, Config, ConfigEntry, ConfigValue,
};
use krishiv_common::error::{KrishivAiFunctionCallFailed, KrishivError};
use krishiv_common::token_price::Cost;
use krishiv_exec::ai_eval::{
    AiLimits, AiRuntime, CallLog, CallSink, MemoryCallLog, QueryUsage, ResolvedModel,
};
use tokio::sync::Semaphore;

pub(crate) mod gateway;

use gateway::{AiGateway, SessionGrantSlot};

/// The settings that say where a provider is and how to reach it.
const PROVIDER_PREFIX: &str = "krishiv.ai.provider.";

/// The AI state that all queries of one session share.
#[derive(Default)]
pub(crate) struct SessionAi {
    /// The providers added by [`insert_provider`](Self::insert_provider).
    providers: Mutex<Providers>,
    http: Arc<HttpProviders>,
    /// What the provider `gateway` calls models with.
    grant: Arc<SessionGrantSlot>,
    /// Requests in flight, for every query of the session together.
    limiter: Mutex<Limiter>,
    log: Mutex<SessionLog>,
}

/// The session's call log, and the provider settings its answers were received under.
#[derive(Default)]
struct SessionLog {
    provider_settings: Vec<(String, String)>,
    log: Arc<MemoryCallLog>,
}

/// The session's providers for servers with the OpenAI HTTP API, by id. One is kept from query to query while its
/// declaration stays the same, and with it the connections it has open.
#[derive(Default)]
struct HttpProviders(Mutex<BTreeMap<String, Arc<HttpProvider>>>);

impl HttpProviders {
    fn get(&self, id: &str, declaration: &ProviderDecl) -> Arc<HttpProvider> {
        let mut providers = lock(&self.0);
        if let Some(provider) = providers.get(id)
            && provider.declaration() == declaration
        {
            return Arc::clone(provider);
        }
        let provider = Arc::new(HttpProvider::new(id, declaration.clone()));
        providers.insert(id.to_owned(), Arc::clone(&provider));
        provider
    }
}

impl fmt::Debug for SessionAi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The provider settings stay out: they may name a credential.
        f.debug_struct("SessionAi").finish_non_exhaustive()
    }
}

/// The session's limit on requests in flight: one semaphore for every query,
/// so a changed limit still counts the requests already on their way.
#[derive(Debug, Default)]
struct Limiter {
    permits: Option<Arc<Semaphore>>,
    /// The permits the semaphore stands for, idle or held.
    size: usize,
}

impl Limiter {
    /// The semaphore, resized to `wanted`. A permit held by a request cannot
    /// be taken back: a later query takes the rest of a lowered limit.
    fn sized(&mut self, wanted: usize) -> Arc<Semaphore> {
        let permits = self.permits.get_or_insert_with(|| {
            self.size = wanted;
            Arc::new(Semaphore::new(wanted))
        });
        if wanted > self.size {
            permits.add_permits(wanted - self.size);
            self.size = wanted;
        } else {
            self.size -= permits.forget_permits(self.size - wanted);
        }
        Arc::clone(permits)
    }
}

impl SessionAi {
    /// The permits no request holds, once a query has made the limiter.
    #[cfg(test)]
    pub(crate) fn permits_available(&self) -> Option<usize> {
        let permits = lock(&self.limiter).permits.clone();
        permits.map(|p| p.available_permits())
    }

    /// The AI state of a new session. With `gateway` it has the provider of that id, whose first call fails until
    /// the session has a grant.
    pub(crate) fn new(gateway: Option<&AiGateway>) -> Self {
        let session = Self::default();
        if let Some(gateway) = gateway {
            let provider = gateway.provider(Arc::clone(&session.grant));
            session.insert_provider(Arc::new(provider));
        }
        session
    }

    /// Makes a provider available to the queries that start after this call. It takes the place of the HTTP
    /// provider that a declaration of the same id would give.
    pub(crate) fn insert_provider(&self, provider: Arc<dyn ModelProvider>) {
        lock(&self.providers).insert(provider);
    }

    /// The runtime of one query. Call it once per query, so that all parts of the query share one deadline and,
    /// with `krishiv.ai.cache=query`, one call log. `time_limit` is what the query may take from now.
    /// `calls` receives a record of every request.
    pub(crate) fn query(
        &self,
        config: Arc<Config>,
        time_limit: Option<Duration>,
        calls: Option<Arc<dyn CallSink>>,
    ) -> QueryAi {
        let limit = count(&config, &AI_MAX_IN_FLIGHT_PER_SESSION, 64);
        let permits = lock(&self.limiter).sized(limit.min(Semaphore::MAX_PERMITS));
        let log = if config.get(&AI_CACHE).and_then(ConfigValue::as_str) == Some("query") {
            Arc::default()
        } else {
            self.session_log(&config)
        };
        QueryAi {
            inserted: lock(&self.providers).clone(),
            http: Arc::clone(&self.http),
            permits,
            limits: limits(&config),
            // A limit too long for the clock is no limit.
            deadline: time_limit.and_then(|limit| Instant::now().checked_add(limit)),
            log,
            usage: Arc::new(usage(&config, calls)),
            config,
            models: OnceLock::new(),
        }
    }

    /// The session's log. A changed provider setting starts a new one: the same provider name may now lead to
    /// another server, and its answers are not the old server's.
    fn session_log(&self, config: &Config) -> Arc<MemoryCallLog> {
        let mut settings: Vec<(String, String)> = config
            .explicit_unregistered()
            .into_iter()
            .filter(|(key, _)| {
                // The declarations are read without regard to case, so this is too.
                key.get(..PROVIDER_PREFIX.len())
                    .is_some_and(|head| head.eq_ignore_ascii_case(PROVIDER_PREFIX))
            })
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        settings.sort_unstable();
        let mut session = lock(&self.log);
        if session.provider_settings != settings {
            *session = SessionLog {
                provider_settings: settings,
                log: Arc::default(),
            };
        }
        Arc::clone(&session.log)
    }
}

/// The AI runtime of one query.
pub(crate) struct QueryAi {
    config: Arc<Config>,
    /// Parsed at the first AI call, so a query without one never pays for it or fails on it.
    models: OnceLock<Models>,
    inserted: Providers,
    http: Arc<HttpProviders>,
    permits: Arc<Semaphore>,
    limits: AiLimits,
    deadline: Option<Instant>,
    log: Arc<MemoryCallLog>,
    usage: Arc<QueryUsage>,
}

/// The models a query's settings declare, and every provider it can reach.
struct Models {
    declarations: AiDeclarations,
    providers: Providers,
}

impl fmt::Debug for QueryAi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The settings stay out: they may name a credential.
        f.debug_struct("QueryAi")
            .field("limits", &self.limits)
            .field("deadline", &self.deadline)
            .field("log", &self.log)
            .finish_non_exhaustive()
    }
}

impl QueryAi {
    fn models(&self) -> Result<&Models, KrishivError> {
        if let Some(models) = self.models.get() {
            return Ok(models);
        }
        let declarations = AiDeclarations::parse(self.config.explicit_unregistered())?;
        Ok(self.models.get_or_init(|| {
            let mut providers = self.inserted.clone();
            for id in [LOCAL, OPENAI_COMPATIBLE] {
                if providers.get(id).is_none()
                    && let Some(declaration) = declarations.provider(id)
                {
                    providers.insert(self.http.get(id, declaration));
                }
            }
            Models {
                declarations,
                providers,
            }
        }))
    }
}

impl AiRuntime for QueryAi {
    fn resolve(&self, model: &str) -> Result<ResolvedModel, KrishivError> {
        // An empty name is a call without a model argument: it takes the default model.
        let name = (!model.is_empty()).then_some(model);
        let models = self.models()?;
        let found = models
            .providers
            .resolve(&models.declarations, name)
            .map_err(|error| resolve_error(model, &error))?;
        Ok(ResolvedModel::new(found.model, found.provider).with_price(found.price))
    }

    fn limits(&self) -> AiLimits {
        self.limits
    }

    fn session_permits(&self) -> Arc<Semaphore> {
        Arc::clone(&self.permits)
    }

    fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn call_log(&self) -> Option<Arc<dyn CallLog>> {
        let log: Arc<dyn CallLog> = Arc::<MemoryCallLog>::clone(&self.log);
        Some(log)
    }

    fn usage(&self) -> Option<Arc<QueryUsage>> {
        Some(Arc::clone(&self.usage))
    }
}

/// The error of a model name that leads to no provider.
fn resolve_error(model: &str, error: &ProviderError) -> KrishivError {
    KrishivAiFunctionCallFailed {
        function_name: "An AI function".to_owned(),
        model: if model.is_empty() {
            "(default)".to_owned()
        } else {
            model.to_owned()
        },
        reason: error.message().to_owned(),
    }
    .into()
}

fn limits(config: &Config) -> AiLimits {
    let mut limits = AiLimits::default();
    limits.max_inputs = count(config, &AI_BATCH_MAX_INPUTS, limits.max_inputs);
    limits.per_task = count(config, &AI_MAX_IN_FLIGHT_PER_TASK, limits.per_task);
    limits.max_retries = config
        .get(&AI_MAX_RETRIES)
        .and_then(ConfigValue::as_int)
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(limits.max_retries);
    limits
}

/// The counters of one query under `krishiv.ai.query.maxTokens` and `krishiv.ai.query.maxCost`. The configuration
/// refuses a value that is no number; one that got past it allows nothing rather than everything.
fn usage(config: &Config, calls: Option<Arc<dyn CallSink>>) -> QueryUsage {
    let tokens = config.get(&AI_QUERY_MAX_TOKENS).map(|value| {
        let value = value.as_int().and_then(|n| u64::try_from(n).ok());
        value.unwrap_or(0)
    });
    let cost = config
        .get(&AI_QUERY_MAX_COST)
        .map(|value| value.as_str().and_then(Cost::parse).unwrap_or(Cost::ZERO));
    QueryUsage::new(tokens, cost, calls)
}

/// A setting that counts something and is at least 1.
fn count(config: &Config, entry: &'static ConfigEntry, default: usize) -> usize {
    config
        .get(entry)
        .and_then(ConfigValue::as_int)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(default)
        .max(1)
}

/// A panic while the lock was held leaves whole entries behind, so the content is still good.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod query_tests;
#[cfg(test)]
mod tests;
