// SPDX-License-Identifier: Apache-2.0
//! Engine services handed to a connector. The engine implements [`ContextHost`]; the contexts are cheap clones.

use crate::{BoxFuture, ConnectorError, SpoolStore, StateFiles};
use std::sync::{Arc, Mutex};

/// The engine's side of a [`Lease`]: its drop returns the bytes.
pub trait LeaseGuard: Send + Sync {
    /// Hold `bytes` in total from now on, more or fewer than before.
    ///
    /// # Errors
    /// The engine refused the growth; the lease keeps its former size.
    fn resize(&mut self, bytes: usize) -> Result<(), ConnectorError>;
}

/// A memory reservation; dropping it releases the bytes.
#[non_exhaustive]
pub struct Lease(Box<dyn LeaseGuard>);

impl Lease {
    /// Wrap the engine's guard.
    #[must_use]
    pub fn new(guard: Box<dyn LeaseGuard>) -> Self {
        Self(guard)
    }

    /// Hold `bytes` in total from now on, for a buffer that grows and shrinks.
    ///
    /// # Errors
    /// The engine refused the growth; the lease keeps its former size.
    pub fn resize(&mut self, bytes: usize) -> Result<(), ConnectorError> {
        self.0.resize(bytes)
    }
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("Lease")
    }
}

type Matcher = dyn Fn(&str) -> Result<bool, ConnectorError> + Send + Sync;

/// A compiled `java.util.regex` pattern, from [`StreamContext::java_pattern`]. Clones share it.
#[derive(Clone)]
#[non_exhaustive]
pub struct JavaPattern(Arc<Matcher>);

impl JavaPattern {
    /// Wrap the engine's matcher.
    #[must_use]
    pub fn new(
        matcher: impl Fn(&str) -> Result<bool, ConnectorError> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(matcher))
    }

    /// Whether the whole of `text` matches, as Java's `Matcher.matches`.
    ///
    /// # Errors
    /// The match took more steps than the engine allows.
    pub fn is_match(&self, text: &str) -> Result<bool, ConnectorError> {
        (self.0)(text)
    }
}

impl std::fmt::Debug for JavaPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JavaPattern")
    }
}

/// Work started with [`StreamContext::spawn`]; dropping it stops the work at its next wait.
#[must_use = "dropping it stops the work"]
#[non_exhaustive]
pub struct Background(Box<dyn Send + Sync>);

impl Background {
    /// Wrap the engine's guard, whose drop stops the work.
    pub fn new(guard: Box<dyn Send + Sync>) -> Self {
        Self(guard)
    }
}

impl std::fmt::Debug for Background {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("Background")
    }
}

/// What the engine provides. Implemented by the adapter; a connector never implements it.
pub trait ContextHost: Send + Sync {
    /// Resolves when the query is cancelled.
    fn cancelled(&self) -> BoxFuture<'static, ()>;
    /// Run `job` on a bounded blocking pool; resolves when it finishes (or errors when cancelled first).
    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> BoxFuture<'static, Result<(), ConnectorError>>;
    /// Add `delta` to the metric `connector.<name>`.
    fn add_metric(&self, name: &str, delta: u64);
    /// Reserve `bytes` of query memory.
    ///
    /// # Errors
    /// The engine refused the reservation.
    fn reserve(&self, bytes: usize) -> Result<Lease, ConnectorError>;
    /// Compile a `java.util.regex` pattern. The error's message says what is wrong with it.
    fn java_pattern(&self, _pattern: &str) -> Result<JavaPattern, ConnectorError> {
        Err(ConnectorError::unsupported("Java patterns"))
    }
    /// The milliseconds of a time string. The error's message says what is wrong with it.
    fn duration_ms(&self, _text: &str) -> Result<i64, ConnectorError> {
        Err(ConnectorError::unsupported("time strings"))
    }
    /// `text` without what looks like a credential. The default hides all of it.
    fn redact(&self, _text: &str) -> String {
        "***".to_owned()
    }
    /// The source's durable files.
    fn state(&self) -> Result<Arc<dyn StateFiles>, ConnectorError> {
        Err(ConnectorError::unsupported("state files"))
    }
    /// The temporary files of this run of the source.
    fn spool(&self) -> Result<Arc<dyn SpoolStore>, ConnectorError> {
        Err(ConnectorError::unsupported("temporary files"))
    }
    /// Run `work` beside the source until it ends, the guard is dropped or the query is cancelled.
    fn spawn(&self, _work: BoxFuture<'static, ()>) -> Result<Background, ConnectorError> {
        Err(ConnectorError::unsupported("background work"))
    }
}

macro_rules! context {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone)]
        #[non_exhaustive]
        pub struct $name {
            host: Arc<dyn ContextHost>,
        }

        impl $name {
            /// Build a context over the engine's host.
            #[must_use]
            pub fn new(host: Arc<dyn ContextHost>) -> Self {
                Self { host }
            }

            /// Resolves when the query is cancelled; select on it in long waits.
            pub fn cancelled(&self) -> BoxFuture<'static, ()> {
                self.host.cancelled()
            }

            /// Run synchronous driver code on the engine's bounded blocking pool.
            ///
            /// # Errors
            /// A cancellation, or the job never produced a value.
            pub fn spawn_blocking<T, F>(&self, f: F) -> BoxFuture<'static, Result<T, ConnectorError>>
            where
                T: Send + 'static,
                F: FnOnce() -> T + Send + 'static,
            {
                let slot = Arc::new(Mutex::new(None));
                let out = Arc::clone(&slot);
                let run = self.host.run_blocking(Box::new(move || {
                    let value = f();
                    if let Ok(mut g) = out.lock() {
                        *g = Some(value);
                    }
                }));
                Box::pin(async move {
                    run.await?;
                    let taken = slot.lock().ok().and_then(|mut g| g.take());
                    taken.ok_or_else(|| ConnectorError::io("blocking job produced no value"))
                })
            }

            /// Count `delta` under `connector.<name>` in the query's metrics.
            pub fn counter(&self, name: &str, delta: u64) {
                self.host.add_metric(name, delta);
            }

            /// Reserve query memory before buffering `bytes`.
            ///
            /// # Errors
            /// The engine refused the reservation.
            pub fn reserve(&self, bytes: usize) -> Result<Lease, ConnectorError> {
                self.host.reserve(bytes)
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(stringify!($name))
            }
        }
    };
}

context!(
    /// Services during planning (`plan_scan`).
    PlanContext
);
context!(
    /// Services during a read.
    ReadContext
);
context!(
    /// Services during a write.
    WriteContext
);
context!(
    /// Services of a stream, from its opening until the query ends.
    StreamContext
);

impl StreamContext {
    /// Compile a `java.util.regex` pattern, which options taken over from Spark are written in.
    ///
    /// # Errors
    /// The pattern is not valid, or uses a construct the engine does not have; the message says which,
    /// without naming the option.
    pub fn java_pattern(&self, pattern: &str) -> Result<JavaPattern, ConnectorError> {
        self.host.java_pattern(pattern)
    }

    /// The milliseconds of a time string (`30s`, `15min`), the value of an
    /// [`OptionKind::Duration`](crate::OptionKind::Duration).
    ///
    /// # Errors
    /// The text is not a time string; the message says why, without naming the option.
    pub fn duration_ms(&self, text: &str) -> Result<i64, ConnectorError> {
        self.host.duration_ms(text)
    }

    /// `text` without what looks like a credential: for a client library's message, which may quote its
    /// configuration. The connector removes its own secret option values first.
    #[must_use]
    pub fn redact(&self, text: &str) -> String {
        self.host.redact(text)
    }

    /// The source's durable files, which a later run of the same query finds again.
    ///
    /// # Errors
    /// The engine keeps no files for this source.
    pub fn state(&self) -> Result<Arc<dyn StateFiles>, ConnectorError> {
        self.host.state()
    }

    /// The temporary files of this run of the source.
    ///
    /// # Errors
    /// The engine keeps no files for this source.
    pub fn spool(&self) -> Result<Arc<dyn SpoolStore>, ConnectorError> {
        self.host.spool()
    }

    /// Run `work` beside the source, such as the reader of a connection that must be kept alive. Keep the
    /// answer as long as the source: the work stops when it is dropped, or when the query is cancelled.
    /// `work` reports its own errors, for example through a channel the source reads.
    ///
    /// # Errors
    /// The engine cannot run it.
    pub fn spawn(
        &self,
        work: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Background, ConnectorError> {
        self.host.spawn(Box::pin(work))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Host(AtomicU64);

    struct AtMostTen;

    impl LeaseGuard for AtMostTen {
        fn resize(&mut self, bytes: usize) -> Result<(), ConnectorError> {
            if bytes > 10 {
                return Err(ConnectorError::unsupported("too big"));
            }
            Ok(())
        }
    }

    impl ContextHost for Host {
        fn cancelled(&self) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }
        fn run_blocking(
            &self,
            job: Box<dyn FnOnce() + Send>,
        ) -> BoxFuture<'static, Result<(), ConnectorError>> {
            job();
            Box::pin(async { Ok(()) })
        }
        fn add_metric(&self, _name: &str, delta: u64) {
            self.0.fetch_add(delta, Ordering::Relaxed);
        }
        fn reserve(&self, bytes: usize) -> Result<Lease, ConnectorError> {
            if bytes > 10 {
                Err(ConnectorError::unsupported("too big"))
            } else {
                Ok(Lease::new(Box::new(AtMostTen)))
            }
        }
    }

    #[test]
    fn blocking_result_comes_back_and_metrics_count() {
        let host = Arc::new(Host(AtomicU64::new(0)));
        let cx = ReadContext::new(Arc::clone(&host) as Arc<dyn ContextHost>);
        assert_eq!(
            futures::executor::block_on(cx.spawn_blocking(|| 21 * 2)).unwrap(),
            42
        );
        cx.counter("rows", 5);
        cx.counter("rows", 2);
        assert_eq!(host.0.load(Ordering::Relaxed), 7);
        let mut lease = cx.reserve(4).unwrap();
        lease.resize(10).unwrap();
        assert_eq!(lease.resize(11).unwrap_err().message, "too big");
        assert!(cx.reserve(11).is_err());
        assert_eq!(format!("{cx:?}"), "ReadContext");
    }

    #[test]
    fn a_host_without_the_stream_services_refuses_them_and_hides_text() {
        let cx = StreamContext::new(Arc::new(Host(AtomicU64::new(0))));
        assert!(cx.java_pattern("a.*").is_err());
        assert!(cx.duration_ms("30s").is_err());
        assert_eq!(cx.redact("password=x"), "***");
        assert!(cx.state().is_err());
        assert!(cx.spool().is_err());
        assert!(cx.spawn(async {}).is_err());
    }

    #[test]
    fn a_pattern_asks_the_engines_matcher() {
        let p = JavaPattern::new(|t| Ok(t == "a"));
        assert!(p.is_match("a").unwrap());
        assert!(!p.is_match("b").unwrap());
        assert_eq!(format!("{p:?}"), "JavaPattern");
    }
}
