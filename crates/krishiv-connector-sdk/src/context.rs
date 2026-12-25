// SPDX-License-Identifier: Apache-2.0
//! Engine services handed to a connector. The engine implements [`ContextHost`]; the contexts are cheap clones.

use crate::{BoxFuture, ConnectorError};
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
    fn reserve(&self, bytes: usize) -> Result<Lease, ConnectorError>;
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
}
