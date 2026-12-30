// SPDX-License-Identifier: Apache-2.0
//! A server-wide cap on the bytes of request messages being decoded and in
//! handler calls at once (`krishiv.connect.inflightDecodeBytes`, threat T-D1).
//!
//! [`DecodeBudgetLayer`] gives each request a hold that the decoder charges
//! ([`admit`]) and that is returned when the request's handler future ends. A
//! streaming request holds its latest message only. For a streamed reply the
//! handler future ends at the response head, so the cap does not bound the memory
//! of the executions that run after it. Nor does it bound the bytes tonic has
//! buffered before the decoder sees them.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use tokio::task::futures::TaskLocalFuture;
use tonic::Status;
use tower::Service;

/// Messages up to this size are never counted, so that `Interrupt`,
/// `ReleaseExecute` and the like get through while large plans fill the budget.
const EXEMPT_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct Budget {
    cap: usize,
    used: AtomicUsize,
}

/// What one request holds of the budget; returned on drop.
#[derive(Debug)]
pub(crate) struct Hold {
    budget: Arc<Budget>,
    bytes: AtomicUsize,
}

impl Hold {
    fn release(&self) {
        let held = self.bytes.swap(0, Ordering::Relaxed);
        self.budget.used.fetch_sub(held, Ordering::Relaxed);
    }

    /// Replaces what the request holds with `len` bytes. A message larger than
    /// the whole budget is admitted when nothing else is held, so the cap never
    /// makes a request that passes the size limit impossible.
    fn admit(&self, len: usize) -> Result<(), Status> {
        self.release();
        if len <= EXEMPT_BYTES {
            return Ok(());
        }
        let cap = self.budget.cap;
        self.budget
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let next = used.saturating_add(len);
                (used == 0 || next <= cap).then_some(next)
            })
            .map_err(|_| {
                // UNAVAILABLE is what Spark Connect clients retry.
                Status::unavailable(
                    "the server is decoding as many request bytes as \
                     krishiv.connect.inflightDecodeBytes allows; retry later",
                )
            })?;
        self.bytes.store(len, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.release();
    }
}

tokio::task_local! {
    static HOLD: Hold;
}

/// Charges a message of `len` bytes to the current request; a no-op outside
/// [`DecodeBudgetLayer`]. A spawned task is outside it: a request read there
/// would not be charged, so decode in the handler future.
pub(crate) fn admit(len: usize) -> Result<(), Status> {
    HOLD.try_with(|hold| hold.admit(len)).unwrap_or(Ok(()))
}

/// Puts every request under one shared budget.
#[derive(Debug, Clone)]
pub(crate) struct DecodeBudgetLayer(Arc<Budget>);

impl DecodeBudgetLayer {
    pub(crate) fn new(cap: usize) -> Self {
        Self(Arc::new(Budget {
            cap,
            used: AtomicUsize::new(0),
        }))
    }

    fn hold(&self) -> Hold {
        Hold {
            budget: Arc::clone(&self.0),
            bytes: AtomicUsize::new(0),
        }
    }
}

impl<S> tower::Layer<S> for DecodeBudgetLayer {
    type Service = DecodeBudgetService<S>;

    fn layer(&self, inner: S) -> DecodeBudgetService<S> {
        DecodeBudgetService {
            inner,
            layer: self.clone(),
        }
    }
}

/// The service [`DecodeBudgetLayer`] wraps around the router.
#[derive(Debug, Clone)]
pub(crate) struct DecodeBudgetService<S> {
    inner: S,
    layer: DecodeBudgetLayer,
}

impl<S: Service<R>, R> Service<R> for DecodeBudgetService<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = TaskLocalFuture<Hold, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> Self::Future {
        HOLD.scope(self.layer.hold(), self.inner.call(request))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    const BIG: usize = 4 * EXEMPT_BYTES;

    #[test]
    fn requests_share_one_budget_and_return_it_when_they_end() {
        let layer = DecodeBudgetLayer::new(BIG);
        let (first, second) = (layer.hold(), layer.hold());
        first.admit(BIG).unwrap();
        assert_eq!(second.admit(BIG).unwrap_err().code(), Code::Unavailable);
        second.admit(EXEMPT_BYTES).unwrap();
        drop(first);
        second.admit(BIG).unwrap();
    }

    #[test]
    fn a_stream_holds_its_latest_message_only() {
        let layer = DecodeBudgetLayer::new(BIG);
        let stream = layer.hold();
        for _ in 0..3 {
            stream.admit(BIG).unwrap();
        }
        assert_eq!(layer.0.used.load(Ordering::Relaxed), BIG);
    }

    #[test]
    fn a_message_over_the_budget_is_admitted_alone() {
        let layer = DecodeBudgetLayer::new(1);
        let (first, second) = (layer.hold(), layer.hold());
        first.admit(BIG).unwrap();
        assert!(second.admit(BIG).is_err());
    }
}
