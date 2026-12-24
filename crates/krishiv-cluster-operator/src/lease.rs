// SPDX-License-Identifier: Apache-2.0
//! Leader election by a `Lease`: of the operators of one namespace, only the holder passes clusters.
//!
//! The holder renews every [`RENEW`] and counts itself out [`DEADLINE`] after its last renewal was **sent**. Another
//! operator takes the Lease only after seeing it unchanged for its whole duration ([`LEASE`]), by its own clock, so
//! the clocks of the nodes are never compared.
//!
//! The Lease does not fence: a write already sent when the Lease is lost can still arrive. What keeps that harmless
//! is that each write is a create or names the version it replaces. The same holds for a holder whose machine was
//! suspended: its clock stood still, so it can go on beside the new holder until its next renewal is refused.

use std::fmt;
use std::future::Future;

use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::Timestamp;
use tokio::time::{Duration, Instant};

use crate::cluster::ApiError;

/// The Lease's name unless an install chooses another. Two installs in one namespace with one name take turns; each
/// needs its own name, and its own clusters, for both to work.
pub const LEASE_NAME: &str = "krishiv-cluster-operator";
/// How long a Lease that nobody renews stays its holder's.
pub const LEASE: Duration = Duration::from_secs(15);
/// How long the holder goes on after its last renewal.
pub const DEADLINE: Duration = Duration::from_secs(10);
/// The time between two renewals, and between two looks at another operator's Lease.
pub const RENEW: Duration = Duration::from_secs(2);
const LEASE_SECONDS: i32 = 15;

/// The calls on the one Lease. A read answers `None` for a 404, and a replace succeeds only at the `resourceVersion`
/// it carries.
pub trait Leases {
    /// Reads the Lease.
    fn lease(&self) -> impl Future<Output = Result<Option<Lease>, ApiError>>;
    /// Creates the Lease, under the name it is read by.
    fn create_lease(&self, lease: &Lease) -> impl Future<Output = Result<(), ApiError>>;
    /// Replaces the Lease.
    fn replace_lease(&self, lease: &Lease) -> impl Future<Output = Result<(), ApiError>>;
}

/// Why the holder must stop.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Lost {
    /// The Lease names another holder.
    #[error("the lease is now held by {0}")]
    Taken(String),
    /// It could not be renewed in [`DEADLINE`].
    #[error("the lease could not be renewed in {DEADLINE:?}")]
    Expired,
}

#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    Held,
    /// Another operator's, for now.
    Other(String),
    /// Someone wrote it between the read and the write.
    Conflict,
}

/// Another holder's Lease as last seen.
#[derive(Debug)]
struct Sighting {
    version: Option<String>,
    since: Instant,
}

/// One operator's part in the election.
pub struct Election<L> {
    leases: L,
    identity: String,
    sighting: Option<Sighting>,
    /// When the last renewal that succeeded was sent.
    renewed: Instant,
}

impl<L> fmt::Debug for Election<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Election")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

impl<L: Leases> Election<L> {
    /// Takes part as `identity`, which no other process may ever use.
    pub fn new(leases: L, identity: String) -> Self {
        Self {
            leases,
            identity,
            sighting: None,
            renewed: Instant::now(),
        }
    }

    /// Waits until this operator holds the Lease.
    pub async fn acquire(&mut self) {
        let mut waiting_for = None;
        loop {
            match self.attempt().await {
                Ok(Attempt::Held) => return,
                Ok(Attempt::Other(holder)) => {
                    if waiting_for.as_ref() != Some(&holder) {
                        tracing::info!(holder, "waiting for the lease");
                        waiting_for = Some(holder);
                    }
                }
                Ok(Attempt::Conflict) => {}
                Err(e) => tracing::warn!("cannot take the lease: {e}"),
            }
            tokio::time::sleep(RENEW).await;
        }
    }

    /// Renews the Lease until it is lost. The work it guards must stop at once then.
    pub async fn hold(&mut self) -> Lost {
        loop {
            let deadline = self.renewed + DEADLINE;
            tokio::time::sleep_until(deadline.min(Instant::now() + RENEW)).await;
            if Instant::now() >= deadline {
                return Lost::Expired;
            }
            match tokio::time::timeout_at(deadline, self.attempt()).await {
                Ok(Ok(Attempt::Held | Attempt::Conflict)) => {}
                Ok(Ok(Attempt::Other(holder))) => return Lost::Taken(holder),
                Ok(Err(e)) => tracing::warn!("cannot renew the lease: {e}"),
                Err(_) => return Lost::Expired,
            }
        }
    }

    /// Gives the Lease up, if it is this operator's, so that the next one need not wait. Only for after the work has
    /// ended.
    ///
    /// # Errors
    /// A call failed; the Lease then runs out by itself.
    pub async fn release(self) -> Result<(), ApiError> {
        let Some(mut lease) = self.leases.lease().await? else {
            return Ok(());
        };
        let spec = lease.spec.get_or_insert_default();
        if spec.holder_identity.as_deref() != Some(&self.identity) {
            return Ok(());
        }
        spec.holder_identity = None;
        self.leases.replace_lease(&lease).await
    }

    async fn attempt(&mut self) -> Result<Attempt, ApiError> {
        // From before the write: whoever sees this renewal sees it later than this.
        let sent = Instant::now();
        let written = match self.leases.lease().await? {
            None => {
                let lease = Lease {
                    metadata: ObjectMeta::default(),
                    spec: Some(self.taken(LeaseSpec::default())),
                };
                self.leases.create_lease(&lease).await
            }
            Some(mut lease) => {
                let spec = lease.spec.take().unwrap_or_default();
                let holder = spec.holder_identity.clone().unwrap_or_default();
                let spec = if holder == self.identity {
                    LeaseSpec {
                        renew_time: Some(MicroTime(Timestamp::now())),
                        ..spec
                    }
                } else if holder.is_empty() || self.ran_out(&lease.metadata, &spec) {
                    self.taken(spec)
                } else {
                    return Ok(Attempt::Other(holder));
                };
                lease.spec = Some(spec);
                self.leases.replace_lease(&lease).await
            }
        };
        match written {
            Ok(()) => {
                self.renewed = sent;
                Ok(Attempt::Held)
            }
            Err(e) if e.code() == Some(409) => Ok(Attempt::Conflict),
            Err(e) => Err(e),
        }
    }

    /// Whether another's Lease has been seen unchanged for its duration. The time starts when a version is first
    /// **read**, not when that read was sent.
    fn ran_out(&mut self, meta: &ObjectMeta, spec: &LeaseSpec) -> bool {
        let now = Instant::now();
        let seconds = spec.lease_duration_seconds.and_then(|s| s.try_into().ok());
        let duration = seconds
            .filter(|s| *s > 0)
            .map_or(LEASE, Duration::from_secs);
        match &self.sighting {
            Some(s) if s.version == meta.resource_version => now >= s.since + duration,
            _ => {
                self.sighting = Some(Sighting {
                    version: meta.resource_version.clone(),
                    since: now,
                });
                false
            }
        }
    }

    /// `old` with this operator as its new holder.
    fn taken(&self, old: LeaseSpec) -> LeaseSpec {
        let now = MicroTime(Timestamp::now());
        LeaseSpec {
            holder_identity: Some(self.identity.clone()),
            lease_duration_seconds: Some(LEASE_SECONDS),
            acquire_time: Some(now.clone()),
            renew_time: Some(now),
            lease_transitions: Some(old.lease_transitions.map_or(0, |n| n.saturating_add(1))),
            ..old
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};

    use super::*;

    /// The API server's one Lease, with its version check.
    #[derive(Default)]
    struct Server {
        lease: RefCell<Option<Lease>>,
        version: Cell<u32>,
        /// Every call fails.
        down: Cell<bool>,
        /// No call is ever answered.
        silent: Cell<bool>,
        /// The next write is refused, as if another one came first.
        conflict: Cell<bool>,
    }

    impl Server {
        async fn answer(&self) -> Result<(), ApiError> {
            if self.silent.get() {
                std::future::pending::<()>().await;
            }
            if self.down.get() {
                return Err(status(503));
            }
            Ok(())
        }

        fn store(&self, lease: &Lease) {
            let mut lease = lease.clone();
            self.version.set(self.version.get() + 1);
            lease.metadata.resource_version = Some(self.version.get().to_string());
            *self.lease.borrow_mut() = Some(lease);
        }

        fn version(&self) -> Option<String> {
            let lease = self.lease.borrow();
            lease.as_ref()?.metadata.resource_version.clone()
        }

        fn spec(&self) -> LeaseSpec {
            self.lease.borrow().clone().unwrap().spec.unwrap()
        }

        fn holder(&self) -> Option<String> {
            self.spec().holder_identity
        }
    }

    fn status(code: u16) -> ApiError {
        let message = String::new();
        ApiError::Status { code, message }
    }

    impl Leases for &Server {
        async fn lease(&self) -> Result<Option<Lease>, ApiError> {
            self.answer().await?;
            Ok(self.lease.borrow().clone())
        }

        async fn create_lease(&self, lease: &Lease) -> Result<(), ApiError> {
            self.answer().await?;
            if self.conflict.take() || self.lease.borrow().is_some() {
                return Err(status(409));
            }
            self.store(lease);
            Ok(())
        }

        async fn replace_lease(&self, lease: &Lease) -> Result<(), ApiError> {
            self.answer().await?;
            if self.conflict.take() || lease.metadata.resource_version != self.version() {
                return Err(status(409));
            }
            self.store(lease);
            Ok(())
        }
    }

    fn election<'a>(server: &'a Server, identity: &str) -> Election<&'a Server> {
        Election::new(server, identity.to_owned())
    }

    #[test]
    fn the_holder_stops_before_the_lease_runs_out() {
        assert_eq!(
            Duration::from_secs(LEASE_SECONDS.unsigned_abs().into()),
            LEASE
        );
        assert!(DEADLINE + RENEW < LEASE);
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_operator_creates_the_lease() {
        let server = Server::default();
        election(&server, "a").acquire().await;
        let spec = server.spec();
        assert_eq!(spec.holder_identity.as_deref(), Some("a"));
        assert_eq!(spec.lease_duration_seconds, Some(LEASE_SECONDS));
        assert_eq!(spec.lease_transitions, Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewed_lease_is_never_taken() {
        let server = Server::default();
        let mut a = election(&server, "a");
        let mut b = election(&server, "b");
        a.acquire().await;
        let hour = Duration::from_secs(3600);
        tokio::select! {
            lost = a.hold() => panic!("{lost}"),
            () = b.acquire() => panic!("taken"),
            () = tokio::time::sleep(hour) => {}
        }
        assert_eq!(server.holder().as_deref(), Some("a"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_nobody_renews_is_taken_after_its_duration() {
        let server = Server::default();
        election(&server, "a").acquire().await;
        let start = Instant::now();
        election(&server, "b").acquire().await;
        let waited = start.elapsed();
        assert!(waited >= LEASE && waited <= LEASE + RENEW, "{waited:?}");
        assert_eq!(server.holder().as_deref(), Some("b"));
        assert_eq!(server.spec().lease_transitions, Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_duration_in_the_lease_counts() {
        let server = Server::default();
        election(&server, "a").acquire().await;
        let mut lease = server.lease.borrow().clone().unwrap();
        lease.spec.as_mut().unwrap().lease_duration_seconds = Some(60);
        server.store(&lease);
        let start = Instant::now();
        election(&server, "b").acquire().await;
        assert!(start.elapsed() >= Duration::from_secs(60));
    }

    #[tokio::test(start_paused = true)]
    async fn a_released_lease_is_taken_at_once() {
        let server = Server::default();
        let mut a = election(&server, "a");
        a.acquire().await;
        a.release().await.unwrap();
        assert_eq!(server.holder(), None);
        let start = Instant::now();
        election(&server, "b").acquire().await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn another_operators_lease_is_not_released() {
        let server = Server::default();
        election(&server, "a").acquire().await;
        election(&server, "b").release().await.unwrap();
        assert_eq!(server.holder().as_deref(), Some("a"));
    }

    #[tokio::test(start_paused = true)]
    async fn the_holder_stops_when_the_api_server_fails_or_is_silent() {
        for failure in [
            |s: &Server| s.down.set(true),
            |s: &Server| s.silent.set(true),
        ] {
            let server = Server::default();
            let mut a = election(&server, "a");
            a.acquire().await;
            let start = Instant::now();
            failure(&server);
            assert_eq!(a.hold().await, Lost::Expired);
            assert_eq!(start.elapsed(), DEADLINE);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_short_failure_and_a_conflict_do_not_lose_the_lease() {
        let server = Server::default();
        let mut a = election(&server, "a");
        a.acquire().await;
        server.down.set(true);
        // Two renewals fail, the third meets a conflict and the fourth, the last before the deadline, succeeds.
        let recovery = async {
            tokio::time::sleep(RENEW * 5 / 2).await;
            server.down.set(false);
            server.conflict.set(true);
            tokio::time::sleep(DEADLINE * 3).await;
        };
        tokio::select! {
            lost = a.hold() => panic!("{lost}"),
            () = recovery => {}
        }
        assert!(!server.conflict.get());
    }

    #[tokio::test(start_paused = true)]
    async fn the_holder_stops_when_another_took_the_lease() {
        let server = Server::default();
        let mut a = election(&server, "a");
        a.acquire().await;
        let mut lease = server.lease.borrow().clone().unwrap();
        lease.spec.as_mut().unwrap().holder_identity = Some("b".to_owned());
        server.store(&lease);
        assert_eq!(a.hold().await, Lost::Taken("b".to_owned()));
    }

    #[tokio::test(start_paused = true)]
    async fn of_two_operators_that_start_together_one_wins() {
        let server = Server::default();
        server.conflict.set(true);
        let mut a = election(&server, "a");
        // Refused: another create came first.
        assert_eq!(a.attempt().await, Ok(Attempt::Conflict));
        election(&server, "b").acquire().await;
        assert_eq!(a.attempt().await, Ok(Attempt::Other("b".to_owned())));
    }
}
