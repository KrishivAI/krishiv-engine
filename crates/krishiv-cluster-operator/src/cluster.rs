// SPDX-License-Identifier: Apache-2.0
//! The API calls a pass makes, as a trait, and the answer classes it tells apart. [`crate::pass`] is written against
//! [`Cluster`], so it is tested without a cluster; [`crate::kube_cluster`] is the real one.

use std::future::Future;

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::{Pod, Service};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::api::DynamicObject;

use crate::crd::{KrishivCluster, KrishivClusterStatus};
use crate::replace::ReadPod;

/// A call that did not succeed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// The API server answered with an error status.
    #[error("the API server answered {code}: {message}")]
    Status {
        /// The HTTP status.
        code: u16,
        /// The answer's message.
        message: String,
    },
    /// No answer: a timeout or a lost connection, so what the server did is not known.
    #[error("no answer from the API server: {0}")]
    Lost(String),
}

impl ApiError {
    /// The HTTP status, when there was an answer.
    #[must_use]
    pub fn code(&self) -> Option<u16> {
        match self {
            Self::Status { code, .. } => Some(*code),
            Self::Lost(_) => None,
        }
    }
}

/// What `kubectl describe` shows under a cluster: something the operator did or could not do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// Whether it is a warning.
    pub warning: bool,
    /// One word for it, in `CamelCase`.
    pub reason: &'static str,
    /// What happened.
    pub message: String,
}

/// The calls on the operator's one namespace. Every read is from the API server, never from a cache, and every call is
/// bounded in time by its implementation. A read answers `None` for a 404. A replace succeeds only if the object is
/// still at the `resourceVersion` it carries; otherwise it is a 409.
pub trait Cluster {
    /// Reads the `KrishivCluster`, undecoded.
    fn object(&self, name: &str) -> impl Future<Output = Result<Option<DynamicObject>, ApiError>>;
    /// Reads the Service.
    fn service(&self, name: &str) -> impl Future<Output = Result<Option<Service>, ApiError>>;
    /// Reads the StatefulSet.
    fn stateful_set(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<Option<StatefulSet>, ApiError>>;
    /// Reads the pod.
    fn pod(&self, name: &str) -> impl Future<Output = Result<Option<Pod>, ApiError>>;
    /// Creates the Service.
    fn create_service(&self, service: &Service) -> impl Future<Output = Result<(), ApiError>>;
    /// Replaces the Service.
    fn replace_service(&self, service: &Service) -> impl Future<Output = Result<(), ApiError>>;
    /// Creates the StatefulSet.
    fn create_stateful_set(&self, set: &StatefulSet) -> impl Future<Output = Result<(), ApiError>>;
    /// Replaces the StatefulSet.
    fn replace_stateful_set(&self, set: &StatefulSet)
    -> impl Future<Output = Result<(), ApiError>>;
    /// Deletes the pod if it is still as `read`; otherwise it is a 409. A pod that is gone is a success.
    fn delete_pod(&self, name: &str, read: &ReadPod) -> impl Future<Output = Result<(), ApiError>>;
    /// Replaces the status of `object`.
    fn write_status(
        &self,
        object: &KrishivCluster,
        status: &KrishivClusterStatus,
    ) -> impl Future<Output = Result<(), ApiError>>;
    /// Writes an Event about `object`. Kubernetes deletes it after a while; nothing is decided on it.
    fn notify(
        &self,
        object: &KrishivCluster,
        notice: &Notice,
        now: &Time,
    ) -> impl Future<Output = Result<(), ApiError>>;
}
