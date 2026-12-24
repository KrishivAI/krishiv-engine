// SPDX-License-Identifier: Apache-2.0
//! The Krishiv cluster operator: runs one Krishiv server per `KrishivCluster` object on Kubernetes.
//!
//! [`run`] names the clusters to look at, [`pass`] reads one cluster's objects and carries out what [`decide`], a
//! pure function, says. [`objects`] builds the Service and StatefulSet a spec asks for, and
//! [`replace`] says whether the running pod has to give way to a new one. [`lease`] lets one operator of a
//! namespace work at a time.
#![forbid(unsafe_code)]

pub mod cluster;
pub mod crd;
pub mod decide;
pub mod kube_cluster;
pub mod lease;
pub mod objects;
pub mod pass;
pub mod replace;
pub mod run;
pub mod settings;
