// SPDX-License-Identifier: Apache-2.0
//! Workspace automation logic, split out of `main` so it can be tested.

#![forbid(unsafe_code)]

pub mod admin_api;
pub mod budgets;
pub mod changelog;
pub mod ci;
pub mod ci_time;
pub mod codeql_proxy;
pub mod compat;
pub mod compat_summary;
pub mod compat_versions;
pub mod connect_coverage;
pub mod console;
pub mod coverage;
pub mod dev;
pub mod docs;
pub mod docs_analyze;
pub mod docs_errors;
pub mod docs_examples;
pub mod docs_ext;
pub mod docs_io;
pub mod docs_mv_reasons;
pub mod docs_sql;
pub mod file_size;
pub mod format_neutral;
pub mod hook_scope;
pub mod layering;
pub mod lint;
pub mod map;
pub mod metrics_gate;
pub mod package_pages;
pub mod packaging;
pub mod patches;
pub mod pgo;
pub mod policy;
pub mod precheck;
pub mod profile;
pub mod qerror;
pub mod quarantine;
pub mod regen;
pub mod registry_coverage;
pub mod release_bump;
pub mod release_check;
pub mod test_changed;
pub mod wheels;
