// SPDX-License-Identifier: Apache-2.0
//! The Spark Connect gRPC server (layer L6, design P3-T001): the tonic
//! service over the generated stub, the authentication of every RPC, the session manager keyed
//! by the authenticated caller and session id, the limits applied before admission, and graceful
//! shutdown. Decoding and translation are `krishiv-connect`'s; the admin
//! HTTP server is `krishiv-server`'s; the process around both is
//! `krishiv server` (`krishiv-cli`).

#![forbid(unsafe_code)]
// The session future nests deeper with each statement path (UNDROP, SHOW DROPPED); the `Send` check of
// `execute::catalog_call::run` overflows the default limit of 128
// once the object-store listing of #1283 is in the same future. Boxing the awaits does not help (the
// `Send` proof is still needed at the coercion); `krishiv-mcp` raises it the same way.
#![recursion_limit = "256"]
// Requests decode only through `krishiv_connect::wire` (the codec here).
#![deny(clippy::disallowed_methods)]

mod analysis_gate;
pub mod analyze;
pub mod artifacts;
pub mod auth;
mod cache;
pub mod codec;
pub mod config;
pub mod cors;
pub mod data_source;
mod decode_budget;
pub mod errors;
pub mod execute;
#[cfg(feature = "function-catalog")]
mod function_store;
pub mod get_status;
pub mod host;
pub mod interrupt;
pub mod local;
#[cfg(all(target_os = "linux", feature = "streaming"))]
mod loopback;
pub mod manager;
pub mod operation;
pub mod sender;
pub mod server;
pub mod service;
pub mod statement;
pub mod status;
mod trace_errors;
pub mod udf;
pub use data_source::{LoadedSource, RegisteredSource, SourceSpec};
#[cfg(feature = "function-catalog")]
pub use function_store::SqliteFunctionStore;

pub use artifacts::{ArtifactLimits, ArtifactStore, SessionArtifacts};
pub use auth::{
    ACT_AS_GROUPS, ACT_AS_TENANT, ACT_AS_TOKEN, ACT_AS_USER, AuthLayer, Check, ConnectAuth,
    ExtraProvider, McpSessionFactory, OwnerSessionFactory, Rpc, SessionOwner, check_command,
    check_rpc, mcp_sessions, mcp_write_sessions, owner_sessions, provider_sessions, role_sessions,
};
pub use cors::{AllowedOrigins, CorsLayer};
pub use errors::SessionErrors;
pub use local::LocalServer;
pub use manager::{
    ManagerCounts, ProfileChoice, SessionEntry, SessionFactory, SessionLimits, SessionManager,
};
pub use operation::{ExecuteLimits, Operation, OperationState, Operations};
pub use server::{ConnectServer, ConnectServerConfig};
pub use service::ConnectService;
pub use statement::{
    DEFAULT_MAX_READS_PER_CALLER, ResultObjectStore, StatementApi, StatementConfig,
};
pub use status::status_of;
pub use udf::{FunctionStore, PythonArchive, RunnerConf, SessionUdfRuntime, StoreChange, UdfHost};
