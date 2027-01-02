// SPDX-License-Identifier: Apache-2.0
//! The object-store layer shared by the Krishiv engine and platform (ADR 0044).
//!
//! It holds URL parsing (`s3://`, `gs://`, `abfss://`, `https://`, `hf://`), store building from
//! Spark-style `fs.*` settings with typed secrets, and the pacing budgets per scheme. Request
//! scheduling, caches and memory accounting stay in `krishiv-io`. Settings come through
//! [`StoreSettings`], so an outside user needs no engine type:
//!
//! ```
//! use std::collections::BTreeMap;
//! use std::sync::Arc;
//! use krishiv_store::{StoreRegistry, parse_object_url};
//!
//! // `s3a://bucket/key` names the store `s3://bucket` and the key `key`.
//! let url = parse_object_url("s3a://bucket/warehouse/t/part-0.parquet")?;
//! assert_eq!(url.store_id.to_string(), "s3://bucket");
//! assert_eq!(url.key.as_ref(), "warehouse/t/part-0.parquet");
//!
//! // Settings are a plain map of Hadoop-style `fs.*` keys.
//! let mut settings = BTreeMap::new();
//! settings.insert("fs.s3a.endpoint".to_owned(), "http://127.0.0.1:9000".to_owned());
//! let registry = StoreRegistry::new(Arc::new(settings));
//!
//! // Without the `cloud` feature no cloud store is built, and the error says so.
//! if cfg!(not(feature = "cloud")) {
//!     assert!(registry.store(&url).is_err());
//! }
//! # Ok::<(), krishiv_common::error::KrishivError>(())
//! ```
//!
//! # Features
//! - `cloud`: the S3, GCS, Azure and web builders (`object_store`'s `aws`, `azure`, `gcp` and
//!   `http` features). Without it URLs still parse, so plans can qualify paths, but building a
//!   cloud store fails with `KRISHIV_UNSUPPORTED_FEATURE`.
#![forbid(unsafe_code)]

mod credentials;
mod directory;
pub mod egress;
mod error;
#[cfg(feature = "cloud")]
mod hf;
#[cfg(feature = "cloud")]
mod hf_write;
mod http_clients;
mod id;
mod policy;
mod refreshing;
mod scope;
mod settings;
pub mod signer_calls;
mod staged;
mod stores;
mod transient;

/// Whether this build has the cloud store builders (the `cloud` feature). Another crate in the
/// build can turn the feature on, so a dependent's own `cloud` feature does not decide it.
#[doc(hidden)]
pub const CLOUD_BUILDERS: bool = cfg!(feature = "cloud");

pub use credentials::{
    CredentialScope, CredentialSource, DEFAULT_REFRESH_SKEW, RefreshingProvider, ScopedCredential,
    effective_skew,
};
pub use directory::IsDirectory;
pub use error::Result;
#[cfg(feature = "cloud")]
pub use http_clients::DataOnlyClients;
pub use http_clients::SharedHttpClients;
#[cfg(feature = "cloud")]
pub use http_clients::policy::{NO_TLS_ROOTS, PolicyConnector, Redirects, is_missing_tls_roots};
pub use id::StoreId;
pub use policy::StorePolicy;
pub use refreshing::RefreshingStore;
pub use scope::CacheScope;
pub use settings::{SettingValue, StoreSettings};
pub use staged::StagedStore;
#[cfg(feature = "hdfs")]
pub use stores::hdfs::{
    HDFS_CONF_DIR, HDFS_KERBEROS_CACHE, HDFS_KERBEROS_KEYTAB, HDFS_KERBEROS_PRINCIPAL, HDFS_USER,
};
#[cfg(feature = "cloud")]
pub use stores::s3_endpoint_is_set;
pub use stores::{
    AZURE_ACCOUNT_KEY, AZURE_ACCOUNT_NAME, AZURE_AUTH_TYPE, AZURE_ENDPOINT,
    AZURE_OAUTH_ACCESS_TOKEN, AZURE_OAUTH_CLIENT_ENDPOINT, AZURE_OAUTH_CLIENT_ID,
    AZURE_OAUTH_CLIENT_SECRET, AZURE_OAUTH_MSI_AUTHORITY, AZURE_OAUTH_MSI_ENDPOINT,
    AZURE_OAUTH_MSI_TENANT, AZURE_OAUTH_PROVIDER_TYPE, AZURE_OAUTH_TOKEN_FILE, AZURE_SAS,
    AZURE_SAS_FIXED_TOKEN, AZURE_SAS_TOKEN_PROVIDER_TYPE, GCS_ENDPOINT, GCS_KEY, GCS_KEYFILE,
    GCS_STORAGE_ROOT_URL, HF_ENDPOINT, HF_TOKEN, ObjectScheme, OpenedStore, ParsedUrl,
    S3_ACCESS_KEY, S3_ENDPOINT, S3_ENDPOINT_REGION, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_KEY,
    S3_SESSION_TOKEN, StorePlace, StoreRegistry, is_server_scoped_option, is_store_option,
    parse_object_url,
};
#[cfg(feature = "cloud")]
pub use stores::{AwsCredentialChain, AwsKeys};
#[cfg(feature = "remote-signing")]
pub use stores::{RemoteSigner, SignRequest, SignedRequest};
pub use transient::TransientError;
