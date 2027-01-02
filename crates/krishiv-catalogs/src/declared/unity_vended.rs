// SPDX-License-Identifier: Apache-2.0
//! Vended credentials of a Unity Catalog table (feature `unity` with `session`; design `0.4-unity.md` §4.2, UC-3):
//! [`UnityRefetch`], the [`VendedFetch`] that asks UC for one table's credential and operation, so the vended cache,
//! scopes, paths and refresh of [`super::vended`] serve Unity tables as they serve Iceberg REST ones.
//!
//! - **Route.** A `MANAGED` table asks the Delta REST API's table `credentials` by name (`0.4-unity.md` §0.4, §4.3:
//!   the route Spark's connector takes, and the only one a server with `use-delta-api-only` keeps for managed
//!   tables); any other asks `temporary-table-credentials` by `table_id`. Both answers parse to one
//!   `UcTemporaryCredentials` (`unity/credentials.rs`), so the rest is one path.
//!
//! - **Mapping.** One answer becomes one storage credential whose prefix is the answer's `url`, under the keys the
//!   Iceberg path keeps: S3 `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`; ADLS
//!   `adls.sas-token.<host>` (the host of the answer's `url`, the scope a read looks the token up by; a `url` without
//!   one is refused); GCS
//!   `gcs.oauth2.token`. `expiration_time` is each kind's expiry key (`s3.session-token-expires-at-ms`,
//!   `adls.sas-token-expires-at-ms.<host>`, `gcs.oauth2.token-expires-at`); an answer without one lives the default
//!   TTL. Unity has no table token.
//! - **Refusals** (`KRISHIV_CATALOG_LOCATION_REFUSED`, no ambient fallback): a non-managed table without a usable
//!   `table_id` (no request is sent); a `url` that is not the table location or a prefix of it (a bare scheme included); no
//!   credential for an object-store location. A credential Krishiv cannot use (no `url`, a cloud other than the
//!   location's, a negative expiry, a credential for a location that is no object store) is the same refusal with the
//!   detail in the `krishiv::catalog` log, keys only, never a value. No credential is accepted only for `file:`: any
//!   other location without one is refused here, whatever another crate's parser would make of it.
//! - **S3-compatible storage.** Unity Catalog 0.8.0 says when a key is for storage at an endpoint of its own, and
//!   that a client must not send such a key to AWS. Krishiv takes no endpoint from a catalog, so without one in the
//!   server's settings the read or write is refused before any storage request ([`super::vended::VendedRead::paths`]).
//! - **Scope.** The answer's `url` is the store scope of the scan, so a `url` that is a parent of the table location
//!   (allowed, §4.2) lets the scan read any path the Delta log names under that parent, absolute `add` paths included.
//!   That is the credential's own reach, and it is how Iceberg REST's prefixes are handled.
//! - **`file:`.** UC answers a `file:` table with no credential at all: that is the empty answer, and the read uses
//!   the embedded session's own paths.
//! - **One table per answer.** The cache key names a table by its name; an answer serves only the location it was
//!   fetched for ([`VendedFetch::serves`]), so a name dropped and created again in UC fetches anew.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::SecretString;
use krishiv_store::{ObjectScheme, parse_object_url};

use super::vended::{VendedAnswer, VendedClock, VendedFetch, VendedOp, refused_for};
use crate::iceberg_rest::types::StorageCredential;
use crate::iceberg_rest::vended::{
    ADLS_EXPIRES, ADLS_SAS, GCS_EXPIRES, GCS_TOKEN, S3_EXPIRES, S3_KEY_ID, S3_SECRET, S3_TOKEN,
    VendedPrefix,
};
use crate::location::LocationRule;
use crate::unity::{RestCaller, UcCredential, UcOperation, UcTemporaryCredentials, UnityClient};

/// [`VendedFetch`] of a Unity Catalog table: for its operation, the Delta REST API's table `credentials` of a
/// `MANAGED` table (the route a delta-api-only server keeps, and Spark's), else `temporary-table-credentials` for its
/// `table_id` (design `0.4-unity.md` §0.4, §4.3).
pub(crate) struct UnityRefetch {
    pub(crate) client: Arc<UnityClient>,
    pub(crate) caller: RestCaller,
    /// `None`: the table has no usable `table_id`, so no vended credential through `temporary-table-credentials`.
    pub(crate) table_id: Option<String>,
    pub(crate) op: VendedOp,
    /// A `MANAGED` table: its credentials come from the Delta REST API, by name.
    pub(crate) managed: bool,
    /// The schema and table as UC was asked for them (the Delta REST API's path).
    pub(crate) schema: String,
    pub(crate) name: String,
    pub(crate) catalog: String,
    pub(crate) relation: String,
    pub(crate) location: String,
}

impl std::fmt::Debug for UnityRefetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnityRefetch")
            .field("relation", &self.relation)
            .field("op", &self.op)
            .finish_non_exhaustive()
    }
}

impl VendedFetch for UnityRefetch {
    fn catalog(&self) -> &str {
        &self.catalog
    }

    fn relation(&self) -> &str {
        &self.relation
    }

    /// A new answer from the table's route (no table token: `_token` is always `None` for Unity).
    fn fetch_blocking(
        &self,
        _token: Option<&SecretString>,
        clock: &VendedClock,
    ) -> Result<VendedAnswer, KrishivError> {
        // A check never asks for storage credentials (ADR 0077 §4.3).
        if self.caller.metadata_only {
            return Err(refused_for(self, LocationRule::NoVendedCredential));
        }
        let op = match self.op {
            VendedOp::Read => UcOperation::Read,
            VendedOp::ReadWrite => UcOperation::ReadWrite,
        };
        let answer = if self.managed {
            self.client.delta_table_credentials_as(
                &self.caller,
                &self.schema,
                &self.name,
                op,
                &self.relation,
            )?
        } else {
            let Some(table_id) = self.table_id.as_deref() else {
                return Err(refused_for(self, LocationRule::NoVendedCredential));
            };
            self.client.temporary_table_credentials_as(
                &self.caller,
                table_id,
                op,
                &self.relation,
            )?
        };
        vended_answer(answer, &self.location, clock.now()).map_err(|u| match u {
            Unusable::NoCredential => refused_for(self, LocationRule::NoVendedCredential),
            Unusable::Outside => refused_for(self, LocationRule::OutsideVendedPrefixes),
            Unusable::Fault(detail) => {
                tracing::warn!(target: "krishiv::catalog", catalog = self.catalog, table = self.relation, detail, "a catalog vended a credential Krishiv cannot use");
                refused_for(self, LocationRule::NoVendedCredential)
            }
        })
    }

    /// An answer fetched for this table's location (one fetched for an earlier table of the same name is not).
    /// Locations are compared, not `table_id`s: an `EXTERNAL` table dropped and created again at the same location
    /// keeps the old answer until it expires, which is intended: the credential is scoped to the path, so it still
    /// reads it, and a store refusal forces a refresh (review 7ab36697b nit).
    fn serves(&self, answer: &VendedAnswer) -> bool {
        answer.location() == self.location
    }
}

/// Why an answer serves no read (module docs).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Unusable {
    /// No credential for an object-store location.
    NoCredential,
    /// The `url` is not the table location or a prefix of it.
    Outside,
    /// A credential Krishiv cannot use; the detail names no value.
    Fault(&'static str),
}

/// The vended answer of `answer` for the table at `location`, received at `fetched` (module docs).
pub(crate) fn vended_answer(
    answer: UcTemporaryCredentials,
    location: &str,
    fetched: SystemTime,
) -> Result<VendedAnswer, Unusable> {
    let table = parse_object_url(location).ok().filter(|u| {
        matches!(
            u.scheme,
            ObjectScheme::S3 | ObjectScheme::Gcs | ObjectScheme::Azure
        )
    });
    let none = || VendedAnswer::at(Vec::new(), BTreeMap::new(), location.to_owned(), fetched);
    let Some(table) = table else {
        return match answer.credential {
            UcCredential::None if is_file(location) => Ok(none()),
            UcCredential::None => Err(Unusable::NoCredential),
            _ => Err(Unusable::Fault(
                "a credential for a location that is not an object store",
            )),
        };
    };
    let want = match &answer.credential {
        UcCredential::None => return Err(Unusable::NoCredential),
        UcCredential::Aws { .. } => ObjectScheme::S3,
        UcCredential::AzureSas { .. } => ObjectScheme::Azure,
        UcCredential::GcpOauth { .. } => ObjectScheme::Gcs,
    };
    let url = answer
        .url
        .ok_or(Unusable::Fault("a temporary credential without its url"))?;
    // The SAS is keyed by the host a read looks it up by: the scope's, which is this `url` (not the table location,
    // whose `blob`/`dfs` spelling may differ for one account).
    let url_host = parse_object_url(&url).ok().and_then(|u| u.host);
    match VendedPrefix::parse(&url) {
        Ok(VendedPrefix::Scheme(_)) | Err(_) => return Err(Unusable::Outside),
        Ok(prefix) if !prefix.covers(&table) => return Err(Unusable::Outside),
        Ok(_) => {}
    }
    if table.scheme != want {
        return Err(Unusable::Fault(
            "a temporary credential of another cloud than the table location's",
        ));
    }
    let store_endpoint = answer.store_endpoint;
    let expires = answer
        .expiration_time_ms
        .map(|ms| {
            u64::try_from(ms)
                .map(|ms| SecretString::from(ms.to_string()))
                .map_err(|_| Unusable::Fault("a negative expiration_time"))
        })
        .transpose()?;
    let mut config = BTreeMap::new();
    let mut put = |key: String, value: SecretString| {
        config.insert(key, value);
    };
    match answer.credential {
        UcCredential::None => return Err(Unusable::NoCredential),
        UcCredential::Aws {
            access_key_id,
            secret_access_key,
            session_token,
        } => {
            put(S3_KEY_ID.to_owned(), access_key_id);
            put(S3_SECRET.to_owned(), secret_access_key);
            if let Some(t) = session_token {
                put(S3_TOKEN.to_owned(), t);
            }
            if let Some(e) = expires {
                put(S3_EXPIRES.to_owned(), e);
            }
        }
        UcCredential::AzureSas { sas_token } => {
            let host = url_host.as_deref().ok_or(Unusable::Fault(
                "an Azure credential whose url has no account host",
            ))?;
            put(format!("{ADLS_SAS}{host}"), sas_token);
            if let Some(e) = expires {
                put(format!("{ADLS_EXPIRES}{host}"), e);
            }
        }
        UcCredential::GcpOauth { oauth_token } => {
            put(GCS_TOKEN.to_owned(), oauth_token);
            if let Some(e) = expires {
                put(GCS_EXPIRES.to_owned(), e);
            }
        }
    }
    Ok(VendedAnswer::at(
        vec![StorageCredential {
            prefix: url,
            config,
        }],
        BTreeMap::new(),
        location.to_owned(),
        fetched,
    )
    .on_store_endpoint(store_endpoint.as_ref()))
}

/// Whether `location` is a `file:` URL (scheme case ignored).
fn is_file(location: &str) -> bool {
    location
        .get(..5)
        .is_some_and(|s| s.eq_ignore_ascii_case("file:"))
}
