// SPDX-License-Identifier: Apache-2.0
//! The Iceberg tables of a declared Unity catalog (design `0.4-unity.md` §0.2, UC-4): Unity Catalog serves their
//! metadata and credentials through its own Iceberg REST endpoint, so a declared `unity` catalog holds a read-only
//! [`RestCatalog`] for it, over the same server, authentication, egress rule and storage mode.
//!
//! Only the timeout and the response cap of the Unity catalog's limits are copied; the other limits are Iceberg
//! REST's defaults. `loadTable` vends a READ_WRITE credential to a table owner or a principal with `SELECT` and
//! `MODIFY` (`getLoadCredentialPrivileges`, v0.7.0) and the endpoint has no way to ask for less: Krishiv only reads
//! with it, but the credential may be wider than the read.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_session::catalog_decl::{CatalogDecl, CatalogStorage};

use super::table::{METADATA_TTL, RestCatalog};
use super::vended::VendedCache;
use crate::auth::tokens::RestAuth;
use crate::iceberg_rest::{RestClient, RestConfig};
use crate::location::LocationPolicy;
use crate::unity::UnityConfig;

/// Where the endpoint is under the server's URI (`ArmeriaServerBuilder.ICEBERG_RELATIVE_PATH`, v0.7.0).
const ICEBERG_PATH: [&str; 4] = ["api", "2.1", "unity-catalog", "iceberg"];

/// The Iceberg REST declaration of the Unity catalog `unity` declares: the warehouse is the UC catalog's name.
fn config(unity: &UnityConfig, storage: CatalogStorage) -> Result<RestConfig, KrishivError> {
    // A bad declaration is refused in Unity's words, not Iceberg REST's.
    unity.validate()?;
    let mut uri = unity.uri.clone();
    if let Ok(mut path) = uri.path_segments_mut() {
        path.pop_if_empty().extend(ICEBERG_PATH);
    }
    let mut config = RestConfig::new(uri.as_str())?;
    config.warehouse = Some(unity.catalog.clone());
    config.auth = unity.auth.clone();
    if let RestAuth::Delegated {
        forward: false,
        token_endpoint: endpoint @ None,
        ..
    } = &mut config.auth
    {
        *endpoint = Some(unity.exchange_endpoint()?);
    }
    config.vended_credentials = storage == CatalogStorage::Vended;
    config.allow_http = unity.allow_http;
    config.limits.request_timeout = unity.limits.request_timeout;
    config.limits.max_response_bytes = unity.limits.max_response_bytes;
    config.egress.clone_from(&unity.egress);
    Ok(config)
}

/// The read-only Iceberg catalog of `decl`, whose UC side is `unity`. Nothing connects until the first Iceberg table.
pub(super) fn catalog(
    decl: &CatalogDecl,
    unity: &UnityConfig,
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    vended: Arc<VendedCache>,
) -> Result<RestCatalog, KrishivError> {
    let client = RestClient::for_unity(
        decl.name.clone(),
        config(unity, decl.storage)?,
        policy,
        unity.own_exchange(),
    )?;
    Ok(RestCatalog::new(
        decl,
        matches!(
            decl.auth,
            krishiv_session::catalog_decl::CatalogAuth::Delegated { .. }
        ),
        Arc::new(client),
        METADATA_TTL,
        (false, krishiv_connectors_iceberg::CompactionOwner::Engine),
        vended,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delegated(forward: bool) -> RestAuth {
        RestAuth::Delegated {
            forward,
            audience: "uc".to_owned(),
            token_endpoint: None,
            scope: None,
            actor: None,
            limits: crate::auth::delegated::DelegationLimits {
                max_exchanges_per_minute: 1,
                max_distinct_exchanges_per_minute: 1,
            },
        }
    }

    #[test]
    fn the_declaration_keeps_the_server_path_and_unitys_exchange_endpoint() {
        let mut unity = UnityConfig::new("https://h/prefix/", "lake").unwrap();
        unity.auth = delegated(false);
        let got = config(&unity, CatalogStorage::AllowedPrefixes).unwrap();
        assert_eq!(
            got.uri.as_str(),
            "https://h/prefix/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(got.warehouse.as_deref(), Some("lake"));
        assert!(!got.vended_credentials);
        let RestAuth::Delegated {
            token_endpoint: Some(endpoint),
            ..
        } = got.auth
        else {
            panic!("{:?}", got.auth);
        };
        assert_eq!(
            endpoint.as_str(),
            "https://h/prefix/api/1.0/unity-control/auth/tokens"
        );

        // `forward` sends the caller's token, so no exchange endpoint is added.
        unity.auth = delegated(true);
        let got = config(&unity, CatalogStorage::Vended).unwrap();
        assert!(got.vended_credentials);
        assert!(matches!(
            got.auth,
            RestAuth::Delegated {
                token_endpoint: None,
                ..
            }
        ));
    }
}
