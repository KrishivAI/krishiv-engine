// SPDX-License-Identifier: Apache-2.0
//! What a server checks before it serves with declared scopes. The runtime checks its own
//! settings when it is built; it never sees the listener's, so the binary calls this first.

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;

use super::decl::{parse, provider_key, refuse};
use super::scopes::{check_against, check_apart_from_data};
use crate::auth::AuthConfig;
use crate::grants::{AccessProvider, access_providers};

/// Refuses a server whose secret scopes would reach the wrong caller: a scope with no
/// authentication configured (every surface would then accept a caller without a principal), a
/// scope that covers a token, certificate or key of the listener, a scope whose directory is not apart
/// from the allowed local roots, and a `minRole` where an access provider other than `roles` decides. `settings` are all settings as given, the listener's
/// (`krishiv.auth.*`, `krishiv.server.tls.*`) included.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` naming the scope's key; never a value.
pub fn check_server_secrets(
    settings: &[(String, String)],
    config: &Config,
    auth: &AuthConfig,
) -> Result<(), KrishivError> {
    let decls = parse(settings)?;
    let Some(first) = decls.keys().next() else {
        return Ok(());
    };
    if !auth.is_configured() {
        return Err(refuse(
            &provider_key(first),
            "a server with secret scopes needs authentication (krishiv.auth.*): without it any \
             caller could use them",
        ));
    }
    if let Some((scope, _)) = decls.iter().find(|(_, d)| d.min_role_given)
        && let Some(other) = access_providers(config, false)?
            .into_iter()
            .find(|p| *p != AccessProvider::Roles)
    {
        return Err(refuse(
            &format!("krishiv.secrets.{scope}.minRole"),
            &format!(
                "minRole belongs to the roles access provider; under {} grant USAGE on the scope",
                other.as_str()
            ),
        ));
    }
    check_against(&decls, settings)?;
    check_apart_from_data(&decls, config)
}
