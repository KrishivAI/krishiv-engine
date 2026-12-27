// SPDX-License-Identifier: Apache-2.0
//! Secret scopes (P4-T053, design `design/0.4-S9-secrets.md`): what `secret('<scope>', '<key>')`
//! reads.
//!
//! An administrator declares the scopes with `krishiv.secrets.<scope>.*` settings when the
//! runtime is built (`decl.rs`). They are not entries of the configuration registry: the runtime
//! takes them out of its settings, so neither `SET` nor a `system` table lists them, and nothing
//! changes them afterwards. `provider.rs` reads a key from the environment, from a directory or
//! from a provider the host registered ([`SecretProviderFactory`]). `scopes.rs` checks the
//! declarations against each other and against the other settings, and holds the resolver each
//! session gets: it asks the session's access policy for `USAGE` on the scope before it asks a
//! provider, at the first use and at every refresh.
//!
//! `USAGE` on a scope means trusted with its values: the engine keeps them out of its own output,
//! and does not restrict the endpoints they are sent to.

mod decl;
mod path;
mod provider;
mod scopes;
mod server;

#[cfg(test)]
mod canary;
#[cfg(test)]
mod tests;

pub use decl::is_secret_declaration_key;
pub use provider::{SecretProvider, SecretProviderFactory, SecretReadError};
pub use server::check_server_secrets;

pub(crate) use decl::is_secrets_key;
pub(crate) use scopes::{SecretScopes, SessionSecrets};

use std::sync::Arc;

impl crate::session::Session {
    /// The I/O context of this session's principal (E15, E12).
    pub(crate) fn scoped_io(&self) -> krishiv_io::IoContext {
        let io = crate::parquet_keys::attach(self.state.io.context(), &self.state.runtime)
            .with_principal(Arc::clone(&self.state.principal));
        let scopes = &self.runtime().secrets;
        if scopes.is_empty() {
            return io;
        }
        io.with_refreshed_secrets(
            Arc::new(SessionSecrets {
                scopes: Arc::clone(scopes),
                policy: Arc::clone(&self.state.policy),
            }),
            scopes.refresh(),
        )
    }
}
