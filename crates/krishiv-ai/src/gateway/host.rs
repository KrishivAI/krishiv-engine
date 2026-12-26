// SPDX-License-Identifier: Apache-2.0
//! Where the provider `gateway` may run: not in a process, or a cluster, where other code could take a token.

use krishiv_common::error::KrishivError;
use krishiv_common::secret_ref::invalid;

use crate::{AiDeclarations, GATEWAY, PROVIDER_PREFIX};

/// What a process that would host the provider `gateway` is. The answers decide whether it may.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "four independent facts about a process, each named at the place that sets it"
)]
pub struct GatewayHost {
    /// The engine runs inside a user's own Python process, which can read its memory.
    pub python_process: bool,
    /// Queries run on other machines, to which a token would have to be sent.
    pub cluster: bool,
    /// The server runs users' Python functions.
    pub python_udfs: bool,
    /// The sandbox of those functions is in force.
    pub udf_sandbox: bool,
}

impl GatewayHost {
    /// Refuses `declared` when it has the provider `gateway` and this process may not host it. A server calls this
    /// before it starts, so that it does not start.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` that names the gateway's address setting and the reason.
    pub fn check(self, declared: &AiDeclarations) -> Result<(), KrishivError> {
        if declared.provider(GATEWAY).is_none() {
            return Ok(());
        }
        let reason = if self.python_process {
            "the provider gateway is for a server; it is not available inside a Python process"
        } else if self.cluster {
            "the provider gateway is not available on a cluster yet; run the server without workers"
        } else if self.python_udfs && !self.udf_sandbox {
            "the provider gateway needs the sandbox when the server runs Python functions; set krishiv.udf.sandbox \
             to on, or turn Python functions off"
        } else {
            return Ok(());
        };
        Err(invalid(
            &format!("{PROVIDER_PREFIX}{GATEWAY}.url"),
            GATEWAY,
            reason,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_never_shares_a_process_with_unconfined_code() {
        let gateway =
            AiDeclarations::parse([("krishiv.ai.provider.gateway.url", "https://gw.example/v1")])
                .unwrap();
        let other =
            AiDeclarations::parse([("krishiv.ai.provider.local.url", "http://localhost:1/v1")])
                .unwrap();
        let host = |python_process, cluster, python_udfs, udf_sandbox| GatewayHost {
            python_process,
            cluster,
            python_udfs,
            udf_sandbox,
        };
        for (host, reason) in [
            (host(false, false, false, false), None),
            (host(false, false, true, true), None),
            (host(false, false, true, false), Some("sandbox")),
            (host(false, true, false, false), Some("cluster")),
            (host(true, false, false, true), Some("Python process")),
        ] {
            host.check(&other).unwrap();
            match (host.check(&gateway), reason) {
                (Ok(()), None) => {}
                (Err(e), Some(reason)) => assert!(e.to_string().contains(reason), "{e}"),
                (got, _) => panic!("{host:?}: {got:?}"),
            }
        }
    }
}
