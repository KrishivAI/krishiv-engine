// SPDX-License-Identifier: Apache-2.0
//! What the shared HTTP client and token sources can fail with (design `0.4-unity.md` §3.1). Each catalog turns an
//! [`HttpError`] into its own error (`RestError`, `UnityError`) variant for variant, so what a user is told stays the
//! catalog's words. A status answer is not an error here: each catalog reads its own error body.

/// Which limit a response ran into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HttpLimit {
    /// The response body is larger than the byte limit.
    Bytes,
    /// The JSON nests deeper than the depth limit.
    Depth,
}

/// What a call through the shared client or a token source can fail with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HttpError {
    /// The call did not finish within its deadline (token fetch included).
    Timeout,
    /// A limit was exceeded: nothing was loaded.
    Limit(HttpLimit),
    /// The server answered with a redirect, which is never followed.
    Redirect(u16),
    /// A token endpoint answered with an error status other than a refusal.
    Status(u16),
    /// The token endpoint refused the client credentials; `error` is the OAuth `error` code only.
    TokenRefused {
        /// The HTTP status.
        status: u16,
        /// The OAuth2 `error` code, never `error_description`.
        error: Option<String>,
    },
    /// The response is not what the protocol says.
    Protocol(String),
    /// Connecting or reading failed.
    Transport(String),
    /// The HTTP client could not be built, so nothing was ever sent.
    Client {
        /// The builder's reason, for the log.
        detail: String,
        /// The system trust store is empty.
        no_tls_roots: bool,
    },
    /// The egress policy refused the host, before anything was sent.
    Egress(krishiv_store::egress::EgressRefusal),
    /// The catalog's `token = file:` could not be read when a request needed it (nothing was sent; the reason names
    /// no path and no token).
    TokenFile(String),
    /// A delegated catalog has no usable user token, or the IdP refused the exchange (Krishiv's own text).
    Delegation(String),
    /// A token-exchange limit was reached.
    DelegationLimit {
        /// What is counted.
        what: &'static str,
        /// The limit.
        value: usize,
        /// The key that sets it.
        config: &'static str,
    },
}
