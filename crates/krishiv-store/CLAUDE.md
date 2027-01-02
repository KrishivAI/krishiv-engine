# krishiv-store

**Layer:** L1 (may depend only on crates in L1 or lower; `cargo xtask layering`). Depends on `krishiv-common` and
`object_store` (plus the workspace's `async-trait`, `bytes`, `futures` and `tokio` with `sync` only; with `cloud` also `reqwest`, `humantime`, `serde_json`, `sha2` and `tokio/net` for the egress policy client; ADR 0044). Units S1-S4 of `design/P3-shared-storage-layer.md` are in.

## Purpose
The object-store layer the engine, the platform and the Iceberg bridge share: URL parsing, store building from `fs.*`
settings and per-read options, typed secrets, expiring per-location credentials with refresh, and the retry and pacing
policies. A published crate (manifest `publish = false` until the owner's first release): its public API is for outside
users.

## Key files
Paths are relative to this crate.
- `src/lib.rs` crate docs and re-exports; `src/stores.rs` (tests in `src/stores/tests.rs`) URL parsing (`ObjectScheme`, `ParsedUrl`, `parse_object_url`), the `fs.*` key constants, `StoreRegistry` (store building and caching per `StoreId`, per-read option overrides, `open`/`open_with_options` → `OpenedStore`) and the scheme builders (S3, GCS, Azure, https, `hf://` behind `cloud`)
- `src/hf.rs` (feature `cloud`) `HfStore`, the `hf://` store (read-only unless made by `StoreRegistry::staged_write`): files are read over HTTP from `resolve`, directories are listed through the Hub tree API (paged by `Link rel="next"`, same origin only) at the commit the revision names; a listed file's `e_tag` is `hf:<commit>:<oid>` and is read from `resolve/<commit>/` without a precondition
- `src/staged.rs` `StagedStore` (a store whose writes show only at `publish`); `src/hf_write.rs` (feature `cloud`) the staged changes of one `hf://` write job: `preupload`, LFS upload, one `commit` with the start commit as parent; the token goes only to the endpoint's origin, errors never carry a URL
- `src/directory.rs` `IsDirectory`, the source of `NotFound` for a path that is a directory (HDFS)
- `src/transient.rs` `TransientError`, the source of a store failure the reader asks again (re-exported by `krishiv-io`)
- `src/stores/azure.rs` the Azure/OneLake builder: the Fabric endpoint from the URL host (`AzureHost` in `stores.rs`: Azure Storage and OneLake hosts only; Azure store ids keep the host as its `dfs` name, so a printed path re-parses), the credential from Hadoop ABFS keys (`fs.azure.account.auth.type`, `oauth.provider.type` Client/Workload/Msi, `oauth2.*`, `sas.fixed.token`, plus Krishiv's `fs.azure.account.oauth2.access.token`) scoped `<key>[.<container>].<host>` as `AbfsConfiguration` does; an explicit credential builds from `MicrosoftAzureBuilder::new()`, never the `AZURE_*` environment; `tests/azure_auth.rs` (loopback Azure + Entra + IMDS stand-in, child process for the ambient environment)
- `src/stores/hdfs.rs` (feature `hdfs`, ADR 0080) `hdfs://` over `hdfs-native`: refused unless `StoreRegistry::with_local_hdfs` was called (only `krishiv-session`'s `EngineRuntime::query_stores` and `ScopedStores` do, for an embedded runtime) and refused under an enforcing egress policy; Kerberos (`fs.hdfs.kerberos.*`) through the system's library, loaded at run time, checked before the first connection, and with the client's open defaults closed (module doc); writes go to a hidden sibling and are renamed; `tests/hdfs_live.rs` needs a cluster (`KRISHIV_TEST_HDFS_URL`)
- `src/stores/instance_role.rs` the EC2 instance role of an S3 store with no other credential: a short retry budget until its first answer; no answer or a refusal (an error status object_store does not retry) is `Unauthenticated` naming the settings, a retryable error (5xx, 429, 408) gets the store's own budget (the three cases in the module doc; `tests/s3_no_credentials.rs`)
- `src/stores/aws_credentials.rs` `AwsCredentialChain` / `AwsKeys` (public, `cloud`): object_store's AWS credential order (static, web identity, container, instance role) for a client that signs its own requests (Glue); only an allowlist of `AWS_*` variables is read, so an S3 endpoint or checksum setting never touches it
- `src/settings.rs` `StoreSettings` (raw `fs.*` text by key, exact then ASCII case-insensitive; implemented for the engine's `Config`, `BTreeMap<String, String>`, `HashMap<String, String>` and `Arc<T>`); `src/id.rs` `StoreId` (redacting `Display`); `src/policy.rs` `StorePolicy` (pacing budgets per scheme); `src/error.rs` the `Result` alias and the two error helpers
- `src/credentials.rs` (S3) `CredentialScope`, `ScopedCredential`, `CredentialSource`, `RefreshingProvider<C>` over a shared `CredentialCache` (single flight, skew, never serves expired); `src/refreshing.rs` `RefreshingStore` (one forced refresh + one retry on an expired-token answer, and on any 403 of a HEAD, whose answer has no body)
- `StoreRegistry::with_source` (S4, in `src/stores.rs`): longest-prefix scopes, `#scope:<nonce>` ids, `on_release` on drop; `tests/scopes.rs`, `tests/refresh_http.rs` (loopback S3 stand-in)
- `src/http_clients.rs` `SharedHttpClients`: an object_store `HttpConnector` caching one HTTP client per client-options fingerprint (`ClientConfigKey` values; never for default headers or a DNS resolver), bounded at 64; `StoreRegistry::with_http_clients` makes S3/GCS/Azure/https stores connect through it (not `hf://`, whose token is a default header). One per runtime (the engine's `IoScheduler` owns it), never per process (design `design/P2-store-shared-http-client.md`)
- `src/signer_calls.rs` the process-wide count of requests to catalog signers (metric `krishiv.iceberg.signer.calls`)
- `src/egress.rs` (design P3-T067 §5.1) the egress address rule: `classify` (IANA special-purpose registries, 2025-10-09; mapped, compatible and NAT64 IPv6 checked as the embedded IPv4), `EgressPolicy` (`privateAddresses`, `allowedCidrs`, `ProviderEndpoints::from_env`: provider host names pinned, provider literals), `EgressScope` (per-client by-name exemptions, never link-local; `filter`, `check_endpoint`, `check_redirect`, `permits_request_literal`, `fingerprint`); refusals never name the address
- `src/http_clients/policy.rs` (feature `cloud`, §5.2 N2) `PolicyConnector`: Krishiv's copy of object_store 0.14.2's `ClientOptions::client()` with the egress resolver (`allow_invalid_certificates=true` refused: certificate verification stays on in server mode), a per-hop redirect policy (or none, `Redirects::None`, for `catalog_client` and `http2_client`, the latter offering HTTP/2), `no_proxy()` unless `krishiv.io.egress.proxy`, a literal-host check per request, and an empty system trust store named (`NO_TLS_ROOTS`, `is_missing_tls_roots`; a client allowed plain HTTP builds with no roots, HTTPS failing closed); `SharedHttpClients::with_egress` builds only policy clients, the policy in the fingerprint; the provider literals pass only on the clients of S3/GCS/Azure (ambient credential providers), `http(s)://` and `hf://` stores connect through `data_only()` (`DataOnlyClients`, no provider literals), and every configured endpoint is checked by the rule when a store is built (review 58a1 B2); on an object_store bump re-read `client()` (test `object_store_pin_reviewed`)
- `tests/settings.rs` (S2): every key resolves the same from a `Config` and from maps, case-insensitively

## Invariants
- No engine-internal type in a public signature: no `IoScheduler`, `MemoryPool`, plan, session or Arrow type. Settings
  come through `StoreSettings`, not `krishiv_common::config::Config` directly.
- Public API stability: after the first publish, changing or removing a public item needs an ADR (ADR 0044, 0026).
- Secrets (ADR 0038): sensitive values are `SecretString` from the moment they are read and exposed only at the
  object_store builder or credential call; `Debug`, errors and store ids never carry a secret or a key id.
- Store ids are unique per process (the `IoScheduler` is process-wide, one per engine runtime): scoped ids carry a random nonce; other ids built from settings with any `fs.*` key carry `#cfg:<hash>` of all of them (secrets through their keyed fingerprint), so sessions with different settings never share a store or a cache entry (`StoreRegistry::id_of`).
- Cargo features are additive: `cloud` (object_store `aws`, `azure`, `gcp`), `hdfs` (turns on `cloud`), later `remote-signing`.
- `#![forbid(unsafe_code)]`. No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0026, 0027, 0028, 0038, 0044

## Tests
`cargo nextest run -p krishiv-store --no-tests=pass` · `cargo clippy -p krishiv-store --all-targets -- -D warnings`
