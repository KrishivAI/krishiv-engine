# krishiv-ext-package

**Layer:** L2 (depends on `krishiv-common` only among Krishiv crates; `cargo xtask layering`).
`krishiv-session` uses it for `INSTALL`, `LOAD` and `SHOW EXTENSIONS`. `LOAD` repeats the checks and then stops: running a component needs the WebAssembly host, which comes later.

## Purpose
Extension packages (ADR 0064): the `.kext` file, its manifest, the allow list of publishers and the local store.

## Key files
Paths are relative to this crate.
- `src/check.rs` `check`: the one way from bytes to a `CheckedPackage`, in a fixed order; the trait `VerifyBundle`
- `src/sigstore.rs` `SigstoreVerifier`: `VerifyBundle` on the `sigstore-verify` crate, offline, with a built-in or a given trust root
- `src/trust.rs` `TrustPolicy`, allow-list entries (`Publisher`) and `Signer`, the identity a bundle proves
- `src/manifest.rs` `manifest.toml`, `HOST_API`, names, versions and capabilities
- `src/archive.rs` the strict in-memory ZIP reader
- `src/store.rs` `Store`: `<directory>/v1/wasm/<name>/<version>/<sha256>.kext` and its bundle; `read_files`;
  `list` names what is there without checking it
- `src/settings.rs` `Settings`: the policy, the size limit and the trust root from the `krishiv.extensions.*` keys, per `Mode`
- `src/error.rs` `ExtensionError` (`KRISHIV_EXTENSION_INVALID`, `KRISHIV_EXTENSION_NOT_AVAILABLE`), one `Refusal` per check

## Invariants
- Fails closed: a missing bundle, a missing verifier or any doubt is a refusal. Only `TrustPolicy::embedded` can allow
  unsigned packages; `TrustPolicy::server` has no such option.
- Nothing inside a package is parsed before its signature and publisher are checked. (An allowed unsigned package has
  neither.)
- The signer is compared with the allow list first, as a claim; then the bundle must prove exactly that signer. Never
  `any_identity`, `skip_tlog_unsafe`, `skip_sct` or `skip_certificate_chain` of `sigstore-verify`.
- `Store::load` repeats every check with the policy of now. The folder is not trusted.
- Packages are never unpacked to disk. The ZIP reader refuses what it does not need instead of skipping it.
- A repository is matched by its number too: a name can be registered again by someone else.
- The manifest asks for capabilities; it never grants them.
- The manifest declares each function with its types and whether it is deterministic; nothing has a default. `Store::newest` picks the version `LOAD name` reads.

## ADRs (in `../krishiv-internal/adr/`)
0064, 0028, 0029

## Tests
`cargo nextest run -p krishiv-ext-package` · `cargo clippy -p krishiv-ext-package --all-targets -- -D warnings`
