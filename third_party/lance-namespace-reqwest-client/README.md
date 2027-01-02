# lance-namespace-reqwest-client, trimmed

`src/models` of `lance-namespace-reqwest-client` 0.13.0 from crates.io (Apache-2.0, LICENSE), the
generated data types, unchanged but for an added SPDX line. The HTTP client (`src/apis`) and
reqwest are left out: the published crate turns on reqwest's `rustls-tls-native-roots`, which
brings `ring` into every build with the `lance` feature.

The root `Cargo.toml` patches it in, so it applies to builds of this repository only. Who takes
Krishiv's crates from crates.io gets the published client, and with it `ring`.

Remove it when a Lance release stops turning on that TLS feature. At any `lance-io` upgrade,
copy the models of the version it then asks for.
