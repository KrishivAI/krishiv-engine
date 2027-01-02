// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.extensions.*` entries (ADR 0064): who may provide extensions. All of them are startup settings: a
//! session that could change them could allow its own code.

use std::borrow::Cow;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &EXTENSIONS_ALLOWED,
    &EXTENSIONS_BLOCKED,
    &EXTENSIONS_DIRECTORY,
    &EXTENSIONS_TRUST_ROOT,
    &EXTENSIONS_ALLOW_UNSIGNED,
    &EXTENSIONS_MAX_PACKAGE_BYTES,
];

/// `krishiv.extensions.allowed`.
pub static EXTENSIONS_ALLOWED: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.allowed",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "The publishers whose extensions may be installed and loaded, as a TOML array of inline tables: `[{ repository = \"acme/geo\", repository_id = 42, workflow = \".github/workflows/release.yml\", ref = \"refs/tags/v*\", names = [\"acme_*\"] }]`. `ref` is a full branch or tag ref; a tag and a name may end with `*`. Optional: `issuer` (default: GitHub Actions) and `digests`, the SHA-256 digests of the only files allowed. Empty: no signed extension is allowed.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Security,
};

/// `krishiv.extensions.blocked`.
pub static EXTENSIONS_BLOCKED: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.blocked",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "SHA-256 digests (64 lower-case hexadecimal digits, separated by commas) of extension packages that are never installed or loaded, whoever signed them. It also stops a package that is already installed from being loaded.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Security,
};

/// `krishiv.extensions.directory`.
pub static EXTENSIONS_DIRECTORY: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.directory",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "The folder installed extension packages are kept in, as an absolute path. Empty: `extensions` in the folder of the environment variable `KRISHIV_HOME`, else `.krishiv/extensions` in the user's home folder. The folder is created by the first `INSTALL`; its files are checked again each time they are loaded.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Security,
};

/// `krishiv.extensions.trustRoot`.
pub static EXTENSIONS_TRUST_ROOT: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.trustRoot",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed(""))),
    doc: "Path of a Sigstore `trusted_root.json` file that replaces the built-in keys of Sigstore's public instance, for a private Sigstore instance or for newer keys than this build has. Empty: the built-in keys.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Security,
};

/// `krishiv.extensions.allowUnsigned`.
pub static EXTENSIONS_ALLOW_UNSIGNED: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.allowUnsigned",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Allow extension packages without a signature, while an extension is being written. Only for an engine embedded in your own process: a server refuses this setting.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Security,
};

/// `krishiv.extensions.maxPackageBytes`.
pub static EXTENSIONS_MAX_PACKAGE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.extensions.maxPackageBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(256 << 20)),
    doc: "The largest extension package that is installed or loaded, and the most its component may take when it is unpacked in memory.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::Sandbox,
};
