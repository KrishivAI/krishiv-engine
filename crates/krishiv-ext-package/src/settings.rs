// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.extensions.*` settings, read into the policy, the verifier and the size limit of the checks.

use std::collections::HashSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::{env, fs};

use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, EXTENSIONS_ALLOW_UNSIGNED, EXTENSIONS_ALLOWED,
    EXTENSIONS_BLOCKED, EXTENSIONS_DIRECTORY, EXTENSIONS_MAX_PACKAGE_BYTES, EXTENSIONS_TRUST_ROOT,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use serde::Deserialize as _;

use crate::check::DEFAULT_MAX_PACKAGE_BYTES;
use crate::digest::Digest;
use crate::sigstore::SigstoreVerifier;
use crate::store::Store;
use crate::trust::{Publisher, TrustPolicy};

/// Where the engine runs, which decides whether unsigned packages can be allowed at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// A server, shared by its users.
    Server,
    /// Embedded in one user's own process.
    Embedded,
}

/// The extension settings of an engine. Read them from its startup configuration, never from a session's.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Who may provide extensions.
    pub policy: TrustPolicy,
    /// The largest package, in bytes.
    pub max_package_bytes: usize,
    trust_root: Option<PathBuf>,
    directory: Option<PathBuf>,
}

impl Settings {
    /// Reads the settings. A list with one wrong entry is refused as a whole.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a value that cannot be read, for a relative `directory` and for
    /// `allowUnsigned` on a server.
    pub fn from_config(config: &Config, mode: Mode) -> Result<Self, KrishivError> {
        let allowed = publishers(text(config, &EXTENSIONS_ALLOWED))?;
        let blocked = digests(text(config, &EXTENSIONS_BLOCKED))?;
        let allow_unsigned = config
            .get(&EXTENSIONS_ALLOW_UNSIGNED)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false);
        let policy = match mode {
            Mode::Server if allow_unsigned => {
                let reason = "a server never takes unsigned extensions";
                return Err(invalid(&EXTENSIONS_ALLOW_UNSIGNED, "true", reason));
            }
            Mode::Server => TrustPolicy::server(allowed, blocked),
            Mode::Embedded => TrustPolicy::embedded(allowed, blocked, allow_unsigned),
        };
        let max_package_bytes = config
            .get(&EXTENSIONS_MAX_PACKAGE_BYTES)
            .and_then(ConfigValue::as_size)
            .map_or(DEFAULT_MAX_PACKAGE_BYTES, |bytes| {
                usize::try_from(bytes).unwrap_or(usize::MAX)
            });
        let trust_root = text(config, &EXTENSIONS_TRUST_ROOT);
        let directory = match text(config, &EXTENSIONS_DIRECTORY) {
            "" => default_directory(|name| env::var_os(name)),
            given if PathBuf::from(given).is_absolute() => Some(PathBuf::from(given)),
            given => {
                let reason = "the path is not absolute";
                return Err(invalid(&EXTENSIONS_DIRECTORY, given, reason));
            }
        };
        Ok(Self {
            policy,
            max_package_bytes,
            trust_root: (!trust_root.is_empty()).then(|| PathBuf::from(trust_root)),
            directory,
        })
    }

    /// The store of installed packages.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when no folder is set and the environment names no home folder either.
    pub fn store(&self) -> Result<Store, KrishivError> {
        let reason = "neither this key nor KRISHIV_HOME is set, and the user has no home folder";
        self.directory
            .as_deref()
            .map(Store::at)
            .ok_or_else(|| invalid(&EXTENSIONS_DIRECTORY, "", reason))
    }

    /// The verifier of signatures, with the trust root of the settings or the built-in one.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the trust root cannot be read. The built-in one is then not used.
    pub fn verifier(&self) -> Result<SigstoreVerifier, KrishivError> {
        let Some(path) = &self.trust_root else {
            return SigstoreVerifier::public()
                .map_err(|reason| invalid(&EXTENSIONS_TRUST_ROOT, "", &reason));
        };
        fs::read_to_string(path)
            .map_err(|e| e.to_string())
            .and_then(|json| SigstoreVerifier::with_trust_root(&json))
            .map_err(|reason| invalid(&EXTENSIONS_TRUST_ROOT, &path.to_string_lossy(), &reason))
    }
}

fn text<'a>(config: &'a Config, entry: &'a ConfigEntry) -> &'a str {
    config
        .get(entry)
        .and_then(ConfigValue::as_str)
        .map_or("", str::trim)
}

/// The folder used when none is set. A variable that is empty or holds a relative path counts as not set.
fn default_directory(variable: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let folder = |name: &str| {
        variable(name)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    if let Some(home) = folder("KRISHIV_HOME") {
        return Some(home.join("extensions"));
    }
    let home = folder("HOME").or_else(|| folder("USERPROFILE"))?;
    Some(home.join(".krishiv").join("extensions"))
}

fn publishers(text: &str) -> Result<Vec<Publisher>, KrishivError> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    toml::de::ValueDeserializer::parse(text)
        .and_then(Vec::<Publisher>::deserialize)
        .map_err(|e| invalid(&EXTENSIONS_ALLOWED, text, e.message()))
}

fn digests(text: &str) -> Result<HashSet<Digest>, KrishivError> {
    text.split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse()
                .map_err(|reason: String| invalid(&EXTENSIONS_BLOCKED, part, &reason))
        })
        .collect()
}

fn invalid(entry: &ConfigEntry, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", entry.key),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    const ALLOWED: &str = r#"[{ repository = "acme/geo", repository_id = 42, workflow = ".github/workflows/release.yml", ref = "refs/tags/v*", names = ["acme_*"] }]"#;

    fn read(pairs: &[(&str, &str)], mode: Mode) -> Result<Settings, KrishivError> {
        let mut config = Config::new();
        for (key, value) in pairs {
            config.set(&format!("krishiv.extensions.{key}"), value)?;
        }
        Settings::from_config(&config, mode)
    }

    fn refused<T>(result: Result<T, KrishivError>, part: &str) {
        let error = result.err().expect("the settings were accepted");
        assert_eq!(error.error_class(), ErrorClass::KrishivInvalidConfigValue);
        assert!(error.to_string().contains(part), "{error}");
    }

    #[test]
    fn nothing_is_allowed_by_default() {
        for mode in [Mode::Server, Mode::Embedded] {
            let settings = read(&[], mode).unwrap();
            assert_eq!(settings.max_package_bytes, DEFAULT_MAX_PACKAGE_BYTES);
            assert!(!settings.policy.allows_unsigned());
            assert!(settings.policy.is_empty());
            assert!(settings.verifier().is_ok());
        }
    }

    #[test]
    fn the_lists_are_read() {
        let blocked = Digest::of(b"bad");
        let list = format!("{blocked}, {}", Digest::of(b"worse"));
        let settings = read(&[("allowed", ALLOWED), ("blocked", &list)], Mode::Server).unwrap();
        assert!(!settings.policy.is_empty());
        assert!(settings.policy.is_blocked(&blocked));
        assert!(!settings.policy.is_blocked(&Digest::of(b"good")));
    }

    #[test]
    fn a_wrong_entry_refuses_the_list() {
        for (allowed, part) in [
            ("acme/geo", "krishiv.extensions.allowed"),
            (r#"[{ repository = "acme/geo" }]"#, "missing field"),
            (&ALLOWED.replace("names", "name"), "unknown field"),
            (&ALLOWED.replace("acme/geo", "acme"), "owner/name"),
        ] {
            refused(read(&[("allowed", allowed)], Mode::Server), part);
        }
        let list = format!("{},ABC", Digest::of(b"bad"));
        let wrong = || read(&[("blocked", &list)], Mode::Server);
        refused(wrong(), "'ABC'");
        refused(wrong(), "krishiv.extensions.blocked");
    }

    #[test]
    fn only_an_embedded_engine_allows_unsigned_packages() {
        let unsigned = [("allowUnsigned", "true")];
        assert!(
            read(&unsigned, Mode::Embedded)
                .unwrap()
                .policy
                .allows_unsigned()
        );
        refused(read(&unsigned, Mode::Server), "allowUnsigned");
    }

    #[test]
    fn the_folder_is_the_key_or_a_home_folder() {
        let root = tempfile::tempdir().unwrap();
        let path = |name: &str| root.path().join(name);
        let default = |set: &[(&str, PathBuf)]| {
            default_directory(|name| {
                let found = set.iter().find(|(n, _)| *n == name);
                found.map(|(_, value)| value.clone().into_os_string())
            })
        };
        let user = path("user").join(".krishiv").join("extensions");
        assert_eq!(
            default(&[("KRISHIV_HOME", path("k")), ("HOME", path("user"))]),
            Some(path("k").join("extensions"))
        );
        for unusable in ["", "relative"] {
            assert_eq!(
                default(&[("KRISHIV_HOME", unusable.into()), ("HOME", path("user"))]),
                Some(user.clone())
            );
        }
        assert_eq!(default(&[("USERPROFILE", path("user"))]), Some(user));
        assert_eq!(default(&[]), None);

        let given = path("given");
        let settings = read(&[("directory", given.to_str().unwrap())], Mode::Server).unwrap();
        assert_eq!(settings.directory, Some(given));
        assert!(settings.store().unwrap().list().unwrap().is_empty());
        let nowhere = Settings {
            directory: None,
            ..settings
        };
        refused(nowhere.store(), "krishiv.extensions.directory");
        refused(read(&[("directory", "a/b")], Mode::Server), "not absolute");
    }

    #[test]
    fn a_trust_root_that_cannot_be_read_is_not_replaced_by_the_built_in_one() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("trusted_root.json");
        let settings = read(&[("trustRoot", path.to_str().unwrap())], Mode::Server).unwrap();
        refused(settings.verifier(), "krishiv.extensions.trustRoot");
        fs::write(&path, "{}").unwrap();
        refused(settings.verifier(), "krishiv.extensions.trustRoot");
    }
}
