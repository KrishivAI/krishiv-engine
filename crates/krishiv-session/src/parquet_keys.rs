// SPDX-License-Identifier: Apache-2.0
//! The runtime's Parquet key service: the `krishiv.parquet.encryption.*` settings and a service the host
//! registers, checked when the runtime is built.
//!
//! A master key is declared as `krishiv.parquet.encryption.keys.<id> = secret('<scope>','<key>')`. The
//! declarations are startup only and are taken out of the configuration, so no session lists them. A file
//! never names the service: the address a file states is not used.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::config::{
    Config, ConfigValue, PARQUET_ENCRYPTION_KEY_SERVICE, PARQUET_ENCRYPTION_MAX_CACHE_LIFETIME,
};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_io::{IoContext, ParquetKeyService, ParquetKeys, SecretsKeyService};

/// What the key of a master key declaration starts with; the rest is the master key's id.
const PREFIX: &str = "krishiv.parquet.encryption.keys.";

/// Whether `key` declares a Parquet master key (`krishiv.parquet.encryption.keys.<id>`): a setting of
/// the runtime's start, never of a session.
///
/// ```
/// use krishiv_session::is_parquet_keys_key;
/// assert!(is_parquet_keys_key("krishiv.parquet.encryption.keys.payroll"));
/// assert!(!is_parquet_keys_key("krishiv.parquet.encryption.keyService"));
/// ```
#[must_use]
pub fn is_parquet_keys_key(key: &str) -> bool {
    key.get(..PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(PREFIX))
}

/// The refusal of the setting `key`. It never repeats a declared value, which may be a key pasted by
/// mistake.
fn invalid(key: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: value.to_owned(),
        key: format!("\"{key}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// The next `'...'` literal of `text` and what follows it. A name holds no quote and no backslash.
fn literal(text: &str) -> Option<(&str, &str)> {
    let (name, rest) = text.trim_start().strip_prefix('\'')?.split_once('\'')?;
    (!name.is_empty() && !name.contains('\\')).then_some((name, rest.trim_start()))
}

/// The scope and key of `secret('<scope>','<key>')`.
fn reference(value: &str) -> Option<(String, String)> {
    let value = value.trim();
    let rest = value
        .get(..6)
        .filter(|w| w.eq_ignore_ascii_case("secret"))
        .and_then(|_| value.get(6..))?;
    let rest = rest.trim_start().strip_prefix('(')?;
    let (scope, rest) = literal(rest)?;
    let (key, rest) = literal(rest.strip_prefix(',')?)?;
    (rest == ")").then(|| (scope.to_owned(), key.to_owned()))
}

/// The keys of the runtime: `registered` is the host's own service, `declarations` the
/// `krishiv.parquet.encryption.keys.*` settings. `None` when the runtime has no key service.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for a declaration that is not a secret reference, for two services,
/// for a service without keys and for keys without the service that reads them.
pub(crate) fn build(
    declarations: &[(String, String)],
    config: &Config,
    registered: Option<Arc<dyn ParquetKeyService>>,
) -> Result<Option<Arc<ParquetKeys>>, KrishivError> {
    let setting = PARQUET_ENCRYPTION_KEY_SERVICE.key;
    let secrets = config
        .get(&PARQUET_ENCRYPTION_KEY_SERVICE)
        .and_then(ConfigValue::as_str)
        .is_some_and(|s| s.eq_ignore_ascii_case("secrets"));
    if let (false, Some((key, _))) = (secrets, declarations.first()) {
        return Err(invalid(
            key,
            "a master key",
            &format!("a master key is read only with {setting} = secrets"),
        ));
    }
    let service: Arc<dyn ParquetKeyService> = match (registered, secrets) {
        (Some(_), true) => {
            return Err(invalid(
                setting,
                "'secrets'",
                "the host registered a Parquet key service of its own; a runtime has one",
            ));
        }
        (Some(service), false) => service,
        (None, false) => return Ok(None),
        (None, true) => {
            let mut keys = BTreeMap::new();
            for (key, value) in declarations {
                let id = key.get(PREFIX.len()..).unwrap_or_default();
                // The option syntax `<key id>:<columns>;…` cannot name such an id.
                if id.is_empty() || id.contains([':', ';', ',']) || id.trim() != id {
                    return Err(invalid(
                        key,
                        "a master key",
                        "the id of a master key is not empty, has no ':', ';' or ',' and no space \
                         at either end",
                    ));
                }
                let secret = reference(value).ok_or_else(|| {
                    invalid(
                        key,
                        "the value (not shown)",
                        "a master key is declared as secret('<scope>','<key>')",
                    )
                })?;
                if keys.insert(id.to_owned(), secret).is_some() {
                    return Err(invalid(key, "a master key", "it is declared twice"));
                }
            }
            if keys.is_empty() {
                return Err(invalid(
                    setting,
                    "'secrets'",
                    "no master key is declared (krishiv.parquet.encryption.keys.<id>)",
                ));
            }
            Arc::new(SecretsKeyService::new(keys))
        }
    };
    let lifetime = config
        .get(&PARQUET_ENCRYPTION_MAX_CACHE_LIFETIME)
        .and_then(ConfigValue::as_duration)
        .unwrap_or_default();
    Ok(Some(Arc::new(ParquetKeys::new(service, lifetime))))
}

/// `io` with the keys of `runtime`, for the reads and writes of one of its sessions.
pub(crate) fn attach(io: IoContext, runtime: &crate::EngineRuntime) -> IoContext {
    match runtime.parquet_keys() {
        Some(keys) => io.with_parquet_keys(Arc::clone(keys)),
        None => io,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EngineRuntime, Session};

    const KEY: &str = "krishiv.parquet.encryption.keys.k1";
    const SERVICE: &str = "krishiv.parquet.encryption.keyService";

    fn start(settings: &[(&str, &str)]) -> Result<Arc<EngineRuntime>, KrishivError> {
        settings
            .iter()
            .fold(EngineRuntime::builder(), |b, (k, v)| b.config(*k, *v))
            .build()
    }

    fn refusal(settings: &[(&str, &str)]) -> String {
        start(settings).unwrap_err().to_string()
    }

    #[test]
    fn a_reference_names_a_scope_and_a_key() {
        let want = Some(("prod".to_owned(), "k1".to_owned()));
        assert_eq!(reference("secret('prod','k1')"), want);
        assert_eq!(reference(" SECRET ( 'prod' , 'k1' ) "), want);
        for bad in [
            "",
            "secret",
            "secret()",
            "secret('prod')",
            "secret('prod','k1'",
            "secret('prod','k1') x",
            "secret('','k1')",
            "secret('a\\','k1')",
            "secret(prod,k1)",
            "AAECAwQFBgcICQoLDA0ODw==",
            "sécret('a','b')",
        ] {
            assert_eq!(reference(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_runtime_has_keys_only_when_they_are_configured() {
        assert!(start(&[]).unwrap().parquet_keys().is_none());
        let rt = start(&[(SERVICE, "secrets"), (KEY, "secret('prod','k1')")]).unwrap();
        assert!(rt.parquet_keys().is_some());
    }

    #[test]
    fn a_wrong_declaration_refuses_the_start_and_shows_no_value() {
        let good = "secret('prod','k1')";
        let pasted = "AAECAwQFBgcICQoLDA0ODw==";
        let text = refusal(&[(SERVICE, "secrets"), (KEY, pasted)]);
        assert!(text.contains(KEY) && !text.contains(pasted), "{text}");
        let text = refusal(&[(KEY, pasted)]);
        assert!(
            text.contains("keyService = secrets") && !text.contains(pasted),
            "{text}"
        );
        assert!(refusal(&[(SERVICE, "secrets")]).contains("no master key is declared"));
        for id in ["", "a:b", "a;b", "a,b", " a"] {
            let key = format!("krishiv.parquet.encryption.keys.{id}");
            let text = refusal(&[(SERVICE, "secrets"), (&key, good)]);
            assert!(text.contains("the id of a master key"), "{id:?}: {text}");
        }
        let text = refusal(&[(SERVICE, "secrets"), (KEY, good), (KEY, good)]);
        assert!(text.contains("declared twice"), "{text}");
    }

    #[test]
    fn a_runtime_has_one_key_service() {
        let own: Arc<dyn ParquetKeyService> = Arc::new(SecretsKeyService::default());
        let rt = EngineRuntime::builder()
            .parquet_key_service(Arc::clone(&own))
            .build()
            .unwrap();
        assert!(rt.parquet_keys().is_some());
        let error = EngineRuntime::builder()
            .config(SERVICE, "secrets")
            .config(KEY, "secret('prod','k1')")
            .parquet_key_service(own)
            .build()
            .unwrap_err();
        assert!(error.to_string().contains("of its own"), "{error}");
    }

    #[test]
    fn a_session_neither_lists_nor_changes_the_keys() {
        let rt = start(&[(SERVICE, "secrets"), (KEY, "secret('prod','k1')")]).unwrap();
        let refused = Session::builder()
            .runtime(Arc::clone(&rt))
            .config(KEY, "secret('mine','k1')")
            .build()
            .err()
            .unwrap();
        assert_eq!(
            refused.error_class().name(),
            "CANNOT_MODIFY_STATIC_CONFIG",
            "{refused}"
        );
        let session = Session::builder().runtime(rt).build().unwrap();
        for key in [KEY, SERVICE] {
            assert!(!session.conf().is_modifiable(key), "{key}");
            let e = session.conf().set(key, "secret('mine','k1')").unwrap_err();
            assert_eq!(e.error_class().name(), "CANNOT_MODIFY_STATIC_CONFIG", "{e}");
        }
        assert!(session.conf().get(KEY).is_none());
    }
}
