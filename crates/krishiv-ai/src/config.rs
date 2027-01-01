// SPDX-License-Identifier: Apache-2.0
//! The settings that declare models and providers, parsed by one pure function.
//!
//! ```text
//! krishiv.ai.model.default            = <name>
//! krishiv.ai.models.<name>.provider   = local | openai-compatible | gateway   (default local, when its url is set)
//! krishiv.ai.models.<name>.model      = the provider's own name     (default <name>)
//! krishiv.ai.models.<name>.version    = a pinned version
//! krishiv.ai.models.<name>.dimension  = 768                         (embedding models)
//! krishiv.ai.models.<name>.price.input  = 0.15                      (for a million input tokens)
//! krishiv.ai.models.<name>.price.output = 0.60                      (for a million output tokens)
//! krishiv.ai.provider.<id>.url        = http://localhost:11434/v1
//! krishiv.ai.provider.<id>.credential = env:NAME | file:/path
//! krishiv.ai.provider.gateway.url          = https://gateway.example/v1
//! krishiv.ai.provider.gateway.exchange_url = https://platform.example   (default the access check's host)
//! ```
//!
//! A model's name may hold dots (`gpt-4.1`): the field is the end of the key that matches one of the
//! fields.

use std::collections::BTreeMap;
use std::fmt::Display;

use krishiv_ai_sdk::ModelRef;
use krishiv_common::config::parse_millionths;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::REDACTED;
use krishiv_common::secret_ref::{SecretRef, invalid};
use krishiv_common::token_price::TokenPrice;
use url::{Host, Url};

/// The prefix of the keys that declare a model.
pub const MODELS_PREFIX: &str = "krishiv.ai.models.";
/// The prefix of the keys that declare a provider.
pub const PROVIDER_PREFIX: &str = "krishiv.ai.provider.";
/// The model of a call that names none.
pub const DEFAULT_MODEL_KEY: &str = "krishiv.ai.model.default";

/// The provider of a server the user runs, such as Ollama, vLLM or llama.cpp.
pub const LOCAL: &str = "local";
/// The provider of any other service with the OpenAI HTTP interface.
pub const OPENAI_COMPATIBLE: &str = "openai-compatible";

/// The provider that reaches models through the platform's AI gateway, as the person who opened the session. It has
/// no credential setting: each query exchanges the session's grant for a short-lived token.
pub const GATEWAY: &str = "gateway";

const PROVIDERS: [&str; 3] = [LOCAL, OPENAI_COMPATIBLE, GATEWAY];
const MODEL_FIELDS: &str = "provider, model, version, dimension, price.input, price.output";
const PROVIDER_FIELDS: &str = "url, credential";
const GATEWAY_FIELDS: &str = "url, exchange_url";
/// The largest dimension a model can declare. The largest models in use have a few thousand.
const MAX_DIMENSION: usize = 65_536;

/// Whether `key` declares a model or a provider, or names the default model. The prefix matches in any letter
/// case.
#[must_use]
pub fn is_declaration_key(key: &str) -> bool {
    key.eq_ignore_ascii_case(DEFAULT_MODEL_KEY)
        || strip_prefix_ci(key, MODELS_PREFIX).is_some()
        || is_server_only_key(key)
}

/// Whether only the server's own configuration may set `key` on a runtime that serves other callers: the address
/// and the credential of a provider. A session that could set them would send the server's credential, or other
/// users' text, to an address of its choice.
#[must_use]
pub fn is_server_only_key(key: &str) -> bool {
    strip_prefix_ci(key, PROVIDER_PREFIX).is_some()
}

/// Checks one declaration by itself, as `SET` gets them one at a time: the key's form and the value. That a
/// model's provider has an address, or that the default model is declared, is for [`AiDeclarations::parse`].
/// Any other key passes.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` for an unknown field or provider, or a value that cannot be used. An address
/// with a password in it is refused here, before a session stores it.
pub fn check_setting(key: &str, value: &str) -> Result<(), KrishivError> {
    let value = value.trim();
    let field = if key.eq_ignore_ascii_case(DEFAULT_MODEL_KEY) {
        ""
    } else if let Some(rest) = strip_prefix_ci(key, MODELS_PREFIX) {
        split(key, rest, MODEL_FIELDS)?.1
    } else if let Some(rest) = strip_prefix_ci(key, PROVIDER_PREFIX) {
        let (id, field) = split(key, rest, provider_fields(rest))?;
        if !PROVIDERS.contains(&id) {
            return Err(unknown_provider(key));
        }
        field
    } else {
        return Ok(());
    };
    set(&mut None, key, value)?;
    match field {
        "provider" if !PROVIDERS.contains(&value) => Err(unknown_provider(key)),
        "dimension" => dimension(key, value).map(drop),
        "price.input" | "price.output" => amount(key, value).map(drop),
        "url" | "exchange_url" => address(key, value).map(drop),
        "credential" => SecretRef::parse(key, value, false).map(drop),
        _ => Ok(()),
    }
}

/// A declared model.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ModelDecl {
    /// The model as a provider gets it.
    pub model: ModelRef,
    /// The id of the provider that serves it.
    pub provider: String,
    /// What its tokens cost, when declared.
    pub price: Option<TokenPrice>,
}

/// A declared provider.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProviderDecl {
    /// The address the paths of the interface are added to. It has no user name, password, query or fragment.
    pub url: Url,
    /// Where the credential comes from. It is read when a request is sent.
    pub credential: Option<SecretRef>,
    /// Where [`GATEWAY`] exchanges a session's grant for a token. `None` leaves the choice to the server, which
    /// uses the host of its access check.
    pub exchange_url: Option<Url>,
}

/// The models and providers a configuration declares.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AiDeclarations {
    models: BTreeMap<String, ModelDecl>,
    providers: BTreeMap<String, ProviderDecl>,
    default_model: Option<String>,
}

impl AiDeclarations {
    /// Reads the declarations in `settings` and ignores every other key. It connects to nothing and reads no
    /// credential, so a model server that is down does not stop a session from starting.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for an unknown field or provider, a value that cannot be used, a model of a
    /// provider without an address, or a default model that is not declared.
    pub fn parse<'a>(
        settings: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, KrishivError> {
        let mut models: BTreeMap<&str, Fields<'a>> = BTreeMap::new();
        let mut providers: BTreeMap<&str, Fields<'a>> = BTreeMap::new();
        let mut default = None;
        for (key, value) in settings {
            let value = value.trim();
            if key.eq_ignore_ascii_case(DEFAULT_MODEL_KEY) {
                set(&mut default, key, value)?;
            } else if let Some(rest) = strip_prefix_ci(key, MODELS_PREFIX) {
                let (name, field) = split(key, rest, MODEL_FIELDS)?;
                models.entry(name).or_default().set(field, key, value)?;
            } else if let Some(rest) = strip_prefix_ci(key, PROVIDER_PREFIX) {
                let (id, field) = split(key, rest, provider_fields(rest))?;
                if !PROVIDERS.contains(&id) {
                    return Err(unknown_provider(key));
                }
                providers.entry(id).or_default().set(field, key, value)?;
            }
        }
        let providers = providers
            .into_iter()
            .map(|(id, fields)| Ok((id.to_owned(), provider(id, &fields)?)))
            .collect::<Result<BTreeMap<_, _>, KrishivError>>()?;
        let models = models
            .into_iter()
            .map(|(name, fields)| Ok((name.to_owned(), model(name, &fields, &providers)?)))
            .collect::<Result<BTreeMap<_, _>, KrishivError>>()?;
        if let Some((key, name)) = default
            && !models.contains_key(name)
        {
            return Err(invalid(
                key,
                REDACTED,
                "no model with this name is declared",
            ));
        }
        Ok(Self {
            models,
            providers,
            default_model: default.map(|(_, name)| name.to_owned()),
        })
    }

    /// The model called `name`.
    #[must_use]
    pub fn model(&self, name: &str) -> Option<&ModelDecl> {
        self.models.get(name)
    }

    /// The models, in the order of their names.
    pub fn models(&self) -> impl Iterator<Item = &ModelDecl> {
        self.models.values()
    }

    /// The model of a call that names none.
    #[must_use]
    pub fn default_model(&self) -> Option<&ModelDecl> {
        self.models.get(self.default_model.as_deref()?)
    }

    /// The provider `id`.
    #[must_use]
    pub fn provider(&self, id: &str) -> Option<&ProviderDecl> {
        self.providers.get(id)
    }
}

/// The fields of one model or provider, each with the key that set it.
#[derive(Default)]
struct Fields<'a>(BTreeMap<&'a str, (&'a str, &'a str)>);

impl<'a> Fields<'a> {
    fn set(&mut self, field: &'a str, key: &'a str, value: &'a str) -> Result<(), KrishivError> {
        let mut slot = self.0.get(field).copied();
        set(&mut slot, key, value)?;
        self.0.extend(slot.map(|s| (field, s)));
        Ok(())
    }

    fn get(&self, field: &str) -> Option<(&'a str, &'a str)> {
        self.0.get(field).copied()
    }
}

/// Stores `value`, unless another spelling of the same key was there first: which one wins would depend on the
/// order of the settings.
fn set<'a>(
    slot: &mut Option<(&'a str, &'a str)>,
    key: &'a str,
    value: &'a str,
) -> Result<(), KrishivError> {
    match *slot {
        Some((earlier, _)) if earlier != key => Err(invalid(
            key,
            REDACTED,
            &format!("set twice: also as {earlier}"),
        )),
        _ if value.is_empty() => Err(invalid(key, "", "a value is required")),
        _ => {
            *slot = Some((key, value));
            Ok(())
        }
    }
}

/// `<name>.<field>` in two, when `field` is one of `fields`.
fn split<'a>(key: &str, rest: &'a str, fields: &str) -> Result<(&'a str, &'a str), KrishivError> {
    fields
        .split(", ")
        .find_map(|field| {
            let name = rest.strip_suffix(field)?.strip_suffix('.')?;
            (!name.is_empty()).then(|| (name, &rest[name.len() + 1..]))
        })
        .ok_or_else(|| {
            invalid(
                key,
                REDACTED,
                &format!("the key must be a name, a dot and one of {fields}"),
            )
        })
}

fn model(
    name: &str,
    fields: &Fields<'_>,
    providers: &BTreeMap<String, ProviderDecl>,
) -> Result<ModelDecl, KrishivError> {
    let (key, provider) = match fields.get("provider") {
        Some((key, id)) if !PROVIDERS.contains(&id) => return Err(unknown_provider(key)),
        Some((key, id)) => (key.to_owned(), id),
        None => (format!("{MODELS_PREFIX}{name}.provider"), LOCAL),
    };
    if !providers.contains_key(provider) {
        return Err(invalid(
            &key,
            provider,
            &format!("the provider has no address; set {PROVIDER_PREFIX}{provider}.url"),
        ));
    }
    let mut model = ModelRef::new(name, fields.get("model").map_or(name, |(_, value)| value));
    model.version = fields.get("version").map(|(_, value)| value.to_owned());
    model.dimension = fields
        .get("dimension")
        .map(|(key, value)| dimension(key, value))
        .transpose()?;
    Ok(ModelDecl {
        model,
        provider: provider.to_owned(),
        price: price(fields)?,
    })
}

/// The price of a model. An output price needs an input price: every request has input tokens, so its cost would
/// stay unknown.
fn price(fields: &Fields<'_>) -> Result<Option<TokenPrice>, KrishivError> {
    let read = |field| {
        fields
            .get(field)
            .map(|(key, value)| amount(key, value).map(|amount| (key, amount)))
            .transpose()
    };
    match (read("price.input")?, read("price.output")?) {
        (Some((_, input)), output) => Ok(Some(TokenPrice {
            input,
            output: output.map(|(_, amount)| amount),
        })),
        (None, Some((key, _))) => Err(invalid(
            key,
            "",
            "the model needs price.input as well; it may be 0",
        )),
        (None, None) => Ok(None),
    }
}

/// An amount in millionths. Zero is a price: a server the user runs may cost nothing for a token.
fn amount(key: &str, value: &str) -> Result<u64, KrishivError> {
    parse_millionths(value).ok_or_else(|| {
        invalid(
            key,
            value,
            "an amount such as 0.15 is required, with at most six digits after the point",
        )
    })
}

fn dimension(key: &str, value: &str) -> Result<usize, KrishivError> {
    value
        .parse()
        .ok()
        .filter(|d| (1..=MAX_DIMENSION).contains(d))
        .ok_or_else(|| {
            invalid(
                key,
                REDACTED,
                &format!("a whole number from 1 to {MAX_DIMENSION} is required"),
            )
        })
}

/// The fields of the provider that `rest`, a key without its prefix, belongs to.
fn provider_fields(rest: &str) -> &'static str {
    match rest.split_once('.') {
        Some((GATEWAY, _)) => GATEWAY_FIELDS,
        _ => PROVIDER_FIELDS,
    }
}

fn provider(id: &str, fields: &Fields<'_>) -> Result<ProviderDecl, KrishivError> {
    let credential = fields
        .get("credential")
        .map(|(key, value)| SecretRef::parse(key, value, false))
        .transpose()?;
    let Some((key, text)) = fields.get("url") else {
        return Err(invalid(
            &format!("{PROVIDER_PREFIX}{id}.url"),
            "",
            "the provider needs an address",
        ));
    };
    let url = address(key, text)?;
    if credential.is_some() && url.scheme() == "http" && !is_loopback(&url) {
        return Err(invalid(
            key,
            REDACTED,
            "a credential is sent only over https, or to this machine",
        ));
    }
    let exchange = fields
        .get("exchange_url")
        .map(|(key, text)| Ok::<_, KrishivError>((key, address(key, text)?)))
        .transpose()?;
    if id == GATEWAY {
        // Both addresses get a token on every request.
        for (key, url) in [Some((key, &url)), exchange.as_ref().map(|(k, u)| (*k, u))]
            .into_iter()
            .flatten()
        {
            if url.scheme() == "http" && !is_loopback(url) {
                return Err(invalid(
                    key,
                    REDACTED,
                    "the gateway is reached only over https, or on this machine",
                ));
            }
        }
    }
    Ok(ProviderDecl {
        url,
        credential,
        exchange_url: exchange.map(|(_, url)| url),
    })
}

/// `text` as an HTTP address. A refused address is never shown: it may hold a password or a token.
fn address(key: &str, text: &str) -> Result<Url, KrishivError> {
    let refuse = |reason: &dyn Display| invalid(key, REDACTED, &reason.to_string());
    let url = Url::parse(text).map_err(|e| refuse(&e))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(refuse(&"an http:// or https:// address is required"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(refuse(
            &"the address must not hold a user name or password; use the credential setting",
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(refuse(&"the address must not hold a query or fragment"));
    }
    Ok(url)
}

fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(name)) => name == "localhost",
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// The value is not shown: a key pasted into the wrong setting must not reach a log.
fn unknown_provider(key: &str) -> KrishivError {
    invalid(
        key,
        REDACTED,
        &format!("the provider must be one of {}", PROVIDERS.join(", ")),
    )
}

fn strip_prefix_ci<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let (head, rest) = key.split_at_checked(prefix.len())?;
    head.eq_ignore_ascii_case(prefix).then_some(rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCAL_URL: (&str, &str) = ("krishiv.ai.provider.local.url", "http://localhost:11434/v1");

    fn error(settings: &[(&str, &str)]) -> String {
        AiDeclarations::parse(settings.iter().copied())
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn the_gateway_has_two_addresses_and_no_credential() {
        let url = ("krishiv.ai.provider.gateway.url", "https://gw.example/v1");
        let d = AiDeclarations::parse([
            url,
            (
                "krishiv.ai.provider.gateway.exchange_url",
                "https://p.example",
            ),
            ("krishiv.ai.models.fast.provider", GATEWAY),
        ])
        .unwrap();
        assert_eq!(d.model("fast").unwrap().provider, GATEWAY);
        let gateway = d.provider(GATEWAY).unwrap();
        assert_eq!(gateway.credential, None);
        assert_eq!(
            gateway.exchange_url.as_ref().unwrap().as_str(),
            "https://p.example/"
        );
        let e = error(&[url, ("krishiv.ai.provider.gateway.credential", "env:KEY")]);
        assert!(e.contains(GATEWAY_FIELDS), "{e}");
        let e = error(&[
            LOCAL_URL,
            (
                "krishiv.ai.provider.local.exchange_url",
                "https://p.example",
            ),
        ]);
        assert!(e.contains(PROVIDER_FIELDS), "{e}");
        for settings in [
            vec![("krishiv.ai.provider.gateway.url", "http://gw.example/v1")],
            vec![
                url,
                (
                    "krishiv.ai.provider.gateway.exchange_url",
                    "http://p.example",
                ),
            ],
        ] {
            let e = error(&settings);
            assert!(e.contains("only over https"), "{e}");
            assert!(!e.contains(".example"), "{e}");
        }
        AiDeclarations::parse([("krishiv.ai.provider.gateway.url", "http://127.0.0.1:9/v1")])
            .unwrap();
        assert!(is_server_only_key(
            "krishiv.ai.provider.gateway.exchange_url"
        ));
    }

    #[test]
    fn one_setting_is_checked_by_itself() {
        for (key, value) in [
            ("krishiv.ai.model.default", "not-declared-yet"),
            ("krishiv.ai.models.gpt-4.1.provider", "openai-compatible"),
            ("krishiv.ai.models.e.dimension", "768"),
            ("krishiv.ai.models.gpt-4.1.price.input", "0"),
            ("krishiv.ai.models.gpt-4.1.price.output", "0.60"),
            LOCAL_URL,
            ("krishiv.ai.provider.local.credential", "env:NAME"),
            ("krishiv.ai.provider.gateway.url", "https://gw.example/v1"),
            (
                "krishiv.ai.provider.gateway.exchange_url",
                "https://p.example",
            ),
            ("spark.sql.ansi.enabled", "anything"),
        ] {
            check_setting(key, value).unwrap_or_else(|e| panic!("{key}: {e}"));
        }
        for (key, value) in [
            ("krishiv.ai.model.default", " "),
            ("krishiv.ai.models.e.provider", "elsewhere"),
            ("krishiv.ai.models.e.colour", "red"),
            ("krishiv.ai.models.e.dimension", "0"),
            ("krishiv.ai.models.e.price", "1"),
            ("krishiv.ai.models.e.price.input", "-1"),
            ("krishiv.ai.models.e.price.output", "1e3"),
            ("krishiv.ai.provider.elsewhere.url", "http://localhost"),
            (
                "krishiv.ai.provider.local.url",
                "http://u:hunter2@localhost",
            ),
            ("krishiv.ai.provider.local.credential", "hunter2"),
            (
                "krishiv.ai.provider.local.exchange_url",
                "https://p.example",
            ),
            (
                "krishiv.ai.provider.gateway.exchange_url",
                "https://u:hunter2@p.example",
            ),
            ("krishiv.ai.provider.gateway.credential", "env:KEY"),
        ] {
            let e = check_setting(key, value).unwrap_err();
            assert_eq!(
                e.error_class().name(),
                "KRISHIV_INVALID_CONFIG_VALUE",
                "{key}"
            );
            assert!(!e.to_string().contains("hunter2"), "{key}");
        }
    }

    #[test]
    fn a_model_has_the_declared_price() {
        let d = AiDeclarations::parse([
            LOCAL_URL,
            ("krishiv.ai.models.gpt-4.1.price.input", "0.15"),
            ("krishiv.ai.models.gpt-4.1.price.output", "0.60"),
            ("krishiv.ai.models.e.price.input", "0"),
            ("krishiv.ai.models.free.provider", "local"),
        ])
        .unwrap();
        let price = |name| d.model(name).unwrap().price;
        assert_eq!(
            price("gpt-4.1"),
            Some(TokenPrice {
                input: 150_000,
                output: Some(600_000)
            })
        );
        assert_eq!(
            price("e"),
            Some(TokenPrice {
                input: 0,
                output: None
            })
        );
        assert_eq!(price("free"), None);
        let text = error(&[LOCAL_URL, ("krishiv.ai.models.m.price.output", "1")]);
        assert!(text.contains("price.input"), "{text}");
    }

    #[test]
    fn a_model_needs_only_the_local_address() {
        let d = AiDeclarations::parse([
            LOCAL_URL,
            ("krishiv.ai.models.gpt-4.1.dimension", "768"),
            ("krishiv.ai.model.default", "gpt-4.1"),
            ("spark.sql.ansi.enabled", "true"),
        ])
        .unwrap();
        let model = d.default_model().unwrap();
        assert_eq!(model.provider, LOCAL);
        assert_eq!(model.model.name, "gpt-4.1");
        assert_eq!(model.model.model, "gpt-4.1");
        assert_eq!(model.model.version, None);
        assert_eq!(model.model.dimension, Some(768));
    }

    #[test]
    fn a_model_takes_every_field() {
        let d = AiDeclarations::parse([
            (
                "krishiv.ai.provider.openai-compatible.url",
                "https://models.example.com/v1",
            ),
            (
                "krishiv.ai.provider.openai-compatible.credential",
                "env:MODEL_KEY",
            ),
            ("krishiv.ai.models.small.provider", OPENAI_COMPATIBLE),
            ("krishiv.ai.models.small.model", "vendor/small"),
            ("krishiv.ai.models.small.version", "2026-10-01"),
        ])
        .unwrap();
        let small = d.model("small").unwrap();
        assert_eq!(small.model.model, "vendor/small");
        assert_eq!(small.model.version.as_deref(), Some("2026-10-01"));
        assert_eq!(
            d.provider(OPENAI_COMPATIBLE).unwrap().credential,
            Some(SecretRef::Env("MODEL_KEY".to_owned()))
        );
        assert!(d.default_model().is_none());
        assert_eq!(d.models().count(), 1);
    }

    #[test]
    fn what_cannot_be_used_is_refused_by_key() {
        for (key, value) in [
            ("krishiv.ai.models.m.temperature", "1"),
            ("krishiv.ai.models.m", "x"),
            ("krishiv.ai.models..model", "x"),
            ("krishiv.ai.models.m.dimension", "0"),
            ("krishiv.ai.models.m.dimension", "65537"),
            ("krishiv.ai.models.m.model", " "),
            ("krishiv.ai.models.m.provider", "other"),
            ("krishiv.ai.models.m.provider", OPENAI_COMPATIBLE),
            ("krishiv.ai.provider.other.url", "http://localhost"),
            (
                "krishiv.ai.provider.openai-compatible.url",
                "ftp://localhost",
            ),
            ("krishiv.ai.model.default", "absent"),
        ] {
            assert!(
                error(&[LOCAL_URL, (key, value)]).contains(key),
                "{key} = {value}"
            );
        }
        assert!(
            error(&[("krishiv.ai.models.m.model", "x")]).contains("krishiv.ai.provider.local.url")
        );
        assert!(error(&[("krishiv.ai.provider.local.credential", "env:K")]).contains("local.url"));
    }

    #[test]
    fn two_spellings_of_one_key_are_refused() {
        let e = error(&[
            LOCAL_URL,
            ("KRISHIV.ai.provider.local.url", "http://localhost:1"),
        ]);
        assert!(e.contains("set twice"), "{e}");
    }

    #[test]
    fn an_error_never_shows_a_secret() {
        for (key, value) in [
            ("krishiv.ai.provider.local.credential", "hunter2"),
            (
                "krishiv.ai.provider.local.url",
                "http://u:hunter2@localhost",
            ),
            (
                "krishiv.ai.provider.local.url",
                "http://localhost/?key=hunter2",
            ),
            ("krishiv.ai.provider.local.token", "hunter2"),
            (DEFAULT_MODEL_KEY, "hunter2"),
            ("krishiv.ai.models.m.provider", "hunter2"),
            ("krishiv.ai.models.m.dimension", "hunter2"),
        ] {
            // A valid address first, so the model's fields are read; a case for the same key replaces it.
            let e = error(&[
                ("krishiv.ai.provider.local.url", "http://localhost"),
                (key, value),
            ]);
            assert!(!e.contains("hunter2"), "{e}");
            if key.ends_with(".dimension") {
                assert!(e.contains("a whole number"), "{e}");
            }
        }
    }

    #[test]
    fn a_credential_goes_over_https_or_stays_on_this_machine() {
        let parse = |url| {
            AiDeclarations::parse([
                ("krishiv.ai.provider.local.url", url),
                ("krishiv.ai.provider.local.credential", "env:K"),
            ])
        };
        for url in [
            "https://models.example.com",
            "http://localhost:1",
            "http://127.0.0.1",
            "http://[::1]",
        ] {
            assert!(parse(url).is_ok(), "{url}");
        }
        for url in [
            "http://models.example.com",
            "http://10.0.0.5",
            "http://localhost.example.com",
        ] {
            assert!(parse(url).is_err(), "{url}");
        }
    }

    #[test]
    fn only_the_server_sets_a_provider() {
        for key in [
            "krishiv.ai.provider.local.url",
            "Krishiv.AI.Provider.local.credential",
        ] {
            assert!(is_server_only_key(key) && is_declaration_key(key), "{key}");
        }
        for key in ["krishiv.ai.models.m.model", DEFAULT_MODEL_KEY] {
            assert!(!is_server_only_key(key) && is_declaration_key(key), "{key}");
        }
        assert!(!is_declaration_key("krishiv.ai.maxRetries"));
        assert!(!is_declaration_key("é"));
    }
}
