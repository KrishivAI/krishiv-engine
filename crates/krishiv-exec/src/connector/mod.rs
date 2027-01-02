// SPDX-License-Identifier: Apache-2.0
//! Connectors written against `krishiv-connector-sdk` (IE-11d, experimental): the registry a
//! session keeps, the conversion of read options, the mapping of a connector's failure to a
//! Krishiv error, and the analyzer's [`ConnectorResolver`] over them.
//!
//! A plan carries a connector by name and version (`ReadSource::Connector`), never the connector
//! itself: a process that runs such a plan needs the same connector registered.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use krishiv_common::error::{
    DataSourceAlreadyExists, DataSourceNotFound, KrishivConnectorCancelled,
    KrishivConnectorInvalidOption, KrishivConnectorIo, KrishivConnectorNotFound, KrishivError,
    KrishivExperimentalFeatureDisabled, KrishivUnsupportedFeature,
};
use krishiv_common::redact::redact;
use krishiv_common::secret::{OptionValue, SecretString, SecretUrl, SecretValue, UrlPart};
use krishiv_connector_sdk::{
    Connector, ConnectorError, ConnectorErrorKind, OpenRequest, OptionValue as SdkValue, Options,
    Secret,
};
use krishiv_io::IoContext;
use krishiv_plan::analyzer::{BoxFuture, ConnectorResolver, ConnectorSchema, TableColumn};
use krishiv_types::{DataType, StructType};

/// The config key that turns the connector SDK on.
pub const SDK_KEY: &str = "krishiv.experimental.connectorSdk";

/// The connectors a session knows by name (case-insensitive).
#[derive(Default)]
pub struct ConnectorRegistry {
    connectors: RwLock<BTreeMap<String, Arc<dyn Connector>>>,
}

impl std::fmt::Debug for ConnectorRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorRegistry")
            .field("names", &self.names())
            .finish()
    }
}

impl ConnectorRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `connector` under its name.
    ///
    /// # Errors
    /// `DATA_SOURCE_ALREADY_EXISTS` when the name is taken.
    pub fn register(&self, connector: Arc<dyn Connector>) -> Result<(), KrishivError> {
        let name = connector.name().to_lowercase();
        let mut map = self
            .connectors
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.contains_key(&name) {
            return Err(DataSourceAlreadyExists { provider: name }.into());
        }
        map.insert(name, connector);
        Ok(())
    }

    /// The connector named `name`.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND` when nobody registered it.
    pub fn get(&self, name: &str) -> Result<Arc<dyn Connector>, KrishivError> {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(&name.to_lowercase()).cloned().ok_or_else(|| {
            DataSourceNotFound {
                provider: name.to_owned(),
            }
            .into()
        })
    }

    /// The version of the connector registered as `name`, as a plan carries it.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND` when no connector has the name.
    pub fn version(&self, name: &str) -> Result<krishiv_plan::ConnectorVersion, KrishivError> {
        let v = self.get(name)?.version();
        Ok(krishiv_plan::ConnectorVersion {
            major: v.major,
            minor: v.minor,
        })
    }

    /// A new registry holding the same connectors (a cloned session's): registering into either
    /// later does not change the other.
    #[must_use]
    pub fn copy(&self) -> Self {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            connectors: RwLock::new(map.clone()),
        }
    }

    /// The registered names, sorted.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let map = self
            .connectors
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.keys().cloned().collect()
    }
}

/// `options` with every `secret('scope', 'key')` reference replaced by its value, resolved for the
/// principal of `io`. Call it right before a connector is opened: the result holds plaintext and
/// must not reach a plan, which keeps the reference.
///
/// # Errors
/// What the secret provider reports: no `USAGE` on the scope, an unknown secret, a provider that
/// cannot answer.
pub async fn resolve_references(
    options: &BTreeMap<String, OptionValue>,
    io: &IoContext,
) -> Result<BTreeMap<String, OptionValue>, KrishivError> {
    let mut out = options.clone();
    for value in out.values_mut() {
        if let OptionValue::Secret(SecretValue::Reference { scope, key }) = value {
            let plain = io.secrets().resolve(io.principal(), scope, key).await?;
            *value = OptionValue::Secret(SecretValue::Inline(plain));
        }
    }
    Ok(out)
}

/// The plan's read options as the SDK's, after [`resolve_references`].
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a `secret('scope', 'key')` reference that was not
/// resolved, and for two keys that differ only in case: the SDK's keys ignore case, so one value
/// would silently replace the other.
pub fn sdk_options(
    connector: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<Options, KrishivError> {
    let mut out = Options::new();
    for (key, value) in options {
        let v = match value {
            OptionValue::Plain(s) => SdkValue::Plain(s.clone()),
            OptionValue::Secret(SecretValue::Inline(s)) => {
                SdkValue::Secret(Secret::new(s.expose_secret()))
            }
            OptionValue::Url(u) => SdkValue::Secret(Secret::new(u.expose_secret().expose_secret())),
            OptionValue::Secret(SecretValue::Reference { .. }) => {
                return Err(KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: format!("option `{key}`: the secret reference was not resolved"),
                }
                .into());
            }
        };
        if out.get(key).is_some() {
            return Err(KrishivConnectorInvalidOption {
                connector: connector.to_owned(),
                message: format!("option `{key}` is given twice, in different cases"),
            }
            .into());
        }
        out.insert(key, v);
    }
    Ok(out)
}

/// Whether the option table of `connector` names `key`, and as a secret.
fn declared(connector: &dyn Connector, key: &str) -> Option<bool> {
    let table = connector.options()?;
    let spec = table.iter().find(|s| s.name.eq_ignore_ascii_case(key))?;
    Some(spec.sensitive)
}

/// Whether `value`, the `paths` option, may hide credentials: a path in it carries them, or it
/// is no JSON array of strings and nothing can tell.
fn paths_hide_credentials(value: &str) -> bool {
    serde_json::from_str::<Vec<String>>(value).map_or(true, |paths| {
        paths
            .into_iter()
            .any(|p| !matches!(OptionValue::from_user("path", p), OptionValue::Plain(_)))
    })
}

/// Whether the plain `value` of `key` may be shown in a plan of `connector`. The engine's own
/// `krishiv.internal.*` keys may, and so may the paths of a connector that has an option table,
/// unless they carry credentials. Every other key is the table's to decide, and a connector
/// without a table has none shown.
fn may_show(connector: &dyn Connector, key: &str, value: &str) -> bool {
    let key = key.to_ascii_lowercase();
    if key.starts_with("krishiv.internal.") {
        return true;
    }
    if connector.options().is_some() && (key == "path" || key == "paths") {
        return declared(connector, &key) != Some(true)
            && (key == "path" || !paths_hide_credentials(value));
    }
    declared(connector, &key) == Some(false)
}

/// `options` as a plan carries them: every value that may not be shown is an inline secret, so
/// `EXPLAIN`, the plan's bytes and messages never show it. A secret reference stays one.
#[must_use]
pub fn mark_sensitive(
    connector: &dyn Connector,
    options: &BTreeMap<String, OptionValue>,
) -> BTreeMap<String, OptionValue> {
    let mark = |(key, value): (&String, &OptionValue)| {
        let value = match value {
            OptionValue::Plain(s) if !may_show(connector, key, s) => {
                OptionValue::Secret(SecretValue::Inline(SecretString::new(s.clone())))
            }
            other => other.clone(),
        };
        (key.clone(), value)
    };
    options.iter().map(mark).collect()
}

/// Marked `options` as `connector` is given them. A connector with an option table gets every
/// hidden value as a secret, except its paths: a key its table does not know may be one a newer
/// version marks sensitive. A connector without a table gets a value as plain text unless its key
/// or its text says it is a secret, which is how it reads an ordinary option.
#[must_use]
pub fn handed_options(
    connector: &dyn Connector,
    options: &BTreeMap<String, OptionValue>,
) -> BTreeMap<String, OptionValue> {
    let untabled = connector.options().is_none();
    let is_path = |key: &str| key.eq_ignore_ascii_case("path") || key.eq_ignore_ascii_case("paths");
    let hand = |(key, value): (&String, &OptionValue)| {
        let value = match value {
            OptionValue::Secret(SecretValue::Inline(s))
                if untabled || (is_path(key) && declared(connector, key) != Some(true)) =>
            {
                OptionValue::from_user(key, s.expose_secret())
            }
            other => other.clone(),
        };
        (key.clone(), value)
    };
    options.iter().map(hand).collect()
}

/// A plan's options with their secret references resolved, for one `open`. It holds plaintext, so
/// it must not reach a plan.
#[derive(Debug)]
pub struct ResolvedOptions {
    /// Every option, hidden ones as secrets: what an error text is scrubbed of.
    pub all: BTreeMap<String, OptionValue>,
    /// What the connector is given ([`handed_options`]). The value of a reference is a secret here
    /// also for a connector without an option table.
    pub handed: BTreeMap<String, OptionValue>,
}

/// The [`mark_sensitive`]d `options` of a plan, ready to open `connector` with. Each reference is
/// resolved once, so the value an error is scrubbed of is the one the connector was given.
///
/// # Errors
/// As [`resolve_references`].
pub async fn open_options(
    connector: &dyn Connector,
    options: &BTreeMap<String, OptionValue>,
    io: &IoContext,
) -> Result<ResolvedOptions, KrishivError> {
    let all = resolve_references(options, io).await?;
    let mut handed = handed_options(connector, options);
    for (key, value) in &mut handed {
        if matches!(value, OptionValue::Secret(SecretValue::Reference { .. }))
            && let Some(resolved) = all.get(key)
        {
            *value = resolved.clone();
        }
    }
    Ok(ResolvedOptions { all, handed })
}

/// The options and paths of an `open` request. The `path` and `paths` options, which is how a read's
/// `load(paths)` names them (`paths` is a JSON array), reach the connector as `OpenRequest::paths`, after
/// `paths`, the arguments of a write's `save`. Only one of the three may name the paths, as in Spark.
///
/// # Errors
/// `KRISHIV_CONNECTOR_INVALID_OPTION` for a secret reference, a `paths` value that is not a JSON array
/// of strings, or paths named twice.
pub fn open_arguments(
    connector: &str,
    options: &BTreeMap<String, OptionValue>,
    mut paths: Vec<String>,
) -> Result<(Options, Vec<String>), KrishivError> {
    let is_path = |key: &str| key.eq_ignore_ascii_case("path") || key.eq_ignore_ascii_case("paths");
    // The engine's own keys are not the connector's options.
    let mut options = options.clone();
    options.retain(|key, _| !key.to_ascii_lowercase().starts_with("krishiv.internal."));
    let mut rest = options.clone();
    rest.retain(|key, _| !is_path(key));
    let all = sdk_options(connector, &options)?;
    let named = usize::from(!paths.is_empty())
        + ["path", "paths"]
            .iter()
            .filter(|key| all.get(key).is_some())
            .count();
    if named > 1 {
        return Err(KrishivConnectorInvalidOption {
            connector: connector.to_owned(),
            message: "the paths are named twice: use one of `path`, `paths` or the argument of \
                      `load` or `save`"
                .to_owned(),
        }
        .into());
    }
    for key in ["path", "paths"] {
        let value = match all.get(key) {
            None => continue,
            Some(SdkValue::Plain(v)) => v.clone(),
            Some(SdkValue::Secret(v)) => v.expose().to_owned(),
            Some(_) => {
                return Err(KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: format!("option `{key}`: an unknown kind of value"),
                }
                .into());
            }
        };
        if key == "path" {
            paths.push(value);
        } else {
            let many: Vec<String> =
                serde_json::from_str(&value).map_err(|_| KrishivConnectorInvalidOption {
                    connector: connector.to_owned(),
                    message: "option `paths` is not a JSON array of strings".to_owned(),
                })?;
            paths.extend(many);
        }
    }
    Ok((sdk_options(connector, &rest)?, paths))
}

/// A connector's failure as a Krishiv error. The message is the connector's own text with
/// every secret value of `options` removed (a connector may echo what it was given), then
/// passed through [`redact`] for the credentials no option marks.
#[must_use]
pub fn krishiv_error(connector: &str, options: &Options, error: &ConnectorError) -> KrishivError {
    let message = redact(&scrub(&error.message, options)).into_owned();
    let connector = connector.to_owned();
    match error.kind {
        ConnectorErrorKind::Unsupported => KrishivUnsupportedFeature {
            feature: format!("{message} (connector `{connector}`)"),
        }
        .into(),
        ConnectorErrorKind::InvalidOption => {
            KrishivConnectorInvalidOption { connector, message }.into()
        }
        ConnectorErrorKind::NotFound => KrishivConnectorNotFound { connector, message }.into(),
        ConnectorErrorKind::Cancelled => KrishivConnectorCancelled { connector }.into(),
        // `Io`, and a class a connector chose for itself: the text carries the detail.
        _ => KrishivConnectorIo { connector, message }.into(),
    }
}

/// `options` as error text hides them: every value of a connector without an option schema is
/// sensitive (ADR 0065), and so is each one its schema flags.
#[must_use]
pub fn error_redactions(connector: &dyn Connector, mut options: Options) -> Options {
    let specs = connector.options();
    let plain: Vec<(String, String)> = options
        .keys()
        .filter_map(|key| match options.get(key) {
            Some(SdkValue::Plain(value))
                if specs.as_deref().is_none_or(|specs| {
                    specs
                        .iter()
                        .any(|spec| spec.sensitive && spec.name.eq_ignore_ascii_case(key))
                }) =>
            {
                Some((key.to_owned(), value.clone()))
            }
            _ => None,
        })
        .collect();
    for (key, value) in plain {
        options.insert(&key, SdkValue::Secret(Secret::new(value)));
    }
    options
}

/// `text` with every stretch that secret option values cover replaced by one `***` (a short secret may also hide
/// matching text that is not the secret: over-redaction is the safe side). An empty value is skipped. A secret `paths`
/// array reaches the connector as its single paths ([`open_arguments`]), so each of them is a secret too.
///
/// Every secret is looked for in `text` itself, never in a text already redacted: secrets that overlap are hidden
/// whole, and a secret made of asterisks cannot match a `***` and grow the result.
pub(super) fn scrub(text: &str, options: &Options) -> String {
    let mut decoded: Vec<Secret> = Vec::new();
    let mut parts: Vec<&str> = Vec::new();
    for key in options.keys() {
        if let Some(secret) = options.secret(key) {
            add_parts(secret.expose(), &mut parts);
            if key.eq_ignore_ascii_case("paths") {
                json_paths(secret.expose(), &mut parts, &mut decoded);
            }
        }
    }
    for path in &decoded {
        add_parts(path.expose(), &mut parts);
    }
    let marked: Vec<Secret> = parts
        .iter()
        .flat_map(|part| marked_secret_parts(part))
        .collect();
    parts.extend(marked.iter().map(Secret::expose));
    // One search each: a URL may repeat a query value many times.
    parts.sort_unstable();
    parts.dedup();
    let mut covered = vec![false; text.len()];
    for part in parts {
        cover(text, part, &mut covered);
    }
    let mut out = String::with_capacity(text.len());
    let mut hidden = false;
    for (at, c) in text.char_indices() {
        let covered = covered.get(at).copied().unwrap_or(true);
        if !covered {
            out.push(c);
        } else if !hidden {
            out.push_str("***");
        }
        hidden = covered;
    }
    out
}

/// Adds `secret` to `parts`, and the secret parts of one that is a URL, as a message may quote one alone.
fn add_parts<'a>(secret: &'a str, parts: &mut Vec<&'a str>) {
    parts.push(secret);
    parts.extend(split_secret_parts(secret));
}

/// The strings of the JSON array `json`, a secret `paths` value: one without escapes is borrowed into `parts`, one
/// with escapes is decoded into a `Secret` of `decoded`. `serde_json` is not used here: it decodes escapes in a buffer
/// of its own, which it frees without overwriting. [`open_arguments`] has refused anything but an array of strings.
fn json_paths<'a>(json: &'a str, parts: &mut Vec<&'a str>, decoded: &mut Vec<Secret>) {
    let mut rest = json;
    while let Some((_, string)) = rest.split_once('"') {
        let mut after_backslash = false;
        let mut escapes = false;
        let end = string.bytes().position(|b| {
            let literal = std::mem::take(&mut after_backslash);
            after_backslash = !literal && b == b'\\';
            escapes |= after_backslash;
            !literal && b == b'"'
        });
        let Some((raw, tail)) = end.and_then(|end| string.split_at_checked(end)) else {
            return;
        };
        if escapes {
            decoded.extend(unescaped(raw));
        } else {
            add_parts(raw, parts);
        }
        rest = tail.get(1..).unwrap_or_default();
    }
}

/// The text of the JSON string `raw` (without its quotes), or `None` for an invalid escape. The only copy made is the
/// `Secret`: it never grows, as no escape is shorter than its character.
fn unescaped(raw: &str) -> Option<Secret> {
    let mut out = String::with_capacity(raw.len());
    let valid = unescape_into(raw, &mut out).is_some();
    let out = Secret::new(out);
    valid.then_some(out)
}

fn unescape_into(raw: &str, out: &mut String) -> Option<()> {
    let mut rest = raw;
    while let Some((plain, escape)) = rest.split_once('\\') {
        out.push_str(plain);
        let kind = escape.chars().next()?;
        rest = escape.get(kind.len_utf8()..)?;
        out.push(match kind {
            '"' | '\\' | '/' => kind,
            'b' => '\u{8}',
            'f' => '\u{c}',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => {
                let first = hex_unit(&mut rest)?;
                if (0xD800..0xDC00).contains(&first) {
                    rest = rest.strip_prefix("\\u")?;
                    let second = hex_unit(&mut rest)?;
                    char::decode_utf16([first, second]).next()?.ok()?
                } else {
                    char::from_u32(u32::from(first))?
                }
            }
            _ => return None,
        });
    }
    out.push_str(rest);
    Some(())
}

/// Takes the four hex digits of a `\u` escape off `rest`.
fn hex_unit(rest: &mut &str) -> Option<u16> {
    let (digits, tail) = rest.split_at_checked(4)?;
    *rest = tail;
    u16::from_str_radix(digits, 16).ok()
}

/// Marks the bytes of `text` that `part` covers, at every place it occurs, overlapping ones included. The time is
/// linear in both lengths (Knuth-Morris-Pratt), also for a part that overlaps itself at every byte.
fn cover(text: &str, part: &str, covered: &mut [bool]) {
    let part_bytes = part.as_bytes();
    if part_bytes.is_empty() {
        return;
    }
    let Some(first) = text.find(part) else {
        return;
    };
    // For each prefix of the part, the length of its longest proper prefix that is also its suffix.
    let mut borders = Vec::with_capacity(part_bytes.len());
    borders.push(0);
    let mut border = 0;
    for byte in part_bytes.iter().skip(1) {
        border = extend_match(part_bytes, &borders, border, *byte);
        borders.push(border);
    }
    let mut matched = 0;
    let mut marked = first;
    for (at, byte) in text.bytes().enumerate().skip(first) {
        matched = extend_match(part_bytes, &borders, matched, byte);
        if matched == part_bytes.len() {
            // Only what the place before did not mark.
            let end = at + 1;
            if let Some(bytes) = covered.get_mut(marked.max(end - matched)..end) {
                bytes.fill(true);
            }
            marked = end;
        }
    }
}

/// The length of the longest prefix of `part` that ends at `byte`, when `matched` bytes matched before it.
fn extend_match(part: &[u8], borders: &[usize], mut matched: usize, byte: u8) -> usize {
    loop {
        if part.get(matched) == Some(&byte) {
            return matched + 1;
        }
        let shorter = matched.checked_sub(1).and_then(|last| borders.get(last));
        let Some(shorter) = shorter else {
            return 0;
        };
        matched = *shorter;
    }
}

/// The password of a URL's userinfo and the values of its query, which a message may quote
/// without the rest of the URL: what `SecretUrl` marks, and what [`split_secret_parts`] finds.
fn url_secret_parts(url: &str) -> Vec<Secret> {
    let mut parts = marked_secret_parts(url);
    parts.extend(split_secret_parts(url).into_iter().map(Secret::new));
    parts
}

/// What `SecretUrl` marks: it reads a password that holds `/`, which [`split_secret_parts`] does
/// not.
fn marked_secret_parts(url: &str) -> Vec<Secret> {
    SecretUrl::parse(url)
        .iter()
        .flat_map(SecretUrl::parts)
        .filter_map(|part| match part {
            UrlPart::Secret(s) if !s.expose_secret().is_empty() => {
                Some(Secret::new(s.expose_secret()))
            }
            _ => None,
        })
        .collect()
}

fn split_secret_parts(url: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let Some((_, rest)) = url.split_once("://") else {
        return parts;
    };
    let (authority_and_path, query) = match rest.split_once('?') {
        Some((a, q)) => (a, q.split('#').next().unwrap_or("")),
        None => (rest, ""),
    };
    let authority = authority_and_path.split('/').next().unwrap_or("");
    if let Some((userinfo, _)) = authority.rsplit_once('@') {
        // `user:password@`, or a token alone as the user info (`token@`).
        let secret = userinfo.split_once(':').map_or(userinfo, |(_, p)| p);
        if !secret.is_empty() {
            parts.push(secret);
        }
    }
    for pair in query.split('&') {
        if let Some((_, value)) = pair.split_once('=')
            && !value.is_empty()
        {
            parts.push(value);
        }
    }
    parts
}

/// The analyzer's view of the registry: the key is checked first, then the connector is opened
/// for analysis and its schema taken.
#[derive(Debug)]
pub struct ConnectorSchemas {
    registry: Arc<ConnectorRegistry>,
    enabled: bool,
    io: Option<IoContext>,
}

impl ConnectorSchemas {
    /// A resolver over `registry`; `enabled` is the value of [`SDK_KEY`] for this query.
    #[must_use]
    pub fn new(registry: Arc<ConnectorRegistry>, enabled: bool) -> Self {
        Self {
            registry,
            enabled,
            io: None,
        }
    }

    /// Resolves the secret references of the options through `io`, for its principal. Without it
    /// a reference is refused.
    #[must_use]
    pub fn with_io(mut self, io: IoContext) -> Self {
        self.io = Some(io);
        self
    }
}

impl ConnectorResolver for ConnectorSchemas {
    fn schema<'a>(
        &'a self,
        name: &'a str,
        options: &'a BTreeMap<String, OptionValue>,
        schema: Option<&'a StructType>,
    ) -> BoxFuture<'a, Result<ConnectorSchema, KrishivError>> {
        Box::pin(async move {
            if !self.enabled {
                return Err(KrishivExperimentalFeatureDisabled {
                    feature: "the connector SDK".to_owned(),
                    key: SDK_KEY.to_owned(),
                }
                .into());
            }
            let connector = self.registry.get(name)?;
            let marked = mark_sensitive(connector.as_ref(), options);
            // The plan gets `marked`, which keeps the references: only the connector sees values.
            let resolved = match &self.io {
                Some(io) => open_options(connector.as_ref(), &marked, io).await?,
                // A reference is refused below.
                None => ResolvedOptions {
                    handed: handed_options(connector.as_ref(), &marked),
                    all: marked.clone(),
                },
            };
            let opts = sdk_options(name, &resolved.all)?;
            let user_schema = schema.map(|s| {
                let fields: Vec<_> = s
                    .fields()
                    .iter()
                    .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
                    .collect();
                Arc::new(arrow_schema::Schema::new(fields))
            });
            let (request_options, paths) = open_arguments(name, &resolved.handed, Vec::new())?;
            let req = OpenRequest::analyze(request_options, paths, user_schema);
            let table = connector
                .open(&req)
                .await
                .map_err(|e| krishiv_error(name, &opts, &e))?;
            let columns = table
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    Ok(TableColumn::new(
                        f.name().clone(),
                        DataType::from_arrow(f.data_type())?,
                        f.is_nullable(),
                    ))
                })
                .collect::<Result<_, KrishivError>>()?;
            Ok(ConnectorSchema {
                columns,
                snapshot: table.snapshot(),
                options: marked,
            })
        })
    }

    fn version(&self, name: &str) -> Result<krishiv_plan::ConnectorVersion, KrishivError> {
        self.registry.version(name)
    }
}

mod check;
mod plan;
mod pushdown;
mod scan;
mod secret_use;
mod sink;
pub use check::{check_connector, discover_connector};
pub use plan::plan_connector_scans;
pub use scan::{ConnectorTable, PlanHost};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sink_tests;

#[cfg(test)]
mod splits_tests;
