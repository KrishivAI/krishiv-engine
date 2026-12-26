// SPDX-License-Identifier: Apache-2.0
//! `manifest.toml`, the manifest of a package.

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::de::{Deserializer, Error as _};

use crate::error::Refusal;

/// The version of the extension API this engine provides.
pub const HOST_API: ApiVersion = ApiVersion { major: 1, minor: 0 };

const MAX_NAME: usize = 64;

/// A version `major.minor` of the extension API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiVersion {
    /// Changes when extensions have to be rebuilt.
    pub major: u32,
    /// Changes when the API grows.
    pub minor: u32,
}

/// What runs the extension's code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Runtime {
    /// A WebAssembly component in the engine's sandbox.
    Wasm,
    /// A shared library. Known to the manifest, refused by this engine.
    Native,
}

/// Something outside its sandbox that the extension asks to use. A manifest only asks; it grants nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Capability {
    /// `net:connect:<host>:<port>`: connect to one host and port.
    Connect {
        /// A host name or IPv4 address, without wildcards.
        host: String,
        /// The port.
        port: u16,
    },
    /// `secret:read:<connection>`: read the secret of one connection.
    ReadSecret {
        /// The connection's name.
        connection: String,
    },
}

/// The objects an extension adds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Provides {
    /// The SQL functions.
    #[serde(default)]
    pub functions: Vec<Function>,
}

/// A scalar SQL function an extension adds, with its signature. The types are SQL type text; whoever loads the
/// package reads them, since this crate has no type parser.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Function {
    /// Its name.
    pub name: String,
    /// The types of its parameters, in order.
    pub parameters: Vec<String>,
    /// The type of its result.
    pub returns: String,
    /// Whether equal arguments always give an equal result. It has no default: the author decides it.
    pub deterministic: bool,
}

/// The checked manifest of a package.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Manifest {
    /// The extension's name, `[a-z][a-z0-9_]*`.
    pub name: String,
    /// The extension's version, `X.Y.Z` or `X.Y.Z-pre`.
    pub version: String,
    /// The extension API it was built for.
    pub api: ApiVersion,
    /// What runs it.
    pub runtime: Runtime,
    /// One line for people.
    #[serde(default)]
    pub description: String,
    /// An SPDX license expression.
    #[serde(default)]
    pub license: String,
    /// The platforms of a native extension; a WebAssembly one has none.
    #[serde(default)]
    pub platforms: Vec<String>,
    /// What it asks to use.
    #[serde(default)]
    pub capabilities: Vec<Capability>,
    /// What it adds.
    pub provides: Provides,
}

impl Manifest {
    /// Reads and checks the text of a manifest.
    pub(crate) fn parse(text: &[u8]) -> Result<Self, String> {
        let text = std::str::from_utf8(text).map_err(|_| "the manifest is not UTF-8")?;
        let manifest: Self = toml::from_str(text)
            .map_err(|e| format!("the manifest cannot be read: {}", e.message()))?;
        manifest.validate()?;
        Ok(manifest)
    }

    fn validate(&self) -> Result<(), String> {
        check_name(&self.name)?;
        check_version(&self.version)?;
        if self.runtime == Runtime::Wasm && !self.platforms.is_empty() {
            return Err("a WebAssembly extension runs everywhere and lists no platforms".into());
        }
        if self.runtime == Runtime::Native && self.platforms.is_empty() {
            return Err("a native extension lists its platforms".into());
        }
        unique("capability", &self.capabilities)?;
        let functions = &self.provides.functions;
        if functions.is_empty() {
            return Err("the extension provides nothing".into());
        }
        let names: Vec<&str> = functions.iter().map(|f| f.name.as_str()).collect();
        names.iter().try_for_each(|name| check_name(name))?;
        unique("function", &names)?;
        Ok(())
    }

    /// Refuses an extension that this engine cannot run.
    pub(crate) fn check_host(&self) -> Result<(), Refusal> {
        if self.api.major != HOST_API.major || self.api.minor > HOST_API.minor {
            return Err(Refusal::Api {
                needed: self.api.to_string(),
                host: HOST_API.to_string(),
            });
        }
        match self.runtime {
            Runtime::Wasm => Ok(()),
            Runtime::Native => Err(Refusal::NativeRuntime),
        }
    }
}

/// A name of an extension or function: `[a-z][a-z0-9_]*`, at most 64 characters.
pub(crate) fn check_name(name: &str) -> Result<(), String> {
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain && name.len() <= MAX_NAME {
        return Ok(());
    }
    Err(format!(
        "the name \"{}\" is not made of at most {MAX_NAME} lower-case letters, digits and underscores, \
         a letter first",
        name.escape_debug()
    ))
}

/// A version `X.Y.Z` or `X.Y.Z-pre`. It is a folder name in the store, so nothing else may pass.
pub(crate) fn check_version(version: &str) -> Result<(), String> {
    let (numbers, pre) = match version.split_once('-') {
        Some((numbers, pre)) => (numbers, Some(pre)),
        None => (version, None),
    };
    let number = |part: &str| part.parse::<u32>().is_ok_and(|n| n.to_string() == part);
    let label = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    };
    if version.len() <= MAX_NAME
        && numbers.split('.').count() == 3
        && numbers.split('.').all(number)
        && pre.is_none_or(|pre| pre.split('.').all(label))
    {
        return Ok(());
    }
    Err(format!(
        "\"{}\" is not a version of the form 1.2.3 or 1.2.3-rc.1",
        version.escape_debug()
    ))
}

/// What orders two versions that pass [`check_version`]: as semantic versioning does, so a release comes after its
/// own pre-releases. The text decides between spellings of one version (`rc.1`, `rc.01`).
pub(crate) fn version_order(version: &str) -> impl Ord + use<> {
    /// Numbers come before words, and compare by value: by length once leading zeros are gone.
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    enum Label {
        Number(usize, String),
        Word(String),
    }
    let (numbers, pre) = match version.split_once('-') {
        Some((numbers, pre)) => (numbers, Some(pre)),
        None => (version, None),
    };
    let numbers: Vec<u32> = numbers.split('.').flat_map(str::parse).collect();
    let labels: Vec<Label> = pre
        .into_iter()
        .flat_map(|pre| pre.split('.'))
        .map(|label| {
            if label.bytes().all(|b| b.is_ascii_digit()) {
                let digits = label.trim_start_matches('0');
                Label::Number(digits.len(), digits.to_owned())
            } else {
                Label::Word(label.to_owned())
            }
        })
        .collect();
    (numbers, pre.is_none(), labels, version.to_owned())
}

fn unique<T: std::hash::Hash + Eq + fmt::Display>(kind: &str, items: &[T]) -> Result<(), String> {
    let mut seen = HashSet::new();
    match items.iter().find(|item| !seen.insert(*item)) {
        Some(item) => Err(format!("the {kind} {item} is listed twice")),
        None => Ok(()),
    }
}

impl fmt::Display for ApiVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl FromStr for ApiVersion {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let parsed = text.split_once('.').and_then(|(major, minor)| {
            Some(Self {
                major: major.parse().ok()?,
                minor: minor.parse().ok()?,
            })
        });
        // One spelling only: no "+1.0" and no "01.0".
        parsed.filter(|api| api.to_string() == text).ok_or_else(|| {
            format!(
                "\"{}\" is not an API version of the form 1.0",
                text.escape_debug()
            )
        })
    }
}

impl fmt::Display for Capability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect { host, port } => write!(f, "net:connect:{host}:{port}"),
            Self::ReadSecret { connection } => write!(f, "secret:read:{connection}"),
        }
    }
}

impl FromStr for Capability {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let unknown = || format!("\"{}\" is not a known capability", text.escape_debug());
        if let Some(target) = text.strip_prefix("net:connect:") {
            let (host, port) = target.split_once(':').ok_or_else(unknown)?;
            let label = |part: &str| {
                !part.is_empty()
                    && !part.starts_with('-')
                    && !part.ends_with('-')
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            };
            let number: u16 = port.parse().map_err(|_| unknown())?;
            if number == 0
                || number.to_string() != port
                || host.len() > 253
                || !host.split('.').all(label)
            {
                return Err(unknown());
            }
            return Ok(Self::Connect {
                host: host.to_owned(),
                port: number,
            });
        }
        let connection = text.strip_prefix("secret:read:").ok_or_else(unknown)?;
        check_name(connection)?;
        Ok(Self::ReadSecret {
            connection: connection.to_owned(),
        })
    }
}

impl<'de> Deserialize<'de> for ApiVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

impl<'de> Deserialize<'de> for Capability {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}
