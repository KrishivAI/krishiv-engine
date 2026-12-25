// SPDX-License-Identifier: Apache-2.0
//! The connector manifest (CN-E1): what a connector says about itself before anything is opened.
//!
//! A connector fills in a [`ConnectorProfile`]; [`Manifest::of`] joins it with the name, version and
//! declared options, so the fields of a setup form and the options of `open` are one list.

use crate::{Connector, ConnectorVersion, OptionSpec, WriteCapabilities};

/// The version of [`Manifest`]; a reader reads this version and the one before it.
pub const MANIFEST_VERSION: u32 = 1;

/// How far a connector is from being supported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectorStatus {
    /// May change or go away; the default.
    Experimental,
    /// Complete, not yet proven in production.
    Preview,
    /// Supported.
    Stable,
}

/// A way of proving who the caller is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthMethod {
    /// A user name and a password or token.
    Password,
    /// A private key.
    KeyPair,
    /// OAuth.
    OAuth,
    /// The identity of the machine or workload the engine runs as.
    WorkloadIdentity,
}

/// A way of reaching the source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum NetworkPath {
    /// The engine connects to the source.
    Direct,
    /// Through an SSH tunnel.
    SshTunnel,
    /// Over a private link of a cloud provider.
    PrivateLink,
    /// The source's side connects out to the engine.
    ReverseAgent,
}

/// What a connector declares about itself (see [`Connector::profile`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectorProfile {
    /// Support level.
    pub status: ConnectorStatus,
    /// Accepted authentication methods; empty when the source needs none.
    pub auth_methods: Vec<AuthMethod>,
    /// Supported network paths.
    pub network_paths: Vec<NetworkPath>,
    /// Whether tables can be read.
    pub read: bool,
    /// Which writes a table of this connector can take at most.
    pub write: WriteCapabilities,
    /// The names of the setup checks, in the order a test runs them.
    pub checks: Vec<String>,
    /// Whether [`Connector::discover`] lists what the source holds.
    pub discovery: bool,
}

impl ConnectorProfile {
    /// An experimental, read-only connector with a direct connection, no authentication, no
    /// checks and no discovery.
    #[must_use]
    pub fn new() -> Self {
        Self {
            status: ConnectorStatus::Experimental,
            auth_methods: Vec::new(),
            network_paths: vec![NetworkPath::Direct],
            read: true,
            write: WriteCapabilities::NONE,
            checks: Vec::new(),
            discovery: false,
        }
    }

    /// Set the support level.
    #[must_use]
    pub fn with_status(mut self, status: ConnectorStatus) -> Self {
        self.status = status;
        self
    }

    /// Set the authentication methods.
    #[must_use]
    pub fn with_auth_methods(mut self, methods: &[AuthMethod]) -> Self {
        self.auth_methods = methods.to_vec();
        self
    }

    /// Set the network paths.
    #[must_use]
    pub fn with_network_paths(mut self, paths: &[NetworkPath]) -> Self {
        self.network_paths = paths.to_vec();
        self
    }

    /// Set whether tables can be read.
    #[must_use]
    pub fn with_read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Set the writes.
    #[must_use]
    pub fn with_write(mut self, write: WriteCapabilities) -> Self {
        self.write = write;
        self
    }

    /// Set the names of the setup checks.
    #[must_use]
    pub fn with_checks(mut self, checks: &[&str]) -> Self {
        self.checks = checks.iter().map(|&c| c.to_owned()).collect();
        self
    }

    /// Declare that [`Connector::discover`] is implemented.
    #[must_use]
    pub fn with_discovery(mut self) -> Self {
        self.discovery = true;
        self
    }
}

impl Default for ConnectorProfile {
    fn default() -> Self {
        Self::new()
    }
}

/// A connector's manifest.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Manifest {
    /// [`MANIFEST_VERSION`] of the writer.
    pub manifest_version: u32,
    /// The connector's name.
    pub name: String,
    /// The connector's version.
    pub connector_version: ConnectorVersion,
    /// The configuration fields: name, type, required, default, help, secret or not. `None` when
    /// the connector declares no options, so every value given to it is treated as secret.
    pub fields: Option<Vec<OptionSpec>>,
    /// The rest of what the connector declares.
    pub profile: ConnectorProfile,
}

impl Manifest {
    /// The manifest of `connector`.
    #[must_use]
    pub fn of(connector: &dyn Connector) -> Self {
        Self {
            manifest_version: MANIFEST_VERSION,
            name: connector.name().into_owned(),
            connector_version: connector.version(),
            fields: connector.options().map(std::borrow::Cow::into_owned),
            profile: connector.profile(),
        }
    }
}
