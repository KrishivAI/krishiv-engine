// SPDX-License-Identifier: Apache-2.0
//! Registering a connector written against `krishiv-connector-sdk` (IE-11d, experimental).

use super::*;

impl Session {
    /// Registers a connector written against `krishiv-connector-sdk` under its name (IE-11d, experimental).
    /// Reading through it needs `krishiv.experimental.connectorSdk`.
    ///
    /// # Errors
    /// `DATA_SOURCE_ALREADY_EXISTS` when the name is taken; `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a read-only session.
    pub fn with_connector(
        &self,
        connector: impl krishiv_connector_sdk::Connector,
    ) -> Result<(), krishiv_common::error::KrishivError> {
        if self.is_read_only() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        // Built-in and compiled-in short names come first (D5): a connector may not shadow one.
        let name = connector.name().into_owned();
        if self.state.runtime.formats.contains(&name)
            || crate::table_commands::is_reserved_source(&name)
        {
            return Err(krishiv_common::error::DataSourceAlreadyExists { provider: name }.into());
        }
        self.state.connectors.register(Arc::new(connector))
    }
}
