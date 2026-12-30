// SPDX-License-Identifier: Apache-2.0
//! Test helpers shared by the modules.

use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{ConnectorError, Options};

/// The error the user sees, as the engine makes it from the connector's.
pub(crate) fn engine_error(e: &ConnectorError) -> KrishivError {
    krishiv_exec::connector::krishiv_error("postgres-cdc", &Options::new(), e)
}
