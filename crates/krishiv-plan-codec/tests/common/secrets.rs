// SPDX-License-Identifier: Apache-2.0
//! Hand-built plans of connectors whose options hold inline secrets, for the
//! tests that send the values beside the plan.

use std::collections::BTreeMap;

use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::{PhysNode, PhysicalPlan};

use crate::inventory::{
    connector_options, connector_scan, connector_source, connector_write, plan_of,
};

/// [`connector_options`] with an inline secret and a URL that holds
/// credentials, whose values start with `mark`.
pub(crate) fn secret_options(mark: &str) -> BTreeMap<String, OptionValue> {
    let mut options = connector_options();
    let url = format!("https://{mark}-user:{mark}-pass@host/x");
    for (key, value) in [("password", format!("{mark}-inline")), ("url", url)] {
        options.insert(key.to_owned(), OptionValue::from_user(key, &value));
    }
    options
}

/// The named plans whose secrets travel beside them, so that `encode` alone
/// refuses them. They have golden files like the cases of `inventory`.
pub(crate) fn secret_cases() -> Vec<(String, PhysicalPlan)> {
    [
        (
            "connector_scan_secrets",
            PhysNode::Scan(connector_scan(connector_source(secret_options("golden")))),
        ),
        (
            "connector_write_secrets",
            connector_write(connector_source(secret_options("golden"))),
        ),
    ]
    .into_iter()
    .map(|(name, node)| (name.to_owned(), plan_of(node)))
    .collect()
}
