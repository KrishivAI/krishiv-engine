// SPDX-License-Identifier: Apache-2.0
//! The connected Kafka client of a source, with the [`Relay`] it dials through when its addresses have a
//! rule.

use std::ops::Deref;
use std::sync::Arc;

use krafka::Kafka;

use crate::error::Result;
use crate::options::Hidden;
use crate::relay::{AddressRule, Relay};

/// A connected client. Clones share the connections; the relay runs until the last one is dropped.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    kafka: Kafka,
    _relay: Option<Arc<Relay>>,
}

impl Deref for Client {
    type Target = Kafka;

    fn deref(&self) -> &Kafka {
        &self.kafka
    }
}

impl Client {
    /// Connects with the `kafka.*` options `properties`; with a `rule`, every connection is to an address it
    /// allows.
    ///
    /// # Errors
    /// `KRISHIV_KAFKA_CLIENT_ERROR`: an option the client refuses, no broker that answers, or brokers
    /// at addresses the rule refuses.
    pub(crate) async fn connect(
        properties: &krafka::Properties,
        hidden: &Hidden,
        rule: Option<&AddressRule>,
    ) -> Result<Self> {
        let mut builder = Kafka::builder_from_properties(properties)
            .map_err(|e| hidden.client_error("apply the Kafka client options", &e))?;
        let relay = match rule {
            None => None,
            Some(rule) => {
                let relay = Relay::start(rule.clone())
                    .await
                    .map_err(|e| hidden.client_error("connect", &e))?;
                builder = builder.proxy(relay.proxy());
                Some(Arc::new(relay))
            }
        };
        let kafka = builder.connect().await.map_err(|e| {
            if relay.as_ref().is_some_and(|r| r.refused()) {
                hidden.client_error(
                    "connect",
                    &"a broker's address is refused by the egress policy (private address)",
                )
            } else {
                hidden.client_error("connect", &e)
            }
        })?;
        Ok(Self {
            kafka,
            _relay: relay,
        })
    }
}
