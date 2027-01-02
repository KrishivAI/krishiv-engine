// SPDX-License-Identifier: Apache-2.0
//! `kafka` as a connector of the SDK: streaming reads only.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_connector_sdk::{
    Connector, ConnectorError, ConnectorVersion, OpenRequest, OptionValue, Options, StreamContext,
    StreamSource, Table,
};

use crate::error::Result;
use crate::options::FORMAT;
use crate::source::KafkaSource;

/// The `kafka` format. It declares no options, so the engine treats every value as sensitive.
#[derive(Debug, Clone, Copy, Default)]
pub struct KafkaConnector;

impl Connector for KafkaConnector {
    fn name(&self) -> Cow<'_, str> {
        FORMAT.into()
    }

    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(1, 0)
    }

    fn open<'a>(&'a self, _: &'a OpenRequest) -> BoxFuture<'a, Result<Arc<dyn Table>>> {
        ready(Err(ConnectorError::unsupported("batch reads of Kafka"))).boxed()
    }

    fn open_stream<'a>(
        &'a self,
        req: &'a OpenRequest,
        cx: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>>> {
        let source = KafkaSource::try_new(&plain(&req.options), &cx);
        ready(source.map(|s| Arc::new(s) as Arc<dyn StreamSource>)).boxed()
    }
}

/// The options as text, secrets included: the Kafka client needs them, and the source shows no
/// `kafka.*` value in an error.
fn plain(options: &Options) -> BTreeMap<String, String> {
    options
        .keys()
        .filter_map(|key| {
            let value = match options.get(key)? {
                OptionValue::Plain(text) => text.clone(),
                OptionValue::Secret(secret) => secret.expose().to_owned(),
                _ => return None,
            };
            Some((key.to_owned(), value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;
    use crate::testing::{context, engine_error};

    fn request(options: &[(&str, OptionValue)]) -> OpenRequest {
        let mut all = Options::new();
        for (name, value) in options {
            all.insert(name, value.clone());
        }
        OpenRequest::analyze(all, Vec::new(), None)
    }

    fn text(value: &str) -> OptionValue {
        OptionValue::Plain(value.to_owned())
    }

    #[tokio::test]
    async fn opens_a_stream_and_refuses_a_batch_read() {
        let req = request(&[
            ("kafka.bootstrap.servers", text("localhost:1")),
            ("subscribe", text("t")),
            ("includeHeaders", text("true")),
        ]);
        let source = KafkaConnector.open_stream(&req, context()).await.unwrap();
        assert_eq!(source.schema().fields().len(), 8);

        let Err(e) = KafkaConnector.open(&req).await else {
            panic!("a batch read opened");
        };
        let class = engine_error(&e).error_class();
        assert_eq!(class, ErrorClass::KrishivUnsupportedFeature);
    }

    #[tokio::test]
    async fn a_bad_option_is_the_sources_error() {
        let req = request(&[
            ("kafka.bootstrap.servers", text("localhost:1")),
            ("subscribe", text("t")),
            ("includeHeaders", text("maybe")),
        ]);
        let Err(e) = KafkaConnector.open_stream(&req, context()).await else {
            panic!("a bad switch was accepted");
        };
        let class = engine_error(&e).error_class();
        assert_eq!(class, ErrorClass::LegacyErrorTemp3206);
    }
}
