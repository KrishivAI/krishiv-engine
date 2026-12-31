// SPDX-License-Identifier: Apache-2.0
//! Streaming sinks that a connector crate brings: `writeStream.format(name)` finds them by name.
//!
//! The engine's own sinks (`memory`, `console`, `noop`, `foreach`) are built in and cannot be replaced.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use krishiv_common::error::{KrishivConnectorDuplicate, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_stream::sink::StreamSink;
use krishiv_types::StructType;
use krishiv_types::stream::SinkId;

use crate::stream_sources::StreamSourceDeps;

/// Names the engine's own sinks answer to.
const BUILT_IN: [&str; 6] = [
    "memory",
    "console",
    "noop",
    "foreach",
    "foreachbatch",
    "postgresql",
];

/// Builds the streaming sink of one format.
pub trait StreamSinkFactory: fmt::Debug + Send + Sync {
    /// The name `writeStream.format` finds the sink by; compared without case.
    fn name(&self) -> &str;

    /// The sink's name in progress reports; Spark prints its table class.
    fn description(&self) -> &str {
        self.name()
    }

    /// Checks the options and the query's columns without connecting to anything.
    ///
    /// # Errors
    /// An option that is unknown or has a bad value, or columns the sink cannot write.
    fn check(
        &self,
        options: &BTreeMap<String, OptionValue>,
        schema: &StructType,
    ) -> Result<(), KrishivError>;

    /// Builds the sink of one query. `exactly_once` is false when the query runs with a weaker guarantee on request.
    ///
    /// # Errors
    /// What [`check`](Self::check) refuses, and what this process does not allow (egress rules, files on the server).
    fn build(
        &self,
        id: SinkId,
        options: &BTreeMap<String, OptionValue>,
        schema: &StructType,
        exactly_once: bool,
        deps: &StreamSourceDeps,
    ) -> Result<Arc<dyn StreamSink>, KrishivError>;
}

/// The sinks of one engine, by lower-case name.
#[derive(Debug)]
pub(crate) struct StreamSinks {
    factories: BTreeMap<String, Arc<dyn StreamSinkFactory>>,
    deps: StreamSourceDeps,
}

impl StreamSinks {
    /// Registers the factories; two of one name, or one with a built-in's name, are refused.
    pub(crate) fn build(
        factories: Vec<Arc<dyn StreamSinkFactory>>,
        deps: StreamSourceDeps,
    ) -> Result<Self, KrishivError> {
        let mut by_name = BTreeMap::new();
        for factory in factories {
            let name = factory.name().to_ascii_lowercase();
            if BUILT_IN.contains(&name.as_str()) || by_name.contains_key(&name) {
                return Err(KrishivConnectorDuplicate {
                    connector: name,
                    role: "stream sink".to_owned(),
                }
                .into());
            }
            by_name.insert(name, factory);
        }
        Ok(Self {
            factories: by_name,
            deps,
        })
    }

    /// The factory of a format, whose name is already in lower case.
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<dyn StreamSinkFactory>> {
        self.factories.get(&name.to_ascii_lowercase())
    }

    /// What a factory may use of this process.
    pub(crate) fn deps(&self) -> &StreamSourceDeps {
        &self.deps
    }
}
