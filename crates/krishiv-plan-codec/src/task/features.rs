// SPDX-License-Identifier: Apache-2.0
//! The features of cluster messages (ADR 0040): what a reader must know to
//! read a body, by name. An encoder derives them from the message alone.
//!
//! A name is for one build being older within the same protocol version. The
//! schema marks each field with the feature that covers it, and
//! `plan-protogen --check` compares the two.

macro_rules! registry {
    ($(($id:ident, $variant:ident, $meaning:literal),)*) => {
        /// A feature of a cluster message. The order is alphabetical by id,
        /// so a sorted list of features is a sorted list of names.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum TaskFeature {
            $(#[doc = $meaning] $variant,)*
        }

        impl TaskFeature {
            /// Every feature, in the order of the registry.
            pub const ALL: &[Self] = &[$(Self::$variant),*];

            /// The name written in `required_features`.
            #[must_use]
            pub const fn id(self) -> &'static str {
                match self {
                    $(Self::$variant => stringify!($id),)*
                }
            }
        }

        /// The names of the features that this release can read.
        pub const FEATURES: &[&str] = &[$(stringify!($id)),*];
    };
}

registry! {
    (cache_blocks, CacheBlocks, "`RunTasks` names the cache fills that its tasks write or read."),
    (connector_scan, ConnectorScan, "`RunTasks` carries the state and splits of a connector scan."),
    (connector_write, ConnectorWrite, "A connector's write handle, and its commit message in a report."),
    (inline_outputs, InlineOutputs, "A small map output travels in the task's report."),
    (map_reduce_ranges, MapReduceRanges, "An input reads another reduce range of single maps."),
    (map_stats, MapStats, "A report has the rows and bytes of each reduce partition."),
    (observed_metrics, ObservedMetrics, "A report has partial observed metrics."),
    (operator_profile, OperatorProfile, "A report has the operator profile of the attempt."),
    (partition_slices, PartitionSlices, "An input reads one piece of a reduce partition."),
    (python_source, PythonSource, "`RunTasks` carries the state and splits of a Python data source."),
    (remote_values, RemoteValues, "A stage waits for filters that another stage builds."),
    (task_usage, TaskUsage, "A report has what the attempt used."),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_registry_is_sorted() {
        assert!(FEATURES.is_sorted_by(|a, b| a < b));
        assert_eq!(FEATURES.len(), TaskFeature::ALL.len());
    }
}
