// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.pipeline.*` entries: what a deploy does with
//! a changed definition, how much of its history a pipeline keeps, and where the pipelines are kept (design
//! `0.4-M4-pipeline-deploy.md` §4.3 and §5).

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &PIPELINE_ON_DEFINITION_CHANGE,
    &PIPELINE_DEPLOYMENT_RETENTION,
    &PIPELINE_HISTORY_RETENTION,
    &PIPELINE_MANAGED_STORAGE_ROOT,
    &PIPELINE_CATALOG_LOCATION,
];

/// `krishiv.pipeline.onDefinitionChange`.
pub static PIPELINE_ON_DEFINITION_CHANGE: ConfigEntry = ConfigEntry {
    key: "krishiv.pipeline.onDefinitionChange",
    value_type: ValueType::Enum(&["spark", "error"]),
    default: None,
    doc: "What deploying a pipeline does when the definition of a member it already has \
          changed and the deploy carries no decision for it: `spark` does what Spark's \
          declarative pipelines do, `error` refuses the deploy with \
          KRISHIV_PIPELINE_DEFINITION_CHANGED, which names the members and how to decide. \
          Unset, a Spark declarative pipeline uses `spark` and the pipeline API uses `error`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.pipeline.deploymentRetention`.
pub static PIPELINE_DEPLOYMENT_RETENTION: ConfigEntry = ConfigEntry {
    key: "krishiv.pipeline.deploymentRetention",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(100)),
    doc: "How many of a pipeline's newest deployed versions are kept. A version a running run \
          or a retained epoch names, or one that holds a decision no run has applied yet, is \
          kept beyond that.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.pipeline.historyRetention`.
pub static PIPELINE_HISTORY_RETENTION: ConfigEntry = ConfigEntry {
    key: "krishiv.pipeline.historyRetention",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(1000)),
    doc: "How many run records the catalog keeps for each declarative pipeline. The oldest \
          finished runs are dropped first; a run that is queued or running is never dropped, \
          nor is the newest run of each streaming flow, which names the flow's checkpoint.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.pipeline.managedStorageRoot`.
pub static PIPELINE_MANAGED_STORAGE_ROOT: ConfigEntry = ConfigEntry {
    key: "krishiv.pipeline.managedStorageRoot",
    value_type: ValueType::String,
    default: None,
    doc: "A URI such as s3://bucket/pipelines. A pipeline whose storage is a direct child folder of it needs no WRITE FILES on that path, from the caller or the owner. All other checks stay. It gives nobody access to the folder outside the engine.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.pipeline.catalogLocation`.
pub static PIPELINE_CATALOG_LOCATION: ConfigEntry = ConfigEntry {
    key: "krishiv.pipeline.catalogLocation",
    value_type: ValueType::String,
    default: None,
    doc: "A URI such as s3://bucket/krishiv/pipelines or file:///var/lib/krishiv/pipelines, where \
          the server keeps its pipelines: ids, deployed versions and runs. A file: location works \
          on Unix only: elsewhere the server does not start with one, use an object store. Unset, \
          they are in memory only and a restart loses them. One server uses a location at a time: a server \
          started on it replaces the one before, which then refuses every pipeline call. The \
          server reads and writes it with its own fs.* settings; no session can read or write it, \
          whatever its rights. It must not contain, equal or lie under \
          krishiv.pipeline.managedStorageRoot.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};
