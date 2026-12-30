// SPDX-License-Identifier: Apache-2.0
//! Sizes that shape a plan: broadcast and exchange partitions.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The largest estimated join build broadcast without a hint (P2-T174
/// unit 4).
pub static AUTO_BROADCAST_JOIN_THRESHOLD: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.autoBroadcastJoinThreshold",
    value_type: ValueType::SignedSize,
    #[expect(clippy::cast_possible_wrap, reason = "10 MiB")]
    default: Some(ConfigValue::Int((10 * MIB) as i64)),
    doc: "The largest estimated size, in bytes, of a join input that is broadcast to every \
          task without a hint. A negative value turns broadcasting by size off; a \
          `BROADCAST` hint still broadcasts.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.autoBroadcastJoinThreshold"),
};

/// Target partition size, to replace a fixed shuffle partition count; read by nothing yet.
pub static TARGET_PARTITION_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.targetPartitionBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 * MIB)),
    doc: "Target size of an exchange partition. Nothing reads it yet: the value is accepted \
          and has no effect. File scans are split by `spark.sql.files.maxPartitionBytes`.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
