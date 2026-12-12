// SPDX-License-Identifier: Apache-2.0
//! Storage levels by name, and the session default (`spark.sql.defaultCacheStorageLevel`).

use krishiv_common::config::{CACHE_DEFAULT_STORAGE_LEVEL, Config};

use crate::StorageLevel;

impl StorageLevel {
    /// The level Spark's `StorageLevel.fromString` names (ASCII case-insensitive, surrounding
    /// blanks ignored), `None` for any other name. The `_SER` levels keep the rows serialized
    /// (`deserialized` false).
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        let serialized = |level: Self| Self {
            deserialized: false,
            ..level
        };
        Some(match name.trim().to_ascii_uppercase().as_str() {
            "NONE" => Self::NONE,
            "DISK_ONLY" => Self::DISK_ONLY,
            "DISK_ONLY_2" => Self::DISK_ONLY_2,
            "DISK_ONLY_3" => Self {
                replication: 3,
                ..Self::DISK_ONLY
            },
            "MEMORY_ONLY" => Self::MEMORY_ONLY,
            "MEMORY_ONLY_2" => Self::MEMORY_ONLY_2,
            "MEMORY_ONLY_SER" => serialized(Self::MEMORY_ONLY),
            "MEMORY_ONLY_SER_2" => serialized(Self::MEMORY_ONLY_2),
            "MEMORY_AND_DISK" => Self::MEMORY_AND_DISK,
            "MEMORY_AND_DISK_2" => Self::MEMORY_AND_DISK_2,
            "MEMORY_AND_DISK_SER" => serialized(Self::MEMORY_AND_DISK),
            "MEMORY_AND_DISK_SER_2" => serialized(Self::MEMORY_AND_DISK_2),
            "OFF_HEAP" => Self::OFF_HEAP,
            _ => return None,
        })
    }

    /// Spark's `StorageLevel.toString`, as `EXPLAIN` prints it.
    pub(crate) fn spark_text(self) -> String {
        let flags = [
            (self.use_disk, "disk"),
            (self.use_memory, "memory"),
            (self.use_off_heap, "offheap"),
            (self.deserialized, "deserialized"),
        ];
        let mut text = String::from("StorageLevel(");
        for (_, name) in flags.iter().filter(|(on, _)| *on) {
            text.push_str(name);
            text.push_str(", ");
        }
        format!("{text}{} replicas)", self.replication)
    }

    /// The level `cache()`, `catalog.cacheTable` and `CACHE TABLE` use under `config`
    /// (`MEMORY_AND_DISK` unless `spark.sql.defaultCacheStorageLevel` says otherwise).
    pub(crate) fn default_of(config: &Config) -> Self {
        config
            .get(&CACHE_DEFAULT_STORAGE_LEVEL)
            .and_then(|v| v.as_str())
            .and_then(Self::from_name)
            .unwrap_or(Self::MEMORY_AND_DISK)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_map_to_levels() {
        assert_eq!(
            StorageLevel::from_name("disk_only"),
            Some(StorageLevel::DISK_ONLY)
        );
        assert_eq!(
            StorageLevel::from_name("DISK_ONLY_3").map(|l| l.replication),
            Some(3)
        );
        let ser = StorageLevel::from_name("MEMORY_AND_DISK_SER_2").unwrap();
        assert!(ser.use_disk && ser.use_memory && !ser.deserialized && ser.replication == 2);
        // Spark 4.2.0's `StorageLevel.OFF_HEAP` falls back to disk and holds serialized rows.
        assert_eq!(
            StorageLevel::from_name("OFF_HEAP").map(StorageLevel::spark_text),
            Some("StorageLevel(disk, memory, offheap, 1 replicas)".to_owned())
        );
        // Spark 4.2.0 refuses these too: only the memory levels have a `_SER` name.
        for name in [
            "bogus",
            "NONE_SER",
            "DISK_ONLY_SER",
            "DISK_ONLY_SER_2",
            "MEMORY_ONLY_2_SER",
            "OFF_HEAP_SER",
        ] {
            assert_eq!(StorageLevel::from_name(name), None, "{name}");
        }
    }
}
