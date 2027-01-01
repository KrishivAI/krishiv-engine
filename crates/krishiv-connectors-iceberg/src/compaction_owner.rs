// SPDX-License-Identifier: Apache-2.0
//! Who compacts a table (design `0.4-ice-auto-compact.md` §1). A catalog that compacts its tables
//! itself, or whose policy is that nobody does, stops the engine's automatic compaction, whatever
//! the engine's settings say. `CALL system.rewrite_data_files` is the user's and is never stopped.

/// Who compacts a table without being asked.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompactionOwner {
    /// The engine, when its settings turn automatic compaction on.
    #[default]
    Engine,
    /// The catalog, on its own schedule.
    Catalog,
    /// Nobody: the table's policy turns automatic compaction off.
    Nobody,
    /// The catalog names an owner this version does not know. The engine leaves the table alone.
    Unknown,
}

impl CompactionOwner {
    /// The key of a table's `config` in a `loadTable` answer that names the owner.
    pub const CONFIG_KEY: &'static str = "krishiv.maintenance.compaction";

    /// The owner that `value` of [`Self::CONFIG_KEY`] names: `catalog` or `off`, in any case.
    #[must_use]
    pub fn named(value: &str) -> Self {
        match value.trim() {
            v if v.eq_ignore_ascii_case("catalog") => Self::Catalog,
            v if v.eq_ignore_ascii_case("off") => Self::Nobody,
            _ => Self::Unknown,
        }
    }

    /// Why the engine leaves the table alone; `None` when it may compact it.
    pub(crate) fn refusal(self) -> Option<&'static str> {
        match self {
            Self::Engine => None,
            Self::Catalog => Some("the catalog compacts the table"),
            Self::Nobody => Some("the catalog turns automatic compaction of the table off"),
            Self::Unknown => Some(
                "the catalog's krishiv.maintenance.compaction for the table is neither catalog nor off",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_engine_itself_may_compact() {
        for (value, owner) in [
            ("catalog", CompactionOwner::Catalog),
            (" Catalog ", CompactionOwner::Catalog),
            ("OFF", CompactionOwner::Nobody),
            ("engine", CompactionOwner::Unknown),
            ("", CompactionOwner::Unknown),
        ] {
            assert_eq!(CompactionOwner::named(value), owner, "{value:?}");
            assert!(owner.refusal().is_some());
        }
        assert_eq!(CompactionOwner::default().refusal(), None);
    }
}
