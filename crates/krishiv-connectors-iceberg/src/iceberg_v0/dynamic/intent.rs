// SPDX-License-Identifier: Apache-2.0
//! The intent record: what the sink knew about each table just before it tried to commit a group.
//!
//! `intents/e<group>/g<generation>-<n>` in the sink's checkpoint folder, created only if absent,
//! holds up to [`MAX_TABLES`] tables. The newest intent of a table bounds the walk over its
//! history ([`super::decide`]). `intents/floor/<group>-g<generation>` says that the intents up to
//! that group may be deleted; the highest group counts. `intents/floor/start-g<generation>` says that
//! none was deleted yet.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The format that this version writes, and the newest that it reads.
const VERSION: u32 = 1;

/// The most tables in one record.
pub(crate) const MAX_TABLES: usize = 100;

/// A record that cannot be used. The caller then counts nothing as "not tried".
#[derive(Debug, thiserror::Error)]
pub(crate) enum IntentError {
    /// Not a record.
    #[error("the intent record cannot be read: {0}")]
    Json(#[from] serde_json::Error),
    /// Written by a newer version, or without a version.
    #[error("the intent record has format version {0}, this version reads up to {VERSION}")]
    Version(u32),
    /// More tables than [`MAX_TABLES`].
    #[error("the intent record has {0} tables, more than {MAX_TABLES}")]
    TooManyTables(usize),
}

/// The newest epoch of this query and sink that is in a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Landed {
    /// Every section up to this epoch is in the table or was dropped by rule; none above it is.
    Epoch(u64),
    /// Nothing landed yet.
    None,
    /// The table's history no longer says.
    Unknown,
}

impl Landed {
    /// What is known when both a mark and a record say something: the later epoch.
    pub(crate) fn and_mark(self, mark: Option<u64>) -> Self {
        match (self, mark) {
            (Self::Epoch(l), Some(m)) => Self::Epoch(l.max(m)),
            (_, Some(m)) => Self::Epoch(m),
            (landed, None) => landed,
        }
    }
}

/// One table of a record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct TableIntent {
    /// The table's uuid.
    pub(crate) uuid: String,
    /// The branch that the sink writes.
    pub(crate) branch: String,
    /// The branch's head that the walk started from; `None`: there was no snapshot.
    pub(crate) base: Option<i64>,
    /// The walk's result: what had landed at `base`.
    pub(crate) landed_through: Landed,
    /// The lowest epoch among the sections of the attempt.
    pub(crate) first: u64,
}

#[derive(Serialize, Deserialize)]
struct Record {
    version: u32,
    tables: Vec<TableIntent>,
}

#[derive(Deserialize)]
struct Version {
    version: u32,
}

/// The bytes of a record.
pub(crate) fn serialize(tables: Vec<TableIntent>) -> Result<Vec<u8>, IntentError> {
    if tables.len() > MAX_TABLES {
        return Err(IntentError::TooManyTables(tables.len()));
    }
    let version = VERSION;
    Ok(serde_json::to_vec(&Record { version, tables })?)
}

/// The tables of a record.
pub(crate) fn parse(bytes: &[u8]) -> Result<Vec<TableIntent>, IntentError> {
    // The version first: a newer record may have another shape.
    let Version { version } = serde_json::from_slice(bytes)?;
    if version == 0 || version > VERSION {
        return Err(IntentError::Version(version));
    }
    Ok(serde_json::from_slice::<Record>(bytes)?.tables)
}

/// A record's place among the others: the newest intent of a table is the one with the highest
/// id. Two live coordinators have different generations, so they never write the same file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct IntentId {
    /// The group that the attempt commits.
    pub(crate) group: u64,
    /// The coordinator's generation.
    pub(crate) generation: u64,
    /// The number among the generation's records of the group.
    pub(crate) n: u64,
}

impl fmt::Display for IntentId {
    /// The path below `intents/`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "e{}/g{}-{}", self.group, self.generation, self.n)
    }
}

impl IntentId {
    /// Reads a path below `intents/`; `None` for any other file.
    pub(crate) fn parse(path: &str) -> Option<Self> {
        let (group, name) = path.strip_prefix('e')?.split_once("/g")?;
        let (generation, n) = name.split_once('-')?;
        Some(Self {
            group: number(group)?,
            generation: number(generation)?,
            n: number(n)?,
        })
    }
}

/// Up to which group intents may be gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Floor {
    /// None is gone: every attempt since the sink's first start has its intent. The first group can
    /// be 0, so a number cannot say it.
    Start,
    /// Those of this group and the ones before it.
    Group(u64),
}

impl Floor {
    /// Whether an attempt with a section of `epoch` left an intent for sure.
    pub(crate) fn is_below(self, epoch: u64) -> bool {
        match self {
            Self::Start => true,
            Self::Group(group) => group < epoch,
        }
    }
}

/// The path of a floor file below `intents/`.
pub(crate) fn floor_path(floor: Floor, generation: u64) -> String {
    match floor {
        Floor::Start => format!("floor/start-g{generation}"),
        Floor::Group(group) => format!("floor/{group}-g{generation}"),
    }
}

/// The floor that the files below `intents/` give. `None`: there is no floor file, so an intent
/// may be missing without a trace.
pub(crate) fn floor<'a>(paths: impl IntoIterator<Item = &'a str>) -> Option<Floor> {
    let floor = |path: &str| {
        let (group, generation) = path.strip_prefix("floor/")?.split_once("-g")?;
        number(generation)?;
        match group {
            "start" => Some(Floor::Start),
            group => number(group).map(Floor::Group),
        }
    };
    paths.into_iter().filter_map(floor).max()
}

/// A number as this module writes it: digits only, no leading zero.
pub(super) fn number(text: &str) -> Option<u64> {
    let n: u64 = text.parse().ok()?;
    (n.to_string() == text).then_some(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(base: Option<i64>, landed_through: Landed) -> TableIntent {
        TableIntent {
            uuid: "9c12d441-03fe-4693-9a96-a0705ddf69c1".into(),
            branch: "main".into(),
            base,
            landed_through,
            first: 7,
        }
    }

    #[test]
    fn the_format_is_stable() {
        let bytes = serialize(vec![
            table(Some(3_051_729_675_574_597_004), Landed::Epoch(6)),
            table(None, Landed::None),
        ])
        .unwrap();
        let expected = concat!(
            r#"{"version":1,"tables":[{"uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","#,
            r#""branch":"main","base":3051729675574597004,"landed-through":{"epoch":6},"first":7},"#,
            r#"{"uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","branch":"main","base":null,"#,
            r#""landed-through":"none","first":7}]}"#
        );
        assert_eq!(String::from_utf8(bytes).unwrap(), expected);
    }

    #[test]
    fn a_record_reads_back() {
        for landed in [Landed::Epoch(0), Landed::None, Landed::Unknown] {
            let tables = vec![table(Some(-1), landed), table(None, landed)];
            assert_eq!(parse(&serialize(tables.clone()).unwrap()).unwrap(), tables);
        }
    }

    #[test]
    fn other_records_are_refused() {
        let newer = br#"{"version":2,"other":[]}"#;
        assert!(matches!(parse(newer), Err(IntentError::Version(2))));
        assert!(matches!(
            parse(br#"{"version":0,"tables":[]}"#),
            Err(IntentError::Version(0))
        ));
        for bytes in [
            &b""[..],
            b"{}",
            br#"{"version":1}"#,
            br#"{"version":1,"tab"#,
        ] {
            assert!(matches!(parse(bytes), Err(IntentError::Json(_))));
        }
        let many = vec![table(None, Landed::None); MAX_TABLES + 1];
        assert!(matches!(
            serialize(many),
            Err(IntentError::TooManyTables(101))
        ));
    }

    #[test]
    fn ids_order_by_group_then_generation_then_number() {
        let id = |group, generation, n| IntentId {
            group,
            generation,
            n,
        };
        let ordered = [id(2, 9, 9), id(10, 1, 3), id(10, 2, 0), id(10, 2, 11)];
        assert!(ordered.is_sorted());
        for id in ordered {
            assert_eq!(IntentId::parse(&id.to_string()), Some(id));
        }
        for path in [
            "e1",
            "e1/g2",
            "e01/g2-3",
            "e1/g+2-3",
            "floor/1-g2",
            "e1/g2-3.tmp",
        ] {
            assert_eq!(IntentId::parse(path), None, "{path}");
        }
    }

    #[test]
    fn the_highest_floor_counts() {
        let path = |group, generation| floor_path(Floor::Group(group), generation);
        let start = floor_path(Floor::Start, 1);
        assert_eq!(start, "floor/start-g1");
        assert_eq!(floor([start.as_str()]), Some(Floor::Start));
        let zero = path(0, 1);
        assert_eq!(floor([start.as_str(), &zero]), Some(Floor::Group(0)));
        let paths = [start, zero, path(12, 2), path(9, 3)];
        let all = paths.iter().map(String::as_str).chain(["e99/g1-0"]);
        assert_eq!(floor(all), Some(Floor::Group(12)));
        assert_eq!(floor(["e99/g1-0", "floor/x-g1", "floor/3"]), None);
    }

    #[test]
    fn a_mark_and_a_record_give_the_later_epoch() {
        assert_eq!(Landed::Epoch(5).and_mark(Some(3)), Landed::Epoch(5));
        assert_eq!(Landed::Epoch(5).and_mark(Some(8)), Landed::Epoch(8));
        assert_eq!(Landed::None.and_mark(Some(3)), Landed::Epoch(3));
        assert_eq!(Landed::Unknown.and_mark(Some(3)), Landed::Epoch(3));
        assert_eq!(Landed::Unknown.and_mark(None), Landed::Unknown);
    }
}
