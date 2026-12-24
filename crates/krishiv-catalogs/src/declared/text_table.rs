// SPDX-License-Identifier: Apache-2.0
//! Which metastore tables are Hive text tables, and the options `krishiv_io::HiveTextFormat` reads them with
//! (design `0.4-hive-tables.md` §5).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_io::{FileFormat, HiveTextFormat};
use krishiv_plan::analyzer::{TableColumn, TableMeta};
use krishiv_types::DataType;

use super::file_scan::refused;
use crate::partition::CatalogPartition;

/// The field metadata that names a `CHAR(n)` or `VARCHAR(n)` column to the reader.
const CHAR_VARCHAR_KEY: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// How a text table's files are read: the parameters of its serde, the table's own over them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TextTable {
    /// The reader's options for a table without partitions, and what a partition takes from its table.
    pub(super) options: BTreeMap<String, String>,
}

impl TextTable {
    /// The table stored this way, or `None` when it is not text of `LazySimpleSerDe` or `OpenCSVSerde`.
    pub(super) fn of(
        input_format: Option<&str>,
        serde: Option<&str>,
        serde_parameters: &BTreeMap<String, String>,
        table_parameters: &BTreeMap<String, String>,
    ) -> Option<Self> {
        let serde = serde_of(input_format, serde)?;
        let mut options = known(serde_parameters);
        options.extend(known(table_parameters));
        options.insert("serde".to_owned(), serde.to_owned());
        Some(Self { options })
    }

    /// Whether the table's serde is `OpenCSVSerde`, which makes every column of its files a string.
    pub(super) fn is_csv(&self) -> bool {
        is_csv(&self.options)
    }

    /// The reader's options for the files of `partition`: its own parameters over its serde's, over what the
    /// table sets. `None` when its files are not text either serde reads.
    pub(super) fn partition(
        &self,
        partition: &CatalogPartition,
    ) -> Option<BTreeMap<String, String>> {
        let serde = serde_of(
            partition.input_format.as_deref(),
            partition.serde.as_deref(),
        )?;
        let mut out = self.options.clone();
        out.extend(known(&partition.serde_parameters));
        out.extend(known(&partition.parameters));
        out.insert("serde".to_owned(), serde.to_owned());
        Some(out)
    }
}

/// Whether these reader's options are those of `OpenCSVSerde`.
pub(super) fn is_csv(options: &BTreeMap<String, String>) -> bool {
    options.get("serde").is_some_and(|s| s == "csv")
}

/// The reader's name for the serde of text files, or `None` for another format or serde.
fn serde_of(input_format: Option<&str>, serde: Option<&str>) -> Option<&'static str> {
    let class = |c: Option<&str>| {
        c.and_then(|c| c.rsplit('.').next())
            .map(str::to_ascii_lowercase)
    };
    if class(input_format).as_deref() != Some("textinputformat") {
        return None;
    }
    match class(serde)?.as_str() {
        "lazysimpleserde" => Some("lazy"),
        "opencsvserde" => Some("csv"),
        _ => None,
    }
}

/// The parameters a serde reads. Hive's names are case-sensitive, the reader's options are not: another
/// spelling is no property.
fn known(parameters: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let known = HiveTextFormat.options().options;
    parameters
        .iter()
        .filter(|(k, _)| known.iter().any(|o| o.name == **k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// `OpenCSVSerde` makes every column of the files a string, whatever the table declares; the partition
/// columns keep their types.
pub(super) fn apply_serde(meta: &mut TableMeta, partition_columns: &[String], text: &TextTable) {
    if !text.is_csv() {
        return;
    }
    let data = meta.columns.len().saturating_sub(partition_columns.len());
    for c in meta.columns.iter_mut().take(data) {
        *c = TableColumn::new(&c.name, DataType::String, true);
    }
}

/// The schema of the files with each `CHAR(n)` and `VARCHAR(n)` column named to the reader, which cuts and pads.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for one inside an array, map or struct.
pub(super) fn schema(relation: &str, columns: &[TableColumn]) -> Result<SchemaRef, KrishivError> {
    let fields = columns
        .iter()
        .map(|c| {
            let field = c.data_type.to_arrow_field(c.name.clone(), c.nullable);
            let Some(declared) = &c.char_varchar else {
                return Ok(field);
            };
            if c.data_type != DataType::String {
                return Err(refused(
                    relation,
                    "reading a text table with a CHAR or VARCHAR inside an array, map or struct",
                ));
            }
            let mut metadata = field.metadata().clone();
            metadata.insert(CHAR_VARCHAR_KEY.to_owned(), declared.clone());
            Ok(field.with_metadata(metadata))
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::{FileMetadata, TableIdent, TableKind};

    use super::*;

    const TEXT: Option<&str> = Some("org.apache.hadoop.mapred.TextInputFormat");
    const LAZY: Option<&str> = Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe");
    const CSV: Option<&str> = Some("org.apache.hadoop.hive.serde2.OpenCSVSerde");

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn the_serde_and_the_input_format_both_decide() {
        let none = BTreeMap::new();
        let sequence = Some("org.apache.hadoop.mapred.SequenceFileInputFormat");
        let json = Some("org.apache.hive.hcatalog.data.JsonSerDe");
        let options = |i, s, a, b| TextTable::of(i, s, a, b).map(|t| t.options);
        assert_eq!(
            options(TEXT, LAZY, &none, &none),
            Some(map(&[("serde", "lazy")]))
        );
        assert_eq!(
            options(TEXT, CSV, &none, &none),
            Some(map(&[("serde", "csv")]))
        );
        assert_eq!(options(sequence, LAZY, &none, &none), None);
        assert_eq!(options(TEXT, json, &none, &none), None);
        assert_eq!(options(None, LAZY, &none, &none), None);
        assert_eq!(options(TEXT, None, &none, &none), None);
    }

    #[test]
    fn the_tables_properties_go_over_the_serdes_and_an_unknown_one_nowhere() {
        let serde = map(&[
            ("field.delim", "|"),
            ("FIELD.DELIM", ","),
            ("serialization.null.format", "a"),
            ("other", "x"),
        ]);
        let table = map(&[
            ("serialization.null.format", "b"),
            ("field.delim", ";"),
            ("skip.header.line.count", "1"),
        ]);
        assert_eq!(
            TextTable::of(TEXT, LAZY, &serde, &table).map(|t| t.options),
            Some(map(&[
                ("field.delim", ";"),
                ("serde", "lazy"),
                ("serialization.null.format", "b"),
            ]))
        );
    }

    #[test]
    fn a_partition_sets_its_parameters_over_its_serde_and_both_over_the_table() {
        let table = TextTable::of(
            TEXT,
            LAZY,
            &map(&[
                ("field.delim", "a"),
                ("escape.delim", "a"),
                ("mapkey.delim", "a"),
                ("serialization.format", "a"),
            ]),
            &map(&[
                ("field.delim", "b"),
                ("escape.delim", "b"),
                ("mapkey.delim", "b"),
            ]),
        )
        .unwrap();
        let mut partition = CatalogPartition {
            values: Vec::new(),
            location: String::new(),
            input_format: TEXT.map(str::to_owned),
            serde: CSV.map(str::to_owned),
            serde_parameters: map(&[("field.delim", "c"), ("escape.delim", "c")]),
            parameters: map(&[("field.delim", "d"), ("numRows", "1")]),
        };
        assert_eq!(
            table.partition(&partition),
            Some(map(&[
                ("escape.delim", "c"),
                ("field.delim", "d"),
                ("mapkey.delim", "b"),
                ("serde", "csv"),
                ("serialization.format", "a"),
            ]))
        );
        partition.serde = Some("ParquetHiveSerDe".to_owned());
        assert_eq!(table.partition(&partition), None);
    }

    #[test]
    fn a_csv_table_has_string_columns_but_typed_partition_columns() {
        let mut n = TableColumn::new("n", DataType::Integer, true);
        n.char_varchar = Some("char(3)".to_owned());
        let p = TableColumn::new("p", DataType::Integer, true);
        let mut meta = TableMeta {
            ident: TableIdent {
                catalog: "c".to_owned(),
                namespace: vec!["d".to_owned()],
                name: "t".to_owned(),
            },
            columns: vec![n, p],
            version: None,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments: BTreeMap::new(),
        };
        let keys = ["p".to_owned()];
        let before = meta.columns.clone();
        let none = BTreeMap::new();
        let text = |serde| TextTable::of(TEXT, serde, &none, &none).unwrap();
        apply_serde(&mut meta, &keys, &text(LAZY));
        assert_eq!(meta.columns, before);
        apply_serde(&mut meta, &keys, &text(CSV));
        assert_eq!(meta.columns[0].data_type, DataType::String);
        assert_eq!(meta.columns[0].char_varchar, None);
        assert_eq!(meta.columns[1].data_type, DataType::Integer);
    }

    #[test]
    fn a_char_column_is_named_to_the_reader_and_a_nested_one_refused() {
        let mut c = TableColumn::new("c", DataType::String, true);
        c.char_varchar = Some("char(3)".to_owned());
        let read = schema("t", std::slice::from_ref(&c)).unwrap();
        assert_eq!(read.field(0).metadata()[CHAR_VARCHAR_KEY], "char(3)");
        let mut nested = TableColumn::new(
            "a",
            krishiv_types::parse_data_type("array<string>").unwrap(),
            true,
        );
        nested.char_varchar = Some("array<char(3)>".to_owned());
        let e = schema("t", &[nested]).unwrap_err();
        assert!(e.to_string().contains("CHAR or VARCHAR inside"), "{e}");
    }
}
