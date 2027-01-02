// SPDX-License-Identifier: Apache-2.0
//! Column matching and the options of a streaming table write.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::mv_table::OnLostMark;
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use super::{TableOptions, match_columns};

fn column(name: &str, data_type: DataType, nullable: bool) -> TableColumn {
    TableColumn::new(name, data_type, nullable)
}

fn class(result: Result<Vec<usize>, KrishivError>) -> String {
    result.unwrap_err().error_class().name().to_owned()
}

fn options(pairs: &[(&str, &str)]) -> Result<TableOptions, KrishivError> {
    let options: BTreeMap<String, OptionValue> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect();
    TableOptions::parse(&options)
}

#[test]
fn columns_are_matched_by_name_in_the_tables_order() {
    let table = [
        column("id", DataType::Long, true),
        column("Name", DataType::String, true),
    ];
    let data = [
        column("name", DataType::String, true),
        column("id", DataType::Long, false),
    ];
    assert_eq!(match_columns("`t`", &table, &data, false).unwrap(), [1, 0]);
    assert_eq!(
        class(match_columns("`t`", &table, &data, true)),
        "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA"
    );
}

#[test]
fn columns_that_do_not_fit_are_refused() {
    let long = |name: &str| column(name, DataType::Long, true);
    let table = [long("id")];
    let refused = |data: &[TableColumn]| class(match_columns("`t`", &table, data, false));
    assert_eq!(refused(&[]), "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA");
    assert_eq!(
        refused(&[long("id"), long("ID")]),
        "INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME"
    );
    assert_eq!(
        refused(&[long("id"), long("other")]),
        "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS"
    );
    // Spark's INSERT would widen it; a stream casts nothing.
    assert_eq!(
        refused(&[column("id", DataType::Integer, true)]),
        "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
    );
    let required = [column("id", DataType::Long, false)];
    assert_eq!(
        class(match_columns("`t`", &required, &[long("id")], false)),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    let mut char_column = column("c", DataType::String, true);
    char_column.char_varchar = Some("char(5)".to_owned());
    assert_eq!(
        class(match_columns(
            "`t`",
            &[char_column],
            &[column("c", DataType::String, true)],
            false
        )),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
}

#[test]
fn nulls_inside_a_value_need_a_place_that_takes_them() {
    let list = |nulls| DataType::Array(std::sync::Arc::new(ArrayType::new(DataType::Long, nulls)));
    let nested =
        |nulls| DataType::Struct(StructType::new([StructField::new("l", list(nulls), true)]));
    let matched = |from, to| {
        let (from, to) = (column("s", from, true), column("s", to, true));
        match_columns("`t`", &[to], &[from], false).is_ok()
    };
    assert!(matched(nested(false), nested(true)));
    assert!(!matched(nested(true), nested(false)));
}

#[test]
fn the_options_take_only_their_values() {
    let read = options(&[
        ("ONLOSTCOMMITMARK", "Skip"),
        ("onIncompatibleGroup", "skip"),
    ])
    .unwrap();
    assert_eq!(read.on_lost_mark, OnLostMark::Skip);
    assert!(read.skip_incompatible);
    let unset = options(&[]).unwrap();
    assert_eq!(unset.on_lost_mark, OnLostMark::Fail);
    assert!(!unset.skip_incompatible);
    let e = options(&[("onIncompatibleGroup", "commit")]).unwrap_err();
    assert!(e.to_string().contains("onIncompatibleGroup"), "{e}");
}
