// SPDX-License-Identifier: Apache-2.0

use super::*;

fn parse(extra: &[(&str, &str)]) -> Result<WriteOptions, WriteOptionError> {
    let url = [("url", "jdbc:postgresql://host/db")];
    WriteOptions::parse(url.iter().chain(extra).copied(), Release::V4_2)
}

#[test]
fn defaults() {
    let o = parse(&[("dbtable", " t ")]).unwrap();
    assert_eq!(o.table, "t");
    assert!(!o.truncate);
    assert_eq!(o.cascade_truncate, None);
    assert_eq!(o.batch_size, 1000);
    assert_eq!(o.isolation, Isolation::ReadUncommitted);
    assert_eq!(o.create_table_options, "");
    assert_eq!(o.create_table_column_types, None);
    assert_eq!(o.table_comment, "");
}

#[test]
fn names_match_in_any_case() {
    let o = parse(&[
        ("dbTable", "t"),
        ("TRUNCATE", "True"),
        ("cascadeTruncate", "false"),
        ("batchSize", "7"),
        ("isolationLevel", "NONE"),
        ("createTableOptions", "TABLESPACE x"),
        ("createTableColumnTypes", "a CHAR(3)"),
        ("tableComment", "c"),
    ])
    .unwrap();
    assert!(o.truncate);
    assert_eq!(o.cascade_truncate, Some(false));
    assert_eq!(o.batch_size, 7);
    assert_eq!(o.isolation, Isolation::None);
    assert_eq!(o.isolation.begin_text(), None);
    assert_eq!(o.create_table_options, "TABLESPACE x");
    assert_eq!(o.create_table_column_types.as_deref(), Some("a CHAR(3)"));
    assert_eq!(o.table_comment, "c");
}

#[test]
fn refusals() {
    assert_eq!(
        parse(&[("query", "SELECT 1")]).unwrap_err(),
        WriteOptionError::Query
    );
    assert_eq!(
        parse(&[("dbtable", "t"), ("numPartitions", "0")]).unwrap_err(),
        WriteOptionError::NumPartitions(0)
    );
    assert_eq!(
        parse(&[("dbtable", "t"), ("batchsize", "0")]).unwrap_err(),
        OptionError::BatchSize(0).into()
    );
}
