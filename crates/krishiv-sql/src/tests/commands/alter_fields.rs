// SPDX-License-Identifier: Apache-2.0
//! `PARTITION FIELD`, `WRITE ..`, `IDENTIFIER FIELDS`, `REPLACE COLUMNS` and the column list of
//! `ALTER COLUMN`. The refusals are those of Spark 3.5.9, 4.0.0 and 4.1.0 with Iceberg 1.12.0.

use super::*;
use crate::ast::{
    AlterTableAction, ColumnName, DdlName, PartitionFieldChange, PartitionTransform, WriteOrdering,
    WriteSpec,
};

/// The action of `ALTER TABLE t <action>`.
fn action(action: &str) -> AlterTableAction {
    let sql = format!("ALTER TABLE t {action}");
    match checked(&sql) {
        ast::Statement::AlterTable(a) => a.action,
        other => panic!("{sql}: {other:?}"),
    }
}

/// The error of `ALTER TABLE t <action>`: its class and its first message parameter.
fn refused(action: &str, options: &ParserOptions) -> (ErrorClass, String) {
    let sql = format!("ALTER TABLE t {action}");
    match parse_statement(&sql, options) {
        Ok(s) => panic!("{sql} parsed: {s:?}"),
        Err(e) => (
            e.error.error_class(),
            e.error
                .message_parameters()
                .first()
                .map(|(_, value)| value.clone())
                .unwrap_or_default(),
        ),
    }
}

fn v35() -> ParserOptions {
    ParserOptions {
        spark_3_5_grammar: true,
        ..ParserOptions::default()
    }
}

/// The name of a transform or column, and how many arguments it has.
fn named(t: &PartitionTransform) -> (String, usize) {
    let DdlName::Parts(name) = &t.name else {
        panic!("{t:?}")
    };
    let parts: Vec<&str> = name.parts.iter().map(|p| p.value.as_str()).collect();
    (parts.join("."), t.args.len())
}

fn field(name: &str, args: usize) -> (String, usize) {
    (name.to_owned(), args)
}

#[test]
fn a_partition_field_is_added_dropped_and_replaced() {
    for (sql, transform, name) in [
        ("ADD PARTITION FIELD data", field("data", 0), None),
        ("ADD PARTITION FIELD p.x", field("p.x", 0), None),
        (
            "ADD PARTITION FIELD bucket(16, id)",
            field("bucket", 2),
            None,
        ),
        (
            "ADD PARTITION FIELD bucket('4', id)",
            field("bucket", 2),
            None,
        ),
        (
            "ADD PARTITION FIELD truncate(data, 4) AS shard",
            field("truncate", 2),
            Some("shard"),
        ),
        (
            "ADD PARTITION FIELD id AS `my shard`",
            field("id", 0),
            Some("my shard"),
        ),
    ] {
        let AlterTableAction::PartitionField(PartitionFieldChange::Add {
            field, name: given, ..
        }) = action(sql)
        else {
            panic!("{sql}")
        };
        assert_eq!(named(&field), transform, "{sql}");
        assert_eq!(given.as_ref().map(|n| n.value.as_str()), name, "{sql}");
    }
    let AlterTableAction::PartitionField(PartitionFieldChange::Drop { field: dropped, .. }) =
        action("DROP PARTITION FIELD days(ts)")
    else {
        panic!("a DROP")
    };
    assert_eq!(named(&dropped), field("days", 1));
    let AlterTableAction::PartitionField(PartitionFieldChange::Replace { from, to, name, .. }) =
        action("REPLACE PARTITION FIELD ts_day WITH hours(ts) AS h")
    else {
        panic!("a REPLACE")
    };
    assert_eq!(named(&from), field("ts_day", 0));
    assert_eq!(named(&to), field("hours", 1));
    assert_eq!(name.map(|n| n.value).as_deref(), Some("h"));
}

/// The write spec of `sql`.
fn write_spec(sql: &str) -> WriteSpec {
    match action(sql) {
        AlterTableAction::WriteOrder(spec) => spec,
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn the_clauses_of_write_come_in_any_order() {
    for (sql, distributed, unordered) in [
        ("WRITE UNORDERED", false, true),
        ("WRITE DISTRIBUTED BY PARTITION", true, false),
        ("WRITE DISTRIBUTED BY PARTITION UNORDERED", true, true),
        ("WRITE UNORDERED DISTRIBUTED BY PARTITION", true, true),
    ] {
        let spec = write_spec(sql);
        assert_eq!(spec.distributed_by_partition, distributed, "{sql}");
        assert_eq!(
            spec.ordering,
            unordered.then_some(WriteOrdering::Unordered),
            "{sql}"
        );
    }
    for (sql, distributed, local) in [
        ("WRITE ORDERED BY id", false, false),
        ("WRITE LOCALLY ORDERED BY (id)", false, true),
        ("WRITE ORDERED BY id DISTRIBUTED BY PARTITION", true, false),
        (
            "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id",
            true,
            true,
        ),
    ] {
        let spec = write_spec(sql);
        assert_eq!(spec.distributed_by_partition, distributed, "{sql}");
        let Some(WriteOrdering::Ordered { locally, fields }) = spec.ordering else {
            panic!("{sql}")
        };
        assert_eq!((locally, fields.len()), (local, 1), "{sql}");
    }
}

#[test]
fn a_write_order_keeps_what_is_written() {
    let spec =
        write_spec("WRITE ORDERED BY id, p.x ASC, bucket(4, id) DESC NULLS FIRST, data NULLS LAST");
    let Some(WriteOrdering::Ordered { fields, .. }) = spec.ordering else {
        panic!("an order")
    };
    let read: Vec<_> = fields
        .iter()
        .map(|f| (named(&f.transform), f.asc, f.nulls_first))
        .collect();
    assert_eq!(
        read,
        [
            (field("id", 0), None, None),
            (field("p.x", 0), Some(true), None),
            (field("bucket", 2), Some(false), Some(true)),
            (field("data", 0), None, Some(false)),
        ]
    );
}

#[test]
fn identifier_fields_are_column_paths() {
    for (sql, set, count) in [
        ("SET IDENTIFIER FIELDS id, p.x", true, 2),
        ("DROP IDENTIFIER FIELDS id", false, 1),
    ] {
        let AlterTableAction::IdentifierFields(fields) = action(sql) else {
            panic!("{sql}")
        };
        assert_eq!((fields.set, fields.columns.len()), (set, count), "{sql}");
    }
}

#[test]
fn replace_columns_takes_plain_columns() {
    let AlterTableAction::ReplaceColumns(columns) =
        action("REPLACE COLUMNS (id bigint, data string COMMENT 'c')")
    else {
        panic!("a REPLACE COLUMNS")
    };
    assert_eq!(columns.len(), 2);
    assert!(
        columns
            .iter()
            .all(|c| !matches!(c.name, ColumnName::Path(_)))
    );
    for (sql, message) in [
        (
            "REPLACE COLUMNS (id bigint NOT NULL)",
            "NOT NULL is not supported in Hive-style REPLACE COLUMNS.",
        ),
        (
            "REPLACE COLUMNS (id bigint FIRST)",
            "Column position is not supported in Hive-style REPLACE COLUMNS.",
        ),
        (
            "REPLACE COLUMNS (p.x int)",
            "Replacing with a nested column is not supported in Hive-style REPLACE COLUMNS.",
        ),
        // The nested name first, then the descriptors as written, then the next column.
        (
            "REPLACE COLUMNS (p.x int NOT NULL)",
            "Replacing with a nested column is not supported in Hive-style REPLACE COLUMNS.",
        ),
        (
            "REPLACE COLUMNS (id bigint FIRST NOT NULL)",
            "Column position is not supported in Hive-style REPLACE COLUMNS.",
        ),
        (
            "REPLACE COLUMNS (id bigint NOT NULL DEFAULT 1, p.x int)",
            "NOT NULL is not supported in Hive-style REPLACE COLUMNS.",
        ),
    ] {
        let whole = format!("ALTER TABLE t {sql}");
        let e = err(&whole);
        assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0034);
        assert!(e.error.to_string().contains(message), "{sql}: {}", e.error);
        assert_eq!(e.span.range(), 0..whole.len(), "{sql}");
    }
}

#[test]
fn replace_columns_reports_a_column_type_before_the_next_column() {
    let e = err("ALTER TABLE t REPLACE COLUMNS (a DECIMAL(50, 2), b INT NOT NULL)");
    assert_eq!(
        e.error.error_class(),
        ErrorClass::DecimalPrecisionExceedsMaxPrecision
    );
}

#[test]
fn replace_columns_refuses_a_default_and_a_second_comment() {
    let sql = "ALTER TABLE t REPLACE COLUMNS (id bigint DEFAULT 1 NOT NULL)";
    let e = err(sql);
    assert_eq!(
        e.error.error_class(),
        ErrorClass::UnsupportedDefaultValueWithoutSuggestion
    );
    assert_eq!(e.span.range(), 0..sql.len());

    let sql = "ALTER TABLE t REPLACE COLUMNS (id bigint COMMENT 'a' COMMENT 'b' FIRST)";
    let e = err(sql);
    assert_eq!(
        e.error.error_class(),
        ErrorClass::AlterTableColumnDescriptorDuplicate
    );
    let message = e.error.to_string();
    assert!(
        message.contains("ALTER TABLE REPLACE column id specifies descriptor \"COMMENT\""),
        "{message}"
    );
    assert_eq!(&sql[e.span.range()], "COMMENT 'b'");
}

#[test]
fn a_partition_takes_no_replace_columns() {
    let sql = "PARTITION (id = 1) REPLACE COLUMNS (id bigint)";
    assert_eq!(
        refused(sql, &ParserOptions::default()),
        (
            ErrorClass::InvalidStatementOrClause,
            "ALTER TABLE ... PARTITION ... REPLACE COLUMNS".to_owned()
        )
    );
    assert_eq!(
        refused(sql, &v35()),
        (
            ErrorClass::LegacyErrorTemp0035,
            "ALTER TABLE table PARTITION partition_spec REPLACE COLUMNS".to_owned()
        )
    );
}

#[test]
fn alter_column_takes_a_list_from_spark_4_0() {
    let sql = "ALTER COLUMN n TYPE bigint, data COMMENT 'c', p.x FIRST";
    let AlterTableAction::AlterColumns(changes) = action(sql) else {
        panic!("a list")
    };
    assert_eq!(changes.len(), 3);
    assert!(matches!(
        action("CHANGE COLUMN n FIRST, data AFTER n"),
        AlterTableAction::AlterColumns(changes) if changes.len() == 2
    ));
    assert!(!matches!(
        action("ALTER COLUMN n TYPE bigint"),
        AlterTableAction::AlterColumns(_)
    ));
    assert_eq!(
        refused(sql, &v35()),
        (ErrorClass::ParseSyntaxError, "','".to_owned())
    );
    assert_eq!(
        refused(
            "ALTER COLUMN n TYPE bigint, data",
            &ParserOptions::default()
        ),
        (
            ErrorClass::LegacyErrorTemp0035,
            "ALTER TABLE table ALTER COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a \
             FIRST/AFTER"
                .to_owned()
        )
    );
}

#[test]
fn what_does_not_parse_is_a_syntax_error() {
    for sql in [
        "WRITE",
        "WRITE ORDERED BY id ORDERED BY data",
        "WRITE UNORDERED ORDERED BY id",
        "WRITE DISTRIBUTED BY PARTITION DISTRIBUTED BY PARTITION",
        "WRITE LOCALLY",
        "ADD PARTITION FIELD",
        "ADD PARTITION FIELD bucket()",
        "ADD PARTITION FIELD id junk",
        "REPLACE PARTITION FIELD id",
        "SET IDENTIFIER FIELDS",
        "REPLACE COLUMNS id bigint",
        "REPLACE COLUMNS ()",
        "ALTER COLUMN n TYPE bigint, COLUMN data TYPE string",
    ] {
        assert_eq!(
            refused(sql, &ParserOptions::default()).0,
            ErrorClass::ParseSyntaxError,
            "{sql}"
        );
    }
}

#[test]
fn spark_3_5_reads_one_column_per_alter_column() {
    for sql in [
        "ALTER COLUMN a TYPE bigint, b COMMENT 'x'",
        "ALTER COLUMN a COMMENT 'x', b DROP NOT NULL",
        "ALTER COLUMN a FIRST, b AFTER c",
    ] {
        assert_eq!(
            refused(sql, &v35()).0,
            ErrorClass::ParseSyntaxError,
            "{sql}"
        );
    }
}
