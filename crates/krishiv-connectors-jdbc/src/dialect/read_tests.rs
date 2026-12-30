// SPDX-License-Identifier: Apache-2.0

use super::*;

const RULES: ReadRules = ReadRules {
    release: Release::V4_3,
    ntz: false,
    legacy: false,
    legacy_bits: false,
    legacy_offset: false,
    time_type: false,
    char_as_string: false,
    keep_fraction: false,
};

fn column(sql_type: i32, type_name: &str, precision: i32, scale: i32) -> Reported<'_> {
    Reported {
        sql_type,
        type_name,
        precision,
        scale,
        signed: true,
    }
}

fn unsigned(sql_type: i32, type_name: &str) -> Reported<'_> {
    Reported {
        signed: false,
        ..column(sql_type, type_name, 10, 0)
    }
}

#[track_caller]
fn reads(database: Database, reported: Reported<'_>, rules: ReadRules, expected: ColumnType) {
    assert_eq!(
        read_type(database, reported, rules),
        Some(ReadType::Column(expected)),
        "{reported:?}"
    );
}

#[test]
fn mysql_integers_without_a_sign_get_a_type_that_holds_them() {
    for (sql_type, name, with_sign, without) in [
        (
            sql_type::TINYINT,
            "TINYINT",
            ColumnType::Byte,
            ColumnType::Short,
        ),
        (
            sql_type::SMALLINT,
            "SMALLINT",
            ColumnType::Short,
            ColumnType::Int,
        ),
        (sql_type::INTEGER, "INT", ColumnType::Int, ColumnType::Long),
        (
            sql_type::BIGINT,
            "BIGINT",
            ColumnType::Long,
            ColumnType::Decimal(20, 0),
        ),
        (
            sql_type::REAL,
            "FLOAT",
            ColumnType::Float,
            ColumnType::Double,
        ),
    ] {
        reads(
            Database::MySql,
            column(sql_type, name, 10, 0),
            RULES,
            with_sign,
        );
        reads(Database::MySql, unsigned(sql_type, name), RULES, without);
    }
    let medium = unsigned(sql_type::INTEGER, "MEDIUMINT UNSIGNED");
    reads(Database::MySql, medium, RULES, ColumnType::Int);
}

#[test]
fn mysql_bits_are_a_boolean_only_when_there_is_one() {
    let legacy = ReadRules {
        legacy_bits: true,
        ..RULES
    };
    let one = column(sql_type::BIT, "BIT", 1, 0);
    reads(Database::MySql, one, RULES, ColumnType::Boolean);
    reads(Database::MySql, one, legacy, ColumnType::Boolean);
    for many in [
        column(sql_type::BIT, "BIT", 8, 0),
        column(sql_type::VARBINARY, "BIT", 8, 0),
    ] {
        reads(Database::MySql, many, RULES, ColumnType::Binary);
        reads(Database::MySql, many, legacy, ColumnType::Long);
    }
}

#[test]
fn mysql_texts_and_timestamps() {
    let ntz = ReadRules { ntz: true, ..RULES };
    let legacy = ReadRules {
        legacy: true,
        ..ntz
    };
    for (sql_type, name) in [(sql_type::VARCHAR, "TINYTEXT"), (sql_type::CHAR, "json")] {
        reads(
            Database::MySql,
            column(sql_type, name, 63, 0),
            RULES,
            ColumnType::String,
        );
    }
    let name = column(sql_type::VARCHAR, "VARCHAR", 20, 0);
    reads(Database::MySql, name, RULES, ColumnType::Varchar(20));
    let as_string = ReadRules {
        char_as_string: true,
        ..RULES
    };
    reads(Database::MySql, name, as_string, ColumnType::String);

    let datetime = column(sql_type::TIMESTAMP, "DATETIME", 26, 6);
    let timestamp = column(sql_type::TIMESTAMP, "TIMESTAMP", 26, 6);
    reads(Database::MySql, datetime, RULES, ColumnType::Timestamp);
    reads(Database::MySql, datetime, ntz, ColumnType::TimestampNtz);
    reads(Database::MySql, timestamp, ntz, ColumnType::Timestamp);
    reads(Database::MySql, timestamp, legacy, ColumnType::TimestampNtz);
}

#[test]
fn sql_server_types() {
    let legacy = ReadRules {
        legacy: true,
        ..RULES
    };
    let legacy_offset = ReadRules {
        legacy_offset: true,
        ..RULES
    };
    let offset = column(-155, "datetimeoffset", 34, 7);
    reads(Database::SqlServer, offset, RULES, ColumnType::Timestamp);
    reads(
        Database::SqlServer,
        offset,
        legacy_offset,
        ColumnType::String,
    );
    let tiny = unsigned(sql_type::TINYINT, "tinyint");
    reads(Database::SqlServer, tiny, RULES, ColumnType::Short);
    reads(Database::SqlServer, tiny, legacy, ColumnType::Int);
    let real = column(sql_type::REAL, "real", 7, 0);
    reads(Database::SqlServer, real, RULES, ColumnType::Float);
    reads(Database::SqlServer, real, legacy, ColumnType::Double);
    for spatial in [sql_type::GEOMETRY, sql_type::GEOGRAPHY] {
        reads(
            Database::SqlServer,
            column(spatial, "", 0, 0),
            RULES,
            ColumnType::Binary,
        );
    }
}

#[test]
fn oracle_types() {
    for (precision, scale, expected) in [
        (0, -127, ColumnType::Decimal(38, 10)),
        (0, 0, ColumnType::Decimal(38, 10)),
        (126, -127, ColumnType::Decimal(38, 10)),
        (19, 4, ColumnType::Decimal(19, 4)),
        (5, -2, ColumnType::Decimal(7, 0)),
    ] {
        let number = column(sql_type::NUMERIC, "NUMBER", precision, scale);
        reads(Database::Oracle, number, RULES, expected);
    }
    let ntz = ReadRules { ntz: true, ..RULES };
    // An Oracle `DATE` has a time of day, and its driver calls it a timestamp.
    let date = column(sql_type::TIMESTAMP, "DATE", 0, 0);
    reads(Database::Oracle, date, ntz, ColumnType::TimestampNtz);
    let zoned = column(sql_type::TIMESTAMP_TZ, "", 0, 6);
    reads(Database::Oracle, zoned, ntz, ColumnType::Timestamp);
    for (sql_type, expected) in [
        (sql_type::INTERVAL_YM, ReadType::YearMonthInterval),
        (sql_type::INTERVAL_DS, ReadType::DayTimeInterval),
        (sql_type::BINARY_FLOAT, ReadType::Column(ColumnType::Float)),
        (
            sql_type::BINARY_DOUBLE,
            ReadType::Column(ColumnType::Double),
        ),
    ] {
        let reported = column(sql_type, "", 0, 0);
        assert_eq!(read_type(Database::Oracle, reported, RULES), Some(expected));
        // The numbers mean nothing for another database.
        assert_eq!(read_type(Database::MySql, reported, RULES), None);
    }
}

#[test]
fn decimals_past_spark_s_precision_keep_their_whole_digits() {
    let keep = ReadRules {
        keep_fraction: true,
        ..RULES
    };
    let wide = column(sql_type::DECIMAL, "DECIMAL", 65, 30);
    reads(Database::MySql, wide, RULES, ColumnType::Decimal(38, 3));
    reads(Database::MySql, wide, keep, ColumnType::Decimal(38, 30));
    let none = column(sql_type::DECIMAL, "DECIMAL", 0, 0);
    reads(Database::MySql, none, RULES, ColumnType::Decimal(38, 18));
    let small = column(sql_type::DECIMAL, "DECIMAL", 2, 5);
    reads(Database::MySql, small, RULES, ColumnType::Decimal(5, 5));
}

#[test]
fn a_time_is_a_time_only_from_4_3() {
    let on = ReadRules {
        time_type: true,
        ..RULES
    };
    let before = ReadRules {
        release: Release::V4_2,
        ..on
    };
    let time = |scale| column(sql_type::TIME, "TIME", 15, scale);
    reads(Database::MySql, time(3), RULES, ColumnType::Timestamp);
    reads(Database::MySql, time(3), before, ColumnType::Timestamp);
    reads(Database::MySql, time(3), on, ColumnType::Time(3));
    reads(Database::SqlServer, time(7), on, ColumnType::Time(7));
    reads(Database::SqlServer, time(-1), on, ColumnType::Time(6));
    reads(Database::SqlServer, time(10), on, ColumnType::Time(6));
}

#[test]
fn a_type_spark_does_not_know_is_none() {
    assert_eq!(
        read_type(Database::MySql, column(1111, "OTHER", 0, 0), RULES),
        None
    );
    let null = column(sql_type::NULL, "NULL", 0, 0);
    assert_eq!(
        read_type(Database::MySql, null, RULES),
        Some(ReadType::Null)
    );
}
