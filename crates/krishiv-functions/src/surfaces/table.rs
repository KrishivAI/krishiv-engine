// SPDX-License-Identifier: Apache-2.0
//! The PySpark signature table: Python name, parameters as `pyspark.sql.functions` declares them, and
//! the registry function a call becomes. Taken from `python/pyspark/sql/functions/builtin.py` at Spark
//! 4.0.0, 4.1.0 and 4.2.0 (identical for these names); the registry name and argument order come from
//! `python/pyspark/sql/connect/functions/builtin.py`, which sends SQL function calls as the engine
//! receives them.

use super::{Exclusion, Row};

/// Registry names a surface does not generate, with the reason: no PySpark counterpart (every surface),
/// or written by hand in `functions.py` (Python only).
pub(super) const EXCLUSIONS: &[Exclusion] = &[
    Exclusion::all("&", "operator: `Column.bitwiseAND`"),
    Exclusion::all("|", "operator: `Column.bitwiseOR`"),
    Exclusion::all("^", "operator: `Column.bitwiseXOR`"),
    Exclusion::all("<<", "operator"),
    Exclusion::all(">>", "operator"),
    Exclusion::all(">>>", "operator"),
    Exclusion::all("if", "no PySpark function"),
    Exclusion::all(
        "approx_top_k",
        "no PySpark function (SQL only in Spark 4.2.0 and 4.3.0; read through SQL or `F.expr`)",
    ),
    Exclusion::all(
        "approx_top_k_accumulate",
        "no PySpark function (SQL only in Spark 4.2.0 and 4.3.0; read through SQL or `F.expr`)",
    ),
    Exclusion::all(
        "approx_top_k_combine",
        "no PySpark function (SQL only in Spark 4.2.0 and 4.3.0; read through SQL or `F.expr`)",
    ),
    Exclusion::all(
        "approx_top_k_estimate",
        "no PySpark function (SQL only in Spark 4.2.0 and 4.3.0; read through SQL or `F.expr`)",
    ),
    Exclusion::all(
        "from_avro",
        "PySpark has it in `pyspark.sql.avro.functions`, not `pyspark.sql.functions`",
    ),
    Exclusion::all(
        "to_avro",
        "PySpark has it in `pyspark.sql.avro.functions`, not `pyspark.sql.functions`",
    ),
    Exclusion::all(
        "from_protobuf",
        "PySpark has it in `pyspark.sql.protobuf.functions`, not `pyspark.sql.functions`",
    ),
    Exclusion::all(
        "to_protobuf",
        "PySpark has it in `pyspark.sql.protobuf.functions`, not `pyspark.sql.functions`",
    ),
    Exclusion::python("make_time", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::all(
        "measure",
        "metric views (Spark 4.2): read through SQL or `F.expr` for now",
    ),
    Exclusion::all(
        "time",
        "cast-named function (`time(x)` is `CAST(x AS TIME)`); no PySpark function",
    ),
    Exclusion::python("current_time", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python(
        "st_asbinary",
        "GEOMETRY and GEOGRAPHY have no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "st_geogfromwkb",
        "GEOMETRY and GEOGRAPHY have no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "st_geomfromwkb",
        "GEOMETRY and GEOGRAPHY have no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "st_setsrid",
        "GEOMETRY and GEOGRAPHY have no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "st_srid",
        "GEOMETRY and GEOGRAPHY have no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "time_from_micros",
        "TIME has no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "time_from_millis",
        "TIME has no Python mapping yet (P2-T181)",
    ),
    Exclusion::python(
        "time_from_seconds",
        "TIME has no Python mapping yet (P2-T181)",
    ),
    Exclusion::python("time_to_micros", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python("time_to_millis", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python(
        "time_to_seconds",
        "TIME has no Python mapping yet (P2-T181)",
    ),
    Exclusion::python("to_time", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python("try_to_time", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python("time_diff", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::python("time_trunc", "TIME has no Python mapping yet (P2-T181)"),
    Exclusion::all(
        "__subscript",
        "the lowering of `base[index]`; PySpark: `Column.getItem`",
    ),
    Exclusion::all(
        "__collation_array_set",
        "internal: array_distinct, union, intersect and except by collation keys",
    ),
    Exclusion::all(
        "__window_time",
        "internal: `window_time(w)`, which the analyzer renames the calls to",
    ),
    Exclusion::all(
        "__session_time",
        "internal: the time of `session_window(ts, gap)`, built by the analyzer",
    ),
    Exclusion::all(
        "__time_windows",
        "internal: the windows of a row, built by the analyzer for `window(ts, ...)`",
    ),
    Exclusion::all(
        "__collation_key",
        "internal: the comparison key of a collated value",
    ),
    Exclusion::all(
        "__collation_map_keys",
        "internal: a map's keys as collation keys, for lookups",
    ),
    Exclusion::all(
        "__collation_greatest",
        "internal: `greatest` over a collated string",
    ),
    Exclusion::all(
        "__collation_least",
        "internal: `least` over a collated string",
    ),
    Exclusion::all("__time_add_interval", "operator: `time + interval`"),
    Exclusion::all("__subtract_times", "operator: `time - time`"),
    Exclusion::all(
        "__try_to_timestamp_ntz",
        "the analyzer's `try_to_timestamp` under `TIMESTAMP_NTZ`",
    ),
    Exclusion::all(
        "__contains_lcase",
        "the analyzer's `contains` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__startswith_lcase",
        "the analyzer's `startswith` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__endswith_lcase",
        "the analyzer's `endswith` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__locate_lcase",
        "the analyzer's `locate` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__indeterminate_collation",
        "internal: raises `INDETERMINATE_COLLATION` where Spark does at run time",
    ),
    Exclusion::all(
        "__find_in_set_lcase",
        "the analyzer's `find_in_set` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__icu_case",
        "the analyzer's upper/lower over strings of an ICU collation",
    ),
    Exclusion::all(
        "__trim_collated",
        "the analyzer's trim family over `UTF8_LCASE` and `_RTRIM` strings",
    ),
    Exclusion::all(
        "__like_fold",
        "the analyzer's `like` and `ilike` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__like_fold_pattern",
        "the analyzer's `like ... escape` pattern over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__replace_lcase",
        "the analyzer's `replace` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__translate_lcase",
        "the analyzer's `translate` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__json_table_rows",
        "the lowering of `JSON_TABLE`: the row texts of a document",
    ),
    Exclusion::all(
        "__json_table_value",
        "the lowering of `JSON_TABLE`: a column's value in a row text",
    ),
    Exclusion::all(
        "__json_table_exists",
        "the lowering of `JSON_TABLE`: whether a column's path exists in a row text",
    ),
    Exclusion::all(
        "__split_part_lcase",
        "the analyzer's `split_part` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "__substring_index_lcase",
        "the analyzer's `substring_index` over `UTF8_LCASE` strings",
    ),
    Exclusion::all(
        "variant_explode",
        "generator: a `Generate` node, not a DataFrame function yet",
    ),
    Exclusion::all(
        "variant_explode_outer",
        "generator: a `Generate` node, not a DataFrame function yet",
    ),
    Exclusion::all("mod", "no PySpark function"),
    Exclusion::all("any", "no PySpark function"),
    Exclusion::all("len", "no PySpark function; use `length`"),
    Exclusion::all("luhn_check", "no PySpark function"),
    Exclusion::all(
        "percentile_cont",
        "ordered-set aggregate: SQL-only, needs WITHIN GROUP (ORDER BY ...)",
    ),
    Exclusion::all(
        "percentile_disc",
        "ordered-set aggregate: SQL-only, needs WITHIN GROUP (ORDER BY ...)",
    ),
    // The cast-named functions (`float(x)`, `int(x)`, ...): the analyzer
    // rewrites every call to a `CAST`, so there is no call to send.
    Exclusion::all(
        "boolean",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "tinyint",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "smallint",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "int",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "bigint",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "float",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "double",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "decimal",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "string",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "binary",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "date",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all(
        "timestamp",
        "cast-named function; the analyzer rewrites the call to a cast",
    ),
    Exclusion::all("space", "no PySpark function"),
    Exclusion::all(
        "mean",
        "an alias of `avg`; the exported `mean` is a row that sends `avg`",
    ),
    Exclusion::all(
        "pow",
        "an alias of `power`; the exported `pow` is a row that sends `power`",
    ),
    Exclusion::python("explode", "generator: written by hand in `functions.py`"),
    Exclusion::python(
        "explode_outer",
        "generator: written by hand in `functions.py`",
    ),
    Exclusion::python("posexplode", "generator: written by hand in `functions.py`"),
    Exclusion::python(
        "posexplode_outer",
        "generator: written by hand in `functions.py`",
    ),
    Exclusion::python("inline", "generator: written by hand in `functions.py`"),
    Exclusion::python(
        "inline_outer",
        "generator: written by hand in `functions.py`",
    ),
    Exclusion::python_rust(
        "stack",
        "generator: Python's is written by hand in `functions.py`; a DataFrame `select` does not plan `stack` yet (SQL lowers it to `inline`), so the Rust builder is IE-1 slice 2b",
    ),
    Exclusion::python_rust(
        "transform",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "filter",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "exists",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "forall",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "aggregate",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "reduce",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "zip_with",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "map_filter",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "map_zip_with",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "transform_keys",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "transform_values",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python_rust(
        "array_sort",
        "takes a lambda: written by hand, Python's in `functions.py`, Rust's in `krishiv-session/src/functions/lambda.rs` (closures; a one- and a two-variable form are two functions)",
    ),
    Exclusion::python(
        "make_ym_interval",
        "an omitted field is `lit(0)`, wherever it falls, so `None` can't just drop it",
    ),
    Exclusion::python(
        "make_dt_interval",
        "an omitted field is `lit(0)`, wherever it falls, so `None` can't just drop it",
    ),
    Exclusion::python(
        "make_interval",
        "an omitted field is `lit(0)`, wherever it falls, so `None` can't just drop it",
    ),
    Exclusion::python(
        "try_make_interval",
        "an omitted field is `lit(0)`, wherever it falls, so `None` can't just drop it",
    ),
    Exclusion::python("count", "`count(\"*\")` is `count(*)`"),
    Exclusion::python_rust(
        "log",
        "`log(col)` is `ln(col)`; `log(base, col)` is `log`; Rust: `ln` and `call_function(\"log\", ..)` until slice 2b",
    ),
    Exclusion::python(
        "convert_timezone",
        "the first parameter is `Optional[Column]` without a default, so `None` omits it",
    ),
    Exclusion::python_rust(
        "unix_timestamp",
        "`unix_timestamp()` takes no arguments: the default format must not become the timestamp (Rust: slice 2b)",
    ),
];

/// Catalog-only names the analyzer handles itself (`like`/`ilike`/`rlike` become the operators,
/// `grouping`/`grouping_id` are rewritten over grouping sets), so their wrappers send the call.
pub(super) const ANALYZER_HANDLED: &[&str] = &["like", "ilike", "rlike", "grouping", "grouping_id"];

const C: &str = "col: ColumnOrName";
const S: &str = "str: ColumnOrName";

/// Every PySpark function that has a registry counterpart.
pub(super) fn rows() -> Vec<Row> {
    let mut rows = super::table_catalog::rows();
    for name in [
        "cume_dist",
        "curdate",
        "current_catalog",
        "current_database",
        "current_path",
        "current_date",
        "current_schema",
        "current_timestamp",
        "current_timezone",
        "current_user",
        "dense_rank",
        "e",
        "input_file_block_length",
        "input_file_block_start",
        "input_file_name",
        "localtimestamp",
        "monotonically_increasing_id",
        "now",
        "percent_rank",
        "pi",
        "rank",
        "row_number",
        "session_user",
        "spark_partition_id",
        "user",
        "version",
    ] {
        rows.push(Row::new(name, ""));
    }
    for name in [
        "abs",
        "acos",
        "acosh",
        "ascii",
        "asin",
        "asinh",
        "atan",
        "atanh",
        "avg",
        "base64",
        "bin",
        "bit_and",
        "bit_count",
        "bit_or",
        "bit_xor",
        "bool_and",
        "bool_or",
        "count_if",
        "bit_length",
        "cbrt",
        "char",
        "collect_list",
        "collect_set",
        "cos",
        "cosh",
        "cot",
        "crc32",
        "csc",
        "day",
        "dayname",
        "dayofmonth",
        "dayofweek",
        "dayofyear",
        "degrees",
        "exp",
        "expm1",
        "factorial",
        "hex",
        "hour",
        "initcap",
        "isnan",
        "isnotnull",
        "isnull",
        "json_array_length",
        "json_object_keys",
        "kurtosis",
        "length",
        "ln",
        "log10",
        "log1p",
        "log2",
        "lower",
        "map_entries",
        "map_from_entries",
        "map_keys",
        "map_values",
        "max",
        "md5",
        "min",
        "minute",
        "month",
        "monthname",
        "negative",
        "nullifzero",
        "octet_length",
        "positive",
        "quarter",
        "quote",
        "radians",
        "reverse",
        "rint",
        "sec",
        "second",
        "sha",
        "sha1",
        "sign",
        "signum",
        "sin",
        "sinh",
        "skewness",
        "soundex",
        "sqrt",
        "std",
        "stddev",
        "stddev_pop",
        "stddev_samp",
        "sum",
        "tan",
        "tanh",
        "to_base32",
        "unbase64",
        "unhex",
        "unix_date",
        "upper",
        "var_pop",
        "var_samp",
        "variance",
        "weekday",
        "weekofyear",
        "year",
        "zeroifnull",
    ] {
        rows.push(Row::new(name, C));
    }
    for name in ["char_length", "character_length", "lcase", "ucase"] {
        rows.push(Row::new(name, S));
    }
    for name in [
        "is_valid_utf8",
        "make_valid_utf8",
        "try_url_decode",
        "try_validate_utf8",
        "url_decode",
        "url_encode",
        "validate_utf8",
    ] {
        rows.push(Row::new(name, S));
    }
    for name in ["try_avg", "try_sum"] {
        rows.push(Row::new(name, C));
    }
    for name in [
        "regr_avgx",
        "regr_avgy",
        "regr_count",
        "regr_intercept",
        "regr_r2",
        "regr_slope",
        "regr_sxx",
        "regr_sxy",
        "regr_syy",
    ] {
        rows.push(Row::new(name, "y: ColumnOrName, x: ColumnOrName"));
    }
    rows.push(Row::new(
        "listagg",
        "col: ColumnOrName, delimiter: Column | str = None",
    ));
    rows.push(Row::new(
        "mode",
        "col: ColumnOrName, deterministic: bool = False",
    ));
    for name in ["bit_get", "getbit"] {
        rows.push(Row::new(name, "col: ColumnOrName, pos: ColumnOrName"));
    }
    for name in [
        "corr",
        "covar_pop",
        "covar_samp",
        "equal_null",
        "ifnull",
        "nanvl",
        "nullif",
        "nvl",
    ] {
        rows.push(Row::new(name, "col1: ColumnOrName, col2: ColumnOrName"));
    }
    for name in ["to_char", "to_number", "to_varchar", "try_to_number"] {
        rows.push(Row::new(name, "col: ColumnOrName, format: ColumnOrName"));
    }
    for name in [
        "try_add",
        "try_divide",
        "try_mod",
        "try_multiply",
        "try_subtract",
    ] {
        rows.push(Row::new(name, "left: ColumnOrName, right: ColumnOrName"));
    }
    for name in ["regexp", "regexp_count", "regexp_like", "regexp_substr"] {
        rows.push(Row::new(name, "str: ColumnOrName, regexp: ColumnOrName"));
    }
    for name in ["date_diff", "datediff"] {
        rows.push(Row::new(name, "end: ColumnOrName, start: ColumnOrName"));
    }
    for name in ["date_part", "datepart", "extract"] {
        rows.push(Row::new(name, "field: Column, source: ColumnOrName"));
    }
    for name in ["date_add", "date_sub", "dateadd"] {
        rows.push(Row::new(
            name,
            "start: ColumnOrName, days: ColumnOrName | int",
        ));
    }
    for name in ["atan2", "hypot"] {
        rows.push(Row::new(
            name,
            "col1: ColumnOrName | float, col2: ColumnOrName | float",
        ));
    }
    rows.push(Row::new(
        "width_bucket",
        "v: ColumnOrName, min: ColumnOrName, max: ColumnOrName, numBucket: ColumnOrName | int",
    ));
    for name in ["bround", "ceil", "ceiling", "floor", "round"] {
        rows.push(Row::new(
            name,
            "col: ColumnOrName, scale: Column | int = None",
        ));
    }
    for name in ["first", "last"] {
        rows.push(Row::new(
            name,
            "col: ColumnOrName, ignorenulls: bool = False",
        ));
    }
    for name in ["lag", "lead"] {
        rows.push(
            Row::new(
                name,
                "col: ColumnOrName, offset: int = 1, default: Any = None",
            )
            .always("default"),
        );
    }
    for name in ["first_value", "last_value"] {
        rows.push(Row::new(
            name,
            "col: ColumnOrName, ignoreNulls: bool | Column = None",
        ));
    }
    for name in [
        "array",
        "coalesce",
        "hash",
        "map_concat",
        "named_struct",
        "struct",
        "xxhash64",
    ] {
        rows.push(Row::new(name, "*cols: ColumnOrName"));
    }
    for name in ["lpad", "rpad"] {
        rows.push(Row::new(
            name,
            "col: ColumnOrName, len: Column | int, pad: Column | str",
        ));
    }
    for name in ["shiftleft", "shiftright", "shiftrightunsigned"] {
        rows.push(Row::new(name, "col: ColumnOrName, numBits: int"));
    }
    rows.extend([
        Row::new(
            "aes_encrypt",
            "input: ColumnOrName, key: ColumnOrName, mode: ColumnOrName = None, padding: ColumnOrName = None, iv: ColumnOrName = None, aad: ColumnOrName = None",
        )
        .filled(&[("mode", "GCM"), ("padding", "DEFAULT"), ("iv", "")]),
        Row::new(
            "aes_decrypt",
            "input: ColumnOrName, key: ColumnOrName, mode: ColumnOrName = None, padding: ColumnOrName = None, aad: ColumnOrName = None",
        )
        .filled(&[("mode", "GCM"), ("padding", "DEFAULT")]),
        Row::new(
            "try_aes_decrypt",
            "input: ColumnOrName, key: ColumnOrName, mode: ColumnOrName = None, padding: ColumnOrName = None, aad: ColumnOrName = None",
        )
        .filled(&[("mode", "GCM"), ("padding", "DEFAULT")]),
    ]);
    rows.extend([
        Row::new(
            "assert_true",
            "col: ColumnOrName, errMsg: Column | str = None",
        ),
        Row::new("median", C),
        Row::new(
            "percentile",
            "col: ColumnOrName, percentage: Column | float, frequency: Column | int = 1",
        ),
        Row::new(
            "percentile_approx",
            "col: ColumnOrName, percentage: Column | float, accuracy: Column | int = 10000",
        ),
        Row::new(
            "approx_percentile",
            "col: ColumnOrName, percentage: Column | float, accuracy: Column | int = 10000",
        ),
        Row::new(
            "approx_count_distinct",
            "col: ColumnOrName, rsd: Column | float = None",
        ),
        Row::new("raise_error", "errMsg: Column | str"),
        Row::new("create_map", "*cols: ColumnOrName").to("map"),
        Row::new("map_contains_key", "col: ColumnOrName, value: Any"),
        Row::new("map_from_arrays", "col1: ColumnOrName, col2: ColumnOrName"),
        Row::new(
            "str_to_map",
            "text: ColumnOrName, pairDelim: ColumnOrName = None, keyValueDelim: ColumnOrName = None",
        ),
        Row::new("bitwise_not", C).to("~"),
        Row::new("mean", C).to("avg"),
        Row::new("btrim", "str: ColumnOrName, trim: ColumnOrName = None"),
        Row::new(
            "parse_url",
            "url: ColumnOrName, partToExtract: ColumnOrName, key: ColumnOrName = None",
        ),
        Row::new(
            "try_parse_url",
            "url: ColumnOrName, partToExtract: ColumnOrName, key: ColumnOrName = None",
        ),
        Row::new("contains", "left: ColumnOrName, right: ColumnOrName"),
        Row::new("conv", "col: ColumnOrName, fromBase: int, toBase: int"),
        Row::new("endswith", "str: ColumnOrName, suffix: ColumnOrName"),
        Row::new("format_number", "col: ColumnOrName, d: int"),
        Row::new(
            "from_json",
            "col: ColumnOrName, schema: Column | str, options: dict[str, str] = None",
        ),
        Row::new("get_json_object", "col: ColumnOrName, path: str"),
        Row::new("parse_json", "col: ColumnOrName"),
        Row::new("try_parse_json", "col: ColumnOrName"),
        Row::new("is_variant_null", "v: ColumnOrName"),
        Row::new("schema_of_variant", "v: ColumnOrName"),
        Row::new("to_variant_object", "col: ColumnOrName"),
        Row::new("collect_union", "col: ColumnOrName"),
        Row::new("variant_delete", "v: ColumnOrName, *paths: str"),
        Row::new(
            "variant_insert",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName",
        ),
        Row::new(
            "try_variant_insert",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName",
        ),
        Row::new(
            "variant_array_append",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName",
        ),
        Row::new(
            "try_variant_array_append",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName",
        ),
        Row::new(
            "variant_set",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName, create_if_missing: bool = True",
        ),
        Row::new(
            "try_variant_set",
            "v: ColumnOrName, path: Column | str, value: ColumnOrName, create_if_missing: bool = True",
        ),
        Row::new(
            "variant_strip_nulls",
            "v: ColumnOrName, include_arrays: bool = True",
        ),
        Row::new(
            "variant_get",
            "v: ColumnOrName, path: Column | str, targetType: str",
        ),
        Row::new(
            "try_variant_get",
            "v: ColumnOrName, path: Column | str, targetType: str",
        ),
        Row::new("greatest", "*cols: ColumnOrName").at_least(2),
        Row::new("least", "*cols: ColumnOrName").at_least(2),
        Row::new(
            "mask",
            "col: ColumnOrName, upperChar: ColumnOrName = None, lowerChar: ColumnOrName = None, digitChar: ColumnOrName = None, otherChar: ColumnOrName = None",
        )
        // PySpark sends `lit("X")`, `lit("x")`, `lit("n")` for an omitted one (Spark's own defaults).
        .filled(&[("upperChar", "X"), ("lowerChar", "x"), ("digitChar", "n")]),
        Row::new(
            "hmac",
            "key: ColumnOrName, message: ColumnOrName, algorithm: ColumnOrName = None",
        ),
        Row::new("ntile", "n: int"),
        Row::new(
            "counter_diff",
            "value: ColumnOrName, startTime: ColumnOrName = None",
        ),
        Row::new("rand", "seed: int = None"),
        Row::new("random", "seed: int = None"),
        Row::new("randn", "seed: int = None"),
        Row::new(
            "randstr",
            "length: int | Column, seed: int | Column = None",
        ),
        Row::new("typeof", "col: ColumnOrName"),
        Row::new("collation", "col: ColumnOrName"),
        Row::new(
            "uniform",
            "min: ColumnOrName | float, max: ColumnOrName | float, seed: int | Column = None",
        ),
        Row::new("uuid", "seed: int | Column = None"),
        Row::new(
            "nth_value",
            "col: ColumnOrName, offset: int, ignoreNulls: bool = False",
        ),
        Row::new(
            "nvl2",
            "col1: ColumnOrName, col2: ColumnOrName, col3: ColumnOrName",
        ),
        Row::new(
            "pmod",
            "dividend: ColumnOrName | float, divisor: ColumnOrName | float",
        ),
        Row::new(
            "pow",
            "col1: ColumnOrName | float, col2: ColumnOrName | float",
        )
        .to("power"),
        Row::new(
            "regexp_extract",
            "str: ColumnOrName, pattern: str, idx: int",
        ),
        Row::new(
            "regexp_extract_all",
            "str: ColumnOrName, regexp: ColumnOrName, idx: int | Column = None",
        ),
        Row::new("array_size", "col: ColumnOrName"),
        Row::new("array_append", "col: ColumnOrName, value: Any"),
        Row::new("array_prepend", "col: ColumnOrName, value: Any"),
        Row::new("array_insert", "arr: ColumnOrName, pos: ColumnOrName | int, value: Any"),
        Row::new("array_compact", "col: ColumnOrName"),
        Row::new("shuffle", "col: ColumnOrName, seed: int | Column = None"),
        Row::new("array_contains", "col: ColumnOrName, value: Any"),
        Row::new("array_distinct", "col: ColumnOrName"),
        Row::new("array_union", "col1: ColumnOrName, col2: ColumnOrName"),
        Row::new("array_except", "col1: ColumnOrName, col2: ColumnOrName"),
        Row::new("array_intersect", "col1: ColumnOrName, col2: ColumnOrName"),
        Row::new("arrays_overlap", "a1: ColumnOrName, a2: ColumnOrName"),
        Row::new("array_max", "col: ColumnOrName"),
        Row::new("array_min", "col: ColumnOrName"),
        Row::new("array_join", "col: ColumnOrName, delimiter: str, null_replacement: str = None"),
        Row::new("array_position", "col: ColumnOrName, value: Any"),
        Row::new("array_remove", "col: ColumnOrName, element: Any"),
        Row::new("array_repeat", "col: ColumnOrName, count: ColumnOrName | int"),
        Row::new("cardinality", "col: ColumnOrName"),
        Row::new("flatten", "col: ColumnOrName"),
        Row::new("from_base32", "col: ColumnOrName"),
        Row::new("sequence", "start: ColumnOrName, stop: ColumnOrName, step: ColumnOrName = None"),
        Row::new("slice", "x: ColumnOrName, start: ColumnOrName | int, length: ColumnOrName | int"),
        Row::new("sort_array", "col: ColumnOrName, asc: bool = True"),
        Row::new("arrays_zip", "*cols: ColumnOrName"),
        Row::new("get", "col: ColumnOrName, index: ColumnOrName | int"),
        Row::new("element_at", "col: ColumnOrName, extraction: Any"),
        Row::new("try_element_at", "col: ColumnOrName, extraction: ColumnOrName"),
        Row::new("size", "col: ColumnOrName"),
        Row::new(
            "split",
            "str: ColumnOrName, pattern: str | Column, limit: int | Column = -1",
        ),
        // Krishiv's own, not in PySpark. An empty model is the session's default, an empty format is plain text.
        Row::new(
            "chunk_text",
            "text: ColumnOrName, max_chars: int | Column, overlap: int | Column = 0, separators: Column = None",
        ),
    ]);
    rows.extend([
        Row::new(
            "ai_complete",
            "input: ColumnOrName, model: str | Column = None, response_format: str | Column = None, options: Column = None",
        )
        .filled(&[("model", ""), ("response_format", "")]),
        Row::new(
            "try_ai_complete",
            "input: ColumnOrName, model: str | Column = None, response_format: str | Column = None, options: Column = None",
        )
        .filled(&[("model", ""), ("response_format", "")]),
        Row::new("ai_classify", "input: ColumnOrName, labels: Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("ai_extract", "input: ColumnOrName, fields: str | Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("ai_summarize", "input: ColumnOrName, max_words: int | Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("max_words", ""), ("model", "")]),
        Row::new("ai_translate", "input: ColumnOrName, to_lang: str | Column, from_lang: str | Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("from_lang", ""), ("model", "")]),
        Row::new("ai_sentiment", "input: ColumnOrName, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("ai_redact", "input: ColumnOrName, categories: Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("categories", ""), ("model", "")]),
        Row::new("ai_filter", "predicate_prompt: str | Column, input: ColumnOrName"),
        Row::new("ai_agg", "input: ColumnOrName, instruction: str | Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("ai_summarize_agg", "input: ColumnOrName, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_agg", "input: ColumnOrName, instruction: str | Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_summarize_agg", "input: ColumnOrName, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_classify", "input: ColumnOrName, labels: Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_extract", "input: ColumnOrName, fields: str | Column, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_summarize", "input: ColumnOrName, max_words: int | Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("max_words", ""), ("model", "")]),
        Row::new("try_ai_translate", "input: ColumnOrName, to_lang: str | Column, from_lang: str | Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("from_lang", ""), ("model", "")]),
        Row::new("try_ai_sentiment", "input: ColumnOrName, model: str | Column = None, options: Column = None")
        .filled(&[("model", "")]),
        Row::new("try_ai_redact", "input: ColumnOrName, categories: Column = None, model: str | Column = None, options: Column = None")
        .filled(&[("categories", ""), ("model", "")]),
        Row::new("try_ai_filter", "predicate_prompt: str | Column, input: ColumnOrName"),
        Row::new("ai_similarity", "a: ColumnOrName, b: ColumnOrName, model: str | Column = None"),
        Row::new("ai_embed", "input: ColumnOrName, model: str | Column = None"),
        Row::new(
            "ai_count_tokens",
            "input: ColumnOrName, model: str | Column = None",
        ),
    ]);
    rows.extend([
        Row::new(
            "regexp_instr",
            "str: ColumnOrName, regexp: ColumnOrName, idx: int | Column = None",
        ),
        Row::new(
            "regexp_replace",
            "string: ColumnOrName, pattern: str | Column, replacement: str | Column",
        ),
        Row::new(
            "replace",
            "src: ColumnOrName, search: ColumnOrName, replace: ColumnOrName = None",
        ),
        Row::new("sha2", "col: ColumnOrName, numBits: int")
            .one_of("numBits", &[0, 224, 256, 384, 512]),
        Row::new("startswith", "str: ColumnOrName, prefix: ColumnOrName"),
    ]);
    rows.extend([
        Row::new(
            "schema_of_json",
            "json: Column | str, options: dict[str, str] = None",
        ),
        Row::new(
            "concat_ws",
            "sep: str, *cols: ColumnOrName",
        ),
        Row::new("json_tuple", "col: ColumnOrName, *fields: str"),
        Row::new("decode", "col: ColumnOrName, charset: str"),
        Row::new("elt", "*inputs: ColumnOrName"),
        Row::new("format_string", "format: str, *cols: ColumnOrName"),
        Row::new("printf", "format: ColumnOrName, *cols: ColumnOrName"),
        Row::new("encode", "col: ColumnOrName, charset: str"),
        Row::new("find_in_set", "str: ColumnOrName, str_array: ColumnOrName"),
        Row::new(
            "instr",
            "str: ColumnOrName, substr: str | Column, start: int | Column = None, occurrence: int | Column = None",
        )
        // PySpark 4.3 sends `lit(1)` for `start` when only `occurrence` is given.
        .filled(&[("start", "1")]),
        Row::new("left", "str: ColumnOrName, len: ColumnOrName"),
        Row::new(
            "jaro_winkler_similarity",
            "left: ColumnOrName, right: ColumnOrName",
        ),
        Row::new(
            "levenshtein",
            "left: ColumnOrName, right: ColumnOrName, threshold: int | Column = None",
        ),
        Row::new("locate", "substr: str, str: ColumnOrName, pos: int = 1"),
        Row::new(
            "overlay",
            "src: ColumnOrName, replace: ColumnOrName, pos: ColumnOrName | int, len: ColumnOrName | int = -1",
        ),
        Row::new(
            "position",
            "substr: ColumnOrName, str: ColumnOrName, start: ColumnOrName = None",
        ),
        Row::new("repeat", "col: ColumnOrName, n: ColumnOrName | int"),
        Row::new("right", "str: ColumnOrName, len: ColumnOrName"),
        Row::new(
            "split_part",
            "src: ColumnOrName, delimiter: ColumnOrName, partNum: ColumnOrName",
        ),
        Row::new(
            "substring_index",
            "str: ColumnOrName, delim: str, count: int",
        ),
        Row::new(
            "to_binary",
            "col: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "translate",
            "srcCol: ColumnOrName, matching: str, replace: str",
        ),
        Row::new(
            "try_to_binary",
            "col: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "substr",
            "str: ColumnOrName, pos: ColumnOrName, len: ColumnOrName = None",
        ),
        Row::new(
            "substring",
            "str: ColumnOrName, pos: ColumnOrName | int, len: ColumnOrName | int",
        ),
        Row::new("last_day", "date: ColumnOrName"),
        Row::new(
            "add_months",
            "start: ColumnOrName, months: ColumnOrName | int",
        ),
        Row::new(
            "make_date",
            "year: ColumnOrName, month: ColumnOrName, day: ColumnOrName",
        ),
        Row::new("timestamp_seconds", "col: ColumnOrName"),
        Row::new("timestamp_millis", "col: ColumnOrName"),
        Row::new("timestamp_micros", "col: ColumnOrName"),
        Row::new("timestamp_nanos", "col: ColumnOrName"),
        Row::new("unix_seconds", "col: ColumnOrName"),
        Row::new("unix_millis", "col: ColumnOrName"),
        Row::new("unix_micros", "col: ColumnOrName"),
        Row::new("unix_nanos", "col: ColumnOrName"),
        Row::new("vector_cosine_similarity", "left: ColumnOrName, right: ColumnOrName"),
        Row::new("vector_inner_product", "left: ColumnOrName, right: ColumnOrName"),
        Row::new("vector_l2_distance", "left: ColumnOrName, right: ColumnOrName"),
        Row::new("vector_norm", "vector: ColumnOrName, degree: ColumnOrName = None"),
        Row::new(
            "vector_normalize",
            "vector: ColumnOrName, degree: ColumnOrName = None",
        ),
        Row::new("vector_avg", "col: ColumnOrName"),
        Row::new("vector_sum", "col: ColumnOrName"),
        Row::new("date_from_unix_date", "days: ColumnOrName"),
        Row::new(
            "months_between",
            "date1: ColumnOrName, date2: ColumnOrName, roundOff: bool = True",
        ),
        Row::new("next_day", "date: ColumnOrName, dayOfWeek: str"),
        Row::new("trunc", "date: ColumnOrName, format: str"),
        Row::new("date_trunc", "format: str, timestamp: ColumnOrName"),
        Row::new(
            "time_bucket",
            "bucket_size: Column, ts: ColumnOrName, origin: Column = None",
        ),
        Row::new(
            "from_utc_timestamp",
            "timestamp: ColumnOrName, tz: Column | str",
        ),
        Row::new("to_json", "col: ColumnOrName, options: dict[str, str] = None"),
        Row::new(
            "to_utc_timestamp",
            "timestamp: ColumnOrName, tz: Column | str",
        ),
        Row::new("date_format", "date: ColumnOrName, format: str"),
        Row::new("to_date", "col: ColumnOrName, format: str = None"),
        Row::new("try_to_date", "col: ColumnOrName, format: str = None"),
        Row::new("to_timestamp", "col: ColumnOrName, format: str = None"),
        Row::new(
            "make_timestamp",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName, timezone: ColumnOrName = None",
        ),
        Row::new(
            "make_timestamp_ltz",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName, timezone: ColumnOrName = None",
        ),
        Row::new(
            "try_make_timestamp",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName, timezone: ColumnOrName = None",
        ),
        Row::new(
            "try_make_timestamp_ltz",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName, timezone: ColumnOrName = None",
        ),
        Row::new(
            "make_timestamp_ntz",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName",
        ),
        Row::new(
            "try_make_timestamp_ntz",
            "years: ColumnOrName, months: ColumnOrName, days: ColumnOrName, hours: ColumnOrName, mins: ColumnOrName, secs: ColumnOrName",
        ),
        Row::new(
            "try_to_timestamp",
            "col: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "to_timestamp_ltz",
            "timestamp: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "to_timestamp_ntz",
            "timestamp: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "to_unix_timestamp",
            "timestamp: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "from_unixtime",
            "timestamp: ColumnOrName, format: str = \"yyyy-MM-dd HH:mm:ss\"",
        ),
    ]);
    // Spark's `trim(chars, str)`: PySpark's `(col, trim)` reaches the engine reversed.
    for name in ["ltrim", "rtrim", "trim"] {
        rows.push(Row::new(name, "col: ColumnOrName, trim: ColumnOrName = None").reversed());
    }
    rows.extend([
        Row::new("bitwiseNOT", C)
            .to("~")
            .deprecated("Deprecated in 3.2, use bitwise_not instead."),
        Row::new("shiftLeft", "col: ColumnOrName, numBits: int")
            .to("shiftleft")
            .deprecated("Deprecated in 3.2, use shiftleft instead."),
        Row::new("shiftRight", "col: ColumnOrName, numBits: int")
            .to("shiftright")
            .deprecated("Deprecated in 3.2, use shiftright instead."),
        Row::new("shiftRightUnsigned", "col: ColumnOrName, numBits: int")
            .to("shiftrightunsigned")
            .deprecated("Deprecated in 3.2, use shiftrightunsigned instead."),
        Row::new("toDegrees", C)
            .to("degrees")
            .deprecated("Deprecated in 2.1, use degrees instead."),
        Row::new("toRadians", C)
            .to("radians")
            .deprecated("Deprecated in 2.1, use radians instead."),
    ]);
    // Functions Python excludes (no TIME or GEOMETRY mapping, generators written by hand, `None` fields that
    // are `lit(0)`): rows for the other surfaces, PySpark 4.2's signatures.
    for name in [
        "time_from_micros",
        "time_from_millis",
        "time_from_seconds",
        "time_to_micros",
        "time_to_millis",
        "time_to_seconds",
        "explode",
        "explode_outer",
        "posexplode",
        "posexplode_outer",
        "inline",
        "inline_outer",
    ] {
        rows.push(Row::new(name, C));
    }
    rows.extend([
        Row::new("st_srid", "geo: ColumnOrName"),
        Row::new("st_geogfromwkb", "wkb: ColumnOrName"),
        Row::new("count", C),
        Row::new(
            "make_time",
            "hour: ColumnOrName, minute: ColumnOrName, second: ColumnOrName",
        ),
        Row::new("to_time", "str: ColumnOrName, format: ColumnOrName = None"),
        Row::new(
            "try_to_time",
            "str: ColumnOrName, format: ColumnOrName = None",
        ),
        Row::new(
            "time_diff",
            "unit: ColumnOrName, start: ColumnOrName, end: ColumnOrName",
        ),
        Row::new("time_trunc", "unit: ColumnOrName, time: ColumnOrName"),
        Row::new("current_time", "precision: int = None"),
        Row::new(
            "st_asbinary",
            "geo: ColumnOrName, endianness: ColumnOrName = None",
        ),
        Row::new("st_setsrid", "geo: ColumnOrName, srid: ColumnOrName | int"),
        Row::new(
            "st_geomfromwkb",
            "wkb: ColumnOrName, srid: ColumnOrName | int = None",
        ),
        Row::new(
            "convert_timezone",
            "sourceTz: Column = None, targetTz: Column, sourceTs: ColumnOrName",
        ),
        Row::new(
            "make_ym_interval",
            "years: ColumnOrName = None, months: ColumnOrName = None",
        )
        .zero_filled(),
        Row::new(
            "make_dt_interval",
            "days: ColumnOrName = None, hours: ColumnOrName = None, mins: ColumnOrName = None, \
             secs: ColumnOrName = None",
        )
        .zero_filled(),
    ]);
    for name in ["make_interval", "try_make_interval"] {
        rows.push(
            Row::new(
                name,
                "years: ColumnOrName = None, months: ColumnOrName = None, weeks: ColumnOrName = None, \
                 days: ColumnOrName = None, hours: ColumnOrName = None, mins: ColumnOrName = None, \
                 secs: ColumnOrName = None",
            )
            .zero_filled(),
        );
    }
    rows
}

/// PySpark names that are Rust keywords, and the builder's name (design D3: a trailing `_`, never a
/// raw identifier). The generator refuses a keyword that is not listed here.
pub(super) const RUST_RENAMES: &[(&str, &str)] = &[("struct", "struct_"), ("typeof", "typeof_")];

/// Builders `krishiv_session::functions` writes by hand, whose signatures shipped before the generator
/// (design D4): a row of that name generates nothing for Rust, and the hand-written one covers it.
pub(super) const RUST_HAND_WRITTEN: &[&str] = &[
    "avg",
    "coalesce",
    "count",
    "count_distinct",
    "max",
    "min",
    "sum",
];
