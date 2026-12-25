// SPDX-License-Identifier: Apache-2.0
//! Analyzes one Spark function matrix case with the production registry and compares the result
//! with Spark's. Shared by `registry_matrix.rs` and `fn_census.rs`.

use krishiv_functions::signature::SparkProfile;
use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_sql::{ParserOptions, parse_and_lower};
use krishiv_testkit::fn_matrix::{Expected, Field, MatrixCase, Mode};
use krishiv_types::DataType;

/// Whether `sql` has a `FROM` clause at the top level (outside brackets
/// and quotes: `extract(YEAR FROM d)` is not one).
fn has_from(sql: &str) -> bool {
    let (mut depth, mut quote) = (0_i32, None);
    let bytes = sql.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        match (quote, b) {
            (Some(q), _) if b == q => quote = None,
            (None, b'\'' | b'"' | b'`') => quote = Some(b),
            (None, b'(') => depth += 1,
            (None, b')') => depth -= 1,
            (None, _) if depth == 0 => {
                let word = sql.get(i..i + 5).unwrap_or_default();
                let before = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
                if before && word.eq_ignore_ascii_case("from ") {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// Our analysis of a case: the first column's type and nullability, or the
/// error class (and what it names). The parser has no `SELECT` without
/// `FROM` yet, so such a case reads from a one-row table `one`.
pub(crate) fn analyze(case: &MatrixCase, profile: SparkProfile) -> Result<(String, bool), String> {
    let sql = if has_from(&case.sql) {
        case.sql.clone()
    } else {
        format!("{} FROM one", case.sql)
    };
    let plan = parse_and_lower(&sql, &ParserOptions::default(), SourceId(0)).map_err(|e| {
        let params = e.error.message_parameters();
        let named = params
            .iter()
            .find(|(k, _)| *k == "feature")
            .map(|(_, v)| format!(": {v}"))
            .unwrap_or_default();
        format!("parse: {}{named}", e.error.error_class().name())
    })?;
    let conf = ResolutionConf {
        ansi: case.mode == Mode::AnsiOn,
        ..ResolutionConf::default()
    };
    let one = TableColumn {
        name: "one_".to_owned(),
        data_type: DataType::Integer,
        nullable: false,
        char_varchar: None,
    };
    let catalog =
        MemoryCatalog::new("spark_catalog").with_table(&["default"], "one", vec![one], None);
    let mut ctx = context(catalog, conf);
    ctx.profile = profile;
    let a = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).map_err(|e| {
        let named = e
            .error
            .message_parameters()
            .iter()
            .find(|(k, _)| matches!(*k, "feature" | "routineName"))
            .map(|(_, v)| format!(": {v}"))
            .unwrap_or_default();
        format!("{}{named}", e.error.error_class().name())
    })?;
    let c = a.output.first().ok_or("no columns")?;
    Ok((c.data_type.simple_string(), c.nullable))
}

/// Why a case does not pass under `profile`, or `None` when it does. With
/// `any_class_if_unstable`, an analysis error whose class is not stable API
/// (`SparkError::stable`, every error in the 3.5 matrix) is matched by any
/// analysis error of ours; a parse error is not one.
pub(crate) fn verdict(
    case: &MatrixCase,
    profile: SparkProfile,
    any_class_if_unstable: bool,
) -> Option<String> {
    let got = analyze(case, profile);
    let typed = |schema: &[Field], got: &(String, bool)| {
        let want = schema.first()?;
        (want.data_type != got.0 || want.nullable != got.1).then(|| {
            format!(
                "{}{} where Spark has {}{}",
                got.0,
                if got.1 { "" } else { " not null" },
                want.data_type,
                if want.nullable { "" } else { " not null" }
            )
        })
    };
    match (&case.expected, got) {
        (Expected::Rows { schema, .. } | Expected::Nondeterministic { schema }, Ok(g)) => {
            typed(schema, &g)
        }
        (Expected::Error { error, .. }, Err(class)) if error.phase == "analysis" => {
            if any_class_if_unstable && !error.stable && !class.starts_with("parse: ") {
                return None;
            }
            let ours = class.split(':').next().unwrap_or_default();
            (ours != error.error_class)
                .then(|| format!("{class} where Spark has {}", error.error_class))
        }
        (Expected::Error { error, schema }, Ok(g)) if error.phase != "analysis" => {
            typed(schema.as_deref().unwrap_or_default(), &g)
        }
        (Expected::Error { error, .. }, Ok(g)) => Some(format!(
            "resolves to {} where Spark has {}",
            g.0, error.error_class
        )),
        (_, Err(class)) => Some(class),
    }
}
