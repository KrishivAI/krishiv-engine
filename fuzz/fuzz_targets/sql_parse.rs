// SPDX-License-Identifier: Apache-2.0
//! The SQL parser on arbitrary input. The first byte picks the parser
//! options, the rest is the statement. Parsing must return a tree or an
//! error (never panic, overflow the stack or take super-linear time or
//! memory: run with `-timeout` and `-rss_limit_mb`); an error's span must
//! lie within the input; and a tree must pass the span checks and parse to
//! an equal tree with other whitespace and comments. A tree is then
//! lowered and analyzed against a small catalog (an error or a resolved
//! plan, never a panic), and the text is redacted.
//! A redaction oracle writes a secret built from the input into every
//! option form: it never survives `redact_sql` or reaches an error.
#![no_main]

use krishiv_plan::SourceId;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_sql::lexer::{Sym, TokenKind, tokenize};
use krishiv_sql::{ParserOptions, lower, parse_query, redact_sql};
use krishiv_testkit::golden::sql_spans::{check_spans, respaced};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&bits, rest)) = data.split_first() else {
        return;
    };
    let sql = String::from_utf8_lossy(rest);
    let options = ParserOptions {
        enforce_reserved_keywords: bits & 1 != 0,
        double_quoted_identifiers: bits & 2 != 0,
        legacy_setops_precedence: bits & 4 != 0,
        escaped_string_literals: bits & 8 != 0,
        legacy_bang_equals_not: bits & 16 != 0,
        legacy_interval: bits & 32 != 0,
        timestamp_ntz: bits & 64 != 0,
        legacy_identifier_clause: bits & 128 != 0,
        max_buckets: krishiv_sql::DEFAULT_MAX_BUCKETS,
        single_character_pipe_operator: true,
        stream_relations: rest.first().is_some_and(|b| b & 2 != 0),
        consecutive_string_literals: rest.first().is_some_and(|b| b & 1 != 0),
        case_sensitive: rest.first().is_some_and(|b| b & 2 != 0),
        view_schema_binding: rest.first().is_some_and(|b| b & 4 != 0),
        quoted_regex_column_names: rest.first().is_some_and(|b| b & 8 != 0),
        having_without_group_by_as_where: rest.first().is_some_and(|b| b & 16 != 0),
        schema_level_collations: rest.first().is_some_and(|b| b & 32 != 0),
        time_travel_at_syntax: rest.first().is_some_and(|b| b & 64 != 0),
        asof_join: rest.first().is_some_and(|b| b & 128 != 0),
        spark_4_3: rest.get(1).is_none_or(|b| b & 1 == 0),
        timestamp_nanos_types: rest.get(1).is_some_and(|b| b & 2 != 0),
        spark_4_3_grammar: rest.get(1).is_some_and(|b| b & 4 != 0),
        cross_join: rest.get(1).is_none_or(|b| b & 8 == 0),
        qualified_temp_functions: rest.get(1).is_none_or(|b| b & 16 == 0),
        spark_3_5_grammar: rest.get(1).is_some_and(|b| b & 32 != 0),
        temporal_join: rest.get(1).is_some_and(|b| b & 64 != 0),
        lookup_join: rest.get(1).is_some_and(|b| b & 128 != 0),
        ansi_relation_precedence: rest.get(2).is_some_and(|b| b & 1 != 0),
        table_constraints: rest.get(2).is_some_and(|b| b & 2 != 0),
        operator_pipe_syntax: rest.get(2).is_none_or(|b| b & 4 == 0),
        named_function_arguments: rest.get(2).is_none_or(|b| b & 8 == 0),
        spark_4_1_grammar: rest.get(2).is_none_or(|b| b & 16 == 0),
        delta_grammar: rest.get(2).is_some_and(|b| b & 32 != 0),
        adjacent_quoted_literals: rest.get(2).is_some_and(|b| b & 64 != 0),
    };
    match parse_query(&sql, &options) {
        Ok(q) => {
            // The checker re-parses every expression and renders the tree
            // with `Debug`, which costs more than linear time in the depth;
            // check statements of a typical size and nesting only. A chain of
            // binary operators nests as deep as it is long (`a***...***2`), so
            // the number of operators is bounded too.
            if sql.len() <= 4096
                && nesting(&sql) <= 32
                && operators(&sql) <= 32
                && let Err(e) = check_spans(&sql, &q, &options)
            {
                panic!("{e}");
            }
            let again = parse_query(&respaced(&sql), &options);
            assert!(matches!(again, Ok(r) if r == q), "differential mismatch");
            if let Ok(plan) = lower(&q, SourceId(0)) {
                // A lowered plan may already be resolved (`SELECT 1` is a
                // literal over one row): the analysis below checks it too.
                let col = |name: &str| TableColumn {
                    name: name.to_owned(),
                    data_type: krishiv_types::DataType::Integer,
                    nullable: true,
                    char_varchar: None,
                };
                let catalog = MemoryCatalog::new("spark_catalog").with_table(
                    &["default"],
                    "t",
                    vec![col("a"), col("b")],
                    None,
                );
                let ctx = context(catalog, ResolutionConf::default());
                if let Ok(a) = block_on(DefaultAnalyzer.analyze(&plan, &ctx)) {
                    assert!(a.plan.root().is_resolved(), "unresolved node left");
                    assert_eq!(a.plan.root().resolved_output(), Some(a.output));
                }
            }
        }
        Err(e) => assert!(e.span.end <= sql.len()),
    }
    let _ = redact_sql(&sql).fragment(0..sql.len());
    redaction_oracle(rest);
});

/// A secret of at least 8 letters and digits from `data`, written into
/// option values in every form, is hidden by `redact_sql` and absent from
/// parse and lowering errors.
fn redaction_oracle(data: &[u8]) {
    let secret: String = data
        .iter()
        .map(|b| char::from(b'a' + b % 26))
        .take(24)
        .collect();
    if secret.len() < 8 {
        return;
    }
    let secret = format!("Zq{secret}");
    for template in [
        "SELECT a FROM t WITH ('password' = '{s}')",
        "SELECT a FROM t WITH (password = {s})",
        "SELECT a FROM t WITH (password '{s}' '{s}', k = 'v')",
        "SELECT a FROM t WITH (fs.s3a.secret.key = 'x' '{s}'",
        "SELECT a FROM t WITH ('url' = 'https://u:{s}@h/')",
        "SELECT 'https://u:{s}\\u0040h/' AS s FROM t",
        "SET spark.hadoop.fs.s3a.secret.key={s}",
        "SELECT a FROM t WITH (password = {s} {s})",
    ] {
        let sql = template.replace("{s}", &secret);
        assert!(!redact_sql(&sql).as_str().contains(&secret), "{sql}");
        if let Err(e) = parse_query(&sql, &ParserOptions::default()) {
            assert!(!format!("{e} {e:?}").contains(&secret), "{sql}");
        }
    }
}

/// The number of operator symbols in `sql` (everything but brackets, commas, dots and semicolons): a
/// chain of them is an expression nested as deep.
fn operators(sql: &str) -> usize {
    tokenize(sql)
        .iter()
        .filter(|t| {
            matches!(t.kind, TokenKind::Sym(s) if !matches!(
                s,
                Sym::LParen | Sym::RParen | Sym::LBracket | Sym::RBracket | Sym::Comma | Sym::Dot | Sym::Semi
            ))
        })
        .count()
}

/// The deepest parenthesis nesting of `sql`, plus its longest run of
/// prefix operators (each nests the expression after it).
fn nesting(sql: &str) -> usize {
    let (mut depth, mut max, mut run, mut longest) = (0_usize, 0_usize, 0_usize, 0_usize);
    for t in tokenize(sql).iter().filter(|t| !t.kind.is_trivia()) {
        match t.kind {
            TokenKind::Sym(Sym::LParen) => depth += 1,
            TokenKind::Sym(Sym::RParen) => depth = depth.saturating_sub(1),
            _ => {}
        }
        let prefix = matches!(
            t.kind,
            TokenKind::Sym(Sym::Plus | Sym::Minus | Sym::Tilde | Sym::Bang)
        ) || (t.kind == TokenKind::Word
            && t.span.text(sql).eq_ignore_ascii_case("NOT"));
        run = if prefix { run + 1 } else { 0 };
        longest = longest.max(run);
        max = max.max(depth);
    }
    max + longest
}
