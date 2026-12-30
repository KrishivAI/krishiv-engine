// SPDX-License-Identifier: Apache-2.0
//! `statement_ranges` and `check_text`: the statements of an editor's text and their errors.

use krishiv_sql::{
    ParserOptions, TextError, check_text, deepest_nesting, parse_statement, statement_ranges,
};

fn split(sql: &str) -> Vec<&str> {
    statement_ranges(sql).into_iter().map(|r| &sql[r]).collect()
}

fn check(sql: &str) -> Vec<TextError> {
    check_text(sql, &ParserOptions::default())
}

#[test]
fn splits_at_semicolons_outside_quotes_and_comments() {
    assert!(split("").is_empty());
    assert!(split(" ;; -- only; a comment\n /* and; one */ ;").is_empty());
    assert_eq!(
        split("SELECT ';', \"a;b\", `c;d` -- x; y\n FROM t ; SELECT /* ; */ 2"),
        [
            "SELECT ';', \"a;b\", `c;d` -- x; y\n FROM t",
            "SELECT /* ; */ 2"
        ]
    );
    assert_eq!(
        split("SELECT $$a;b$$; SELECT $t$c;$$;d$t$"),
        ["SELECT $$a;b$$", "SELECT $t$c;$$;d$t$"]
    );
    // A quote or comment without its end takes the rest.
    assert_eq!(split("SELECT 'a; SELECT 2"), ["SELECT 'a; SELECT 2"]);
    assert_eq!(split("SELECT 1; /* a; b"), ["SELECT 1", "/* a; b"]);
}

/// Every script here is accepted by the parser, so each one is also a statement of its own.
#[test]
fn a_script_is_one_statement() {
    let scripts = [
        "BEGIN END",
        "begin not atomic SELECT 1; end",
        "BEGIN SELECT 1; SELECT CASE WHEN true THEN 1 ELSE 2 END; END",
        "BEGIN IF 1 = 1 THEN SELECT 1; ELSEIF false THEN SELECT 2; ELSE SELECT 3; END IF; END",
        "BEGIN IF CASE WHEN true THEN true ELSE false END THEN SELECT 1; END IF; END",
        "BEGIN CASE 1 WHEN 1 THEN SELECT 1; WHEN 2 THEN SELECT 2; ELSE SELECT 3; END CASE; END",
        "BEGIN CASE WHEN true THEN CASE WHEN true THEN SELECT 1; END CASE; END CASE; END",
        "BEGIN l: LOOP LEAVE l; END LOOP l; END",
        "BEGIN WHILE false DO SELECT 1; END WHILE; END",
        "BEGIN REPEAT SELECT 1; UNTIL true END REPEAT; END",
        "BEGIN REPEAT SELECT 1; UNTIL CASE WHEN true THEN true END END REPEAT; END",
        "BEGIN FOR r AS SELECT 1 AS x DO SELECT 2; BEGIN SELECT 3; END; END FOR; END",
        "BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN SELECT 1; END; SELECT 2; END",
        "BEGIN a: BEGIN SELECT 1; END a; END",
        "BEGIN SELECT if(true, 1, 2), repeat('a', 2); END",
        "BEGIN SELECT t.end FROM VALUES (1) AS t(end); END",
        "BEGIN SELECT 1 end; END",
        "BEGIN IF true THEN SELECT 1 end; END IF; END",
        "BEGIN DROP TABLE IF EXISTS t; END",
        "BEGIN SELECT t.case FROM t; END",
        "BEGIN SELECT case FROM t; END",
        "BEGIN SELECT handler, begin FROM t; END",
        "BEGIN IF true THEN SELECT CASE WHEN end IS NULL THEN 0 ELSE end END FROM t; END IF; END",
        "BEGIN IF CASE WHEN true THEN t.case END THEN IF true THEN SELECT 1; END IF; END IF; END",
        "BEGIN IF case IS NULL THEN BEGIN SELECT 1; END; END IF; END",
        "BEGIN WHILE case > 0 DO BEGIN SELECT 1; END; END WHILE; END",
        "BEGIN IF CASE WHEN true THEN false ELSE case END THEN BEGIN SELECT 1; END; END IF; END",
        "BEGIN REPEAT SELECT 1; UNTIL case END REPEAT; END",
    ];
    for script in scripts {
        parse_statement(script, &ParserOptions::default())
            .unwrap_or_else(|e| panic!("{script}: {e}"));
        let text = format!("SELECT 0; {script}; SELECT 9");
        assert_eq!(split(&text), ["SELECT 0", script, "SELECT 9"], "{script}");
        assert_eq!(check(&text), [], "{script}");
    }
}

#[test]
fn a_broken_script_is_one_error() {
    // Without its `END` it takes the rest of the text.
    let open = "BEGIN SELECT 1; SELECT 2";
    assert_eq!(split(open), [open]);
    assert_eq!(check(open).len(), 1);
    // An error inside does not hide the statement after the script.
    let text = "BEGIN PICK 1; SELECT 2; END; SELECT 1 +; SELECT 1";
    assert_eq!(split(text).len(), 3);
    assert_eq!(check(text).len(), 2);
    // `BEGIN;` is no script.
    assert_eq!(split("BEGIN; SELECT 1"), ["BEGIN", "SELECT 1"]);
    // An `END` too many closes nothing.
    assert_eq!(split("END; SELECT 1"), ["END", "SELECT 1"]);
}

#[test]
fn an_error_is_placed_in_the_whole_text() {
    // Two bytes and one unit, then four bytes and two units, before the error on line 2.
    let text = "SELECT 'é😀';\n  SELECT 'é😀' 1 2;\nSELECT 3";
    let errors = check(text);
    assert_eq!(errors.len(), 1);
    let e = &errors[0];
    assert_eq!(e.error_class, "PARSE_SYNTAX_ERROR");
    assert_eq!(e.sql_state, Some("42601"));
    assert_eq!(&text[e.bytes.clone()], "1");
    assert_eq!((e.line, e.column), (2, 14));
    let units: Vec<u16> = text.encode_utf16().collect();
    assert_eq!(
        String::from_utf16(&units[e.utf16.clone()]).unwrap(),
        "1",
        "{e:?}"
    );
}

#[test]
fn an_error_at_the_end_is_an_empty_range_after_the_statement() {
    let text = "SELECT 1 +  ; SELECT 2";
    let errors = check(text);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].bytes, 10..10);
    assert_eq!(errors[0].utf16, 10..10);
    assert_eq!((errors[0].line, errors[0].column), (1, 10));
}

#[test]
fn one_error_per_statement_in_text_order() {
    let errors = check("PICK 1; SELECT 1;\nFOO BAR;\n\nSELECT (");
    let lines: Vec<usize> = errors.iter().map(|e| e.line).collect();
    assert_eq!(lines, [1, 2, 4]);
    assert!(errors.is_sorted_by_key(|e| e.bytes.start));
}

#[test]
fn the_deepest_statement_counts() {
    assert_eq!(deepest_nesting(""), 0);
    assert_eq!(
        deepest_nesting("SELECT (1); -- ((((\nSELECT ((1)), '((('; SELECT 1"),
        2
    );
    let script = "BEGIN SELECT (1); SELECT ((1)); END; SELECT 1";
    assert_eq!(deepest_nesting(script), 2);
}

/// A secret is not echoed, as in `parse_statement`.
#[test]
fn a_secret_is_not_in_the_message() {
    let create = "CREATE CONNECTION c OPTIONS (password 'hunter2' 'hunter3' x)";
    let alone = parse_statement(create, &ParserOptions::default()).unwrap_err();
    let errors = check(&format!("SELECT 1; {create}"));
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].error_class, alone.error.error_class().name());
    assert!(!errors[0].message.contains("hunter"), "{errors:?}");
}
