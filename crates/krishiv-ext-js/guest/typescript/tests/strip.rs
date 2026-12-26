// SPDX-License-Identifier: Apache-2.0
//! Types go, everything else and the line numbers stay.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use krishiv_ts_guest::strip;

fn wrap(body: &str) -> String {
    format!("(function(x,y){{\"use strict\";\n{body}\n}})")
}

/// The line table and the JavaScript without layout.
fn run(body: &str) -> (Vec<u32>, String) {
    let out = strip(&wrap(body)).unwrap_or_else(|e| panic!("{body}: {e}"));
    let (lines, code) = out.split_once('\n').unwrap();
    let lines: Vec<u32> = lines.split(',').map(|l| l.parse().unwrap()).collect();
    assert_eq!(lines.len(), code.lines().count(), "{out}");
    (lines, code.split_whitespace().collect::<Vec<_>>().join(" "))
}

fn fails(body: &str) -> String {
    strip(&wrap(body)).expect_err(body)
}

#[test]
fn types_are_removed() {
    for (body, js) in [
        (
            "const a: number = x as number; return a!;",
            "const a = x; return a;",
        ),
        (
            "type T = { a: string }; interface I { b: T }\nreturn x satisfies unknown;",
            "return x;",
        ),
        (
            "function f<T>(v: T, w?: T): T { return v }\nreturn f<string>(x);",
            "function f(v, w) { return v; } return f(x);",
        ),
        (
            "class P { constructor(private a: number) {} }\nreturn new P(x).a;",
            "this.a = a;",
        ),
        (
            "enum Color { Red, Green = 5 }\nreturn Color.Green;",
            "Color",
        ),
        ("declare const outside: number;\nreturn y;", "return y;"),
    ] {
        let (_, code) = run(body);
        assert!(code.contains(js), "{body}: {code}");
        assert!(!code.contains("babelHelpers"), "{code}");
        assert!(
            code.starts_with("(function(x, y) { \"use strict\";"),
            "{code}"
        );
    }
}

#[test]
fn lines_are_those_of_the_body() {
    let body = "interface A {\n  a: string;\n}\nconst a: A = { a: x };\n\nif (y) {\n  throw new Error('no');\n}\nreturn a.a;";
    let out = strip(&wrap(body)).unwrap();
    let (lines, code) = out.split_once('\n').unwrap();
    let lines: Vec<&str> = lines.split(',').collect();
    for (text, line) in [("const a", "4"), ("throw", "7"), ("return", "9")] {
        let i = code.lines().position(|l| l.contains(text)).unwrap();
        assert_eq!(lines[i], line, "{out}");
    }
}

#[test]
fn errors_name_the_line() {
    let e = fails("const a: number = 1;\nreturn a +;");
    assert!(
        e.starts_with("SyntaxError: ") && e.ends_with("(line 2, column 11)"),
        "{e}"
    );
    let e = fails("let a = 1;\nlet a = 2;");
    assert!(
        e.starts_with("SyntaxError: ") && e.contains("(line "),
        "{e}"
    );
    // The missing brace is found at the wrapper's end: the last line of the body.
    let e = fails("if (x) {\n  return 1;");
    assert!(e.contains("(line 2"), "{e}");
}
