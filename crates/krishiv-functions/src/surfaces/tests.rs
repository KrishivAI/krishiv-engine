// SPDX-License-Identifier: Apache-2.0
//! Tests of the surface generator: the neutral parameters, the exclusions and the Python back end.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::path::Path;

use super::python::{
    Generated, PY_PATH, PYI_PATH, argument, declaration, generate, generate_for_registry,
    hand_written_stubs, natural_cmp, out_of_date, stubs_now_supported, wrap,
};
use super::{
    Exclusion, Kind, REGENERATE_COMMAND, REGENERATE_VARS, Row, Surface, Ty, parse_params, table,
    unaccounted,
};

/// The names `table::EXCLUSIONS` excludes from Python need no row; this is the registry in miniature.
fn generated_for(names: &[&str]) -> Generated {
    let registered: BTreeSet<&str> = names.iter().copied().collect();
    generate(&registered).expect("generates")
}

#[test]
fn parses_optional_defaulted_and_variadic_parameters() {
    let p = parse_params("col: ColumnOrName, scale: Column | int = None, flag: bool = False")
        .expect("parses");
    assert_eq!(
        p.iter().map(declaration).collect::<Vec<_>>(),
        [
            "col: ColumnOrName",
            "scale: Column | int | None = None",
            "flag: bool = False"
        ]
    );
    assert_eq!(argument(&p[1], false), "*_opt(_lit, scale, \"scale\")");
    assert_eq!(argument(&p[2], false), "_lit(flag, \"flag\")");
    let v = parse_params("*cols: ColumnOrName").expect("parses");
    assert_eq!(declaration(&v[0]), "*cols: ColumnOrName");
    assert_eq!(argument(&v[0], false), "*_cols(cols)");
    // A variadic `str` is a list of literals (`json_tuple`'s key names).
    let f = parse_params("*fields: str").expect("parses");
    assert_eq!(declaration(&f[0]), "*fields: str");
    assert_eq!(
        argument(&f[0], false),
        "*[_lit(value, \"fields\") for value in fields]"
    );
    assert!(parse_params("").expect("parses").is_empty());
}

#[test]
fn rejects_malformed_parameters() {
    assert!(parse_params("col").is_err());
    assert!(parse_params("col: Sequence").is_err());
    assert!(parse_params("*cols: int").is_err());
    assert!(parse_params("*cols: str = None").is_err());
}

#[test]
fn every_table_row_parses_and_names_are_unique() {
    let rows = table::rows();
    for row in &rows {
        parse_params(row.params).unwrap_or_else(|e| panic!("{}: {e}", row.py));
    }
    let names: BTreeSet<&str> = rows.iter().map(|r| r.py).collect();
    assert_eq!(names.len(), rows.len());
}

#[test]
fn wraps_like_ruff() {
    let (x, y, z) = ("x".repeat(56), "y".repeat(56), "z".repeat(56));
    let short = vec!["a".to_owned(), "b".to_owned()];
    assert_eq!(
        wrap("function_name(", &short, ")", 0),
        "function_name(a, b)"
    );
    // 129 columns on one line, but the arguments fit on one indented line.
    let two = vec![x.clone(), y.clone()];
    assert_eq!(
        wrap("function_name(", &two, ")", 0),
        format!("function_name(\n    {x}, {y}\n)")
    );
    // Three do not: one per line, with a trailing comma.
    let three = vec![x.clone(), y.clone(), z.clone()];
    assert_eq!(
        wrap("function_name(", &three, ")", 0),
        format!("function_name(\n    {x},\n    {y},\n    {z},\n)")
    );
}

#[test]
fn digit_runs_sort_as_numbers() {
    let mut names = [
        "log10",
        "log1p",
        "log2",
        "sha2",
        "sha1",
        "shiftRight",
        "shiftleft",
    ];
    names.sort_by(|a, b| natural_cmp(a, b));
    assert_eq!(
        names,
        [
            "log1p",
            "log2",
            "log10",
            "sha1",
            "sha2",
            "shiftRight",
            "shiftleft"
        ]
    );
    assert_eq!(natural_cmp("abs", "abs"), Ordering::Equal);
}

#[test]
fn a_pyspark_function_the_registry_lacks_is_not_generated() {
    let g = generated_for(&["abs"]);
    assert_eq!(g.names, ["abs"]);
    assert!(!g.py.contains("def acos"));
    assert!(g.py.contains("def abs(col: ColumnOrName) -> Column:"));
    assert!(g.pyi.contains("def abs(col: ColumnOrName) -> Column: ..."));
}

#[test]
fn a_registered_function_pyspark_lacks_is_not_exported() {
    let g = generated_for(&["abs", "&", "mod", "if", "count", "log"]);
    assert_eq!(g.names, ["abs"]);
}

#[test]
fn a_registered_function_without_a_signature_is_an_error() {
    let registered: BTreeSet<&str> = ["abs", "no_such_pyspark_function"].into();
    let e = generate(&registered).expect_err("unaccounted function");
    assert!(e.contains("no_such_pyspark_function"), "{e}");
    assert!(!e.contains("abs,"), "{e}");
}

#[test]
fn some_functions_take_a_list_where_pyspark_does() {
    let g = generated_for(&["array", "map", "percentile", "greatest"]);
    let columns = "*cols: ColumnOrName | list[ColumnOrName] | set[ColumnOrName]";
    for text in [&g.py, &g.pyi] {
        assert!(text.contains(&format!("def array({columns}) -> Column:")));
        assert!(text.contains(&format!("def create_map({columns}) -> Column:")));
        assert!(text.contains("percentage: Column | float | list[float] | tuple[float, ...]"));
        assert!(text.contains("def greatest(*cols: ColumnOrName) -> Column:"));
    }
    assert!(g.py.contains("_call(\"array\", *_cols_or_list(cols))"));
    assert!(g.py.contains("_call(\"map\", *_cols_or_list(cols))"));
    assert!(g.py.contains("_lit_or_list(percentage, \"percentage\")"));
    assert!(g.py.contains("_call(\"greatest\", *_cols(cols))"));
}

#[test]
fn renders_optional_reversed_checked_and_deprecated_calls() {
    let g = generated_for(&[
        "ceil",
        "lag",
        "trim",
        "greatest",
        "sha2",
        "~",
        "shiftleft",
        "power",
    ]);
    let py = &g.py;
    assert!(py.contains(
        "def ceil(col: ColumnOrName, scale: Column | int | None = None) -> Column:\n    \
         \"\"\"Calls the registry function ``ceil``.\"\"\"\n    \
         return _call(\"ceil\", _named(col, \"col\"), *_opt(_lit, scale, \"scale\"))"
    ));
    // `trim(chars, str)`: the optional characters come first.
    assert!(
        py.contains("return _call(\"trim\", *_opt(_named, trim, \"trim\"), _named(col, \"col\"))")
    );
    assert!(py.contains(
        "    _at_least(\"greatest\", cols, 2)\n    return _call(\"greatest\", *_cols(cols))"
    ));
    assert!(py.contains("    _one_of(\"numBits\", numBits, (0, 224, 256, 384, 512))\n"));
    assert!(
        py.contains("def pow(col1: ColumnOrName | float, col2: ColumnOrName | float) -> Column:")
    );
    assert!(py.contains(
        "return _call(\"power\", _num_or_col(col1, \"col1\"), _num_or_col(col2, \"col2\"))"
    ));
    assert!(py.contains("def bitwise_not(col: ColumnOrName) -> Column:"));
    assert!(py.contains("return _call(\"~\", _named(col, \"col\"))"));
    // `lag` (and `lead`) send their default even when it is `None` (a SQL
    // NULL), as the parser fills it: the wrapper builds the SQL call.
    assert!(py.contains(
        "def lag(col: ColumnOrName, offset: int = 1, default: Any | None = None) -> Column:\n    \
         \"\"\"Calls the registry function ``lag``.\"\"\"\n    \
         return _call(\"lag\", _named(col, \"col\"), _lit(offset, \"offset\"), _lit(default, \"default\"))"
    ));
    assert!(py.contains("def shiftLeft("));
    assert!(py.contains("_deprecated(\"Deprecated in 3.2, use shiftleft instead.\")"));
}

#[test]
fn imports_only_the_helpers_that_are_used() {
    let g = generated_for(&["abs"]);
    assert!(
        g.py.contains("    ColumnOrName,\n    _call,\n    _named,\n)"),
        "{}",
        g.py
    );
}

#[test]
fn the_registry_is_fully_accounted_for_and_the_table_is_not_stale() {
    let registry = crate::registry::builtins();
    let registered: BTreeSet<&str> = registry.functions().iter().map(|d| d.name).collect();
    for row in table::rows() {
        assert!(
            registered.contains(row.registry) || registry.spark_function(row.registry).is_some(),
            "{} calls `{}`, which is neither registered nor in Spark's catalog; remove the row",
            row.py,
            row.registry
        );
    }
    for exclusion in table::EXCLUSIONS {
        assert!(
            registered.contains(exclusion.name),
            "`{}` is not registered; remove it from the exclusions",
            exclusion.name
        );
        assert!(
            !exclusion.reason.is_empty(),
            "`{}` has no reason",
            exclusion.name
        );
    }
    let g = generate_for_registry().expect("every registered function is accounted for");
    assert!(g.names.len() > 150, "{}", g.names.len());
}

/// The checked-in files are the registry's output. With `KRISHIV_REGENERATE_SURFACES` (or its older name
/// `KRISHIV_REGENERATE_PYTHON`) set the test writes them instead (the generated files are never edited by hand).
#[test]
fn the_checked_in_surfaces_match_the_registry() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if REGENERATE_VARS
        .iter()
        .any(|v| std::env::var_os(v).is_some())
    {
        let g = generate_for_registry().expect("generates");
        for (path, text) in [(PY_PATH, g.py), (PYI_PATH, g.pyi)] {
            std::fs::write(root.join(path), text).expect("writes the generated file");
        }
        super::rust::write(&root).expect("writes the Rust builders");
        super::js::write(&root).expect("writes the JS builders");
        return;
    }
    let mut stale: Vec<String> = out_of_date(&root)
        .expect("generates")
        .into_iter()
        .map(str::to_owned)
        .collect();
    stale.extend(super::rust::out_of_date(&root).expect("generates"));
    stale.extend(super::js::out_of_date(&root).expect("generates"));
    assert!(
        stale.is_empty(),
        "{stale:?} out of date: run `{REGENERATE_COMMAND}`"
    );
}

#[test]
fn parameters_parse_into_surface_neutral_kinds() {
    let p = parse_params(
        "col: ColumnOrName, n: ColumnOrName | int, x: ColumnOrName | float, s: Column | str, \
         flag: bool = False, o: dict[str, str] = None, *cols: ColumnOrName",
    )
    .expect("parses");
    let kinds: Vec<&Kind> = p.iter().map(|p| &p.kind).collect();
    assert_eq!(
        kinds,
        [
            &Kind::ColumnOrName,
            &Kind::ColumnOrNameOrLiteral(Ty::Int),
            &Kind::ColumnOrNameOrLiteral(Ty::Float),
            &Kind::ColumnOrLiteral(Ty::Str),
            &Kind::Literal(Ty::Bool),
            &Kind::Options,
            &Kind::Varargs(Box::new(Kind::ColumnOrName)),
        ]
    );
    // `= False` is a default; `= None` is optional with no default (left out of the call).
    assert!(p[4].optional && p[4].default.as_deref() == Some("False"));
    assert!(p[5].optional && p[5].default.is_none() && p[5].dropped_when_omitted());
    assert!(!p[0].optional && !p[0].dropped_when_omitted());
    let keys = parse_params("*fields: str").expect("parses");
    assert_eq!(
        keys[0].kind,
        Kind::Varargs(Box::new(Kind::Literal(Ty::Str)))
    );
}

#[test]
fn each_hand_written_js_function_is_exported() {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../js/src/functions/lambda.ts");
    let source = std::fs::read_to_string(path).expect("reads lambda.ts");
    for name in super::js::HAND_WRITTEN_REGISTRY {
        let export = format!("export function {}(", super::js::function_name(name));
        assert!(source.contains(&export), "lambda.ts lacks {export}");
    }
}

/// A registered name must be covered per surface: an exclusion for another surface does not count.
#[test]
fn an_exclusion_covers_only_its_own_surfaces() {
    let registered: BTreeSet<&str> = ["abs", "f_rust_only", "f_python", "f_all"].into();
    let rows = [Row::new("abs", "col: ColumnOrName")];
    let mut rust_only = Exclusion::all("f_rust_only", "a test");
    rust_only.surfaces.python = false;
    let exclusions = [
        rust_only,
        Exclusion::python("f_python", "a test"),
        Exclusion::all("f_all", "a test"),
    ];
    assert_eq!(
        unaccounted(&registered, &rows, &exclusions, Surface::Python),
        ["f_rust_only"]
    );
}

#[test]
fn an_int_parameter_takes_only_an_int_as_a_literal() {
    let g = generated_for(&["date_add", "atan2"]);
    assert!(g.py.contains("_int_or_col(days, \"days\")"), "{}", g.py);
    assert!(g.py.contains("_num_or_col(col1, \"col1\")"), "{}", g.py);
}

#[test]
fn dict_options_use_the_map_literal_conversion() {
    let g = generated_for(&["from_json", "schema_of_json", "to_json"]);
    assert!(g.py.contains(
        "def from_json(col: ColumnOrName, schema: DataType | Column | str, options: dict[str, str] | None = None) -> Column:"
    ), "{}", g.py);
    assert!(g.py.contains(
        "return _call(\"from_json\", _named(col, \"col\"), _schema(schema, \"schema\"), *_opt(_opts, options, \"options\"))"
    ), "{}", g.py);
    assert!(g.py.contains(
        "def schema_of_json(json: Column | str, options: dict[str, str] | None = None) -> Column:"
    ), "{}", g.py);
    assert!(g.py.contains(
        "return _call(\"schema_of_json\", _lit(json, \"json\"), *_opt(_opts, options, \"options\"))"
    ), "{}", g.py);
    assert!(
        g.py.contains(
            "def to_json(col: ColumnOrName, options: dict[str, str] | None = None) -> Column:"
        ),
        "{}",
        g.py
    );
    assert!(g.py.contains("    _opts,\n"), "{}", g.py);
}

/// `F.tuple_union_integer("a", "b", mode="max")` leaves `lgNomEntries` out: the wrapper sends Spark's default 12
/// in its place, so `mode` is not read as the sketch size (review of #1037).
#[test]
fn a_tuple_wrapper_given_only_a_mode_sends_the_default_sketch_size_first() {
    let g = generate_for_registry().expect("generates");
    for name in [
        "tuple_union_integer",
        "tuple_sketch_agg_double",
        "tuple_union_agg_integer",
    ] {
        let at =
            g.py.find(&format!("def {name}("))
                .expect("the wrapper exists");
        let body = &g.py[at..];
        let body = &body[..body.find("\n\n\n").unwrap_or(body.len())];
        assert!(
            body.contains("(_lit(12, \"lgNomEntries\"),)\n        if lgNomEntries is None and (mode is not None)"),
            "{name}: {body}"
        );
    }
}

/// The stubs of `functions.py` whose registry function is implemented: TIME and GEOMETRY, which the Python
/// surface does not generate yet. This is the input of IE-3a (I4a); it only shrinks. A stub added for an
/// implemented function, or a name here that stopped being a stub, fails the test below.
const KNOWN_STUBS: &[&str] = &[
    "current_time",
    "make_time",
    "st_asbinary",
    "st_geogfromwkb",
    "st_geomfromwkb",
    "st_setsrid",
    "st_srid",
    "time_diff",
    "time_from_micros",
    "time_from_millis",
    "time_from_seconds",
    "time_to_micros",
    "time_to_millis",
    "time_to_seconds",
    "time_trunc",
    "to_time",
    "try_to_time",
];

/// A hand-written `not_implemented` stub of `functions.py` whose registry function is implemented is a gap the
/// engine has closed: it must become a generated or a working wrapper. Only `KNOWN_STUBS` may remain (ratchet).
#[test]
fn no_python_stub_names_an_implemented_function() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let source = std::fs::read_to_string(root.join("python/krishiv/sql/functions.py"))
        .expect("reads functions.py");
    assert!(
        !hand_written_stubs(&source).is_empty(),
        "the stub scan found no stubs: did functions.py change shape?"
    );
    let registry = crate::registry::builtins();
    let implemented: BTreeSet<&str> = registry.functions().iter().map(|d| d.name).collect();
    let mut now_supported = stubs_now_supported(&source, &implemented);
    now_supported.sort();
    let new: Vec<&String> = now_supported
        .iter()
        .filter(|n| !KNOWN_STUBS.contains(&n.as_str()))
        .collect();
    assert!(
        new.is_empty(),
        "functions.py raises not_implemented for functions the registry implements: {new:?}; write the wrapper"
    );
    let fixed: Vec<&&str> = KNOWN_STUBS
        .iter()
        .filter(|n| !now_supported.iter().any(|s| s == **n))
        .collect();
    assert!(
        fixed.is_empty(),
        "{fixed:?} is no longer a stub for an implemented function: remove it from KNOWN_STUBS"
    );
}

#[test]
fn the_stub_scan_maps_a_python_name_to_its_registry_name() {
    let source = "def keep(x):\n    return x\n\n\ndef sumDistinct(col):\n    \"\"\"d\"\"\"\n    raise not_implemented(\"F.sumDistinct\")\n\n\ndef product(col):\n    raise not_implemented(\"p\")\n";
    let stubs = hand_written_stubs(source);
    assert_eq!(
        stubs.iter().map(|s| s.0.as_str()).collect::<Vec<_>>(),
        ["sumDistinct", "product"]
    );
    let implemented: BTreeSet<&str> = [stubs[0].1.as_str()].into_iter().collect();
    assert_eq!(stubs_now_supported(source, &implemented), ["sumDistinct"]);
}
