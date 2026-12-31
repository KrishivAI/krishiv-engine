// SPDX-License-Identifier: Apache-2.0
//! The reader of `read-restrictions`: what it takes, and that it refuses everything else.

use serde_json::{Value, json};

use super::{Action, Comparison, Constant, Predicate, ReadRestrictions, Refused, Test};

fn read(v: &Value) -> Result<ReadRestrictions, Refused> {
    ReadRestrictions::from_json(Some(v))
}

fn filter(v: Value) -> Result<Option<Predicate>, Refused> {
    read(&json!({ "required-row-filter": v })).map(|r| r.row_filter)
}

fn bare(value: Value) -> Constant {
    Constant {
        value,
        data_type: None,
    }
}

fn not(p: Predicate) -> Predicate {
    Predicate::Not(Box::new(p))
}

#[test]
fn nothing_is_no_restriction() {
    assert!(ReadRestrictions::from_json(None).unwrap().is_empty());
    for none in [
        json!(null),
        json!({}),
        json!({"required-column-projections": null, "required-row-filter": null}),
        json!({"required-column-projections": []}),
        json!({"required-row-filter": true}),
        json!({"required-row-filter": {"type": "true"}}),
    ] {
        assert!(read(&none).unwrap().is_empty(), "{none}");
    }
    assert!(filter(json!(false)).unwrap() == Some(Predicate::Always(false)));
    assert!(filter(json!({"type": "false"})).unwrap() == Some(Predicate::Always(false)));
}

#[test]
fn every_action_is_read_by_its_name() {
    for action in Action::ALL {
        let r = read(&json!({
            "required-column-projections": [{"field-id": 7, "action": action.name()}]
        }))
        .unwrap();
        assert!(r.projections.len() == 1 && r.projections.get(&7) == Some(&action));
        assert!(!r.is_empty());
    }
}

#[test]
fn projections_that_are_not_understood_are_refused() {
    for projections in [
        json!({}),
        json!("mask-alphanum"),
        json!([1]),
        json!([{"field-id": 1}]),
        json!([{"action": "mask-alphanum"}]),
        json!([{"field-id": 1, "action": "mask-everything"}]),
        json!([{"field-id": 1, "action": "MASK-ALPHANUM"}]),
        json!([{"field-id": 1, "type": "mask-alphanum"}]),
        json!([{"field-id": "1", "action": "mask-alphanum"}]),
        json!([{"field-id": 1.5, "action": "mask-alphanum"}]),
        json!([{"field-id": -1, "action": "mask-alphanum"}]),
        json!([{"field-id": 4_294_967_297_i64, "action": "mask-alphanum"}]),
        json!([{"field-id": 1, "action": "mask-alphanum", "unless": "admin"}]),
        json!([
            {"field-id": 1, "action": "mask-alphanum"},
            {"field-id": 1, "action": "mask-alphanum"},
        ]),
    ] {
        let v = json!({ "required-column-projections": projections });
        assert!(read(&v).is_err(), "{v}");
    }
    for v in [json!("x"), json!([]), json!(true), json!({"new": null})] {
        assert!(read(&v).is_err(), "{v}");
    }
}

#[test]
fn both_spellings_of_a_predicate_read_the_same() {
    let c = json!({"type": "reference", "id": 3});
    for (new, old, want) in [
        (
            json!({"type": "is-null", "child": c}),
            json!({"type": "is-null", "term": c}),
            Predicate::Test(Test::Null, 3),
        ),
        (
            json!({"type": "not-nan", "child": c}),
            json!({"type": "not-nan", "term": c}),
            not(Predicate::Test(Test::Nan, 3)),
        ),
        (
            json!({"type": "gt-eq", "left": c, "right": 5}),
            json!({"type": "gt-eq", "term": c, "value": 5}),
            Predicate::Compare(Comparison::GtEq, 3, bare(json!(5))),
        ),
        (
            json!({"type": "not-in", "child": c, "values": ["a", "b"]}),
            json!({"type": "not-in", "term": c, "values": ["a", "b"]}),
            not(Predicate::In(3, vec![bare(json!("a")), bare(json!("b"))])),
        ),
    ] {
        assert!(
            filter(new.clone()).unwrap().as_ref() == Some(&want),
            "{new}"
        );
        assert!(filter(old.clone()).unwrap() == Some(want), "{old}");
    }
}

#[test]
fn a_constant_on_the_left_turns_the_comparison_around() {
    let c = json!({"type": "reference", "id": 3});
    for (name, want) in [
        ("eq", Comparison::Eq),
        ("lt", Comparison::Gt),
        ("lt-eq", Comparison::GtEq),
        ("gt", Comparison::Lt),
        ("gt-eq", Comparison::LtEq),
    ] {
        let got = filter(json!({"type": name, "left": 5, "right": c})).unwrap();
        assert!(
            got == Some(Predicate::Compare(want, 3, bare(json!(5)))),
            "{name}"
        );
    }
    assert!(filter(json!({"type": "starts-with", "left": "abc", "right": c})).is_err());
}

#[test]
fn literals_keep_their_declared_type() {
    let c = json!({"type": "reference", "id": 3});
    let typed = |v: Value| Constant {
        value: v,
        data_type: Some("long".to_owned()),
    };
    assert!(
        filter(json!({
            "type": "eq",
            "left": c,
            "right": {"type": "literal", "value": 5, "data-type": "long"},
        }))
        .unwrap()
            == Some(Predicate::Compare(Comparison::Eq, 3, typed(json!(5))))
    );
    assert!(
        filter(json!({
            "type": "in",
            "child": c,
            "values": {"type": "literals", "values": [1, 2], "data-type": "long"},
        }))
        .unwrap()
            == Some(Predicate::In(3, vec![typed(json!(1)), typed(json!(2))]))
    );
}

#[test]
fn logic_nests() {
    let p = |id: i32| json!({"type": "is-null", "child": {"type": "reference", "id": id}});
    let got = filter(json!({
        "type": "or",
        "left": {"type": "and", "left": p(1), "right": p(2)},
        "right": {"type": "not", "child": p(3)},
    }))
    .unwrap();
    let t = |id| Box::new(Predicate::Test(Test::Null, id));
    assert!(
        got == Some(Predicate::Or(
            Box::new(Predicate::And(t(1), t(2))),
            Box::new(Predicate::Not(t(3))),
        ))
    );
}

#[test]
fn filters_that_are_not_understood_are_refused() {
    let c = json!({"type": "reference", "id": 3});
    for v in [
        json!("x > 1"),
        json!(1),
        json!([]),
        json!({}),
        json!({"type": "true", "note": 1}),
        json!({"type": "xor", "left": true, "right": true}),
        json!({"type": "and", "left": true}),
        json!({"type": "and", "left": true, "right": true, "third": false}),
        json!({"type": "not"}),
        json!({"type": "not", "child": null}),
        // Not a bound reference.
        json!({"type": "is-null", "child": "c"}),
        json!({"type": "is-null", "child": 3}),
        json!({"type": "is-null", "child": {"type": "reference", "name": "c"}}),
        json!({"type": "is-null", "child": {"type": "reference", "id": 3, "name": "c"}}),
        json!({"type": "is-null", "child": {"type": "apply", "function": "f", "arguments": [c]}}),
        json!({"type": "eq", "term": {"type": "transform", "transform": "day", "term": "c"}, "value": 1}),
        // Operands missing, twice, or of the wrong sort.
        json!({"type": "is-null"}),
        json!({"type": "is-null", "child": c, "term": c}),
        json!({"type": "eq", "left": c}),
        json!({"type": "eq", "left": c, "term": c, "right": 1}),
        json!({"type": "eq", "left": c, "right": c}),
        json!({"type": "eq", "left": 1, "right": 1}),
        json!({"type": "eq", "left": c, "right": null}),
        json!({"type": "eq", "left": c, "right": [1]}),
        json!({"type": "eq", "left": c, "right": {"type": "literal", "value": null}}),
        json!({"type": "eq", "left": c, "right": {"type": "literal", "value": 1, "data-type": 1}}),
        json!({"type": "eq", "left": c, "right": {"type": "literal", "value": 1, "unit": "s"}}),
        json!({"type": "eq", "left": c, "right": 1, "case-sensitive": false}),
        json!({"type": "in", "child": c}),
        json!({"type": "in", "child": c, "values": 1}),
        json!({"type": "in", "child": c, "values": [1, null]}),
        json!({"type": "in", "child": c, "values": {"type": "literals", "values": [1]}}),
    ] {
        assert!(filter(v.clone()).is_err(), "{v}");
    }
}

#[test]
fn a_filter_nested_too_deeply_is_refused() {
    let nested = |n: usize| (0..n).fold(json!(false), |v, _| json!({"type": "not", "child": v}));
    assert!(filter(nested(super::MAX_DEPTH - 1)).is_ok());
    assert!(filter(nested(super::MAX_DEPTH)).is_err());
}

#[test]
fn debug_and_errors_show_nothing_of_the_restrictions() {
    let r = read(&json!({
        "required-column-projections": [{"field-id": 4711, "action": "show-last-4"}],
        "required-row-filter": {
            "type": "eq", "left": {"type": "reference", "id": 4712}, "right": "hidden-region",
        },
    }))
    .unwrap();
    let shown = format!("{r:?}");
    for part in ["471", "show-last-4", "ShowLast4", "hidden-region"] {
        assert!(!shown.contains(part), "{shown}");
    }
    let e = read(&json!({"secret-rule": 1})).unwrap_err();
    assert!(!format!("{e} {e:?}").contains("secret-rule"));
}
