// SPDX-License-Identifier: Apache-2.0
//! `APPROX_NEAREST` sent as a Connect `Hint` relation plans as the SQL hint (ADR 0047).

use super::*;

#[test]
fn approx_nearest_plans_as_the_sql_hint() {
    let rel = |parameters| {
        relation(RelType::Hint(Box::new(pb::Hint {
            input: star_input(),
            name: "approx_nearest".into(),
            parameters,
        })))
    };
    let (translated, parsed) = plans(
        &rel(vec![attr("t")]),
        "SELECT /*+ approx_nearest(t) */ * FROM t",
    );
    assert_eq!(translated, parsed);
    let (translated, parsed) = plans(
        &rel(vec![attr("t"), lit(LiteralType::Integer(1))]),
        "SELECT /*+ approx_nearest(t, 1) */ * FROM t",
    );
    assert_eq!(translated, parsed);
}
