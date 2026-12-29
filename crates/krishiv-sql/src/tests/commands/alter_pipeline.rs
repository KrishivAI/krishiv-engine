// SPDX-License-Identifier: Apache-2.0
//! Parser unit test for `ALTER PIPELINE name OWNER TO owner`.

use super::*;

#[test]
fn alter_pipeline_owner_names_a_user_or_a_service() {
    for (text, name, service, owner) in [
        ("ALTER PIPELINE p OWNER TO heir", "p", false, "heir"),
        (
            "alter pipeline a.b owner to USER:heir",
            "a.b",
            false,
            "heir",
        ),
        (
            "ALTER PIPELINE p OWNER TO SERVICE:`etl-bot`",
            "p",
            true,
            "etl-bot",
        ),
        ("ALTER PIPELINE p OWNER TO user", "p", false, "user"),
    ] {
        let crate::ast::Statement::AlterPipeline(a) =
            crate::parse_statement(text, &ParserOptions::default()).unwrap()
        else {
            panic!("not ALTER PIPELINE: {text}");
        };
        assert_eq!(
            (a.name.as_str(), a.service, a.owner.as_str()),
            (name, service, owner)
        );
    }
    assert!(
        crate::parse_statement("ALTER PIPELINE p OWNER TO", &ParserOptions::default()).is_err()
    );
}
