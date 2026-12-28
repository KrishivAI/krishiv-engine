// SPDX-License-Identifier: Apache-2.0

//! A key that the profile's Spark does not know takes any text at session creation too.

use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

#[test]
fn spark_35_takes_any_text_for_the_pipe_syntax_key() {
    let key = "spark.sql.operatorPipeSyntaxEnabled";
    let build = |profile| {
        Session::builder()
            .profile(profile)
            .config(key, "abc")
            .build()
    };
    assert!(build(SparkProfile::V3_5).is_ok());
    assert!(build(SparkProfile::V4_2).is_err());
}
