// SPDX-License-Identifier: Apache-2.0
//! Each Spark profile resolves exactly the function names of its release line (matrix part C): the names the
//! registry knows under a profile (implemented or listed as unsupported) are the `SHOW FUNCTIONS` of that line's
//! newest supported patch, from its committed function matrix (a real server's run). A function tagged with the
//! wrong release line resolves under a profile whose Spark has no such function (or the other way round), so
//! `hmac(..)` under the 4.2 profile would not be the `UNRESOLVED_ROUTINE` Spark 4.2.1 raises.
#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use krishiv_functions::registry::{Lookup, builtins, is_grammar_only, is_krishiv_only};
use krishiv_functions::signature::SparkProfile;
use krishiv_testkit::fn_matrix::FnMatrix;

/// Each profile and the patch whose matrix it is held to (`tests/scripts/gen_function_registry.py`
/// `SINCE_MATRICES`).
const PROFILES: [(SparkProfile, &str); 5] = [
    (SparkProfile::V3_5, "3.5.9"),
    (SparkProfile::V4_0, "4.0.5"),
    (SparkProfile::V4_1, "4.1.4"),
    (SparkProfile::V4_2, "4.2.1"),
    (SparkProfile::V4_3, "4.3.0"),
];

#[test]
fn every_profile_resolves_the_functions_of_its_spark_release() {
    let registry = builtins();
    for (profile, version) in PROFILES {
        let matrix = FnMatrix::load(
            krishiv_testkit::tests_dir().join(format!("fixtures/spark-{version}/function-matrix")),
        )
        .unwrap_or_else(|e| panic!("{version}: {e}"));
        let spark: BTreeSet<&str> = matrix.show_functions.iter().map(String::as_str).collect();
        let unknown: Vec<&str> = spark
            .iter()
            .copied()
            .filter(|f| matches!(registry.lookup(f, profile), Lookup::NotFound))
            .collect();
        assert!(
            unknown.is_empty(),
            "{profile:?}: Spark {version} has {unknown:?}, the registry does not know them under this profile"
        );
        // Implemented names and catalog-only ones (`KnownUnsupported`), both held to `SHOW FUNCTIONS`; Krishiv's
        // own names are left out: internal rewrites (`__*`) and grammar-only forms Spark parses but does not list.
        let names: BTreeSet<&str> = registry
            .functions()
            .iter()
            .map(|d| d.name)
            .chain(registry.spark_function_names())
            .collect();
        let extra: Vec<&str> = names
            .into_iter()
            .filter(|n| {
                !matches!(registry.lookup(n, profile), Lookup::NotFound)
                    && !spark.contains(n)
                    && !n.starts_with("__")
                    && !is_grammar_only(n)
                    && !is_krishiv_only(n)
            })
            .collect();
        assert!(
            extra.is_empty(),
            "{profile:?}: {extra:?} resolve, Spark {version} has no such function"
        );
    }
}
