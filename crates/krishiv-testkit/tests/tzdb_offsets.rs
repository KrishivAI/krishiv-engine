// SPDX-License-Identifier: Apache-2.0
//! The bundled time zone data against the JVMs of the Spark images (audit F-02, ADR 0009):
//! `tests/fixtures/spark-<version>/tzdb-offsets.json` holds, for every zone id the JVM of that
//! image knows, the offset `from_utc_timestamp` gives at the 15th of each month of 2026 and 2027
//! (`tests/scripts/gen_tzdb_goldens.py`). Krishiv ships one set of rules (jiff's bundle) for every
//! Spark profile, so the zones whose rules changed after an image's JVM was built differ from that
//! Spark version. This test pins the list per version: a jiff-tzdb update or a new fixture that
//! changes it fails here, and `docs/concepts/known-differences.md` ("Time zone rules newer than
//! Spark's") is updated with it.
#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use krishiv_kernels::cast::TimeZoneRules;
use krishiv_testkit::kernel_eval::JiffZone;
use serde_json::Value;

type R = Result<(), Box<dyn std::error::Error>>;

/// Zones whose rules in the JVMs of the Spark 4.0.0, 4.1.0 and 4.2.0 images are older than the
/// bundle's: British Columbia, Alberta and Manitoba's zones and Morocco's.
const OLDER_JVM: &[&str] = &[
    "Africa/Casablanca",
    "Africa/El_Aaiun",
    "America/Edmonton",
    "America/Inuvik",
    "America/Rainy_River",
    "America/Vancouver",
    "America/Winnipeg",
    "America/Yellowknife",
    "Canada/Central",
    "Canada/Mountain",
    "Canada/Pacific",
];

/// Zones whose rules are newer in the bundle (IANA 2026f) than in the JVM of every image: Cuba stays
/// on UTC-4 in the winter of 2026 to 2027.
const OLDER_IN_EVERY_IMAGE: &[&str] = &["America/Havana", "Cuba"];

/// Zone ids only the JVM has (`java.time`'s `SystemV/` aliases; not in the IANA data).
const JVM_ONLY: &[&str] = &[
    "SystemV/AST4",
    "SystemV/AST4ADT",
    "SystemV/CST6",
    "SystemV/CST6CDT",
    "SystemV/EST5",
    "SystemV/EST5EDT",
    "SystemV/HST10",
    "SystemV/MST7",
    "SystemV/MST7MDT",
    "SystemV/PST8",
    "SystemV/PST8PDT",
    "SystemV/YST9",
    "SystemV/YST9YDT",
];

/// Differing zones, the count of zones compared and the zones Krishiv does not know.
type Differing = (BTreeSet<String>, usize, Vec<String>);

/// The zones of `version`'s fixture whose offsets differ from Krishiv's, and how many zones were
/// compared and how many Krishiv does not know.
fn differing(version: &str) -> Result<Differing, Box<dyn std::error::Error>> {
    let path =
        krishiv_testkit::tests_dir().join(format!("fixtures/spark-{version}/tzdb-offsets.json"));
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path)?)?;
    assert_eq!(fixture["spark_version"], version);
    let instants: Vec<i64> = serde_json::from_value(fixture["instants"].clone())?;
    let (mut differ, mut compared, mut unknown) = (BTreeSet::new(), 0, Vec::new());
    for (name, offsets) in fixture["zones"].as_object().ok_or("zones")? {
        let want: Vec<i32> = serde_json::from_value(offsets.clone())?;
        let Some(zone) = JiffZone::new(name) else {
            unknown.push(name.clone());
            continue;
        };
        compared += 1;
        let got: Vec<i32> = instants.iter().map(|&at| zone.offset_at_utc(at)).collect();
        if got != want {
            differ.insert(name.clone());
        }
    }
    Ok((differ, compared, unknown))
}

fn names(zones: &[&str]) -> BTreeSet<String> {
    zones.iter().map(|&z| z.to_owned()).collect()
}

#[test]
fn zones_differ_from_each_spark_version_only_where_listed() -> R {
    for (version, want) in [
        ("4.0.0", OLDER_JVM),
        ("4.1.0", OLDER_JVM),
        ("4.2.0", OLDER_JVM),
        ("4.3.0", &[]),
    ] {
        let (differ, compared, unknown) = differing(version)?;
        assert!(compared >= 590, "{version}: {compared} zones compared");
        assert_eq!(unknown, JVM_ONLY, "{version}: zones Krishiv does not know");
        let want = &names(want) | &names(OLDER_IN_EVERY_IMAGE);
        assert_eq!(differ, want, "{version}");
    }
    Ok(())
}

/// Spark resolves the JVM-only ids; Krishiv refuses them (known differences, same section).
#[test]
fn the_jvm_only_zone_ids_are_refused() {
    for name in JVM_ONLY {
        let err = krishiv_kernels::datetime::resolve_zone(name)
            .err()
            .map(|e| e.error_class());
        assert_eq!(
            err,
            Some(krishiv_common::error::ErrorClass::InvalidTimezone),
            "{name}"
        );
    }
}

/// The audit's instant, 2026-12-21 12:00 UTC: Krishiv's local hour, which is Spark 4.3.0's.
#[test]
fn the_audited_zones_have_the_newer_rules() -> R {
    let at = 1_797_854_400;
    for (name, hours) in [
        ("America/Vancouver", -7),
        ("America/Edmonton", -6),
        ("Africa/Casablanca", 0),
        ("America/Bogota", -5),
        ("America/New_York", -5),
    ] {
        let zone = JiffZone::new(name).ok_or("zone")?;
        assert_eq!(zone.offset_at_utc(at), hours * 3600, "{name}");
    }
    Ok(())
}
