// SPDX-License-Identifier: Apache-2.0
//! The rows of `system.capabilities`: what this build is, the stored formats it reads and writes, the
//! API surfaces a host serves and the cargo features of the running binary.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock, PoisonError};

use super::SCHEMA_VERSION;

/// The cargo features this build was made with and whether each is on, set
/// once by the binary (the library cannot see its dependents' features).
static BUILD_FEATURES: OnceLock<Vec<(String, bool)>> = OnceLock::new();

/// Records the cargo features of the running binary for
/// `system.capabilities`: `(name, enabled)` for every feature that can be
/// switched. The first call wins; later calls change nothing.
pub fn register_build_features(features: &[(&str, bool)]) {
    let owned = features
        .iter()
        .map(|(name, on)| ((*name).to_owned(), *on))
        .collect();
    let _ = BUILD_FEATURES.set(owned);
}

/// The API surfaces a host serves, `name -> (value, detail)`, for the `surface` rows of
/// `system.capabilities` (`admin.v1` with its revision, P3-T066).
static SURFACES: Mutex<BTreeMap<String, (String, String)>> = Mutex::new(BTreeMap::new());

/// Records an API surface the host serves as a `("surface", name, value, detail)` row of
/// `system.capabilities`. A later call for the same name replaces the row.
pub fn register_surface(name: &str, value: &str, detail: &str) {
    SURFACES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.to_owned(), (value.to_owned(), detail.to_owned()));
}

/// The rows of `system.capabilities` as `[kind, name, value, detail]`, the same rows a query of the
/// table returns (`GetCapabilities` of the admin API answers with them).
#[must_use]
pub fn capabilities() -> Vec<[String; 4]> {
    capability_rows()
}

/// The rows of `system.capabilities`: `(kind, name, value, detail)`.
pub(super) fn capability_rows() -> Vec<[String; 4]> {
    let row = |kind: &str, name: &str, value: &str, detail: &str| {
        [
            kind.to_owned(),
            name.to_owned(),
            value.to_owned(),
            detail.to_owned(),
        ]
    };
    let state = |on: bool| if on { "enabled" } else { "disabled" };
    let mut rows = vec![
        row("build", "engine", "krishiv", env!("CARGO_PKG_VERSION")),
        row(
            "build",
            "version",
            env!("CARGO_PKG_VERSION"),
            concat!(
                env!("CARGO_PKG_VERSION_MAJOR"),
                ".",
                env!("CARGO_PKG_VERSION_MINOR")
            ),
        ),
        row("build", "spark_versions", "3.5,4.0,4.1,4.2,4.3", ""),
        row("surface", "system_tables", SCHEMA_VERSION, ""),
        row("surface", "agent_result", "1", ""),
        row("feature", "cloud", state(cfg!(feature = "cloud")), ""),
    ];
    rows.extend(
        stored_formats()
            .into_iter()
            .map(|(name, written, detail)| row("format", name, &written, &detail)),
    );
    rows.extend(
        krishiv_plan_codec::Feature::ALL
            .iter()
            .map(|f| row("plan_feature", f.id(), "supported", "")),
    );
    for (name, (value, detail)) in SURFACES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
    {
        rows.push(row("surface", name, value, detail));
    }
    if let Some(features) = BUILD_FEATURES.get() {
        let mut sorted: Vec<&(String, bool)> = features.iter().collect();
        sorted.sort();
        rows.extend(
            sorted
                .into_iter()
                .filter(|(name, _)| name != "cloud")
                .map(|(name, on)| row("feature", name, state(*on), "")),
        );
    }
    rows
}

/// The stored formats this build reads and writes: `(name, version written, detail)`, where the detail
/// is `reads=<oldest>-<newest>` and, for plans, the wire epoch. A format of a crate this one does not
/// link (checkpoints and streaming state) has no row: nothing here reads or writes it.
fn stored_formats() -> Vec<(&'static str, String, String)> {
    let events = crate::events::SCHEMA_VERSION;
    vec![
        (
            "plan",
            krishiv_plan_codec::FORMAT_VERSION.to_string(),
            format!(
                "reads=1-{};epoch={}",
                krishiv_plan_codec::FORMAT_VERSION,
                krishiv_plan_codec::EPOCH
            ),
        ),
        (
            "grants",
            crate::grants::FORMAT_VERSION.to_string(),
            format!("reads=1-{}", crate::grants::FORMAT_VERSION),
        ),
        (
            "query_history",
            crate::profile_history::SCHEMA_VERSION.to_string(),
            format!("reads=1-{}", crate::profile_history::SCHEMA_VERSION),
        ),
        (
            "query_events",
            format!("{}.{}", events.major, events.minor),
            "write only".to_owned(),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_registered_surface_is_a_capability_row() {
        register_surface("test.surface", "7", "preview");
        let rows = capabilities();
        assert!(rows.iter().any(|r| r[0] == "surface"
            && r[1] == "test.surface"
            && r[2] == "7"
            && r[3] == "preview"));
        register_surface("test.surface", "8", "");
        let rows = capabilities();
        let ours: Vec<_> = rows.iter().filter(|r| r[1] == "test.surface").collect();
        assert_eq!(ours.len(), 1, "a later call replaces the row");
        assert_eq!(ours[0][2], "8");
    }

    #[test]
    fn the_version_is_exact_and_names_its_line() {
        let rows = capabilities();
        let version = rows
            .iter()
            .find(|r| r[0] == "build" && r[1] == "version")
            .unwrap();
        assert_eq!(version[2], env!("CARGO_PKG_VERSION"));
        assert!(version[2].starts_with(&format!("{}.", version[3])));
        assert_eq!(version[3].split('.').count(), 2, "{version:?}");
    }

    #[test]
    fn every_stored_format_and_plan_feature_has_one_row() {
        let rows = capabilities();
        let of =
            |kind: &str| -> Vec<&[String; 4]> { rows.iter().filter(|r| r[0] == kind).collect() };
        let names: Vec<&str> = of("format").iter().map(|r| r[1].as_str()).collect();
        assert_eq!(names, ["plan", "grants", "query_history", "query_events"]);
        let plan = of("format")[0];
        assert_eq!(plan[2], krishiv_plan_codec::FORMAT_VERSION.to_string());
        assert_eq!(
            plan[3],
            format!(
                "reads=1-{};epoch={}",
                krishiv_plan_codec::FORMAT_VERSION,
                krishiv_plan_codec::EPOCH
            )
        );
        let ids: Vec<&str> = of("plan_feature").iter().map(|r| r[1].as_str()).collect();
        let all: Vec<&str> = krishiv_plan_codec::Feature::ALL
            .iter()
            .map(|f| f.id())
            .collect();
        assert_eq!(ids, all);
    }

    #[test]
    fn registered_build_features_are_feature_rows() {
        // The first registration of the process wins, so the rows are checked by shape: a
        // feature row has a name and "enabled" or "disabled".
        register_build_features(&[("zz_feature_on", true), ("zz_feature_off", false)]);
        let rows = capabilities();
        let features: Vec<&[String; 4]> = rows.iter().filter(|r| r[0] == "feature").collect();
        assert!(features.len() >= 2, "{features:?}");
        assert!(
            features
                .iter()
                .all(|r| r[2] == "enabled" || r[2] == "disabled")
        );
    }
}
