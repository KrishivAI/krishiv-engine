// SPDX-License-Identifier: Apache-2.0
//! The rows of `system.capabilities`: what this build is, the stored formats it writes and reads,
//! the API surfaces a host serves and the cargo features of the running binary.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock, PoisonError};

use krishiv_exec::profile::{PROFILE_MINOR, PROFILE_VERSION};
use krishiv_plan_codec as plan;

use super::SCHEMA_VERSION;
use crate::profile::VERBOSE_VERSION;
use crate::{events, grants, profile_history};

/// The version of this build, exactly as released.
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The earliest version this build replaces with no change of a default or of a documented
/// behaviour. It is this build's own version until the rule for patch releases is decided: a wider
/// claim here would let an operator skip checks that are still needed.
const REPLACES_SINCE: &str = VERSION;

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

/// The administrator views the host answers, `name -> (value, detail)`.
static CONSOLE_VIEWS: Mutex<BTreeMap<String, (String, String)>> = Mutex::new(BTreeMap::new());

/// Records an administrator view the host answers (`query.plan`, `advice.partition`) as a
/// `("console", name, value, detail)` row of `system.capabilities`, so a console in front of several
/// engine versions shows only what each one has. A later call for the same name replaces the row.
pub fn register_console_view(name: &str, value: &str, detail: &str) {
    CONSOLE_VIEWS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.to_owned(), (value.to_owned(), detail.to_owned()));
}

/// The stored formats registered by a host, `name -> (written version, detail)`.
static FORMATS: Mutex<BTreeMap<String, (String, String)>> = Mutex::new(BTreeMap::new());

/// Records a stored format of a crate the session does not link (a catalog file, a checkpoint) as a
/// `("format", name, written, detail)` row of `system.capabilities`. `written` is the version this
/// build writes; `detail` is `reads=<oldest>-<newest>`, the versions it reads. A later call for the
/// same name replaces the row.
pub fn register_format(name: &str, written: &str, detail: &str) {
    FORMATS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(name.to_owned(), (written.to_owned(), detail.to_owned()));
}

/// The stored formats of the crates the session links, and those a host registered: `(name, written
/// version, detail)` ordered by name. Every version comes from the constant its writer uses, so a
/// format change cannot leave the report behind.
fn formats() -> BTreeMap<String, (String, String)> {
    let mut all = FORMATS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let reads = |oldest: u64, newest: u64| format!("reads={oldest}-{newest}");
    let features: Vec<&str> = plan::Feature::ALL.iter().map(|f| f.id()).collect();
    let history = u64::from(profile_history::SCHEMA_VERSION);
    let event = events::SCHEMA_VERSION;
    let linked = [
        // Written for consumers outside the engine, which reads neither back.
        (
            "event",
            format!("{}.{}", event.major, event.minor),
            String::new(),
        ),
        (
            "explain_verbose",
            VERBOSE_VERSION.to_string(),
            reads(VERBOSE_VERSION, VERBOSE_VERSION),
        ),
        (
            "grants",
            grants::FORMAT_VERSION.to_string(),
            reads(1, grants::FORMAT_VERSION),
        ),
        // Epoch 0 is the numbering before named features; a plan is readable when this build
        // knows every feature it names.
        (
            "plan",
            plan::FORMAT_VERSION.to_string(),
            format!("epoch={};reads_epochs=0-{}", plan::EPOCH, plan::EPOCH),
        ),
        (
            "plan_features",
            features.len().to_string(),
            features.join(","),
        ),
        ("query_history", history.to_string(), reads(1, history)),
        (
            "query_profile",
            format!("{PROFILE_VERSION}.{PROFILE_MINOR}"),
            reads(PROFILE_VERSION, PROFILE_VERSION),
        ),
    ];
    all.extend(linked.map(|(name, written, detail)| (name.to_owned(), (written, detail))));
    all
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
        row("build", "engine", "krishiv", VERSION),
        row("build", "replaces_since", REPLACES_SINCE, ""),
        row("build", "spark_versions", "3.5,4.0,4.1,4.2,4.3", ""),
        row("build", "version", VERSION, ""),
        row("surface", "system_tables", SCHEMA_VERSION, ""),
        row("surface", "agent_result", "1", ""),
        row("feature", "cloud", state(cfg!(feature = "cloud")), ""),
    ];
    for (name, (value, detail)) in SURFACES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
    {
        rows.push(row("surface", name, value, detail));
    }
    for (name, (value, detail)) in CONSOLE_VIEWS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
    {
        rows.push(row("console", name, value, detail));
    }
    for (name, (written, detail)) in formats() {
        rows.push(row("format", &name, &written, &detail));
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

    fn find(kind: &str, name: &str) -> [String; 4] {
        let mut rows = capabilities();
        rows.retain(|r| r[0] == kind && r[1] == name);
        assert_eq!(rows.len(), 1, "{kind} {name}: {rows:?}");
        rows.remove(0)
    }

    #[test]
    fn a_registered_console_view_is_a_row_of_its_own_kind() {
        register_console_view("test.view", "1", "");
        register_console_view("test.view", "2", "");
        assert_eq!(find("console", "test.view")[2], "2");
    }

    #[test]
    fn the_build_reports_an_exact_version() {
        assert_eq!(find("build", "version")[2], env!("CARGO_PKG_VERSION"));
        assert_eq!(find("build", "engine")[3], find("build", "version")[2]);
    }

    #[test]
    fn a_build_replaces_only_versions_of_its_own_minor_line() {
        let parts = |v: &str| -> Vec<u64> {
            let release = v.split(['-', '+']).next().unwrap_or(v);
            release.split('.').map(|p| p.parse().unwrap()).collect()
        };
        let (own, since) = (
            parts(&find("build", "version")[2]),
            parts(&find("build", "replaces_since")[2]),
        );
        assert_eq!((own.len(), since.len()), (3, 3));
        assert_eq!(own[..2], since[..2], "a minor release may change defaults");
        assert!(since[2] <= own[2]);
    }

    #[test]
    fn stored_formats_are_reported_with_what_this_build_reads() {
        // Literals on purpose: a format change must be seen here and in the documentation.
        for (name, written, detail) in [
            ("event", "1.10", ""),
            ("explain_verbose", "1", "reads=1-1"),
            ("grants", "1", "reads=1-1"),
            ("plan", "5", "epoch=1;reads_epochs=0-1"),
            ("query_history", "1", "reads=1-1"),
            ("query_profile", "1.11", "reads=1-1"),
        ] {
            let row = find("format", name);
            assert_eq!(
                (row[2].as_str(), row[3].as_str()),
                (written, detail),
                "{name}"
            );
        }
    }

    #[test]
    fn every_plan_feature_is_listed_once() {
        let row = find("format", "plan_features");
        let ids: Vec<&str> = row[3].split(',').collect();
        let known: Vec<&str> = plan::Feature::ALL.iter().map(|f| f.id()).collect();
        assert_eq!(ids, known, "an id holding a comma would split");
        assert_eq!(row[2], known.len().to_string());
    }

    #[test]
    fn a_registered_format_is_a_capability_row() {
        register_format("test_format", "1", "reads=1-1");
        register_format("test_format", "2", "reads=1-2");
        let row = find("format", "test_format");
        assert_eq!((row[2].as_str(), row[3].as_str()), ("2", "reads=1-2"));
        // A host cannot misreport a format the session itself writes.
        register_format("grants", "99", "");
        assert_eq!(find("format", "grants")[2], "1");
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
