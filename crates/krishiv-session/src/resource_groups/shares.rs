// SPDX-License-Identifier: Apache-2.0
//! The slot shares of a group file: `minShare`, `maxShare` and `keepIdleShare`. They divide the
//! task slots of a cluster, so a server of one process checks them and does nothing else.

use krishiv_common::error::KrishivError;
use serde_json::Value;

use super::config::invalid;

/// The keys, as `config.rs` allows them in a group.
pub(super) const KEYS: [&str; 3] = ["minShare", "maxShare", "keepIdleShare"];

/// All slots of a cluster, in parts small enough that a percentage of a percentage is exact down
/// to six levels of groups.
const ALL: u128 = 1_000_000_000_000;

/// What the shares of a group's subgroups are parts of. `None`: a value above was refused, so
/// checks against it would only repeat that error.
#[derive(Clone, Copy)]
struct Parent {
    min: Option<u128>,
    max: Option<u128>,
}

/// Every problem of the shares in `roots`, the value of `rootGroups`.
pub(super) fn problems(roots: &[Value]) -> Vec<KrishivError> {
    let mut errors = Vec::new();
    let all = Parent {
        min: Some(ALL),
        max: Some(ALL),
    };
    let mut used = false;
    siblings(roots, "rootGroups", all, &mut used, &mut errors);
    if used && errors.is_empty() {
        tracing::warn!(
            "minShare, maxShare and keepIdleShare of the resource group file have no effect: \
             they divide the task slots of a cluster, and this server is one process"
        );
    }
    errors
}

fn siblings(
    groups: &[Value],
    at: &str,
    parent: Parent,
    used: &mut bool,
    errors: &mut Vec<KrishivError>,
) {
    let mut sum = 0;
    for (i, g) in groups.iter().enumerate() {
        let at = format!("{at}[{i}]");
        let mut read = |key: &str, default: u8| match g.get(key) {
            None => Some(default),
            Some(v) => {
                *used = true;
                let share = percent(v);
                if share.is_none() {
                    errors.push(invalid(
                        &format!("{at}.{key}"),
                        "expected a percentage from \"0%\" to \"100%\"",
                    ));
                }
                share
            }
        };
        let (min, max, keep) = (
            read("minShare", 0),
            read("maxShare", 100),
            read("keepIdleShare", 0),
        );
        sum += u64::from(min.unwrap_or(0));
        let of = |whole: Option<u128>, share: Option<u8>| Some(whole? * u128::from(share?) / 100);
        let own = Parent {
            min: of(parent.min, min),
            max: of(parent.max, max),
        };
        let mut refuse = |key: &str, reason: &str| {
            errors.push(invalid(&format!("{at}.{key}"), reason));
        };
        if max == Some(0) {
            refuse("maxShare", "must be at least 1%");
        } else if parent.min == Some(0) && min.is_some_and(|m| m > 0) {
            refuse(
                "minShare",
                "is a share of the parent's minShare, and the parent has none",
            );
        } else if own.min.zip(own.max).is_some_and(|(min, max)| min > max) {
            refuse("minShare", "is more slots than maxShare allows");
        }
        if keep.zip(min).is_some_and(|(keep, min)| keep > min) {
            refuse("keepIdleShare", "must not be above minShare");
        }
        if let Some(subs) = g.get("subGroups").and_then(Value::as_array) {
            siblings(subs, &format!("{at}.subGroups"), own, used, errors);
        }
    }
    if sum > 100 {
        errors.push(invalid(
            at,
            format!("the minShare of these groups add up to {sum}%, more than 100%"),
        ));
    }
}

/// `"NN%"`, a whole number up to 100.
fn percent(v: &Value) -> Option<u8> {
    let digits = v.as_str()?.strip_suffix('%')?.trim();
    digits.parse().ok().filter(|p| *p <= 100)
}
