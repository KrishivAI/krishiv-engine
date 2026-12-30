// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.optimizer.topNBelowProject` switch (kept out of `tests.rs`, which is at its size cap).

use super::*;

#[test]
fn topn_below_project_defaults_on_and_parses() {
    let key = "krishiv.optimizer.topNBelowProject";
    let mut c = Config::new();
    let read = |c: &Config| c.get(&TOPN_BELOW_PROJECT).and_then(ConfigValue::as_bool);
    assert_eq!(read(&c), Some(true));
    c.set(key, "false").unwrap();
    assert_eq!(read(&c), Some(false));
    assert!(c.set(key, "maybe").is_err());
}
