// SPDX-License-Identifier: Apache-2.0
//! `Debug` of the values a connector fills with its own bytes shows lengths only, and of its
//! options the keys only.

use krishiv_connector_sdk::{
    CommitMessage, OptionValue, Options, Partition, PushdownResult, ReadTask, ScanPlan,
    ScanRequest, WriteHandle,
};

#[test]
fn options_print_keys_only() {
    let mut options = Options::new();
    options.insert("Memo", OptionValue::Plain("CANARY".to_owned()));
    let text = format!("{options:?}");
    assert!(!text.contains("CANARY"), "{text}");
    assert!(text.contains("memo"), "{text}");
}

#[test]
fn connector_bytes_are_never_printed() {
    let canary = || vec![0xC7_u8; 3];
    let mut pushdown = PushdownResult::unsupported(1);
    pushdown.state = canary();
    let request = ScanRequest::new(None, None, canary());
    let partition = Partition::new(canary());
    let plan = ScanPlan::new(vec![partition.clone()], true).with_shared(canary());
    let shared = canary();
    let task = ReadTask::new(&request, &shared, &partition);
    let text = format!(
        "{pushdown:?} {request:?} {partition:?} {plan:?} {task:?} {:?} {:?}",
        WriteHandle::new(canary()),
        CommitMessage::new(canary())
    );
    assert!(!text.contains("199"), "{text}");
    assert!(text.contains("3 bytes"), "{text}");
}
