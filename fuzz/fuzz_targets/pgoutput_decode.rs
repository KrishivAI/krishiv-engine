// SPDX-License-Identifier: Apache-2.0
//! The bytes a Postgres server sends on a replication stream (P4-T021): the `CopyData` body, the `pgoutput`
//! message inside it, and the same bytes read as a bare `pgoutput` message. Every input must give a message
//! or an error, never a panic, and memory stays bounded by the input. Seeds: the messages of
//! `crates/krishiv-connectors-cdc/tests/data/pgoutput-*.txt`.
#![no_main]

use bytes::Bytes;
use krishiv_connectors_cdc::postgres::frame::ServerFrame;
use krishiv_connectors_cdc::postgres::pgoutput::Message;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let data = Bytes::copy_from_slice(data);
    if let Ok(ServerFrame::Data { payload, .. }) = ServerFrame::decode(data.clone()) {
        let _ = Message::decode(payload);
    }
    let _ = Message::decode(data);
});
