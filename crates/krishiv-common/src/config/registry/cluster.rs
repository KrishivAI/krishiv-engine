// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.cluster.*` entries: the connections between the nodes of a
//! cluster and their HTTP/2 settings. All are fixed when a node starts; the
//! client ports (Spark Connect, Flight SQL) have settings of their own.

use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

const KIB: u64 = 1024;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &CLUSTER_ALLOW_INSECURE,
    &CLUSTER_CONNECTIONS_PER_PEER,
    &CLUSTER_CONNECTIONS_IDLE_TIMEOUT,
    &CLUSTER_HTTP2_MAX_CONCURRENT_STREAMS,
    &CLUSTER_HTTP2_STREAM_WINDOW,
    &CLUSTER_HTTP2_CONNECTION_WINDOW,
    &CLUSTER_HTTP2_MAX_FRAME_SIZE,
    &CLUSTER_HTTP2_MAX_HEADER_LIST_SIZE,
    &CLUSTER_HTTP2_PENDING_ACCEPT_RESETS,
    &CLUSTER_HTTP2_LOCAL_ERROR_RESETS,
    &CLUSTER_HTTP2_KEEP_ALIVE_INTERVAL,
    &CLUSTER_HTTP2_KEEP_ALIVE_TIMEOUT,
];

const fn startup(
    key: &'static str,
    value_type: ValueType,
    default: ConfigValue,
    doc: &'static str,
) -> ConfigEntry {
    ConfigEntry {
        key,
        group: ConfigGroup::General,
        value_type,
        default: Some(default),
        doc,
        scope: Scope::Cluster,
        settable_by: SettableBy::Startup,
        version_added: "0.5.0",
        spark_alias: None,
    }
}

/// Whether a node port may be open without authentication.
pub static CLUSTER_ALLOW_INSECURE: ConfigEntry = ConfigEntry {
    key: "krishiv.cluster.allowInsecure",
    group: ConfigGroup::Security,
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether the ports between nodes may listen on an address other than loopback although \
          nodes cannot prove who they are. Whoever reaches such a port can run plans with the \
          node's credentials. Off, such an address is refused at the start; on, every start logs a \
          warning.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.5.0",
    spark_alias: None,
};

/// Data connections a node opens to each other node.
pub static CLUSTER_CONNECTIONS_PER_PEER: ConfigEntry = startup(
    "krishiv.cluster.connections.perPeer",
    ValueType::PositiveInt,
    ConfigValue::Int(1),
    "The most connections a node opens to each other node for exchange data. Streams share them; a \
     new connection is opened only when a stream needs one and fewer than this many are open.",
);

/// How long a data connection without a stream stays open.
pub static CLUSTER_CONNECTIONS_IDLE_TIMEOUT: ConfigEntry = startup(
    "krishiv.cluster.connections.idleTimeout",
    ValueType::Duration,
    ConfigValue::Duration(Duration::from_mins(1)),
    "How long a connection between nodes stays open without a stream. A connection with an open \
     stream is never closed for being idle, also when that stream is waiting.",
);

/// Streams a node accepts per connection.
pub static CLUSTER_HTTP2_MAX_CONCURRENT_STREAMS: ConfigEntry = startup(
    "krishiv.cluster.http2.maxConcurrentStreams",
    ValueType::PositiveInt,
    ConfigValue::Int(1024),
    "The most streams a node accepts at once on one connection from another node. A stream over the \
     limit waits.",
);

/// The HTTP/2 stream window between nodes.
pub static CLUSTER_HTTP2_STREAM_WINDOW: ConfigEntry = startup(
    "krishiv.cluster.http2.streamWindow",
    ValueType::Size,
    ConfigValue::Size(8 * MIB),
    "The HTTP/2 flow-control window of one stream between nodes: 64 KiB to 2 GiB - 1. Memory is \
     limited by the credit a reader grants, not by this window.",
);

/// The HTTP/2 connection window between nodes.
pub static CLUSTER_HTTP2_CONNECTION_WINDOW: ConfigEntry = startup(
    "krishiv.cluster.http2.connectionWindow",
    ValueType::Size,
    ConfigValue::Size(64 * MIB),
    "The HTTP/2 flow-control window of one connection between nodes, shared by its streams: at \
     least `krishiv.cluster.http2.streamWindow`, at most 2 GiB - 1.",
);

/// The largest HTTP/2 frame between nodes.
pub static CLUSTER_HTTP2_MAX_FRAME_SIZE: ConfigEntry = startup(
    "krishiv.cluster.http2.maxFrameSize",
    ValueType::Size,
    ConfigValue::Size(256 * KIB),
    "The largest HTTP/2 frame a node accepts from another node: 16 KiB to 16 MiB - 1.",
);

/// The largest HTTP/2 header list between nodes.
pub static CLUSTER_HTTP2_MAX_HEADER_LIST_SIZE: ConfigEntry = startup(
    "krishiv.cluster.http2.maxHeaderListSize",
    ValueType::Size,
    ConfigValue::Size(16 * KIB),
    "The largest header list a node accepts with a request or an answer of another node.",
);

/// Streams reset before they were accepted.
pub static CLUSTER_HTTP2_PENDING_ACCEPT_RESETS: ConfigEntry = startup(
    "krishiv.cluster.http2.pendingAcceptResets",
    ValueType::PositiveInt,
    ConfigValue::Int(1024),
    "How many streams another node may reset before this node has accepted them. Over the limit the \
     whole connection ends.",
);

/// Streams this node reset because of a peer's error.
pub static CLUSTER_HTTP2_LOCAL_ERROR_RESETS: ConfigEntry = startup(
    "krishiv.cluster.http2.localErrorResets",
    ValueType::PositiveInt,
    ConfigValue::Int(1024),
    "How many streams of one connection this node may reset because of errors of the other node. \
     Over the limit the whole connection ends.",
);

/// How often a client pings a node it has a stream to.
pub static CLUSTER_HTTP2_KEEP_ALIVE_INTERVAL: ConfigEntry = startup(
    "krishiv.cluster.http2.keepAlive.interval",
    ValueType::Duration,
    ConfigValue::Duration(Duration::from_secs(10)),
    "How often a node pings another node it has an open stream to. A connection without a stream is \
     not pinged.",
);

/// How long a ping may stay without an answer.
pub static CLUSTER_HTTP2_KEEP_ALIVE_TIMEOUT: ConfigEntry = startup(
    "krishiv.cluster.http2.keepAlive.timeout",
    ValueType::Duration,
    ConfigValue::Duration(Duration::from_secs(10)),
    "How long a ping to another node may stay without an answer before the connection is closed and \
     its streams fail.",
);
