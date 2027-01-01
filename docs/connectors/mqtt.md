---
description: "MQTT 5 and 3.1.1: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# MQTT

**Source: not yet. Sink: not yet.** The `krishiv-connectors-mqtt` crate holds a source and a sink for MQTT 5 and 3.1.1, but
`format("mqtt")` is not registered with a session yet, and no release artifact includes it. Until then `format("mqtt")` fails with
an error. This page describes what the crate does.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `url` | required | `mqtts://host:port`. The port is 8883 when it is left out, or 1883 for `mqtt://`. |
| `tls` | `true` | `false` allows an `mqtt://` address, which is not encrypted. |
| `tlsCaCertificate` | the system's | The certificates to trust, as PEM text. |
| `tlsClientCertificate`, `tlsClientKey` | none | The client's certificate and key, as PEM text. The key is never shown in an error. |
| `username`, `password` | none | The login. The password is never shown in an error. |
| `protocolVersion` | `5` | `5` or `3.1.1`. |
| `qos` | `1` | `0`, `1` or `2`. The sink refuses `0`. |
| `requestTimeoutMs` | `30000` | How long one answer of the broker may take; one day at most. |
| `reconnectTimeoutMs` | `300000` | How long a lost connection is tried again before the query fails; one day at most. |

## Reading

Each row is one message.

| Column | Type | Content |
|---|---|---|
| `value` | BINARY | The payload. |
| `topic` | STRING | The topic it was published to. |
| `qos` | INT | The QoS level it was delivered with. |
| `retain` | BOOLEAN | Whether the broker had kept it as the topic's retained message. |
| `timestamp` | TIMESTAMP | When it arrived at Krishiv. MQTT messages carry no time of their own. |
| `contentType` | STRING | The content type its publisher gave, or NULL. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | The message's user properties. Only with `includeHeaders`. |

The payload is not decoded: use `from_json`, `from_avro` or `from_protobuf`.

| Option | Default | Meaning |
|---|---|---|
| `topics` | required | Topic filters parted by commas. `+` stands for one level, `#` at the end for all that follow. |
| `receivers` | `1` | How many connections share the messages; 256 at most. More than one needs MQTT 5 and a broker with shared subscriptions. |
| `sessionExpirySeconds` | never | How long the broker is asked to keep the session of a stopped query. Only with MQTT 5. |
| `failOnDataLoss` | `true` | Whether to fail when the broker no longer has the query's session. |
| `includeHeaders` | `false` | Adds the column `headers`. |
| `inboxMaxBytes` | `8m` | A segment is written once it has this size: from 1 byte to `1g`. A plain number is bytes. |
| `inboxMaxDelay` | `500ms` | A segment is written at the latest this long after its first message: from `1ms` to `1h`. A plain number is milliseconds. |
| `inboxMaxBacklogBytes` | `1g` | Receiving pauses while the inbox holds more than this. A plain number is bytes. |

- **Stream only.** A broker keeps no history, so there is no batch read, and `startingOffsets`, `startingTimestamp` and the
  triggers `Once` and `AvailableNow` are refused. A query gets the messages published after its first start, and the retained ones.
- **The inbox.** Messages are first written to segments below the checkpoint, `sources/<source>/inbox`, and only then acknowledged.
  Micro-batches read the segments. A message that was acknowledged is in the checkpoint's storage.
- **`topics`, `qos` and `protocolVersion` cannot change** for a query that has started. Use a new checkpoint for that.
- **Fewer `receivers`.** With QoS 1 and 2 a restart with fewer receivers keeps the earlier number of connections, because the broker holds
  messages for each of them. The log has a warning.

### Guarantees

| `qos` | With an at-least-once sink | What can go wrong |
|---|---|---|
| `1`, `2` | at least once | A message can come twice after a failure, also with `qos` = `2`. |
| `0` | none | Messages published while the query is not connected are lost. |

- With QoS 1 and 2 nothing is lost **as long as the broker keeps the query's session**. The client ids are
  `krishiv-<query>-<source>-<receiver>`. Nothing else may connect with them, and a 3.1.1 broker that takes only ids of up to 23
  characters cannot be used.
- **The broker can drop messages without a notice.** It keeps a limited number of messages for a client that is away or slow (Mosquitto:
  `max_queued_messages`), and drops those above it. Krishiv cannot see that. Raise the limit to cover the longest stop.
- **A lost session** (the broker restarted without storage, or the session expired) fails the query with
  `KRISHIV_STREAM_SOURCE_DATA_LOSS`. With `failOnDataLoss` = `false` it logs a warning and continues with a new session. A session that is lost
  before its first message was acknowledged is not noticed.
- **Remove the session** when the query is retired: connect once with each client id and a clean start. Until then the broker keeps
  messages for it.

### Speed

A message is acknowledged after its segment is written, and brokers send only so many messages without an acknowledgement
(Mosquitto: `max_inflight_messages`). A broker that allows 20 of them gives at most 20 messages for each `inboxMaxDelay`. Raise the broker's
limit, lower `inboxMaxDelay` or raise `receivers`. Each receiver also holds up to 8 MiB of messages that are not yet in a segment; the
query's memory limit does not count them.

## Writing

| Column | Type | Content |
|---|---|---|
| `value` | BINARY or STRING, required | The payload. NULL is an error, because an empty payload can delete a retained message. |
| `topic` | STRING | The topic of the row. Required without the option `topic`, and not used with it. |
| `contentType` | STRING, optional | The content type. Only with MQTT 5. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>>, optional | The user properties. Values must be UTF-8 text. Only with MQTT 5. |

Other columns are not written.

| Option | Default | Meaning |
|---|---|---|
| `topic` | none | The topic all rows go to. |
| `retain` | `false` | Asks the broker to keep each message as its topic's retained message. |

- **At least once.** A micro-batch is complete only after the broker has acknowledged each of its messages. After a failure a micro-batch is
  written again, so messages can appear twice, also with `qos` = `2`: that level only covers one connection.
- **Order.** The messages of one writer task are sent in the order of its rows.

## Errors

- `KRISHIV_MQTT_CLIENT_ERROR`: a request to the broker failed, or a row cannot be written. It gives the broker's reason code, never its
  text, a message's content or a credential.
- `KRISHIV_STREAM_SOURCE_DATA_LOSS`: the broker no longer had the query's session.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option is unknown or has a wrong value.
