---
description: "Google Cloud Pub/Sub: the options, columns and guarantees of the source and the sink. Not usable from a session yet."
---

# Google Cloud Pub/Sub

**Source: not yet. Sink: not yet.** The `krishiv-connectors-pubsub` crate holds a source and a sink for Google Cloud Pub/Sub, but
`format("pubsub")` is not registered with a session yet, and no release artifact includes it. Until then `format("pubsub")` fails
with an error. This page describes what the crate does.

## Connection

Option names ignore case. An unknown option is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `projectId` | none | The project of a topic or subscription that is given by its short name. |
| `serviceAccountKey` | none | A service account's key file, as JSON text. It is never shown in an error. |
| `applicationDefaultCredentials` | `false` | `true` uses the credentials of the machine. |
| `endpoint` | `https://pubsub.googleapis.com` | The address of the service. An `http://` address is not encrypted; it is meant for the emulator. |
| `requestTimeoutMs` | `30000` | How long one answer of the service may take; one day at most. |
| `reconnectTimeoutMs` | `300000` | How long a failed request is tried again before the query fails; one day at most. |

An `https://` endpoint needs exactly one of `serviceAccountKey` and `applicationDefaultCredentials`. An `http://` endpoint takes neither.

The application default credentials can be a service account's key file, the file `gcloud auth application-default login`
writes, or the metadata server of the machine. Workload identity federation files (`external_account`) are not supported,
and the `quota_project_id` of a user's file is not sent: requests are counted against the project of the credential.

## Reading

Each row is one message.

| Column | Type | Content |
|---|---|---|
| `value` | BINARY | The payload. |
| `messageId` | STRING | The id the service gave the message. |
| `timestamp` | TIMESTAMP | When it was published. |
| `orderingKey` | STRING | Its ordering key, or NULL. |
| `deliveryAttempt` | INT | How often it was delivered. NULL unless the subscription has a dead-letter policy. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>> | The message's attributes. Only with `includeHeaders`. |

The payload is not decoded: use `from_json`, `from_avro` or `from_protobuf`.

| Option | Default | Meaning |
|---|---|---|
| `subscription` | required | The subscription, as `projects/<project>/subscriptions/<name>` or by its short name. It must exist. |
| `receivers` | `1` | How many streams share the messages; 256 at most. |
| `includeHeaders` | `false` | Adds the column `headers`. |
| `inboxMaxBytes` | `8m` | A segment is written once it has this size: from 1 byte to `1g`. A plain number is bytes. |
| `inboxMaxDelay` | `500ms` | A segment is written at the latest this long after its first message: from `1ms` to `1h`. A plain number is milliseconds. |
| `inboxMaxBacklogBytes` | `1g` | Receiving pauses while the inbox holds more than this. A plain number is bytes. |

- **Stream only.** The service tracks what was acknowledged and gives no positions, so there is no batch read, and
  `startingOffsets`, `startingTimestamp` and the triggers `Once` and `AvailableNow` are refused. A query gets the messages the
  subscription has not had acknowledged.
- **The inbox.** Messages are first written to segments below the checkpoint, `sources/<source>/inbox`, and only then acknowledged.
  Micro-batches read the segments. A message that was acknowledged is in the checkpoint's storage.
- **One query per subscription.** Two queries on one subscription each get a part of the messages.

### Guarantees

- **At least once** with an at-least-once sink. A message can come twice, also from a subscription with exactly-once delivery: a
  failure between writing a segment and acknowledging it repeats the segment's messages. `messageId` stays the same.
- **Order** within an ordering key needs a subscription with message ordering and `receivers` = `1`. A repeated message can follow
  later ones, and a change of `receivers` can mix the order.
- **The service can drop messages that wait too long.** It keeps them for the subscription's retention time, 7 days by default, and moves
  them away under a dead-letter policy. Krishiv cannot see either. Do not leave a query stopped for longer than the retention time.

## Writing

| Column | Type | Content |
|---|---|---|
| `value` | BINARY or STRING, required | The payload. NULL is an error; an empty payload needs at least one header. |
| `topic` | STRING | The topic of the row. Required without the option `topic`, and not used with it. |
| `orderingKey` | STRING, optional | The ordering key; 1,024 bytes at most. |
| `headers` | ARRAY<STRUCT<key: STRING, value: BINARY>>, optional | The attributes: 100 at most, keys up to 256 bytes, values UTF-8 text up to 1,024 bytes. |

Other columns are not written. Attributes are a map, so a row that has one header key twice is an error. So is a message of more than
9,999,000 bytes.

| Option | Default | Meaning |
|---|---|---|
| `topic` | none | The topic all rows go to, as `projects/<project>/topics/<name>` or by its short name. It must exist. |

- **At least once.** A micro-batch is complete only after the service has confirmed each of its messages. After a failure a micro-batch is
  written again, so messages can appear twice.
- **Order.** Messages with an ordering key are sent in the order of a writer task's rows. Rows of one key in different tasks have no order;
  repartition by the key first.

## Errors

- `KRISHIV_PUBSUB_CLIENT_ERROR`: a request to the service failed, or a row cannot be written. It gives the service's status code, never
  its text, a message's content or a credential.
- `KRISHIV_INVALID_FORMAT_OPTION_VALUE`: an option is unknown or has a wrong value.
