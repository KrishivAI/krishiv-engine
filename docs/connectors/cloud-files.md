---
description: "File notifications for the cloudFiles source: queues on Amazon SQS, Azure Queue Storage and Google Cloud Pub/Sub, their options and guarantees. Not usable from a session yet."
---

# cloudFiles: file notifications

**Not yet.** The file source in `krishiv-stream` and the queues in `krishiv-connectors-cloudfiles` hold this feature, but no session can
use it yet, and no release artifact includes the queues. This page describes what the code does.

It has been tested against stand-ins for the queue services, not against AWS, Azure or Google Cloud themselves. For Google Cloud the
options and the messages are handled, but the client that calls Pub/Sub is not connected yet.

With `cloudFiles.useNotifications` the source learns about new files from a queue instead of listing the input path for every
micro-batch. You create the queue and send the storage events to it; Krishiv only reads the queue and removes messages from it.

## Options

Option names ignore case. An error about an option that names a queue or its credentials does not show the value. A `cloudFiles` option that is unknown or not supported yet is an error that names it.

| Option | Default | Meaning |
|---|---|---|
| `cloudFiles.useNotifications` | `false` | Receive files from a queue. Needs exactly one of `queueUrl`, `queueName` and `subscription`. |
| `cloudFiles.queueUrl` | none | The URL of an Amazon SQS queue. |
| `cloudFiles.queueName` | none | The name of a queue in the storage account of the input path, on Azure. |
| `cloudFiles.connectionString` | none | The connection string of that storage account. Only with `queueName`. |
| `cloudFiles.subscription` | none | A Google Cloud Pub/Sub subscription: its id, or `projects/<project>/subscriptions/<id>`. |
| `cloudFiles.projectId` | the project of the credentials | The project of the subscription, when its name has none. Only with `subscription`. |
| `cloudFiles.fetchParallelism` | `1` | How many requests read the queue at the same time, 1 to 64. |
| `cloudFiles.backfillInterval` | `1 day` | How often the source lists the input path as well. |

Creating a queue or a subscription is not supported, and `cloudFiles.useManagedFileEvents` accepts only `false`.

## What to send to the queue

- **Amazon S3.** `s3:ObjectCreated:*` events, sent to the queue directly, through an SNS topic, or through EventBridge.
- **Azure.** Event Grid events of a storage account, with a storage queue as the handler: `Microsoft.Storage.BlobCreated` and, with a
  hierarchical namespace, `Microsoft.Storage.BlobRenamed`. The event of a renamed directory does not name its files; they are found
  when the source lists the path again. Premium storage accounts have no queues.
- **Google Cloud Storage.** A Pub/Sub notification configuration of the bucket with the event type `OBJECT_FINALIZE`, and a pull
  subscription on its topic. Only the attributes of a message are read, so either payload format works. An object's name is taken as
  the `objectId` attribute has it.

A new SNS subscription must be confirmed by you: Krishiv never opens a URL that it finds in a message.

## Guarantees

- **The checkpoint decides, not the queue.** A file is loaded once, however often a message names it. A message is removed from the
  queue only after its files are in the source's log, so a query that stops in between receives it again.
- **Lost messages.** The source lists the input path when it starts and after each `backfillInterval`, so a file whose message was lost is
  still found. `backfillInterval` has a default because nobody would notice such a file otherwise.
- **Backlogs.** While files found by a listing are waiting to be loaded, messages stay in the queue. Give messages a retention time that
  is longer than the longest backlog you expect.
- **Messages are not trusted.** A message only names files. Their size and time come from the store, and a file outside the input path
  is dropped. Krishiv removes a message only when it is about new files that this stream reads, and nothing else. One with another
  event (a test, a deleted file), with a file that the stream does not read (outside the input path, not matched by its pattern, a
  name or directory that starts with `.`, or with `_` and has no `=`, a directory marker), that cannot be understood or that is too large stays in the
  queue: it comes back after the visibility timeout until the queue's retention time or dead-letter queue takes it. So use a queue for
  this stream alone, send it only the events listed above, filter them to the prefix of the input path and the suffix of its pattern,
  and give it a dead-letter queue or a short enough retention.
- **One stream for each queue.** Two streams on one queue take each other's messages: each file is then found by only one of them, and
  by the other after its `backfillInterval`. Within one process a second stream on the same queue is refused, whichever endpoint it goes through. Krishiv cannot see readers
  in other processes, on other servers or outside Krishiv, or that a Pub/Sub subscription named with the project's number is the one
  named with its id: there it is up to you. When several streams need the same events, send the events to a queue for each.
- **Endpoints.** Requests go only to the queue service of the cloud or to an endpoint in the server's configuration, and redirects are not
  followed.
