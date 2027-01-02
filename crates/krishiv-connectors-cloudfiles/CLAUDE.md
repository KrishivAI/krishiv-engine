# krishiv-connectors-cloudfiles

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).

## Purpose
The queues behind `cloudFiles.useNotifications`: each implements `krishiv_stream::sources::notifications::NotificationQueue`,
and the file source in krishiv-stream decides what a message means for the query. `sqs.rs` is the queue on Amazon SQS,
`address.rs` checks `cloudFiles.queueUrl`, `client.rs` signs, sends and retries, `message.rs` reads S3 events (plain, through
SNS, through EventBridge), `json.rs` parses untrusted JSON, `error.rs` has the failures, `claim.rs` gives a queue one reader in the process, `fake.rs` is the service the tests
talk to. `transport.rs` reads an answer and retries, for both clouds.

`azure.rs` is the queue on Azure Queue Storage. In `azure/`: `address.rs` finds the storage account from the input path and
checks `cloudFiles.queueName`, `auth.rs` signs a request (account key, shared access signature or bearer token), `client.rs`
sends, `xml.rs` parses untrusted XML, `message.rs` reads Event Grid blob events, `fake.rs` is the service.

`gcs.rs` is a Pub/Sub subscription with the events of a Google Cloud Storage bucket: names, messages and acknowledgements. The calls go
through its trait `PubSubClient`, which only the tests implement so far; the client is to come from `krishiv-connectors-pubsub`, the
only Pub/Sub client in the repo.

## Invariants
- Messages are untrusted. They name files and nothing else: size and time come from the store, no URL in a message is
  opened (an SNS `SubscribeURL` too), and one that is too large or not understood is `Malformed`, never an error.
- An object key is decoded here, once, as its message format says; the source checks it against the input path.
- Requests go to an SQS host, to the queue host of the input path's storage account, or to the endpoint of the server's configuration, never to another host of a queue URL. The
  endpoint is not a stream option. Redirects are not followed.
- A queue has one reader in the process: `Claim`, taken by the constructor and released when the queue is dropped, so a query that
  starts again must have dropped its old source. The file source owns its queue (`Box`), so two sources cannot share one. The claim
  holds the queue's own name (region, account, name) and the address its requests go to, and sharing either is refused: an endpoint is another
  way to the same queue, and can have one queue for several regions, clouds or accounts. Readers in other processes are not seen.
- No value of an option, queue URL, receipt, message, credential or text from the service in an error; the service's code only.
- `cloudFiles.connectionString` gives credentials only; its account must be the input path's, and it wins over the provider.
- A renamed directory has no event that names its files: the next full listing finds them.
- A failed acknowledgement is counted, not raised: the message comes back and the source drops it. Azure deletes with one attempt,
  and after 16 failed requests the rest of the batch is left in the queue (`transport.rs`, `RemovalFailures`). The source
  stops removing for the rest of a cut after 16 messages that stayed (`notified.rs`), whatever the size of the batches.
- Only a message that is about new input files of the stream and nothing else is acknowledged. One that is malformed, names no file,
  has another event too (`NoticeBody::Mixed`), or names a file that a listing would not give (outside the input path, not matched by
  its pattern, hidden, a directory marker), is left in the queue; the stream's files in it are loaded all the same.
- Text from the service reaches the log only through `QueueError::log_detail`, which redacts and shortens it. An input path that is
  refused is not shown.
- Limits: 500 events in a message, 4 KiB for a receipt, 128 bytes for an Azure message id, 1,000 elements in an XML document, `max` messages in an answer, and four
  answers over 1 MiB in memory at once in the process (`transport.rs`).
- The session wiring (not written yet) must check that the user may read the queue before it makes the queue (a claim keeps others out), and use credentials of that user, never the server's.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; bytes from the network give an error, never a panic.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0016, 0026, 0028. Design: `../krishiv-internal/design/0.4-cloudfiles-parity.md`, section 5.

## Test
`cargo nextest run -p krishiv-connectors-cloudfiles` · `cargo clippy -p krishiv-connectors-cloudfiles --all-targets -- -D warnings`

`tests/emulators.rs` is ignored without `tests/scripts/cloudfiles_queue_emulators.sh`, which runs it against LocalStack (real S3 events
through SQS; it does not prove that a signature is right) and Azurite (which checks signatures; the test writes the events). Nightly runs it.
