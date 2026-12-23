# Architecture

**Status:** Frozen for v1. This document is the baseline for implementation. Changing a decision here requires an explicit revision of this document.

## 1. Product and fixed decisions

The product is a generic, durable, pull-based message queue backed by PostgreSQL. Callers create queues at runtime and send opaque messages to them. The service has no knowledge of message meanings, business events, producers, or consumers.

All three of these decisions are fixed:

| Decision | Consequence |
| --- | --- |
| **SQS wire compatibility** | Existing AWS SDKs and the AWS CLI can use the service by pointing their SQS endpoint at it. The compatible protocol and operation set are defined in section 3. |
| **Standalone service** | Clients interact with a service over HTTP and never access queue tables directly. The service owns its PostgreSQL schema. |
| **Standard queues first** | The contract is at-least-once delivery with no ordering guarantee. FIFO and fair-queue behaviour are not implemented or implied. |

Queue names, message bodies, message attributes, and dead-letter targets are runtime data. The implementation must not contain identifiers or special handling for particular applications, event types, or consumers.

## 2. System boundary

```text
AWS SDK / AWS CLI / any SQS-compatible client
                      |
                      | SQS-compatible HTTP API
                      v
           +---------------------+
           |   Queue service     |
           |                     |
           | protocol adapter    |
           | queue operations    |
           | claim / retry logic |
           | long-poll waiting   |
           | cleanup             |
           +---------------------+
                      |
                      | private schema
                      v
               PostgreSQL
         (the only durable state)
```

There is no message broker, cache, subscription service, or external control plane.

The service's database is separate from any caller's application database. A producer cannot atomically commit application data and enqueue a message through this service. A producer that needs that guarantee must use its own transactional outbox and a relay that calls this service. Transactional enqueue is deliberately outside the service boundary.

## 3. Wire contract

### 3.1 Protocol and identity

The service implements the **AWS JSON 1.0 protocol** used by current SQS SDKs:

- `POST /` with `X-Amz-Target: AmazonSQS.<Action>` and `Content-Type: application/x-amz-json-1.0`.
- AWS Signature Version 4 on the `Authorization` header.
- AWS JSON request, response, and error envelopes with the SQS error codes applicable to supported operations.
- Batch operations follow SQS semantics: the request succeeds with HTTP 200 and reports individual entry failures separately.

The legacy SQS Query/XML protocol is not part of v1. Compatibility means clients that speak the AWS JSON protocol and support an endpoint override. It does not mean every historical SQS client.

The deployment configures one region, one synthetic account ID, and a public base URL. Queue URLs and ARNs are generated from those values and round-trip through the API. The service does not contact AWS or resolve AWS identities.

Authentication uses locally configured access-key credentials: the server verifies SigV4 against its local credential store. A valid credential may use the queue API; there is no IAM policy evaluation, per-queue ACL, or multi-account tenancy in v1. Transport security and network exposure are deployment concerns.

### 3.2 Supported operations

**Queues**

- `CreateQueue`, `GetQueueUrl`, `ListQueues`, `DeleteQueue`
- `GetQueueAttributes`, `SetQueueAttributes`
- `PurgeQueue`
- `ListDeadLetterSourceQueues`

**Messages**

- `SendMessage`, `SendMessageBatch`
- `ReceiveMessage`
- `DeleteMessage`, `DeleteMessageBatch`
- `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`

Queue attributes in v1 are limited to the behaviour the service implements: visibility timeout, delivery delay, message retention, receive wait time, maximum message size, redrive policy, read-only queue ARN and timestamps, and the three approximate message counts. The precise bounds and defaults follow SQS for these attributes. Unsupported attributes are rejected.

Send responses include the SQS checksum and identifier fields expected by SDKs. Message attribute selection in receive requests is honoured. Attributes remain opaque to the service.

Unsupported actions return `UnsupportedOperation`. Unsupported parameters are rejected rather than ignored. A client must never believe it enabled a guarantee the service does not provide.

SQS's eventual-consistency delays are not reproduced. Deletions, purges, attribute changes, and visibility changes take effect logically when accepted. Physical removal of rows may happen later.

### 3.3 Outside the wire contract

The following are explicitly not accepted in v1:

- FIFO queues, deduplication IDs, message groups, and fair-queue semantics
- Topics, subscriptions, and push delivery
- IAM policies, `AddPermission`/`RemovePermission`, and STS federation
- Message move tasks and redrive back to a source queue
- Server-side encryption attributes and KMS integration
- Queue tags, Lambda triggers, and EventBridge integration

## 4. Domain model

### 4.1 Queue

A queue is a named runtime resource with configuration and an internal identity that is distinct from its name. Queue names and attributes are data, not code.

`CreateQueue` is idempotent when the existing queue has the same attributes; conflicting attributes return `QueueNameExists`. Deleting a queue makes it and its messages unavailable immediately and invalidates all outstanding receipt handles. A later queue with the same name is a new queue with a new internal identity and cannot consume the old queue's messages or receipts.

A dead-letter queue is an ordinary queue. The only extra fact is that another queue's redrive policy names its ARN.

### 4.2 Message

A message belongs to exactly one queue. It contains:

- a service-generated message ID;
- an opaque body and opaque, typed attributes;
- a send time and a retention deadline;
- a time from which it is visible;
- a receive count;
- the current receipt handle and its visibility deadline, when applicable.

The service never parses the body or gives meaning to attribute names. One message has one current claim, not one copy per consumer. There are no consumer, subscription, or per-consumer delivery records.

A message's state is derived from time and its current claim:

| State | Meaning |
| --- | --- |
| **Delayed** | Not yet visible and never received. |
| **Available** | Visible and not currently claimed; includes a message whose previous visibility timeout expired. |
| **In flight** | Claimed with a receipt handle and not visible again yet. |
| **Removed** | Acknowledged, purged, or removed with its queue. |
| **Expired** | Past its retention deadline; never eligible for delivery again. |

Acknowledged messages are not retained. There is no replay or event history in the product.

### 4.3 Receipt handle

A receipt handle is both a claim credential and a fencing token. Every successful receive of a message replaces the previous handle and starts a new visibility timeout.

Only the current handle can acknowledge the message or change its visibility. Once a later receive has replaced a handle, operations using the old handle are rejected. This prevents a consumer whose visibility timeout expired from overwriting the state of a newer consumer.

A visibility timeout expiring does not itself perform a write or create a new handle. The message simply becomes eligible to be received again. The most recent handle remains current until a subsequent receive replaces it.

The handle identifies a claim, not a consumer. The service does not require clients to register consumer names.

## 5. Operation semantics

### 5.1 Send

Sending inserts one message into one queue. Delay makes it initially invisible. The response returns the message ID and checksum only after the insert commits.

`SendMessage` is not idempotent for standard queues. If a producer retries after a lost response, two messages can exist. The service does not deduplicate them.

### 5.2 Receive

A message is eligible for receive when it belongs to the queue, is not expired, and its visibility deadline has passed. Receiving claims up to the requested number of messages atomically, assigns each a new receipt handle, sets a new visibility deadline, and increments its receive count.

The claim commits before the response is sent. No database transaction or row lock is held while a consumer processes a message.

`ReceiveMessage` supports SQS long polling up to the configured wait time. A caller with no available message waits without holding locks and returns as soon as a message is claimed or when its wait expires. It may return fewer messages than requested.

Receiving order is best effort. The service must not promise ordering, including between messages sent by the same producer or received by the same consumer.

### 5.3 Acknowledge and extend

`DeleteMessage` removes the message when given its current receipt handle. `ChangeMessageVisibility` moves the visibility deadline of a currently claimed message. Both are conditional on the current handle.

A consumer that expects to exceed its visibility timeout extends the claim before it expires. A consumer that wants to retry later leaves the message unacknowledged, optionally using `ChangeMessageVisibility` to make it available immediately or at a chosen later time. Retry scheduling and backoff belong to consumers, not to the queue.

### 5.4 Retry limit and dead-lettering

A source queue may have a redrive policy naming a dead-letter queue and a maximum receive count. A message receives at most that many deliveries from the source queue. When it becomes eligible again after exhausting that budget, the service atomically moves it to the target queue instead of delivering it to the source queue again.

The target must be an existing queue in the same service. Moving preserves the message content and attributes and makes it an ordinary message in the target queue. v1 provides automatic dead-lettering only; moving messages back is deferred.

### 5.5 Retention, purge, and deletion

A message past its retention deadline is ineligible immediately, even if physical cleanup has not run. Cleanup removes expired rows in bounded background batches.

`PurgeQueue` makes all messages present at that moment unavailable and invalidates their receipt handles immediately. Messages sent afterwards are unaffected. Physical removal may be asynchronous.

## 6. Storage and concurrency

PostgreSQL is the sole system of record. The private schema has three logical kinds of record:

- **queues**: resource identity, name, configuration, and lifecycle state;
- **messages**: payload, metadata, visibility, expiry, receive count, and current receipt;
- **maintenance state**: internal markers needed for cleanup and logical purge/delete.

There are no consumer, subscription, delivery, or topic tables.

The following mechanisms are architectural requirements, not implementation preferences:

- **One atomic claim per message.** Concurrent receivers must not obtain the same live claim. Receive selection uses row-level locking with `FOR UPDATE SKIP LOCKED` so receivers for the same queue do not serialize or block one another.
- **Database time is authoritative.** Visibility, delays, retention, and eligibility use the database clock. Application-server clocks are not part of correctness.
- **Expiry is a timestamp, not a job.** A crashed consumer needs no recovery action: its claim simply becomes eligible when its visibility deadline passes. Retention expiry and dead-letter eligibility are likewise determined from stored timestamps.
- **Claims are committed before work begins.** Long polling and message processing never happen inside the claim transaction.
- **Wake-ups are hints.** After a commit that makes messages available, the service may publish `NOTIFY`. Waiting receives may listen, but notifications are not durable, may be coalesced or missed, and are never used as the source of truth. A time-bounded recheck is always required.
- **Cleanup is not correctness.** Expired messages, purged messages, deleted queues, and superseded claims are excluded by queries before a cleanup task removes them.
- **Cleanup is bounded.** Maintenance deletes in batches and does not hold locks across a large backlog. When multiple service instances run, only one needs to perform each maintenance job.

## 7. Guarantees and failure model

The service provides **at-least-once delivery**. A message may be delivered more than once when a claim expires, a response is lost, a consumer is restarted, or a client retries a request. The service cannot guarantee that an external side effect happens exactly once. Consumers must make their work idempotent using the message ID or their own business key.

Receipt fencing guarantees that a consumer with a superseded claim cannot acknowledge or alter the current claim. It does not undo an effect that consumer already performed.

There is no ordering guarantee and no deduplication of sends in v1.

Durability is exactly PostgreSQL durability. A committed receive or send survives a service crash, but losing the PostgreSQL host loses the queues unless the database can be restored. The service does not replicate PostgreSQL or provide host-level high availability.

## 8. Runtime and deployment

The service is one deployable process with clearly separated responsibilities: protocol handling, operation logic, PostgreSQL storage access, long-poll waiting, and maintenance. Splitting these into separately deployed services is unnecessary.

The process keeps no authoritative queue state in memory. It may be restarted freely. Multiple instances can run against the same PostgreSQL database: claims coordinate through row locks, and wake-ups coordinate through notifications and time-bounded rechecks. A single-machine deployment uses one instance.

The service is suitable for an air-gapped environment. It requires only its own process, PostgreSQL, and a local network path between clients and the service. It makes no outbound cloud calls. Deployment backups, WAL settings, restore testing, TLS, and credential distribution are operational responsibilities rather than queue features.

### 8.1 Optional read-only health dashboard

The service may expose an optional, disabled-by-default, read-only operational surface at `GET /admin` and `GET /admin/api/overview` for macro queue health. It reports queue names, configuration needed for context, derived available/in-flight/delayed message counts, oldest available message age, and dead-letter relationships. It never returns message bodies, message attributes, receipt handles, or individual messages.

This surface is separate from the SQS wire contract and does not add, remove, or change any SQS operation, attribute, error, or delivery guarantee. It performs only reads within a read-only database transaction on a separate bounded connection pool with statement and lock timeouts. It does not hold row locks, publish notifications, claim messages, or modify queue state. Dashboard access requires an explicitly configured admin token over HTTP Basic authentication and the dashboard is absent from routing when not enabled. History, throughput charts, message browsing, and operator mutations are outside this surface.

## 9. Deferred features

These are outside v1 and do not constrain its internal design beyond leaving room for later extension:

- FIFO queues with message groups and deduplication
- Fair queues and message-group scheduling
- Topics and fan-out; to deliver one event to several queues, a producer sends one message to each queue
- Message archive, replay, and redrive-back tasks
- Transactional enqueue into a caller's database
- Per-queue authorization and IAM-compatible policies
- Push delivery and consumer frameworks

## 10. Invariants

1. The service knows queues and messages only; no queue, message attribute, or code path has built-in domain or consumer semantics.
2. The service is the only writer to its schema; clients use the wire API.
3. A message belongs to one queue and has at most one current receipt handle.
4. Only the current receipt can acknowledge a message or change its visibility.
5. Every receive commits before the consumer can act on the message.
6. No transaction or row lock is held during long polling or message processing.
7. Visibility, retention, delay, and retry eligibility are derived from persisted timestamps using database time.
8. Notifications never carry delivery guarantees; tables do.
9. Unsupported SQS semantics are rejected, never silently approximated.
10. The delivery guarantee is at least once; ordering and exactly-once side effects are not promised.
