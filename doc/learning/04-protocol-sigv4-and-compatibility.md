# 4. HTTP protocol, SigV4, strict validation, and SQS compatibility

The wire contract is the reason an existing AWS SQS client can use this service without a
custom SDK. The implementation lives in `src/postgres_queue/app.py`,
`src/postgres_queue/protocol/sigv4.py`, `protocol/schemas.py`, and
`protocol/dispatch.py`.

## 4.1 HTTP routes

| Route | Methods | Purpose |
| --- | --- | --- |
| `/` | `POST` | All supported SQS operations via AWS JSON 1.0 + SigV4 |
| `/healthz` | `GET` | Liveness (`{"status":"ok"}`) |
| `/readyz` | `GET` | DB reachable + schema revision matches `SCHEMA_REVISION`; 503 if not |
| `/admin` | `GET` | Optional read-only health dashboard HTML (only when enabled; Basic auth) |
| `/admin/api/overview` | `GET` | Optional JSON queue overview (only when enabled; Basic auth) |

The SQS endpoint is a single `POST /` handler. It is **not** REST per action; the action is
in the `X-Amz-Target` header and the request/response is AWS JSON 1.0:

- Request header: `X-Amz-Target: AmazonSQS.SendMessage` (or any supported action).
- Request body: JSON object matching the SQS request shape (e.g. `QueueUrl`,
  `MessageBody`, ...).
- Response body: JSON object (e.g. `MessageId`, `MD5OfMessageBody` for SendMessage).
- Response content type: `application/x-amz-json-1.0`.
- Response header: `x-amzn-RequestId` (random UUID per response).
- Errors use AWS JSON error envelope:
  ```json
  {"__type": "com.amazonaws.sqs#QueueDoesNotExist", "message": "..."}
  ```
  with an HTTP status code from the mapped `SqsError` (usually 400, auth 403, internal 500).
- Request body size is capped by `PQ_MAX_REQUEST_BYTES` (default 2 MiB), returning
  `InvalidParameterValue` with status 413 when exceeded.

The legacy SQS Query/XML protocol is not supported; clients must use the AWS JSON
protocol supported by current AWS SDKs and endpoint overrides.

## 4.2 SigV4 authentication (`protocol/sigv4.py`)

Every `POST /` must be signed with AWS Signature Version 4. The service does not call AWS;
credentials are configured locally in `PQ_CREDENTIALS` as a JSON list of
`{access_key_id, secret_access_key}`. Verification steps:

1. Parse `Authorization: AWS4-HMAC-SHA256 Credential=..., SignedHeaders=..., Signature=...`
   (strict field set; no duplicates or extra fields).
2. Split `Credential` into exactly 5 parts: `access_key_id / date / region / service /
   aws4_request`. Credential scope must match configured `PQ_REGION`, service `sqs`, and
   terminator `aws4_request`.
3. Find configured credential by access key; unknown access key → `InvalidSecurity` (403).
4. Require `x-amz-date` in `YYYYMMDDTHHMMSSZ`; require credential date equals date part.
5. Check clock skew against `PQ_AUTH_CLOCK_SKEW_SECONDS` (default 300s) using UTC now;
   stale/future → `RequestExpired`.
6. `SignedHeaders` must be non-empty, sorted, unique, and include `host` and
   `x-amz-date`. Canonical headers collapse whitespace and trim values.
7. Compute SHA-256 of the actual request body; if `x-amz-content-sha256` is present, it
   must match.
8. Build canonical request, string-to-sign, derive signing key with HMAC chain from
   `AWS4 + secret`, date, region, service, `aws4_request`; compare expected signature to
   provided signature using `hmac.compare_digest` (constant-time).
9. Return `access_key_id` on success; it becomes the sender identity (`SenderId`).

Why this matters for compatibility: boto3/AWS CLI sign requests exactly this way. Tests
use real botocore/boto3 clients (including rejected tampered body, wrong secret, wrong
region, unknown access key, missing auth, stale timestamp) rather than signing mocks.
Credentials are local; there is no IAM policy evaluation or per-queue ACL in v1. Do not
log credentials or tokens.

## 4.3 Strict request schemas (`protocol/schemas.py`)

All request models inherit `AwsRequest`:

```python
class AwsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, populate_by_name=True)
```

- `extra="forbid"`: unsupported/unknown client parameters are rejected, never ignored.
- `strict=True`: types must match the wire types (no loose coercion).
- Field names match SQS JSON names (PascalCase).
- Validation failures map to SQS errors via `dispatch._validation_error`: missing required
  field → `MissingParameter`; other validation errors → `InvalidParameterValue` with
  field location/message.

Supported operations are the explicit `ACTION_MODELS`/`HANDLERS` maps in `dispatch.py`;
any other action raises `UnsupportedOperation`. Explicitly rejected features include FIFO
queue names/attributes (`FifoQueue`, `ContentBasedDeduplication`, etc.), tags, IAM policy
attributes, KMS/SSE attributes, `AddPermission`/`RemovePermission`, message group/dedup
IDs, `MessageSystemAttributes` (e.g. AWSTraceHeader), `ReceiveRequestAttemptId`,
list-valued message attributes, and unsupported queue attributes. They return
`UnsupportedOperation` (or `InvalidAttributeName`) instead of silently accepting a request
with different semantics.

### Validation details worth knowing

- **Queue names**: 1–80 characters `[A-Za-z0-9_-]`; names ending `.fifo` are rejected as
  FIFO unsupported.
- **Queue attribute bounds**:
  - `VisibilityTimeout` 0–43,200 seconds
  - `DelaySeconds` 0–900
  - `MessageRetentionPeriod` 60–1,209,600
  - `ReceiveMessageWaitTimeSeconds` 0–20
  - `MaximumMessageSize` 1,024–1,048,576 bytes
  - `RedrivePolicy`: JSON object with exactly `deadLetterTargetArn` and `maxReceiveCount`
    (1–1000); empty string or `{}` clears the policy.
- **Message attributes**: at most 100; names 1–256 chars `[A-Za-z0-9_.-]` with extra
  restrictions (no leading/trailing `.`/`-`, no `..`, no `aws.`/`amazon.` prefixes);
  `DataType` must start `String`, `Number`, or `Binary`; exactly one of `StringValue`/
  `BinaryValue`; Number validated as finite `Decimal`; Binary base64 validated.
- **DelaySeconds** on send: 0–900.
- **Receive bounds**: `MaxNumberOfMessages` 1–10, `VisibilityTimeout` 0–43,200,
  `WaitTimeSeconds` 0–20.
- **Batch request validation**: empty batch → `EmptyBatchRequest`; more than 10 entries →
  `TooManyEntriesInBatchRequest`; entry IDs must match `[A-Za-z0-9_-]{1,80}` →
  `InvalidBatchEntryId`; duplicate IDs → `BatchEntryIdsNotDistinct`. These reject the
  whole batch request before any work; per-entry failures within a valid batch are
  returned in `Failed`.

## 4.4 URLs, ARNs, checksums

- Queue URLs are built from `PQ_PUBLIC_URL`, `PQ_ACCOUNT_ID`, and queue name:
  `{public_url}/{account_id}/{name}`. Incoming `QueueUrl` must start with that prefix
  (otherwise `InvalidAddress`). This is why `PQ_PUBLIC_URL` must equal the endpoint
  clients use.
- Queue ARN: `arn:aws:sqs:{PQ_REGION}:{PQ_ACCOUNT_ID}:{name}`.
- `SendMessage`/`SendMessageBatch` compute:
  - `MD5OfMessageBody` = MD5 of UTF-8 body bytes.
  - `MD5OfMessageAttributes` = SQS's length-prefixed binary encoding MD5
    (`checksums.py`), only present when attributes exist.
- `ReceiveMessage` returns `MD5OfBody`, selected message attributes, and requested system
  attributes (`SenderId`, `SentTimestamp`, `ApproximateReceiveCount`,
  `ApproximateFirstReceiveTimestamp`); selection supports exact names and `prefix.*`
  patterns (and `"All"`). Attribute/body content is never logged.

## 4.5 Dispatch and response/error mapping

`dispatch(action, payload, service, settings, access_key_id)`:

1. Looks up the Pydantic request model for the action; unknown → `UnsupportedOperation`.
2. Validates payload → constructs request object.
3. Calls the handler with `QueueService` and settings.
4. Handler validates protocol-level details (queue URL, attribute parsing, batch IDs,
   message input validation) and calls service-layer methods.
5. Returns dict serialized as JSON by `app._json_response`.
6. `SqsError` subclasses map directly to wire errors (`errors.py`): `QueueDoesNotExist`,
   `QueueNameExists`, `InvalidParameterValue`, `InvalidAttributeValue`,
   `InvalidAttributeName`, `ReceiptHandleIsInvalid`, `InvalidAddress`, `UnsupportedOperation`,
   `InvalidAction`, `AuthError`, `InternalError`. Batch entry failures include `Id`,
   `SenderFault`, `Code`, `Message`.

Batch response shapes follow SQS: HTTP 200 with `Successful` and `Failed` arrays; one
invalid entry does not fail valid entries. The performance branch executes batch
operations in one DB transaction per batch (validate/collect entry failures first, then
one transaction for valid entries; see `02-data-model-and-sql.md` and
`doc/PERFORMANCE.md`), while preserving these wire semantics. Tests cover partial
failures, duplicate/invalid receipt handles, visibility timeout errors, missing queue
behavior, and long-poll wakeups on batch sends.

## 4.6 Compatibility testing (`tests/compatibility/test_sqs_protocol.py`)

The project treats AWS compatibility as mandatory and tests it with **real boto3 clients
against a real HTTP service and real PostgreSQL**, not mocks. Coverage includes:

- Queue lifecycle/attributes, idempotent create/conflict, purge/delete, list pagination
  and prefix filtering, DLQ sources.
- Send/receive with message attributes (String/Number/Binary), checksums, system
  attributes, visibility timeout expiry and receipt-handle fencing, delay behavior,
  batch partial failures, DLQ redrive and delete-guard.
- Long polling single-instance and cross-instance, including service restart preserving
  messages and in-flight claims.
- Rejection of unsupported SQS features (FIFO, tags, policies, trace headers, request
  attempt IDs, etc.) and bad SigV4 auth.
- New batch tests: mixed valid/oversized/empty entries, per-entry delays/attributes,
  long-poll wake on batch send, duplicate/empty/invalid delete handles, batch visibility
  fencing/partial failures, missing-queue whole-request behavior.

Run them with PostgreSQL from `compose.dev.yaml`:

```bash
docker compose -f compose.dev.yaml up -d postgres
uv run pytest
```

The test suite uses a separate `postgres_queue_test` database created on the same server;
override with `TEST_DATABASE_URL`.

## 4.7 How to add or change an SQS operation (checklist)

1. Add/extend request models in `protocol/schemas.py` (strict, extra forbid; explicit
   bounds; add unsupported cases to rejection code).
2. Add handler in `protocol/dispatch.py` and register in `ACTION_MODELS`/`HANDLERS`.
3. Add service-layer SQL/method in `service/queues.py` (no raw SQL in protocol, no
   protocol validation in service).
4. Add error classes/mapping in `errors.py` if a new SQS error code is needed.
5. Add unit tests for validation and real PostgreSQL integration tests for semantics.
6. Add boto3 compatibility tests against a live service (valid requests, partial batch
   failures, malformed input, unsupported features) and, when available, an AWS CLI smoke
   test.
7. Update `doc/ARCHITECTURE.md` for any semantic/contract change (architecture is frozen
   for v1; changes need explicit approval) and user docs.

## 4.8 Security and operational notes

- SigV4 signature comparison and dashboard Basic auth use constant-time comparisons;
  SigV4 checks clock skew.
- No permissive auth shortcuts for local testing; configured credentials are required.
- Dashboard (`PQ_ADMIN_ENABLED`, `PQ_ADMIN_TOKEN`) is disabled by default, metadata-only
  (no bodies/attributes/receipt handles), read-only transaction on a separate pool with
  statement/lock timeouts. Never log tokens or message payloads/receipt handles.
- `/readyz` returns 503 if PostgreSQL ping fails or `alembic_version` is not the expected
  `SCHEMA_REVISION` (migrations are explicit; service startup does not migrate).
