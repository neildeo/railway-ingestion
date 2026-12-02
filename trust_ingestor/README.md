# TRUST Ingestor

## Purpose

A long-running Rust application that ingests Network Rail TRUST events from a STOMP feed and persists them to Google BigQuery.

The ingestor runs on a Google Cloud Run Instance using Tokio for asynchronous I/O. It is a portfolio project intended to demonstrate real-time data engineering, protocol implementation, concurrent processing, fault tolerance and operational deployment.

The primary objective is to capture as much of the ephemeral TRUST feed as reasonably possible without allowing individual processing failures to compromise the continuous operation of the collector.

The application is deliberately **not responsible for interpreting railway movements or building analytical data models**. Those concerns belong to downstream processors.

## Core decisions


- Implement STOMP directly over a Tokio TCP byte stream, adding TLS if required by the endpoint, rather than adopting a STOMP client library.
- Keep STOMP framing independent of client/server roles. Separate the session coordinator, reader and writer so that protocol decisions are independent of byte transport.
- Expose a small, encapsulated STOMP client API for connection, subscription, message reception, acknowledgement and disconnection.
- Use STOMP 1.2 individual acknowledgements (`client-individual`).
- Store one BigQuery row per TRUST event, with one STOMP `MESSAGE` providing a logical batch of rows.
- Use the BigQuery Storage Write API default stream with at-least-once ingestion semantics.
- Preserve each original event as JSON, extracting only the minimal metadata needed for ingestion and auditing.
- Bound queue sizes and concurrent persistence operations.
- Use Google Cloud Storage as a dead-letter destination when BigQuery cannot accept a delivery.
- Acknowledge a STOMP delivery only after successful BigQuery or GCS persistence.
- If neither destination succeeds, log a high-severity failure, leave the delivery unacknowledged and continue operating.
- Handle duplicate records downstream rather than introducing ingestion-time deduplication.

## Application architecture

The following are conceptual module responsibilities. Exact Rust module and type definitions will evolve during implementation.

### `main` / `config`

Owns process startup and shutdown.

Responsibilities:


- Load application configuration and Network Rail credentials. Support local development using an untracked `.env` file and deployment using GCP Secret Manager.
- Initialise structured logging.
- Construct shared adapters and communication channels.
- Start and monitor top-level supervisors.
- Coordinate graceful process shutdown.

The application uses Application Default Credentials on Google Cloud. Its runtime service account already has Secret Manager access.


### `stomp`

Owns STOMP framing, protocol decisions and connection management.

The implementation separates three responsibilities.

**Session coordinator**

- Own STOMP session state and all protocol decisions.
- Perform the `CONNECT` / `CONNECTED` handshake and negotiate heartbeats.
- Establish subscriptions and track requested receipts.
- Decide when heartbeats, acknowledgements and protocol frames should be sent.
- Coordinate graceful disconnection and session termination.
- Expose a small client API to the rest of the application.

**Reader**

- Read bytes from the connection.
- Incrementally decode STOMP frames, handling arbitrary read boundaries.
- Report complete frames and observed incoming-byte activity.
- Report transport closure, read failures and framing errors.
- Remain independent of protocol decisions and application persistence.

**Writer**

- Exclusively own writing to the connection.
- Encode and transmit frames requested by the coordinator.
- Transmit heartbeat bytes when instructed.
- Report successful write completion and transport errors.
- Remain independent of protocol decisions and application persistence.

The reader and writer operate on a byte-stream abstraction, without needing to distinguish TCP from TLS after connection establishment.

Observed I/O activity must be timestamped when it occurs, rather than when the coordinator subsequently receives its notification. Monotonic time is used for heartbeat deadlines and elapsed-time measurements.

The coordinator owns the connection-level protocol lifecycle. It does not interpret TRUST payloads or decide whether persistence has succeeded.

The reader must remain responsive while persistence operations are underway.


### `stomp` supervisor

Owns recovery and replacement of STOMP sessions.

Responsibilities:

- Create new sessions using the STOMP client implementation.
- Detect session termination caused by transport errors, heartbeat failures or protocol failures.
- Tear down failed sessions and reconnect using an appropriate retry strategy.
- Distinguish retryable failures from failures requiring intervention.
- Ensure acknowledgements cannot be sent on a replacement session using identifiers from a previous session.

A session is disposable. The process must survive normal connection failures.

Automatic reconnection belongs to the supervisor, not to the individual STOMP session. A session must nevertheless detect failures and terminate cleanly.

A stable subscription identity may be required across reconnects, but broker-specific durability and redelivery semantics must be verified rather than assumed.

### `trust` / `model`

Owns the translation from received broker deliveries to ingestion records.

Responsibilities:

- Parse each STOMP `MESSAGE` body as a JSON array of TRUST events.
- Retain the original JSON for each individual event.
- Extract selected fields from the TRUST envelope.
- Attach delivery-level ingestion metadata to each event.
- Produce a batch suitable for persistence.

The TRUST domain-specific body is not otherwise interpreted or transformed.

An empty event array produces no BigQuery rows but still requires appropriate delivery handling.

### `pipeline`

Owns message processing and persistence coordination.

Responsibilities:

- Receive complete deliveries from the STOMP side through a bounded channel.
- Prepare event-grain BigQuery batches.
- Dispatch persistence operations concurrently within configured limits.
- Handle unsuccessful BigQuery writes.
- Route deliveries to GCS when necessary.
- Notify the originating STOMP session after successful persistence.
- Record failures and relevant operational measurements.

The pipeline is process-owned, not session-owned. Outstanding persistence operations can finish after a STOMP connection fails.

A completion notification must never cause an acknowledgement on a different STOMP session.

### `storage::bigquery`

Owns interactions with the BigQuery Storage Write API.

Responsibilities:

- Maintain a reusable BigQuery client/session.
- Submit event batches to the default stream.
- Await and interpret append responses.
- Report success or failure to the pipeline.
- Recover from connection failures under independent supervision.

One nonempty STOMP delivery corresponds to one logical batch append. Actual gRPC submission and response coordination will be established during implementation.

### `storage::gcs`

Owns dead-letter persistence.

Responsibilities:

- Store the original STOMP delivery when BigQuery cannot persist it.
- Preserve sufficient metadata for future recovery.
- Use unique object names to prevent accidental overwriting.
- Report confirmed durability or failure.
- Limit concurrent operations and prevent unbounded resource consumption.

Recovery of dead-letter objects is outside the initial scope. A separate recovery tool can be developed later.

## Message flow and metadata

Each received STOMP `MESSAGE` contains a JSON array of zero or more TRUST events.

1. The STOMP reader receives and parses the complete frame.
2. The application records the frame reception time.
3. The frame's STOMP metadata and original body are retained.
4. The TRUST adapter parses its JSON array into individual events.
5. Each event becomes a prospective BigQuery row.
6. The pipeline submits the event batch to BigQuery.
7. Successful persistence causes an acknowledgement request to be sent to the originating STOMP session.
8. If BigQuery cannot persist the batch, the original delivery is written to GCS.
9. Successful GCS persistence also permits an acknowledgement.
10. If both destinations fail, the delivery is abandoned without ACK and the failure is logged prominently.

### Raw BigQuery grain

**One row per TRUST event**, not one row per STOMP frame.

A frame may contain events of several types. Events from the same frame share delivery metadata but retain their own source metadata.

### Timestamp conventions

Two timestamps are initially required as first-class ingestion metadata:

| Field               | Origin                    | Meaning                                                                        |
| ------------------- | ------------------------- | ------------------------------------------------------------------------------ |
| `event_queued_at`   | Network Rail TRUST header | When Network Rail reports queuing that event                                   |
| `event_received_at` | Ingestor clock            | When our client has received the complete STOMP delivery containing that event |

`event_queued_at` can differ between events in a batch. `event_received_at` is shared across events delivered together.

Domain-specific timestamps, such as actual, planned or public timetable times, remain inside the original JSON payload. The ingestor does not reinterpret them.

The raw record also retains the original event JSON, its position within the delivery, selected envelope metadata and relevant STOMP provenance.

Precise field types and nullability will be defined alongside the BigQuery schema.

Persistence completion and acknowledgement timestamps are operational measurements, not fields that need to be retroactively written into raw rows.

### Duplicate handling

An event may be persisted successfully but delivered again if its STOMP acknowledgement is lost.

This is acceptable.

Raw ingestion provides at-least-once semantics where persistence and broker delivery permit. Canonical event identity and deduplication are downstream responsibilities.

Neither STOMP message IDs nor ingestion timestamps should automatically be treated as unique railway event identifiers.

## Concurrency and failure policy

The application separates network receiving from persistence using Tokio tasks and channels.

### BigQuery processing

- A bounded `mpsc` channel carries received deliveries to persistence processing.
- A configured concurrency bound limits outstanding BigQuery operations.
- Temporary BigQuery congestion is absorbed by the queue.
- A failed BigQuery append triggers GCS fallback.
- A full or unavailable BigQuery queue triggers immediate GCS fallback.

The precise number of concurrent appends and buffered deliveries will be established through testing.

### GCS fallback

GCS persistence also has a configured concurrency bound.

If GCS cannot accept or persist the delivery within a short deadline, the application abandons the delivery without acknowledging it.

This failure must be prominent in logs and metrics.

The system must never \*silently\* discard messages, but **a deliberate priority is keeping the collector alive.** For an ephemeral feed with limited replay, exhausting memory or crashing the ingestor while attempting to retain every delivery may cause more total data loss than abandoning an isolated delivery.

### Session independence

The STOMP and BigQuery sessions have independent supervisors.

A BigQuery failure does not automatically restart STOMP. A STOMP failure does not automatically cancel outstanding BigQuery operations.

If persistence succeeds after the original STOMP session has ended, the write remains valid, but its acknowledgement cannot be transferred to the replacement session.


## STOMP heartbeats and reconnection

STOMP heartbeats belong to the connection lifecycle and must operate independently of subscriptions and application message processing.

The session coordinator negotiates heartbeat intervals during `CONNECT` / `CONNECTED` and owns all heartbeat decisions and deadlines.

The implementation must:

- Advertise supported outgoing and incoming heartbeat intervals.
- Calculate the negotiated intervals in each direction.
- Send heartbeat bytes during periods without outgoing traffic when required.
- Treat any incoming bytes as connection activity, even when no complete STOMP frame has been decoded.
- Observe successful outgoing writes when evaluating heartbeat requirements.
- Use monotonic timestamps for activity measurements and deadlines.
- Apply an appropriate tolerance when detecting missed incoming heartbeats.
- Terminate the session cleanly on heartbeat timeout or transport failure.

Heartbeat decisions belong to the coordinator. The reader and writer provide observations and execute instructions; they do not independently negotiate or schedule heartbeats.

Automatic reconnection, retry intervals and backoff belong to the STOMP supervisor and are implemented separately.

Acknowledgement identifiers are session-scoped and must never be reused on a replacement connection.

### Broker-specific assumptions requiring verification

The following cannot be guaranteed from STOMP protocol semantics alone:

- Whether Network Rail supports durable subscriptions and what configuration they require.
- Whether unacknowledged deliveries are redelivered on the same connection.
- What happens to unacknowledged deliveries on reconnect.
- How long the broker retains pending or disconnected-consumer data.
- How broker message identifiers behave across redelivery.

The client must not rely on indefinite retention or guaranteed replay. These behaviours will be investigated during live integration testing.

## Testing strategy

Testing should exercise the real asynchronous application code while replacing external dependencies at well-defined boundaries.

### Unit tests

Cover deterministic behaviour:

- STOMP frame parsing and serialisation.
- Partial reads and multiple frames.
- Frame terminators, headers and heartbeats.
- TRUST event-array parsing and metadata extraction.
- Raw-row construction.
- Persistence routing decisions.


### Local asynchronous integration tests

Use Tokio's asynchronous test runtime to exercise connection, session and transport behaviour.

Use controlled local byte streams or a fake STOMP broker where they provide useful deterministic tests, particularly for:

- Fragmented frame reception and multiple frames per read.
- Read and write failures.
- Heartbeat activity and timeouts.
- Receipt matching and session-state transitions.
- Graceful shutdown and outstanding acknowledgements.

Tests should use the real session implementation with external dependencies substituted at clearly defined boundaries.

Avoid extensive mock-broker infrastructure before testing the implementation against the real Network Rail service.

As ingestion and persistence functionality is introduced, extend testing to cover processing concurrency, acknowledgement safety, bounded queues and failure recovery.

### Live integration tests

Implement opt-in tests against the real Network Rail STOMP service early in development.

Milestone 1 must verify authentication, handshake, negotiated heartbeats, connection stability and graceful disconnection.

Milestone 2 must verify subscription establishment, receipt confirmation, message reception, acknowledgements and graceful draining.

Use these tests to establish broker-specific behaviour rather than relying exclusively on assumptions from the STOMP specification or simulated broker responses.

Initial local tests may read credentials from an untracked `.env` file. Never commit credentials or expose them in logs.

Later live integration tests will cover Google Cloud persistence APIs and operational deployment.

Live tests must not run as part of ordinary PR unit-test execution.

## Implementation milestones

Each milestone should leave behind a working, independently testable component.

### 1. Live STOMP connection lifecycle

Build a STOMP frame parser and serialiser, as well as a networking/coordination layer, to establish a functioning connection to the real Network Rail server.

Scope:

- Establish the TCP connection, with TLS if required by the endpoint.
- Perform the `CONNECT` / `CONNECTED` handshake.
- Negotiate and operate STOMP heartbeats in both directions.
- Monitor incoming byte activity, including incomplete frames.
- Detect TCP disconnections and heartbeat timeouts, terminating the session cleanly.
- Implement graceful `DISCONNECT`, requesting and awaiting a receipt.
- Expose the connection lifecycle through a small, encapsulated client API.

The session coordinator makes protocol decisions. The reader and writer handle byte transport, framing and reporting observed I/O activity. Heartbeat deadlines use monotonic time and actual I/O observations, not merely when operations were requested.

A subscription is not required for this milestone. Automatic reconnection remains the responsibility of a later supervisor.

Local development may use credentials from an untracked `.env` file. Integration with GCP Secret Manager remains part of cloud deployment.

**Acceptance:** an opt-in test establishes a live authenticated Network Rail connection, maintains an unsubscribed session using negotiated heartbeats, handles an unexpected connection drop without hanging, and disconnects gracefully.

### 2. Live subscription and diagnostic message lifecycle

Extend the functioning client with subscription management and basic message handling.

Scope:

- Establish a durable subscription using the broker-specific identifiers required by Network Rail.
- Request and verify a `RECEIPT` for `SUBSCRIBE`.
- Receive and expose complete `MESSAGE` frames.
- Acknowledge received messages using STOMP 1.2 `client-individual` ACKs.
- Implement basic graceful draining: stop handing new deliveries to the diagnostic consumer, acknowledge deliveries already received, then disconnect.
- Expose subscription, message reception, acknowledgement and disconnection through the client API.

For this milestone, acknowledgements are issued without waiting for BigQuery or GCS persistence. **This is explicitly a diagnostic policy, not reliable ingestion.** A crash after acknowledgment may lose messages permanently.

Persistence-gated acknowledgements will replace this temporary behaviour when the ingestion pipeline is integrated.

Verify durable subscription setup and relevant broker behaviour against the real Network Rail service rather than assuming details from the STOMP specification.

**Acceptance:** an opt-in live test subscribes successfully, receives and reports message summaries, acknowledges messages, and performs a bounded graceful drain before disconnection.

### 3. Internal data model

Implement the transformation from complete STOMP deliveries to batches of event-grain records.

Extract selected envelope metadata, assign reception timestamps and preserve original JSON.

Design the corresponding BigQuery raw schema.

**Acceptance:** deterministic tests verify correct records for representative TRUST frames.

### 4. Concurrent processing and acknowledgement

Implement the bounded message channel, process-owned persistence coordination, and concurrency control. Build on the existing ACK strategy to ensure ACKs are sent only once data is processed.

Use a fake persistence adapter initially.

**Acceptance:** tests verify independent receiving, write completion, acknowledgement order, saturation and session failure.

### 5. BigQuery persistence

Implement and supervise the Storage Write API client using the default stream.

Submit batches, confirm append outcomes and enable acknowledgements after successful persistence.

**Acceptance:** live TRUST events appear in the raw BigQuery table at event grain.

### 6. GCS dead-letter fallback

Implement fallback on BigQuery failure or saturation, with bounded concurrency and high-severity reporting when both paths fail.

**Acceptance:** deliberate BigQuery failure leads to durable GCS storage and a valid STOMP acknowledgement; dual failure leaves the delivery unacknowledged without crashing the collector.

### 7. Operational deployment

Deploy the complete ingestor through the existing `railway-ingestion` CI/CD workflow to a Terraform-provisioned Cloud Run Instance.

Verify continuous operation, reconnects, heartbeat handling, resource consumption and operational logging.

**Acceptance:** the Instance receives and persists live TRUST traffic unattended, with observable recovery from expected failures.

## Out of scope

The initial implementation will not include:

- Interpretation of train journeys, movements, cancellations or lateness.
- Downstream analytics and canonical event modelling.
- Ingestion-time deduplication.
- Exactly-once persistence.
- Automatic replay or recovery from GCS dead-letter objects.
- A web interface or visualisation.
- Additional infrastructure services unless testing demonstrates a need.

## Development principles

1. Build the smallest useful increment and test it before proceeding.
2. Prefer explicit ownership and well-defined boundaries over unnecessary abstraction.
3. Keep transport, transformation and persistence concerns independent.
4. Avoid unbounded queues, tasks or retry loops.
5. Treat malformed input and unreliable external systems as expected operating conditions.
6. Preserve raw source data and accurate provenance.
7. Measure actual behaviour before optimising throughput or introducing infrastructure.

This README is an architectural blueprint. Concrete Rust types, dependency choices, numeric concurrency limits and individual implementation details will be refined as the milestones are developed.
