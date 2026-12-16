# PipeWire --- Real-Time Data Streaming & Compression Engine

## 1. Project overview

Build a self-hosted, real-time data streaming and compression engine.
Multiple clients should be able to transmit structured data, binary
files, images, numerical arrays, and arbitrary byte streams through
configurable processing pipelines.

The system must process data incrementally, compress it while it is
arriving, and deliver it to consumers without loading entire datasets
into application memory.

This is not intended to be a thin API wrapper around an existing message
broker or file-compression library. The core engineering work is the
streaming pipeline, bounded buffering, backpressure, concurrency,
integrity checks, and measurable performance.

## 2. Goals

-   Accept data from multiple simultaneous producers.
-   Process data incrementally in bounded-size chunks.
-   Compress and decompress streams without buffering entire payloads.
-   Deliver data to one or more consumers.
-   Apply backpressure when consumers cannot keep up.
-   Handle cancellation, disconnects, incomplete transfers, and graceful
    shutdown.
-   Expose useful runtime metrics and reproducible benchmarks.

## 3. Core user workflows

### Create and use a stream

1.  A client creates a stream and receives a unique stream ID.
2.  The client declares metadata such as content type, expected size (if
    known), and compression settings.
3.  The client sends chunks over a WebSocket or supported streaming
    endpoint.
4.  The server validates and processes each chunk incrementally.
5.  A consumer receives the processed stream.
6.  The receiver reconstructs the original bytes and verifies integrity.

### Monitor active streams

A user opens the dashboard and can inspect active streams, connected
producers and consumers, throughput, compression ratio, queue
utilization, latency, memory usage, and errors.

## 4. Functional requirements

### 4.1 Stream management and ingestion

-   Provide REST endpoints to create, inspect, cancel, and close
    streams.
-   Support WebSocket connections for continuous data transmission.
-   Support binary payloads and structured metadata.
-   Assign unique IDs to streams and individual chunks.
-   Support multiple simultaneous producers and consumers.
-   Track stream state, creation time, byte counts, and completion
    status.
-   Validate chunk sequence numbers and stream ownership.
-   Support unknown-length streams.

### 4.2 Chunk manager

-   Split incoming data into configurable chunks.
-   Keep chunk processing independent of the total stream size.
-   Track chunk sequence, size, and checksum.
-   Detect missing, duplicate, malformed, or out-of-order chunks.
-   Define explicit behavior for incomplete streams.
-   Avoid unbounded in-memory accumulation.

### 4.3 Compression engine

-   Use Zstandard (Zstd) as the initial compression implementation.
-   Support configurable compression levels.
-   Use streaming compression and decompression APIs.
-   Keep compression contexts isolated between concurrent streams.
-   Record original bytes, compressed bytes, compression ratio, and
    processing time.
-   Make the compression interface extensible so other algorithms can be
    added later.
-   Allow a stream to use no compression for baseline comparisons.

### 4.4 Pipeline execution

Implement the processing pipeline as independently testable stages:

``` text
Producer
   |
   v
Ingestion
   |
   v
Chunk Manager
   |
   v
Compression
   |
   v
Bounded Buffer
   |
   v
Transport / Consumer
```

-   Each stage should consume and produce chunks.
-   Stages must not require the entire payload to be present.
-   Use explicit interfaces between stages.
-   Propagate cancellation and errors through the pipeline.
-   Ensure resources are released when a stream completes or fails.

### 4.5 Backpressure and concurrency

-   Use bounded producer-consumer queues.
-   Define what happens when a queue reaches capacity.
-   Slow or paused consumers must not cause unbounded memory growth.
-   Support multiple independent streams concurrently.
-   Add per-stream and global resource limits.
-   Support cancellation of an individual stream.
-   Shut down workers and connections gracefully.
-   Measure queue wait time and queue occupancy.

### 4.6 Integrity and recovery

-   Calculate checksums for chunks and/or the completed stream.
-   Verify reconstructed data at the receiver.
-   Detect truncated and corrupted transfers.
-   Handle client disconnects and incomplete streams.
-   Make stream completion explicit and verifiable.
-   Document whether interrupted streams can resume; do not claim
    resumability until it is implemented and tested.

### 4.7 Observability dashboard

Build a React + TypeScript dashboard that displays:

-   Active, completed, cancelled, and failed streams.
-   Connected producers and consumers.
-   Incoming and outgoing throughput.
-   Compression ratio and bytes saved.
-   Processing latency.
-   Memory consumption.
-   Queue utilization and backpressure events.
-   Stream errors and disconnects.

Use WebSockets or another suitable mechanism for live updates. The
dashboard should visualize actual backend metrics, not fabricated demo
values.

## 5. Suggested technology stack

  Area                    Technology
  ----------------------- --------------------------------------
  Backend API             Python, FastAPI
  Async execution         asyncio
  Streaming transport     WebSockets
  Compression             Zstandard
  Serialization           MessagePack or Protobuf where useful
  Frontend                React, TypeScript
  Metrics                 Prometheus
  Optional coordination   Redis
  Testing                 pytest
  Deployment              Docker Compose

Redis is optional for cross-process coordination or shared metadata. It
must not replace the core streaming pipeline or be used to buffer all
stream payloads.

## 6. Architecture expectations

Keep the code modular and avoid premature microservices. Separate at
least:

-   API and connection handling.
-   Stream lifecycle management.
-   Chunk representation and validation.
-   Compression and decompression.
-   Pipeline orchestration.
-   Bounded buffering and backpressure.
-   Metrics and structured logging.
-   Configuration and resource limits.

Use type hints and explicit interfaces. Keep transport concerns separate
from compression logic so the engine can be tested without a network
connection.

## 7. Non-functional requirements

-   Memory use must remain bounded as total stream size increases.
-   A slow consumer must not cause unbounded queue growth.
-   Concurrent streams must not share mutable compression state
    unsafely.
-   Cancellation must release buffers, tasks, and connections.
-   Errors must be observable and actionable.
-   The service must shut down gracefully.
-   Configuration must be environment-based.
-   No credentials or secrets may be committed.

## 8. Testing requirements

### Unit tests

-   Chunk creation and sequence validation.
-   Compression/decompression round trips.
-   Checksum validation.
-   Queue capacity behavior.
-   Cancellation and cleanup.
-   Error propagation between pipeline stages.

### Integration tests

-   End-to-end binary stream transfer.
-   Multiple concurrent producers.
-   Multiple consumers.
-   Slow consumer and backpressure behavior.
-   Disconnect during transfer.
-   Corrupted and truncated input.
-   Graceful server shutdown.

### Load and failure tests

-   Vary chunk size and compression level.
-   Vary producer and consumer counts.
-   Simulate slow consumers and network interruptions.
-   Test payloads larger than the configured memory budget.
-   Verify memory does not grow linearly with total stream size.
-   Compare compressed and uncompressed throughput.

## 9. Benchmarking

Create reproducible benchmark scripts and document the test environment.

Measure:

-   Input and output throughput.
-   End-to-end latency.
-   Compression and decompression time.
-   Compression ratio.
-   Peak resident memory.
-   Queue wait time and maximum queue occupancy.
-   CPU utilization where available.

Compare at least:

1.  Uncompressed streaming.
2.  Compressed streaming at multiple Zstd levels.
3.  Different chunk sizes.
4.  Different concurrency levels.
5.  Fast and deliberately slow consumers.

Do not publish invented performance claims. Record hardware, operating
system, dataset sizes, configuration, and benchmark commands.

## 10. Definition of done

The project is ready for a portfolio release when:

-   Multiple clients can stream concurrently.
-   Large payloads are processed incrementally.
-   Compression and decompression preserve exact input bytes.
-   Memory remains bounded under sustained load.
-   Backpressure works under slow-consumer conditions.
-   Disconnects and failures produce explicit, testable outcomes.
-   Metrics are visible in the dashboard.
-   Benchmarks are reproducible.
-   Docker Compose starts the complete development environment.
-   README includes setup instructions, architecture, API examples,
    limitations, and benchmark methodology.

## 11. Development phases

1.  **Minimal streaming:** stream creation, one producer, one consumer,
    chunked transfer.
2.  **Incremental compression:** Zstd streaming compression and
    decompression, checksums.
3.  **Pipeline control:** bounded queues, cancellation, backpressure.
4.  **Concurrency:** multiple independent streams and resource limits.
5.  **Observability:** metrics, structured logs, live dashboard.
6.  **Hardening:** failure tests, load tests, memory profiling,
    benchmarks, documentation.

## 12. Instructions for the coding agent

Before writing implementation code:

1.  Inspect the repository and identify existing conventions.
2.  Produce an architecture proposal and phased implementation plan.
3.  Identify concurrency, memory, cancellation, and data-integrity
    risks.
4.  Define API contracts and core data structures.
5.  Propose tests for each phase.

Implement one phase at a time. Run tests after each meaningful change.
Do not build the entire system in one pass, introduce unnecessary
abstractions, or claim features that have not been implemented and
verified.
