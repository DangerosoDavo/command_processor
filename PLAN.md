# Command Processing Package Plan

## High-Level Goals
- Provide a reusable Go package that can be embedded in game servers or other realtime backends for processing user-issued commands.
- Support multiple concurrent sessions per host by instantiating independent processors that share common infrastructure (routing, observability, configuration).
- Allow third parties to register custom commands that declare their verification and execution logic, cooldown metadata, and synchronous/asynchronous behavior.
- Ensure fair, scalable execution for many users with per-user rate limits, cooldown enforcement, and cooperative scheduling.

## Core Concepts
- **Command Payload**: JSON blob containing a `commandType`, version, session/user identifiers, and command-specific payload. Marshalled into concrete Go structs per command.
- **Command Spec**: Definition registered by integrators that includes schema, lifecycle hooks (`Verify`, `RunSync`, `RunAsync`), cooldown/rate metadata, and async completion semantics.
- **Processor**: Tenant-scoped engine that accepts decoded payloads, performs validation, enqueues work, schedules execution, and reports outcomes.
- **Router**: Optional layer that routes incoming requests to the correct processor (e.g., game session) using hashing or sticky mapping.
- **Ingress Adapter**: Transport-specific shim (HTTP/WebSocket/GRPC) that authenticates requests, normalizes payloads, and hands off to a processor.

## Public API Sketch
- `type Command interface { Verify(ctx context.Context, payload json.RawMessage) error }`
- `type SyncCommand interface { Command; RunSync(ctx context.Context, payload json.RawMessage) (Result, error) }`
- `type AsyncCommand interface { Command; RunAsync(ctx context.Context, payload json.RawMessage, emitter ResultEmitter) error }`
- `type Processor interface { Register(spec CommandSpec) error; Submit(ctx context.Context, req CommandRequest) error; Start() error; Stop(ctx context.Context) error; Stats() MetricsSnapshot }`
- `func NewProcessor(cfg ProcessorConfig, deps Dependencies) Processor`
- `type Router interface { Route(sessionID string) Processor }`

## Data Flow
1. **Ingress** receives JSON payload with metadata (`sessionID`, `userID`, `commandType`, `payload`, optional `correlationID`).
2. Payload passes through coarse validation/auth; router resolves target processor instance.
3. Processor applies schema validation using command spec; command `Verify` runs for auth/semantic checks and may return cooldown overrides or async hints.
4. Request enqueued into per-user buffer; scheduler places user into global ready structure.
5. Worker goroutines pull ready users in fair order, pop next command and enforce cooldown and rate limits.
6. Depending on command capability:
   - **Synchronous**: `RunSync` executes inline; result returned immediately to ingress via callback channel.
   - **Asynchronous**: `RunAsync` invoked with a result emitter; command may complete later, update progress, or fail; emitter pushes outputs to listeners.
7. Processor records metrics, updates cooldown timers, and emits structured logs/traces.

## Concurrency & Scheduling
- Maintain per-user bounded queues (ring buffers) keyed by `userID`; drop or reject when full based on policy.
- Use a fair scheduler (deficit round-robin) to avoid starvation; each user accrues quantum when commands complete.
- Rate limiter per user (token bucket) plus global limiter for processor; cooldown metadata (static per command or dynamic from `Verify`) delays re-queuing user.
- Worker pool size configurable; optional auto-scaling based on queue depth.

## Async Command Handling
- Async commands register with `RunAsync` and specify expected completion window.
- Processor provides a `ResultEmitter` abstraction (e.g., channel-based or callback) to allow commands to signal completion/progress.
- For long-running async work, command implementations may spawn goroutines but must honor provided context for cancellation/timeouts.
- Persistence hooks (optional) can be added later to recover async in-flight commands on restart.

## Multi-Processor & Routing
- `Router` tracks processor instances keyed by session/game ID; uses consistent hashing for horizontal scaling.
- Processors share dependency factories (e.g., logging, rate limiter config) but keep queues and state independent.
- Support dynamic addition/removal of processors for new sessions; graceful shutdown drains queues before removal.

## Configuration & Extensibility
- `ProcessorConfig`: worker counts, queue sizes, default cooldowns, verification timeouts, telemetry toggles.
- Plug-in interfaces for serializers, schedulers, rate limiters, persistence backends.
- Middleware hooks around `Verify` and `Run*` for cross-cutting concerns (audit, metrics, tracing, circuit breakers).
- Command registration can include permission requirements and schema definitions to auto-generate validation.

## Observability & Ops
- Metrics: queue depth per user/processor, command latency, verification failures, rate limit hits, async completion stats.
- Logging: structured log entries with `sessionID`, `userID`, `commandType`, `correlationID`.
- Tracing: span per command lifecycle; includes async correlation.
- Health endpoints for processors with queue state, worker liveness, and rate limiter status.

## Staged Implementation Plan
- **Stage 0 – Architecture Refinement**
  - Finalize command payload schema, command spec contracts, and processor lifecycle APIs.
  - Decide on key abstractions (serializer, scheduler, rate limiter) and how they are injected/configured.
  - Produce sequence diagrams for sync vs async command lifecycles to validate assumptions.
- **Stage 1 – Package Scaffolding**
  - Lay out Go module structure (e.g., `processor`, `command`, `routing`, `internal/scheduler`).
  - Define configuration structs, error types, result models, and dependency injection interfaces.
  - Add basic tests covering config validation and command registration errors.
- **Stage 2 – Command Registry & Verification Pipeline**
  - Implement `CommandSpec`, registration logic, and schema validation helpers.
  - Build `Submit` flow up to verification, including JSON decoding into command-specific structs.
  - Integrate rate limiter stubs and cooldown metadata computation post-verify.
- **Stage 3 – Queueing & Fair Scheduler**
  - Implement per-user buffer (ring buffer) and global ready queue.
  - Build deficit round-robin or similar scheduler with unit tests for fairness and backpressure.
  - Wire scheduler into processor worker loop to pull verified commands.
- **Stage 4 – Execution Engine (Sync & Async)**
  - Implement worker pool that invokes `RunSync` and returns immediate results.
  - Add async pathway with `ResultEmitter`, context cancellation, and completion tracking.
  - Provide callback interfaces for ingress adapters to receive sync results or async events.
- **Stage 5 – Rate Limiting & Cooldown Enforcement**
  - Integrate per-user token bucket and configurable global limiter.
  - Enforce cooldown windows between commands; include dynamic overrides from verification.
  - Add metrics/logging around throttled events.
- **Stage 6 – Multi-Processor Routing & Session Management**
  - Implement router (consistent hashing or map) to manage multiple processor instances.
  - Support processor lifecycle (start/stop, graceful drain) and session affinity.
  - Provide example ingress adapter demonstrating routing across processors.
- **Stage 7 – Observability & Hardening**
  - Instrument metrics, logging, and tracing; expose health/stat endpoints.
  - Integrate Go's `runtime/trace` tooling hooks for deep diagnostics during load tests.
  - Provide adapters/exporters for common platforms (Prometheus metrics, Graylog/structured logging, OpenTelemetry-compatible tracing for Signoz).
  - Add panic recovery, context deadline enforcement, and error surfaces for clients.
  - Create integration tests simulating concurrent users, sync/async mix, and overload scenarios.
- **Stage 8 – Documentation & Samples**
  - Write developer guide covering command registration, async usage, routing, and configuration.
  - Supply sample commands and a reference ingress implementation (e.g., HTTP/WebSocket demo).
  - Prepare release checklist and road map for persistence/distributed extensions.
