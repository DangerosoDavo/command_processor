# Stage 0 – Architecture Refinement

This document captures the architectural decisions and interfaces needed before implementation begins.

## Deliverables
- Final command payload schema with required/optional fields.
- Command registration contracts covering synchronous and asynchronous execution.
- Processor lifecycle API definitions and key configuration knobs.
- Strategy for injecting pluggable abstractions (rate limiter, scheduler, serializer).
- Sequence descriptions for synchronous and asynchronous command handling.

## Command Payload Schema
Incoming commands are encoded as JSON objects with the following shape:

```json
{
  "commandType": "string",
  "version": 1,
  "sessionID": "string",
  "userID": "string",
  "payload": { "commandSpecific": "data" },
  "correlationID": "optional string",
  "enqueueTime": "optional RFC3339 timestamp",
  "metadata": { "optional": "map" }
}
```

- `commandType` (required): Canonical identifier that resolves to a registered command specification.
- `version` (optional; default 1): Allows command evolution and schema migration.
- `sessionID` (required): Logical session or game instance identifier used for routing.
- `userID` (required): End user issuing the command; key for per-user buffers and rate limits.
- `payload` (required): Opaque JSON object validated by the command spec.
- `correlationID` (optional): Enables response correlation for both sync and async pathways.
- `enqueueTime` (optional): If provided, used for ordering or latency metrics; otherwise stamped on ingress.
- `metadata` (optional): Transport- or client-provided key/value pairs available to middleware.

The ingress adapter validates required fields and enriches the request with authenticated user/session data before handing it to the processor.

Internal processing uses a typed representation:

```go
type CommandRequest struct {
    CommandType   string
    Version       int
    SessionID     string
    UserID        string
    Payload       json.RawMessage
    CorrelationID string
    EnqueueTime   time.Time
    Metadata      map[string]string
}
```

## Command Specification Contracts
Integrators register commands by providing a `CommandSpec` describing validation and execution.

```go
type CommandSpec struct {
    Type            string
    Version         int
    Schema          *jsonschema.Schema // optional; validates payload
    NewPayload      func() any         // returns a pointer to a struct for decoding
    Verify          func(ctx context.Context, req *ValidatedCommand) (VerificationResult, error)
    RunSync         func(ctx context.Context, req *ValidatedCommand) (CommandResult, error)
    RunAsync        func(ctx context.Context, req *ValidatedCommand, emitter ResultEmitter) error
    DefaultCooldown time.Duration
    RateLimit       RateLimitPolicy
    Timeout         time.Duration
    Tags            map[string]string
}
```

- `Verify` runs before queueing; it may mutate returned `VerificationResult` to override cooldown/rate limits or to reject the command.
- `RunSync` is optional. When present, the command can complete immediately; absence indicates async-only behavior.
- `RunAsync` is optional. When present, the command can run asynchronously, emitting zero or more results via `ResultEmitter`.
- `NewPayload` allows per-command decoding into typed structs while still accepting raw JSON downstream.

Supporting data structures:

```go
type ValidatedCommand struct {
    Spec       *CommandSpec
    Request    CommandRequest
    Payload    any // decoded from raw JSON using NewPayload
    ReceivedAt time.Time
}

type VerificationResult struct {
    Rejected        bool
    RejectReason    error
    Cooldown        time.Duration
    RateLimitPolicy *RateLimitPolicy
    Tags            map[string]string
}

type CommandResult struct {
    Payload       any
    Metadata      map[string]string
    CompletedAt   time.Time
    IsFinal       bool
    CorrelationID string
}
```

Commands can implement helper interfaces instead of anonymous functions:

```go
type Command interface {
    Verify(ctx context.Context, cmd *ValidatedCommand) (VerificationResult, error)
}

type SyncCommand interface {
    Command
    RunSync(ctx context.Context, cmd *ValidatedCommand) (CommandResult, error)
}

type AsyncCommand interface {
    Command
    RunAsync(ctx context.Context, cmd *ValidatedCommand, emitter ResultEmitter) error
}
```

`ResultEmitter` abstracts how async results are delivered (channels, callbacks, streams).

## Processor Lifecycle & Configuration
The processor exposes lifecycle methods and configuration to integrate with hosting applications.

```go
type ProcessorConfig struct {
    WorkerCount           int
    QueueCapacityPerUser  int
    DefaultCooldown       time.Duration
    VerificationTimeout   time.Duration
    ExecutionTimeout      time.Duration
    SchedulerConfig       SchedulerConfig
    RateLimiterFactory    RateLimiterFactory
    Logger                Logger
    Tracer                Tracer
    Metrics               MetricsCollector
    ResultDelivery        ResultDelivery
    Trace                 TraceConfig
}

type Processor interface {
    Register(ctx context.Context, spec CommandSpec) error
    Submit(ctx context.Context, req CommandRequest) error
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
    Stats() MetricsSnapshot
}

type MetricsSnapshot struct {
    QueueDepthPerUser map[string]int
    QueueDepthTotal   int
    InflightAsync     int
    WorkerUtilization float64
    RateLimiterStats  map[string]RateLimiterMetrics
}
```

- `Start` spins up verification, scheduler, execution workers, and supporting agents.
- `Stop` stops ingress, drains queues respecting deadlines, cancels async emissions, and flushes metrics.
- `Register` may be invoked before or after `Start`; runtime registration uses the registration agent to update caches safely.
- `Submit` accepts requests; when called pre-`Start` commands are buffered or rejected depending on configuration.

Configuration defaults ensure safe operation; hosting applications can override by providing custom factories for logging, schedulers, tracing, and rate limiting. `TraceConfig` optionally enables Go's `runtime/trace` output to an `io.Writer` or file path for deep diagnostics.

```go
type TraceConfig struct {
    Enabled  bool
    FilePath string
    Writer   io.Writer
}
```

## Pluggable Abstraction Strategy
To keep the processor portable, pluggable components are injected through `ProcessorConfig` or constructor arguments, with observability adapters for popular tooling.

- **Serializer**: Default JSON-based serializer decodes into `json.RawMessage` and typed payloads, but callers can provide an alternative via `SerializerFactory`. The serializer handles schema validation before `Verify`.
- **Scheduler**: `SchedulerConfig` declares the algorithm (`deficit_round_robin`, `weighted_fair`, etc.). A `SchedulerFactory` interface allows custom implementations while reusing queue primitives.
- **Rate Limiter**: `RateLimiterFactory` returns per-user limiter instances implementing a `Limiter` interface with `Allow()`/`Reserve()` semantics. Default implementation uses in-memory token buckets; distributed stores can be injected later.
- **Result Delivery**: `ResultDelivery` abstraction encapsulates how sync results and async emissions reach clients (direct callback, channel fan-out, message bus).
- **Logger/Tracer/Metrics**: Interfaces are small and adapt to structured logging, OpenTelemetry, or custom instrumentation. Provide optional adapters for Graylog (GELF), Prometheus metric exporters, and Signoz-compatible OpenTelemetry pipelines. Include hooks to toggle Go `runtime/trace` capture during troubleshooting.

All factories are optional; nil entries fall back to the default in-process implementations. Dependency injection points live in a `Dependencies` struct passed to `NewProcessor` so tests can substitute fakes easily.

## Observability & Ops
- **Metrics**: queue depth per user/processor, command latency, verification failures, rate limit hits, async completion stats. Provide Prometheus-compatible collectors and allow custom exporters.
- **Logging**: structured log entries with `sessionID`, `userID`, `commandType`, `correlationID`. Offer Graylog/GELF sink configuration via logger adapters.
- **Tracing**: span per command lifecycle; includes async correlation. Expose OpenTelemetry exporters for Signoz integration and toggles for Go `runtime/trace` capture during deep profiling.
- **Health endpoints**: surface queue state, worker liveness, rate limiter status, and observability hook diagnostics.

### Observability Integration Examples

```go
prom := prometheus.NewCollector()
prometheus.RegisterHandler(http.DefaultServeMux, "/metrics", prom)
go func() {
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()
    _, _ = prometheus.StartServer(ctx, ":9090", prom)
}()

logger, _ := graylog.NewFromConfig(graylog.Config{
    Address: "graylog.svc.local:12201",
    StaticFields: map[string]any{"service": "command-core"},
})

exporter := signoz.ChannelExporter{Ch: make(chan signoz.SpanData, 32)}
tracer := signoz.NewTracer(&exporter, map[string]string{"service": "command-core"})

processor.New(processor.Config{ /* ... */ }, processor.Dependencies{
    Metrics: prom,
    Logger:  logger,
    Tracer:  tracer,
})
```

See `examples/observability/main.go` for a runnable demonstration that wires these adapters together, registers a simple `echo` command, and exposes `/metrics` on `:2112`. Run it via `go run ./examples/observability` or `make run-observability`.

## Flow Sequences
### Synchronous Command Flow
```
Client -> Ingress Adapter -> Router -> Processor.Submit
Processor.Submit -> Verification Pipeline : decode JSON, schema validate
Verification Pipeline -> Command.Verify -> VerificationResult
Verification Pipeline -> Per-User Queue : enqueue validated command
Scheduler Coordinator -> Execution Worker : select user respecting cooldown/rate
Execution Worker -> Command.RunSync : execute command
Execution Worker -> ResultDelivery : return final result to ingress
ResultDelivery -> Client : send success/error response
```

Key timeouts: verification timeout applies before enqueue; execution timeout wraps `RunSync`. Cooldown agent updates state before user re-enters scheduler rotation.

### Asynchronous Command Flow
```
Client -> Ingress Adapter -> Router -> Processor.Submit
Processor.Submit -> Verification Pipeline : decode & verify
Verification Pipeline -> Per-User Queue : store command with async flag
Scheduler Coordinator -> Async Runner : dispatch validated command
Async Runner -> Command.RunAsync : start async work, hand emitter
Command.RunAsync -> ResultEmitter : emit progress/final events
Async Runner -> Async Completion Dispatcher : forward events
Async Completion Dispatcher -> ResultDelivery : push to subscribers
ResultDelivery -> Client/Observers : deliver progress/final outcome
Async Runner -> Cooldown Agent : mark cooldown satisfied on completion
```

Async commands observe context deadlines; cancellation propagates from processor shutdown or explicit client aborts. If `RunAsync` returns immediately, the emitter may continue producing events until closed.
