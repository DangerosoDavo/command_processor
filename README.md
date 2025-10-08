# Command Core

A modular Go command processing engine featuring per-user scheduling, rate limiting, sync/async execution, and pluggable observability.

## Quick Start

```bash
go run ./examples/observability
```

or via the Makefile:

```bash
make run-observability
```

The observability example registers a simple `echo` command, exposes Prometheus metrics on `:2112/metrics`, emits Graylog/GELF logs to stdout, and streams spans through a Signoz-compatible tracer interface.

### Library Usage

This project is designed to be imported into your own services. Instantiate `processor.Config` and `processor.Dependencies` directly—configuration loading (env vars, files, flags) should happen in your host application.

| Area | Key Options |
|------|-------------|
| Workers & Queues | `WorkerCount`, `QueueCapacityPerUser`, `DefaultCooldown`, scheduler config |
| Timeouts | `VerificationTimeout`, `ExecutionTimeout` |
| Observability | Supply `Metrics`, `Logger`, `Tracer` (see `observability/` adapters) |
| Rate Limiting | Override `RateLimiterFactory` for distributed/token-bucket strategies |
| Trace | Set `Trace.Enabled` with `FilePath` or `Writer` to capture Go `runtime/trace` data |

See `docs/stage0_architecture.md` for architectural details and the full configuration surface area.
