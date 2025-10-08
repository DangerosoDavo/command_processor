# Operational Agents Overview

This document captures the long-running goroutines and service agents that make up a processor instance. Formalizing these agents clarifies ownership, communication channels, and how they scale across sessions.

## Router Agents
- **Ingress Router**: Accepts command submissions tagged with `sessionID`, resolves the target processor via consistent hashing/sticky mapping, and forwards the payload. Emits metrics for routing latency and queue depth per processor.
- **Session Lifecycle Manager**: Maintains the mapping of active sessions to processors. Creates processors on demand, initiates graceful shutdown when sessions end, and coordinates draining. Exposes hooks for persistence layers if we need to restore sessions after restart.

## Processor-Level Agents
- **Registration Agent**: Serializes access to the command registry, validating `CommandSpec` definitions and refreshing runtime caches (schema validators, cooldown defaults). Runs during initialization and whenever new commands are added at runtime.
- **Verification Pipeline**: Worker that decodes JSON payloads into typed request structures, applies static validation, and calls `Verify`. Outputs verified commands plus scheduling metadata onto the per-user buffers.
- **Scheduler Coordinator**: Owns the global ready queue and deficit counters. Selects the next eligible user, respecting cooldown timers and rate limits, then signals execution workers. Responsible for fairness and backpressure mitigation.
- **Cooldown/Rate Agent**: Tracks token buckets and cooldown expirations per user. Provides decisions to the scheduler and emits warnings when limits are breached. Periodically cleans up stale user state to avoid memory leaks.
- **Execution Workers**:
  - *Sync Runner*: Goroutines that execute `RunSync`, capture results immediately, and hand them back to the ingress callback layer.
  - *Async Runner*: Goroutines that invoke `RunAsync`, manage `ResultEmitter` lifecycles, watch for context cancellation, and handle deferred completions or progress events.
- **Async Completion Dispatcher**: Listens on completion/progress channels from async commands and forwards them to interested subscribers (ingress adapters, webhooks, etc.). Ensures correlation IDs are preserved.
- **Metrics & Health Agent**: Periodically samples queue depths, latencies, and limiter statistics, pushing them to the configured observability sink. Also publishes health snapshots for admin endpoints.

## Cross-Cutting Agents
- **Panic/Recovery Guard**: Middleware wrapping critical goroutines to recover from panics, log diagnostics, and mark commands as failed safely.
- **Tracing Propagator**: Ensures that trace/span context propagates across goroutine boundaries (verification → scheduler → execution → completion), enabling end-to-end visibility.
- **Persistence Adapter (Optional)**: When durability of pending/async commands is required, this agent flushes queue snapshots and command state to storage and restores them on startup.

## Agent Communication
- Use typed channels for verified commands, scheduler signals, and async completions.
- Shared state (registry, cooldown timers) guarded by mutexes or lock-free structures where contention is expected.
- Contexts carry cancellation, deadlines, and tracing data between agents.

## Scaling Considerations
- Number of execution workers scales with CPU; scheduler and verification agents can scale horizontally via worker pools.
- Router agents run per host and can be clustered using a distributed coordination layer if needed.
- Async completion dispatchers should support batching or partitioning when high throughput is required.

## Operational Playbook
- On startup, router spins up session lifecycle manager, then processors initialize registry, verification pipeline, scheduler, and workers.
- On shutdown, session lifecycle manager closes ingress, signals processors to drain queues, waits for async completions, and stops metrics emission last.
- Incidents: throttle or shed load by adjusting scheduler quantum, temporarily disabling async submission, or narrowing per-user queue lengths via config reload.
