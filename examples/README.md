# Examples

## Observability

`observability/main.go` demonstrates wiring the Prometheus collector, Graylog logger, and Signoz tracer adapters together. A sample `echo` command is registered and simulated traffic showcases metrics/logs/spans.

```bash
go run ./examples/observability
```

Or via the Makefile:

```bash
make run-observability
```

The example exposes Prometheus metrics on `:2112/metrics`, emits Graylog-formatted logs to stdout, and streams exported spans to an in-process channel for inspection.
