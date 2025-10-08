package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"commandcore/command"
	"commandcore/observability/logging/graylog"
	prom "commandcore/observability/metrics/prometheus"
	"commandcore/observability/tracing/signoz"
	"commandcore/processor"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	collector := prom.NewCollector()
	// Expose metrics at /metrics on :2112.
	go func() {
		mux := http.NewServeMux()
		prom.RegisterHandler(mux, "/metrics", collector)
		server := &http.Server{
			Addr:    ":2112",
			Handler: mux,
		}
		go func() {
			<-ctx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdownCtx)
		}()
		log.Println("Prometheus exporter listening on :2112/metrics")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("prometheus exporter: %v", err)
		}
	}()

	// Graylog logger writing to stdout for demonstration.
	logger, err := graylog.NewFromConfig(graylog.Config{
		Writer:       os.Stdout,
		StaticFields: map[string]any{"service": "commandcore-example"},
	})
	if err != nil {
		log.Fatalf("graylog logger: %v", err)
	}

	// Signoz tracer using a channel exporter; integrate with OTLP exporter in production.
	traceCh := make(chan signoz.SpanData, 64)
	tracer := signoz.NewTracer(&signoz.ChannelExporter{Ch: traceCh}, map[string]string{
		"service": "commandcore-example",
	})
	go drainSpans(ctx, traceCh)

	cfg := processor.Config{
		WorkerCount:          2,
		QueueCapacityPerUser: 32,
		DefaultCooldown:      50 * time.Millisecond,
		VerificationTimeout:  2 * time.Second,
		ExecutionTimeout:     5 * time.Second,
		Scheduler: processor.SchedulerConfig{
			Algorithm: "deficit_round_robin",
			Quantum:   5 * time.Millisecond,
		},
	}

	proc, err := processor.New(cfg, processor.Dependencies{
		Metrics: collector,
		Logger:  logger,
		Tracer:  tracer,
	})
	if err != nil {
		log.Fatalf("build processor: %v", err)
	}

	if err := proc.Start(ctx); err != nil {
		log.Fatalf("start processor: %v", err)
	}
	defer proc.Stop(context.Background())

	if err := registerSampleCommand(proc); err != nil {
		log.Fatalf("register sample command: %v", err)
	}

	go simulateTraffic(ctx, proc)

	fmt.Println("Processor ready with observability adapters. Press Ctrl+C to exit.")
	<-ctx.Done()
}

func drainSpans(ctx context.Context, ch <-chan signoz.SpanData) {
	for {
		select {
		case span := <-ch:
			log.Printf("exported span: %s (%s)", span.Name, span.TraceID)
		case <-ctx.Done():
			return
		}
	}
}

func registerSampleCommand(proc processor.Processor) error {
	spec := command.Spec{
		Type:       "echo",
		Version:    1,
		NewPayload: func() any { return &map[string]any{} },
		Verifier: command.FuncVerifier(func(ctx context.Context, cmd *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(ctx context.Context, cmd *command.ValidatedCommand) (command.Result, error) {
			payloadBytes, _ := json.Marshal(cmd.Request)
			return command.Result{
				Payload:       string(payloadBytes),
				CorrelationID: cmd.Request.CorrelationID,
				CompletedAt:   time.Now(),
				Metadata:      map[string]string{"type": "echo"},
			}, nil
		}),
	}
	return proc.Register(context.Background(), spec)
}

func simulateTraffic(ctx context.Context, proc processor.Processor) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			req := command.Request{
				CommandType:   "echo",
				Version:       1,
				SessionID:     "session-1",
				UserID:        "user-1",
				CorrelationID: fmt.Sprintf("req-%d", time.Now().UnixNano()),
				Payload:       json.RawMessage(`{"msg":"hello"}`),
			}
			if err := proc.Submit(context.Background(), req); err != nil {
				log.Printf("submit command: %v", err)
			}
		case <-ctx.Done():
			return
		}
	}
}
