package processor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"commandcore/command"
)

// Config controls runtime behavior of a Processor.
type Config struct {
	WorkerCount          int
	QueueCapacityPerUser int
	DefaultCooldown      time.Duration
	VerificationTimeout  time.Duration
	ExecutionTimeout     time.Duration
	Scheduler            SchedulerConfig
	Trace                TraceConfig
}

// Validate ensures config fields are sane.
func (c Config) Validate() error {
	if c.WorkerCount <= 0 {
		return fmt.Errorf("workerCount must be > 0: %d", c.WorkerCount)
	}
	if c.QueueCapacityPerUser <= 0 {
		return fmt.Errorf("queueCapacityPerUser must be > 0: %d", c.QueueCapacityPerUser)
	}
	if c.VerificationTimeout < 0 {
		return fmt.Errorf("verificationTimeout must be >= 0: %s", c.VerificationTimeout)
	}
	if c.ExecutionTimeout < 0 {
		return fmt.Errorf("executionTimeout must be >= 0: %s", c.ExecutionTimeout)
	}
	if err := c.Scheduler.Validate(); err != nil {
		return fmt.Errorf("scheduler: %w", err)
	}
	if err := c.Trace.Validate(); err != nil {
		return fmt.Errorf("trace: %w", err)
	}
	return nil
}

// Dependencies provides pluggable components.
type Dependencies struct {
	RateLimiterFactory RateLimiterFactory
	Logger             Logger
	Tracer             Tracer
	Metrics            MetricsCollector
	ResultDelivery     ResultDelivery
	SchemaFactory      SchemaFactory
	Serializer         Serializer
}

// SchedulerConfig describes scheduling algorithm tuning.
type SchedulerConfig struct {
	Algorithm string
	Quantum   time.Duration
	MaxBurst  int
}

// Validate ensures scheduler configuration is usable.
func (s SchedulerConfig) Validate() error {
	if s.Algorithm == "" {
		return errors.New("algorithm is required")
	}
	if s.Quantum <= 0 {
		return fmt.Errorf("quantum must be > 0: %s", s.Quantum)
	}
	if s.MaxBurst < 0 {
		return fmt.Errorf("maxBurst must be >= 0: %d", s.MaxBurst)
	}
	return nil
}

// TraceConfig controls Go runtime trace capture.
type TraceConfig struct {
	Enabled  bool
	FilePath string
	Writer   io.Writer
}

// Validate ensures TraceConfig is usable.
func (t TraceConfig) Validate() error {
	if !t.Enabled {
		return nil
	}
	if t.Writer == nil && t.FilePath == "" {
		return errors.New("enabled but no writer or filepath provided")
	}
	if t.Writer != nil && t.FilePath != "" {
		return errors.New("specify either writer or filepath, not both")
	}
	return nil
}

// RateLimiterFactory creates scoped limiters.
type RateLimiterFactory interface {
	ForUser(userID string, policy command.RateLimitPolicy) (Limiter, error)
	ForSession(sessionID string, policy command.RateLimitPolicy) (Limiter, error)
	Global(policy command.RateLimitPolicy) (Limiter, error)
}

// Limiter controls rate-limiting decisions.
type Limiter interface {
	Allow() bool
	Reserve(duration time.Duration) (allowed bool, delay time.Duration)
	Cancel()
}

// Logger is a minimal structured logger contract.
type Logger interface {
	With(keyvals ...any) Logger
	Debug(msg string, keyvals ...any)
	Info(msg string, keyvals ...any)
	Error(msg string, keyvals ...any)
}

// Tracer grants tracing span instrumentation.
type Tracer interface {
	Start(ctx context.Context, name string, attrs ...any) (context.Context, Span)
}

// Span represents an active trace span.
type Span interface {
	End()
	AddEvent(name string, attrs ...any)
	RecordError(err error)
}

// MetricsCollector publishes metrics points.
type MetricsCollector interface {
	IncCounter(name string, labels map[string]string, value float64)
	ObserveHistogram(name string, labels map[string]string, value float64)
	SetGauge(name string, labels map[string]string, value float64)
}

// ResultDelivery sends sync and async results to clients.
type ResultDelivery interface {
	DeliverSync(ctx context.Context, res command.Result) error
	DeliverAsync(ctx context.Context, res command.Result) error
}

// SchemaFactory resolves schema validators per command spec.
type SchemaFactory interface {
	NewSchema(spec command.Spec) (command.PayloadSchema, error)
}

// Serializer decodes raw payloads into typed structures.
type Serializer interface {
	Decode(raw []byte, into any) error
}
