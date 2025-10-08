package processor

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"commandcore/command"
)

// Processor coordinates verification, scheduling, and execution.
type Processor interface {
	Register(ctx context.Context, spec command.Spec) error
	Submit(ctx context.Context, req command.Request) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Stats() MetricsSnapshot
}

// MetricsSnapshot surfaces operational stats.
type MetricsSnapshot struct {
	QueueDepthPerUser map[string]int
	QueueDepthTotal   int
	InflightAsync     int
	WorkerUtilization float64
	RateLimiterStats  map[string]RateLimiterMetrics
}

// RateLimiterMetrics describes limiter state.
type RateLimiterMetrics struct {
	Remaining int
	Limit     int
	ResetAt   time.Time
}

// ErrProcessorRunning is emitted when Start called twice.
var ErrProcessorRunning = errors.New("processor already running")

// ErrProcessorStopped indicates operations after Stop.
var ErrProcessorStopped = errors.New("processor stopped")

// state tracks lifecycle state transitions.
type state int32

const (
	stateInit state = iota
	stateRunning
	stateStopping
	stateStopped
)

func (s *state) load() state {
	return state(atomic.LoadInt32((*int32)(s)))
}

func (s *state) cas(old, new state) bool {
	return atomic.CompareAndSwapInt32((*int32)(s), int32(old), int32(new))
}
