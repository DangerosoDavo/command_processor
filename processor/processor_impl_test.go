package processor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"commandcore/command"
)

type testPayload struct {
	Action string `json:"action"`
}

func TestProcessorSubmitBeforeStart(t *testing.T) {
	p, err := New(Config{}, Dependencies{})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	req := command.Request{
		CommandType: "move",
		Version:     1,
		SessionID:   "s1",
		UserID:      "u1",
	}

	if err := p.Submit(context.Background(), req); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("expected ErrNotStarted, got %v", err)
	}
}

func TestProcessorSubmitQueuesCommand(t *testing.T) {
	p, err := New(Config{}, Dependencies{})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}

	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(context.Background())

	req := command.Request{
		CommandType: "move",
		Version:     1,
		SessionID:   "s1",
		UserID:      "u1",
		Payload:     mustJSON(t, map[string]string{"action": "up"}),
	}

	if err := p.Submit(context.Background(), req); err != nil {
		t.Fatalf("submit: %v", err)
	}

	deadline := time.Now().Add(100 * time.Millisecond)
	for {
		stats := p.Stats()
		if stats.QueueDepthTotal == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected queue to drain, depth=%d", stats.QueueDepthTotal)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestProcessorSubmitQueueFull(t *testing.T) {
	cfg := Config{QueueCapacityPerUser: 1}
	p, err := New(cfg, Dependencies{})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}
	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	req := command.Request{
		CommandType: "move",
		Version:     1,
		SessionID:   "s1",
		UserID:      "u1",
		Payload:     mustJSON(t, map[string]string{"action": "up"}),
	}

	if err := p.Submit(context.Background(), req); err != nil {
		t.Fatalf("submit 1: %v", err)
	}
	if err := p.Submit(context.Background(), req); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

func TestProcessorSubmitRejected(t *testing.T) {
	p, err := New(Config{}, Dependencies{})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{
				Rejected:     true,
				RejectReason: errors.New("nope"),
			}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}
	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	req := command.Request{
		CommandType: "move",
		Version:     1,
		SessionID:   "s1",
		UserID:      "u1",
		Payload:     mustJSON(t, map[string]string{"action": "up"}),
	}

	if err := p.Submit(context.Background(), req); !errors.Is(err, command.ErrRejected) {
		t.Fatalf("expected command.ErrRejected, got %v", err)
	}
}

func TestProcessorSyncExecutionDeliversResult(t *testing.T) {
	delivery := newCaptureDelivery()
	p, err := New(Config{}, Dependencies{ResultDelivery: delivery})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(ctx context.Context, cmd *command.ValidatedCommand) (command.Result, error) {
			return command.Result{
				Payload:  map[string]string{"status": "ok"},
				Metadata: map[string]string{"user": cmd.Request.UserID},
			}, nil
		}),
	}

	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(context.Background())

	req := command.Request{
		CommandType:   "move",
		Version:       1,
		SessionID:     "s1",
		UserID:        "u1",
		CorrelationID: "corr-1",
		Payload:       mustJSON(t, map[string]string{"action": "up"}),
	}

	if err := p.Submit(context.Background(), req); err != nil {
		t.Fatalf("submit: %v", err)
	}

	select {
	case res := <-delivery.ch:
		if res.CorrelationID != "corr-1" {
			t.Fatalf("expected correlation corr-1, got %s", res.CorrelationID)
		}
		if res.Metadata["user"] != "u1" {
			t.Fatalf("expected metadata user=u1, got %v", res.Metadata)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for result delivery")
	}
}

func TestProcessorAsyncExecutionDeliversResults(t *testing.T) {
	delivery := newCaptureDelivery()
	p, err := New(Config{}, Dependencies{ResultDelivery: delivery})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "gather",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		AsyncRunner: command.FuncAsyncRunner(func(ctx context.Context, cmd *command.ValidatedCommand, emitter command.ResultEmitter) error {
			defer emitter.Close(nil)
			if err := emitter.Emit(command.Result{Payload: map[string]string{"stage": "partial"}}); err != nil {
				return err
			}
			time.Sleep(20 * time.Millisecond)
			return emitter.Emit(command.Result{Payload: map[string]string{"stage": "complete"}, IsFinal: true})
		}),
	}

	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(context.Background())

	req := command.Request{
		CommandType:   "gather",
		Version:       1,
		SessionID:     "s2",
		UserID:        "u2",
		CorrelationID: "async-1",
		Payload:       mustJSON(t, map[string]string{"action": "go"}),
	}

	if err := p.Submit(context.Background(), req); err != nil {
		t.Fatalf("submit: %v", err)
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	seenInflight := false
	for time.Now().Before(deadline) {
		if p.Stats().InflightAsync > 0 {
			seenInflight = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !seenInflight {
		t.Fatal("expected inflight async work")
	}

	var progress, final command.Result
	select {
	case progress = <-delivery.asyncCh:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for async progress result")
	}
	if progress.IsFinal {
		t.Fatalf("expected progress result, got final: %+v", progress)
	}
	if progress.CorrelationID != "async-1" {
		t.Fatalf("expected correlation async-1, got %s", progress.CorrelationID)
	}

	select {
	case final = <-delivery.asyncCh:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for async final result")
	}
	if !final.IsFinal {
		t.Fatalf("expected final result flag, got %+v", final)
	}
	if final.CorrelationID != "async-1" {
		t.Fatalf("expected final correlation async-1, got %s", final.CorrelationID)
	}

	deadline = time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if p.Stats().InflightAsync == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected inflight async to drain to zero")
}

func TestProcessorRateLimitUserScope(t *testing.T) {
	delivery := newCaptureDelivery()
	p, err := New(Config{}, Dependencies{ResultDelivery: delivery})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	spec := command.Spec{
		Type:       "throttle",
		Version:    1,
		NewPayload: func() any { return &testPayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(ctx context.Context, cmd *command.ValidatedCommand) (command.Result, error) {
			return command.Result{Payload: map[string]string{"action": cmd.Request.CorrelationID}}, nil
		}),
		RateLimit: command.RateLimitPolicy{
			Scope:      command.RateLimitScopeUser,
			RatePerSec: 4,
			Burst:      1,
		},
	}

	if err := p.Register(context.Background(), spec); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Stop(context.Background())

	first := command.Request{
		CommandType:   "throttle",
		Version:       1,
		SessionID:     "ls",
		UserID:        "user",
		CorrelationID: "first",
		Payload:       mustJSON(t, map[string]string{"action": "first"}),
	}
	second := command.Request{
		CommandType:   "throttle",
		Version:       1,
		SessionID:     "ls",
		UserID:        "user",
		CorrelationID: "second",
		Payload:       mustJSON(t, map[string]string{"action": "second"}),
	}

	if err := p.Submit(context.Background(), first); err != nil {
		t.Fatalf("submit first: %v", err)
	}
	if err := p.Submit(context.Background(), second); err != nil {
		t.Fatalf("submit second: %v", err)
	}

	start := time.Now()
	res1 := <-delivery.ch
	if res1.CorrelationID != "first" {
		t.Fatalf("expected first result, got %s", res1.CorrelationID)
	}
	res2 := <-delivery.ch
	if res2.CorrelationID != "second" {
		t.Fatalf("expected second result, got %s", res2.CorrelationID)
	}

	elapsed := time.Since(start)
	if elapsed < 150*time.Millisecond {
		t.Fatalf("expected rate limit delay, elapsed %s", elapsed)
	}

	stats := p.Stats()
	if len(stats.RateLimiterStats) == 0 {
		t.Fatal("expected rate limiter metrics in stats")
	}
}

type captureDelivery struct {
	mu      sync.Mutex
	ch      chan command.Result
	asyncCh chan command.Result
}

func newCaptureDelivery() *captureDelivery {
	return &captureDelivery{
		ch:      make(chan command.Result, 1),
		asyncCh: make(chan command.Result, 4),
	}
}

func (c *captureDelivery) DeliverSync(ctx context.Context, res command.Result) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.ch <- res:
	default:
	}
	return nil
}

func (c *captureDelivery) DeliverAsync(ctx context.Context, res command.Result) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case c.asyncCh <- res:
	default:
	}
	return nil
}
