package processor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"commandcore/command"
	"commandcore/internal/eligibility"
	"commandcore/internal/queue"
	"commandcore/internal/scheduler"
)

type processorImpl struct {
	cfg      Config
	deps     Dependencies
	registry *Registry
	verify   *VerificationPipeline
	coord    *scheduler.Coordinator

	state state

	userMu    sync.RWMutex
	userState map[string]*userState

	ready          *readySet
	cooldowns      *eligibility.MemoryCooldown
	eligibility    *eligibility.Checker
	ratelimiters   *rateLimiterSet
	dispatcher     *processorDispatcher
	resultDelivery ResultDelivery
	inflightAsync  int32
	asyncWG        sync.WaitGroup
	traceStop      func()
}

type userState struct {
	queue *queue.UserQueue
}

func newProcessor(cfg Config, deps Dependencies) (*processorImpl, error) {
	if cfg.WorkerCount == 0 {
		cfg.WorkerCount = 1
	}
	if cfg.QueueCapacityPerUser == 0 {
		cfg.QueueCapacityPerUser = 64
	}
	if cfg.Scheduler.Algorithm == "" {
		cfg.Scheduler.Algorithm = "deficit_round_robin"
	}
	if cfg.Scheduler.Quantum <= 0 {
		cfg.Scheduler.Quantum = 10 * time.Millisecond
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	reg := NewRegistry()

	factory := deps.RateLimiterFactory
	if factory == nil {
		factory = newMemoryRateLimiterFactory()
	}

	cooldowns := eligibility.NewMemoryCooldown()
	checker := eligibility.New(cooldowns, nil)
	limiterSet := newRateLimiterSet(factory)

	resultDelivery := deps.ResultDelivery
	if resultDelivery == nil {
		resultDelivery = noopResultDelivery{}
	}

	p := &processorImpl{
		cfg:            cfg,
		deps:           deps,
		registry:       reg,
		verify:         NewVerificationPipeline(cfg, deps, reg),
		userState:      make(map[string]*userState),
		ready:          newReadySet(),
		cooldowns:      cooldowns,
		eligibility:    checker,
		ratelimiters:   limiterSet,
		resultDelivery: resultDelivery,
	}
	p.dispatcher = &processorDispatcher{proc: p}
	return p, nil
}

// New constructs a Processor implementation.
func New(cfg Config, deps Dependencies) (Processor, error) {
	return newProcessor(cfg, deps)
}

func (p *processorImpl) Register(ctx context.Context, spec command.Spec) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return p.registry.Register(spec)
}

func (p *processorImpl) Submit(ctx context.Context, req command.Request) error {
	if req.UserID == "" {
		return fmt.Errorf("%w: userID required", ErrInvalidRequest)
	}
	if req.SessionID == "" {
		return fmt.Errorf("%w: sessionID required", ErrInvalidRequest)
	}

	if p.state.load() != stateRunning {
		return ErrNotStarted
	}

	if req.EnqueueTime.IsZero() {
		req.EnqueueTime = time.Now()
	}

	validated, result, err := p.verify.Verify(ctx, req)
	if err != nil {
		return err
	}

	entry := queue.Entry{
		Command:      *validated,
		Verification: result,
	}

	user, created := p.getOrCreateUser(req.UserID)

	wasEmpty, pushErr := user.queue.Push(entry)
	if pushErr != nil {
		switch {
		case errors.Is(pushErr, queue.ErrFull):
			return ErrQueueFull
		case errors.Is(pushErr, queue.ErrQueueClosed):
			return ErrProcessorStopped
		default:
			return pushErr
		}
	}

	if wasEmpty || created {
		p.ready.enqueue(req.UserID)
	}

	return nil
}

func (p *processorImpl) Start(ctx context.Context) error {
	if !p.state.cas(stateInit, stateRunning) {
		switch p.state.load() {
		case stateRunning:
			return ErrProcessorRunning
		case stateStopping, stateStopped:
			return ErrProcessorStopped
		default:
			return ErrProcessorRunning
		}
	}

	if p.cfg.Trace.Enabled && p.traceStop == nil {
		stopTrace, err := startRuntimeTrace(p.cfg.Trace)
		if err != nil {
			p.state.cas(stateRunning, stateInit)
			return err
		}
		p.traceStop = stopTrace
	}

	eligAdapter := &schedulerEligibilityAdapter{checker: p.eligibility, limiters: p.ratelimiters, proc: p}
	p.coord = scheduler.NewCoordinator(eligAdapter, p.ready, p.dispatcher)
	p.coord.Start(p.cfg.WorkerCount)
	return nil
}

func (p *processorImpl) Stop(ctx context.Context) error {
	for {
		current := p.state.load()
		switch current {
		case stateInit:
			if p.state.cas(stateInit, stateStopped) {
				return nil
			}
		case stateRunning:
			if p.state.cas(stateRunning, stateStopping) {
				goto closeQueues
			}
		case stateStopping:
			goto closeQueues
		case stateStopped:
			return nil
		default:
			return nil
		}
	}

closeQueues:
	p.userMu.RLock()
	for _, user := range p.userState {
		user.queue.Close()
	}
	p.userMu.RUnlock()

	if p.coord != nil {
		p.coord.Stop()
		p.coord = nil
	}

	if p.traceStop != nil {
		p.traceStop()
		p.traceStop = nil
	}

	p.asyncWG.Wait()

	p.state.cas(stateStopping, stateStopped)
	return nil
}

func (p *processorImpl) Stats() MetricsSnapshot {
	stats := MetricsSnapshot{
		QueueDepthPerUser: make(map[string]int),
		RateLimiterStats:  make(map[string]RateLimiterMetrics),
	}

	p.userMu.RLock()
	for userID, state := range p.userState {
		length := state.queue.Len()
		stats.QueueDepthPerUser[userID] = length
		stats.QueueDepthTotal += length
	}
	p.userMu.RUnlock()

	stats.InflightAsync = int(atomic.LoadInt32(&p.inflightAsync))

	if metrics := p.ratelimiters.MetricsSnapshot(); metrics != nil {
		stats.RateLimiterStats = metrics
	}

	return stats
}

func (p *processorImpl) getOrCreateUser(userID string) (*userState, bool) {
	p.userMu.Lock()
	defer p.userMu.Unlock()

	state, ok := p.userState[userID]
	if ok {
		return state, false
	}

	userQueue := queue.NewUserQueue(p.cfg.QueueCapacityPerUser)
	state = &userState{
		queue: userQueue,
	}
	p.userState[userID] = state
	return state, true
}

func (p *processorImpl) dequeueForUser(userID string) (queue.Entry, bool, bool) {
	p.userMu.RLock()
	state, ok := p.userState[userID]
	p.userMu.RUnlock()
	if !ok {
		return queue.Entry{}, false, false
	}

	entry, ok := state.queue.TryPop()
	if !ok {
		return queue.Entry{}, false, false
	}

	hasMore := state.queue.Len() > 0
	return entry, hasMore, true
}

func (p *processorImpl) peekEntry(userID string) (queue.Entry, bool) {
	p.userMu.RLock()
	state, ok := p.userState[userID]
	p.userMu.RUnlock()
	if !ok {
		return queue.Entry{}, false
	}

	return state.queue.Peek()
}

func startRuntimeTrace(cfg TraceConfig) (func(), error) {
	var writer io.Writer
	var closer io.Closer

	if cfg.Writer != nil {
		writer = cfg.Writer
		if c, ok := cfg.Writer.(io.Closer); ok {
			closer = c
		}
	} else {
		file, err := os.Create(cfg.FilePath)
		if err != nil {
			return nil, err
		}
		writer = file
		closer = file
	}

	if err := trace.Start(writer); err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, err
	}

	return func() {
		trace.Stop()
		if closer != nil {
			_ = closer.Close()
		}
	}, nil
}

func (p *processorImpl) handleEntry(now time.Time, entry queue.Entry) error {
	spec := entry.Command.Spec
	if spec == nil {
		return fmt.Errorf("%w: spec missing", ErrInvalidSpec)
	}

	if spec.SyncRunner != nil {
		return p.runSync(now, entry, spec)
	}
	if spec.AsyncRunner != nil {
		return p.runAsync(entry, spec)
	}
	return ErrNoRunner
}

func (p *processorImpl) runSync(now time.Time, entry queue.Entry, spec *command.Spec) error {
	ctx := context.Background()
	var cancel context.CancelFunc
	if p.cfg.ExecutionTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, p.cfg.ExecutionTimeout)
	}
	if cancel != nil {
		defer cancel()
	}

	cmd := entry.Command
	result, err := spec.SyncRunner.RunSync(ctx, &cmd)
	if err != nil {
		return err
	}

	if result.CompletedAt.IsZero() {
		result.CompletedAt = now
	}
	if result.CorrelationID == "" {
		result.CorrelationID = cmd.Request.CorrelationID
	}
	if !result.IsFinal {
		result.IsFinal = true
	}

	if deliverErr := p.resultDelivery.DeliverSync(context.Background(), result); deliverErr != nil {
		return deliverErr
	}

	return nil
}

func (p *processorImpl) runAsync(entry queue.Entry, spec *command.Spec) error {
	if spec.AsyncRunner == nil {
		return ErrNoRunner
	}

	ctx := context.Background()
	var cancel context.CancelFunc
	if p.cfg.ExecutionTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, p.cfg.ExecutionTimeout)
	}

	emitter := newAsyncResultEmitter(entry.Command, p.resultDelivery, cancel, &p.inflightAsync)
	atomic.AddInt32(&p.inflightAsync, 1)
	p.asyncWG.Add(1)

	go func(cmd command.ValidatedCommand) {
		defer p.asyncWG.Done()
		err := spec.AsyncRunner.RunAsync(ctx, &cmd, emitter)
		emitter.Close(err)
	}(entry.Command)

	return nil
}

type noopResultDelivery struct{}

type asyncResultEmitter struct {
	base     command.ValidatedCommand
	delivery ResultDelivery
	cancel   context.CancelFunc
	inflight *int32
	once     sync.Once
}

func newAsyncResultEmitter(cmd command.ValidatedCommand, delivery ResultDelivery, cancel context.CancelFunc, inflight *int32) *asyncResultEmitter {
	return &asyncResultEmitter{
		base:     cmd,
		delivery: delivery,
		cancel:   cancel,
		inflight: inflight,
	}
}

func (e *asyncResultEmitter) Emit(res command.Result) error {
	if res.CorrelationID == "" {
		res.CorrelationID = e.base.Request.CorrelationID
	}
	if res.CompletedAt.IsZero() {
		res.CompletedAt = time.Now()
	}
	return e.delivery.DeliverAsync(context.Background(), res)
}

func (e *asyncResultEmitter) Close(err error) {
	e.once.Do(func() {
		if err != nil {
			failure := command.Result{
				Metadata: map[string]string{"error": err.Error()},
				IsFinal:  true,
			}
			failure.CorrelationID = e.base.Request.CorrelationID
			failure.CompletedAt = time.Now()
			_ = e.delivery.DeliverAsync(context.Background(), failure)
		}
		if e.cancel != nil {
			e.cancel()
		}
		if e.inflight != nil {
			atomic.AddInt32(e.inflight, -1)
		}
	})
}

func (noopResultDelivery) DeliverSync(context.Context, command.Result) error  { return nil }
func (noopResultDelivery) DeliverAsync(context.Context, command.Result) error { return nil }

type readySet struct {
	mu sync.Mutex
	rq *queue.ReadyQueue
}

func newReadySet() *readySet {
	return &readySet{
		rq: queue.NewReadyQueue(),
	}
}

func (r *readySet) enqueue(userID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rq.Enqueue(userID)
}

func (r *readySet) Next() (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rq.Dequeue()
}

func (r *readySet) Requeue(userID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rq.Enqueue(userID)
}

func (r *readySet) len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rq.Len()
}

type schedulerEligibilityAdapter struct {
	checker  *eligibility.Checker
	limiters *rateLimiterSet
	proc     *processorImpl
}

func (s *schedulerEligibilityAdapter) IsEligible(userID string, now time.Time) (bool, time.Duration) {
	if s == nil {
		return true, 0
	}

	if s.limiters != nil && s.proc != nil {
		if entry, ok := s.proc.peekEntry(userID); ok {
			if policy := entry.Verification.RateLimitPolicy; policy != nil {
				allowed, wait, err := s.limiters.Allow(entry.Command.Request, policy)
				if err != nil {
					return false, 10 * time.Millisecond
				}
				if !allowed {
					if wait <= 0 {
						wait = 10 * time.Millisecond
					}
					return false, wait
				}
			}
		}
	}

	if s.checker == nil {
		return true, 0
	}
	res := s.checker.Evaluate(userID, now)
	return res.Eligible, res.Wait
}

func (s *schedulerEligibilityAdapter) MarkExecuted(userID string, cooldown time.Duration, now time.Time) {
	if s == nil || s.checker == nil {
		return
	}
	s.checker.MarkExecuted(userID, cooldown, now)
}

type processorDispatcher struct {
	proc *processorImpl
}

func (d *processorDispatcher) Dispatch(userID string, now time.Time) scheduler.DispatchResult {
	entry, hasMore, ok := d.proc.dequeueForUser(userID)
	if !ok {
		return scheduler.DispatchResult{Executed: false, HasMore: hasMore}
	}

	result := scheduler.DispatchResult{
		Executed: true,
		Cooldown: entry.Verification.Cooldown,
		HasMore:  hasMore,
	}

	if err := d.proc.handleEntry(now, entry); err != nil {
		result.Err = err
	}
	return result
}
