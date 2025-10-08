package scheduler

import (
	"sync"
	"time"
)

// EligibilityChecker determines whether a user is eligible for execution.
type EligibilityChecker interface {
	IsEligible(userID string, now time.Time) (bool, time.Duration)
	MarkExecuted(userID string, cooldown time.Duration, now time.Time)
}

// ReadyProvider supplies next ready user.
type ReadyProvider interface {
	Next() (string, bool)
	Requeue(userID string)
}

// DispatchResult captures the outcome of a dispatch attempt.
type DispatchResult struct {
	Executed bool
	Cooldown time.Duration
	HasMore  bool
	Err      error
}

// Dispatcher runs commands for a user and returns the result.
type Dispatcher interface {
	Dispatch(userID string, now time.Time) DispatchResult
}

// Coordinator manages fair scheduling among users.
type Coordinator struct {
	checker    EligibilityChecker
	provider   ReadyProvider
	dispatcher Dispatcher
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

// NewCoordinator constructs a scheduler coordinator.
func NewCoordinator(checker EligibilityChecker, provider ReadyProvider, dispatcher Dispatcher) *Coordinator {
	return &Coordinator{
		checker:    checker,
		provider:   provider,
		dispatcher: dispatcher,
		stopCh:     make(chan struct{}),
	}
}

// Start launches scheduling workers.
func (c *Coordinator) Start(workers int) {
	for i := 0; i < workers; i++ {
		c.wg.Add(1)
		go c.workerLoop()
	}
}

// Stop halts scheduler workers.
func (c *Coordinator) Stop() {
	close(c.stopCh)
	c.wg.Wait()
}

func (c *Coordinator) workerLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.stopCh:
			return
		default:
		}

		userID, ok := c.provider.Next()
		if !ok {
			time.Sleep(1 * time.Millisecond)
			continue
		}

		now := time.Now()
		ok, wait := c.checker.IsEligible(userID, now)
		if !ok {
			if wait > 0 {
				time.Sleep(wait)
			}
			c.provider.Requeue(userID)
			continue
		}

		result := c.dispatcher.Dispatch(userID, now)
		if !result.Executed {
			if result.HasMore {
				c.provider.Requeue(userID)
			}
			continue
		}

		c.checker.MarkExecuted(userID, result.Cooldown, now)
		if result.HasMore {
			c.provider.Requeue(userID)
		}
	}
}
