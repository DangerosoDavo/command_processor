package scheduler

import (
	"sync"
	"testing"
	"time"
)

type stubProvider struct {
	mu    sync.Mutex
	queue []string
}

func (p *stubProvider) Next() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return "", false
	}
	user := p.queue[0]
	p.queue = p.queue[1:]
	return user, true
}

func (p *stubProvider) Requeue(userID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue = append(p.queue, userID)
}

type stubChecker struct {
	mu       sync.Mutex
	eligible map[string]time.Time
	delay    time.Duration
}

func newStubChecker(delay time.Duration) *stubChecker {
	return &stubChecker{
		eligible: make(map[string]time.Time),
		delay:    delay,
	}
}

func (c *stubChecker) IsEligible(userID string, now time.Time) (bool, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, ok := c.eligible[userID]
	if !ok || now.After(next) {
		return true, 0
	}
	return false, next.Sub(now)
}

func (c *stubChecker) MarkExecuted(userID string, cooldown time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cooldown > 0 {
		c.eligible[userID] = now.Add(cooldown)
	} else {
		c.eligible[userID] = now.Add(c.delay)
	}
}

type stubDispatcher struct {
	mu       sync.Mutex
	executed []string
	cooldown time.Duration
	hasMore  bool
}

func (d *stubDispatcher) Dispatch(userID string, now time.Time) DispatchResult {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.executed = append(d.executed, userID)
	return DispatchResult{
		Executed: true,
		Cooldown: d.cooldown,
		HasMore:  d.hasMore,
	}
}

func (d *stubDispatcher) calls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.executed))
	copy(out, d.executed)
	return out
}

func TestCoordinatorDispatchesUsers(t *testing.T) {
	provider := &stubProvider{queue: []string{"u1", "u2"}}
	checker := newStubChecker(0)
	dispatcher := &stubDispatcher{}

	coord := NewCoordinator(checker, provider, dispatcher)
	coord.Start(1)

	time.Sleep(20 * time.Millisecond)
	coord.Stop()

	got := dispatcher.calls()
	if len(got) == 0 {
		t.Fatal("expected dispatcher to be called")
	}
}
