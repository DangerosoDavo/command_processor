package eligibility

import (
	"sync"
	"time"
)

// CooldownProvider describes per-command cooldown allowances.
type CooldownProvider interface {
	NextAllowed(userID string) time.Time
	SetNext(userID string, t time.Time)
}

// RateLimiter manages rate limiting decisions.
type RateLimiter interface {
	Allow(userID string, now time.Time) (bool, time.Duration)
	Record(userID string, now time.Time)
}

// Checker combines cooldowns and rate limiting to determine eligibility.
type Checker struct {
	cooldowns CooldownProvider
	limiter   RateLimiter

	mu sync.Mutex
}

// New creates a new Checker.
func New(cooldowns CooldownProvider, limiter RateLimiter) *Checker {
	return &Checker{
		cooldowns: cooldowns,
		limiter:   limiter,
	}
}

// Result describes eligibility evaluation.
type Result struct {
	Eligible bool
	Wait     time.Duration
}

// Evaluate returns whether the user is eligible now or after a delay.
func (c *Checker) Evaluate(userID string, now time.Time) Result {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cooldowns != nil {
		next := c.cooldowns.NextAllowed(userID)
		if !next.IsZero() && next.After(now) {
			return Result{Eligible: false, Wait: next.Sub(now)}
		}
	}

	if c.limiter != nil {
		if ok, wait := c.limiter.Allow(userID, now); !ok {
			return Result{Eligible: false, Wait: wait}
		}
	}

	return Result{Eligible: true}
}

// MarkExecuted updates cooldown and limiter state post execution.
func (c *Checker) MarkExecuted(userID string, cooldown time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if cooldown > 0 && c.cooldowns != nil {
		c.cooldowns.SetNext(userID, now.Add(cooldown))
	}

	if c.limiter != nil {
		c.limiter.Record(userID, now)
	}
}
