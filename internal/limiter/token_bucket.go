package limiter

import (
	"math"
	"sync"
	"time"
)

// TokenBucket is a simple in-memory token bucket limiter.
type TokenBucket struct {
	mu         sync.Mutex
	rate       float64
	capacity   float64
	tokens     float64
	lastRefill time.Time
}

// Snapshot captures the current state of the bucket.
type Snapshot struct {
	Tokens   float64
	Capacity float64
	FullAt   time.Time
}

// NewTokenBucket creates a token bucket with the provided rate (tokens per second)
// and burst capacity.
func NewTokenBucket(rate float64, burst int) *TokenBucket {
	if burst <= 0 {
		burst = 1
	}
	return &TokenBucket{
		rate:       rate,
		capacity:   float64(burst),
		tokens:     float64(burst),
		lastRefill: time.Now(),
	}
}

// Allow reports whether a token is available immediately.
func (tb *TokenBucket) Allow() bool {
	allowed, _ := tb.Reserve(0)
	return allowed
}

// Reserve consumes a token if available immediately. If not, it returns false and
// the duration until a token would be available. maxWait is unused for now but
// kept for compatibility with callers that may wish to bound wait times later.
func (tb *TokenBucket) Reserve(maxWait time.Duration) (bool, time.Duration) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	tb.refill(now)

	if tb.tokens >= 1 {
		tb.tokens -= 1
		return true, 0
	}

	if tb.rate <= 0 {
		return false, math.MaxInt64
	}

	needed := 1 - tb.tokens
	seconds := needed / tb.rate
	wait := time.Duration(seconds * float64(time.Second))

	if maxWait > 0 && wait > maxWait {
		return false, wait
	}

	return false, wait
}

// Cancel is a no-op for this simple token bucket implementation.
func (tb *TokenBucket) Cancel() {}

func (tb *TokenBucket) refill(now time.Time) {
	elapsed := now.Sub(tb.lastRefill).Seconds()
	if elapsed <= 0 {
		return
	}
	tb.tokens = math.Min(tb.capacity, tb.tokens+elapsed*tb.rate)
	tb.lastRefill = now
}

// Snapshot returns the current token count, capacity, and estimated time to refill.
func (tb *TokenBucket) Snapshot() Snapshot {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	tb.refill(now)

	snap := Snapshot{
		Tokens:   tb.tokens,
		Capacity: tb.capacity,
	}

	if tb.rate > 0 && tb.tokens < tb.capacity {
		seconds := (tb.capacity - tb.tokens) / tb.rate
		snap.FullAt = now.Add(time.Duration(seconds * float64(time.Second)))
	}

	return snap
}
