package processor

import (
	"math"
	"time"

	"commandcore/command"
	"commandcore/internal/limiter"
)

type memoryRateLimiterFactory struct{}

func newMemoryRateLimiterFactory() RateLimiterFactory {
	return &memoryRateLimiterFactory{}
}

func (f *memoryRateLimiterFactory) ForUser(userID string, policy command.RateLimitPolicy) (Limiter, error) {
	return newTokenBucketLimiter(policy), nil
}

func (f *memoryRateLimiterFactory) ForSession(sessionID string, policy command.RateLimitPolicy) (Limiter, error) {
	return newTokenBucketLimiter(policy), nil
}

func (f *memoryRateLimiterFactory) Global(policy command.RateLimitPolicy) (Limiter, error) {
	return newTokenBucketLimiter(policy), nil
}

type tokenBucketLimiter struct {
	bucket *limiter.TokenBucket
}

func newTokenBucketLimiter(policy command.RateLimitPolicy) Limiter {
	if policy.RatePerSec <= 0 {
		return nil
	}
	burst := policy.Burst
	if burst <= 0 {
		burst = 1
	}
	return &tokenBucketLimiter{bucket: limiter.NewTokenBucket(policy.RatePerSec, burst)}
}

func (l *tokenBucketLimiter) Allow() bool {
	if l == nil || l.bucket == nil {
		return true
	}
	return l.bucket.Allow()
}

func (l *tokenBucketLimiter) Reserve(duration time.Duration) (bool, time.Duration) {
	if l == nil || l.bucket == nil {
		return true, 0
	}
	return l.bucket.Reserve(duration)
}

func (l *tokenBucketLimiter) Cancel() {}

func (l *tokenBucketLimiter) Metrics() RateLimiterMetrics {
	if l == nil || l.bucket == nil {
		return RateLimiterMetrics{Remaining: -1}
	}
	snap := l.bucket.Snapshot()
	remaining := int(math.Floor(snap.Tokens))
	limit := int(math.Floor(snap.Capacity))
	return RateLimiterMetrics{
		Remaining: remaining,
		Limit:     limit,
		ResetAt:   snap.FullAt,
	}
}
