package eligibility

import (
	"testing"
	"time"
)

type stubLimiter struct {
	allow bool
	wait  time.Duration
}

func (s *stubLimiter) Allow(userID string, now time.Time) (bool, time.Duration) {
	return s.allow, s.wait
}

func (s *stubLimiter) Record(userID string, now time.Time) {}

func TestCheckerCooldown(t *testing.T) {
	cooldowns := NewMemoryCooldown()
	checker := New(cooldowns, nil)

	now := time.Now()

	res := checker.Evaluate("user", now)
	if !res.Eligible {
		t.Fatalf("expected eligible, got %+v", res)
	}

	checker.MarkExecuted("user", 50*time.Millisecond, now)

	res = checker.Evaluate("user", now)
	if res.Eligible || res.Wait <= 0 {
		t.Fatalf("expected cooldown wait, got %+v", res)
	}
}

func TestCheckerRateLimiter(t *testing.T) {
	limiter := &stubLimiter{allow: false, wait: 25 * time.Millisecond}
	checker := New(nil, limiter)

	now := time.Now()
	res := checker.Evaluate("user", now)
	if res.Eligible || res.Wait != limiter.wait {
		t.Fatalf("expected limiter wait, got %+v", res)
	}

	limiter.allow = true
	res = checker.Evaluate("user", now.Add(limiter.wait))
	if !res.Eligible {
		t.Fatalf("expected eligible after wait, got %+v", res)
	}
}
