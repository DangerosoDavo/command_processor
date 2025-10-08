package processor

import (
	"testing"
	"time"

	"commandcore/command"
)

func TestRateLimiterSetUserScope(t *testing.T) {
	set := newRateLimiterSet(newMemoryRateLimiterFactory())
	policy := &command.RateLimitPolicy{
		Scope:      command.RateLimitScopeUser,
		RatePerSec: 5,
		Burst:      1,
	}
	req := command.Request{UserID: "user-1"}

	allowed, wait, err := set.Allow(req, policy)
	if err != nil {
		t.Fatalf("allow: %v", err)
	}
	if !allowed {
		t.Fatal("expected first request allowed")
	}

	allowed, wait, err = set.Allow(req, policy)
	if err != nil {
		t.Fatalf("allow second: %v", err)
	}
	if allowed {
		t.Fatal("expected second request to be rate limited")
	}
	if wait <= 0 {
		t.Fatalf("expected positive wait, got %s", wait)
	}

	metrics := set.MetricsSnapshot()
	if len(metrics) == 0 {
		t.Fatal("expected rate limiter metrics to be recorded")
	}

	time.Sleep(wait)
	allowed, _, err = set.Allow(req, policy)
	if err != nil {
		t.Fatalf("allow after wait: %v", err)
	}
	if !allowed {
		t.Fatal("expected allow after waiting")
	}
}

func TestRateLimiterSetExpiration(t *testing.T) {
	set := newRateLimiterSet(newMemoryRateLimiterFactory())
	policy := &command.RateLimitPolicy{
		Scope:      command.RateLimitScopeUser,
		RatePerSec: 1,
		Burst:      1,
		ExpiresIn:  50 * time.Millisecond,
	}
	req := command.Request{UserID: "exp"}

	if _, _, err := set.Allow(req, policy); err != nil {
		t.Fatalf("allow: %v", err)
	}
	if len(set.MetricsSnapshot()) == 0 {
		t.Fatal("expected metrics snapshot after allow")
	}

	time.Sleep(80 * time.Millisecond)
	if metrics := set.MetricsSnapshot(); metrics != nil {
		t.Fatalf("expected metrics to expire, got %v", metrics)
	}
}

func TestRateLimiterSetMultiScope(t *testing.T) {
	set := newRateLimiterSet(newMemoryRateLimiterFactory())
	policy := &command.RateLimitPolicy{
		Scope:      command.RateLimitScope("user,global"),
		RatePerSec: 2,
		Burst:      1,
	}
	req := command.Request{UserID: "multi", SessionID: "session"}

	if allowed, _, err := set.Allow(req, policy); err != nil || !allowed {
		t.Fatalf("expected first allow true, err=%v allowed=%v", err, allowed)
	}

	allowed, wait, err := set.Allow(req, policy)
	if err != nil {
		t.Fatalf("allow second: %v", err)
	}
	if allowed {
		t.Fatal("expected second request to be throttled by stacked scopes")
	}
	if wait <= 0 {
		t.Fatalf("expected wait > 0, got %s", wait)
	}
}
