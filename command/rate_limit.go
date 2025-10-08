package command

import "time"

// RateLimitPolicy defines throttling behavior for a command.
type RateLimitPolicy struct {
	Burst       int
	RatePerSec  float64
	Scope       RateLimitScope
	ExpiresIn   time.Duration
	Description string
}

// RateLimitScope controls how the limiter is applied.
type RateLimitScope string

const (
	// RateLimitScopeUser applies per user.
	RateLimitScopeUser RateLimitScope = "user"
	// RateLimitScopeSession applies per session.
	RateLimitScopeSession RateLimitScope = "session"
	// RateLimitScopeGlobal applies to the processor globally.
	RateLimitScopeGlobal RateLimitScope = "global"
)
