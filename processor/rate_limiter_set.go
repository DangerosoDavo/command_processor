package processor

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"commandcore/command"
)

type rateLimiterSet struct {
	factory RateLimiterFactory
	mu      sync.Mutex
	cache   map[string]*limiterEntry
	info    map[string]RateLimiterMetrics
}

type limiterEntry struct {
	limiter   Limiter
	expiresAt time.Time
	scope     command.RateLimitScope
	id        string
}

type metricLimiter interface {
	Metrics() RateLimiterMetrics
}

func newRateLimiterSet(factory RateLimiterFactory) *rateLimiterSet {
	if factory == nil {
		return nil
	}

	return &rateLimiterSet{
		factory: factory,
		cache:   make(map[string]*limiterEntry),
		info:    make(map[string]RateLimiterMetrics),
	}
}

func (r *rateLimiterSet) Allow(req command.Request, policy *command.RateLimitPolicy) (bool, time.Duration, error) {
	if r == nil || policy == nil {
		return true, 0, nil
	}
	if policy.RatePerSec <= 0 {
		return true, 0, nil
	}

	scopes := r.expandScopes(policy.Scope)
	if len(scopes) == 0 {
		scopes = []command.RateLimitScope{command.RateLimitScopeUser}
	}

	allowed := true
	var maxWait time.Duration

	for _, scope := range scopes {
		key, resolved := r.scopeKey(req, scope)
		if key == "" && resolved != command.RateLimitScopeGlobal {
			continue
		}

		cacheKey := r.cacheKey(resolved, key, *policy)
		limiter, err := r.getLimiter(resolved, key, cacheKey, *policy)
		if err != nil {
			return false, 0, err
		}
		if limiter == nil {
			continue
		}

		ok, wait := limiter.Reserve(0)
		if wait < 0 {
			wait = 0
		}

		if !ok {
			allowed = false
			if wait > maxWait {
				maxWait = wait
			}
		}

		r.updateMetrics(cacheKey, limiter, resolved, key, *policy, ok, wait)
	}

	if !allowed && maxWait <= 0 {
		maxWait = 10 * time.Millisecond
	}

	return allowed, maxWait, nil
}

func (r *rateLimiterSet) expandScopes(scope command.RateLimitScope) []command.RateLimitScope {
	val := strings.TrimSpace(string(scope))
	if val == "" {
		return []command.RateLimitScope{command.RateLimitScopeUser}
	}

	segments := strings.Split(val, ",")
	seen := make(map[command.RateLimitScope]struct{})
	var scopes []command.RateLimitScope
	for _, seg := range segments {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			seg = string(command.RateLimitScopeUser)
		}
		resolved := command.RateLimitScope(seg)
		if _, ok := seen[resolved]; ok {
			continue
		}
		seen[resolved] = struct{}{}
		scopes = append(scopes, resolved)
	}
	return scopes
}

func (r *rateLimiterSet) scopeKey(req command.Request, scope command.RateLimitScope) (string, command.RateLimitScope) {
	switch scope {
	case command.RateLimitScopeSession:
		return req.SessionID, scope
	case command.RateLimitScopeGlobal:
		return "global", scope
	case command.RateLimitScopeUser, "":
		return req.UserID, command.RateLimitScopeUser
	default:
		return "", scope
	}
}

func (r *rateLimiterSet) cacheKey(scope command.RateLimitScope, id string, policy command.RateLimitPolicy) string {
	return fmt.Sprintf("%s|%s|%.4f|%d|%s", scope, id, policy.RatePerSec, policy.Burst, policy.ExpiresIn)
}

func (r *rateLimiterSet) getLimiter(scope command.RateLimitScope, id, cacheKey string, policy command.RateLimitPolicy) (Limiter, error) {
	if r == nil || r.factory == nil {
		return nil, nil
	}

	now := time.Now()

	r.mu.Lock()
	if entry, ok := r.cache[cacheKey]; ok {
		if policy.ExpiresIn > 0 && !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
			delete(r.cache, cacheKey)
			delete(r.info, cacheKey)
		} else {
			if policy.ExpiresIn > 0 {
				entry.expiresAt = now.Add(policy.ExpiresIn)
			}
			limiter := entry.limiter
			r.mu.Unlock()
			return limiter, nil
		}
	}
	r.mu.Unlock()

	var (
		limiter Limiter
		err     error
	)

	switch scope {
	case command.RateLimitScopeUser:
		limiter, err = r.factory.ForUser(id, policy)
	case command.RateLimitScopeSession:
		limiter, err = r.factory.ForSession(id, policy)
	case command.RateLimitScopeGlobal:
		limiter, err = r.factory.Global(policy)
	default:
		return nil, nil
	}

	if err != nil || limiter == nil {
		return limiter, err
	}

	entry := &limiterEntry{
		limiter: limiter,
		scope:   scope,
		id:      id,
	}
	if policy.ExpiresIn > 0 {
		entry.expiresAt = time.Now().Add(policy.ExpiresIn)
	}

	r.mu.Lock()
	r.cache[cacheKey] = entry
	r.mu.Unlock()

	return limiter, nil
}

func (r *rateLimiterSet) updateMetrics(cacheKey string, limiter Limiter, scope command.RateLimitScope, id string, policy command.RateLimitPolicy, allowed bool, wait time.Duration) {
	if r == nil {
		return
	}

	metrics := RateLimiterMetrics{
		Limit: policy.Burst,
	}

	if ml, ok := limiter.(metricLimiter); ok {
		metrics = ml.Metrics()
	} else {
		if !allowed {
			metrics.Remaining = 0
			if wait > 0 {
				metrics.ResetAt = time.Now().Add(wait)
			}
		} else {
			metrics.Remaining = -1
		}
		if metrics.Limit == 0 {
			metrics.Limit = policy.Burst
		}
	}

	r.mu.Lock()
	r.info[cacheKey] = metrics
	r.mu.Unlock()
}

func (r *rateLimiterSet) MetricsSnapshot() map[string]RateLimiterMetrics {
	if r == nil {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.info) == 0 {
		return nil
	}

	now := time.Now()
	toDelete := make([]string, 0)
	out := make(map[string]RateLimiterMetrics, len(r.info))
	for k, v := range r.info {
		if entry, ok := r.cache[k]; ok {
			if !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
				toDelete = append(toDelete, k)
				continue
			}
		}
		out[k] = v
	}

	for _, k := range toDelete {
		delete(r.cache, k)
		delete(r.info, k)
	}

	if len(out) == 0 {
		return nil
	}

	return out
}
