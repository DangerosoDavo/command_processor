package command

import (
	"errors"
	"time"
)

// Result encapsulates the outcome of a command execution.
type Result struct {
	Payload       any
	Metadata      map[string]string
	CompletedAt   time.Time
	IsFinal       bool
	CorrelationID string
}

// VerificationResult conveys the outcome of Verify.
type VerificationResult struct {
	Rejected        bool
	RejectReason    error
	Cooldown        time.Duration
	RateLimitPolicy *RateLimitPolicy
	Tags            map[string]string
}

// ResultEmitter handles async results.
type ResultEmitter interface {
	Emit(Result) error
	Close(error)
}

// ErrRejected indicates verification rejection.
var ErrRejected = errors.New("command verification rejected")
