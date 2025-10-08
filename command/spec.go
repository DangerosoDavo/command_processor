package command

import (
	"context"
	"encoding/json"
	"time"
)

// Spec describes how a command is verified and executed.
type Spec struct {
	Type            string
	Version         int
	Schema          PayloadSchema
	NewPayload      func() any
	Verifier        Verifier
	SyncRunner      SyncRunner
	AsyncRunner     AsyncRunner
	DefaultCooldown time.Duration
	RateLimit       RateLimitPolicy
	Timeout         time.Duration
	Tags            map[string]string
}

// Verifier validates a command prior to queueing.
type Verifier interface {
	Verify(ctx context.Context, cmd *ValidatedCommand) (VerificationResult, error)
}

// SyncRunner executes commands synchronously.
type SyncRunner interface {
	RunSync(ctx context.Context, cmd *ValidatedCommand) (Result, error)
}

// AsyncRunner executes commands asynchronously.
type AsyncRunner interface {
	RunAsync(ctx context.Context, cmd *ValidatedCommand, emitter ResultEmitter) error
}

// FuncVerifier adapts a function to Verifier.
type FuncVerifier func(ctx context.Context, cmd *ValidatedCommand) (VerificationResult, error)

func (f FuncVerifier) Verify(ctx context.Context, cmd *ValidatedCommand) (VerificationResult, error) {
	return f(ctx, cmd)
}

// FuncSyncRunner adapts a function to SyncRunner.
type FuncSyncRunner func(ctx context.Context, cmd *ValidatedCommand) (Result, error)

func (f FuncSyncRunner) RunSync(ctx context.Context, cmd *ValidatedCommand) (Result, error) {
	return f(ctx, cmd)
}

// FuncAsyncRunner adapts a function to AsyncRunner.
type FuncAsyncRunner func(ctx context.Context, cmd *ValidatedCommand, emitter ResultEmitter) error

func (f FuncAsyncRunner) RunAsync(ctx context.Context, cmd *ValidatedCommand, emitter ResultEmitter) error {
	return f(ctx, cmd, emitter)
}

// ValidatedCommand is produced after verification.
type ValidatedCommand struct {
	Spec       *Spec
	Request    Request
	Payload    any
	ReceivedAt time.Time
}

// PayloadSchema validates payloads prior to verification.
type PayloadSchema interface {
	Validate(raw json.RawMessage) error
}

// Request is the internal representation of an incoming command.
type Request struct {
	CommandType   string
	Version       int
	SessionID     string
	UserID        string
	Payload       json.RawMessage
	CorrelationID string
	EnqueueTime   time.Time
	Metadata      map[string]string
}
