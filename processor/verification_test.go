package processor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"commandcore/command"
)

type failingSchema struct {
	err error
}

func (f failingSchema) Validate(json.RawMessage) error {
	return f.err
}

type samplePayload struct {
	Action string `json:"action"`
}

func TestVerificationPipelineSuccess(t *testing.T) {
	reg := NewRegistry()

	spec := command.Spec{
		Type:            "move",
		Version:         1,
		NewPayload:      func() any { return &samplePayload{} },
		DefaultCooldown: 50 * time.Millisecond,
		RateLimit: command.RateLimitPolicy{
			Burst:      5,
			RatePerSec: 10,
			Scope:      command.RateLimitScopeUser,
		},
		Verifier: command.FuncVerifier(func(ctx context.Context, cmd *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(ctx context.Context, cmd *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}

	if err := reg.Register(spec); err != nil {
		t.Fatalf("register spec: %v", err)
	}

	cfg := Config{}
	pipeline := NewVerificationPipeline(cfg, Dependencies{}, reg)

	payloadBytes := mustJSON(t, map[string]string{"action": "up"})

	req := command.Request{
		CommandType: "move",
		Version:     1,
		SessionID:   "session-1",
		UserID:      "user-1",
		Payload:     payloadBytes,
	}

	validated, result, err := pipeline.Verify(context.Background(), req)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if validated == nil {
		t.Fatal("expected validated command")
	}
	if validated.Spec == nil {
		t.Fatal("expected spec reference")
	}
	payload, ok := validated.Payload.(*samplePayload)
	if !ok {
		t.Fatalf("expected payload type *samplePayload, got %T", validated.Payload)
	}
	if payload.Action != "up" {
		t.Fatalf("expected payload action 'up', got %q", payload.Action)
	}
	if result.Cooldown != spec.DefaultCooldown {
		t.Fatalf("expected cooldown %s, got %s", spec.DefaultCooldown, result.Cooldown)
	}
	if result.RateLimitPolicy == nil {
		t.Fatal("expected rate limit policy to be set from spec")
	}
	if validated.ReceivedAt.IsZero() {
		t.Fatal("expected ReceivedAt to be set")
	}
}

func TestVerificationPipelineUnknownCommand(t *testing.T) {
	reg := NewRegistry()
	pipeline := NewVerificationPipeline(Config{}, Dependencies{}, reg)

	_, _, err := pipeline.Verify(context.Background(), command.Request{
		CommandType: "missing",
		Version:     1,
	})
	if !errors.Is(err, ErrUnknownCommand) {
		t.Fatalf("expected ErrUnknownCommand, got %v", err)
	}
}

func TestVerificationPipelineSchemaFailure(t *testing.T) {
	reg := NewRegistry()
	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &samplePayload{} },
		Schema:     failingSchema{err: errors.New("bad payload")},
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}
	if err := reg.Register(spec); err != nil {
		t.Fatalf("register spec: %v", err)
	}

	pipeline := NewVerificationPipeline(Config{}, Dependencies{}, reg)

	_, _, err := pipeline.Verify(context.Background(), command.Request{
		CommandType: "move",
		Version:     1,
		Payload:     mustJSON(t, map[string]string{"action": "up"}),
	})
	if !errors.Is(err, ErrSchemaValidation) {
		t.Fatalf("expected ErrSchemaValidation, got %v", err)
	}
}

func TestVerificationPipelineDecodeFailure(t *testing.T) {
	reg := NewRegistry()
	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &samplePayload{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}
	if err := reg.Register(spec); err != nil {
		t.Fatalf("register spec: %v", err)
	}

	pipeline := NewVerificationPipeline(Config{}, Dependencies{}, reg)

	_, _, err := pipeline.Verify(context.Background(), command.Request{
		CommandType: "move",
		Version:     1,
		Payload:     json.RawMessage("123"),
	})
	if !errors.Is(err, ErrDecodePayload) {
		t.Fatalf("expected ErrDecodePayload, got %v", err)
	}
}

func TestVerificationPipelineRejected(t *testing.T) {
	reg := NewRegistry()
	spec := command.Spec{
		Type:            "move",
		Version:         1,
		NewPayload:      func() any { return &samplePayload{} },
		DefaultCooldown: 100 * time.Millisecond,
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{
				Rejected:     true,
				RejectReason: errors.New("nope"),
			}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}
	if err := reg.Register(spec); err != nil {
		t.Fatalf("register spec: %v", err)
	}

	pipeline := NewVerificationPipeline(Config{}, Dependencies{}, reg)

	validated, result, err := pipeline.Verify(context.Background(), command.Request{
		CommandType: "move",
		Version:     1,
		Payload:     mustJSON(t, map[string]string{"action": "down"}),
	})

	if !errors.Is(err, command.ErrRejected) {
		t.Fatalf("expected command.ErrRejected, got %v", err)
	}
	if validated != nil {
		t.Fatal("expected validated command to be nil for rejected request")
	}
	if !result.Rejected {
		t.Fatal("expected result marked as rejected")
	}
	if result.RejectReason == nil {
		t.Fatal("expected reject reason to be set")
	}
	if result.Cooldown != spec.DefaultCooldown {
		t.Fatalf("expected default cooldown to apply, got %s", result.Cooldown)
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}
