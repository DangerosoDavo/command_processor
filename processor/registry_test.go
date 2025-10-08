package processor

import (
	"context"
	"errors"
	"testing"

	"commandcore/command"
)

func TestRegistryRegister(t *testing.T) {
	reg := NewRegistry()

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &struct{}{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}

	if err := reg.Register(spec); err != nil {
		t.Fatalf("expected first registration to succeed, got error: %v", err)
	}

	if _, ok := reg.Get("move", 1); !ok {
		t.Fatal("expected to retrieve registered spec")
	}
}

func TestRegistryDuplicate(t *testing.T) {
	reg := NewRegistry()

	spec := command.Spec{
		Type:       "move",
		Version:    1,
		NewPayload: func() any { return &struct{}{} },
		Verifier: command.FuncVerifier(func(context.Context, *command.ValidatedCommand) (command.VerificationResult, error) {
			return command.VerificationResult{}, nil
		}),
		SyncRunner: command.FuncSyncRunner(func(context.Context, *command.ValidatedCommand) (command.Result, error) {
			return command.Result{}, nil
		}),
	}

	if err := reg.Register(spec); err != nil {
		t.Fatalf("expected first registration to succeed, got error: %v", err)
	}

	err := reg.Register(spec)
	if err == nil {
		t.Fatal("expected duplicate registration error")
	}
	if !errors.Is(err, ErrDuplicateCommand) {
		t.Fatalf("expected ErrDuplicateCommand, got %v", err)
	}
}

func TestRegistryInvalidSpec(t *testing.T) {
	reg := NewRegistry()

	spec := command.Spec{
		Type:    "",
		Version: 0,
	}

	if err := reg.Register(spec); err == nil {
		t.Fatal("expected error for invalid spec")
	}
}
