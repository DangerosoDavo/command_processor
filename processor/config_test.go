package processor

import (
	"testing"
	"time"
)

func TestConfigValidate(t *testing.T) {
	cfg := Config{
		WorkerCount:          4,
		QueueCapacityPerUser: 32,
		DefaultCooldown:      10 * time.Millisecond,
		VerificationTimeout:  time.Second,
		ExecutionTimeout:     5 * time.Second,
		Scheduler: SchedulerConfig{
			Algorithm: "deficit_round_robin",
			Quantum:   10 * time.Millisecond,
			MaxBurst:  3,
		},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
}

func TestConfigValidateFailure(t *testing.T) {
	cfg := Config{
		WorkerCount:          0,
		QueueCapacityPerUser: -1,
		Scheduler: SchedulerConfig{
			Algorithm: "",
			Quantum:   0,
		},
	}

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for invalid config")
	}
}
