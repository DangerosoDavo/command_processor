package processor

import (
	"bytes"
	"context"
	"testing"
)

func TestProcessorTraceToggle(t *testing.T) {
	buf := &bytes.Buffer{}
	cfg := Config{
		Trace: TraceConfig{
			Enabled: true,
			Writer:  buf,
		},
	}

	proc, err := New(cfg, Dependencies{})
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := proc.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := proc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
}
