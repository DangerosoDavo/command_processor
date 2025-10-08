package signoz

import (
	"context"
	"errors"
	"testing"
)

type stubExporter struct {
	spans []SpanData
}

func (s *stubExporter) Export(ctx context.Context, span SpanData) error {
	s.spans = append(s.spans, span)
	return nil
}

func TestTracerExportsSpan(t *testing.T) {
	exporter := &stubExporter{}
	tracer := NewTracer(exporter, map[string]string{"service": "game"})

	ctx, span := tracer.Start(context.Background(), "process command", "command", "move")
	span.AddEvent("verification", "status", "ok")
	span.RecordError(errors.New("failed once"))
	span.End()

	if len(exporter.spans) != 1 {
		t.Fatalf("expected 1 span exported, got %d", len(exporter.spans))
	}

	s := exporter.spans[0]
	if s.Name != "process command" {
		t.Fatalf("expected span name 'process command', got %s", s.Name)
	}
	if s.Attributes["service"] != "game" || s.Attributes["command"] != "move" {
		t.Fatalf("unexpected attributes: %v", s.Attributes)
	}
	if len(s.Events) != 1 || s.Events[0].Name != "verification" {
		t.Fatalf("expected verification event, got %v", s.Events)
	}
	if s.StatusErr == nil {
		t.Fatal("expected recorded error")
	}
	if s.End.IsZero() {
		t.Fatal("expected span to have end time")
	}

	// ensure ctx is returned unchanged
	if ctx == nil {
		t.Fatal("expected non-nil context")
	}
}
