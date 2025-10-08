package graylog

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestLoggerWritesGELF(t *testing.T) {
	buf := &bytes.Buffer{}
	logger := NewWithWriter(buf).With("app", "commandcore")

	logger.Info("command processed", "command", "move", "user", "alice")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected single GELF line, got %d", len(lines))
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &payload); err != nil {
		t.Fatalf("unmarshal gelf: %v", err)
	}

	if payload["short_message"] != "command processed" {
		t.Fatalf("unexpected short_message: %v", payload["short_message"])
	}
	if payload["_command"] != "move" || payload["_user"] != "alice" {
		t.Fatalf("missing custom fields: %v", payload)
	}
	if payload["_app"] != "commandcore" {
		t.Fatalf("expected _app field: %v", payload)
	}
}

func TestNewFromConfig(t *testing.T) {
	buf := &bytes.Buffer{}
	logger, err := NewFromConfig(Config{
		Writer:       buf,
		StaticFields: map[string]any{"env": "dev"},
	})
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}

	logger.Info("test message")
	if buf.Len() == 0 {
		t.Fatal("expected output written")
	}
}
