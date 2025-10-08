package graylog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"commandcore/processor"
)

// Logger implements processor.Logger and writes GELF-compatible messages.
type Logger struct {
	mu      sync.Mutex
	writer  io.Writer
	host    string
	fields  map[string]any
	levelFn func(string) int
}

// Config describes how to construct a graylog logger.
type Config struct {
	Address      string
	Writer       io.Writer
	StaticFields map[string]any
}

// NewFromConfig builds a logger from configuration.
func NewFromConfig(cfg Config) (*Logger, error) {
	if cfg.Writer == nil && cfg.Address == "" {
		return nil, errors.New("either Writer or Address must be provided")
	}

	var writer io.Writer
	var err error
	if cfg.Writer != nil {
		writer = cfg.Writer
	} else {
		writer, err = net.Dial("udp", cfg.Address)
		if err != nil {
			return nil, err
		}
	}

	logger := NewWithWriter(writer)
	if len(cfg.StaticFields) > 0 {
		keyvals := make([]any, 0, len(cfg.StaticFields)*2)
		for k, v := range cfg.StaticFields {
			keyvals = append(keyvals, k, v)
		}
		logger = logger.With(keyvals...).(*Logger)
	}
	return logger, nil
}

// NewUDP creates a Logger that sends GELF payloads over UDP.
func NewUDP(addr string) (*Logger, error) {
	conn, err := net.Dial("udp", addr)
	if err != nil {
		return nil, err
	}
	return NewWithWriter(conn), nil
}

// NewWithWriter returns a Logger that writes GELF messages to the provided writer.
func NewWithWriter(w io.Writer) *Logger {
	host, _ := os.Hostname()
	return &Logger{
		writer: w,
		host:   host,
		fields: make(map[string]any),
		levelFn: func(level string) int {
			switch level {
			case "debug":
				return 7
			case "info":
				return 6
			case "error":
				return 3
			default:
				return 6
			}
		},
	}
}

func (l *Logger) With(keyvals ...any) processor.Logger {
	child := &Logger{
		writer:  l.writer,
		host:    l.host,
		fields:  cloneMap(l.fields),
		levelFn: l.levelFn,
	}
	for i := 0; i+1 < len(keyvals); i += 2 {
		if key, ok := keyvals[i].(string); ok {
			child.fields[key] = keyvals[i+1]
		}
	}
	return child
}

func (l *Logger) Debug(msg string, keyvals ...any) {
	l.log("debug", msg, keyvals...)
}

func (l *Logger) Info(msg string, keyvals ...any) {
	l.log("info", msg, keyvals...)
}

func (l *Logger) Error(msg string, keyvals ...any) {
	l.log("error", msg, keyvals...)
}

func (l *Logger) log(level, msg string, keyvals ...any) {
	payload := make(map[string]any, len(l.fields)+len(keyvals)/2+6)
	for k, v := range l.fields {
		payload[fmt.Sprintf("_%s", k)] = v
	}

	for i := 0; i+1 < len(keyvals); i += 2 {
		key, ok := keyvals[i].(string)
		if !ok {
			continue
		}
		payload[fmt.Sprintf("_%s", key)] = keyvals[i+1]
	}

	payload["version"] = "1.1"
	payload["host"] = l.host
	payload["short_message"] = msg
	payload["timestamp"] = float64(time.Now().UnixNano()) / 1e9
	payload["level"] = l.levelFn(level)

	data, err := json.Marshal(payload)
	if err != nil {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.writer.Write(data)
	_, _ = l.writer.Write([]byte("\n"))
}

func cloneMap(src map[string]any) map[string]any {
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

var _ processor.Logger = (*Logger)(nil)
