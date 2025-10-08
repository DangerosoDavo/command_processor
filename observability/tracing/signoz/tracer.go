package signoz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"commandcore/processor"
)

// Exporter receives completed spans for ingestion by Signoz/OTel pipelines.
type Exporter interface {
	Export(ctx context.Context, span SpanData) error
}

// ExportFunc adapts a function to an Exporter.
type ExportFunc func(ctx context.Context, span SpanData) error

// Export implements Exporter.
func (f ExportFunc) Export(ctx context.Context, span SpanData) error {
	return f(ctx, span)
}

// SpanData captures the information exported for each span.
type SpanData struct {
	TraceID    string
	SpanID     string
	ParentID   string
	Name       string
	Start      time.Time
	End        time.Time
	Attributes map[string]string
	Events     []SpanEvent
	StatusErr  error
}

// SpanEvent represents a point-in-time event for a span.
type SpanEvent struct {
	Name       string
	Time       time.Time
	Attributes map[string]string
}

// Tracer implements processor.Tracer and delegates to an Exporter.
type Tracer struct {
	exporter Exporter
	baseAttr map[string]string
}

// NewTracer constructs a Signoz-compatible tracer that exports spans via the
// provided exporter.
func NewTracer(exporter Exporter, baseAttributes map[string]string) *Tracer {
	if baseAttributes == nil {
		baseAttributes = map[string]string{}
	}
	return &Tracer{
		exporter: exporter,
		baseAttr: baseAttributes,
	}
}

// Start implements processor.Tracer.
func (t *Tracer) Start(ctx context.Context, name string, attrs ...any) (context.Context, processor.Span) {
	traceID := randomID(16)
	spanID := randomID(8)

	attrMap := cloneStringMap(t.baseAttr)
	addAttributes(attrMap, attrs...)

	span := &span{
		tracer: t,
		ctx:    ctx,
		data: SpanData{
			TraceID:    traceID,
			SpanID:     spanID,
			Name:       name,
			Start:      time.Now(),
			Attributes: attrMap,
		},
	}

	return ctx, span
}

type span struct {
	mu     sync.Mutex
	tracer *Tracer
	ctx    context.Context
	data   SpanData
	closed bool
}

func (s *span) End() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.data.End = time.Now()
	if s.tracer != nil && s.tracer.exporter != nil {
		_ = s.tracer.exporter.Export(s.ctx, s.data)
	}
}

func (s *span) AddEvent(name string, attrs ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	eventAttrs := make(map[string]string)
	addAttributes(eventAttrs, attrs...)
	s.data.Events = append(s.data.Events, SpanEvent{
		Name:       name,
		Time:       time.Now(),
		Attributes: eventAttrs,
	})
}

func (s *span) RecordError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.StatusErr = err
}

// ChannelExporter collects exported spans on a channel for testing or
// debugging purposes.
type ChannelExporter struct {
	Ch chan SpanData
}

// Export implements Exporter.
func (c *ChannelExporter) Export(ctx context.Context, span SpanData) error {
	select {
	case c.Ch <- span:
	default:
	}
	return nil
}

var _ processor.Span = (*span)(nil)
var _ processor.Tracer = (*Tracer)(nil)

func addAttributes(target map[string]string, attrs ...any) {
	for i := 0; i+1 < len(attrs); i += 2 {
		key, ok := attrs[i].(string)
		if !ok {
			continue
		}
		target[key] = stringify(attrs[i+1])
	}
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func stringify(val any) string {
	switch v := val.(type) {
	case string:
		return v
	case fmt.Stringer:
		return v.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

func randomID(length int) string {
	b := make([]byte, length)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
