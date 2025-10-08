package prometheus

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"commandcore/processor"
)

// Collector implements processor.MetricsCollector and exposes a simple
// Prometheus-compatible text endpoint.
type Collector struct {
	mu          sync.RWMutex
	counters    map[string]float64
	gauges      map[string]float64
	histograms  map[string]*histogram
	lastUpdated time.Time
}

type histogram struct {
	count int
	sum   float64
}

// NewCollector returns a new Prometheus collector.
func NewCollector() *Collector {
	return &Collector{
		counters:   make(map[string]float64),
		gauges:     make(map[string]float64),
		histograms: make(map[string]*histogram),
	}
}

// IncCounter implements processor.MetricsCollector.
func (c *Collector) IncCounter(name string, labels map[string]string, value float64) {
	if value == 0 {
		return
	}
	key := metricKey(name, labels)

	c.mu.Lock()
	c.counters[key] += value
	c.lastUpdated = time.Now()
	c.mu.Unlock()
}

// SetGauge implements processor.MetricsCollector.
func (c *Collector) SetGauge(name string, labels map[string]string, value float64) {
	key := metricKey(name, labels)

	c.mu.Lock()
	c.gauges[key] = value
	c.lastUpdated = time.Now()
	c.mu.Unlock()
}

// ObserveHistogram implements processor.MetricsCollector.
func (c *Collector) ObserveHistogram(name string, labels map[string]string, value float64) {
	key := metricKey(name, labels)

	c.mu.Lock()
	h, ok := c.histograms[key]
	if !ok {
		h = &histogram{}
		c.histograms[key] = h
	}
	h.count++
	h.sum += value
	c.lastUpdated = time.Now()
	c.mu.Unlock()
}

// ServeHTTP exposes metrics in text format.
func (c *Collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	buf := c.encode()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write(buf.Bytes())
}

// Handler wraps the collector as an http.Handler.
func (c *Collector) Handler() http.Handler {
	return http.HandlerFunc(c.ServeHTTP)
}

// RegisterHandler registers the collector on the provided ServeMux.
func RegisterHandler(mux *http.ServeMux, path string, collector *Collector) {
	mux.Handle(path, collector.Handler())
}

// StartServer starts an HTTP server serving metrics on the given address.
// The server is started in a goroutine and shuts down when ctx is done.
func StartServer(ctx context.Context, addr string, collector *Collector) (*http.Server, error) {
	server := &http.Server{
		Addr:    addr,
		Handler: collector.Handler(),
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	go func() {
		// http.ErrServerClosed is expected during shutdown.
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			panic(err)
		}
	}()

	return server, nil
}

// encode renders metrics into Prometheus text format.
func (c *Collector) encode() *bytes.Buffer {
	c.mu.RLock()
	defer c.mu.RUnlock()

	buf := &bytes.Buffer{}

	keys := sortedKeys(c.counters)
	for _, key := range keys {
		fmt.Fprintf(buf, "%s %g\n", key, c.counters[key])
	}

	keys = sortedKeys(c.gauges)
	for _, key := range keys {
		fmt.Fprintf(buf, "%s %g\n", key, c.gauges[key])
	}

	keys = sortedHistogramKeys(c.histograms)
	for _, key := range keys {
		data := c.histograms[key]
		fmt.Fprintf(buf, "%s_count %d\n", key, data.count)
		fmt.Fprintf(buf, "%s_sum %g\n", key, data.sum)
	}

	return buf
}

func metricKey(name string, labels map[string]string) string {
	if len(labels) == 0 {
		return sanitize(name)
	}
	pairs := make([]string, 0, len(labels))
	for k, v := range labels {
		pairs = append(pairs, fmt.Sprintf(`%s="%s"`, sanitize(k), escape(v)))
	}
	sort.Strings(pairs)
	return fmt.Sprintf("%s{%s}", sanitize(name), strings.Join(pairs, ","))
}

func sanitize(val string) string {
	return strings.ReplaceAll(val, " ", "_")
}

func escape(val string) string {
	r := strings.ReplaceAll(val, `\`, `\\`)
	r = strings.ReplaceAll(r, `"`, `\"`)
	return r
}

func sortedKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedHistogramKeys(m map[string]*histogram) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// LastUpdated returns time of last metric mutation.
func (c *Collector) LastUpdated() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastUpdated
}

// Ensure Collector implements processor.MetricsCollector.
var _ processor.MetricsCollector = (*Collector)(nil)
