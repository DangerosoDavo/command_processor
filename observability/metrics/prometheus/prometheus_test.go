package prometheus

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCollectorMetricsOutput(t *testing.T) {
	c := NewCollector()
	c.IncCounter("commands_total", map[string]string{"command": "move"}, 2)
	c.SetGauge("queue_depth", map[string]string{"user": "alice"}, 3)
	c.ObserveHistogram("latency_seconds", map[string]string{"command": "move"}, 0.25)
	c.ObserveHistogram("latency_seconds", map[string]string{"command": "move"}, 0.75)

	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	body := rec.Body.String()
	assertContains(t, body, `commands_total{command="move"} 2`)
	assertContains(t, body, `queue_depth{user="alice"} 3`)
	assertContains(t, body, `latency_seconds{command="move"}_count 2`)
	assertContains(t, body, `latency_seconds{command="move"}_sum 1`)
}

func assertContains(t *testing.T, body, substr string) {
	t.Helper()
	if !strings.Contains(body, substr) {
		t.Fatalf("expected body to contain %q, got %s", substr, body)
	}
}
